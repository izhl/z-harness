package core_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 用相同的进程断点同时核对开放批尾和闭合拒绝批尾，不能把父费用带到分支。
func TestForkAfterRefusedRecovery(t *testing.T) {
	forkAfterRejection(t, false)
}

func TestForkAfterPrepareRefusal(t *testing.T) {
	forkAfterRejection(t, true)
}

func forkAfterRejection(t *testing.T, prepare bool) {
	t.Helper()
	ctx := t.Context()
	cfg := withFork(t)
	calls := 2
	fallback := &contextModel{}
	if prepare {
		calls = 3
		cfg.Price = ports.Price{Currency: "CNY", Source: "test", InputMicros: 1, OutputMicros: 3}
		cfg.Failover = &audit27MalformedAdapter{contextModel: fallback, err: errors.New("unsupported configuration")}
	} else {
		cfg.Failover = fallback
		cfg.FailoverWindow = ports.Window{MaxBytes: 1, ByteUpperBound: true}
	}
	rt, model := crashBeforeResponse(t, &cfg, prepare)
	open := replay(t, rt)
	if _, err := rt.SubmitControl(ctx, forkCommand("open", open.LastSeq)); !errors.Is(err, ports.ErrInvalidCursor) {
		t.Fatal(err)
	}
	parent, err := rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	closed := replay(t, rt)
	if closed.Status != ports.Interrupted || closed.EstimatedAttempts != 1 || closed.ChargedTokens != 69 || len(model.requests)+len(fallback.requests) != 0 ||
		!reflect.DeepEqual(closed.Inbox, open.Inbox) || prepare && (closed.Receipts["steer"].Ack != "accepted" || closed.CostMicros != 85) {
		t.Fatal(closed)
	}
	c := forkCommand("split", closed.LastSeq)
	r := submit(t, rt, c)
	readChild := func() ports.ReplayView {
		v, err := rt.Replay(ctx, session.TenantID, r.ChildSessionID)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	seed := readChild()
	if seed.Fork == nil || seed.Fork.ThroughSeq != closed.LastSeq || seed.ChargedTokens != 0 || seed.EstimatedAttempts != 0 || len(seed.Inbox) != 0 ||
		seed.CostMicros != 0 || seed.Receipts["steer"].ID != "" || seed.Receipts["first"].ID != "" || !reflect.DeepEqual(seed.Messages, open.Messages) {
		t.Fatal(seed)
	}
	if _, err = parent.Inject(ctx, "next", ports.InboxEntry{Text: "parent"}); err != nil {
		t.Fatal(err)
	}
	p := replay(t, rt)
	child, err := rt.Resume(ctx, session.TenantID, r.ChildSessionID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = child.Inject(ctx, "child", ports.InboxEntry{Text: "branch"}); err != nil {
		t.Fatal(err)
	}
	v := readChild()
	// 每次按预留的 8 输出 Token 估算，输出单价比输入多 2。
	if prepare && (p.CostMicros != p.ChargedTokens+48 || v.CostMicros != v.ChargedTokens+16) {
		t.Fatal("cross-session charges", p, v)
	}
	if p.ChargedTokens <= closed.ChargedTokens || v.ChargedTokens <= 0 || v.EstimatedAttempts != 1 || p.EstimatedAttempts != calls ||
		len(model.requests) != calls || len(fallback.requests) != 0 || len(v.Messages) != 3 || v.Messages[1].Content != "branch" ||
		!reflect.DeepEqual(p, replay(t, rt)) || prepare && p.Receipts["steer"].Status != ports.Completed {
		t.Fatal(v, p)
	}
	if err = rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	if submit(t, rt, c) != r || readChild().ChargedTokens != v.ChargedTokens || replay(t, rt).ChargedTokens != p.ChargedTokens ||
		readChild().CostMicros != v.CostMicros || replay(t, rt).CostMicros != p.CostMicros || len(model.requests) != calls {
		t.Fatal("repeated fork or charge")
	}
	t.Logf("recovered=%d parent=%d child=%d primary=%d fallback=0 parent_cost=%d child_cost=%d", closed.ChargedTokens, p.ChargedTokens, v.ChargedTokens, calls, p.CostMicros, v.CostMicros)
}
