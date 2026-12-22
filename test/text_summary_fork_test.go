package core_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 同一份原文分别在摘要前后分叉。父会话撤回后，两个截点仍须核验原始来源。
func TestTextSummaryFork(t *testing.T) {
	ctx := t.Context()
	m := &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) {
		return ports.ModelResponse{FinishReason: "stop", Content: strings.Repeat("detail", 100)}, nil
	}}
	cfg := withFork(t)
	cfg.Offline, cfg.Model, cfg.Context.TextSummaries = false, m, true
	var denyUser, denyAnswer, denyParent atomic.Bool
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" && a.SourceSessionID == session.SessionID &&
			(a.Role == "user" && denyUser.Load() || a.Role == "assistant" && denyAnswer.Load()) {
			return ports.ErrDenied
		}
		return nil
	}
	cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
		if denyParent.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	for _, id := range []string{"one", "two", "recent"} {
		input(t, h, id)
	}
	before := replay(t, rt)
	raw := submit(t, rt, forkCommand("raw", before.LastSeq)).ChildSessionID
	proposal := ports.ContextEdit{ExpectedSeq: before.LastSeq, BaseVersion: before.Context.Version,
		Turns:   []string{before.Context.TextTurns[0], before.Context.TextTurns[2]},
		Summary: "brief", Meter: &ports.SummaryMeter{ID: "receipt"}}
	edit := h.(api.ContextEditor).EditContext
	seq, err := edit(ctx, proposal)
	if err != nil {
		t.Fatal(err)
	}
	branch := forkCommand("summarized", seq)
	id := submit(t, rt, branch).ChildSessionID
	if _, err := edit(ctx, ports.ContextEdit{ExpectedSeq: seq, BaseVersion: 1, RevertsSeq: seq}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	if v := replay(t, rt); v.Context.Version != 2 || !reflect.DeepEqual(v.Context.Messages, before.Messages) {
		t.Fatal("parent did not restore the original turns")
	}
	resume := func(sid ports.SessionID) (api.AgentHandle, ports.ReplayView) {
		t.Helper()
		handle, err := rt.Resume(ctx, session.TenantID, sid)
		if err != nil {
			t.Fatal(err)
		}
		v, err := rt.Replay(ctx, session.TenantID, sid)
		if err != nil || v.Context.LastEdit != 0 || !reflect.DeepEqual(v.Messages, before.Messages) {
			t.Fatal("invalid seed", sid, err)
		}
		return handle, v
	}
	original, v := resume(raw)
	if v.Context.Version != 0 || v.Context.TextTurns[0] == "" || v.Context.TextTurns[0] == proposal.Turns[0] {
		t.Fatal("missing branch-specific turn reference")
	}
	proposal.ExpectedSeq = v.LastSeq
	if _, err := original.(api.ContextEditor).EditContext(ctx, proposal); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal("parent references accepted by child", err)
	}
	child, active := resume(id)
	if active.Context.Version != 1 || active.Fork == nil || active.Fork.ThroughSeq != seq {
		t.Fatal("summary not preserved in fork")
	}
	if _, err := child.(api.ContextEditor).EditContext(ctx, ports.ContextEdit{ExpectedSeq: active.LastSeq, BaseVersion: 1, RevertsSeq: seq}); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal("child reverted parent edit", err)
	}
	for _, denied := range []*atomic.Bool{&denyUser, &denyAnswer, &denyParent} {
		denied.Store(true)
		for _, sid := range []ports.SessionID{session.SessionID, raw, id} {
			if denied == &denyParent && sid == session.SessionID {
				continue
			}
			if got, err := rt.Replay(ctx, session.TenantID, sid); !errors.Is(err, ports.ErrDenied) || len(got.Messages)+len(got.Context.Messages) != 0 {
				t.Fatal("replay after revocation", sid, err)
			}
		}
		for _, c := range []ports.ControlCommand{branch, forkCommand("blocked", before.LastSeq)} {
			if ack, err := rt.SubmitControl(ctx, c); !errors.Is(err, ports.ErrDenied) || ack != (ports.CommandReceipt{}) {
				t.Fatal("historical fork after revocation", c.ID, err)
			}
		}
		if ack, err := child.Inject(ctx, "continue", ports.InboxEntry{Text: "new"}); !errors.Is(err, ports.ErrDenied) || ack.ID != "" || len(m.requests) != 3 {
			t.Fatal("dispatch after revocation", err)
		}
		denied.Store(false)
	}
	input(t, child, "continue")
	n := len(active.Context.Messages)
	if len(m.requests) != 4 || len(m.requests[3].Messages) != n+1 || !reflect.DeepEqual(m.requests[3].Messages[:n], active.Context.Messages) {
		t.Fatal("child did not continue from the inherited view")
	}
	for _, msg := range active.Context.Messages {
		if msg.Role == "assistant" && strings.Contains(msg.Content, "brief") {
			return
		}
	}
	t.Fatal("missing summary")
}
