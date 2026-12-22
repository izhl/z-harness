package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

type review26BeforeStart struct {
	*contextModel
	stop func()
}

func (m review26BeforeStart) Send(ctx context.Context, p json.RawMessage, start func() error) (ports.ModelResponse, error) {
	if m.stop != nil {
		m.stop()
	}
	return m.contextModel.Send(ctx, p, start)
}

func TestReview26Crash(t *testing.T) {
	for _, cause := range []string{"window", "budget"} {
		for _, mode := range []string{"no_steering", "steering"} {
			name := cause + "_" + mode
			reason := "context_length_exceeded"
			if cause == "budget" {
				reason = "budget_exceeded"
			}
			t.Run(name, func(t *testing.T) { reviewCrash(t, mode, reason, nil) })
		}
	}
}

// 子进程在派发后、响应头前退出。父进程用同一路由、价格和窗口重新打开。
func crashBeforeResponse(t *testing.T, cfg *api.Options, steering bool) (api.Runtime, *contextModel) {
	t.Helper()
	dir := os.Getenv("Z_HARNESS_CRASH_DIR")
	child := dir != ""
	if !child {
		dir = t.TempDir()
		cmd := exec.Command(os.Args[0], "-test.run=^"+strings.ReplaceAll(t.Name(), "/", "$/^")+"$")
		cmd.Env = append(os.Environ(), "Z_HARNESS_CRASH_DIR="+dir)
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 77 {
			t.Fatal(string(out), err)
		}
	}
	cfg.DataDir = filepath.Join(dir, "data")
	cfg.KeyDir = filepath.Join(dir, "keys")
	cfg.RetryUnknown = true
	cfg.Offline = false
	cfg.MaxTokens = 8
	cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
	if cfg.Failover != nil && !cfg.FailoverWindow.Enabled() {
		cfg.FailoverWindow = cfg.Window
	}
	var h api.AgentHandle
	m := review26BeforeStart{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}}
	if child {
		m.stop = func() {
			if steering {
				r, e := h.Inject(t.Context(), "steer", ports.InboxEntry{Text: "steer", Mode: ports.Steering})
				if e != nil {
					panic(e)
				}
				if r.Ack != "accepted" {
					panic("no ack")
				}
			}
			os.Exit(77)
		}
	}
	cfg.Model = m
	rt := runtimeFor(t, *cfg)
	if child {
		h = create(t, rt)
		r, e := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "ask"})
		t.Fatal(r, e)
	}
	return rt, m.contextModel
}

func reviewCrash(t *testing.T, mode, reason string, fallback *audit27MalformedAdapter) {
	t.Helper()
	cfg := options(t)
	if fallback != nil {
		cfg.Failover = fallback
	} else if reason == "budget_exceeded" {
		cfg.TokenBudget = 100
	} else {
		cfg.Failover = &contextModel{}
		cfg.FailoverWindow = ports.Window{MaxBytes: 1, ByteUpperBound: true}
	}
	rt, m := crashBeforeResponse(t, &cfg, mode == "steering")
	ctx := t.Context()
	before := replay(t, rt)
	if before.Status != ports.Running || before.ChargedTokens != 0 || len(before.Messages) != 1 || (mode == "steering") != (len(before.Inbox) == 1) {
		t.Fatal(before)
	}
	status := ports.Interrupted
	if reason == "canceled" {
		status = ports.Canceled
	}
	for i := range 2 {
		if i != 0 {
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
		}
		h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		v := replay(t, rt)
		r := v.Receipts["first"]
		if r.Ack != "executed" || r.Status != status || v.Status != r.Status || len(m.requests) != 0 || !reflect.DeepEqual(v.Inbox, before.Inbox) || !reflect.DeepEqual(v.Messages, before.Messages) || v.EstimatedAttempts != 1 || mode == "steering" && v.Receipts["steer"] != before.Receipts["steer"] {
			t.Fatal(v, len(m.requests))
		}
		again, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "ask"})
		if err != nil || again != r || replay(t, rt).LastSeq != v.LastSeq {
			t.Fatal(again, err)
		}
		records := budgetEvents(t, h, v.LastSeq)
		if i == 0 {
			assertRefusalGuard(t, h, v.LastSeq)
		}
		for _, kind := range []string{"budget/reserved", "request/attempt-started", "request/dispatched", "request/failed", "request/usage-recorded", "budget/settled", "request/attempt-ended", "step/ended", "recovery/turn-closed", "turn/ended", "command/executed"} {
			if len(records[kind]) != 1 {
				t.Fatalf("%s count %d", kind, len(records[kind]))
			}
		}
		refusal, end, settled := records["request/failed"][0], records["request/attempt-ended"][0], records["budget/settled"][0]
		if !refusal.ValidRejection() || refusal.Basis != "outcome_unknown" || refusal.Reason != reason ||
			end.Retry || end.Reason != refusal.Basis || end.Attempt != refusal.Attempt || settled.Attempt != end.Attempt ||
			!settled.Estimated || settled.Tokens != records["budget/reserved"][0].Tokens || v.ChargedTokens != settled.Tokens ||
			records["turn/ended"][0].Reason != event.TurnReason(reason) {
			t.Fatal(refusal, end, settled)
		}
		if fallback != nil && (fallback.prepared != 1 || len(fallback.requests) != 0 || v.ChargedTokens != 69 ||
			refusal.Route != "fallback" || refusal.Preflight == nil || refusal.Preflight.Stage != "prepare" ||
			refusal.Window.WireBytes != -1 || refusal.Window.Window != cfg.FailoverWindow) {
			t.Fatal(refusal, fallback.prepared, len(fallback.requests), v.ChargedTokens)
		}
		for _, d := range records["policy/decision-recorded"] {
			if d.Result == "resume_next_step" {
				t.Fatal(d)
			}
		}
		if fallback != nil {
			t.Logf("resume=%d status=%s receipt=%s/%s replay_equal=%t inbox=%d basis=%s refusal=%s/%s wire_bytes=%d prepared=%d dispatches=%d settlements=%d charged=%d",
				i+1, v.Status, r.Ack, r.Status, again == r, len(v.Inbox), end.Reason, refusal.Route, refusal.Reason, refusal.Window.WireBytes,
				fallback.prepared, len(records["request/dispatched"]), len(records["budget/settled"]), v.ChargedTokens)
		}
	}
}

// 重建到关键批次之前。同一批前投影可反复试验，不能因校验发布半批事实。
func assertRefusalGuard(t *testing.T, h api.AgentHandle, n ports.EventSeq) {
	t.Helper()
	sub, err := h.Subscribe(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	s := projection.Empty(session.TenantID, session.SessionID)
	var batch []ports.SessionEvent
	for range n {
		e, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		next := ports.SessionEvent{Type: e.Type, Payload: e.Payload}
		if e.Type == "request/failed" || len(batch) != 0 {
			batch = append(batch, next)
		} else if err = s.Apply(next); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.CheckProposal(batch); err != nil {
		t.Fatal(err)
	}
	reject := func(events []ports.SessionEvent) {
		t.Helper()
		if err := s.CheckProposal(events); !errors.Is(err, ports.ErrCorrupt) {
			t.Fatal("accepted inconsistent batch", err)
		}
	}
	reject(append(batch, event.New("policy/decision-recorded", event.Data{Command: s.Turn, Result: "resume_next_step"})))
	for i, e := range batch {
		switch e.Type {
		case "request/failed":
			var d event.Data
			if err := json.Unmarshal(e.Payload, &d); err != nil {
				t.Fatal(err)
			}
			if p := d.Preflight; p != nil && p.Stage == "prepare" {
				// 即便重算了拒绝摘要，也不能把准备失败绑定到另一个逻辑请求。
				p.LogicalHash = event.Digest("different")
				d.Window.Fingerprint = p.Fingerprint(d.Route, *d.Window)
				d.Digest = d.RejectionDigest()
				forged := append([]ports.SessionEvent(nil), batch...)
				forged[i] = event.New(e.Type, d)
				reject(forged)
			}
		case "request/attempt-ended", "budget/settled", "budget/reconciliation-required", "step/ended", "turn/ended", "command/executed":
			reject(append(batch[:i:i], batch[i+1:]...))
		}
	}
	// 即使篡改计量和结算使二者相同，也必须根据原始用量及价格重算。
	changed := append([]ports.SessionEvent(nil), batch...)
	for i, e := range changed {
		switch e.Type {
		case "request/usage-recorded", "budget/settled", "budget/reconciliation-required":
			var d event.Data
			if err := json.Unmarshal(e.Payload, &d); err != nil {
				t.Fatal(err)
			}
			d.Cost++
			changed[i] = event.New(e.Type, d)
		}
	}
	reject(changed)
	if err = s.CheckProposal(batch); err != nil || s.Turn == "" || s.Reservation == 0 {
		t.Fatal("projection changed during validation", err)
	}
}

func budgetEvents(t *testing.T, h api.AgentHandle, n ports.EventSeq) map[string][]event.Data {
	t.Helper()
	sub, err := h.Subscribe(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	records := make(map[string][]event.Data)
	for range n {
		ev, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var d event.Data
		if err = json.Unmarshal(ev.Payload, &d); err != nil {
			t.Fatal(err)
		}
		records[ev.Type] = append(records[ev.Type], d)
	}
	return records
}
func TestReview26Cost(t *testing.T) {
	for _, limit := range []string{"bounded", "wide", "uncapped"} {
		t.Run(limit, func(t *testing.T) {
			cfg := options(t)
			m := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}, tokens: 1 << 30}
			cfg.Model = m
			cfg.Offline = false
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			cfg.TokenBudget = 1 << 33
			cfg.MaxTokens = 8
			cfg.Price = ports.Price{InputMicros: 1 << 30, OutputMicros: 1 << 30, Currency: "USD", Source: "test"}
			cfg.MaxCostMicros = 1<<63 - 1
			if limit == "bounded" {
				cfg.MaxCostMicros = 1 << 62
			}
			if limit == "uncapped" {
				cfg.MaxCostMicros = 0
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			for _, name := range []string{"a", "b", "c", "d"} {
				r, e := h.Inject(t.Context(), ports.CommandID(name), ports.InboxEntry{Text: "ok"})
				t.Log("inject", r, e)
				v := replay(t, rt)
				if name == "d" {
					if len(m.requests) != 3 || len(v.Messages) != 6 || v.CostMicros != 3*((1<<30)+8)*(1<<30) || v.ChargedTokens != 3*((1<<30)+8) {
						t.Fatal(v)
					}
					records := budgetEvents(t, h, v.LastSeq)
					if len(records["request/envelope-recorded"]) != 3 || len(records["request/failed"]) != 1 || !records["request/failed"][0].ValidRejection() || records["request/failed"][0].Result != "cost_micros" {
						t.Fatal("rejection did not precede B1")
					}
				}
				if name != "d" && e != nil {
					t.Fatal("expected three admitted commands", e)
				}
				if name == "d" && (!errors.Is(e, ports.ErrLimit) || r.Status != ports.Failed) {
					t.Fatal("fourth turn should exceed configured amount")
				}
			}
		})
	}
}

// 动作 A 正常结束后，已排队的长输入 B 应被预算拒绝。C 只能在允许的领取点启动。
func TestReviewQueueAfterLimit(t *testing.T) {
	for _, mode := range []ports.InputMode{ports.FollowUp, ports.Steering, "normal"} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := t.Context()
			seen, release := make(chan struct{}), make(chan struct{})
			m := &contextModel{respond: func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
				if n == 1 {
					close(seen)
					select {
					case <-release:
					case <-ctx.Done():
						return ports.ModelResponse{}, ctx.Err()
					}
				}
				return contextDone(), nil
			}}
			cfg := withFork(t)
			cfg.Offline, cfg.Model, cfg.MaxTokens, cfg.TokenBudget = false, m, 8, 600
			bMode, bText := mode, strings.Repeat("x", 1000)
			if mode == "normal" {
				bMode, bText = ports.FollowUp, "short"
				cfg.TokenBudget = 5000
			}
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			type result struct {
				r ports.CommandReceipt
				e error
			}
			done := make(chan result, 1)
			go func() { r, err := h.Inject(ctx, "a", ports.InboxEntry{Text: "ok"}); done <- result{r, err} }()
			select {
			case <-seen:
			case out := <-done:
				t.Fatal(out)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			b, err1 := h.Inject(ctx, "b", ports.InboxEntry{Text: bText, Mode: bMode})
			c, err2 := h.Inject(ctx, "c", ports.InboxEntry{Text: "later", Mode: ports.FollowUp})
			close(release)
			out := <-done
			if err1 != nil || err2 != nil || b.Ack != "accepted" || c.Ack != "accepted" {
				t.Fatal(err1, err2, b, c)
			}
			if mode == "normal" {
				awaitExecution(t, h, "c")
			} else {
				awaitExecution(t, h, "b")
			}
			before := replay(t, rt)
			t.Logf("before A=%s returned=%s err=%v B=%s C=%s inbox=%d sends=%d charged=%d", before.Receipts["a"].Status, out.r.Status, out.e, before.Receipts["b"].Status, before.Receipts["c"].Ack, len(before.Inbox), len(m.requests), before.ChargedTokens)
			if mode == "normal" {
				if out.e != nil || out.r.Status != ports.Completed || len(m.requests) != 3 || len(before.Inbox) != 0 || before.Receipts["c"].Status != ports.Completed {
					t.Fatal("natural stop did not run all follow-ups")
				}
			} else if (mode == ports.Steering && !errors.Is(out.e, ports.ErrLimit)) || before.Receipts["b"].Status != ports.Failed || len(m.requests) != 1 || len(before.Inbox) != 1 || before.Inbox[0].ID != "c" {
				t.Fatal("fixture")
			}
			if mode == ports.FollowUp && out.r.Status == ports.Completed && out.e != nil {
				t.Error("A completed but Inject returned B's error")
			}
			for range 2 {
				if err := rt.Close(ctx); err != nil {
					t.Fatal(err)
				}
				rt = runtimeFor(t, cfg)
				var err error
				h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				again, err := h.Inject(ctx, "c", ports.InboxEntry{Text: "later", Mode: ports.FollowUp})
				if err != nil || again != before.Receipts["c"] {
					t.Error(again, err)
				}
				after := replay(t, rt)
				if !reflect.DeepEqual(before.Inbox, after.Inbox) || before.ChargedTokens != after.ChargedTokens || before.CostMicros != after.CostMicros {
					t.Error("unexpected queue or budget drift")
				}
				t.Logf("after C=%s status=%s inbox=%d sends=%d charged=%d", after.Receipts["c"].Ack, after.Receipts["c"].Status, len(after.Inbox), len(m.requests), after.ChargedTokens)
				if mode == "normal" {
					if len(m.requests) != 3 || len(after.Inbox) != 0 || after.ChargedTokens != before.ChargedTokens {
						t.Fatal("unexpected redelivery")
					}
				} else if len(m.requests) != 1 || len(after.Inbox) != 1 || after.Receipts["c"].Ack != "accepted" {
					t.Error("non-natural stop followed by implicit dispatch on Resume")
				}
			}
			if mode != "normal" {
				got, err := h.Inject(ctx, "fresh", ports.InboxEntry{Text: "fresh"})
				awaitExecution(t, h, "c")
				v := replay(t, rt)
				if err != nil || got.Status != ports.Completed || len(m.requests) != 3 || len(v.Inbox) != 0 || v.Receipts["c"].Status != ports.Completed || got.Seq >= v.Receipts["c"].Seq {
					t.Fatal(got, err, v)
				}
			}

		})
	}
}

func ledgerModel(t *testing.T) (api.Options, *meteredModel) {
	t.Helper()
	m := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}, tokens: (1 << 30) - 8}
	cfg := options(t)
	cfg.Offline, cfg.Model, cfg.TokenBudget, cfg.MaxTokens = false, m, 1<<33, 8
	cfg.Window = ports.Window{MaxBytes: 4096}
	cfg.Price = ports.Price{InputMicros: 1 << 30, OutputMicros: 1 << 30, Currency: "USD", Source: "test"}
	return cfg, m
}

func TestLedgerBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int64
		count int
	}{{"exact", 1 << 62, 4}, {"one_micro_short", 1<<62 - 1, 3}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, m := ledgerModel(t)
			cfg.MaxCostMicros = tc.limit
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			for _, id := range []string{"a", "b", "c", "d"}[:tc.count] {
				if _, err := h.Inject(t.Context(), ports.CommandID(id), ports.InboxEntry{Text: "ok"}); err != nil {
					t.Fatal(err)
				}
			}
			r, err := h.Inject(t.Context(), "over", ports.InboxEntry{Text: "over"})
			v := replay(t, rt)
			if !errors.Is(err, ports.ErrLimit) || r.Status != ports.Failed || len(m.requests) != tc.count || v.CostMicros != int64(tc.count)<<60 || v.ChargedTokens != int64(tc.count)<<30 {
				t.Fatal(r, err, v)
			}
		})
	}
}

func TestUsageReconciliation(t *testing.T) {
	for _, mode := range []string{"over_reservation", "ledger_full", "more_expensive_output", "input_only"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			cfg, m := ledgerModel(t)
			usage := ports.Usage{InputTokens: 1 << 30, OutputTokens: 8}
			if mode == "input_only" {
				usage = ports.Usage{InputTokens: m.tokens + 1, OutputTokens: 1}
			}
			if mode == "more_expensive_output" {
				cfg.Price.InputMicros = 0
				usage = ports.Usage{InputTokens: 1, OutputTokens: 9}
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			if mode == "ledger_full" {
				for _, id := range []string{"a", "b", "c"} {
					if _, err := h.Inject(ctx, ports.CommandID(id), ports.InboxEntry{Text: "ok"}); err != nil {
						t.Fatal(err)
					}
				}
			}
			before := replay(t, rt)
			m.respond = func(int, ports.ModelRequest) (ports.ModelResponse, error) {
				d := contextDone()
				d.Usage = usage
				return d, nil
			}
			q := ports.InboxEntry{Text: "usage"}
			r, err := h.Inject(ctx, "usage", q)
			if !errors.Is(err, ports.ErrUnverified) || r.Status != ports.NeedsVerification {
				t.Fatal(r, err)
			}
			calls := len(m.requests)
			tokens := int64(usage.InputTokens + usage.OutputTokens)
			cost := int64(usage.InputTokens)*cfg.Price.InputMicros + int64(usage.OutputTokens)*cfg.Price.OutputMicros
			wantTokens, wantCost, settled := tokens, cost, 1
			if mode == "ledger_full" {
				wantTokens, wantCost, settled = before.ChargedTokens, before.CostMicros, 3
			}
			for i := range 2 {
				if i > 0 {
					if err := rt.Close(ctx); err != nil {
						t.Fatal(err)
					}
					rt = runtimeFor(t, cfg)
					h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
					if err != nil {
						t.Fatal(err)
					}
				}
				if _, err := h.Inject(ctx, "blocked", ports.InboxEntry{Text: "x"}); !errors.Is(err, ports.ErrUnverified) {
					t.Fatal(err)
				}
				if again, err := h.Inject(ctx, "usage", q); err != nil || again != r {
					t.Fatal(again, err)
				}
				v := replay(t, rt)
				if v.Status != ports.NeedsVerification || v.ChargedTokens != wantTokens || v.CostMicros != wantCost || calls != len(m.requests) {
					t.Fatal(v)
				}
				if i == 0 {
					assertRefusalGuard(t, h, v.LastSeq)
				}
				records := budgetEvents(t, h, v.LastSeq)
				pending := records["budget/reconciliation-required"]
				if len(pending) != 1 || len(records["budget/settled"]) != settled || len(records["request/attempt-ended"]) != calls || len(records["request/dispatched"]) != calls {
					t.Fatal("missing or duplicate accounting evidence")
				}
				d := pending[0]
				reserved := records["budget/reserved"][calls-1]
				if d.Variance == nil || d.Variance.Cost != cost-reserved.Cost || d.Variance.Tokens != tokens-reserved.Tokens ||
					d.Variance.Input != int64(usage.InputTokens-m.tokens) || d.Variance.Output != int64(usage.OutputTokens-cfg.MaxTokens) || d.Variance.Booked != (mode != "ledger_full") {
					t.Fatal(d.Variance)
				}
				if d.Usage == nil || *d.Usage != usage || d.Price == nil || *d.Price != cfg.Price || d.Cost != cost || d.Tokens != tokens || d.Code == "" || d.Status != ports.NeedsVerification {
					t.Fatal(d)
				}
			}
		})
	}
}

// 不需要构造 2^62 条历史事件就可以覆盖近边界的会话、轮次及费用余额。
func TestRepresentableRemainders(t *testing.T) {
	const limit int64 = 1<<63 - 1
	const exact = limit - (event.LedgerLimit - 10)
	price := ports.Price{InputMicros: 1, OutputMicros: 1}
	w := ports.WindowEvidence{Method: ports.TokensExact, InputTokens: 2, OutputTokens: 8}
	for _, bucket := range []string{"session_tokens", "turn_tokens", "cost_micros"} {
		b := event.Budget{SessionLimit: limit, TurnLimit: limit, CostLimit: limit, SessionLeft: exact, TurnLeft: exact, CostLeft: exact}
		if _, _, err := b.Reserve(w, price); err != nil {
			t.Fatal(err)
		}
		switch bucket {
		case "session_tokens":
			b.SessionLeft--
		case "turn_tokens":
			b.TurnLeft--
		case "cost_micros":
			b.CostLeft--
		}
		tokens, cost, err := b.Reserve(w, price)
		if !errors.Is(err, ports.ErrLimit) || b.Exceeded(tokens, cost) != bucket {
			t.Fatal(bucket, err)
		}
	}
	if _, _, ok := event.Totals(2, 8, ports.Price{InputMicros: limit}); ok {
		t.Fatal("unchecked price")
	}
	if _, _, ok := event.Totals(limit, 8, price); ok {
		t.Fatal("unchecked usage")
	}
}

// 保留队列的主动取消不会启动旧输入。新一轮的步骤边界先处理 Steering，再按顺序处理 FollowUp。
func TestQueueAfterCancellation(t *testing.T) {
	ctx := t.Context()
	cfg := options(t)
	cfg.Offline = false
	started := make(chan struct{})
	var calls int
	cfg.Model = modelFunc(func(ctx context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
		if err := start(); err != nil {
			return ports.ModelResponse{}, err
		}
		calls++
		if calls == 1 {
			close(started)
			<-ctx.Done()
			return ports.ModelResponse{}, ctx.Err()
		}
		return contextDone(), nil
	})
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	done := make(chan error, 1)
	go func() { _, err := h.Inject(ctx, "a", ports.InboxEntry{Text: "a"}); done <- err }()
	select {
	case <-started:
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	queue := func(id ports.CommandID, mode ports.InputMode) {
		t.Helper()
		r, err := h.Inject(ctx, id, ports.InboxEntry{Text: string(id), Mode: mode})
		if err != nil || r.Ack != "accepted" {
			t.Fatal(r, err)
		}
	}
	queue("first", ports.FollowUp)
	queue("steer", ports.Steering)
	if _, err := h.Cancel(ctx, "stop", ports.CancelOptions{Target: "a", KeepInbox: true}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	before := replay(t, rt)
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	var err error
	h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	queue("second", ports.FollowUp)
	v := replay(t, rt)
	if calls != 1 || v.Status != ports.Canceled || before.ChargedTokens != v.ChargedTokens || len(v.Inbox) != 3 || !reflect.DeepEqual(v.Inbox[:2], before.Inbox) {
		t.Fatal(v)
	}
	r, err := h.Inject(ctx, "fresh", ports.InboxEntry{Text: "fresh"})
	awaitExecution(t, h, "second")
	v = replay(t, rt)
	if err != nil || r.Status != ports.Completed || calls != 5 || len(v.Inbox) != 0 {
		t.Fatal(r, err, v)
	}
	var order []string
	for _, m := range v.Messages {
		if m.Role == "user" {
			order = append(order, m.Content)
		}
	}
	if strings.Join(order, ",") != "a,fresh,steer,first,second" {
		t.Fatal(order)
	}
}
