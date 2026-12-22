package core_test

import (
	"context"
	"errors"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

func TestBudgetReview(t *testing.T) {
	for _, mode := range []string{"booked", "token_limit", "cost_limit", "unbooked"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			cfg, m := ledgerModel(t)
			reviewer := "billing"
			cfg.ControlSubject = func(context.Context, ports.ControlCommand) (string, error) { return reviewer, nil }
			cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
			usage := ports.Usage{InputTokens: 40, OutputTokens: 2}
			if mode != "unbooked" {
				m.tokens, cfg.TokenBudget, cfg.MaxTurnTokens = 24, 100, 32
				cfg.Price.InputMicros, cfg.Price.OutputMicros = 1, 2
				if mode == "token_limit" {
					cfg.TokenBudget = 42
				}
				if mode == "cost_limit" {
					cfg.MaxCostMicros = 43
				}
			} else {
				usage = ports.Usage{InputTokens: 1 << 30, OutputTokens: 8}
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			if mode == "unbooked" {
				for _, id := range []string{"a", "b", "c"} {
					input(t, h, id)
				}
			}
			m.respond = func(int, ports.ModelRequest) (ports.ModelResponse, error) {
				r := contextDone()
				r.Usage = usage
				return r, nil
			}
			q := ports.InboxEntry{Text: "charge"}
			original, err := h.Inject(ctx, "usage", q)
			if !errors.Is(err, ports.ErrUnverified) || original.Status != ports.NeedsVerification {
				t.Fatal(original, err)
			}
			calls := len(m.requests)
			before := replay(t, rt)
			records := budgetEvents(t, h, before.LastSeq)
			if len(records["budget/reconciliation-required"]) != 1 {
				t.Fatal("missing original variance")
			}
			d := records["budget/reconciliation-required"][0]
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			v := replay(t, rt)
			review, ok := v.BudgetReviews[d.Attempt]
			if !ok || len(v.BudgetReviews) != 1 || review.Usage != usage || review.Price != cfg.Price || review.CostMicros != d.Cost ||
				review.Tokens != d.Tokens || review.Variance != *d.Variance || review.Variance.Booked != (mode != "unbooked") || review.Result != "" {
				t.Fatal("missing or inconsistent budget review", review)
			}
			c := ports.ControlCommand{TenantID: session.TenantID, SessionID: session.SessionID, ID: "verify", Kind: ports.ReconcileBudget,
				Reference: string(d.Attempt), Conclusion: ports.ConfirmedSuccess, Evidence: "invoice/123"}
			want, status := "reconciled", ports.Interrupted
			switch mode {
			case "unbooked":
				want, status = "unbooked", ports.NeedsVerification
			case "token_limit", "cost_limit":
				want, status = "budget_exhausted", ports.NeedsVerification
			}
			receipt := submit(t, rt, c)
			if receipt.Output != want || receipt.VerifiedBy != reviewer || receipt.Evidence != c.Evidence || receipt.Conclusion != c.Conclusion {
				t.Fatal(receipt)
			}
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			v = replay(t, rt)
			review.Subject, review.Evidence, review.Conclusion, review.Result = reviewer, c.Evidence, c.Conclusion, want
			if v.Status != status || v.Receipts["usage"] != original || v.BudgetReviews[d.Attempt] != review ||
				v.ChargedTokens != before.ChargedTokens || v.CostMicros != before.CostMicros || len(m.requests) != calls ||
				submit(t, rt, c) != receipt || replay(t, rt).LastSeq != v.LastSeq {
				t.Fatal(v, len(m.requests))
			}
			h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			again, err := h.Inject(ctx, "usage", q)
			if err != nil || again != original || len(m.requests) != calls {
				t.Fatal(again, err)
			}
			after := budgetEvents(t, h, replay(t, rt).LastSeq)
			if len(after["budget/settled"]) != len(records["budget/settled"]) || len(after["budget/reconciled"]) != 1 {
				t.Fatal("repeated settlement or review")
			}
			usage = ports.Usage{InputTokens: 3, OutputTokens: 1}
			next, err := h.Inject(ctx, "next", ports.InboxEntry{Text: "next"})
			if status == ports.NeedsVerification {
				if !errors.Is(err, ports.ErrUnverified) || len(m.requests) != calls {
					t.Fatal(next, err)
				}
			} else if err != nil || next.Status != ports.Completed || len(m.requests) != calls+1 || replay(t, rt).ChargedTokens != 46 || replay(t, rt).CostMicros != 49 {
				t.Fatal(next, err, replay(t, rt))
			}
		})
	}
}

// 同一条实扣记录先核验不足，再补充证据。权限、尝试和回执必须分别绑定。
func TestBudgetReviewControls(t *testing.T) {
	ctx := t.Context()
	cfg, m := ledgerModel(t)
	store, _ := approvalConfig(t)
	cfg.Log, cfg.DataDir, cfg.KeyDir = store.Log, "", ""
	checks, denyAt, reviewer := 0, 0, "billing"
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error {
		checks++
		if checks == denyAt {
			return ports.ErrDenied
		}
		return nil
	}
	cfg.ControlSubject = func(context.Context, ports.ControlCommand) (string, error) { return reviewer, nil }
	m.respond = func(int, ports.ModelRequest) (ports.ModelResponse, error) {
		r := contextDone()
		r.Usage = ports.Usage{InputTokens: m.tokens + 1, OutputTokens: 1}
		return r, nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	if _, err := h.Inject(ctx, "usage", ports.InboxEntry{Text: "usage"}); !errors.Is(err, ports.ErrUnverified) {
		t.Fatal(err)
	}
	tail := replay(t, rt).LastSeq
	if _, err := h.(api.ContextEditor).EditContext(ctx, ports.ContextEdit{}); !errors.Is(err, ports.ErrBusy) || replay(t, rt).LastSeq != tail {
		t.Fatal("edit while awaiting budget review", err)
	}
	if err := h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	v := replay(t, rt)
	var id ports.AttemptID
	for k := range v.BudgetReviews {
		id = k
	}
	if id == "" || v.BudgetReviews[id].Variance.Input != 1 || v.BudgetReviews[id].Variance.Tokens != -6 {
		t.Fatal(v)
	}
	c := ports.ControlCommand{TenantID: session.TenantID, SessionID: session.SessionID, ID: "check", Kind: ports.ReconcileBudget,
		Reference: string(id), Conclusion: ports.ConfirmedSuccess, Evidence: "invoice/123"}
	reject := func(bad ports.ControlCommand, want error) {
		t.Helper()
		if got, err := rt.SubmitControl(ctx, bad); !errors.Is(err, want) || got != (ports.CommandReceipt{}) {
			t.Fatal(got, err, want)
		}
	}
	for _, change := range []func(*ports.ControlCommand){
		func(b *ports.ControlCommand) { b.Evidence = " " },
		func(b *ports.ControlCommand) { b.Conclusion = ports.QueryOutcome },
		func(b *ports.ControlCommand) { b.Conclusion = "" },
		func(b *ports.ControlCommand) { b.CallID = "tool" },
		func(b *ports.ControlCommand) { b.Reference = "other" },
		func(b *ports.ControlCommand) { b.Kind = ports.VerifyOutcome },
	} {
		bad := c
		change(&bad)
		reject(bad, ports.ErrInvalidCommand)
	}
	// 取得短租约后撤权。不能交付控制回执或解除阻断。
	denyAt = checks + 2
	reject(c, ports.ErrDenied)
	if now := replay(t, rt); now.Status != ports.NeedsVerification || now.Receipts[c.ID].ID != "" {
		t.Fatal(now)
	}
	pending := c
	pending.ID, pending.Conclusion, pending.Evidence = "waiting", ports.Inconclusive, "ticket/1"
	first := submit(t, rt, pending)
	if first.Output != "inconclusive" || first.Conclusion != ports.Inconclusive {
		t.Fatal(first)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	v = replay(t, rt)
	if v.Status != ports.NeedsVerification || v.BudgetReviews[id].Evidence != pending.Evidence || submit(t, rt, pending) != first {
		t.Fatal(v)
	}
	reject(ports.ControlCommand{TenantID: session.TenantID, SessionID: session.SessionID, ID: "fork", Kind: ports.Fork, ThroughSeq: v.LastSeq}, ports.ErrUnverified)
	// 核清后撤权仍不交付回执。恢复授权后同键只能读回已持久化结果。
	denyAt = checks + 3
	reject(c, ports.ErrDenied)
	v = replay(t, rt)
	if v.Status != ports.Interrupted || v.BudgetReviews[id].Result != "reconciled" || submit(t, rt, c) != v.Receipts[c.ID] || submit(t, rt, pending) != first {
		t.Fatal(v)
	}
	reviewer = "another"
	reject(c, ports.ErrCommandConflict)
	reviewer = "billing"
	c.Evidence = "invoice/other"
	reject(c, ports.ErrCommandConflict)
	c.ID = "late"
	reject(c, ports.ErrInvalidCommand)
	if now := replay(t, rt); now.LastSeq != v.LastSeq || len(m.requests) != 1 {
		t.Fatal(now)
	}
	checkBudgetReviewLog(t, cfg.Log)
}

// 改写业务字段后重算存储摘要，确认拒绝发生在核账校验层。
func checkBudgetReviewLog(t *testing.T, log ports.SessionLog) {
	t.Helper()
	t.Run("missing_decision", func(t *testing.T) {
		s := projection.Empty(session.TenantID, session.SessionID)
		for _, b := range approvalBatches(t, log) {
			var batch []ports.SessionEvent
			for _, e := range b.Events {
				batch = append(batch, ports.SessionEvent{Type: e.Type, Payload: e.Payload})
			}
			if len(batch) == 4 && batch[1].Type == "budget/reconciled" {
				if err := s.CheckProposal(batch[:3]); err != nil {
					t.Fatal(err)
				}
				if err := s.CheckProposal([]ports.SessionEvent{batch[0], batch[2]}); !errors.Is(err, ports.ErrCorrupt) {
					t.Fatal("accepted incomplete review", err)
				}
				return
			}
			for _, e := range batch {
				if err := s.Apply(e); err != nil {
					t.Fatal(err)
				}
			}
		}
		t.Fatal("missing review batch")
	})
	for _, field := range []string{"attempt", "amount", "balance", "evidence", "receipt", "release"} {
		t.Run(field, func(t *testing.T) {
			rd := audit27Log{log, func(b *ports.CommittedBatch) {
				if len(b.Events) != 4 || b.Events[1].Type != "budget/reconciled" || payload(t, b.Events[1]).Review.Result != "reconciled" {
					return
				}
				i := 1
				if field == "receipt" {
					i = 2
				}
				if field == "release" {
					i = 3
				}
				e := &b.Events[i]
				d := payload(t, *e)
				switch field {
				case "attempt":
					d.Attempt = "other"
				case "amount":
					d.Review.CostMicros++
				case "balance":
					d.Budget.SessionLeft++
				case "evidence":
					d.Review.Evidence = "different"
				case "receipt":
					d.Result = "inconclusive"
				case "release":
					e.Type = "session/lease-acquired"
				}
				e.Payload = event.New(e.Type, d).Payload
				e.PayloadHash, _ = ports.PayloadDigest(e.Payload)
				b.BatchHash, _ = ports.BatchDigest(*b)
				if err := ports.ValidateBatch(*b, session.TenantID, session.SessionID, b.FirstSeq-1, 0); err != nil {
					t.Fatal(err)
				}
			}}
			if _, err := projection.Load(t.Context(), rd, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrCorrupt) {
				t.Fatal(err)
			}
		})
	}
}
