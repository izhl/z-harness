package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

func TestRoundBudgetEvidence(t *testing.T) {
	for _, mode := range []string{"blocked", "missing", "added", "balance", "next"} {
		t.Run(mode, func(t *testing.T) {
			m := &streamModel{send: func(context.Context, int, func(string) error) (ports.ModelResponse, error) { return done, nil }}
			cfg, store := setup(t, m)
			cfg.MaxSteps, cfg.MaxTurnDuration = 4, time.Minute
			cfg.TokenBudget = 2000
			cfg.Window = ports.Window{MaxBytes: 1 << 20, ByteUpperBound: true}
			cfg.Task = ports.TaskPolicy{ID: "goal", Goal: ports.GoalLimits{Items: 2, MaxRounds: 2, MaxRoundSteps: 2}, Check: func(context.Context, []ports.Message) ports.TaskAssessment {
				a := ports.TaskAssessment{Missing: []ports.TaskItem{{Number: 2, Kind: "read"}}}
				// A host veto may use the same reason. It cannot prove progress.
				if mode == "blocked" {
					a.Blocked = "budget_exceeded"
				}
				return a
			}}
			rt, h := open(t, cfg)
			if _, err := h.Inject(t.Context(), "work", ports.InboxEntry{Text: "inspect"}); err != nil {
				t.Fatal(err)
			}
			v := view(t, rt)
			if len(v.TaskHistory) != 1 || v.TaskHistory[0].Reason != "budget_exceeded" || v.TaskHistory[0].Next != "" || m.attempts != 1 {
				t.Fatal("unexpected stop")
			}
			if mode == "blocked" {
				if len(v.Task.Goal.Reached) != 0 || len(v.TaskHistory[0].Added) != 0 {
					t.Fatal("credited invalid assessment")
				}
				return
			}
			if !slices.Equal(v.Task.Goal.Reached, []int{1}) {
				t.Fatal("lost progress")
			}
			cfg.Log = cutOccurrence(t, groups(t, store), "task/checked", 1, func(batch []ports.SessionEvent) []ports.SessionEvent {
				i := len(batch) - 1
				var d event.Data
				if json.Unmarshal(batch[i].Payload, &d) != nil || d.Budget == nil || d.Decision == nil || d.Reason != "" {
					t.Fatal("missing round budget")
				}
				switch mode {
				case "missing":
					d.Budget = nil
				case "added":
					d.Decision.Added = nil
				case "balance":
					d.Budget.SessionLeft++
				case "next":
					d.Decision.Next = "unearned"
				}
				batch[i] = event.New("task/checked", d)
				return batch
			})
			next, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer next.Close(context.Background())
			if _, err = next.Replay(t.Context(), "t", "s"); !errors.Is(err, ports.ErrCorrupt) {
				t.Fatal("invalid stop accepted", err)
			}
			if _, err = next.Resume(t.Context(), "t", "s"); !errors.Is(err, ports.ErrCorrupt) || m.attempts != 1 {
				t.Fatal("invalid stop resumed", err)
			}
		})
	}
}

// Re-sign each assessment with its changed budget so the negative cases
// must fail across events, independently of the digest check.
func TestRoundReservation(t *testing.T) {
	m := &streamModel{send: func(_ context.Context, n int, _ func(string) error) (ports.ModelResponse, error) {
		if n == 1 {
			return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{{ID: "r", Name: "read", Arguments: json.RawMessage("{}")}}, Usage: done.Usage}, nil
		}
		return done, nil
	}}
	cfg, log := setup(t, m)
	cfg.TokenBudget, cfg.MaxTurnDuration = 10000, time.Minute
	cfg.Price = ports.Price{InputMicros: 3, OutputMicros: 7, Currency: "USD", Source: "test"}
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	cfg.Tools = []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "read", Schema: json.RawMessage(`{"type":"object"}`)}, Class: ports.ReadOnly, Version: "1", Execute: func(context.Context, json.RawMessage) (string, error) { return "ok", nil }}}
	cfg.Window = ports.Window{MaxBytes: 1 << 20, ByteUpperBound: true}
	a := ports.TaskAssessment{Missing: []ports.TaskItem{{Number: 2, Kind: "read"}}}
	cfg.Task = ports.TaskPolicy{ID: "pair", PauseAfterRound: true, Goal: ports.GoalLimits{Items: 2, MaxRounds: 2, MaxRoundSteps: 3}, Check: func(context.Context, []ports.Message) ports.TaskAssessment { return a }}
	rt, h := open(t, cfg)
	if _, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "sample"}); err != nil {
		t.Fatal(err)
	}
	hist := groups(t, log)
	var tail ports.EventSeq
	for _, b := range hist {
		if slices.Contains(names(b), "task/checked") {
			tail = b.FirstSeq - 1
			break
		}
	}
	s, err := projection.LoadThrough(t.Context(), log, "t", "s", nil, tail)
	if err != nil {
		t.Fatal(err)
	}
	v := view(t, rt)
	if v.PendingGoalRound() == "" || s.ChargedTokens != 5 || s.TurnTokens != 5 || s.CostMicros != 23 || v.ChargedTokens != 10 || v.CostMicros != 46 {
		t.Fatal("invalid control", v.TaskHistory, s.ChargedTokens, s.TurnTokens, s.CostMicros)
	}
	out := int64(s.Logical.MaxTokens)
	_, cost, ok := event.Totals(s.Reservation-out, out, cfg.Price)
	if !ok || cost <= 23 || s.Reservation <= 5 {
		t.Fatal("invalid quote")
	}
	for _, mode := range []string{"session", "turn", "cost", "session_short", "turn_short", "cost_short", "turn_impossible", "next_exact", "next_short", "wrong_balance", "digest", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			var want error = ports.ErrCorrupt
			if mode == "session" || mode == "turn" || mode == "cost" || mode == "next_short" || mode == "legacy" {
				want = nil
			}
			local := cfg
			local.Log = cutOccurrence(t, hist, "task/checked", 1, func(batch []ports.SessionEvent) []ports.SessionEvent {
				batch = batch[:len(batch)-1]
				i := len(batch) - 1
				var d event.Data
				if batch[i].Type != "task/checked" || json.Unmarshal(batch[i].Payload, &d) != nil || d.Decision.Next == "" {
					t.Fatal("missing pause")
				}
				d.Decision.Status, d.Decision.Reason, d.Decision.Next = "blocked", "budget_exceeded", ""
				b := event.Budget{Hard: true, SessionLimit: 10000, TurnLimit: 10000}
				switch mode {
				case "session", "digest", "wrong_balance":
					b.SessionLimit = s.ChargedTokens + s.Reservation
				case "session_short":
					b.SessionLimit = s.ChargedTokens + s.Reservation - 1
				case "turn":
					b.TurnLimit = s.TurnTokens + s.Reservation
				case "turn_short":
					b.TurnLimit = s.TurnTokens + s.Reservation - 1
				case "turn_impossible":
					b.TurnLimit = 1
				case "cost":
					b.CostLimit = s.CostMicros + cost
				case "cost_short":
					b.CostLimit = s.CostMicros + cost - 1
				case "next_exact":
					b.SessionLimit = v.ChargedTokens + 2*s.Reservation
				case "next_short":
					b.SessionLimit = v.ChargedTokens + 2*s.Reservation - 1
				}
				b.SessionLeft, b.TurnLeft, b.CostLeft = b.SessionLimit-v.ChargedTokens, b.TurnLimit-v.ChargedTokens, b.CostLimit-v.CostMicros
				if mode == "wrong_balance" {
					b.SessionLeft++
				}
				d.Budget = &b
				assessment := a
				if mode == "legacy" {
					d.Budget = nil
					d.Reason, assessment.Blocked = "budget_exceeded", "budget_exceeded"
					d.Decision.Added = nil
				}
				if mode != "digest" {
					d.Digest = s.TaskAnchor(assessment, d.Budget)
				}
				batch[i] = event.New("task/checked", d)
				if err := s.CheckProposal(batch); !errors.Is(err, want) {
					t.Errorf("proposal got %v, want %v", err, want)
				}
				return batch
			})
			r, err := agent.New(local)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(context.Background())
			got, err := r.Replay(t.Context(), "t", "s")
			if !errors.Is(err, want) {
				t.Errorf("replay got %v, want %v", err, want)
			}
			if _, err = r.Resume(t.Context(), "t", "s"); !errors.Is(err, want) || m.attempts != 2 {
				t.Errorf("resume got %v, want %v, sends %d", err, want, m.attempts)
			}
			if want == nil {
				added := []int{1}
				if mode == "legacy" {
					added = nil
				}
				for _, current := range []ports.ReplayView{got, view(t, r)} {
					if len(current.TaskHistory) != 1 || current.TaskHistory[0].Reason != "budget_exceeded" || !slices.Equal(current.TaskHistory[0].Added, added) || !slices.Equal(current.Task.Goal.Reached, added) || current.PendingGoalRound() != "" || current.ChargedTokens != 10 || current.CostMicros != 46 {
						t.Fatal("changed budget history", current.TaskHistory)
					}
				}
			}
		})
	}
}

// An actual overrun can leave a negative balance. It goes through the
// reconciliation path and cannot create a successful task assessment.
func TestRoundOverReservation(t *testing.T) {
	m := &streamModel{send: func(context.Context, int, func(string) error) (ports.ModelResponse, error) {
		return ports.ModelResponse{FinishReason: "stop", Usage: ports.Usage{InputTokens: 2000, OutputTokens: 1}}, nil
	}}
	cfg, _ := setup(t, m)
	cfg.TokenBudget = 2000
	cfg.Window = ports.Window{MaxBytes: 1 << 20, ByteUpperBound: true}
	cfg.Task = ports.TaskPolicy{ID: "pair", Goal: ports.GoalLimits{Items: 2, MaxRounds: 2, MaxRoundSteps: 3},
		Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
	rt, h := open(t, cfg)
	receipt, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "sample"})
	if !errors.Is(err, ports.ErrUnverified) || !errors.Is(err, ports.ErrLimit) || receipt.Status != ports.NeedsVerification {
		t.Fatal(receipt.Status, err)
	}
	before := view(t, rt)
	if before.ChargedTokens != 2001 || len(before.BudgetReviews) != 1 || len(before.TaskHistory) != 0 || len(before.Task.Goal.Reached) != 0 || before.PendingGoalRound() != "" {
		t.Fatal("overrun credited or lost")
	}
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	r, err := agent.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if _, err := r.Resume(t.Context(), "t", "s"); err != nil {
		t.Fatal(err)
	}
	after := view(t, r)
	if after.Status != ports.NeedsVerification || after.ChargedTokens != before.ChargedTokens || len(after.BudgetReviews) != 1 || m.attempts != 1 {
		t.Fatal("changed overrun on recovery")
	}
}
