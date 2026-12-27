package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/event"
)

func TestInterruptedTaskInbox(t *testing.T) {
	var h api.AgentHandle
	m := &streamModel{send: func(ctx context.Context, _ int, _ func(string) error) (ports.ModelResponse, error) {
		if _, err := h.Inject(ctx, "later", ports.InboxEntry{Mode: ports.FollowUp, Text: "later"}); err != nil {
			t.Error(err)
		}
		return ports.ModelResponse{}, ports.ErrModelProtocol
	}}
	cfg, store := setup(t, m)
	cfg.Task = ports.TaskPolicy{ID: "check", Check: func(context.Context, []ports.Message) ports.TaskAssessment {
		return ports.TaskAssessment{}
	}}
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
	_, h = open(t, cfg)
	if _, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "first"}); !errors.Is(err, ports.ErrModelProtocol) {
		t.Fatal(err)
	}
	// Lose the writer immediately after the second acceptance, before
	// the first request has any durable terminal outcome.
	cfg.Log = cutOccurrence(t, groups(t, store), "command/accepted", 2, nil)
	rt, err := agent.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(context.Background())
	c := ports.ControlCommand{TenantID: "t", SessionID: "s", ID: "drop", Kind: ports.DiscardQueued, Reference: "later"}
	if _, err := rt.SubmitControl(t.Context(), c); !errors.Is(err, ports.ErrInvalidCommand) {
		t.Fatal("discarded before recovery", err)
	}
	h, err = rt.Resume(t.Context(), "t", "s")
	if err != nil {
		t.Fatal(err)
	}
	if err = h.Dispose(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := view(t, rt)
	if before.Status != ports.Interrupted || before.DiscardableInput() != "later" || before.EstimatedAttempts != 1 {
		t.Fatal("lost input or unknown request charge")
	}
	if _, err := rt.SubmitControl(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	v := view(t, rt)
	if len(v.Inbox) != 0 || v.Receipts["later"].Status != ports.Canceled || v.ChargedTokens != before.ChargedTokens ||
		v.Receipts["first"] != before.Receipts["first"] || m.attempts != 1 {
		t.Fatal("repeated or changed interrupted work")
	}
}

func TestTaskBreakpoints(t *testing.T) {
	m := &streamModel{send: func(context.Context, int, func(string) error) (ports.ModelResponse, error) { return done, nil }}
	cfg, store := setup(t, m)
	var clock windowClock
	cfg.Clock = &clock
	cfg.MaxTurnDuration = time.Hour
	cfg.MaxSteps = 3
	checked := 0
	cfg.Task = ports.TaskPolicy{ID: "check/v1", Check: func(_ context.Context, messages []ports.Message) ports.TaskAssessment {
		checked++
		if len(messages) == 0 || messages[0].Content != "work" {
			t.Error("task boundary changed")
		}
		messages[0].Content = "isolated"
		return ports.TaskAssessment{Missing: []ports.TaskItem{{Number: 1, Kind: "read"}}}
	}}
	r, h := open(t, cfg)
	receipt, err := h.Inject(t.Context(), "task", ports.InboxEntry{Text: "work"})
	if err != nil || receipt.Status != ports.Completed || m.attempts != 2 {
		t.Fatal("missing handoff", err)
	}
	history := groups(t, store)
	before := checked
	v := view(t, r)
	if len(v.TaskHistory) != 2 || v.TaskHistory[0].Next == "" || v.TaskHistory[1].Reason != "no_progress" || v.Receipts["task"] != receipt || v.Receipts[v.TaskHistory[0].Next].Status != ports.Completed || checked != before {
		t.Fatal("invalid history or replay invoked checker")
	}
	for _, mode := range []string{"intent", "claimed", "deadline", "sent", "missing", "wrong_input", "wrong_usage", "wrong_receipt", "wrong_boundary"} {
		t.Run(mode, func(t *testing.T) {
			clock.expired.Store(mode == "deadline")
			cfg := cfg
			kind, n := "task/checked", 1
			if mode == "claimed" {
				kind, n = "turn/started", 2
			}
			if mode == "sent" {
				kind, n = "request/dispatched", 2
			}
			cfg.Log = cutOccurrence(t, history, kind, n, func(batch []ports.SessionEvent) []ports.SessionEvent {
				if mode == "missing" {
					return slices.DeleteFunc(batch, func(e ports.SessionEvent) bool { return e.Type == "task/checked" })
				}
				for i, e := range batch {
					var d event.Data
					if json.Unmarshal(e.Payload, &d) != nil {
						t.Fatal("invalid fixture")
					}
					switch {
					case mode == "wrong_input" && e.Type == "command/accepted":
						d.Input.Text = "other"
						d.Digest = event.Digest([]any{"inject", *d.Input})
					case mode == "wrong_usage" && e.Type == "task/checked":
						d.Decision.Steps++
					case mode == "wrong_receipt" && e.Type == "command/executed":
						d.Result = "other"
					case mode == "wrong_boundary" && e.Type == "task/checked":
						d.Decision.Task = "other"
					default:
						continue
					}
					batch[i] = event.New(e.Type, d)
				}
				return batch
			})
			before := m.attempts
			rt, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close(context.Background())
			if mode != "sent" && mode != "deadline" && mode != "intent" && mode != "claimed" {
				if _, err = rt.Resume(t.Context(), "t", "s"); !errors.Is(err, ports.ErrCorrupt) || m.attempts != before {
					t.Fatal("accepted inconsistent history", err)
				}
				return
			}
			for range 2 {
				h, err := rt.Resume(t.Context(), "t", "s")
				if err != nil && !errors.Is(err, ports.ErrLimit) {
					t.Fatal(err)
				}
				if h != nil {
					if err = h.Dispose(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
			}
			v := view(t, rt)
			if v.Task.Feedback != 1 || v.Task.ID != "task" || v.Task.Deadline.Unix() != 3600 || v.Receipts["task"] != receipt {
				t.Fatal("reset the task")
			}
			switch mode {
			case "intent", "claimed":
				if m.attempts != before+1 || v.Task.Steps != 2 || v.TaskHistory[1].Reason != "no_progress" {
					t.Fatal("lost or duplicated intent")
				}
			case "deadline":
				if m.attempts != before || v.Task.Steps != 1 || v.Status != ports.Failed || v.Task.Failure != "deadline" {
					t.Fatal("expired intent dispatched")
				}
			case "sent":
				if m.attempts != before || v.Status != ports.Interrupted || v.EstimatedAttempts != 1 || len(v.TaskHistory) != 1 || v.Task.Attempts[1].Estimated != v.Task.Attempts[1].Reserved {
					t.Fatal("repeated or lost dispatched attempt")
				}
			}
		})
	}
}

func TestGoalBreakpoints(t *testing.T) {
	var clock windowClock
	veto := false
	executed, checks := 0, 0
	m := &streamModel{send: func(_ context.Context, n int, _ func(string) error) (ports.ModelResponse, error) {
		if n == 1 {
			return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{{ID: "r", Name: "read", Arguments: json.RawMessage("{}")}}, Usage: done.Usage}, nil
		}
		return done, nil
	}}
	cfg, store := setup(t, m)
	cfg.Clock = &clock
	cfg.MaxSteps, cfg.MaxTurnDuration = 4, 15*time.Minute
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	cfg.Tools = []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "read", Schema: json.RawMessage(`{"type":"object"}`)}, Version: "1", Class: ports.ReadOnly, Execute: func(context.Context, json.RawMessage) (string, error) {
		executed++
		return "seen", nil
	}}}
	cfg.Hooks = []ports.LoopHook{{PolicyID: "guard/v1", Decide: func(_ context.Context, e ports.HookEvent) (ports.HookDecision, error) {
		if veto && e.Stage == ports.HookModelBefore {
			return ports.HookDeny, nil
		}
		return ports.HookAllow, nil
	}}}
	cfg.Task = ports.TaskPolicy{ID: "pair/v1", Goal: ports.GoalLimits{Items: 2, MaxRounds: 2, MaxRoundSteps: 2}, Check: func(_ context.Context, hist []ports.Message) ports.TaskAssessment {
		checks++
		missing := []ports.TaskItem{{Number: 1, Kind: "read"}, {Number: 2, Kind: "read"}}
		if len(hist) >= 3 && hist[2].Role == "tool" && hist[2].Content == "seen" {
			missing = missing[1:]
		}
		return ports.TaskAssessment{Missing: missing}
	}}
	_, h := open(t, cfg)
	receipt, err := h.Inject(t.Context(), "work", ports.InboxEntry{Text: "read"})
	if err != nil || m.attempts != 3 || executed != 1 || receipt.Status != ports.Completed {
		t.Fatal("incorrect handoff", err)
	}
	history := groups(t, store)
	for _, mode := range []string{"intent", "claim", "expired", "reserved", "sent", "veto", "wrong_receipt", "wrong_round", "wrong_added", "missing_intent", "wrong_item"} {
		t.Run(mode, func(t *testing.T) {
			veto = mode == "veto"
			clock.expired.Store(mode == "expired")
			kind, n := "task/checked", 1
			switch mode {
			case "claim":
				kind, n = "turn/started", 2
			case "reserved":
				kind, n = "budget/reserved", 3
			case "sent":
				kind, n = "request/dispatched", 3
			}
			cfg := cfg
			cfg.Log = cutOccurrence(t, history, kind, n, func(batch []ports.SessionEvent) []ports.SessionEvent {
				if mode == "missing_intent" {
					return batch[:len(batch)-1]
				}
				for i, e := range batch {
					var d event.Data
					if json.Unmarshal(e.Payload, &d) != nil {
						t.Fatal("malformed fixture")
					}
					switch {
					case mode == "wrong_receipt" && e.Type == "command/executed":
						d.Result = "other"
					case mode == "wrong_round" && d.Decision != nil:
						d.Decision.Round++
					case mode == "wrong_added" && d.Decision != nil:
						d.Decision.Added = []int{2}
					case mode == "wrong_item" && d.Decision != nil:
						d.Decision.Missing[0].Number = 3
					default:
						continue
					}
					batch[i] = event.New(e.Type, d)
				}
				return batch
			})
			next, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer next.Close(context.Background())
			before, checked := m.attempts, checks
			if !slices.Contains([]string{"intent", "claim", "expired", "reserved", "sent", "veto"}, mode) {
				if _, err = next.Resume(t.Context(), "t", "s"); !errors.Is(err, ports.ErrCorrupt) || m.attempts != before || checks != checked {
					t.Fatal("accepted damaged handoff", err)
				}
				return
			}
			if v := view(t, next); v.Receipts[receipt.ID] != receipt || checks != checked || m.attempts != before {
				t.Fatal("replay invoked host or lost receipt")
			}
			for range 2 {
				h, err := next.Resume(t.Context(), "t", "s")
				if err != nil && !errors.Is(err, ports.ErrLimit) && !errors.Is(err, ports.ErrDenied) {
					t.Fatal(err)
				}
				if h != nil {
					if err = h.Dispose(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
			}
			v := view(t, next)
			if executed != 1 || v.Task.Goal.Round != 2 || v.Task.Deadline.Unix() != 900 || v.Receipts["work"] != receipt || v.Task.Feedback != 1 || len(v.Inbox) != 0 {
				t.Fatal("lost durable state")
			}
			if mode == "intent" || mode == "claim" {
				if m.attempts != before+1 || v.Task.Steps != 3 || v.TaskHistory[1].Reason != "no_progress" {
					t.Fatal("lost or repeated command")
				}
				return
			}
			if m.attempts != before || len(v.TaskHistory) != 1 || v.Status == ports.Completed {
				t.Fatal("unexpected retry")
			}
			switch mode {
			case "expired":
				if v.Task.Steps != 2 || v.Task.Failure != "deadline" {
					t.Fatal("deadline refreshed")
				}
			case "reserved":
				if a := v.Task.Attempts[2]; a.Dispatched || !a.Settled || a.Charged != 0 || a.Estimated != 0 {
					t.Fatal("unsent reservation charged")
				}
			case "sent", "veto":
				if a := v.Task.Attempts[2]; !a.Dispatched || a.ResponseStarted || !a.Settled || a.Estimated != a.Reserved || a.Charged != a.Reserved {
					t.Fatal("missing conservative charge")
				}
			}
		})
	}
}
