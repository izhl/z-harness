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
)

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
