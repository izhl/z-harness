package agent_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
)

func TestTaskDeadlineCause(t *testing.T) {
	for _, mode := range []string{"before", "flight", "request", "budget", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			var requests atomic.Int32
			entered, disconnected := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if _, err := io.Copy(io.Discard, r.Body); err != nil || requests.Add(1) != 1 {
					t.Error("unexpected request")
					return
				}
				close(entered)
				select {
				case <-r.Context().Done():
					close(disconnected)
				case <-time.After(6 * time.Second):
					t.Error("client did not disconnect")
				}
			}))
			defer server.Close()
			cfg, store := setup(t, nil)
			cfg.Model = nil
			cfg.MaxTurnDuration = time.Minute
			cfg.HTTP = &ports.HTTPOptions{Endpoint: server.URL + "/chat", Model: "local"}
			cfg.Task = ports.TaskPolicy{ID: "pair", Goal: ports.GoalLimits{Items: 1, MaxRounds: 2, MaxRoundSteps: 2}, Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
			reason, expected, status := "deadline", ports.ErrLimit, ports.Failed
			switch mode {
			case "before":
				clock := &windowClock{}
				cfg.Clock = clock
				cfg.HTTP.APIKey = func(context.Context) (string, error) { clock.expired.Store(true); return "synthetic", nil }
			case "flight":
				cfg.MaxTurnDuration = 650 * time.Millisecond
			case "request":
				cfg.HTTP.Timeout = 650 * time.Millisecond
				reason, expected = "request_timeout", context.DeadlineExceeded
			case "budget":
				cfg.TokenBudget = 1
				cfg.Window = ports.Window{MaxBytes: 1 << 20, ByteUpperBound: true}
				reason = "budget_exceeded"
			case "cancel":
				reason, expected, status = "canceled", context.Canceled, ports.Canceled
			}
			rt, h := open(t, cfg)
			result := make(chan error, 1)
			go func() { _, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "inspect"}); result <- err }()
			sent := mode != "budget" && mode != "before"
			if sent {
				select {
				case <-entered:
				case err := <-result:
					t.Fatal("stopped before dispatch", err)
				case <-time.After(5 * time.Second):
					t.Fatal("missing request")
				}
				if mode == "cancel" {
					if err := rt.(api.LiveRuntime).CancelActive(t.Context(), "t", "s", "stop"); err != nil {
						t.Fatal(err)
					}
				}
				select {
				case <-disconnected:
				case <-time.After(5 * time.Second):
					t.Fatal("request still active")
				}
			}
			if err := <-result; !errors.Is(err, expected) {
				t.Fatal("wrong error", err)
			}
			v := view(t, rt)
			if v.Task.Failure != reason || v.Status != status || v.Receipts["first"].Status != status || len(v.Inbox) != 0 || len(v.TaskHistory) != 0 || v.Task.ToolDispatches != 0 {
				t.Fatal("wrong terminal state", v.Status, v.Task.Failure)
			}
			var settlements int
			for _, group := range groups(t, store) {
				for _, e := range group.Events {
					if e.Type == "budget/settled" {
						settlements++
					}
				}
			}
			if mode == "budget" {
				if len(v.Task.Attempts) != 0 || settlements != 0 {
					t.Fatal("preflight created an attempt")
				}
			} else {
				if len(v.Task.Attempts) != 1 || settlements != 1 {
					t.Fatal("wrong settlement count", settlements)
				}
				a := v.Task.Attempts[0]
				if a.Outcome != reason || a.Dispatched != sent || !a.Settled || a.ResponseStarted || a.Reserved <= 0 || a.Charged != v.ChargedTokens || a.Estimated != a.Charged || sent && a.Charged != a.Reserved {
					t.Fatal("wrong outcome or charge", a.Outcome, a.Charged)
				}
			}
			if !sent && (requests.Load() != 0 || v.ChargedTokens != 0) || sent && (requests.Load() != 1 || v.EstimatedAttempts != 1) {
				t.Fatal("wrong dispatch count or usage")
			}
			if err := rt.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			restart, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer restart.Close(context.Background())
			if _, err = restart.Resume(t.Context(), "t", "s"); err != nil {
				t.Fatal(err)
			}
			after := view(t, restart)
			if !reflect.DeepEqual(after.Task, v.Task) || after.ChargedTokens != v.ChargedTokens || after.Receipts["first"] != v.Receipts["first"] || after.Status != status || requests.Load() > 1 {
				t.Fatal("repeated attempt or changed settlement")
			}
		})
	}
}
