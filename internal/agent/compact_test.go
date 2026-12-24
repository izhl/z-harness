package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

type overflowSession struct {
	cfg          api.Options
	store        *jsonl.Store
	calls, tools atomic.Int32
}

func windowSession(t *testing.T, reject func(http.ResponseWriter)) *overflowSession {
	t.Helper()
	s := new(overflowSession)
	s.cfg, s.store = setup(t, nil)
	s.cfg.Context.AutoCompactTokens = 32768
	s.cfg.RetryUnknown = true
	s.cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	s.cfg.Tools = []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "read", Schema: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}, Class: ports.ReadOnly, Version: "v1", Execute: func(context.Context, json.RawMessage) (string, error) {
		s.tools.Add(1)
		return strings.Repeat("background\n", 500) + "Pending: hinge-X", nil
	}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch s.calls.Add(1) {
		case 1, 2:
			io.WriteString(w, `{"choices":[{"message":{"tool_calls":[{"id":"c","type":"function","function":{"name":"read","arguments":"{}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":8,"completion_tokens":4}}`)
		case 3:
			if reject != nil {
				reject(w)
				return
			}
			io.WriteString(w, `{"error":{"code":"context_length_exceeded"}}`)
		case 4:
			io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":9,"completion_tokens":2}}`)
		default:
			t.Error("unexpected request")
		}
	}))
	t.Cleanup(server.Close)
	s.cfg.Model = nil
	s.cfg.HTTP = &ports.HTTPOptions{Endpoint: server.URL + "/chat", Model: "local"}
	return s
}

func TestCompactBreakpoints(t *testing.T) {
	s := windowSession(t, nil)
	rt, h := open(t, s.cfg)
	if _, err := h.Inject(t.Context(), "cmd", ports.InboxEntry{Text: "read"}); err != nil {
		t.Fatal(err)
	}
	v := view(t, rt)
	all := groups(t, s.store)
	if v.Status != ports.Completed || v.EstimatedAttempts != 1 || v.Context.Auto == nil || !v.Context.Auto.Recovered ||
		v.ChargedTokens != int64(24+v.Context.Auto.BeforeBytes+1024+11) || !hasGroup(all, "request/failed", "budget/settled", "request/attempt-ended", "request/envelope-recorded") {
		t.Fatal("missing recovery or incorrect charges")
	}
	for _, point := range []struct {
		kind         string
		n, estimated int
	}{
		{"request/dispatched", 3, 1}, {"request/response-started", 3, 1}, {"request/failed", 1, 1}, {"request/attempt-started", 4, 1}, {"request/dispatched", 4, 2}, {"request/response-started", 4, 2},
	} {
		cfg := s.cfg
		cfg.Log = cutOccurrence(t, all, point.kind, point.n, nil)
		next, err := agent.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		before := view(t, next)
		if before.LastSeq != view(t, next).LastSeq {
			t.Fatal("replay advanced")
		}
		for range 2 {
			writer, err := next.Resume(t.Context(), "t", "s")
			if err != nil {
				t.Fatal(point, err)
			}
			if err = writer.Dispose(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		after := view(t, next)
		if after.Status != ports.Interrupted || after.EstimatedAttempts != point.estimated || s.tools.Load() != 2 || s.calls.Load() != 4 {
			t.Fatal(point, after.Status, after.EstimatedAttempts, s.tools.Load(), s.calls.Load())
		}
		if err = next.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for _, mutation := range []string{"missing", "source", "deadline", "request", "content"} {
		cfg := s.cfg
		cfg.Log = cut(t, all, "request/failed", func(batch []ports.SessionEvent) []ports.SessionEvent {
			i := len(batch) - 1
			var d event.Data
			if json.Unmarshal(batch[i].Payload, &d) != nil || d.View == nil {
				t.Fatal("missing envelope")
			}
			switch mutation {
			case "missing":
				return batch[:i]
			case "source":
				d.View.Auto.Groups[0]++
			case "deadline":
				d.View.Auto.Deadline = d.View.Auto.Deadline.Add(time.Second)
			case "request":
				d.View.Auto.Previous = "unrelated"
			case "content":
				d.Logical.Messages[2].Content = "invented"
				d.Digest = event.Digest(d.Logical)
				d.View.Window.Fingerprint = event.WindowFingerprint(d.View.Window, "primary", *d.Logical)
			}
			batch[i] = event.New(batch[i].Type, d)
			return batch
		})
		broken, err := agent.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = broken.Resume(t.Context(), "t", "s"); !errors.Is(err, ports.ErrManualRepair) || s.calls.Load() != 4 || s.tools.Load() != 2 {
			t.Fatal(mutation, err)
		}
		if err = broken.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

type windowClock struct {
	ports.Clock
	expired atomic.Bool
}

func (c *windowClock) Now() time.Time {
	if c.expired.Load() {
		return time.Unix(3600, 0)
	}
	return time.Unix(0, 0)
}

func TestCompactLimits(t *testing.T) {
	for _, mode := range []string{"steps", "attempts", "cost", "turn", "deadline", "credential", "cancel", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			var clock windowClock
			entered, release := make(chan struct{}), make(chan struct{})
			s := windowSession(t, func(w http.ResponseWriter) {
				if mode == "deadline" {
					clock.expired.Store(true)
				}
				if mode == "cancel" {
					close(entered)
					<-release
				}
				io.WriteString(w, `{"error":{"code":"context_length_exceeded"}}`)
			})
			switch mode {
			case "steps":
				s.cfg.MaxSteps = 3
			case "attempts":
				s.cfg.MaxAttempts = 1
			case "disabled":
				s.cfg.Context.AutoCompactTokens = 0
			case "turn", "cost":
				s.cfg.Window = ports.Window{MaxBytes: 25000, ByteUpperBound: true}
				if mode == "turn" {
					s.cfg.MaxTurnTokens = 16000
				} else {
					s.cfg.Price = ports.Price{Currency: "USD", InputMicros: 1, OutputMicros: 1, Source: "fixture"}
					s.cfg.MaxCostMicros = 16000
				}
			case "deadline", "credential":
				s.cfg.Clock = &clock
				s.cfg.MaxTurnDuration = time.Hour
				if mode == "credential" {
					s.cfg.HTTP.APIKey = func(context.Context) (string, error) {
						if s.calls.Load() == 3 {
							clock.expired.Store(true)
						}
						return "fixture", nil
					}
				}
			}
			rt, h := open(t, s.cfg)
			finished := make(chan error, 1)
			go func() { _, err := h.Inject(t.Context(), "cmd", ports.InboxEntry{Text: "read"}); finished <- err }()
			if mode == "cancel" {
				select {
				case <-entered:
				case err := <-finished:
					t.Fatal("stopped before rejection", err)
				}
				_, err := h.Cancel(t.Context(), "cancel", ports.CancelOptions{Target: "cmd"})
				close(release)
				if err != nil {
					t.Fatal(err)
				}
			}
			err := <-finished
			v := view(t, rt)
			status := ports.Failed
			if mode == "cancel" {
				status = ports.Canceled
			}
			if err == nil || v.Status != status || s.calls.Load() != 3 || s.tools.Load() != 2 || v.EstimatedAttempts != 1 {
				t.Fatal(mode, err, v.Status, s.calls.Load(), s.tools.Load(), v.EstimatedAttempts)
			}
			if mode == "cost" && (v.CostMicros != v.ChargedTokens || v.CostMicros > 16000) || mode == "turn" && v.ChargedTokens > 16000 {
				t.Error("exceeded ledger")
			}
		})
	}
}
