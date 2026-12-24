package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

type repeatObserver struct{ notices atomic.Int32 }

func (o *repeatObserver) Observe(e ports.Observation) {
	if e.Repeat != nil && e.Type == "request/dispatched" && *e.Repeat == (ports.ToolRepeat{Tool: "count_books", Count: 3, Threshold: 3}) {
		o.notices.Add(1)
		// Observers receive a copy, even when the transport needs to retry.
		e.Repeat.Tool = "changed"
	}
}

func TestExternalRepeatReminder(t *testing.T) {
	// Measure an ordinary fourth request. Allow for elapsed time digits but
	// leave insufficient room for the reminder in the two preflight cases.
	var ordinaryBytes atomic.Int64
	for _, mode := range []string{"off", "on", "steps", "bytes", "tokens", "credential", "retry"} {
		ctx := testContext(t)
		var requests, executions, resolutions atomic.Int32
		var observer repeatObserver
		opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
			n := requests.Add(1)
			var req struct{ Messages []ports.Message }
			if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) == 0 {
				t.Error("invalid request")
				return
			}
			if n <= 3 {
				fmt.Fprint(w, `{"choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"id":"same","type":"function","function":{"name":"count_books","arguments":"{}"}}]}}],"usage":{"prompt_tokens":12,"completion_tokens":8}}`)
				return
			}
			if mode == "off" {
				ordinaryBytes.Store(r.ContentLength)
			}
			first := req.Messages[0]
			if (first.Role == "system" && strings.Contains(first.Content, "TOOL_REPEAT tool=count_books count=3 threshold=3")) != (mode != "off") {
				t.Error("wrong wire reminder", mode)
			}
			if n == 4 && mode == "retry" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"done"}}],"usage":{"prompt_tokens":12,"completion_tokens":8}}`)
		}))
		opts.Observer = &observer
		opts.MaxTokens = 64
		opts.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
			executions.Add(1)
			return "three", nil
		}
		if mode != "off" {
			opts.RepeatReminder = func(name, result string) bool { return name == "count_books" && result == "three" }
		}
		want, notices := int32(3), int32(0)
		var failure error
		switch mode {
		case "steps":
			opts.MaxSteps = 3
			failure = ports.ErrLimit
		case "bytes":
			opts.Window.MaxBytes = int(ordinaryBytes.Load()) + 32
			failure = ports.ErrModelTooLarge
		case "tokens":
			opts.Window = ports.Window{MaxBytes: 1 << 20, ByteUpperBound: true}
			opts.TokenBudget = 3*20 + ordinaryBytes.Load() + 32 + int64(opts.MaxTokens)
			failure = ports.ErrLimit
		case "credential":
			opts.HTTP.APIKey = func(context.Context) (string, error) {
				if resolutions.Add(1) == 4 {
					return "", ports.ErrModelCredential
				}
				return "fixture", nil
			}
			failure = ports.ErrModelCredential
		case "off":
			want = 4
		case "on":
			want, notices = 4, 1
		case "retry":
			want, notices = 5, 1
		}
		rt := openRuntime(t, opts)
		h := create(t, ctx, rt)
		receipt, err := h.Inject(ctx, "count", ports.InboxEntry{Text: "count"})
		view, replayErr := rt.Replay(ctx, session.TenantID, session.SessionID)
		if !errors.Is(err, failure) || replayErr != nil || view.Status != receipt.Status || requests.Load() != want || observer.notices.Load() != notices || executions.Load() != 3 {
			t.Fatal(mode, err, replayErr, view.Status, requests.Load(), observer.notices.Load(), executions.Load())
		}
		if failure != nil && (view.Status != ports.Failed || view.ChargedTokens != 60) || failure == nil && (view.Status != ports.Completed || receipt.Output != "done") {
			t.Fatal(mode, view.Status, view.ChargedTokens)
		}
		t.Logf("%s requests=%d executions=%d notices=%d status=%s", mode, want, executions.Load(), notices, view.Status)
	}
}
