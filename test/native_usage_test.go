package core_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// A complete non-stream response carries usage before a local output policy runs.
func TestReview27LocalPolicyUsage(t *testing.T) {
	for _, x := range []struct {
		name   string
		prompt int
		filter string
	}{
		{"plain", 12, ""}, {"plain_over", 600, ""}, {"final_filter", 12, "message"}, {"frame_filter", 12, "frame"},
		{"buffer", 12, "buffer"}, {"buffer_over", 600, "buffer"}, {"frame_over", 600, "frame"}, {"final_over", 600, "message"},
	} {
		t.Run(x.name, func(t *testing.T) {
			var posts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				fmt.Fprintf(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"hello"}}],"usage":{"prompt_tokens":%d,"completion_tokens":2}}`, x.prompt)
			}))
			defer server.Close()
			cfg := options(t)
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: server.URL + "/chat", Model: "local"}
			cfg.MaxTokens = 8
			cfg.TokenBudget = 500
			cfg.Window = ports.Window{ByteUpperBound: true, MaxBytes: 4096}
			deny := func(context.Context, string) (string, error) { return "", ports.ErrDenied }
			switch x.filter {
			case "message":
				cfg.FilterOutput = deny
			case "frame":
				cfg.FilterFrame = deny
			case "buffer":
				cfg.BufferBytes = 1
				cfg.FilterOutput = func(_ context.Context, s string) (string, error) { return s, nil }
			}
			ctx := t.Context()
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			ack, err := h.Inject(ctx, "one", ports.InboxEntry{Text: "ok"})
			v := replay(t, rt)
			ev := budgetEvents(t, h, v.LastSeq)
			if len(ev["budget/settled"]) != 1 {
				t.Fatal("settlements", len(ev["budget/settled"]))
			}
			d := ev["budget/settled"][0]
			t.Logf("first=%s err=%v usage=%d+2 reserved=%d charged=%d estimated=%d reconciliations=%d logged=%v", ack.Status, err, x.prompt, ev["budget/reserved"][0].Tokens, v.ChargedTokens, v.EstimatedAttempts, len(ev["budget/reconciliation-required"]), d.Usage)
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			again := replay(t, rt)
			if again.ChargedTokens != v.ChargedTokens || again.Status != v.Status || posts.Load() != 1 {
				t.Fatal("resume")
			}
			if x.prompt > 500 {
				r, e := h.Inject(ctx, "two", ports.InboxEntry{Text: "next"})
				t.Logf("after resume: next=%s err=%v total_posts=%d", r.Status, e, posts.Load())
				if v.Status != ports.NeedsVerification || posts.Load() != 1 || len(ev["budget/reconciliation-required"]) != 1 {
					t.Error("new dispatch must stop on usage above reservation")
				}
			}
			if v.ChargedTokens != int64(x.prompt+2) || v.EstimatedAttempts != 0 || d.Usage == nil || d.Usage.InputTokens != x.prompt || d.Usage.OutputTokens != 2 {
				t.Error("completed usage lost")
			}
			if x.filter != "" && ack.Output != "" {
				t.Error("unexpected delivery")
			}
		})
	}
}
