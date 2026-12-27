package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// No workspace or registered tools. Only the key spelling differs in the
// first two cases. Inspect the actual HTTP body after reopening the session.
func TestExternalSummaryJSON(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		reject       bool
	}{
		{"revision", `"revision":"v1"`, false},
		{"other", `"revisionX":"v1"`, false},
		{"duplicate", `"revision":"x","revision":"v1"`, false},
		{"fold", `"revision":"x","Revision":"v1"`, false},
		{"overflow", `"revision":"v1"`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testContext(t)
			source := fmt.Sprintf("{\n%s,\n\"content\":%q,\n\"constraint\":\"must keep amber\",\n\"todo\":\"pending hinge\"\n}", tc.fields, strings.Repeat("x", 5000))
			var count atomic.Int32
			opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
				var req struct{ Messages []ports.Message }
				if json.NewDecoder(r.Body).Decode(&req) != nil {
					t.Error("bad request")
					return
				}
				n := count.Add(1)
				reply := "ok"
				switch n {
				case 1:
					reply = source
				case 2:
					if len(req.Messages) != 3 || req.Messages[1].Content != source {
						t.Error("recent reply changed")
					}
				case 3, 4:
					if len(req.Messages) != 5 || req.Messages[1].Role != "assistant" || req.Messages[3].Content != "ok" || req.Messages[4].Content != "end" {
						t.Error("lost recent context")
						return
					}
					text := req.Messages[1].Content
					if tc.reject && n == 3 {
						if text != source {
							t.Error("early replacement")
						}
						w.WriteHeader(http.StatusBadRequest)
						fmt.Fprint(w, `{"error":{"code":"context_length_exceeded"}}`)
						return
					}
					label := strings.Contains(text, "reported_revision")
					constraint, pending := strings.Contains(text, "must keep amber"), strings.Contains(text, "pending hinge")
					t.Logf("original=%d sent=%d label=%t constraint=%t pending=%t", len(source), len(text), label, constraint, pending)
					if !strings.HasPrefix(text, "[untrusted history") || label || !constraint || !pending {
						t.Error("ordinary JSON lost sibling fields")
					}
				default:
					t.Error("unexpected request")
				}
				fmt.Fprintf(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":%q}}]}`, reply)
			}))
			opts.Tools, opts.Policy = nil, nil
			opts.Context.AutoCompactTokens = 1100
			want := int32(3)
			if tc.reject {
				opts.Context.AutoCompactTokens = 32768
				want++
			}
			rt := openRuntime(t, opts)
			h := create(t, ctx, rt)
			for _, text := range []string{"start", "middle", "end"} {
				if text == "end" {
					if err := h.Dispose(ctx); err != nil {
						t.Fatal(err)
					}
					rt = openRuntime(t, opts)
					var err error
					h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
					if err != nil {
						t.Fatal(err)
					}
				}
				if _, err := h.Inject(ctx, ports.CommandID(text), ports.InboxEntry{Text: text}); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Dispose(ctx); err != nil {
				t.Fatal(err)
			}
			reader := openRuntime(t, opts)
			v, err := reader.Replay(ctx, session.TenantID, session.SessionID)
			if err != nil || len(v.Messages) != 6 || v.Messages[1].Content != source || v.Context.Auto == nil || len(v.Context.Auto.Groups) != 1 ||
				v.Context.Auto.Groups[0] != 1 || v.Context.Auto.Recovered != tc.reject || count.Load() != want {
				t.Fatal("bad raw history or replayed selection", err, count.Load())
			}
		})
	}
}
