package core_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestAudit27LengthUsageHard(t *testing.T) {
	for _, finish := range []string{"stop", "length"} {
		for _, prompt := range []int{10, 500} {
			t.Run(fmt.Sprintf("%s_%d", finish, prompt), func(t *testing.T) {
				var sends atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					sends.Add(1)
					fmt.Fprintf(w, `{"choices":[{"message":{"role":"assistant","content":"answer"},"finish_reason":"%s"}],"usage":{"prompt_tokens":%d,"completion_tokens":8,"total_tokens":%d}}`, finish, prompt, prompt+8)
				}))
				defer srv.Close()
				cfg := options(t)
				cfg.Offline = false
				cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", MaxResponseBytes: 1024}
				cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
				cfg.MaxTokens = 8
				cfg.TokenBudget = 300
				cfg.Price = ports.Price{Currency: "USD", Source: "test", InputMicros: 1, OutputMicros: 3}
				rt := runtimeFor(t, cfg)
				h := create(t, rt)
				rc, err := h.Inject(t.Context(), "a", ports.InboxEntry{Text: "ask"})
				v := replay(t, rt)
				rec := budgetEvents(t, h, v.LastSeq)
				t.Logf("finish=%s usage=%d+8, reserved=%d tokens, rc=%s err=%v booked=%d cost=%d estimated=%d pending=%d", finish, prompt, rec["budget/reserved"][0].Tokens, rc.Status, err, v.ChargedTokens, v.CostMicros, v.EstimatedAttempts, len(rec["budget/reconciliation-required"]))
				if v.ChargedTokens != int64(prompt+8) || v.CostMicros != int64(prompt+24) || v.EstimatedAttempts != 0 {
					t.Error("provider usage lost")
				}
				if prompt == 500 {
					rc2, err2 := h.Inject(t.Context(), "b", ports.InboxEntry{Text: "next"})
					t.Logf("second rc=%s err=%v sends=%d", rc2.Status, err2, sends.Load())
					if sends.Load() != 1 || v.Status != ports.NeedsVerification {
						t.Error("continued after over-reservation")
					}
				}
			})
		}
	}
}
