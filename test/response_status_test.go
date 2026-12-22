package core_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 429、503 的已知超长响应先于状态重试处理。400、413 单独分类。
func TestReview27KnownLength(t *testing.T) {
	for _, tc := range []struct {
		status, length int
		want           string
		posts          int32
	}{{200, 256, "response_too_large", 1}, {429, 16, "limited", 2}, {429, 256, "response_too_large", 1}, {503, 16, "unavailable", 2}, {503, 256, "response_too_large", 1}} {
		t.Run(fmt.Sprintf("http%d_size%d", tc.status, tc.length), func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Length", fmt.Sprint(tc.length))
				w.WriteHeader(tc.status)
				fmt.Fprint(w, strings.Repeat("x", tc.length))
			}))
			defer srv.Close()
			cfg := options(t)
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", MaxResponseBytes: 128}
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			cfg.MaxAttempts = 2
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			rc, err := h.Inject(t.Context(), "cmd", ports.InboxEntry{Text: "q"})
			events := budgetEvents(t, h, replay(t, rt).LastSeq)
			failed := events["request/failed"]
			if err == nil || len(failed) != 1 {
				t.Fatal(rc, err, len(failed))
			}
			t.Logf("length=%d limit=128 http=%d status=%s reason=%s posts=%d settlements=%d", tc.length, tc.status, rc.Status, failed[0].Reason, calls.Load(), len(events["budget/settled"]))
			if calls.Load() != tc.posts || failed[0].Reason != tc.want {
				t.Errorf("length-first rule expects %s and %d sends", tc.want, tc.posts)
			}
		})
	}
}
