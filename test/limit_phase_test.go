package core_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 分开核对请求层、尝试层和轮次终态，错误响应的正文不得进入日志。
func checkFailure(t *testing.T, cfg api.Options, cause string, attempts int) {
	t.Helper()
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	rec, err := h.Inject(t.Context(), "ask", ports.InboxEntry{Text: "ok"})
	if err == nil || rec.Status != ports.Failed {
		t.Fatalf("receipt=%v err=%v", rec, err)
	}
	v := replay(t, rt)
	sub, err := h.Subscribe(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	seen := map[string]int{}
	for range v.LastSeq {
		ev, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(ev.Payload, []byte("private detail")) {
			t.Fatal("unexpected provider body")
		}
		seen[ev.Type]++
		var d event.Data
		if err = json.Unmarshal(ev.Payload, &d); err != nil {
			t.Fatal(err)
		}
		want := cause
		switch ev.Type {
		case "request/failed":
			if cause == "prepare_failed" {
				if !d.ValidRejection() || d.Preflight == nil || d.Preflight.Stage != "prepare" || d.Route != "primary" || d.Window.WireBytes != -1 || d.Window.Method != ports.TokensUnknown || d.Preflight.LogicalBytes < 1 || d.Attempt != "" {
					t.Fatalf("missing preflight %s", ev.Payload)
				}
				d.Window.WireBytes = 0
				d.Window.Fingerprint = d.Preflight.Fingerprint(d.Route, *d.Window)
				d.Digest = d.RejectionDigest()
				if d.ValidRejection() {
					t.Fatal("unknown wire size rewritten as zero")
				}
			} else if d.Preflight != nil || d.Attempt == "" {
				t.Errorf("expected dispatched failure %s", ev.Payload)
			}
		case "request/attempt-ended":
			if d.Retry {
				t.Error("unexpected retry")
			}
		case "turn/ended":
			if cause == "context_length_exceeded" {
				want = "context_overflow"
			}
		default:
			continue
		}
		if d.Reason != want {
			t.Errorf("%s=%q want %q", ev.Type, d.Reason, want)
		}
	}
	if seen["request/failed"] != 1 || seen["turn/ended"] != 1 || (v.ChargedTokens > 0) != (attempts > 0) {
		t.Fatal(seen, v.ChargedTokens)
	}
	for _, name := range []string{"request/attempt-started", "budget/reserved", "request/dispatched", "budget/settled", "request/attempt-ended", "user/message-accepted"} {
		if seen[name] != attempts {
			t.Errorf("%s count %d", name, seen[name])
		}
	}
	t.Logf("cause=%s sent=%d settled=%d charged=%d", cause, seen["request/dispatched"], seen["budget/settled"], v.ChargedTokens)
}

func TestRequestFailurePhases(t *testing.T) {
	const overflow = `{"error":{"type":"invalid_request_error","code":"context_length_exceeded","message":"private detail"}}`
	const success = `{"choices":[{"message":{"role":"assistant","content":"private detail"},"finish_reason":"stop"}]}`
	for _, tc := range []struct {
		name            string
		status          int
		data            string
		limit           int64
		chunked, stream bool
		reason          string
	}{
		{"response", 200, success, 32, false, false, "response_too_large"},
		{"chunked", 200, success, 32, true, false, "response_too_large"},
		{"stream", 200, "data: " + success + "\n\n", 32, true, true, "response_too_large"},
		{"provider", 400, overflow, 1024, false, false, "context_length_exceeded"},
		{"ordinary", 400, `{"error":{"message":"context_length_exceeded private detail"}}`, 1024, true, false, "provider_rejected"},
		{"case", 400, `{"Error":{"CODE":"context_length_exceeded"}}`, 1024, false, false, "provider_rejected"},
		{"ambiguous", 400, `{"error":{"code":"other","code":"context_length_exceeded"}}`, 1024, false, false, "provider_rejected"},
		{"truncated", 400, overflow[:len(overflow)-2], 1024, false, false, "provider_rejected"},
		{"bounded", 400, overflow, 32, true, false, "provider_rejected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(tc.status)
				if tc.chunked {
					w.(http.Flusher).Flush()
				}
				io.WriteString(w, tc.data)
			}))
			defer srv.Close()
			cfg := options(t)
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "local", MaxResponseBytes: tc.limit, Stream: tc.stream}
			cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
			checkFailure(t, cfg, tc.reason, 1)
			if calls.Load() != 1 {
				t.Fatal(calls.Load())
			}
		})
	}
	t.Run("policy", func(t *testing.T) {
		cfg := options(t)
		cfg.BufferBytes = 1
		cfg.FilterOutput = func(_ context.Context, s string) (string, error) { return s, nil }
		checkFailure(t, cfg, "output_buffer_exceeded", 1)
	})
	t.Run("prepare", func(t *testing.T) {
		cfg := options(t)
		model := &contextModel{}
		cfg.Model, cfg.Offline = prepareRefusal{model}, false
		cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
		checkFailure(t, cfg, "prepare_failed", 0)
		if len(model.requests) != 0 {
			t.Fatal("unexpected model request")
		}
	})
}

type prepareRefusal struct{ *contextModel }

func (prepareRefusal) Prepare(context.Context, ports.ModelRequest) (json.RawMessage, error) {
	return nil, errors.Join(ports.ErrModelTooLarge, errors.New("private detail"))
}
