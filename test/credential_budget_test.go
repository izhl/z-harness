package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

type credentialResolver func(context.Context) (string, error)

func (f credentialResolver) Resolve(ctx context.Context, ref string, op ports.OperationRef) (ports.Secret, error) {
	if ref != "model" || op.AttemptID == "" || op.TenantID != session.TenantID || op.SessionID != session.SessionID {
		return nil, ports.ErrDenied
	}
	key, err := f(ctx)
	return ports.Secret(key), err
}

func TestCredentialBudget(t *testing.T) {
	for _, kind := range []string{"error", "empty", "invalid", "resolver", "retry"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			var keys, posts, permits atomic.Int32
			retry := kind == "retry"
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer test-key" {
					t.Error("missing credential")
				}
				n := posts.Add(1)
				if permits.Load() != n {
					t.Error("request arrived before dispatch was committed")
				}
				if n == 1 && retry {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`)
			}))
			defer srv.Close()
			var prior int32
			if retry {
				prior = 1
			}
			key := func(context.Context) (string, error) {
				if keys.Add(1) != prior+1 {
					return "test-key", nil
				}
				switch kind {
				case "empty":
					return "", nil
				case "invalid":
					return "invalid key", nil
				default:
					return "", errors.New("synthetic resolver failure")
				}
			}
			cfg := options(t)
			cfg.Observer = contextObserver(func(o ports.Observation) {
				if o.Type == "request/dispatched" {
					permits.Add(1)
				}
			})
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "demo", APIKey: key}
			if kind == "resolver" {
				cfg.HTTP.APIKey = nil
				cfg.CredentialRef, cfg.ResolveCredential = "model", credentialResolver(key)
			}
			cfg.Window = ports.Window{MaxBytes: 1024, ByteUpperBound: true}
			cfg.Price = ports.Price{Currency: "CNY", Source: "synthetic", InputMicros: 1, OutputMicros: 1}
			cfg.MaxTokens, cfg.TokenBudget, cfg.MaxCostMicros = 32, 260, 260
			if retry {
				cfg.TokenBudget, cfg.MaxCostMicros = 1024, 1024
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input := ports.InboxEntry{Text: "hello"}
			first, err := h.Inject(ctx, "first", input)
			if !errors.Is(err, ports.ErrModelCredential) || first.Status != ports.Failed {
				t.Fatal(first, err)
			}
			v := replay(t, rt)
			log := budgetEvents(t, h, v.LastSeq)
			reserved, settled := log["budget/reserved"], log["budget/settled"]
			t.Logf("keys=%d posts=%d charged=%d cost=%d estimated=%d", keys.Load(), posts.Load(), v.ChargedTokens, v.CostMicros, v.EstimatedAttempts)
			if keys.Load() != prior+1 || posts.Load() != prior || len(log["request/dispatched"]) != int(prior) ||
				len(reserved) != int(prior)+1 || len(settled) != len(reserved) || len(log["request/failed"]) != 1 ||
				log["request/failed"][0].Reason != "credential_unavailable" || log["request/failed"][0].Attempt != reserved[prior].Attempt {
				t.Fatal("incorrect dispatch or credential failure evidence")
			}
			last := settled[prior]
			if reserved[prior].Tokens <= 0 || reserved[prior].Cost <= 0 || last.Attempt != reserved[prior].Attempt ||
				last.Estimated || last.Tokens != 0 || last.Cost != 0 || len(log["budget/reconciliation-required"]) != 0 {
				t.Fatal("unsent attempt must release its reservation", last)
			}
			var charged int64
			if retry {
				charged = reserved[0].Tokens
				if !settled[0].Estimated || settled[0].Tokens != charged || settled[0].Attempt != reserved[0].Attempt {
					t.Fatal("lost the first HTTP attempt")
				}
			}
			if v.ChargedTokens != charged || v.CostMicros != charged || v.EstimatedAttempts != int(prior) {
				t.Fatal("incorrect totals")
			}
			if err = rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			if again, err := h.Inject(ctx, "first", input); err != nil || again != first || keys.Load() != prior+1 || posts.Load() != prior {
				t.Fatal("duplicate retried", again, err)
			}
			if next, err := h.Inject(ctx, "next", input); err != nil || next.Status != ports.Completed {
				t.Fatal("restored credentials must be usable within budget", next, err)
			}
			v = replay(t, rt)
			if v.ChargedTokens != charged+4 || v.CostMicros != charged+4 || v.EstimatedAttempts != int(prior) ||
				posts.Load() != prior+1 || keys.Load() != prior+2 || len(budgetEvents(t, h, v.LastSeq)["budget/settled"]) != len(reserved)+1 {
				t.Fatal("incorrect settlement after restart")
			}
		})
	}
}

// 凭据解析期间取消，等待回调返回的有效凭据也不能触发派发。
func TestCredentialCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { posts.Add(1) }))
	defer srv.Close()
	started := make(chan struct{})
	cfg := options(t)
	cfg.Offline = false
	cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "demo", APIKey: func(ctx context.Context) (string, error) {
		close(started)
		<-ctx.Done()
		return "test-key", nil
	}}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	done := make(chan error, 1)
	go func() {
		_, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "hello"})
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := h.Cancel(ctx, "stop", ports.CancelOptions{Target: "first"}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	v := replay(t, rt)
	log := budgetEvents(t, h, v.LastSeq)
	if v.Status != ports.Canceled || posts.Load() != 0 || len(log["request/dispatched"]) != 0 ||
		len(log["budget/settled"]) != 1 || v.ChargedTokens != 0 || v.EstimatedAttempts != 0 {
		t.Fatal("canceled credential lookup sent a request or charged the budget")
	}
}

// 服务端拒绝凭据和外部适配器报同名错误，都不能证明尝试未发送。
func TestCredentialErrorAfterDispatch(t *testing.T) {
	for _, kind := range []string{"http401", "external"} {
		t.Run(kind, func(t *testing.T) {
			cfg := options(t)
			cfg.Offline = false
			var calls atomic.Int32
			if kind == "http401" {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					w.WriteHeader(http.StatusUnauthorized)
				}))
				defer srv.Close()
				cfg.HTTP = &ports.HTTPOptions{Endpoint: srv.URL + "/chat", Model: "demo",
					APIKey: func(context.Context) (string, error) { return "expired", nil }}
			} else {
				cfg.Model = modelFunc(func(context.Context, json.RawMessage, func() error) (ports.ModelResponse, error) {
					calls.Add(1)
					return ports.ModelResponse{}, ports.ErrModelCredential
				})
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			_, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "hello"})
			var status *ports.ModelHTTPError
			if kind == "http401" && (!errors.As(err, &status) || status.StatusCode != http.StatusUnauthorized) ||
				kind == "external" && !errors.Is(err, ports.ErrModelCredential) {
				t.Fatal(err)
			}
			v := replay(t, rt)
			log := budgetEvents(t, h, v.LastSeq)
			if calls.Load() != 1 || len(log["request/dispatched"]) != 1 || len(log["budget/reserved"]) != 1 || v.EstimatedAttempts != 1 ||
				v.ChargedTokens <= 0 || v.ChargedTokens != log["budget/reserved"][0].Tokens {
				t.Fatal("dispatched attempt with unknown usage must retain its charge")
			}
		})
	}
}
