package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

type streamModel struct {
	attempts int
	send     func(context.Context, int, func(string) error) (ports.ModelResponse, error)
	inputs   []ports.ModelRequest
}

func (m *streamModel) Prepare(_ context.Context, in ports.ModelRequest) (json.RawMessage, error) {
	m.inputs = append(m.inputs, in)
	return json.Marshal(in)
}
func (m *streamModel) Send(context.Context, json.RawMessage, func() error) (ports.ModelResponse, error) {
	return ports.ModelResponse{}, ports.ErrModelProtocol
}
func (m *streamModel) SendDeltas(ctx context.Context, _ json.RawMessage, start func() error, delta func(string) error) (ports.ModelResponse, error) {
	m.attempts++
	if err := start(); err != nil {
		return ports.ModelResponse{}, err
	}
	return m.send(ctx, m.attempts, delta)
}

var done = ports.ModelResponse{FinishReason: "stop", Usage: ports.Usage{InputTokens: 3, OutputTokens: 2}}

func setup(t *testing.T, m *streamModel) (api.Options, *jsonl.Store) {
	t.Helper()
	root := t.TempDir()
	store, err := jsonl.New(filepath.Join(root, "data"), filepath.Join(root, "keys"))
	if err != nil {
		t.Fatal(err)
	}
	return api.Options{Subject: "owner", TenantID: "t", Log: store, Model: m, RetryDelay: time.Microsecond}, store
}
func open(t *testing.T, o api.Options) (api.Runtime, api.AgentHandle) {
	t.Helper()
	r, err := agent.New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close(context.Background()) })
	h, err := r.Create(t.Context(), ports.CreateOptions{TenantID: "t", SessionID: "s"})
	if err != nil {
		t.Fatal(err)
	}
	return r, h
}

func groups(t *testing.T, store *jsonl.Store) []ports.CommittedBatch {
	t.Helper()
	rd, err := store.OpenRead(t.Context(), "t", "s")
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close(t.Context())
	b, err := rd.ReadBatches(t.Context(), 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func view(t *testing.T, r api.Runtime) ports.ReplayView {
	t.Helper()
	v, err := r.Replay(t.Context(), "t", "s")
	if err != nil {
		t.Fatal(err)
	}
	return v
}
func names(batch ports.CommittedBatch) []string {
	var out []string
	for _, e := range batch.Events {
		out = append(out, e.Type)
	}
	return out
}
func hasGroup(batches []ports.CommittedBatch, want ...string) bool {
	for _, b := range batches {
		n := names(b)
		if !slices.ContainsFunc(want, func(v string) bool { return !slices.Contains(n, v) }) {
			return true
		}
	}
	return false
}

func TestOutputTransactions(t *testing.T) {
	for _, mode := range []string{"pass", "redact", "blocked", "error", "limit", "partial", "retry", "auth", "budget", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			var none ports.ModelResponse
			model := &streamModel{send: func(ctx context.Context, n int, delta func(string) error) (ports.ModelResponse, error) {
				switch mode {
				case "auth":
					return none, &ports.ModelHTTPError{StatusCode: 401}
				case "retry", "budget":
					if n == 1 {
						return none, &ports.ModelHTTPError{StatusCode: 503}
					}
				case "timeout":
					// 响应头已持久化后才启动读超时，不把此前的存储耗时算入这 40 ms。
					read, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
					defer cancel()
					<-read.Done()
					return none, read.Err()
				}
				if err := delta("alpha"); err != nil {
					return none, err
				}
				if mode == "partial" {
					return none, ports.ErrModelTransport
				}
				return done, delta("beta")
			}}
			cfg, store := setup(t, model)
			switch mode {
			case "redact", "blocked", "limit", "error":
				cfg.FilterFrame = func(_ context.Context, s string) (string, error) { return strings.ToUpper(s), nil }
				cfg.FilterOutput = func(_ context.Context, s string) (string, error) {
					if s != "ALPHABETA" {
						return "", ports.ErrModelProtocol
					}
					if mode == "error" {
						return "", ports.ErrPolicyUnavailable
					}
					if mode == "blocked" {
						return "", ports.ErrDenied
					}
					return "approved", nil
				}
				if mode == "limit" {
					cfg.BufferBytes = 2
				}
			case "budget":
				cfg.TokenBudget = 1600
				// 合成路由的输入 Token 不超过报文字节。先派发一次，第二次余额不足。
				cfg.Window = ports.Window{Tokens: 4096, ByteUpperBound: true}
			}
			r, h := open(t, cfg)
			got, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "input"})
			v := view(t, r)
			b := groups(t, store)
			if !hasGroup(b, "user/message-accepted", "request/envelope-recorded") {
				t.Fatal("non-atomic acceptance")
			}
			if mode != "retry" && model.attempts != 1 {
				t.Fatalf("attempts %d", model.attempts)
			}
			if mode == "retry" {
				if model.attempts != 2 || len(model.inputs) != 2 || event.Digest(model.inputs[0]) != event.Digest(model.inputs[1]) || v.EstimatedAttempts != 1 {
					t.Fatal("retry mutated request or charge")
				}
				for _, batch := range b {
					n := names(batch)
					if slices.Contains(n, "request/failed") {
						t.Fatal("retry prematurely failed")
					}
				}
			}
			switch mode {
			case "pass", "retry", "redact":
				if err != nil || got.Status != ports.Completed || !hasGroup(b, "policy/decision-recorded", "assistant/message-committed", "budget/settled", "request/attempt-ended") {
					t.Fatal(got, err)
				}
				if mode == "redact" && (!hasGroup(b, "assistant/frame-committed", "assistant/message-committed") || got.Output != "approved") {
					t.Fatal(got)
				}
			case "partial":
				if err == nil || v.Messages[len(v.Messages)-1].Content != "alpha" || !hasGroup(b, "assistant/message-interrupted", "request/failed", "budget/settled") {
					t.Fatal(err, v)
				}
			case "auth", "budget", "timeout":
				if err == nil || !hasGroup(b, "budget/settled", "request/failed", "request/attempt-ended") || hasGroup(b, "assistant/message-committed") {
					t.Fatal(got, err)
				}
				if mode == "timeout" && (!errors.Is(err, context.DeadlineExceeded) || v.EstimatedAttempts != 1 || !hasGroup(b, "request/response-started")) {
					t.Fatal(got, err, v)
				}
			default:
				if err == nil || hasGroup(b, "assistant/frame-committed") || !hasGroup(b, "policy/decision-recorded", "assistant/message-interrupted", "request/failed", "request/attempt-ended", "budget/settled") {
					t.Fatal(got, err)
				}
			}
			if cfg.FilterOutput != nil {
				data, _ := json.Marshal(b)
				if strings.Contains(strings.ToLower(string(data)), "alpha") {
					t.Fatal("unapproved data persisted")
				}
			}
		})
	}
}

// 轮次期限在执行者启动前耗尽，不能接纳输入、预留或结算。
func TestDeadlineBeforeDispatch(t *testing.T) {
	model := &streamModel{}
	cfg, store := setup(t, model)
	cfg.MaxTurnDuration = time.Nanosecond
	r, h := open(t, cfg)
	got, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "input"})
	v, b := view(t, r), groups(t, store)
	if !errors.Is(err, ports.ErrLimit) || got.Status != ports.Failed || v.ChargedTokens != 0 || model.attempts != 0 ||
		!hasGroup(b, "request/failed", "turn/ended", "command/executed") || hasGroup(b, "budget/reserved") ||
		hasGroup(b, "user/message-accepted") || hasGroup(b, "budget/settled") {
		t.Fatal(got, err, v)
	}
}

func TestQueueAndFrozenFeedback(t *testing.T) {
	ready, release := make(chan struct{}), make(chan struct{})
	model := &streamModel{send: func(ctx context.Context, n int, delta func(string) error) (ports.ModelResponse, error) {
		if n == 1 {
			close(ready)
			select {
			case <-release:
			case <-ctx.Done():
				return ports.ModelResponse{}, ctx.Err()
			}
		}
		return done, delta(fmt.Sprint(n))
	}}
	o, _ := setup(t, model)
	o.Price = ports.Price{Currency: "CNY", Source: "sample", InputMicros: 1, OutputMicros: 2}
	r, h := open(t, o)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	finish := make(chan error, 1)
	go func() { _, err := h.Inject(ctx, "q", ports.InboxEntry{Text: "hello"}); finish <- err }()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, mode := range []ports.InputMode{ports.FollowUp, ports.Steering} {
		got, err := h.Inject(ctx, ports.CommandID(mode), ports.InboxEntry{Text: string(mode), Mode: mode})
		if err != nil || got.Ack != "accepted" {
			t.Fatal(got, err)
		}
	}
	if len(view(t, r).Inbox) != 2 {
		t.Fatal("missing queue")
	}
	close(release)
	if err := <-finish; err != nil {
		t.Fatal(err)
	}
	// 原命令返回时 follow_up 可仍在运行，按其持久回执等待。
	sub, err := h.Subscribe(ctx, view(t, r).Receipts["q"].Seq)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	for {
		e, err := sub.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Type == "command/executed" {
			break
		}
	}
	v := view(t, r)
	if len(v.Inbox) != 0 || len(model.inputs) != 3 || v.CostMicros != 21 || v.Receipts["q"].Output != "2" || v.Receipts["follow_up"].Output != "3" {
		t.Fatal(v)
	}
	if f := model.inputs[1].Feedback; f == nil || f.Used != 5 || f.Cache != "unknown" || f.Cost != "7 micro-CNY" {
		t.Fatal(f)
	}
}

func TestTransientRoutingAndDeadline(t *testing.T) {
	first := &streamModel{send: func(context.Context, int, func(string) error) (ports.ModelResponse, error) {
		return ports.ModelResponse{}, ports.ErrModelTransport
	}}
	second := &streamModel{send: func(_ context.Context, _ int, delta func(string) error) (ports.ModelResponse, error) {
		return done, delta("ok")
	}}
	cfg, _ := setup(t, first)
	cfg.Failover = second
	_, h := open(t, cfg)
	if got, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "a"}); err != nil || got.Output != "ok" || first.attempts != 1 || second.attempts != 1 {
		t.Fatal(got, err)
	}
	cfg, _ = setup(t, first)
	cfg.MaxAttempts = 2
	_, h = open(t, cfg)
	if _, err := h.Inject(t.Context(), "q", ports.InboxEntry{Text: "a"}); !errors.Is(err, ports.ErrModelTransport) || first.attempts != 3 {
		t.Fatal(first.attempts, err)
	}
}
