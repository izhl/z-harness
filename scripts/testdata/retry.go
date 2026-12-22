// 独立应用仅使用公开 API，分别在重试结算提交前、提交后中断计量。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

var sessions = []ports.SessionID{"before", "after"}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

type model struct {
	entered            chan struct{}
	reads, stop, sends int
}

func (m *model) Prepare(_ context.Context, req ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(req)
}

func (m *model) CountInputTokens(ctx context.Context, _ json.RawMessage) (int, error) {
	m.reads++
	if m.reads == m.stop {
		close(m.entered)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return 20, nil
}

func (m *model) Send(_ context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
	m.sends++
	if m.stop != 0 {
		return ports.ModelResponse{}, ports.ErrModelTransport
	}
	check(start())
	return ports.ModelResponse{FinishReason: "stop", Content: "continued", Usage: ports.Usage{InputTokens: 10, OutputTokens: 2}}, nil
}

func cancelRetry(ctx context.Context, rt api.Runtime, m *model, id ports.SessionID, stop int) {
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: "local", SessionID: id})
	check(err)
	m.reads, m.stop, m.entered = 0, stop, make(chan struct{})
	cmd := ports.CommandID("first-" + id)
	done := make(chan error, 1)
	go func() {
		_, err := h.Inject(ctx, cmd, ports.InboxEntry{Text: "ask"})
		done <- err
	}()
	select {
	case <-m.entered:
	case <-ctx.Done():
		panic(ctx.Err())
	case <-done:
		panic("missing retry")
	}
	r, err := h.Cancel(ctx, ports.CommandID("cancel-"+id), ports.CancelOptions{Target: cmd})
	check(err)
	if err = <-done; !errors.Is(err, context.Canceled) || errors.Is(err, ports.ErrCorrupt) || r.Output != "cancel_requested" {
		panic("retry cancellation failed")
	}
	check(h.Dispose(ctx))
}

func resume(ctx context.Context, rt api.Runtime, appendInput bool) {
	var old []ports.Subscription
	var tails []ports.EventSeq
	for _, id := range sessions {
		h, err := rt.Resume(ctx, "local", id)
		check(err)
		v, err := rt.Replay(ctx, "local", id)
		check(err)
		cmd := ports.CommandID("first-" + id)
		r, err := h.Inject(ctx, cmd, ports.InboxEntry{Text: "ask"})
		check(err)
		if r != v.Receipts[cmd] || r.Ack != "executed" || r.Status != ports.Canceled {
			panic("duplicate command changed")
		}
		s, err := h.Subscribe(ctx, v.LastSeq)
		check(err)
		old = append(old, s)
		tails = append(tails, v.LastSeq)
		check(h.Dispose(ctx))
	}
	// 两个会话均已释放，旧订阅必须停在各自的释放边界。
	for i, id := range sessions {
		h, err := rt.Resume(ctx, "local", id)
		check(err)
		if appendInput {
			_, err = h.Inject(ctx, ports.CommandID("new-"+id), ports.InboxEntry{Text: "next"})
			check(err)
		}
		e, err := old[i].Next(ctx)
		check(err)
		if e.Type != "session/lease-released" || e.SessionID != id || e.Seq != tails[i]+1 {
			panic("wrong release")
		}
		if _, err = old[i].Next(ctx); !errors.Is(err, ports.ErrClosed) {
			panic("read beyond release")
		}
		check(old[i].Close())
		check(h.Dispose(ctx))
	}
}

func main() {
	action, dir := os.Args[1], os.Args[2]
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	m := new(model)
	rt, err := core.New(api.Options{TenantID: "local", Subject: "host", Model: m, MaxTokens: 8,
		Window: ports.Window{Tokens: 4096}, RetryDelay: time.Millisecond,
		DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys")})
	check(err)
	want := int64(28)
	sends := 0
	switch action {
	case "record":
		for i, id := range sessions {
			cancelRetry(ctx, rt, m, id, i+2)
		}
		sends = 2
	case "replay":
	case "recover", "resume":
		resume(ctx, rt, action == "resume")
		if action == "resume" {
			want += 12
			sends = 2
		}
	default:
		panic("invalid action")
	}
	var views []ports.ReplayView
	for _, id := range sessions {
		v, err := rt.Replay(ctx, "local", id)
		check(err)
		if v.ChargedTokens != want || v.EstimatedAttempts != 1 || v.Receipts[ports.CommandID("first-"+id)].Status != ports.Canceled || m.sends != sends {
			panic("unexpected charge, status or send count")
		}
		views = append(views, v)
	}
	check(rt.Close(ctx))
	check(json.NewEncoder(os.Stdout).Encode(views))
}
