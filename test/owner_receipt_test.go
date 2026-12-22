package core_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 命令回执按 ID 独立完成。等待指定命令的持久事件，不假设整个队列已排空。
func awaitExecution(t *testing.T, h api.AgentHandle, id ports.CommandID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	for {
		e, err := sub.Next(ctx)
		if err != nil {
			t.Fatal(id, err)
		}
		if e.Type == "command/executed" {
			var d event.Data
			if err := json.Unmarshal(e.Payload, &d); err != nil {
				t.Fatal(err)
			}
			if d.Command == id {
				return
			}
		}
	}
}

func TestAudit27OwnerReceipt(t *testing.T) {
	cfg := options(t)
	cfg.Offline = false
	var h api.AgentHandle
	blocked, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	cfg.Model = modelFunc(func(ctx context.Context, wire json.RawMessage, start func() error) (ports.ModelResponse, error) {
		if err := start(); err != nil {
			return ports.ModelResponse{}, err
		}
		var req ports.ModelRequest
		if err := json.Unmarshal(wire, &req); err != nil {
			return ports.ModelResponse{}, err
		}
		if req.Messages[len(req.Messages)-1].Content == "A" {
			if _, err := h.Inject(t.Context(), "B", ports.InboxEntry{Mode: ports.FollowUp, Text: "B"}); err != nil {
				return ports.ModelResponse{}, err
			}
			return contextDone(), nil
		}
		close(blocked)
		<-ctx.Done()
		close(canceled)
		<-release
		return ports.ModelResponse{}, ctx.Err()
	})
	rt := runtimeFor(t, cfg)
	h = create(t, rt)
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type result struct {
		receipt ports.CommandReceipt
		err     error
	}
	done := make(chan result, 1)
	go func() { rc, e := h.Inject(ctx, "A", ports.InboxEntry{Text: "A"}); done <- result{rc, e} }()
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal("B didn't start")
	}
	durable := replay(t, rt).Receipts["A"]
	again, e := h.Inject(t.Context(), "A", ports.InboxEntry{Text: "A"})
	if e != nil || again != durable || durable.Status != ports.Completed {
		t.Fatalf("stored A: %+v repeated: %+v err: %v", durable, again, e)
	}
	select {
	case got := <-done:
		if got.receipt != durable || got.err != nil {
			t.Fatalf("owner A: %+v", got)
		}
		t.Logf("B=blocked A=%s/%s seq=%d replay_equal=%t duplicate_equal=%t", got.receipt.Ack, got.receipt.Status, got.receipt.Seq, got.receipt == durable, got.receipt == again)
	case <-ctx.Done():
		t.Fatal("A was complete before B started, original caller had to wait for B")
	}
	// A 已返回，Dispose 仍须取消 B 并等唯一执行者交还租约。
	disposed := make(chan error, 1)
	go func() { disposed <- h.Dispose(ctx) }()
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-disposed:
		t.Fatal("Dispose returned before B exited", err)
	default:
	}
	unblock()
	if err := <-disposed; err != nil {
		t.Fatal(err)
	}
	v := replay(t, rt)
	if v.Receipts["A"] != durable || v.Receipts["B"].Status != ports.Canceled {
		t.Fatal(v)
	}
	t.Logf("disposed A=%s B=%s charged=%d", v.Receipts["A"].Status, v.Receipts["B"].Status, v.ChargedTokens)
}

func TestOwnerCancellationAtCommit(t *testing.T) {
	cfg := options(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg.Observer = contextObserver(func(o ports.Observation) {
		if o.Type == "command/executed" {
			cancel()
		}
	})
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	entry := ports.InboxEntry{Text: "A"}
	got, err := h.Inject(ctx, "A", entry)
	if ctx.Err() == nil || err != nil || got.Status != ports.Completed || got != replay(t, rt).Receipts["A"] {
		t.Fatal(got, err)
	}
	if again, err := h.Inject(t.Context(), "A", entry); err != nil || again != got {
		t.Fatal(again, err)
	}
}
