package agent_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// 分页追赶从批内开始，读到旧批尾后继续接收追加事件。不能每页都从头扫描。
func TestSubscriptionCursor(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg, store := setup(t, nil)
	cfg.Offline, cfg.Model = true, nil
	rt, h := open(t, cfg)
	for i := range 8 {
		if _, err := h.Inject(ctx, ports.CommandID(fmt.Sprintf("q%d", i)), ports.InboxEntry{Text: "test"}); err != nil {
			t.Fatal(err)
		}
	}
	batches := groups(t, store)
	var scans int
	store.ObserveRead = func(_ ports.SessionID, kind string, _ int64, _ ports.EventSeq) {
		if kind == "scan" {
			scans++
		}
	}
	sub, err := h.Subscribe(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	for _, batch := range batches {
		for _, want := range batch.Events {
			if want.Seq == 1 {
				continue
			}
			got, err := sub.Next(ctx)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatal("catch-up", want.Seq, got.Seq, err)
			}
			if got.Seq == 2 {
				if _, err := h.Inject(ctx, "extra", ports.InboxEntry{Text: "after"}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if scans > 2 {
		t.Errorf("catch-up scans = %d", scans)
	}
	before := batches[len(batches)-1].LastSeq
	after := view(t, rt).LastSeq
	if after <= before {
		t.Fatal("missing appended events")
	}
	for i := before + 1; i <= after; i++ {
		ev, err := sub.Next(ctx)
		if err != nil || ev.Seq != i {
			t.Fatal("tail", i, ev.Seq, err)
		}
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Next(ctx); !errors.Is(err, ports.ErrClosed) {
		t.Fatal(err)
	}
}

// 暂停首批的读取，同时追加，再从已交付位置重连。写者退出后仍可排空旧句柄。
func TestSubscriptionReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg, store := setup(t, nil)
	cfg.Offline, cfg.Model = true, nil
	_, h := open(t, cfg)
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	var paused atomic.Bool
	started, resume := make(chan struct{}), make(chan struct{})
	store.ObserveRead = func(_ ports.SessionID, kind string, _ int64, _ ports.EventSeq) {
		if kind == "scan" && paused.CompareAndSwap(false, true) {
			close(started)
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
	}
	done := make(chan error, 1)
	go func() {
		ev, err := sub.Next(ctx)
		if err == nil && ev.Seq != 1 {
			err = ports.ErrInvalidCursor
		}
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = h.Inject(ctx, "question", ports.InboxEntry{Text: "while reading"})
	close(resume)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := h.Subscribe(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if ev, err := again.Next(ctx); err != nil || ev.Seq != 2 {
		t.Fatal("reconnect", ev.Seq, err)
	}
	if err := h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	for _, b := range groups(t, store) {
		for _, want := range b.Events {
			if want.Seq <= 2 {
				continue
			}
			got, err := again.Next(ctx)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatal("drain", want.Seq, got.Seq, err)
			}
		}
	}
	if _, err := again.Next(ctx); !errors.Is(err, ports.ErrClosed) {
		t.Fatal(err)
	}
}

// 恢复前验证历史，取得写权后必须再次验证，但不应为同一次恢复重复扫描第三遍。
func TestResumeReadback(t *testing.T) {
	ctx := t.Context()
	cfg, store := setup(t, nil)
	cfg.Offline, cfg.Model = true, nil
	rt, h := open(t, cfg)
	if _, err := h.Inject(ctx, "one", ports.InboxEntry{Text: "before"}); err != nil {
		t.Fatal(err)
	}
	if err := h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	before := view(t, rt)
	var scans int
	store.ObserveRead = func(_ ports.SessionID, kind string, _ int64, _ ports.EventSeq) {
		if kind == "scan" || kind == "resume" {
			scans++
		}
	}
	next, err := rt.Resume(ctx, "t", "s")
	if err != nil {
		t.Fatal(err)
	}
	if scans > 2 {
		t.Errorf("resume scans = %d", scans)
	}
	after := view(t, rt)
	if !reflect.DeepEqual(before.Messages, after.Messages) || after.ChargedTokens != before.ChargedTokens {
		t.Fatal("resume changed history")
	}
	if _, err := next.Inject(ctx, "two", ports.InboxEntry{Text: "after"}); err != nil {
		t.Fatal(err)
	}
	if got := view(t, rt); len(got.Messages) != 4 || len(got.Receipts) != 2 {
		t.Fatal("resume lost input")
	}
}
