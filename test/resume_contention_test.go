package core_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// 所有竞争者都返回后才释放胜者。不同 Runtime 共享同一物理 Store。
func TestResumeContention(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	store, err := jsonl.New(cfg.DataDir, cfg.KeyDir)
	crashCheck(t, err)
	cfg.Log = store
	cfg.DataDir, cfg.KeyDir = "", ""
	owner := runtimeFor(t, cfg)
	first := create(t, owner)
	input(t, first, "seed")
	crashCheck(t, first.Dispose(ctx))
	const n = 16
	var ready sync.WaitGroup
	start := make(chan struct{})
	type result struct {
		h   api.AgentHandle
		err error
	}
	done := make(chan result, n)
	ready.Add(n)
	for range n {
		rt := runtimeFor(t, cfg)
		go func() {
			ready.Done()
			<-start
			h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
			done <- result{h, err}
		}()
	}
	ready.Wait()
	close(start)
	var winner api.AgentHandle
	for range n {
		got := <-done
		if errors.Is(got.err, ports.ErrLocked) && got.h == nil {
			continue
		}
		crashCheck(t, got.err)
		if got.h == nil || winner != nil {
			t.Fatal("重复或无效写权")
		}
		winner = got.h
	}
	if winner == nil {
		t.Fatal("全部等待写权")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if h, err := owner.Resume(canceled, session.TenantID, session.SessionID); h != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	input(t, winner, "next")
	crashCheck(t, winner.Dispose(ctx))
	next, err := owner.Resume(ctx, session.TenantID, session.SessionID)
	crashCheck(t, err)
	input(t, next, "last")
	if len(replay(t, owner).Receipts) != 3 {
		t.Fatal("接管后回执不完整")
	}
}
