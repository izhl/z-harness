//go:build linux || darwin

package jsonl

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// 同名跨租户和同租户其他会话的释放均不能切断仍有容量的交接链。
func TestInterleavedProofs(t *testing.T) {
	for _, size := range []int{2, 15, 16, 17} {
		for _, tenant := range []bool{false, true} {
			t.Run(fmt.Sprintf("size%d_sameTenant%t", size, tenant), func(t *testing.T) {
				s := newStore(t, t.TempDir())
				ctx := t.Context()
				orig := create(t, s).(*writer)
				must(t, orig.Close(ctx))
				for i := 1; i < size; i++ {
					h := testHeader()
					if tenant {
						h.SessionID = ports.SessionID(fmt.Sprint("s", i))
					} else {
						h.TenantID = ports.TenantID(fmt.Sprint("t", i))
					}
					other, err := s.Create(ctx, h)
					must(t, err)
					must(t, other.Close(ctx))
				}
				if len(s.handoffs) != min(size, 16) {
					t.Fatal("交接证明数错误", len(s.handoffs))
				}
				a, err := s.AcquireWrite(ctx, "t", "s", "next", time.Minute)
				must(t, err)
				defer a.Close(ctx)
				must(t, a.Renew(ctx))
				tails := 0
				s.ObserveRead = func(_ ports.SessionID, kind string, n int64, _ ports.EventSeq) {
					if kind == "tail" {
						tails++
						if n != orig.end {
							t.Fatal(n)
						}
					}
				}
				var c Cursor
				page, err := s.ReadDrain(ctx, orig, &c, 0, orig.seq)
				must(t, err)
				if tails != 1 || len(page) != 2 {
					t.Fatal("首次交付缺完整核对")
				}
				for range 2 {
					_, err := a.Append(ctx, a.LastSeq(), a.Epoch(), ports.SessionEvent{Type: "session/lease-acquired"})
					must(t, err)
					must(t, c.Check(ctx))
				}
				want := 1
				if size > 16 {
					want = 3
				}
				if tails != want || c.seq != orig.seq || c.offset != orig.end {
					t.Fatalf("重验 %d 次，期望 %d，游标 %d", tails, want, c.seq)
				}
				if _, err := s.AcquireWrite(ctx, "t", "s", "lost", time.Minute); !errors.Is(err, ports.ErrLocked) {
					t.Fatal(err)
				}
			})
		}
	}
}

type pendingContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *pendingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

// 用尚未完成的同步信号固定写前窗口，不依赖文件系统的同步速度。
// 同租户不能读到待确认的批次，其他租户必须可以继续提交及续租。
func TestPendingSyncIsolation(t *testing.T) {
	s := newStore(t, t.TempDir())
	ctx := t.Context()
	w := create(t, s)
	header := testHeader()
	header.TenantID = "other"
	other, err := s.Create(ctx, header)
	must(t, err)
	defer other.Close(ctx)
	pending := make(chan struct{})
	s.syncing = map[ports.TenantID]chan struct{}{"t": pending}
	finish := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.syncing["t"] != nil {
			delete(s.syncing, "t")
			close(pending)
		}
	}
	defer finish()
	same, unrelated := make(chan error, 1), make(chan error, 1)
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	observed := &pendingContext{Context: waitCtx, waiting: make(chan struct{})}
	go func() {
		r, err := s.OpenRead(observed, "t", "s")
		if err == nil {
			err = r.Close(ctx)
		}
		same <- err
	}()
	select {
	case <-observed.waiting:
	case err := <-same:
		t.Fatalf("读快照未等待 %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("未进入等待")
	}
	go func() {
		_, err := other.Append(ctx, other.LastSeq(), other.Epoch(), ports.SessionEvent{Type: "session/lease-acquired"})
		if err == nil {
			err = other.Renew(ctx)
		}
		unrelated <- err
	}()
	select {
	case err := <-same:
		t.Fatalf("同步完成前读快照已返回 %v", err)
	case err := <-unrelated:
		must(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("无关写者被另一租户阻塞")
	}
	cancel()
	select {
	case err := <-same:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("取消被同步阻塞")
	}
	finish()
	r := openRead(t, s)
	must(t, r.Close(ctx))
	must(t, w.Renew(ctx))
	if len(s.syncing) != 0 {
		t.Fatal("同步信号未回收")
	}
}

func TestTenantWriterCounts(t *testing.T) {
	s := newStore(t, t.TempDir())
	ctx := t.Context()
	w := create(t, s)
	h := testHeader()
	h.SessionID = "s2"
	second, err := s.Create(ctx, h)
	must(t, err)
	must(t, w.Close(ctx))
	must(t, w.Close(ctx))
	if len(s.tenants) != 1 || s.tenants["t"] != 1 {
		t.Fatal(s.tenants)
	}
	h.TenantID = "other"
	last, err := s.Create(ctx, h)
	must(t, err)
	if len(s.tenants) != 2 {
		t.Fatal(s.tenants)
	}
	must(t, second.Close(ctx))
	// 过期接管要先移除旧写者。旧句柄关闭不能删掉继任者。
	last.(*writer).expires = time.Time{}
	next, err := s.AcquireWrite(ctx, h.TenantID, h.SessionID, "next", time.Minute)
	must(t, err)
	must(t, last.Close(ctx))
	if len(s.tenants) != 1 || s.tenants["other"] != 1 {
		t.Fatal(s.tenants)
	}
	must(t, next.Close(ctx))
	if len(s.tenants) != 0 || s.dir != nil {
		t.Fatal("未清理写者")
	}
}
