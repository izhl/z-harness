package agent

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

type handle struct {
	declined  *event.Data
	usage     ports.Usage
	candidate []byte
	failure   string
	r         *runtime
	w         ports.WriteHandle
	proofs    requestProofs
	s         *projection.State

	// 仅在持锁或新建尚未发布时提交。适配器执行期间允许取消和订阅。
	mu            sync.Mutex
	changed, done chan struct{}
	closing       bool
	closeErr      error
	active        *execution
	activeAt      time.Time
	elapsedBase   int64
}

type execution struct {
	cancel    context.CancelFunc
	handoff   <-chan struct{} // 本地领取后下一次提交或执行者退出
	ownerDone chan struct{}   // 发起命令的回执与错误已确定
	done      chan struct{}   // 包括后续轮次在内的执行者已退出
	receipt   ports.CommandReceipt
	err       error
}

func (h *handle) maintain() {
	ticker := time.NewTicker(ttl / 3)
	defer ticker.Stop()
	for {
		select {
		case <-h.done:
			// 丢失租约时仍可能有工具在响应取消。运行时必须继续等待这些调用退出。
			h.mu.Lock()
			current := h.active
			h.mu.Unlock()
			if current != nil {
				<-current.done
			}
			h.r.mu.Lock()
			delete(h.r.handles, h)
			h.r.mu.Unlock()
			return
		case <-ticker.C:
			h.mu.Lock()
			if !h.closed() {
				if err := h.w.Renew(context.Background()); err != nil {
					h.abandon(err)
				}
			}
			h.mu.Unlock()
		}
	}
}

func (h *handle) closed() bool {
	select {
	case <-h.done:
		return true
	default:
		return false
	}
}

// 提交结果未知时不再用当前句柄写入，由新写者读盘判定。
func (h *handle) abandon(err error) {
	if h.closed() {
		return
	}
	if h.active != nil {
		h.active.cancel()
	}
	h.closeErr = errors.Join(err, h.w.Close(context.Background()))
	close(h.done)
}

func (h *handle) write(ctx context.Context, release bool, events ...ports.SessionEvent) error {
	if h.closed() {
		return ports.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	last := h.s.LastSeq
	var seq ports.EventSeq
	var err error
	for _, e := range events {
		if len(e.Payload) == 0 {
			return ports.ErrCorrupt
		}
	}
	if err := h.s.CheckProposal(events); err != nil {
		return err
	}
	if _, ok := h.w.(ports.VerifiedWriter); ok {
		h.proofs.observe(last, events)
	}
	if release {
		a, ok := h.w.(ports.AtomicWriter)
		if !ok {
			return ports.ErrSessionReadOnly
		}
		events = append(events, event.New("session/lease-released", event.Data{}))
		seq, err = a.Commit(ctx, ports.AtomicCommit{ExpectedSeq: last, Epoch: h.w.Epoch(), Events: events, Release: true})
	} else {
		seq, err = h.w.Append(ctx, last, h.w.Epoch(), events...)
	}
	if err == nil && seq != last+ports.EventSeq(len(events)) {
		err = ports.ErrSeqConflict
	}
	if err == nil {
		for _, e := range events {
			var repeat *ports.ToolRepeat
			if e.Type == "request/dispatched" {
				repeat = h.s.PendingRepeat()
			}
			var hook ports.HookEvent
			var point *ports.HookEvent
			if h.r.hooks.queue != nil {
				point = &hook
			}
			if err = h.s.ApplyLive(e, point); err != nil {
				break
			}
			if hook.Stage != "" {
				h.r.hooks.emit(hook)
			}
			if observer := h.r.cfg.Observer; observer != nil {
				notify(observer, ports.Observation{TenantID: h.s.TenantID, SessionID: h.s.SessionID, Seq: h.s.LastSeq, Type: e.Type, Tokens: h.s.ChargedTokens, Duration: time.Duration(h.s.ActiveNS), Repeat: repeat})
			}
		}
	}
	if err != nil {
		// 命令键冲突在写入前判定，写租约依旧有效。
		if seq != last || !errors.Is(err, ports.ErrCommandConflict) {
			h.abandon(err)
		}
		return err
	}
	close(h.changed)
	h.changed = make(chan struct{})
	if release {
		close(h.done)
	}
	return nil
}

func (h *handle) commit(ctx context.Context, events ...ports.SessionEvent) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return h.write(context.WithoutCancel(ctx), false, events...)
}

func (h *handle) available() bool {
	return !h.closed() && !h.closing && h.r.check(h.s.TenantID) == nil
}

func (h *handle) stop() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closing = true
	if h.active != nil {
		h.active.cancel()
	}
}

func (h *handle) Dispose(ctx context.Context) error {
	h.stop()
	h.mu.Lock()
	defer h.mu.Unlock()
	if current := h.active; current != nil {
		h.mu.Unlock()
		select {
		case <-current.done:
		case <-ctx.Done():
			h.mu.Lock()
			return ctx.Err()
		}
		h.mu.Lock()
	}
	if h.closed() {
		return h.closeErr
	}
	if err := h.w.Flush(ctx); err != nil {
		h.abandon(err)
		return h.closeErr
	}
	if _, ok := h.w.(ports.AtomicWriter); ok {
		if err := h.write(context.WithoutCancel(ctx), true); err != nil {
			return err
		}
	} else {
		h.abandon(nil)
	}
	return h.closeErr
}
