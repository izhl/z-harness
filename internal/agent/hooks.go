package agent

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// One worker and one decision chain per runtime. Never spawn a replacement
// for a callback that ignored cancellation.
const (
	hookTimeout   = time.Second
	hookQueueSize = 256
)

type loopHooks struct {
	observers []ports.LoopHook
	decisions []ports.LoopHook
	busy      atomic.Bool
	queue     chan ports.HookEvent
	done      chan struct{}
	stop      context.CancelFunc
}

func (l *loopHooks) configure(hooks []ports.LoopHook) error {
	ids := make(map[string]bool)
	for _, h := range hooks {
		if h.Observe != nil {
			l.observers = append(l.observers, h)
		}
		if h.Decide == nil {
			if h.PolicyID != "" || h.Observe == nil {
				return ports.ErrConfig
			}
			continue
		}
		if !validText(h.PolicyID, 128) || ids[h.PolicyID] {
			return ports.ErrConfig
		}
		ids[h.PolicyID] = true
		l.decisions = append(l.decisions, h)
	}
	return nil
}

func (l *loopHooks) enabled() bool {
	return l.queue != nil || len(l.decisions) != 0
}

func (h *handle) beforeModel(ctx context.Context, point ports.HookEvent) error {
	if err := h.r.hooks.before(ctx, point); err != nil {
		return err
	}
	if len(h.r.hooks.decisions) > 0 {
		return h.checkModelPermit(ctx)
	}
	return ctx.Err()
}

func (l *loopHooks) start() {
	if len(l.observers) == 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	l.stop = cancel
	l.queue = make(chan ports.HookEvent, hookQueueSize)
	l.done = make(chan struct{})
	go func() {
		defer close(l.done)
		for e := range l.queue {
			if ctx.Err() != nil {
				return
			}
			for _, h := range l.observers {
				if ctx.Err() != nil {
					return
				}
				observeHook(ctx, h, e)
			}
		}
	}()
}

func observeHook(parent context.Context, h ports.LoopHook, e ports.HookEvent) {
	defer func() { _ = recover() }()
	ctx, cancel := context.WithTimeout(parent, hookTimeout)
	defer cancel()
	_ = h.Observe(ctx, e)
}

// Writers only enqueue values. The worker never borrows the handle, caller
// context, or storage lock to call an observer.
func (l *loopHooks) emit(e ports.HookEvent) {
	select {
	case l.queue <- e:
	default:
	}
}

// All producers have stopped before shutdown. Bound the total drain time.
func (l *loopHooks) close() {
	if l.queue == nil {
		return
	}
	close(l.queue)
	defer l.stop()
	timer := time.NewTimer(hookTimeout)
	defer timer.Stop()
	select {
	case <-l.done:
	case <-timer.C:
	}
}

var errHookTimeout = fmt.Errorf("hook timeout: %w", ports.ErrDenied)

func blockedCode(err error, denial string) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, errTaskDeadline), errors.Is(err, errHookTimeout):
		return "deadline_exceeded"
	case errors.Is(err, ports.ErrDenied):
		return denial
	}
	return "not_started"
}

// Keep caller values private while sharing the earlier parent timer.
type hookParent struct{ context.Context }

func (hookParent) Value(any) any { return nil }

// before leaves policy, lease, approval and cancellation checks in the
// execution path. Only the goroutine running the chain can release its slot.
func (l *loopHooks) before(parent context.Context, e ports.HookEvent) error {
	l.emit(e)
	if len(l.decisions) == 0 {
		// Callers check their own context. Observation cannot veto dispatch.
		return nil
	}
	if err := parent.Err(); err != nil {
		return err
	}
	if !l.busy.CompareAndSwap(false, true) {
		return ports.ErrDenied
	}
	deadline := time.Now().Add(hookTimeout)
	var ctx context.Context
	var cancel context.CancelFunc
	if d, ok := parent.Deadline(); ok && !d.After(deadline) {
		ctx, cancel = context.WithCancel(hookParent{parent})
	} else {
		ctx, cancel = context.WithDeadline(hookParent{parent}, deadline)
	}
	defer cancel()
	result := make(chan bool, 1)
	go func() {
		allow := false
		defer func() {
			_ = recover()
			l.busy.Store(false)
			result <- allow
		}()
		for _, hook := range l.decisions {
			if ctx.Err() != nil || parent.Err() != nil {
				return
			}
			decision, err := hook.Decide(ctx, e)
			if err != nil || decision != ports.HookAllow {
				return
			}
		}
		allow = true
	}()
	select {
	case <-parent.Done():
		return parent.Err()
	case <-ctx.Done():
	case ok := <-result:
		if ctx.Err() == nil && time.Now().Before(deadline) {
			if err := parent.Err(); err != nil || ok {
				return err
			}
			return ports.ErrDenied
		}
	}
	if err := parent.Err(); err != nil {
		return err
	}
	return errHookTimeout
}
