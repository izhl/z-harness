package agent

import (
	"context"
	"errors"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/projection"
)

func (r *runtime) Progress(ctx context.Context, t ports.TenantID, id ports.SessionID, after ports.EventSeq) (ports.ProgressPage, error) {
	var zero ports.ProgressPage
	if err := r.check(t); err != nil {
		return zero, err
	}
	s, events, err := projection.LoadProgress(ctx, r.cfg.Log, t, id, r.cfg.AuthorizeForkSource, after)
	if err != nil {
		return zero, err
	}
	if _, err = r.authorized(ctx, r.cfg.Log, s, true); err != nil {
		return zero, err
	}
	if after > s.LastSeq {
		return zero, ports.ErrInvalidCursor
	}
	return ports.ProgressPage{Status: s.Status, LastSeq: s.LastSeq, Events: events}, nil
}

func (r *runtime) owner(id ports.SessionID) *handle {
	r.mu.Lock()
	defer r.mu.Unlock()
	for h := range r.handles {
		if !h.closed() && h.s.SessionID == id {
			return h
		}
	}
	return nil
}

func (r *runtime) WaitIdle(ctx context.Context, t ports.TenantID, id ports.SessionID) error {
	if err := r.check(t); err != nil {
		return err
	}
	h := r.owner(id)
	if h == nil {
		return nil
	}
	h.mu.Lock()
	ex := h.active
	h.mu.Unlock()
	if ex == nil {
		return nil
	}
	select {
	case <-ex.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *runtime) CancelActive(ctx context.Context, t ports.TenantID, id ports.SessionID, cmd ports.CommandID) error {
	if err := r.check(t); err != nil {
		return err
	}
	h := r.owner(id)
	if h == nil {
		return ports.ErrBusy
	}
	h.mu.Lock()
	target := h.s.Turn
	h.mu.Unlock()
	if target == "" {
		return ports.ErrBusy
	}
	_, err := h.Cancel(ctx, cmd, ports.CancelOptions{Target: target})
	return err
}

func (r *runtime) Queue(ctx context.Context, t ports.TenantID, id ports.SessionID, cmd ports.CommandID, entry ports.InboxEntry) (receipt ports.CommandReceipt, err error) {
	if err = r.check(t); err != nil {
		return receipt, err
	}
	if entry.Mode == "" {
		return receipt, ports.ErrInvalidCommand
	}
	entry, err = r.filterEntry(ctx, entry)
	if err != nil {
		return receipt, err
	}
	// Serialize with the short lease that replaces the writer on approval.
	lock := r.controlLock(id)
	lock.Lock()
	defer lock.Unlock()
	h := r.owner(id)
	if h != nil {
		h.mu.Lock()
		turn := h.s.Turn
		h.mu.Unlock()
		if err = h.checkForkRead(ctx); err != nil {
			return receipt, err
		}
		h.mu.Lock()
		if h.available() && h.s.Turn == turn {
			defer h.guardReceipt(ctx, &receipt, &err)
			defer h.mu.Unlock()
			return h.injectLocked(ctx, cmd, entry, true)
		}
		h.mu.Unlock()
	}

	// Authorization may outlive the writer or the turn. Read the current
	// authorized history without taking a new lease for a retry.
	s, err := r.read(ctx, t, id)
	if err != nil {
		return receipt, err
	}
	if err := r.check(t); err != nil {
		return receipt, err
	}
	if r.cfg.Model == nil {
		return receipt, ports.ErrSessionReadOnly
	}
	if !r.compatible(s) {
		return receipt, ports.ErrBinding
	}
	if old, ok, e := duplicate(s, cmd, inputDigest(entry)); ok || e != nil {
		return old, e
	}
	// Only a caller that found a paused session can add new input to it.
	if h != nil || s.Pending == nil || !r.now().Before(s.Pending.Deadline) {
		return receipt, ports.ErrBusy
	}
	h, err = r.open(ctx, t, id, false, true)
	if err != nil {
		return receipt, err
	}
	defer func() { err = errors.Join(err, h.Dispose(context.Background())) }()
	defer h.guardReceipt(ctx, &receipt, &err)
	if err = h.checkForkRead(ctx); err != nil {
		return receipt, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.s.Pending == nil || h.s.Pending.Reference != s.Pending.Reference {
		return receipt, ports.ErrBusy
	}
	return h.injectLocked(ctx, cmd, entry, true)
}
