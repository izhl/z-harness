package agent

import (
	"context"
	"errors"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

// 自定义日志可在接收事务内保证租户内的命令互斥，旧的公开存储接口保持不变。
func (r *runtime) checkCommand(ctx context.Context, sid ports.SessionID, id ports.CommandID, digest string) error {
	if !validText(string(id), 160) {
		return ports.ErrInvalidCommand
	}
	if log, ok := r.cfg.Log.(interface {
		CheckCommand(context.Context, ports.TenantID, ports.SessionID, ports.CommandID, string) error
	}); ok {
		return log.CheckCommand(ctx, r.cfg.TenantID, sid, id, digest)
	}
	return nil
}

func duplicate(s *projection.State, id ports.CommandID, digest string) (ports.CommandReceipt, bool, error) {
	if !validText(string(id), 160) {
		return ports.CommandReceipt{}, false, ports.ErrInvalidCommand
	}
	old, ok := s.Receipts[id]
	if ok && s.Digests[id] != digest {
		return ports.CommandReceipt{}, false, ports.ErrCommandConflict
	}
	return old, ok, nil
}

func accept(id ports.CommandID, digest string) ports.SessionEvent {
	return event.New("command/accepted", event.Data{Command: id, Digest: digest})
}

func executed(id ports.CommandID, status ports.Status, result string) ports.SessionEvent {
	return event.New("command/executed", event.Data{Command: id, Status: status, Result: result})
}

// 等待执行或重投期间可能发生撤权。取消本身仍可停止在途操作，回执交付在锁外单独核验。
func (h *handle) guardReceipt(ctx context.Context, receipt *ports.CommandReceipt, err *error) {
	if receipt.ID != "" {
		if denied := h.checkForkRead(ctx); denied != nil {
			*receipt, *err = ports.CommandReceipt{}, denied
		}
	}
}

func (h *handle) Inject(ctx context.Context, id ports.CommandID, entry ports.InboxEntry) (receipt ports.CommandReceipt, err error) {
	var zero ports.CommandReceipt
	defer h.guardReceipt(ctx, &receipt, &err)
	if err := h.checkForkRead(ctx); err != nil {
		return zero, err
	}
	entry, err = h.r.filterEntry(ctx, entry)
	if err != nil {
		return zero, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed() && h.s.Pending != nil && !h.closing && entry.Mode != "" {
		sid, reference := h.s.SessionID, h.s.Pending.Reference
		h.mu.Unlock()
		receipt, err := h.r.queuePaused(ctx, sid, reference, id, entry)
		h.mu.Lock()
		return receipt, err
	}
	return h.injectLocked(ctx, id, entry, false)
}

func inputDigest(entry ports.InboxEntry) string {
	return event.Digest([]any{"inject", entry})
}

func (h *handle) injectLocked(ctx context.Context, id ports.CommandID, entry ports.InboxEntry, queueOnly bool) (ports.CommandReceipt, error) {
	var zero ports.CommandReceipt
	digest := inputDigest(entry)
	if !h.available() {
		return zero, ports.ErrClosed
	}
	if receipt, ok, err := duplicate(h.s, id, digest); ok || err != nil {
		return receipt, err
	}
	if queueOnly && !h.acceptsQueue() {
		return zero, ports.ErrBusy
	}
	if err := h.r.checkCommand(ctx, h.s.SessionID, id, digest); err != nil {
		return zero, err
	}
	if h.s.Status == ports.NeedsVerification || len(h.s.Unverified) != 0 {
		return zero, ports.ErrUnverified
	}
	queued := event.New("command/accepted", event.Data{Command: id, Digest: digest, Input: &entry, Source: h.r.cfg.Subject, Untrusted: true})
	if h.active != nil || h.s.Turn != "" || entry.Mode == ports.Steering || entry.Mode == ports.FollowUp && h.s.Status != ports.Completed {
		// A driver can still be active after committing the terminal batch.
		if entry.Mode == "" || !queueOnly && h.s.TaskConfig != nil && !h.acceptsQueue() {
			return zero, ports.ErrBusy
		}
		if err := h.write(ctx, false, queued); err != nil {
			return zero, err
		}
		return h.s.Receipts[id], nil
	}
	if h.s.TaskConfig != nil && len(h.s.Inbox) > 0 {
		return zero, ports.ErrBusy
	}
	if err := h.begin(ctx, id, queued); err != nil {
		return zero, err
	}
	return h.runAndWait(ctx, id, time.Time{}, h.s.Task != nil)
}

func (h *handle) acceptsQueue() bool {
	return h.s.Turn != "" && !h.s.Canceled && (h.s.Pending == nil || h.r.now().Before(h.s.Pending.Deadline))
}

// 一旦持久接收，调用方的等待期限与执行生命周期分离。显式 Cancel 才撤销本轮。
func (h *handle) runAndWait(ctx context.Context, id ports.CommandID, approvalDeadline time.Time, drain bool) (ports.CommandReceipt, error) {
	run, cancel := h.activity(ctx)
	ex := &execution{cancel: cancel, ownerDone: make(chan struct{}), done: make(chan struct{})}
	h.active = ex
	ready := ex.ownerDone
	if drain {
		// 恢复和审批会交还短租约，必须等后续轮次退出。
		ready = ex.done
	}
	go h.runQueue(run, approvalDeadline, id, ex)
	h.mu.Unlock()
	select {
	case <-ready:
	case <-ctx.Done():
	}
	h.mu.Lock()
	select {
	case <-ex.ownerDone:
		if ex.handoff != nil {
			h.mu.Unlock()
			select {
			case <-ex.handoff:
			case <-ex.done:
			case <-ctx.Done():
			}
			h.mu.Lock()
		}
		return ex.receipt, ex.err
	default:
		// 取消等待可能与提交相邻。已落盘的终态不能退回最初的 accepted。
		if receipt := h.s.Receipts[id]; receipt.Ack != "executed" {
			return receipt, ctx.Err()
		}
		h.mu.Unlock()
		<-ex.ownerDone
		h.mu.Lock()
		return ex.receipt, ex.err
	}
}

func (h *handle) Cancel(ctx context.Context, id ports.CommandID, o ports.CancelOptions) (receipt ports.CommandReceipt, err error) {
	var zero ports.CommandReceipt
	defer h.guardReceipt(ctx, &receipt, &err)
	digest := event.Digest([]any{"cancel", o})
	if err := h.r.checkCommand(ctx, h.s.SessionID, id, digest); err != nil {
		return zero, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed() && h.s.Pending != nil && !h.closing {
		h.mu.Unlock()
		receipt, err := h.r.cancelPaused(ctx, h.s.SessionID, id, o)
		h.mu.Lock()
		return receipt, err
	}
	if !h.available() {
		return zero, ports.ErrClosed
	}
	if receipt, ok, err := duplicate(h.s, id, digest); ok || err != nil {
		return receipt, err
	}
	if h.active == nil || o.Target == "" || h.s.Turn != o.Target {
		return zero, ports.ErrInvalidCommand
	}
	batch := []ports.SessionEvent{event.New("command/accepted", event.Data{Command: id, Digest: digest, Reason: "cancel"})}
	if !o.KeepInbox {
		for _, q := range h.s.Inbox {
			batch = append(batch, event.New("inbox/spliced", event.Data{Command: q.ID, Result: "discard", Reason: "cancel"}), executed(q.ID, ports.Canceled, ""))
		}
	}
	batch = append(batch, executed(id, ports.Completed, "cancel_requested"))
	if err := h.write(ctx, false, batch...); err != nil {
		return zero, err
	}
	h.active.cancel()
	return h.s.Receipts[id], nil
}

func (r *runtime) SubmitControl(ctx context.Context, c ports.ControlCommand) (receipt ports.CommandReceipt, err error) {
	if err = r.check(c.TenantID); err != nil {
		return receipt, err
	}
	subject, digest, err := r.authorizeControl(ctx, c)
	if err != nil {
		return receipt, err
	}
	target := c.SessionID
	if c.Kind == ports.Fork {
		target = projection.ForkID(c.TenantID, c.ID)
	}
	if err = r.checkCommand(ctx, target, c.ID, digest); err != nil {
		return receipt, err
	}
	if c.Kind == ports.Fork {
		return r.fork(ctx, c, subject, digest)
	}
	// 恢复审批或查证时可能交还短租约。用持久记录复核当前来源，已落盘的结果不得重新派发。
	defer func() {
		if receipt.ID == "" {
			return
		}
		denied := r.checkControl(ctx, c, digest)
		if denied == nil {
			_, denied = r.read(ctx, c.TenantID, c.SessionID)
		}
		if denied != nil {
			receipt, err = ports.CommandReceipt{}, denied
		}
	}()
	receipt, next, err := r.controlHandoff(ctx, c, subject, digest)
	if err != nil || next == nil {
		return receipt, err
	}
	// 持久决议与执行分离，不能让慢工具阻塞晚到审计和其他会话。
	defer func() { err = errors.Join(err, next.Dispose(context.Background())) }()
	return receipt, next.resumeApproval(context.WithoutCancel(ctx))
}

func (r *runtime) filterEntry(ctx context.Context, entry ports.InboxEntry) (ports.InboxEntry, error) {
	if !validText(entry.Text, 1<<20) || (entry.Mode != "" && entry.Mode != ports.Steering && entry.Mode != ports.FollowUp) ||
		entry.Summarizable && (!r.cfg.Context.TextSummaries || entry.Mode == ports.Steering) {
		return entry, ports.ErrInvalidCommand
	}
	if f := r.cfg.FilterInput; f != nil {
		text, err := f(ctx, entry.Text)
		if err != nil || !validText(text, 1<<20) {
			return entry, ports.ErrDenied
		}
		entry.Text = text
	}
	return entry, nil
}
