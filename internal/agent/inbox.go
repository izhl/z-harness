package agent

import (
	"context"
	"errors"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/model/native"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

func (r *runtime) queuePaused(ctx context.Context, sid ports.SessionID, reference string, id ports.CommandID, entry ports.InboxEntry) (receipt ports.CommandReceipt, err error) {
	lock := r.controlLock(sid)
	lock.Lock()
	defer lock.Unlock()
	// The original checked handle belongs to one approval only. Resolve
	// retries before taking a new lease, even across an approval handoff.
	if r.cfg.Task.ID != "" {
		s, err := r.read(ctx, r.cfg.TenantID, sid)
		if err != nil {
			return receipt, err
		}
		if old, ok, err := duplicate(s, id, inputDigest(entry)); ok || err != nil {
			return old, err
		}
		if s.Pending == nil || s.Pending.Reference != reference {
			return receipt, ports.ErrClosed
		}
		if !r.now().Before(s.Pending.Deadline) {
			return receipt, ports.ErrBusy
		}
	}
	h, err := r.open(ctx, r.cfg.TenantID, sid, false, true)
	if err != nil {
		return receipt, err
	}
	defer func() { err = errors.Join(err, h.Dispose(context.Background())) }()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.s.Pending == nil || h.s.TaskConfig != nil && h.s.Pending.Reference != reference {
		return receipt, ports.ErrClosed
	}
	return h.injectLocked(ctx, id, entry, false)
}

func (h *handle) begin(ctx context.Context, id ports.CommandID, batch ...ports.SessionEvent) error {
	h.failure = ""
	start := event.Data{Command: id}
	if h.s.TaskConfig != nil {
		start.Deadline = h.r.now().Add(h.r.cfg.MaxTurnDuration).UnixNano()
		if history := h.s.TaskHistory; len(history) > 0 && history[len(history)-1].Next == id {
			start.Deadline = h.s.Task.Deadline.UnixNano()
		}
	}
	batch = append(batch, event.New("turn/started", start), event.New("inbox/spliced", event.Data{Command: id, Result: "claim"}))
	return h.write(ctx, false, batch...)
}

func (h *handle) activity(ctx context.Context) (context.Context, context.CancelFunc) {
	h.elapsedBase = h.s.ActiveNS
	h.activeAt = time.Now()
	ctx = context.WithoutCancel(ctx)
	left := h.r.cfg.MaxTurnDuration - time.Duration(h.elapsedBase)
	if t := h.s.Task; t != nil {
		if remaining := t.Deadline.Sub(h.r.now()); remaining <= left {
			return context.WithTimeoutCause(ctx, remaining, errTaskDeadline)
		}
	}
	return context.WithTimeout(ctx, left)
}
func (h *handle) elapsed() int64 {
	if h.activeAt.IsZero() {
		return h.s.ActiveNS
	}
	return h.elapsedBase + time.Since(h.activeAt).Nanoseconds()
}

// 同一轮的追加指令在步间领取。普通后续输入只在前一轮自然结束后开启新轮。
func (h *handle) steering() ports.CommandID {
	for _, q := range h.s.Inbox {
		if q.Entry.Mode == ports.Steering {
			return q.ID
		}
	}
	return ""
}

// 恢复与在线推进只依据上一轮已提交的自然终态领取后续输入。
func (h *handle) followUp() ports.CommandID {
	if h.s.Turn == "" && h.s.Status == ports.Completed {
		for _, q := range h.s.Inbox {
			if q.Entry.Mode == ports.FollowUp {
				return q.ID
			}
			if h.s.TaskConfig != nil {
				// A legacy steering head needs an explicit disposition.
				break
			}
		}
	}
	return ""
}

func (h *handle) runQueue(ctx context.Context, approvalDeadline time.Time, owner ports.CommandID, ex *execution) {
	current := owner
	for {
		err := h.run(ctx, approvalDeadline)
		h.mu.Lock()
		if current == owner {
			// 后续轮次独立交付回执，失败只归属各自的命令。
			ex.receipt, ex.err = h.s.Receipts[owner], err
			close(ex.ownerDone)
		}
		current = h.followUp()
		if current != "" && h.r.cfg.Task.PauseAfterRound && h.s.PendingGoalRound() == current {
			current = ""
		}
		ex.cancel()
		if err != nil || !h.available() || current == "" || h.begin(context.WithoutCancel(ctx), current) != nil {
			// 领取判断和退出共用一次加锁，防止最后一项入队时错过自然结束。
			h.active = nil
			close(ex.done)
			h.mu.Unlock()
			return
		}
		// 内置请求的首个本地接纳或拒绝仍与领取一起对原调用可见。
		// 自定义适配器、来源授权和外部存储可能等待宿主，不在交接范围内。
		cfg := h.r.cfg
		_, builtin := cfg.Model.(*native.Client)
		_, local := cfg.Log.(*jsonl.Store)
		if ex.receipt.ID == owner && ex.handoff == nil && builtin && local && h.s.Fork == nil &&
			cfg.Discover == nil && cfg.AuthorizeContext == nil && cfg.Observer == nil {
			ex.handoff = h.changed
		}
		ctx, ex.cancel = h.activity(ctx)
		approvalDeadline = time.Time{}
		h.mu.Unlock()
	}
}

func (h *handle) claim(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.s.Claim != nil {
		return nil
	}
	id := h.steering()
	if id == "" {
		return nil
	}
	return h.write(ctx, false, event.New("inbox/spliced", event.Data{Command: id, Result: "claim"}))
}

func (h *handle) discard(reason string) []ports.SessionEvent {
	q := h.s.Claim
	if q == nil {
		return nil
	}
	result := []ports.SessionEvent{event.New("inbox/spliced", event.Data{Command: q.ID, ClaimSeq: q.ClaimSeq, Result: "discard", Reason: reason})}
	if q.ID != h.s.Turn {
		result = append(result, executed(q.ID, ports.Failed, reason))
	}
	return result
}
