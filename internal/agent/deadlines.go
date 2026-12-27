package agent

import (
	"context"
	"hash/fnv"
	"sync"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

func (r *runtime) now() time.Time {
	if r.cfg.Clock != nil {
		return r.cfg.Clock.Now().UTC()
	}
	return time.Now().UTC()
}

// 控制操作在本进程内按会话排队。终态仍由写租约、期望序号和持久期限裁决。
func (r *runtime) controlLock(id ports.SessionID) *sync.Mutex {
	hash := fnv.New32a()
	hash.Write([]byte(id))
	return &r.controlLocks[int(hash.Sum32()%uint32(len(r.controlLocks)))]
}

// 调用方持有 r.mu。进程定时器只负责唤醒，不能以触发时刻替代持久 deadline。
func (r *runtime) watchLocked(s *projection.State) {
	tenant, id, pending := s.TenantID, s.SessionID, s.Pending
	if pending == nil || pending.Resolved() || r.timers[pending.Reference] != nil || r.check(tenant) != nil {
		return
	}
	ref := pending.Reference
	r.timerWG.Add(1)
	fire := func() {
		defer r.timerWG.Done()
		r.unwatch(ref)
		r.checkDeadline(tenant, id, ref)
	}
	delay := max(0, pending.Deadline.Sub(r.now()))
	if r.cfg.Clock != nil {
		r.timers[ref] = r.cfg.Clock.AfterFunc(delay, fire)
	} else {
		r.timers[ref] = time.AfterFunc(delay, fire)
	}
}

func (r *runtime) checkDeadline(tenant ports.TenantID, id ports.SessionID, ref string) {
	lock := r.controlLock(id)
	lock.Lock()
	defer lock.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), ttl)
	defer cancel()
	// 旧计时器不会取得新审批或已关闭轮次的处理权。
	s, err := r.read(ctx, tenant, id)
	if err != nil || s.Pending == nil || s.Pending.Reference != ref || s.Pending.Resolved() {
		return
	}
	if r.now().Before(s.Pending.Deadline) {
		r.mu.Lock()
		r.watchLocked(s)
		r.mu.Unlock()
		return
	}
	h, err := r.open(ctx, tenant, id, false, true)
	if err != nil {
		return // 失去写权后只能由合法写者或下一次恢复处理。
	}
	defer h.Dispose(context.Background())
	h.mu.Lock()
	defer h.mu.Unlock()
	a := h.s.Pending
	if a == nil || a.Reference != ref || a.Resolved() {
		return
	}
	if r.now().Before(a.Deadline) {
		r.mu.Lock()
		r.watchLocked(h.s)
		r.mu.Unlock()
		return
	}
	_ = h.expireLocked(ctx)
}

func (r *runtime) stopLocked(ref string) {
	if t := r.timers[ref]; t != nil {
		if t.Stop() {
			r.timerWG.Done()
		}
		delete(r.timers, ref)
	}
}

func (r *runtime) unwatch(ref string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopLocked(ref)
}

func (r *runtime) stopTimersLocked() {
	for ref := range r.timers {
		r.stopLocked(ref)
	}
}

// expireLocked 在同一提交中裁决剩余审批、闭合工具对与轮次，并原子释放写租约。
// 不写 turn/resumed，不修改已有决议，不调用工具或模型。
func (h *handle) expireLocked(ctx context.Context, late ...ports.SessionEvent) error {
	a := h.s.Pending
	if a == nil || a.Resolved() || h.r.now().Before(a.Deadline) {
		return ports.ErrApprovalRequired
	}
	reason := "approval_timeout"
	if task := h.s.Task; task != nil && a.Deadline.Equal(task.Deadline) {
		reason = "deadline"
	}
	return h.closePaused(ctx, ports.Failed, reason, "clock", late...)
}

// cancelPaused 只接受明确指向当前轮次的取消。保持原 handle 关闭，使用短租约裁决。
func (r *runtime) cancelPaused(ctx context.Context, sid ports.SessionID, id ports.CommandID, o ports.CancelOptions) (ports.CommandReceipt, error) {
	lock := r.controlLock(sid)
	lock.Lock()
	defer lock.Unlock()
	var empty ports.CommandReceipt
	digest := event.Digest([]any{"cancel", o})
	s, err := r.read(ctx, r.cfg.TenantID, sid)
	if err != nil {
		return empty, err
	}
	if old, ok, err := duplicate(s, id, digest); ok || err != nil {
		return old, err
	}
	h, err := r.open(ctx, r.cfg.TenantID, sid, false, true)
	if err != nil {
		return empty, err
	}
	defer h.Dispose(context.Background())
	h.mu.Lock()
	defer h.mu.Unlock()
	if old, ok, err := duplicate(h.s, id, digest); ok || err != nil {
		return old, err
	}
	err = h.cancelPausedLocked(ctx, id, o, h.s.Subject, digest)
	return h.s.Receipts[id], err
}

// 旧句柄和重启后的控制命令在同一写租约内复核目标、期限并闭合整组。
func (h *handle) cancelPausedLocked(ctx context.Context, id ports.CommandID, o ports.CancelOptions, subject, digest string) error {
	a := h.s.Pending
	if a == nil || a.Resolved() || o.Target == "" || o.Target != h.s.Turn {
		return ports.ErrInvalidCommand
	}
	var err error
	if !h.r.now().Before(a.Deadline) {
		err = h.expireLocked(ctx, accept(id, digest), executed(id, ports.Completed, "no_effect"))
	} else {
		batch := []ports.SessionEvent{event.New("command/accepted", event.Data{Command: id, Digest: digest, Reason: "cancel", Reference: string(o.Target), Subject: subject})}
		if !o.KeepInbox {
			for _, q := range h.s.Inbox {
				batch = append(batch, event.New("inbox/spliced", event.Data{Command: q.ID, Result: "discard", Reason: "cancel"}), executed(q.ID, ports.Canceled, ""))
			}
		}
		batch = append(batch, executed(id, ports.Completed, "cancel_requested"))
		err = h.closePaused(ctx, ports.Canceled, "canceled", subject, batch...)
	}
	if err == nil {
		h.r.unwatch(a.Reference)
	}
	return err
}

func (h *handle) closePaused(ctx context.Context, status ports.Status, reason, subject string, extra ...ports.SessionEvent) error {
	s, a := h.s, h.s.Pending
	var batch []ports.SessionEvent
	decisions := make(map[string]string, len(a.Items))
	trigger := ""
	for _, item := range a.Items {
		decisions[item.CallID] = item.Decision
		if item.Decision != "" {
			continue
		}
		basis := "group_timeout"
		if trigger == "" {
			trigger, basis = item.CallID, "deadline"
		}
		d := event.Data{Reference: a.Reference, CallID: item.CallID, Subject: subject, Result: "timed_out", Reason: basis, TriggerID: trigger}
		if status == ports.Canceled {
			d.Result, d.Reason, d.TriggerID = "rejected", "canceled", ""
			decisions[item.CallID] = "canceled"
		}
		batch = append(batch, event.New("approval/resolved", d))
	}
	var results []ports.SessionEvent
	for _, call := range s.Calls {
		m, ok := s.Outcomes[call.ID]
		code := s.OutcomeCodes[call.ID]
		if !ok {
			m = ports.Message{Role: "tool", ToolCallID: call.ID}
			decision, required := decisions[call.ID]
			m.Content, code = expiredResult(decision, required)
			batch = append(batch, event.New("tool/outcome-recorded", event.Data{Message: &m, Code: code}))
		}
		results = append(results, event.New("tool/result-committed", event.Data{Message: &m, Code: code}))
	}
	batch = append(batch, results...)
	batch = append(batch, extra...)
	batch = append(batch, event.New("step/ended", event.Data{Step: s.Step, Status: status}),
		event.New("turn/ended", event.Data{Status: status, Reason: reason}),
		executed(s.Turn, status, reason))
	return h.write(ctx, true, batch...)
}

func expiredResult(decision string, required bool) (string, string) {
	switch {
	case !required || decision == "approved" || decision == "canceled":
		return "not_dispatched", "ABORTED_BEFORE_DISPATCH"
	case decision == "rejected":
		return "approval_rejected", "TOOL_POLICY_BLOCKED"
	default:
		return "approval_expired", "APPROVAL_TIMEOUT"
	}
}
