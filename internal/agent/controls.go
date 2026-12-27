package agent

import (
	"context"
	"slices"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/tools"
)

func (r *runtime) authorizeControl(ctx context.Context, c ports.ControlCommand) (subject, digest string, err error) {
	defer func() {
		if recover() != nil {
			subject, digest, err = "", "", ports.ErrDenied
		}
	}()
	if c.Kind != ports.Fork && (!validText(c.Reference, 256) || c.ThroughSeq != 0) || c.CallID != "" && !validText(c.CallID, 256) ||
		c.ArgumentsHash != "" && (len(c.ArgumentsHash) != 64 || c.CallID == "") {
		return "", "", ports.ErrInvalidCommand
	}
	switch c.Kind {
	case ports.Fork:
		if !validText(string(c.ID), 160) || !validText(string(c.SessionID), 160) || c.ThroughSeq == 0 ||
			c.Reference != "" || c.Evidence != "" || c.CallID != "" || c.Conclusion != "" {
			return "", "", ports.ErrInvalidCommand
		}
	case ports.VerifyOutcome:
		if c.Conclusion == ports.QueryOutcome && c.Evidence != "" || c.Conclusion != ports.QueryOutcome && !validText(c.Evidence, 4096) {
			return "", "", ports.ErrInvalidCommand
		}
	case ports.CancelPaused, ports.DiscardQueued:
		if len(c.Reference) > 160 || c.CallID != "" || c.Conclusion != "" || c.Evidence != "" {
			return "", "", ports.ErrInvalidCommand
		}
	case ports.ReconcileBudget:
		if c.CallID != "" || !validText(c.Evidence, 4096) || c.Conclusion != ports.ConfirmedSuccess && c.Conclusion != ports.Inconclusive {
			return "", "", ports.ErrInvalidCommand
		}
	case ports.Approve, ports.Reject:
		if c.Conclusion != "" || c.Evidence != "" {
			return "", "", ports.ErrInvalidCommand
		}
	default:
		return "", "", ports.ErrInvalidCommand
	}
	if r.cfg.AuthorizeControl == nil || r.cfg.AuthorizeControl(ctx, c) != nil {
		return "", "", ports.ErrDenied
	}
	if r.cfg.ControlSubject == nil {
		if c.Kind == ports.Fork || c.Kind == ports.CancelPaused || c.Kind == ports.DiscardQueued || c.Kind == ports.ReconcileBudget {
			return r.cfg.Subject, event.Digest([]any{c, r.cfg.Subject}), nil
		}
		return r.cfg.Subject, event.Digest(c), nil
	}
	subject, err = r.cfg.ControlSubject(ctx, c)
	if err != nil || !validText(subject, 256) {
		return "", "", ports.ErrDenied
	}
	return subject, event.Digest([]any{c, subject}), nil
}

func controlError(receipt ports.CommandReceipt, err error) error {
	if err == nil && receipt.Status == ports.Failed && receipt.Output == "verification_conflict" {
		return ports.ErrCommandConflict
	}
	return err
}

func (r *runtime) controlHandoff(ctx context.Context, c ports.ControlCommand, subject, digest string) (receipt ports.CommandReceipt, next *handle, err error) {
	lock := r.controlLock(c.SessionID)
	lock.Lock()
	defer lock.Unlock()
	s, err := r.read(ctx, c.TenantID, c.SessionID)
	if err != nil {
		return receipt, nil, err
	}
	if old, ok, e := duplicate(s, c.ID, digest); ok || e != nil {
		return old, nil, controlError(old, e)
	}
	if c.Kind == ports.CancelPaused && s.PendingGoalRound() != ports.CommandID(c.Reference) && (s.Pending == nil || s.Pending.Resolved() || s.Turn != ports.CommandID(c.Reference)) {
		return receipt, nil, ports.ErrInvalidCommand
	}
	if c.Kind == ports.DiscardQueued && s.DiscardableInput() != ports.CommandID(c.Reference) {
		return receipt, nil, ports.ErrInvalidCommand
	}
	if c.Kind == ports.ReconcileBudget && s.PendingBudget != ports.AttemptID(c.Reference) {
		return receipt, nil, ports.ErrInvalidCommand
	}
	if (c.Kind == ports.Approve || c.Kind == ports.Reject) && s.Approvals[c.Reference] != nil && s.Approvals[c.Reference].Resolved() {
		if previous, ok, e := r.auditActive(ctx, c, subject, digest); ok {
			return previous, nil, e
		}
	}
	h, err := r.open(ctx, c.TenantID, c.SessionID, false, true)
	if err != nil {
		return receipt, nil, err
	}
	defer func() {
		if disposeErr := h.Dispose(context.Background()); err == nil {
			err = disposeErr
		}
	}()
	receipt, resume, err := h.applyControl(ctx, c, subject, digest)
	if err != nil || !resume {
		return receipt, nil, err
	}
	r.unwatch(c.Reference)
	// 与公开 Resume 相同，先重取写权并校验日志。调用方在释放短租调度锁后再运行 Driver。
	next, err = r.open(context.WithoutCancel(ctx), c.TenantID, c.SessionID, false, false)
	return receipt, next, err
}

// 旧审批完成时，原轮次可能仍执行中。通过当前写者追加审计，不竞争第二份租约。
func (r *runtime) auditActive(ctx context.Context, c ports.ControlCommand, subject, digest string) (ports.CommandReceipt, bool, error) {
	owner := r.owner(c.SessionID)
	if owner == nil {
		return ports.CommandReceipt{}, false, nil
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if !owner.available() {
		return ports.CommandReceipt{}, false, nil
	}
	if old, ok, err := duplicate(owner.s, c.ID, digest); ok || err != nil {
		return old, true, err
	}
	a := owner.s.Approvals[c.Reference]
	if a == nil || !a.Resolved() {
		return ports.CommandReceipt{}, true, ports.ErrInvalidCommand
	}
	if _, err := decide(c, a, subject, owner.s.Subject); err != nil {
		return ports.CommandReceipt{}, true, err
	}
	err := owner.write(ctx, false, noEffect(c, subject, digest, "already_resolved")...)
	return owner.s.Receipts[c.ID], true, err
}

func noEffect(c ports.ControlCommand, subject, digest, reason string) []ports.SessionEvent {
	return []ports.SessionEvent{accept(c.ID, digest), event.New("approval/resolved", event.Data{
		Command: c.ID, Reference: c.Reference, CallID: c.CallID, Subject: subject, Result: "no_effect", Reason: reason,
	}), executed(c.ID, ports.Completed, "no_effect")}
}

func (h *handle) applyControl(ctx context.Context, c ports.ControlCommand, subject, digest string) (ports.CommandReceipt, bool, error) {
	if c.Kind == ports.CancelPaused || c.Kind == ports.DiscardQueued || c.Kind == ports.ReconcileBudget {
		if err := h.r.checkControl(ctx, c, digest); err != nil {
			return ports.CommandReceipt{}, false, err
		}
		if err := h.checkForkRead(ctx); err != nil {
			return ports.CommandReceipt{}, false, err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.available() {
		return ports.CommandReceipt{}, false, ports.ErrClosed
	}
	if old, ok, err := duplicate(h.s, c.ID, digest); ok || err != nil {
		return old, false, controlError(old, err)
	}
	var resume bool
	var err error
	switch c.Kind {
	case ports.DiscardQueued, ports.CancelPaused:
		target := ports.CommandID(c.Reference)
		// Recheck the target under the new lease. User input and
		// automatic rounds require distinct permissions.
		if c.Kind == ports.DiscardQueued {
			if h.s.Turn != "" || h.s.PendingBudget != "" || h.s.DiscardableInput() != target {
				return ports.CommandReceipt{}, false, ports.ErrInvalidCommand
			}
		} else if h.s.PendingGoalRound() != target {
			err = h.cancelPausedLocked(ctx, c.ID, ports.CancelOptions{Target: target}, subject, digest)
			break
		}
		err = h.write(ctx, true, accept(c.ID, digest),
			event.New("inbox/spliced", event.Data{Command: target, Result: "discard", Reason: "cancel", Subject: subject}),
			executed(target, ports.Canceled, ""), executed(c.ID, ports.Completed, "cancel_requested"))
	case ports.ReconcileBudget:
		var batch []ports.SessionEvent
		batch, err = h.s.BudgetReviewBatch(c, subject, h.budget())
		if err == nil {
			err = h.write(ctx, true, batch...)
		}
	case ports.VerifyOutcome:
		err = h.verify(ctx, c, subject, digest)
	case ports.Approve, ports.Reject:
		resume, err = h.resolve(ctx, c, subject, digest)
	default:
		err = ports.ErrInvalidCommand
	}
	receipt := h.s.Receipts[c.ID]
	return receipt, resume, controlError(receipt, err)
}

func (h *handle) resolve(ctx context.Context, c ports.ControlCommand, subject, digest string) (bool, error) {
	a := h.s.Approvals[c.Reference]
	if a == nil {
		return false, ports.ErrInvalidCommand
	}
	batch := []ports.SessionEvent{accept(c.ID, digest)}
	resolutions, err := decide(c, a, subject, h.s.Subject)
	if err != nil {
		return false, err
	}
	// 在获得短租约后取权威时刻，等于截止时刻时只能提交超时。
	expired := a == h.s.Pending && !a.Resolved() && !h.r.now().Before(a.Deadline)
	if expired || len(resolutions) == 0 {
		reason := "already_resolved"
		if expired {
			reason = "deadline"
		}
		batch = noEffect(c, subject, digest, reason)
		if expired {
			err = h.expireLocked(ctx, batch...)
			if err == nil {
				h.r.unwatch(a.Reference)
			}
			return false, err
		}
		return false, h.write(ctx, true, batch...)
	}
	batch = append(batch, resolutions...)
	batch = append(batch, executed(c.ID, ports.Completed, string(c.Kind)))
	if err = h.write(ctx, true, batch...); err != nil {
		return false, err
	}
	if a.Resolved() {
		return true, nil
	}
	h.r.mu.Lock()
	h.r.watchLocked(h.s)
	h.r.mu.Unlock()
	return false, nil
}

func decide(c ports.ControlCommand, a *ports.Approval, subject, requester string) ([]ports.SessionEvent, error) {
	decision := "approved"
	if c.Kind == ports.Reject {
		decision = "rejected"
	}
	groupReject := c.Kind == ports.Reject && c.CallID == "" && !slices.ContainsFunc(a.Items, func(item ports.ApprovalItem) bool { return item.Decision != "" })
	var resolutions []ports.SessionEvent
	found := false
	for _, item := range a.Items {
		if c.CallID != "" && item.CallID != c.CallID {
			continue
		}
		found = true
		if c.ArgumentsHash != "" && c.ArgumentsHash != item.ArgumentsHash {
			return nil, ports.ErrInvalidCommand
		}
		if item.Decision != "" {
			continue
		}
		if c.Kind == ports.Approve && item.IndependentReview && subject == requester {
			return nil, ports.ErrDenied
		}
		d := event.Data{Command: c.ID, Reference: a.Reference, CallID: item.CallID, Subject: subject, Result: decision, Digest: item.ArgumentsHash}
		if groupReject {
			d.Reason = "group_rejected"
		}
		resolutions = append(resolutions, event.New("approval/resolved", d))
	}
	if !found {
		return nil, ports.ErrInvalidCommand
	}
	return resolutions, nil
}

func (h *handle) verify(ctx context.Context, c ports.ControlCommand, subject, digest string) error {
	v, ok := h.s.Verifications[c.Reference]
	if !ok || h.s.Turn != "" || c.CallID != "" && c.CallID != v.CallID || c.ArgumentsHash != "" && c.ArgumentsHash != v.ArgumentsHash {
		return ports.ErrInvalidCommand
	}
	previous := v.Conclusion
	v.Subject, v.Evidence, v.Conclusion = subject, c.Evidence, c.Conclusion
	call := h.s.VerificationCalls[c.Reference]
	h.mu.Unlock()
	spec, err := h.r.registry.Check(ctx, c.TenantID, c.SessionID, call)
	if err == nil && spec.IndependentReview && subject == h.s.Subject {
		err = ports.ErrDenied
	}
	if err == nil && c.Conclusion == ports.QueryOutcome {
		// 外部查证也必须晚于持久命令占用，避免另一会话抢占相同 ID。
		if writer, ok := h.w.(interface {
			ReserveCommand(context.Context, ports.CommandID, string) error
		}); ok {
			err = writer.ReserveCommand(ctx, c.ID, digest)
		}
		if err == nil {
			err = h.r.checkControl(ctx, c, digest)
		}
		if err == nil {
			err = h.checkForkRead(ctx)
		}
		if err == nil {
			v.Conclusion, v.Evidence, err = tools.Lookup(ctx, spec, c.Reference)
		}
	}
	h.mu.Lock()
	if err != nil {
		return err
	}
	if !validText(v.Evidence, 4096) || !h.available() {
		return ports.ErrUnverified
	}
	status, result := ports.Completed, "verified"
	switch v.Conclusion {
	case "": // 旧客户端只提供核验证据，不能据此推断成功或失败。
		if c.Conclusion != "" {
			return ports.ErrUnverified
		}
		v.Conclusion = "verified"
	case ports.Inconclusive:
		result = "inconclusive"
	case ports.ConfirmedSuccess, ports.ConfirmedFailure:
	default:
		return ports.ErrInvalidCommand
	}
	if !slices.Contains(h.s.Unverified, c.Reference) {
		result = "no_effect"
		if previous != v.Conclusion {
			status, result = ports.Failed, "verification_conflict"
		}
	}
	d := event.Data{Command: c.ID, Reference: c.Reference, Subject: subject, Result: result, Status: status, Digest: event.Digest(v.Evidence), Verification: &v}
	return h.write(ctx, true, accept(c.ID, digest), event.New("policy/decision-recorded", d), event.New("command/executed", d))
}
