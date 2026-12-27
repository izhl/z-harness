package agent

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/tools"
)

// planCalls 在任何派发之前检查整组。审批绑定不可变的调用组及会话配置。
func (h *handle) planCalls(ctx context.Context) (bool, error) {
	var batch []ports.SessionEvent
	if err := h.checkForkRead(ctx); err != nil {
		return false, err
	}
	var items []ports.ApprovalItem
	for i := range h.s.Calls {
		c := &h.s.Calls[i]
		spec, err := h.checkVisible(ctx, *c)
		d := event.Data{Call: c, Result: "allowed"}
		switch {
		case err != nil:
			d.Result = "denied"
		case spec.RequiresApproval:
			d.Result = "approval_required"
			items = append(items, ports.ApprovalItem{CallID: c.ID, ArgumentsHash: event.Digest(c.Arguments), IndependentReview: spec.IndependentReview})
		}
		batch = append(batch, event.New("policy/decision-recorded", d))
		if err != nil {
			batch = append(batch, blocked(c.ID, "denied"))
		}
	}
	if err := h.checkForkRead(ctx); err != nil {
		return false, err
	}
	if len(items) == 0 {
		return false, h.commit(ctx, batch...)
	}
	if _, ok := h.w.(ports.AtomicWriter); !ok {
		return false, ports.ErrApprovalRequired
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if h.taskExpired() {
		return false, errTaskDeadline
	}
	// 每项单独决议。首条请求仅保存一份全组调用，后续请求共用引用和期限。
	ref, deadline := rand.Text(), h.r.now().Add(h.r.cfg.ApprovalTTL)
	if s := h.s.Task; s != nil && s.Deadline.Before(deadline) {
		deadline = s.Deadline
	}
	for i, item := range items {
		a := &ports.Approval{Reference: ref, Deadline: deadline, Items: []ports.ApprovalItem{item}}
		if i == 0 {
			a.Calls = h.s.Calls
		}
		batch = append(batch, event.New("approval/requested", event.Data{
			Subject: h.s.Subject, Binding: h.s.Binding, Reference: ref, CallID: item.CallID, Approval: a,
		}))
	}
	batch = append(batch, event.New("turn/paused", event.Data{Reference: ref, Result: "awaiting_approval", Elapsed: h.elapsed()}))
	if err := h.write(context.WithoutCancel(ctx), true, batch...); err != nil {
		return false, err
	}
	h.r.mu.Lock()
	h.r.watchLocked(h.s)
	h.r.mu.Unlock()
	return true, nil
}

// checkVisible 只允许本步已向模型公布的工具，参数仍按注册时的原始约束校验。
func (h *handle) checkVisible(ctx context.Context, c ports.ToolCall) (ports.ToolSpec, error) {
	for _, def := range h.s.Logical.Tools {
		if def.Name == c.Name {
			return h.r.registry.Check(ctx, h.s.TenantID, h.s.SessionID, c)
		}
	}
	return ports.ToolSpec{}, ports.ErrDenied
}

func blocked(id, reason string) ports.SessionEvent {
	m := ports.Message{Role: "tool", ToolCallID: id, Content: reason}
	return event.New("tool/outcome-recorded", event.Data{Message: &m, Code: "TOOL_POLICY_BLOCKED"})
}

// resumeApproval 只在新写者取得全部已决议审批后运行。重新鉴权失败只阻断对应调用。
func (h *handle) resumeApproval(ctx context.Context) error {
	s := h.s
	a := s.Pending
	if a == nil || !a.Resolved() {
		return ports.ErrApprovalRequired
	}
	if err := h.checkForkRead(ctx); err != nil {
		return err
	}
	h.r.unwatch(a.Reference)
	blockedTask := s.Task != nil && (h.taskExpired() || h.assess(ctx).Blocked != "")
	if s.Task != nil && s.Task.Goal != nil {
		// Recheck the whole group after the last approval, including
		// earlier decisions recovered in a different process.
		for _, c := range s.Calls {
			if _, err := h.checkVisible(ctx, c); err != nil || len(s.Outcomes) != 0 {
				blockedTask = true
				break
			}
		}
	}
	items := make(map[string]ports.ApprovalItem, len(a.Items))
	for _, item := range a.Items {
		items[item.CallID] = item
		if s.Task != nil && item.Decision == "rejected" {
			blockedTask = true
		}
	}
	var batch []ports.SessionEvent
	for _, c := range s.Calls {
		if _, done := s.Outcomes[c.ID]; done {
			continue
		}
		item, required := items[c.ID]
		if a.RejectAll || item.Decision == "rejected" {
			batch = append(batch, blocked(c.ID, "approval_rejected"))
			continue
		}
		spec, err := h.checkVisible(ctx, c)
		if blockedTask || err != nil || spec.RequiresApproval != required || required && (item.Decision != "approved" ||
			item.ArgumentsHash != event.Digest(c.Arguments) || !h.r.now().Before(a.Deadline)) {
			batch = append(batch, event.New("policy/decision-recorded", event.Data{Call: &c, Result: "denied"}), blocked(c.ID, "denied"))
		}
	}
	batch = append(batch, event.New("turn/resumed", event.Data{Command: s.Turn, Reference: a.Reference}))
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.available() {
		return ports.ErrClosed
	}
	if err := h.write(ctx, false, batch...); err != nil {
		return err
	}
	// turn/resumed 已清除 Pending。只有本组沿用审批时记录的绝对期限。
	_, err := h.runAndWait(ctx, s.Turn, a.Deadline, true)
	return err
}

func (h *handle) executeCalls(ctx context.Context, approvalDeadline time.Time) error {
	s := h.s
	group, cancel := context.WithCancel(ctx)
	defer cancel()
	results := h.r.registry.Schedule(group, s.Calls, h.r.cfg.Parallelism, func(ctx context.Context, _ int, c ports.ToolCall) (string, error) {
		h.mu.Lock()
		existing, ok := s.Outcomes[c.ID]
		h.mu.Unlock()
		if ok {
			return existing.Content, nil
		}
		text, err := h.call(ctx, c, approvalDeadline)
		if err != nil {
			cancel()
		}
		return text, err
	})
	if len(s.Unverified) > 0 {
		return ports.ErrUnverified
	}
	for _, r := range results {
		if r.Err != nil {
			return r.Err
		}
	}
	batch := make([]ports.SessionEvent, 0, len(results)+1)
	for _, c := range s.Calls {
		m, ok := s.Outcomes[c.ID]
		if !ok {
			return ports.ErrCorrupt
		}
		batch = append(batch, event.New("tool/result-committed", event.Data{Message: &m, Code: s.OutcomeCodes[c.ID]}))
	}
	batch = append(batch, event.New("step/ended", event.Data{Step: s.Step}))
	return h.commit(ctx, batch...)
}

// 等待同组其他调用提交也会消耗审批时间，取得写锁后再判断是否可以记录派发。
func (h *handle) recordDispatch(ctx context.Context, dispatch ports.SessionEvent, allowed func() bool) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if h.taskExpired() {
		return false, errTaskDeadline
	}
	if !allowed() {
		return false, nil
	}
	return true, h.write(context.WithoutCancel(ctx), false, dispatch)
}

func (h *handle) call(ctx context.Context, c ports.ToolCall, approvalDeadline time.Time) (string, error) {
	s := h.s
	m := ports.Message{Role: "tool", ToolCallID: c.ID, Content: "denied"}
	outcome := event.Data{Message: &m}
	spec, err := h.checkVisible(ctx, c)
	if err != nil {
		outcome.Code = "TOOL_POLICY_BLOCKED"
	} else {
		if err := h.checkForkRead(ctx); err != nil {
			return "", err
		}
		approved := !approvalDeadline.IsZero()
		allowed := func() bool {
			return !spec.RequiresApproval || approved && h.r.now().Before(approvalDeadline)
		}
		key := event.Digest([]any{s.TenantID, s.SessionID, s.Turn, s.Step, c, spec.Version, s.Binding})
		dispatch := event.Data{Call: &c, Effect: spec.Class, Reference: key}
		sent, err := h.recordDispatch(ctx, event.New("tool/dispatch-recorded", dispatch), allowed)
		if err != nil {
			return "", err
		}
		if !sent {
			return "denied", h.commit(context.WithoutCancel(ctx), blocked(c.ID, "denied"))
		}
		outcome.Reference = key
		if h.r.cfg.Context.Tools && c.Name == readName {
			ctx = context.WithValue(ctx, contextKey{}, h)
		}
		// 持久化、策略检查及来源复核均可能等待。已启动的调用仍按工具自身的超时处理。
		guard := func(ctx context.Context) error {
			if err := h.checkForkRead(ctx); err != nil {
				return err
			}
			if !allowed() {
				return context.DeadlineExceeded
			}
			return nil
		}
		m.Content, err = h.invokeTool(ctx, c, spec, approved, key, guard)
		if selectResult := h.r.cfg.RepeatReminder; err == nil && spec.Class == ports.ReadOnly && selectResult != nil {
			outcome.Comparable = comparableResult(selectResult, c.Name, m.Content)
		}
		if err != nil {
			switch {
			case errors.Is(err, ports.ErrDenied) || h.r.cfg.Context.Tools && c.Name == readName:
				m.Content = "denied"
				outcome.Code = "TOOL_POLICY_BLOCKED"
			case spec.Class != ports.ReadOnly:
				outcome.Status = ports.NeedsVerification
				outcome.Code = "TOOL_OUTCOME_UNKNOWN"
				m.Content = "outcome_unknown"
			default:
				m.Content = "tool_failed"
			}
		}
	}
	h.limitResult(&outcome)
	if err = h.commit(context.WithoutCancel(ctx), event.New("tool/outcome-recorded", outcome)); err != nil {
		return "", err
	}
	if outcome.Status == ports.NeedsVerification {
		return "", ports.ErrUnverified
	}
	return m.Content, nil
}

// invokeTool runs outside the writer lock. A decision can only veto the
// intent. The registry still checks policy, approval and the final guard.
func (h *handle) invokeTool(ctx context.Context, c ports.ToolCall, spec ports.ToolSpec, approved bool, key string, guard func(context.Context) error) (string, error) {
	s := h.s
	hooks := &h.r.hooks
	var invocation tools.Invocation
	var point ports.HookEvent
	if hooks.enabled() {
		h.mu.Lock()
		point = s.DispatchHook(c.ID)
		h.mu.Unlock()
		point.Tool = spec.Definition.Name
		if err := hooks.before(ctx, point); err != nil {
			point.Stage, point.Code = ports.HookToolBlocked, blockedCode(err, "hook_denied")
			hooks.emit(point)
			return "", ports.ErrDenied
		}
		invocation.OnReturn = func() {
			point.Stage = ports.HookToolReturn
			hooks.emit(point)
		}
	}
	// The registry maps all guard failures to denial. Keep the precise
	// reason for the live observation without sampling the clock again.
	var guardErr error
	atEntry := func(ctx context.Context) error {
		guardErr = guard(ctx)
		if guardErr == nil && h.taskExpired() {
			guardErr = errTaskDeadline
		}
		return guardErr
	}
	result, err := h.r.registry.ExecuteWithKey(ctx, s.TenantID, s.SessionID, c, approved, key, atEntry, &invocation)
	// Entry is a live observation. The registry error determines the
	// durable outcome, including uncertainty after a write intent.
	if !invocation.Entered && hooks.queue != nil {
		cause := err
		if guardErr != nil {
			cause = guardErr
		}
		point.Stage, point.Code = ports.HookToolBlocked, blockedCode(cause, "denied")
		hooks.emit(point)
	}
	return result, err
}

// A broken selector cannot invalidate an operation that already finished.
func comparableResult(selectResult func(string, string) bool, name, result string) bool {
	defer func() { _ = recover() }()
	return selectResult(name, result)
}
