package agent

import (
	"context"
	"crypto/rand"
	"errors"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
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
	// 每项单独决议。首条请求仅保存一份全组调用，后续请求共用引用和期限。
	ref, deadline := rand.Text(), h.r.now().Add(h.r.cfg.ApprovalTTL)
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
	items := make(map[string]ports.ApprovalItem, len(a.Items))
	for _, item := range a.Items {
		items[item.CallID] = item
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
		if err != nil || spec.RequiresApproval != required || required && (item.Decision != "approved" ||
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
	_, err := h.runAndWait(ctx, s.Turn, "approve", true)
	return err
}

func (h *handle) executeCalls(ctx context.Context, decision string) error {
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
		text, err := h.call(ctx, c, decision)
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

func (h *handle) call(ctx context.Context, c ports.ToolCall, decision string) (string, error) {
	s := h.s
	m := ports.Message{Role: "tool", ToolCallID: c.ID, Content: "denied"}
	outcome := event.Data{Message: &m}
	spec, err := h.checkVisible(ctx, c)
	switch {
	case decision == "reject":
		m.Content = "approval_rejected"
		outcome.Code = "TOOL_POLICY_BLOCKED"
	case err != nil || spec.RequiresApproval && decision != "approve":
		outcome.Code = "TOOL_POLICY_BLOCKED"
	default:
		if err := h.checkForkRead(ctx); err != nil {
			return "", err
		}
		key := event.Digest([]any{s.TenantID, s.SessionID, s.Turn, s.Step, c, spec.Version, s.Binding})
		dispatch := event.Data{Call: &c, Effect: spec.Class, Reference: key}
		if err = h.commit(ctx, event.New("tool/dispatch-recorded", dispatch)); err != nil {
			return "", err
		}
		outcome.Reference = key
		if h.r.cfg.Context.Tools && c.Name == readName {
			ctx = context.WithValue(ctx, contextKey{}, h)
		}
		m.Content, err = h.r.registry.ExecuteWithKey(ctx, s.TenantID, s.SessionID, c, decision == "approve", key, h.checkForkRead)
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
