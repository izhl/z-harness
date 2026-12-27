package agent

import (
	"context"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/policy"
)

// recoverTurn 只做确定性修复。真正的模型调用等到退出运行时互斥区后再执行。
func (h *handle) recoverTurn(ctx context.Context) error {
	s := h.s
	if s.Turn == "" {
		return nil
	}
	if s.Pending != nil {
		if s.Pending.Resolved() {
			return nil
		}
		if h.r.now().Before(s.Pending.Deadline) {
			return ports.ErrApprovalRequired
		}
		return h.expireLocked(ctx)
	}
	if s.Canceled {
		h.failure = "canceled"
		h.noteRetryStop("")
		return h.closeTurn(ctx, ports.Canceled, true)
	}
	// A claimed feedback command with no step has no reservation or
	// dispatch yet. Its input and original receipt were matched on load.
	if s.Task != nil && s.Turn != s.Task.ID && s.Step == 0 && s.Claim != nil && s.Claim.ID == s.Turn {
		return nil
	}
	if s.Retry || (s.Continue && s.Claim == nil) {
		return nil
	}
	h.failure = "interrupted"
	if s.Attempt != "" {
		// 旧版可能在累计余量不足时已经派发。按原预留留证，禁止继续重试。
		if s.Charge(ports.Usage{}).Variance != nil {
			h.failure = "budget_exceeded"
			return h.closeTurn(ctx, ports.NeedsVerification, true)
		}
		switch {
		case !s.Sent:
			h.failure = "not_dispatched"
		case !s.ResponseStarted():
			h.failure = "outcome_unknown"
		case s.Frames == 0 && policy.Buffered(s.Frozen.Policy):
			h.failure = "policy_buffer_lost"
		}
		if s.Frozen.Policy != nil {
			ok, err := h.retryable(ctx, h.failure, true)
			if err != nil {
				h.failure = classify(err)
			}
			if ok {
				return h.repair(ctx, h.settlement(ports.Usage{}, h.failure, true))
			}
		}
	}
	return h.closeTurn(ctx, ports.Interrupted, true)
}

func (h *handle) resumeWork(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.s
	if !h.available() || s.Status == ports.NeedsVerification {
		return nil
	}
	if id := h.followUp(); id != "" {
		if err := h.begin(ctx, id); err != nil {
			return err
		}
	}
	if s.Turn == "" {
		return nil
	}
	h.failure = ""
	_, err := h.runAndWait(ctx, s.Turn, time.Time{}, true)
	return err
}

// 保留准备阶段的完整拒绝依据。其他中止只引用已知终因；接管时不能推测未落盘的失败。
func (h *handle) noteRetryStop(basis string) {
	if h.failure != "canceled" && h.failure != "budget_exceeded" || h.declined != nil && h.declined.Reason == h.failure {
		return
	}
	s := h.s
	attempt := s.Attempt
	if s.Retry {
		attempt, basis = s.Frozen.Attempt, s.RetryReason
	} else if !s.RetryCause(basis, false) && !s.CanceledAttemptTimer(basis) {
		return
	}
	stop := event.RetryStop(s.Turn, attempt, basis, h.failure)
	h.declined = &stop
}

func (h *handle) endRequest(batch []ports.SessionEvent) []ports.SessionEvent {
	s := h.s
	d := event.Data{Attempt: s.Attempt, Reason: h.failure}
	if h.declined != nil {
		if h.declined.Reason == h.failure {
			d = *h.declined
			d.Attempt = s.Attempt
			if s.Retry {
				d.Attempt, d.Basis = s.Frozen.Attempt, s.RetryReason
			}
			if d.Window != nil {
				d.Digest = d.RejectionDigest()
			}
		}
		h.declined = nil
	}
	if s.Attempt == "" {
		if d.Window != nil || !s.Anchor || s.Claim != nil || h.failure == "context_length_exceeded" || h.failure == "window_unknown" {
			batch = append(batch, event.New("request/failed", d))
		}
		return batch
	}
	block := h.failure == "policy_blocked" || h.failure == "policy_unavailable" || h.failure == "output_buffer_exceeded"
	if block {
		d.Result = "denied"
		d.Digest = event.Digest(s.Frozen.Policy)
		batch = append(batch, event.New("policy/decision-recorded", d))
	}
	batch = append(batch, event.New("request/failed", d))
	reason := h.failure
	if d.Basis != "" {
		reason = d.Basis
	}
	batch = append(batch, h.settlement(h.usage, reason, false)...)
	if block || s.Frames > 0 || s.ResponseStarted() && (h.failure == "interrupted" || h.failure == "canceled" || h.failure == "transport") {
		batch = append(batch, event.New("assistant/message-interrupted", event.Data{Attempt: s.Attempt, Reason: h.failure, Result: s.Prefix}))
	}
	return batch
}

// closeTurn 仅根据持久事实闭合；恢复不能重新执行未确认的工具。
func (h *handle) closeTurn(ctx context.Context, status ports.Status, recovering bool, batch ...ports.SessionEvent) error {
	s := h.s
	h.candidate = nil
	if h.declined != nil && h.failure == "canceled" {
		status = ports.Canceled
	}
	continuable := h.declined == nil && (h.failure == "interrupted" || h.failure == "not_dispatched" || h.failure == "outcome_unknown" || h.failure == "policy_buffer_lost")
	// Steering cannot cause another model request after losing a
	// dispatched correction. Committed tool results keep their usual handoff.
	if s.Task != nil && (s.Sent || len(s.Calls) > 0) || s.RecoveringWindow() && !s.Anchor || s.Sent && (s.Auto != nil || s.Feedback != nil && s.Feedback.CorrectTruncated) {
		continuable = false
	}
	batch = append(batch, h.discard(h.failure)...)
	// 终态也标识本批的预算规则，防止删掉单条失败证据中的新字段后冒充历史记录。
	var rule string
	if d := h.declined; d != nil && d.Reason == h.failure && d.Preflight != nil {
		rule = d.Preflight.Rule
	}
	batch = h.endRequest(batch)
	if len(s.Unverified) > 0 || s.Attempt != "" && s.Charge(h.usage).Variance != nil {
		status = ports.NeedsVerification
	}
	for _, c := range s.Calls {
		if s.Declared[c.ID] == 0 {
			batch = append(batch, event.New("tool/call-declared", event.Data{Call: &c, Reason: "recovered"}))
		}
		m, ok := s.Outcomes[c.ID]
		code := s.OutcomeCodes[c.ID]
		if !ok {
			m = ports.Message{Role: "tool", ToolCallID: c.ID, Content: "not_dispatched"}
			d := event.Data{Message: &m, Code: "TOOL_NOT_STARTED"}
			if status == ports.Canceled {
				d.Code = "ABORTED_BEFORE_DISPATCH"
			}
			if sent, ok := s.SentCalls[c.ID]; ok {
				m.Content = "outcome_unknown"
				d.Code = "TOOL_OUTCOME_UNKNOWN"
				d.Reference = sent.Reference
				if sent.Effect != ports.ReadOnly {
					d.Status = ports.NeedsVerification
					status = ports.NeedsVerification
				}
			}
			code = d.Code
			batch = append(batch, event.New("recovery/tool-result-synthesized", event.Data{Message: &m, CallID: c.ID, Code: code, Basis: h.failure, Reference: d.Reference}), event.New("tool/outcome-recorded", d))
		}
		batch = append(batch, event.New("tool/result-committed", event.Data{Message: &m, Code: code}))
	}
	if s.StepOpen {
		batch = append(batch, event.New("step/ended", event.Data{Step: s.Step, Status: status}))
	}
	if recovering {
		// 仅有可回送的结果或同一轮追加指令时保留当前轮；待核验和取消优先。
		lastTool := len(s.Messages) > 0 && s.Messages[len(s.Messages)-1].Role == "tool" && !s.StepOpen
		if continuable && s.Frozen.Policy != nil && status == ports.Interrupted && s.Claim == nil && (len(s.Calls) > 0 || lastTool || h.steering() != "") {
			batch = append(batch, event.New("policy/decision-recorded", event.Data{Command: s.Turn, Result: "resume_next_step"}))
			return h.repair(ctx, batch)
		}
		batch = append(batch, event.New("recovery/turn-closed", event.Data{Command: s.Turn, Status: status, Reason: h.failure}))
	}
	batch = append(batch, event.New("turn/ended", event.Data{Status: status, Reason: event.TurnReason(h.failure), Code: rule}), executed(s.Turn, status, ""))
	if recovering {
		return h.repair(ctx, batch)
	}
	return h.write(ctx, false, batch...)
}
