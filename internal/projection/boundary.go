package projection

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func (s *State) ResponseStarted() bool { return s.responseStarted }

// RepairToken 只引用批前业务身份，不包含接管代次或当前批尾。
func (s *State) RepairToken(call string, command ports.CommandID, kind string) string {
	return event.Digest([]any{s.TenantID, s.SessionID, s.Turn, s.Step, s.Attempt, call, command, kind})
}

// CheckProposal 只用批前投影和拟写事件核对关键批次，不复制会话历史或发布未落盘状态。
func (s *State) CheckProposal(events []ports.SessionEvent) error {
	for _, e := range events {
		switch e.Type {
		case "turn/started":
			if s.TaskConfig != nil && !s.validTaskClaim(events) {
				return ports.ErrCorrupt
			}
		case "command/accepted", "command/executed":
			// 缺少中间核账事件时，仍从两端的命令标记识别残批。
			if s.PendingBudget == "" {
				continue
			}
			fallthrough
		case "budget/reserved", "request/attempt-started", "request/dispatched", "request/failed", "request/usage-recorded", "budget/settled", "budget/reconciliation-required", "budget/reconciled", "request/attempt-ended",
			"step/ended", "recovery/turn-closed", "turn/ended", event.ProposalRejected, "policy/decision-recorded", "context/compaction-applied":
			batch := ports.CommittedBatch{Events: make([]ports.EventEnvelope, len(events))}
			for i, item := range events {
				batch.Events[i] = ports.EventEnvelope{Seq: s.LastSeq + ports.EventSeq(i+1), Type: item.Type, Payload: item.Payload}
			}
			return s.validateGroup(batch, true)
		}
	}
	return nil
}

// 由任一侧识别强制闭合，不能用改名或删去 request/failed 跳过 B4。
func refusalReason(reason string) bool {
	switch reason {
	case "output_truncated", "response_incomplete", "response_too_large", "context_length_exceeded", "context_overflow", "window_unknown", "prepare_failed", "metering_conflict":
		return true
	}
	return false
}

func (s *State) splice(d event.Data, seq ports.EventSeq) error {
	if d.Result == "discard" && s.Claim != nil && s.Claim.ID == d.Command && d.ClaimSeq == s.Claim.ClaimSeq {
		s.Claim = nil
		return nil
	}
	i := slices.IndexFunc(s.Inbox, func(item ports.QueuedInput) bool { return item.ID == d.Command })
	if i < 0 {
		return ports.ErrCorrupt
	}
	item := s.Inbox[i]
	switch d.Result {
	case "claim":
		if s.Turn == "" || s.Claim != nil || s.StepOpen || item.ID != s.Turn && item.Entry.Mode != ports.Steering {
			return ports.ErrCorrupt
		}
		item.ClaimSeq = seq
		s.Claim = &item
	case "discard":
	default:
		return ports.ErrCorrupt
	}
	s.Inbox = slices.Delete(s.Inbox, i, i+1)
	return nil
}

// checkGroup 在发布投影前拒绝被人为拆开的接纳、交付与结算。
// 旧格式使用不带 claim_seq 的接纳记录，仍按原契约读取。
func (s *State) checkGroup(batch ports.CommittedBatch) error {
	return s.validateGroup(batch, false)
}

func (s *State) validateGroup(batch ports.CommittedBatch, writing bool) error {
	invalid := errors.Join(ports.ErrManualRepair, ports.ErrCorrupt)
	if s.TaskConfig != nil && !s.validTaskBatch(batch.Events) {
		return invalid
	}
	var accepted, envelope, frame, anchor, terminal, success, blocked, failed, policy, dispatched, began bool
	var refusal, retry, closing, correction, recovery bool
	var attempt ports.AttemptID
	var failure event.Data
	var ledger ledgerCheck
	var finalText string
	var prefix strings.Builder
	for _, e := range batch.Events {
		var d event.Data
		if json.Unmarshal(e.Payload, &d) != nil {
			return ports.ErrCorrupt
		}
		if d.Code == budgetReviewCode || d.Review != nil || e.Type == "budget/reconciled" {
			if !s.validBudgetReviewBatch(batch.Events, writing) {
				return invalid
			}
			return nil
		}
		correction = correction || d.Code == event.CorrectionCode
		recovery = recovery || d.Code == event.CompactPolicy || d.View != nil && d.View.Auto != nil && d.View.Auto.Recovered
		if !ledger.observe(s, e.Type, d) {
			return invalid
		}
		switch e.Type {
		case "user/message-accepted":
			accepted = d.ClaimSeq > 0
		case "request/envelope-recorded":
			if d.View != nil && d.View.Through != s.LastSeq {
				return invalid
			}
			envelope = true
		case "context/compaction-applied":
			if len(batch.Events) != 1 || s.Proposal.rejected || d.Edit == nil {
				return invalid
			}
			if writing && s.TextKeep() > 0 {
				if _, err := s.Preview(d.Edit); err != nil || d.Digest != event.Digest(d.Edit) {
					return invalid
				}
			}
		case event.ProposalRejected:
			if !s.validProposalRejection(batch.Events) {
				return invalid
			}
		case "request/dispatched":
			dispatched = true
		case "request/attempt-started":
			began = true
		case "policy/decision-recorded":
			if (d.ProposalVersion != nil || d.Code == event.ProposalCode) && !s.validProposalRejection(batch.Events) {
				return invalid
			}
			if d.Attempt != "" && d.Result != "first_delta" {
				policy = true
			}
		case "request/failed":
			// 无标记的早期预算拒绝只允许从旧日志回放。
			if writing && d.Preflight != nil && d.Preflight.Stage == "budget" && d.Preflight.Rule != event.BudgetRule {
				return invalid
			}
			if failed || !s.validFailure(d, d.RecoveryToken != "") {
				return invalid
			}
			failure = d
			failed = true
			refusal = refusal || d.Window != nil || d.Code == event.RetryStopVersion || refusalReason(d.Reason)
		case "step/ended", "recovery/turn-closed", "turn/ended":
			closing = true
			refusal = refusal || refusalReason(d.Reason) || s.Attempt != "" && d.Status == ports.NeedsVerification
		case "inbox/spliced":
			refusal = refusal || d.Result == "discard" && (refusalReason(d.Reason) || d.Reason == "budget_exceeded")
		case "request/attempt-ended":
			if terminal {
				return invalid
			}
			terminal = true
			attempt = d.Attempt
			success = d.Result == "stop" || d.Result == "tool_calls" || d.Reason == "succeeded"
			blocked = d.Reason == "policy_blocked"
			refusal = refusal || refusalReason(d.Reason)
			retry = d.Retry
			if retry && (!s.RetryCause(d.Reason, d.RecoveryToken != "") || d.Result != "" || d.Status != "") {
				return invalid
			}
		case "assistant/frame-committed":
			if !s.responseStarted || e.Seq <= s.LastSeq {
				return invalid
			}
			frame = true
			prefix.WriteString(d.Result)
		case "assistant/message-committed":
			if anchor || d.Message == nil || d.Attempt != attempt {
				return invalid
			}
			finalText = d.Message.Content
			anchor = true
		case "assistant/message-interrupted":
			if anchor || d.Attempt != attempt || failed && d.Reason != failure.Reason {
				return invalid
			}
			finalText = d.Result
			anchor = true
		}
	}
	if recovery {
		if !s.validRecovery(batch.Events) {
			return invalid
		}
		refusal = false
	}
	if correction && !s.validCorrection(batch.Events) {
		return invalid
	}
	if s.Canceled && (began || dispatched || retry) ||
		(ledger.reserve != "") != began || (ledger.digest != "") != terminal || failed && success ||
		retry && (failed || anchor || closing) || terminal && !success && !retry && !failed ||
		s.Attempt != "" && (failed || closing) && !terminal {
		return invalid
	}
	// B8 仍持有开放步骤。退避时取消不能省略请求失败和命令回执，也不重复结算。
	if ledger.pending || refusal || s.Retry && (closing || failed) || s.Canceled && s.Attempt != "" && (terminal || closing) {
		if !failed || s.Attempt != "" && s.Frames != 0 && !anchor || !s.validRefusalBatch(batch.Events, failure, ledger) {
			return invalid
		}
	}
	if accepted && !envelope || began && dispatched || success && !anchor || blocked && (!anchor || !failed || !policy) || anchor && !terminal {
		return invalid
	}
	if s.Frozen.Policy != nil {
		if frame && !terminal && strings.Contains(s.Frozen.Policy.Modes, "per-message/enforce") {
			return invalid
		}
		if success && !policy || anchor && (!strings.HasPrefix(finalText, s.Prefix) || finalText[len(s.Prefix):] != prefix.String()) {
			return invalid
		}
	}
	return nil
}

// A correction closes exactly one failed, settled attempt. The ordinary
// ledger checks above still verify the usage, price and reservation.
func (s *State) validCorrection(events []ports.EventEnvelope) bool {
	if s.Canceled || !s.StepOpen || s.RecoveringWindow() || s.Correction != nil || !s.responseStarted ||
		s.Logical == nil || len(s.Logical.Tools) == 0 || len(s.Calls) != 0 || s.Pending != nil {
		return false
	}
	types := []string{"request/failed", "request/usage-recorded", "budget/settled", "request/attempt-ended"}
	if s.Frames != 0 {
		types = append(types, "assistant/message-interrupted")
	}
	types = append(types, "step/ended")
	if len(events) != len(types) {
		return false
	}
	for i, kind := range types {
		var d event.Data
		if events[i].Type != kind || json.Unmarshal(events[i].Payload, &d) != nil {
			return false
		}
		want := event.Data{Attempt: s.Attempt, Reason: event.ToolArgsTruncated, Code: event.CorrectionCode}
		switch kind {
		case "request/usage-recorded", "budget/settled":
			continue
		case "request/attempt-ended":
			want.Code, want.Elapsed = "", d.Elapsed
		case "assistant/message-interrupted":
			want.Result = s.Prefix
		case "step/ended":
			want = event.Data{Step: s.Step, Code: event.CorrectionCode}
		}
		if event.Digest(want) != event.Digest(d) {
			return false
		}
	}
	return true
}

// 新版预检拒绝和待对账异常必须与批前的领取、同批处置和终态相符。
func (s *State) validRefusalBatch(events []ports.EventEnvelope, rejection event.Data, ledger ledgerCheck) bool {
	id, seq := s.Turn, ports.EventSeq(0)
	if q := s.Claim; q != nil {
		id, seq = q.ID, q.ClaimSeq
	}
	if s.Turn == "" || s.Pending != nil || len(s.Calls) != 0 || rejection.Status != "" || rejection.Retry || rejection.Reason == "context_overflow" {
		return false
	}
	stop := rejection.Code == event.RetryStopVersion
	versioned := rejection.Preflight != nil || rejection.Metering != nil || stop
	if versioned {
		if rejection.Command != id || rejection.ClaimSeq != seq || (rejection.Attempt != "") != (rejection.Basis != "") {
			return false
		}
	} else if rejection.Command != "" || rejection.ClaimSeq != 0 {
		return false
	}
	if s.Attempt != "" && rejection.Window == nil && !s.Sent && refusalReason(rejection.Reason) {
		return false
	}
	recovering := rejection.RecoveryToken != ""
	turnReason := event.TurnReason(rejection.Reason)
	// 早期预检和老账本直接沿用请求原因，之后改为 context_overflow。
	legacy := !versioned && (ledger.legacyUsage || s.Attempt == "")
	var status, receipt, step, recovery ports.Status
	discarded, claimDone := s.Claim == nil, id == s.Turn
	ended, failed := s.Attempt == "", false
	denied := false
	policyFailure := s.Attempt != "" && (rejection.Reason == "policy_blocked" || rejection.Reason == "policy_unavailable" || rejection.Reason == "output_buffer_exceeded")
	var tokens, cost int64
	for _, e := range events {
		var d event.Data
		if json.Unmarshal(e.Payload, &d) != nil || (d.RecoveryToken != "") != recovering {
			return false
		}
		if recovering && (d.RecoveryToken != s.RepairToken("", d.Command, e.Type) || s.Repairs[d.RecoveryToken]) {
			return false
		}
		switch e.Type {
		case "policy/decision-recorded":
			if denied || failed || !policyFailure || d.Result != "denied" || d.Digest != event.Digest(s.Frozen.Policy) || event.Digest(d) != event.Digest(rejection) {
				return false
			}
			denied = true
		case "request/failed":
			if !discarded || !claimDone || denied != policyFailure {
				return false
			}
			failed = true
		case "request/usage-recorded", "budget/reconciliation-required", "budget/settled":
			if !failed || ended {
				return false
			}
			if e.Type == "budget/settled" {
				tokens, cost = d.Tokens, d.Cost
			}
		case "assistant/message-interrupted":
			if !failed || !ended || status != "" || step != "" || d.Result != s.Prefix || d.Reason != rejection.Reason || d.Status != "" {
				return false
			}
		case "inbox/spliced":
			if discarded || d.Result != "discard" || d.Command != id || d.ClaimSeq != seq || d.Reason != rejection.Reason {
				return false
			}
			discarded = true
		case "request/attempt-ended":
			reason := rejection.Reason
			if rejection.Basis != "" {
				reason = rejection.Basis
			}
			if !failed || ended || d.Attempt != rejection.Attempt || d.Reason != reason || d.Retry || d.Result != "" || d.Status != "" || d.Basis != "" {
				return false
			}
			ended = true
		case "step/ended":
			if !failed || !ended || !s.StepOpen || step != "" || d.Step != s.Step || d.Status == "" || d.Reason != "" {
				return false
			}
			step = d.Status
		case "recovery/turn-closed":
			if !recovering || !failed || !ended || recovery != "" || status != "" || d.Command != s.Turn || d.Reason != rejection.Reason || d.Status == "" || s.StepOpen && d.Status != step {
				return false
			}
			recovery = d.Status
		case "turn/ended":
			var rule string
			if rejection.Preflight != nil {
				rule = rejection.Preflight.Rule
			}
			if d.Code != rule || !failed || status != "" || d.Status == "" || !ended || s.StepOpen && d.Status != step ||
				d.Reason != turnReason && !(legacy && d.Reason == rejection.Reason) {
				return false
			}
			status = d.Status
		case "command/executed":
			if d.Reason != "" || s.Receipts != nil && s.Receipts[d.Command].Ack != "accepted" {
				return false
			}
			if d.Command == s.Turn {
				if status == "" || receipt != "" || d.Status != status || d.Result != "" {
					return false
				}
				receipt = d.Status
			} else if !claimDone && discarded && d.Command == id && d.Status == ports.Failed && d.Result == rejection.Reason {
				claimDone = true
			} else {
				return false
			}
		default:
			return false
		}
	}
	if status == "" || receipt != status || recovery != "" && recovery != status || rejection.RecoveryToken != "" && recovery == "" {
		return false
	}
	if ledger.pending {
		return status == ports.NeedsVerification
	}
	if s.Canceled && rejection.Reason != "canceled" {
		return false
	}
	if !versioned {
		if rejection.Reason == "canceled" {
			return status == ports.Canceled
		}
		return status == ports.Failed || legacy && recovering && status == ports.Interrupted
	}
	want := ports.Failed
	if recovering {
		want = ports.Interrupted
	}
	if rejection.Reason == "canceled" {
		want = ports.Canceled
	}
	if stop {
		return status == want
	}
	b := rejection.Budget
	return status == want && b.SessionLeft == b.SessionLimit-s.ChargedTokens-tokens && b.TurnLeft == b.TurnLimit-s.TurnTokens-tokens &&
		b.CostLeft == b.CostLimit-s.CostMicros-cost
}
