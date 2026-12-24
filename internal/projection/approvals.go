package projection

import (
	"encoding/json"
	"slices"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 请求和裁决必须在同一批尾释放，超时与取消同时闭合整组。旧整组事件按原契约读取。
func (s *State) validApprovalBatch(events []ports.EventEnvelope) bool {
	var requested, paused, resolved, resumed, closing, stepEnd, turnEnd bool
	results := 0
	for _, e := range events {
		switch e.Type {
		case "approval/requested":
			requested = true
		case "approval/resolved":
			var d event.Data
			if json.Unmarshal(e.Payload, &d) != nil {
				return false
			}
			if d.CallID != "" && d.Result != "no_effect" {
				resolved = true
				closing = closing || d.Result == "timed_out" || d.Reason == "canceled"
			}
		case "turn/paused":
			paused = true
		case "turn/resumed":
			resumed = true
		case "tool/result-committed":
			results++
		case "step/ended":
			stepEnd = true
		case "turn/ended":
			turnEnd = true
		}
	}
	if requested != paused || requested && (len(s.Declared) != len(s.Calls) || resolved) {
		return false
	}
	if (requested || resolved) && (resumed || events[len(events)-1].Type != "session/lease-released") {
		return false
	}
	return !closing || stepEnd && turnEnd && results == len(s.Calls)
}

func (s *State) requestApproval(d event.Data) bool {
	a := d.Approval
	if a == nil || a.Reference == "" || a.Deadline.IsZero() || s.Status != ports.Running ||
		len(s.Calls) == 0 || len(s.Calls) != len(s.Declared) || len(s.SentCalls) != 0 || a.RejectAll {
		return false
	}
	if s.Pending == nil {
		if s.Approvals[a.Reference] != nil || event.Digest(s.Calls) != event.Digest(a.Calls) {
			return false
		}
	} else if a.Reference != s.Pending.Reference || !a.Deadline.Equal(s.Pending.Deadline) || len(a.Calls) > 0 {
		return false
	}
	if d.CallID == "" && len(a.Items) == 0 && s.Pending == nil {
		// 旧的整组审批事件只记录了预检和调用列表。
		for _, call := range s.Calls {
			if s.decisions[call.ID] == "approval_required" {
				a.Items = append(a.Items, ports.ApprovalItem{CallID: call.ID, ArgumentsHash: event.Digest(call.Arguments)})
			}
		}
	} else if !s.validRequest(d) {
		return false
	}
	if s.Pending == nil {
		if s.Approvals == nil {
			s.Approvals = make(map[string]*ports.Approval)
		}
		s.Pending, s.Approvals[a.Reference] = a, a
	} else {
		s.Pending.Items = append(s.Pending.Items, a.Items[0])
	}
	return true
}

func (s *State) validRequest(d event.Data) bool {
	call := s.openCall(d.CallID)
	if call == nil || s.decisions[call.ID] != "approval_required" || len(d.Approval.Items) != 1 ||
		d.Binding != s.Binding || d.Subject != s.Subject || d.Reference != d.Approval.Reference {
		return false
	}
	if s.Pending != nil {
		for _, item := range s.Pending.Items {
			if item.CallID == call.ID {
				return false
			}
		}
	}
	item := d.Approval.Items[0]
	return item.CallID == call.ID && item.Decision == "" && item.ArgumentsHash == event.Digest(call.Arguments)
}

func (s *State) allRequested() bool {
	count := 0
	for _, call := range s.Calls {
		if s.decisions[call.ID] == "approval_required" {
			count++
		}
	}
	return count > 0 && count == len(s.Pending.Items)
}

func (s *State) resolveApproval(d event.Data) bool {
	if d.Result == "no_effect" {
		return d.Reason != "" && d.Subject != "" && s.Approvals[d.Reference] != nil
	}
	a := s.Pending
	if a == nil || d.Reference != a.Reference || s.Status != ports.Paused {
		return false
	}
	decision := d.Result
	switch decision {
	case "approve", "reject", "expired": // 旧的整组决议
		decision = map[string]string{"approve": "approved", "reject": "rejected", "expired": "timed_out"}[decision]
	case "approved", "rejected", "timed_out":
		if d.CallID == "" || d.Subject == "" {
			return false
		}
	default:
		return false
	}
	found := false
	for i, item := range a.Items {
		if d.CallID != "" && item.CallID != d.CallID {
			continue
		}
		if item.Decision != "" || (decision == "approved" && item.IndependentReview && d.Subject == s.Subject) {
			return false
		}
		if d.CallID != "" && d.Result != "timed_out" && d.Reason != "canceled" && d.Digest != item.ArgumentsHash {
			return false
		}
		found = true
		a.Items[i].Decision = decision
		s.decisions[item.CallID] = decision
	}
	if d.Reason == "group_rejected" || d.Result == "reject" {
		a.RejectAll = true
	}
	if (d.Result == "timed_out" || d.Reason == "canceled") && a.Resolved() {
		s.Pending = nil
	}
	return found
}

func (s *State) canDispatch(id string) bool {
	switch s.decisions[id] {
	case "", "approved", "allowed":
		return s.Status == ports.Running && s.Declared[id] != 0
	}
	return false
}

func (s *State) trackUnknown(d event.Data) {
	if s.Verifications == nil {
		s.Verifications = make(map[string]ports.Verification)
		s.VerificationCalls = make(map[string]ports.ToolCall)
	}
	call := *s.openCall(d.Message.ToolCallID)
	s.Unverified = append(s.Unverified, d.Reference)
	s.VerificationCalls[d.Reference] = call
	s.Verifications[d.Reference] = ports.Verification{
		Reference: d.Reference, CallID: call.ID, ArgumentsHash: event.Digest(call.Arguments),
	}
}

func (s *State) recordDecision(d event.Data) bool {
	switch d.Result {
	case "allowed", "approval_required", "denied":
		if d.Call == nil {
			return true // 非工具策略
		}
		if !s.matchesCall(d.Call) || s.Declared[d.Call.ID] == 0 || s.decisions[d.Call.ID] != "" && d.Result != "denied" {
			return false
		}
		s.decisions[d.Call.ID] = d.Result
	case "verified", "inconclusive":
		i := slices.Index(s.Unverified, d.Reference)
		if i < 0 {
			return false
		}
		if v := d.Verification; v != nil {
			before := s.Verifications[d.Reference]
			if v.Reference != d.Reference || v.ArgumentsHash != before.ArgumentsHash || v.CallID != before.CallID ||
				v.Subject == "" || v.Evidence == "" || d.Subject != v.Subject || d.Digest != event.Digest(v.Evidence) {
				return false
			}
			s.Verifications[d.Reference] = *v
		}
		if d.Result == "verified" {
			s.Unverified = slices.Delete(s.Unverified, i, i+1)
			if len(s.Unverified) == 0 && s.PendingBudget == "" {
				s.Status = ports.Interrupted
			}
		}
	}
	return true
}
