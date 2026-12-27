package projection

import (
	"encoding/json"
	"strings"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func (s *State) canBook(tokens, cost int64) bool {
	return tokens >= 0 && cost >= 0 && tokens <= event.LedgerLimit-s.ChargedTokens &&
		tokens <= event.LedgerLimit-s.TurnTokens && cost <= event.LedgerLimit-s.CostMicros
}

// Charge 按原路由的价格和预留复算。未派发释放，未知用量按原预留结算。
func (s *State) Charge(usage ports.Usage) event.Data {
	d := event.Data{Code: "usage/v1", Attempt: s.Attempt, Usage: &usage}
	if !s.Sent {
		return d
	}
	var inDelta, outDelta int64
	if usage == (ports.Usage{}) {
		d.Estimated, d.Tokens, d.Cost = true, s.Reservation, s.reservedCost
	} else {
		var price ports.Price
		if s.Frozen.Price != nil {
			price = *s.Frozen.Price
		}
		tokens, cost, ok := event.Totals(int64(usage.InputTokens), int64(usage.OutputTokens), price)
		if !ok {
			return event.Data{}
		}
		d.Tokens, d.Cost = tokens, cost
		if s.Logical != nil {
			out := int64(s.Logical.MaxTokens)
			inDelta = int64(usage.InputTokens) - (s.Reservation - out)
			outDelta = int64(usage.OutputTokens) - out
		}
	}
	book := s.canBook(d.Tokens, d.Cost)
	if !book || inDelta > 0 || outDelta > 0 || d.Tokens > s.Reservation || d.Cost > s.reservedCost {
		d.Price, d.Status = s.Frozen.Price, ports.NeedsVerification
		d.Variance = &event.Variance{Input: inDelta, Output: outDelta, Tokens: d.Tokens - s.Reservation, Cost: d.Cost - s.reservedCost, Booked: book}
	}
	return d
}

// RetryCause 只验证已发生的尝试终因。随后收到的取消禁止新动作，但不抹掉旧事实。
func (s *State) RetryCause(reason string, recovering bool) bool {
	// A dispatched correction consumes its one request even on transport failure.
	if s.RecoveringWindow() || recovering && s.Auto != nil && s.Sent || s.Feedback != nil && s.Feedback.CorrectTruncated && s.Sent {
		return false
	}
	if s.Attempt == "" || s.Frames != 0 || s.Anchor || len(s.Calls) != 0 {
		return false
	}
	switch reason {
	case "outcome_unknown":
		return recovering && s.Sent && !s.responseStarted
	case "not_dispatched":
		return recovering && !s.Sent
	case "policy_buffer_lost":
		return recovering && s.responseStarted && s.Frozen.Policy != nil && strings.Contains(s.Frozen.Policy.Modes, "per-message/enforce")
	case "transport", "limited", "unavailable":
		return !recovering && s.Sent
	}
	return false
}

// CanceledAttemptTimer preserves a known timeout when a cancel command
// closed the turn. It never authorizes retry or infers a cause on recovery.
func (s *State) CanceledAttemptTimer(reason string) bool {
	return s.Task != nil && s.Canceled && s.Attempt != "" && (reason == "request_timeout" || reason == "deadline")
}

func (s *State) validFailure(d event.Data, recovering bool) bool {
	// B8 已结算时引用上一个终态，不把它当作尚未结束的尝试。
	settled := s.Retry && d.Attempt != ""
	if settled {
		if d.Attempt != s.Frozen.Attempt || d.Basis == "" || d.Basis != s.RetryReason || s.Attempt != "" {
			return false
		}
	} else if d.Attempt != s.Attempt {
		return false
	}
	if d.Reason == "response_too_large" && !s.Sent || d.Reason == "prepare_failed" && d.Preflight == nil {
		return false
	}
	if d.Basis != "" && !settled && !s.RetryCause(d.Basis, recovering) {
		if recovering || d.Code != event.RetryStopVersion || d.Reason != "canceled" || !s.CanceledAttemptTimer(d.Basis) {
			return false
		}
	}
	if d.Code == event.RetryStopVersion {
		d.RecoveryToken = ""
		return d.Basis != "" && s.StepOpen && (d.Reason == "canceled" || d.Reason == "budget_exceeded") &&
			event.Digest(d) == event.Digest(event.RetryStop(s.Turn, d.Attempt, d.Basis, d.Reason))
	}
	if d.Basis != "" && d.Window == nil {
		return false
	}
	if d.Metering != nil || d.Code == event.MeteringVersion || d.Reason == "metering_conflict" {
		if !d.ValidRejection() || s.Logical == nil || !s.StepOpen || s.history.evidence == nil ||
			d.Metering.Frozen != s.history.evidence.Window || s.Frozen.Route != "primary" || s.Frozen.Window == nil ||
			*s.Frozen.Window != d.Metering.Frozen || s.Frozen.Price == nil || *d.Price != *s.Frozen.Price {
			return false
		}
		return event.ValidWindow(*d.Window, d.Route, *s.Logical, nil)
	}
	// 首次预检总在主路由。旧版 B8 后的拒绝可能未写 Attempt，仍有持久重试标记。
	if d.Preflight != nil && d.Attempt == "" && !s.Retry && d.Route != "primary" {
		return false
	}
	if p := d.Preflight; p != nil && s.StepOpen {
		if d.Attempt != "" && d.Basis == "" || s.Logical == nil || d.Window == nil || d.Window.OutputTokens != s.Logical.MaxTokens {
			return false
		}
		if (d.Attempt != "" || s.Retry) && d.Route == s.Frozen.Route && s.Frozen.Price != nil &&
			(d.Price == nil || *d.Price != *s.Frozen.Price) {
			return false
		}
		switch p.Stage {
		case "logical", "wire", "prepare":
			logical, err := json.Marshal(s.Logical)
			if err != nil || p.LogicalBytes != len(logical) || p.LogicalHash != event.Hash(logical) {
				return false
			}
		case "window", "budget":
			if d.Window.Fingerprint != event.WindowFingerprint(*d.Window, d.Route, *s.Logical) {
				return false
			}
		default:
			return false
		}
	}
	if d.Preflight != nil || d.Code == event.PreflightVersion || d.Budget != nil || d.Window != nil || d.Route != "" {
		return d.ValidRejection()
	}
	return d.Attempt != "" || d.Reason != ""
}

// ledgerCheck 不更改投影。以同一原尝试核对预留、计量、对账证据和结算的顺序及数值。
type ledgerCheck struct {
	reserve                             ports.AttemptID
	tokens, cost                        int64
	digest                              string
	pending, unbooked, settled, started bool
	legacyUsage                         bool
}

func (l *ledgerCheck) observe(s *State, kind string, d event.Data) bool {
	d.RecoveryToken = ""
	switch kind {
	case "budget/reserved":
		if l.reserve != "" || d.Attempt == "" || s.Attempt != "" || s.Reservation != 0 || d.Tokens <= 0 || d.Tokens > event.LedgerLimit || d.Cost < 0 || d.Cost > event.LedgerLimit {
			return false
		}
		l.reserve, l.tokens, l.cost = d.Attempt, d.Tokens, d.Cost
		// 早期历史把步骤、逻辑请求和预留放在同批，由 Apply 按序验证。
		return d.Code == "" || d.Code == "reserve/v1" && s.StepOpen && s.envelopeRecorded && s.canBook(d.Tokens, d.Cost)
	case "request/attempt-started":
		if l.started || l.reserve == "" || d.Attempt != l.reserve {
			return false
		}
		l.started = true
		if d.Price != nil {
			if s.Logical == nil {
				return false
			}
			input := int64(len(d.Wire))
			if d.Window != nil && d.Window.Method == ports.TokensExact {
				input = int64(d.Window.InputTokens)
			}
			tokens, cost, ok := event.Totals(input, int64(s.Logical.MaxTokens), *d.Price)
			return ok && l.tokens == tokens && l.cost == cost
		}
	case "request/usage-recorded":
		if l.digest != "" || s.Attempt == "" || d.Attempt != s.Attempt || s.Reservation <= 0 || s.reservedAttempt != s.Attempt {
			return false
		}
		l.digest = event.Digest(d)
		if !s.legacyReserve || d.Code != "" || d.Variance != nil {
			return d.Usage != nil && (s.Sent || *d.Usage == (ports.Usage{})) && event.Digest(s.Charge(*d.Usage)) == l.digest
		}
		// 旧账本没有差额事件，按当时的实际用量和派发事实复核。
		l.legacyUsage = true
		if d.Usage != nil {
			want := s.Charge(*d.Usage)
			return want.Attempt == d.Attempt && want.Tokens == d.Tokens && want.Cost == d.Cost && want.Estimated == d.Estimated
		}
		return s.Sent || d.Tokens == 0 && d.Cost == 0
	case "budget/reconciliation-required":
		if l.pending || l.settled || d.Variance == nil || event.Digest(d) != l.digest {
			return false
		}
		l.pending = true
		l.unbooked = !d.Variance.Booked
	case "budget/settled":
		if l.settled || l.unbooked || event.Digest(d) != l.digest || !s.canBook(d.Tokens, d.Cost) || (d.Variance != nil) != l.pending {
			return false
		}
		l.settled = true
	case "request/attempt-ended":
		return d.Attempt == s.Attempt && l.digest != "" && (l.settled || l.unbooked) && (!l.pending || !d.Retry)
	}
	return true
}
