package projection

import (
	"encoding/json"
	"strings"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

const budgetReviewCode = "budget-review/v1"

func (s *State) requireBudgetReview(d event.Data) bool {
	if d.Variance == nil || d.Usage == nil || s.PendingBudget != "" {
		return false
	}
	if _, exists := s.BudgetReviews[d.Attempt]; exists {
		return false
	}
	if s.BudgetReviews == nil {
		s.BudgetReviews = make(map[ports.AttemptID]ports.BudgetReview)
	}
	v := ports.BudgetReview{Usage: *d.Usage, Estimated: d.Estimated, Tokens: d.Tokens, CostMicros: d.Cost, Variance: *d.Variance}
	if d.Price != nil {
		v.Price = *d.Price
	}
	s.PendingBudget, s.BudgetReviews[d.Attempt] = d.Attempt, v
	return true
}

// BudgetReviewBatch 只核验原记录。已入账的金额不重扣，账本容不下的金额也不能凭签字抹去。
func (s *State) BudgetReviewBatch(c ports.ControlCommand, subject string, b event.Budget) ([]ports.SessionEvent, error) {
	id := ports.AttemptID(c.Reference)
	v, ok := s.BudgetReviews[id]
	if !ok || s.PendingBudget != id || s.Status != ports.NeedsVerification || s.Turn != "" ||
		len(c.ID) > 160 || strings.TrimSpace(string(c.ID)) == "" || s.Digests[c.ID] != "" ||
		len(subject) > 256 || strings.TrimSpace(subject) == "" || len(c.Evidence) > 4096 || strings.TrimSpace(c.Evidence) == "" ||
		c.Conclusion != ports.ConfirmedSuccess && c.Conclusion != ports.Inconclusive {
		return nil, ports.ErrInvalidCommand
	}
	if b.SessionLimit < 1 || b.TurnLimit < 1 || b.CostLimit < 0 || b.SessionLeft != b.SessionLimit-s.ChargedTokens ||
		b.CostLeft != b.CostLimit-s.CostMicros || b.TurnLeft != b.TurnLimit-s.TurnTokens {
		return nil, ports.ErrCorrupt
	}
	v.Subject, v.Evidence, v.Conclusion = subject, c.Evidence, c.Conclusion
	// 旧轮已闭合。这里只看会话累计余额，下一轮仍须按真实请求重新预检。
	next := b
	next.TurnLeft = b.TurnLimit
	switch {
	case c.Conclusion == ports.Inconclusive:
		v.Result = "inconclusive"
	case !v.Variance.Booked:
		v.Result = "unbooked"
	case next.Exceeded(1, 1) != "":
		v.Result = "budget_exhausted"
	default:
		v.Result = "reconciled"
	}
	return []ports.SessionEvent{
		event.New("command/accepted", event.Data{Code: budgetReviewCode, Command: c.ID, Digest: event.Digest([]any{c, subject})}),
		event.New("budget/reconciled", event.Data{Code: budgetReviewCode, Command: c.ID, Attempt: id, Budget: &b, Review: &v}),
		event.New("command/executed", event.Data{Code: budgetReviewCode, Command: c.ID, Attempt: id, Status: ports.Completed, Result: v.Result}),
	}, nil
}

// 写前只含业务事件，持久批次还须原子释放写租约。回放用原差额与批前累计值复算。
func (s *State) validBudgetReviewBatch(events []ports.EventEnvelope, writing bool) bool {
	if !writing {
		if len(events) != 4 || events[3].Type != "session/lease-released" || event.Hash(events[3].Payload) != event.Digest(event.Data{}) {
			return false
		}
		events = events[:3]
	}
	var d event.Data
	if len(events) != 3 || json.Unmarshal(events[1].Payload, &d) != nil || d.Review == nil || d.Budget == nil {
		return false
	}
	c := ports.ControlCommand{TenantID: s.TenantID, SessionID: s.SessionID, ID: d.Command, Kind: ports.ReconcileBudget,
		Reference: string(d.Attempt), Evidence: d.Review.Evidence, Conclusion: d.Review.Conclusion}
	want, err := s.BudgetReviewBatch(c, d.Review.Subject, *d.Budget)
	if err != nil {
		return false
	}
	for i, e := range events {
		var got event.Data
		if e.Type != want[i].Type || json.Unmarshal(e.Payload, &got) != nil || event.Digest(got) != event.Hash(want[i].Payload) {
			return false
		}
	}
	return true
}
