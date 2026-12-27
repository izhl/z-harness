package projection

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// TaskSteps keeps the runtime's turn-local step numbers intact.
func (s *State) TaskSteps() int {
	if s.Task != nil {
		return s.Task.Steps
	}
	return s.Step
}

func (s *State) lastCheck() ports.TaskDecision {
	if n := len(s.TaskHistory); n > 0 {
		return s.TaskHistory[n-1]
	}
	return ports.TaskDecision{}
}

func progressed(before, now []ports.TaskItem) bool {
	for _, item := range before {
		if !slices.Contains(now, item) {
			return true
		}
	}
	return false
}

// DecideTask applies the same limits when constructing and reading a stop.
// Only the host can assess external evidence. Replay never calls it.
func (s *State) DecideTask(a ports.TaskAssessment, pause bool) ports.TaskDecision {
	t := s.Task
	d := ports.TaskDecision{Task: t.ID, Turn: s.Turn, Steps: t.Steps, Missing: a.Missing, Status: "blocked"}
	g := t.Goal
	if g != nil {
		d.Round, d.RoundSteps = g.Round, g.RoundSteps
		if a.Blocked == "" {
			for number := 1; number <= g.Items; number++ {
				if !slices.Contains(g.Reached, number) && !slices.ContainsFunc(a.Missing, func(i ports.TaskItem) bool { return i.Number == number }) {
					d.Added = append(d.Added, number)
				}
			}
		}
	}
	switch {
	case a.Blocked != "":
		d.Reason = a.Blocked
	case len(a.Missing) == 0:
		d.Status, d.Reason = "completed", "satisfied"
	case len(s.Inbox) != 0:
		d.Reason = "follow_up_queued"
	case g != nil && len(d.Added) == 0:
		d.Reason = "no_progress"
	case g != nil && g.Round >= g.MaxRounds:
		d.Reason = "round_limit"
	case g == nil && t.Feedback >= 2:
		d.Reason = "feedback_limit"
	case g == nil && t.Feedback > 0 && !progressed(s.lastCheck().Missing, a.Missing):
		d.Reason = "no_progress"
	case t.Limit-t.Steps < 2:
		d.Reason = "step_limit"
	case g != nil && pause:
		d.Status, d.Reason = "paused", "round_boundary"
	default:
		d.Status, d.Reason = "continue", "missing"
	}
	return d
}

// BlockRound applies the scheduling limit only to an eligible goal.
// The last reservation is the quote for two more requests. Each actual
// dispatch still needs its own preflight.
func (s *State) BlockRound(d *ports.TaskDecision, b event.Budget) bool {
	if s.Task.Goal == nil || d.Status != "continue" && d.Status != "paused" || b.Exceeded(2*s.Reservation, 2*s.reservedCost) == "" {
		return false
	}
	d.Status, d.Reason = "blocked", "budget_exceeded"
	return true
}

// ValidTaskAssessment rejects ordinals outside the bound contract.
func (s *State) ValidTaskAssessment(a ports.TaskAssessment) bool {
	return event.ValidAssessment(a) && (s.Task.Goal == nil || len(a.Missing) == 0 ||
		a.Missing[len(a.Missing)-1].Number <= s.Task.Goal.Items)
}

// TaskAnchor binds the verdict to the original inputs, tool history and
// resource ledger immediately before the terminal batch.
func (s *State) TaskAnchor(a ports.TaskAssessment, budget *event.Budget) string {
	fields := []any{s.TaskConfig, s.Task, s.Binding, s.Extension, s.HistoryDigest(), s.ChargedTokens, s.LastSeq, a}
	// Older stops only bound the assessment, including any host veto.
	if budget != nil {
		fields = append(fields, budget)
	}
	return event.Digest(fields)
}

// The same limits must admit the open reservation before settlement
// and explain the recorded balance afterwards. A zero cost limit still
// uses the ledger ceiling, so its recorded balance may be negative.
func (s *State) validRoundBudget(b event.Budget, settled event.Data) bool {
	if settled.Attempt == "" || settled.Attempt != s.Attempt || b.SessionLimit < 1 || b.TurnLimit < 1 || b.CostLimit < 0 {
		return false
	}
	if !b.Hard && !event.HasDefaultLimits(b.SessionLimit, b.TurnLimit, b.CostLimit) {
		return false
	}
	if b.Hard && (s.Frozen.Window == nil || s.Frozen.Window.Method == ports.TokensUnknown) {
		return false
	}
	before := b
	before.SessionLeft = b.SessionLimit - s.ChargedTokens
	before.TurnLeft = b.TurnLimit - s.TurnTokens
	before.CostLeft = b.CostLimit - s.CostMicros
	return before.Exceeded(s.Reservation, s.reservedCost) == "" &&
		b.SessionLeft == before.SessionLeft-settled.Tokens &&
		b.TurnLeft == before.TurnLeft-settled.Tokens &&
		b.CostLeft == before.CostLeft-settled.Cost
}

// A natural stop, its receipt, the verdict and any feedback acceptance
// are indivisible. No queued user command can be relabeled as feedback.
func (s *State) validTaskBatch(batch []ports.EventEnvelope) bool {
	var checked, completed, stepEnd bool
	var declared []ports.ToolCall
	var results int
	var d, settled event.Data
	for i, e := range batch {
		switch e.Type {
		case "budget/settled":
			if json.Unmarshal(e.Payload, &settled) != nil {
				return false
			}
		case "assistant/message-committed":
			var answer event.Data
			if json.Unmarshal(e.Payload, &answer) != nil || answer.Message == nil {
				return false
			}
			declared = answer.Message.ToolCalls
		case "tool/call-declared":
			var call event.Data
			if len(declared) == 0 || json.Unmarshal(e.Payload, &call) != nil || event.Digest(declared[0]) != event.Digest(call.Call) {
				return false
			}
			declared = declared[1:]
		case "tool/result-committed":
			results++
		case "step/ended":
			stepEnd = true
		case "turn/ended":
			var end event.Data
			if json.Unmarshal(e.Payload, &end) != nil {
				return false
			}
			if end.Status == ports.Completed {
				if completed || i+2 >= len(batch) || batch[i+2].Type != "task/checked" {
					return false
				}
				completed = true
			}
		case "task/checked":
			if checked || !completed || s.Task == nil || s.Turn == "" || i < 4 || json.Unmarshal(e.Payload, &d) != nil || d.Decision == nil {
				return false
			}
			checked = true
			var answer, receipt event.Data
			if batch[i-4].Type != "assistant/message-committed" || batch[i-3].Type != "step/ended" ||
				batch[i-1].Type != "command/executed" || json.Unmarshal(batch[i-4].Payload, &answer) != nil ||
				answer.Message == nil || len(answer.Message.ToolCalls) != 0 || json.Unmarshal(batch[i-1].Payload, &receipt) != nil ||
				receipt.Command != s.Turn || receipt.Status != ports.Completed || receipt.Result != answer.Message.Content {
				return false
			}
			a := ports.TaskAssessment{Missing: d.Decision.Missing, Blocked: d.Reason}
			if !s.ValidTaskAssessment(a) || d.Digest != s.TaskAnchor(a, d.Budget) {
				return false
			}
			want := s.DecideTask(a, d.Decision.Status == "paused")
			if b := d.Budget; b != nil && (!s.validRoundBudget(*b, settled) || !s.BlockRound(&want, *b)) {
				return false
			}
			if want.Status == "continue" || want.Status == "paused" {
				want.Next = d.Decision.Next
				if want.Next == "" || i+2 != len(batch) || batch[i+1].Type != "command/accepted" {
					return false
				}
				var queued event.Data
				input := event.TaskInput(want.Missing)
				if json.Unmarshal(batch[i+1].Payload, &queued) != nil || queued.Command != want.Next || queued.Input == nil || *queued.Input != input ||
					queued.Source != s.Subject || !queued.Untrusted || queued.Digest != event.Digest([]any{"inject", input}) {
					return false
				}
			} else if i+1 != len(batch) {
				return false
			}
			if event.Digest(want) != event.Digest(d.Decision) {
				return false
			}
		}
	}
	return checked == completed && len(declared) == 0 && (results == 0 || results == len(s.Calls) && stepEnd)
}

// Before append the new input may still be in this batch. Never let it
// displace a previously accepted head, even before Task exists.
func (s *State) validTaskClaim(batch []ports.SessionEvent) bool {
	if s.Turn != "" || s.Claim != nil || s.Status == ports.NeedsVerification {
		return false
	}
	var head ports.QueuedInput
	if len(s.Inbox) != 0 {
		head = s.Inbox[0]
	} else {
		var accepted event.Data
		if len(batch) != 3 || batch[0].Type != "command/accepted" || json.Unmarshal(batch[0].Payload, &accepted) != nil || accepted.Input == nil {
			return false
		}
		head = ports.QueuedInput{ID: accepted.Command, Entry: *accepted.Input}
		batch = batch[1:]
	}
	var start, claim event.Data
	return len(batch) == 2 && batch[0].Type == "turn/started" && batch[1].Type == "inbox/spliced" &&
		json.Unmarshal(batch[0].Payload, &start) == nil && json.Unmarshal(batch[1].Payload, &claim) == nil &&
		claim.Command == start.Command && claim.Result == "claim" && s.canStartTask(head, start)
}

func (s *State) canStartTask(head ports.QueuedInput, d event.Data) bool {
	if head.ID == "" || head.ID != d.Command || head.Entry.Mode == ports.Steering || d.Deadline <= 0 {
		return false
	}
	if last := s.lastCheck(); last.Next == d.Command {
		if s.Task == nil || s.Task.ID != last.Task || s.Task.Turn != last.Turn || s.Task.Steps != last.Steps ||
			d.Deadline != s.Task.Deadline.UnixNano() || s.Receipts[last.Turn].Status != ports.Completed {
			return false
		}
		if g := s.Task.Goal; g != nil {
			return g.Round < g.MaxRounds && s.Task.Limit-s.Task.Steps >= 2
		}
	}
	return true
}

func (s *State) startTask(d event.Data) bool {
	if len(s.Inbox) == 0 || !s.canStartTask(s.Inbox[0], d) {
		return false
	}
	if s.lastCheck().Next == d.Command {
		s.Task.Turn = d.Command
		if g := s.Task.Goal; g != nil {
			g.Round++
			g.RoundSteps = 0
		}
		return true
	}
	if previous := s.Task; previous != nil {
		// A failed turn can lack a natural stop. Count starts, not decisions
		// or accepted commands, and never borrow a verdict from another turn.
		result := ports.TaskResult{Number: len(s.PastTasks) + 1, HistoryEnd: len(s.TaskHistory), Status: "blocked", Reason: previous.Failure}
		if result.Reason == "" {
			last := s.lastCheck()
			switch {
			case last.Task != previous.ID || last.Turn != previous.Turn:
				result.Reason = "missing_decision"
			case last.Next != "" && s.Receipts[last.Next].Status == ports.Canceled:
				result.Reason = "canceled"
			default:
				result.Status, result.Reason = last.Status, last.Reason
			}
		}
		s.PastTasks = append(s.PastTasks, result)
		if previous.Goal != nil {
			s.PastGoals = append(s.PastGoals, *previous)
		}
	}
	s.AwaitingFirstTask = false
	s.Task = &ports.TaskProgress{ID: d.Command, Turn: d.Command, Start: len(s.Messages), Deadline: time.Unix(0, d.Deadline).UTC(), Limit: s.TaskConfig.Steps}
	if s.TaskConfig.ValidGoal() {
		s.Task.Goal = &ports.GoalProgress{GoalLimits: s.TaskConfig.Goal, Round: 1}
	}
	return true
}

// Track only committed facts. In particular a tool result must still have
// its own declaration, policy decision, dispatch and matching outcome.
func (s *State) taskEvent(kind string, d event.Data) error {
	if kind == "task/configured" || kind == "goal/configured" {
		if s.TaskConfig != nil || s.LastSeq != 1 || d.Task == nil || d.Task.ID == "" || d.Task.Steps < 1 || d.Task.Steps > 1024 || d.Task.Duration <= 0 {
			return ports.ErrCorrupt
		}
		if kind == "goal/configured" && !d.Task.ValidGoal() || kind == "task/configured" && d.Task.Goal != (ports.GoalLimits{}) {
			return ports.ErrCorrupt
		}
		s.TaskConfig = d.Task
		s.AwaitingFirstTask = true
		return nil
	}
	if s.TaskConfig == nil {
		if kind == "task/checked" || d.Deadline != 0 {
			return ports.ErrCorrupt
		}
		return nil
	}
	if kind == "turn/started" {
		if !s.startTask(d) {
			return ports.ErrCorrupt
		}
		return nil
	}
	t := s.Task
	if t == nil {
		if kind == "task/checked" {
			return ports.ErrCorrupt
		}
		return nil
	}
	switch kind {
	case "task/checked":
		if d.Decision == nil || s.Status != ports.Completed || s.Receipts[t.Turn].Ack != "executed" || s.Receipts[t.Turn].Status != ports.Completed {
			return ports.ErrCorrupt
		}
		s.TaskHistory = append(s.TaskHistory, *d.Decision)
		if g := t.Goal; g != nil {
			g.Reached = append(g.Reached, d.Decision.Added...)
		}
		if d.Decision.Next != "" {
			t.Feedback++
		}
	case "turn/ended":
		if d.Status != ports.Completed {
			t.Failure = d.Reason
		}
	case "step/started":
		if t.Steps >= t.Limit {
			return ports.ErrCorrupt
		}
		t.Steps++
		if g := t.Goal; g != nil {
			if g.RoundSteps >= g.MaxRoundSteps {
				return ports.ErrCorrupt
			}
			g.RoundSteps++
		}
	case "step/ended":
		switch d.Code {
		case event.CorrectionCode:
			if t.CorrectionUsed {
				return ports.ErrCorrupt
			}
			t.CorrectionUsed = true
		case event.CompactPolicy:
			if t.WindowRecovered {
				return ports.ErrCorrupt
			}
			t.WindowRecovered = true
		}
	case "budget/reserved":
		if n := len(t.Attempts); n > 0 && t.Attempts[n-1].Step >= t.Steps {
			return ports.ErrCorrupt
		}
		attempt := ports.TaskAttempt{Step: t.Steps, Reserved: d.Tokens}
		if t.Goal != nil {
			attempt.Round, attempt.Cost = t.Goal.Round, "unknown"
		}
		t.Attempts = append(t.Attempts, attempt)
	case "request/dispatched", "request/response-started", "request/usage-recorded", "budget/settled", "request/attempt-ended":
		if len(t.Attempts) == 0 {
			return ports.ErrCorrupt
		}
		attempt := &t.Attempts[len(t.Attempts)-1]
		switch kind {
		case "request/dispatched":
			attempt.Dispatched = true
		case "request/response-started":
			attempt.ResponseStarted = t.Goal != nil
		case "budget/settled":
			if t.Goal != nil {
				attempt.Settled, attempt.Charged = true, d.Tokens
				if price := s.Frozen.Price; price != nil && price.Currency != "" {
					attempt.Cost = fmt.Sprintf("%d micro-%s", d.Cost, price.Currency)
				}
			}
		case "request/usage-recorded":
			if d.Estimated {
				attempt.Estimated = d.Tokens
			} else if attempt.Dispatched {
				attempt.Usage = d.Usage
			}
		case "request/attempt-ended":
			if d.Retry {
				return ports.ErrCorrupt
			}
			attempt.Outcome = d.Reason
		}
	case "tool/dispatch-recorded":
		if d.Call == nil {
			return ports.ErrCorrupt
		}
		decision := s.decisions[d.Call.ID]
		if decision != "approved" && (decision != "allowed" || d.Effect != ports.ReadOnly) ||
			d.Reference != event.Digest([]any{s.TenantID, s.SessionID, s.Turn, s.Step, *d.Call, s.ToolVersions[d.Call.Name], s.Binding}) {
			return ports.ErrCorrupt
		}
		t.ToolDispatches++
	case "tool/result-committed":
		if d.Message == nil || d.Code != s.OutcomeCodes[d.Message.ToolCallID] || d.Code == "" && s.SentCalls[d.Message.ToolCallID].Reference == "" {
			return ports.ErrCorrupt
		}
		t.ToolResults++
	}
	return nil
}
