package ports

import (
	"context"
	"time"
)

// TaskPolicy opts into bounded checks of committed task history. ID must
// identify the ordered contract and workspace, including on read-only replay.
// Check receives an isolated copy of the original messages, without a pending
// batch or the prospective final answer. It may inspect local evidence only.
// Leave Check nil for replay. Checks never authorize an operation.
type TaskPolicy struct {
	ID    string
	Check func(context.Context, []Message) TaskAssessment
	// Goal replaces ordinary follow-ups with evidence-gated rounds.
	// PauseAfterRound affects only this invocation, never the limits.
	Goal            GoalLimits
	PauseAfterRound bool
}

// GoalLimits applies to each user task. The zero value disables goal mode.
// Items counts the ordered conditions identified by TaskPolicy.ID.
// MaxSteps and MaxTurnDuration still bound the entire task.
type GoalLimits struct {
	Items         int `json:"items"`
	MaxRounds     int `json:"max_rounds"`
	MaxRoundSteps int `json:"max_round_steps"`
}

// GoalProgress counts started rounds. Reached is the history of first
// satisfactions at natural stops, even if evidence has since expired.
type GoalProgress struct {
	GoalLimits
	Round      int   `json:"round"`
	RoundSteps int   `json:"round_steps"`
	Reached    []int `json:"reached,omitempty"`
}

// PendingGoalRound returns the cancellation target for an accepted
// continuation before its first claim. A zero ID means there is none.
func (v ReplayView) PendingGoalRound() CommandID {
	if v.Task == nil || v.Task.Goal == nil || v.Status != Completed || len(v.Inbox) != 1 || len(v.TaskHistory) == 0 {
		return ""
	}
	last := v.TaskHistory[len(v.TaskHistory)-1]
	if last.Next == v.Inbox[0].ID && last.Turn == v.Task.Turn && v.Receipts[last.Next].Ack == "accepted" {
		return last.Next
	}
	return ""
}

// TaskAssessment lists outstanding requirements in increasing order.
// Blocked is a short diagnostic code for unreliable or forbidden work.
type TaskAssessment struct {
	Missing []TaskItem `json:"missing,omitempty"`
	Blocked string     `json:"blocked,omitempty"`
}

// TaskItem contains only a one-based ordinal and a public operation label.
type TaskItem struct {
	Number int    `json:"number"`
	Kind   string `json:"kind"`
}

// TaskDecision records a natural stop, including the command for a bounded
// follow-up when Status is "continue" or "paused". Added contains the
// first satisfactions in a goal round. The turn receipt remains independent.
type TaskDecision struct {
	Task       CommandID  `json:"task"`
	Turn       CommandID  `json:"turn"`
	Steps      int        `json:"steps"`
	Status     string     `json:"status"`
	Reason     string     `json:"reason"`
	Missing    []TaskItem `json:"missing,omitempty"`
	Next       CommandID  `json:"next,omitempty"`
	Round      int        `json:"round,omitempty"`
	RoundSteps int        `json:"round_steps,omitempty"`
	Added      []int      `json:"added,omitempty"`
}

// TaskProgress spans any automatic follow-ups to one user command.
// Start indexes Messages. Dispatches count recorded intents, not network I/O.
type TaskProgress struct {
	Goal            *GoalProgress `json:"goal,omitempty"`
	ID              CommandID     `json:"id"`
	Turn            CommandID     `json:"turn"`
	Start           int           `json:"start"`
	Deadline        time.Time     `json:"deadline"`
	Limit           int           `json:"limit"`
	Steps           int           `json:"steps"`
	Feedback        int           `json:"feedback"`
	CorrectionUsed  bool          `json:"correction_used,omitempty"`
	WindowRecovered bool          `json:"window_recovered,omitempty"`
	Failure         string        `json:"failure,omitempty"`
	Attempts        []TaskAttempt `json:"attempts,omitempty"`
	ToolDispatches  int           `json:"tool_dispatches"`
	ToolResults     int           `json:"tool_results"`
}

// TaskAttempt separates reservations, dispatch records, measured usage
// and estimates. A nil usage does not establish that a request was free.
type TaskAttempt struct {
	Round           int    `json:"round,omitempty"`
	ResponseStarted bool   `json:"response_started,omitempty"`
	Settled         bool   `json:"settled,omitempty"`
	Charged         int64  `json:"charged,omitempty"`
	Cost            string `json:"cost,omitempty"`
	Step            int    `json:"step"`
	Reserved        int64  `json:"reserved"`
	Dispatched      bool   `json:"dispatched"`
	Usage           *Usage `json:"usage,omitempty"`
	Estimated       int64  `json:"estimated,omitempty"`
	Outcome         string `json:"outcome,omitempty"`
}
