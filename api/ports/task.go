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
// follow-up when Status is "continue". It does not change the turn receipt.
type TaskDecision struct {
	Task    CommandID  `json:"task"`
	Turn    CommandID  `json:"turn"`
	Steps   int        `json:"steps"`
	Status  string     `json:"status"`
	Reason  string     `json:"reason"`
	Missing []TaskItem `json:"missing,omitempty"`
	Next    CommandID  `json:"next,omitempty"`
}

// TaskProgress spans any automatic follow-ups to one user command.
// Start indexes Messages. Dispatches count recorded intents, not network I/O.
type TaskProgress struct {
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
	Step       int    `json:"step"`
	Reserved   int64  `json:"reserved"`
	Dispatched bool   `json:"dispatched"`
	Usage      *Usage `json:"usage,omitempty"`
	Estimated  int64  `json:"estimated,omitempty"`
	Outcome    string `json:"outcome,omitempty"`
}
