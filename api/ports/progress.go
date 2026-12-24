package ports

// ProgressPage is a read-only snapshot. LastSeq includes omitted events.
type ProgressPage struct {
	LastSeq EventSeq   `json:"last_seq"`
	Status  Status     `json:"status"`
	Events  []Progress `json:"events"`
}

// Progress omits input, arguments, tool output and control references.
// Text contains committed assistant frames only. An attempt may still fail.
type Progress struct {
	Round      int       `json:"round,omitempty"`
	RoundSteps int       `json:"round_steps,omitempty"`
	Seq        EventSeq  `json:"seq"`
	Type       string    `json:"type"`
	Text       string    `json:"text,omitempty"`
	Status     Status    `json:"status,omitempty"`
	Mode       InputMode `json:"mode,omitempty"`
	Tool       string    `json:"tool,omitempty"`
	Code       string    `json:"code,omitempty"`
}
