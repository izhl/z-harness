package ports

import "context"

// HookStage identifies a live loop boundary. Replay never emits hooks.
type HookStage string

const (
	HookTurnStart        HookStage = "turn.start"
	HookStepStart        HookStage = "step.start"
	HookAttemptStart     HookStage = "attempt.start"
	HookModelBefore      HookStage = "model.before"
	HookModelReturn      HookStage = "model.return"
	HookModelBlocked     HookStage = "model.blocked"
	HookAttemptEnd       HookStage = "attempt.end"
	HookApprovalWait     HookStage = "approval.wait"
	HookApprovalDecision HookStage = "approval.decision"
	HookApprovalResume   HookStage = "approval.resume"
	HookToolBefore       HookStage = "tool.before"
	HookToolReturn       HookStage = "tool.return"
	HookToolBlocked      HookStage = "tool.blocked"
	HookResultCommit     HookStage = "result.commit"
	HookStepEnd          HookStage = "step.end"
	HookTurnEnd          HookStage = "turn.end"
)

// HookEvent is a value snapshot. Seq names the committed event or the dispatch
// intent for an in-process boundary. CallSeq identifies the declaration even
// across handoff and reused model IDs. SessionTag is a digest of tenant and
// session. Tool is populated only from a registered definition at dispatch.
type HookEvent struct {
	Stage             HookStage   `json:"hook"`
	SessionTag        string      `json:"session_tag"`
	Seq               EventSeq    `json:"seq"`
	TurnSeq           EventSeq    `json:"turn_seq"`
	Step              int         `json:"step,omitempty"`
	Attempt           int         `json:"attempt,omitempty"`
	CallSeq           EventSeq    `json:"call_seq,omitempty"`
	IntentSeq         EventSeq    `json:"intent_seq,omitempty"`
	Tool              string      `json:"tool,omitempty"`
	Effect            EffectClass `json:"effect,omitempty"`
	Code              string      `json:"code,omitempty"`
	Status            Status      `json:"status,omitempty"`
	ChargedTokens     int64       `json:"charged_tokens,omitempty"`
	EstimatedAttempts int         `json:"estimated_attempts,omitempty"`
}

// HookDecision only permits continuation through the remaining checks.
// Zero, unknown values and errors deny dispatch.
type HookDecision uint8

const (
	HookDeny HookDecision = iota
	HookAllow
)

// LoopHook registers trusted, cooperative Go callbacks. Observe is best effort,
// asynchronous and independent of Decide. Each chain runs in registration
// order. Decide runs only at HookModelBefore and HookToolBefore. Supply a
// unique, stable PolicyID for each decision and change it with its semantics.
// Callbacks must honor cancellation, tolerate overlap between the two chains
// and avoid starting more work on the runtime.
type LoopHook struct {
	Observe  func(context.Context, HookEvent) error
	PolicyID string
	Decide   func(context.Context, HookEvent) (HookDecision, error)
}
