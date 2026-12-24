package projection

import (
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func (s *State) hook(stage ports.HookStage) ports.HookEvent {
	attempt := s.Attempts
	if s.Step == 0 {
		attempt = 0
	}
	return ports.HookEvent{
		Stage: stage, SessionTag: event.Digest([]any{s.TenantID, s.SessionID}),
		Seq: s.LastSeq, TurnSeq: s.turnSeq, Step: s.Step, Attempt: attempt,
		ChargedTokens: s.ChargedTokens, EstimatedAttempts: s.EstimatedAttempts,
	}
}

// DispatchHook snapshots a durable intent. The tail may have advanced due
// to a concurrent command or another member of a parallel tool group.
func (s *State) DispatchHook(callID string) ports.HookEvent {
	if callID == "" {
		e := s.hook(ports.HookModelBefore)
		e.Seq, e.IntentSeq = s.modelSeq, s.modelSeq
		return e
	}
	e := s.hook(ports.HookToolBefore)
	sent := s.SentCalls[callID]
	e.Seq, e.IntentSeq, e.CallSeq, e.Effect = sent.Seq, sent.Seq, s.Declared[callID], sent.Effect
	return e
}

func (s *State) committedHook(kind string, d event.Data) ports.HookEvent {
	switch kind {
	case "turn/started":
		return s.hook(ports.HookTurnStart)
	case "step/started":
		return s.hook(ports.HookStepStart)
	case "request/attempt-started":
		return s.hook(ports.HookAttemptStart)
	case "request/attempt-ended":
		e := s.hook(ports.HookAttemptEnd)
		e.IntentSeq = s.modelSeq
		e.Code = d.Reason
		return e
	case "turn/paused":
		return s.hook(ports.HookApprovalWait)
	case "approval/resolved":
		if d.Result == "no_effect" {
			break
		}
		e := s.hook(ports.HookApprovalDecision)
		e.Code, e.CallSeq = d.Result, s.Declared[d.CallID]
		if d.Reason == "canceled" {
			e.Code = "canceled"
		}
		return e
	case "turn/resumed":
		return s.hook(ports.HookApprovalResume)
	case "tool/outcome-recorded":
		id := d.Message.ToolCallID
		if s.SentCalls[id].Seq != 0 {
			break
		}
		e := s.hook(ports.HookToolBlocked)
		e.CallSeq, e.Code = s.Declared[id], d.Code
		if d.Message.Content == "approval_rejected" {
			e.Code = "approval_rejected"
		}
		return e
	case "tool/result-committed":
		id := d.Message.ToolCallID
		e := s.hook(ports.HookResultCommit)
		e.CallSeq, e.IntentSeq = s.Declared[id], s.SentCalls[id].Seq
		// Recovery can pair a historical outcome supplied by a custom log.
		// Only expose recognized classifications from that record.
		switch d.Code {
		case "TOOL_POLICY_BLOCKED", "TOOL_NOT_STARTED", "ABORTED_BEFORE_DISPATCH", "TOOL_OUTCOME_UNKNOWN", "APPROVAL_TIMEOUT":
			e.Code = d.Code
		}
		return e
	case "step/ended":
		return s.hook(ports.HookStepEnd)
	case "turn/ended":
		e := s.hook(ports.HookTurnEnd)
		e.Status = s.Status
		return e
	}
	return ports.HookEvent{}
}
