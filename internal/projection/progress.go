package projection

import (
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

type progressLog struct {
	after  ports.EventSeq
	events []ports.Progress
}

// Collect only display fields from the decoded event. Never repeat the
// interrupted prefix or the message anchor. Discard on any replay error.
func (l *progressLog) record(s *State, seq ports.EventSeq, kind string, d event.Data) {
	p := ports.Progress{Seq: seq, Type: kind}
	switch kind {
	case "task/checked":
		if d.Decision == nil || d.Decision.Round == 0 {
			return
		}
		p.Round, p.RoundSteps, p.Code = d.Decision.Round, d.Decision.RoundSteps, d.Decision.Reason
	case "turn/started", "assistant/message-interrupted", "turn/paused", "turn/resumed", "approval/requested":
	case "assistant/frame-committed":
		p.Text = d.Result
	case "command/accepted":
		if d.Input == nil || d.Input.Mode == "" {
			return
		}
		p.Type, p.Mode = "queued", d.Input.Mode
	case "tool/dispatch-recorded":
		if d.Call != nil {
			p.Tool = d.Call.Name
		}
	case "tool/result-committed":
		if len(s.Calls) > 0 {
			call := s.Calls[0]
			if _, sent := s.SentCalls[call.ID]; sent {
				p.Tool = call.Name
			}
			switch code := s.OutcomeCodes[call.ID]; code {
			case "TOOL_POLICY_BLOCKED", "TOOL_NOT_STARTED", "ABORTED_BEFORE_DISPATCH", "TOOL_OUTCOME_UNKNOWN", "APPROVAL_TIMEOUT":
				p.Code = code
			default:
				p.Code = "recorded"
			}
		}
	case "request/failed":
		if d.Code != event.CorrectionCode && d.Code != event.CompactPolicy {
			return
		}
		p.Code = d.Code
	case "turn/ended":
		p.Status = d.Status
		if s.Correction != nil && (d.Reason == event.ToolArgsTruncated || d.Reason == "budget_exceeded") {
			p.Code = d.Reason
		}
	case "approval/resolved":
		p.Code = d.Result
	default:
		return
	}
	l.events = append(l.events, p)
}
