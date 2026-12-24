package projection

import (
	"encoding/json"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// SameContextVersion prevents reuse across a host edit or revert.
func (s *State) SameContextVersion() bool {
	return s.history.evidence != nil && s.history.evidence.Version == s.Context.Version
}

// AutoView belongs to the last recorded envelope, including during replay.
func (s *State) AutoView() *event.AutoView {
	if s.history.evidence == nil {
		return nil
	}
	return s.history.evidence.Auto
}

// RecoveringWindow remains true through settlement of the replacement attempt.
func (s *State) RecoveringWindow() bool {
	return s.StepOpen && s.AutoView() != nil && s.AutoView().Recovered
}

// WindowEligible excludes ordinary retries and corrective requests. The
// native decoder must additionally attest an isolated context rejection.
func (s *State) WindowEligible() bool {
	return s.AutoView() != nil && !s.RecoveringWindow() && s.StepOpen && s.Attempts == 1 && s.Sent && s.responseStarted &&
		s.Frames == 0 && !s.Anchor && len(s.Calls) == 0 && s.Pending == nil && s.Claim == nil && s.Logical != nil &&
		s.Frozen.Route == "primary" && s.Frozen.Window != nil && s.Frozen.Policy != nil &&
		(s.Feedback == nil || !s.Feedback.CorrectTruncated)
}

// A window rejection can only leave the turn open as this complete batch.
// The regular ledger checks still verify the reservation and settlement.
func (s *State) validRecovery(batch []ports.EventEnvelope) bool {
	if s.Canceled || !s.WindowEligible() {
		return false
	}
	kinds := []string{"request/failed", "request/usage-recorded", "budget/settled", "request/attempt-ended", "step/ended", "step/started"}
	if s.Feedback != nil {
		kinds = append(kinds, "developer/message-added")
	}
	kinds = append(kinds, "request/envelope-recorded")
	if len(batch) != len(kinds) {
		return false
	}
	for i, kind := range kinds {
		var d event.Data
		if batch[i].Type != kind || json.Unmarshal(batch[i].Payload, &d) != nil || d.RecoveryToken != "" {
			return false
		}
		want := event.Data{Attempt: s.Attempt, Reason: "context_length_exceeded", Code: event.CompactPolicy}
		switch kind {
		case "request/usage-recorded", "budget/settled":
			want = s.Charge(ports.Usage{})
		case "request/attempt-ended":
			want.Code, want.Elapsed = "", d.Elapsed
		case "step/ended":
			want = event.Data{Code: event.CompactPolicy, Step: s.Step}
		case "step/started":
			want = event.Data{Step: s.Step + 1}
		case "developer/message-added":
			want = event.Data{Feedback: s.Feedback}
		case "request/envelope-recorded":
			if d.Logical == nil || d.View == nil || d.View.Auto == nil {
				return false
			}
			a, prev := d.View.Auto, s.AutoView()
			logical := *s.Logical
			logical.Messages = d.Logical.Messages
			return a.Recovered && a.Previous == s.Attempt && a.Original == event.Digest(s.Logical) &&
				a.Deadline.Equal(prev.Deadline) && a.BeforeBytes == prev.WireBytes && event.Extends(prev.Groups, a.Groups) &&
				d.View.Window.Window == s.Frozen.Window.Window && event.Smaller(*s.Frozen.Window, d.View.Window) &&
				event.Digest(s.ToolVersions) == event.Digest(d.ToolVersions) && d.Digest == event.Digest(logical)
		}
		if event.Digest(d) != event.Digest(want) {
			return false
		}
	}
	return true
}
