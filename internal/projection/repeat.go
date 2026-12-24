package projection

import (
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// Only the current suffix survives. Threshold is pending until dispatch,
// including when another process resumes before the next model request.
type repeatRun struct {
	key    string
	notice ports.ToolRepeat
}

func (r *repeatRun) matches(f *ports.Feedback) bool {
	if f == nil || f.Repeat == nil {
		return r.notice.Threshold == 0
	}
	return r.notice.Threshold != 0 && *f.Repeat == r.notice
}

// PendingRepeat returns a copy so an observer cannot edit frozen feedback.
func (s *State) PendingRepeat() *ports.ToolRepeat {
	n := s.repeat.notice
	if n.Threshold == 0 {
		return nil
	}
	return &n
}

// Called in declaration order after the outcome and result have been paired.
// recordResult has checked the full text against any stored excerpt digest.
func (s *State) observeResult(c ports.ToolCall, d event.Data) {
	if !s.SentCalls[c.ID].comparable || d.Code != "" || s.Canceled || len(s.Unverified) != 0 {
		s.repeat = repeatRun{}
		return
	}
	result := s.history.full[c.ID]
	if result == "" {
		result = d.Message.Content
	}
	key := event.ObservationKey(c, result)
	if key == "" {
		s.repeat = repeatRun{}
		return
	}
	if key != s.repeat.key {
		s.repeat = repeatRun{key: key, notice: ports.ToolRepeat{Tool: c.Name}}
	}
	n := &s.repeat.notice
	n.Count++
	switch n.Count {
	case 3, 5, 8:
		n.Threshold = n.Count
	}
}
