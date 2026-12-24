package event

import (
	"fmt"
	"strings"

	"github.com/izhl/z-harness/api/ports"
)

// TaskConfig marks a checked session even before its first turn.
type TaskConfig struct {
	ID       string `json:"id"`
	Steps    int    `json:"steps"`
	Duration int64  `json:"duration_ns"`
}

// TaskInput is reconstructed on replay. Never include tool data or reasons.
func TaskInput(missing []ports.TaskItem) ports.InboxEntry {
	var text strings.Builder
	text.WriteString("Outstanding requirements:")
	for _, item := range missing {
		fmt.Fprintf(&text, " #%d (%s)", item.Number, item.Kind)
	}
	text.WriteString(". Use structured tools for the missing work or explain the blocker.")
	return ports.InboxEntry{Mode: ports.FollowUp, Text: text.String()}
}

// ValidAssessment keeps feedback and diagnostics bounded and unambiguous.
func ValidAssessment(a ports.TaskAssessment) bool {
	valid := func(s string) bool {
		if len(s) == 0 || len(s) > 48 {
			return false
		}
		for _, c := range s {
			if (c < 'a' || c > 'z') && c != '_' {
				return false
			}
		}
		return true
	}
	last := 0
	for _, it := range a.Missing {
		if it.Number <= last || it.Number > 16 || !valid(it.Kind) {
			return false
		}
		last = it.Number
	}
	return a.Blocked == "" || valid(a.Blocked)
}
