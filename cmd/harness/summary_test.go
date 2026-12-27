//go:build linux || darwin

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestSummaryEvidence(t *testing.T) {
	binary := buildCLI(t)
	source := strings.Repeat("old line\n", 300) + "Pending: hinge\n" + strings.Repeat("tail\n", 400)
	s := compactScenario(t, false, func(w http.ResponseWriter, n int, _ []byte, m []ports.Message) {
		switch n {
		case 1, 2:
			io.WriteString(w, calls(readCall(n)))
			return
		case 3, 4:
			var results []string
			for _, msg := range m {
				if msg.Role == "tool" {
					results = append(results, msg.Content)
				}
			}
			if len(results) != 2 {
				t.Error("missing reads")
				return
			}
			var recent snapshot
			if json.Unmarshal([]byte(results[1]), &recent) != nil || recent.Content != source || len(recent.Revision) != 64 ||
				!strings.HasPrefix(results[0], summaryMarker) || !strings.Contains(results[0], `"reported_revision":"`+recent.Revision+`"`) ||
				!strings.Contains(results[0], "Pending: hinge") {
				t.Error("lost revision or line boundaries")
			}
		default:
			t.Error("unexpected request")
		}
		io.WriteString(w, stopReply)
	})
	writeFixture(t, s.work, "a.go", source)
	flags := []string{"--require", "read:a.go", "--require", "read:hinge"}
	s.flags = append(s.flags, "--auto-compact", "--context-tokens", "1100")
	s.flags = append(s.flags, flags...)
	r := s.process(binary, false, "--prompt", "inspect")
	v := s.taskReplay(binary, flags...)
	if r.Compact == nil || r.Compact.Policy != "local-summary/v2" || len(r.Compact.Groups) != 1 || r.Completion == nil || r.Completion.Reason != "no_progress" ||
		len(v.Completion.Missing) != 1 || v.Completion.Missing[0].Number != 2 || v.Task.ToolResults != 2 || s.requests.Load() != 4 {
		t.Fatal("excerpt used as evidence")
	}
	var raw int
	for _, m := range v.Messages {
		if m.Role == "tool" {
			var old snapshot
			if json.Unmarshal([]byte(m.Content), &old) != nil || old.Content != source {
				t.Fatal("shortened history")
			}
			raw++
		}
	}
	if raw != 2 {
		t.Fatal("incomplete history")
	}
}
