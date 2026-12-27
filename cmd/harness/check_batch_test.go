//go:build linux || darwin

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func TestTaskCheckBatch(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"task", "goal", "valid", "unchecked"} {
		for _, first := range []string{"check", "edit"} {
			t.Run(mode+"/"+first, func(t *testing.T) {
				flags := []string{"--require", "read:alpha"}
				switch mode {
				case "goal":
					flags = append(flags, "--goal")
				case "valid":
					flags = []string{"--require", "read:note.go"}
				case "unchecked":
					flags = nil
				}
				gate := make(chan struct{})
				s := compactScenario(t, true, func(w http.ResponseWriter, n int, _ []byte, m []ports.Message) {
					switch n {
					case 1:
						path := "alpha"
						if mode == "valid" {
							path = "note.go"
						}
						io.WriteString(w, streamCalls(tool("old", "read", fmt.Sprintf(`{"path":%q}`, path))))
					case 2:
						if mode == "goal" {
							io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"prefix"}}]}`+"\n\n")
							w.(http.Flusher).Flush()
							select {
							case <-gate:
							case <-time.After(15 * time.Second):
								t.Error("missing follow-up")
								return
							}
						}
						io.WriteString(w, streamEnd)
					case 3:
						reads := []string{tool("note", "read", `{"path":"note.go"}`)}
						if mode == "valid" {
							reads = append(reads, tool("fresh", "read", `{"path":"alpha"}`))
						}
						io.WriteString(w, streamCalls(reads...))
					case 4:
						var alpha, note snapshot
						for _, msg := range m {
							if msg.Role != "tool" {
								continue
							}
							target := &alpha
							if msg.ToolCallID == "note" {
								target = &note
							}
							if !exactResult(msg.Content, target) {
								t.Error("missing snapshot")
								return
							}
						}
						if alpha.Content != "initial" || note.Content != "package note\n" {
							t.Error("wrong inputs")
							return
						}
						check := tool("fmt", "check", fmt.Sprintf(`{"path":"note.go","revision":%q}`, note.Revision))
						edit := tool("change", "edit", fmt.Sprintf(`{"path":"alpha","revision":%q,"old":"initial","new":"changed"}`, alpha.Revision))
						if first == "edit" {
							check, edit = edit, check
						}
						io.WriteString(w, streamCalls(check, edit))
					case 5:
						var checked, changed bool
						for _, msg := range m[len(m)-2:] {
							if msg.Role == "tool" && msg.ToolCallID == "fmt" {
								checked = strings.HasPrefix(msg.Content, "gofmt -d exit 0\n")
							}
							if msg.Role == "tool" && msg.ToolCallID == "change" {
								changed = true
							}
						}
						if !checked || !changed {
							t.Error("missing protected result")
						}
						io.WriteString(w, streamEnd)
					default:
						t.Error("unexpected request")
					}
				})
				writeFixture(t, s.work, "alpha", "initial")
				writeFixture(t, s.work, "note.go", "package note\n")
				s.flags = append(s.flags, flags...)
				valid := mode == "valid" || mode == "unchecked"
				var r codeReport
				if mode == "goal" {
					p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "inspect")...)
					p.until("prefix")
					p.send("/follow next")
					p.until(`"type":"queued"`)
					close(gate)
					p.finish(false)
					if json.Unmarshal(p.out.Bytes(), &r) != nil {
						t.Fatal("missing live report")
					}
				} else {
					s.process(binary, true, "--prompt", "inspect")
					r = s.process(binary, valid, "--action", "resume", "--prompt", "next")
				}
				path := filepath.Join(s.work, "alpha")
				expect := func(content string, requests int32) {
					t.Helper()
					if b, err := os.ReadFile(path); err != nil || string(b) != content || s.requests.Load() != requests {
						t.Fatal("unexpected write or model request", s.requests.Load())
					}
				}
				expect("initial", 4)
				if valid {
					if len(r.Proposals) != 2 || r.Proposals[0].Tool != first || r.Proposals[1].Tool == first {
						t.Fatal("missing individual approvals")
					}
					for i, p := range r.Proposals {
						if p.Blocked != "" || p.Token == "" {
							t.Fatal("valid proposal blocked")
						}
						r = s.process(binary, true, "--action", "approve", "--token", p.Token)
						if i == 0 {
							expect("initial", 4)
							if len(r.Proposals) != 2 || r.Proposals[0].Decision != "approved" || r.Proposals[1].Decision != "" {
								t.Fatal("partial group ran")
							}
						}
					}
					expect("changed", 5)
					if r.Status != ports.Completed || mode == "valid" && (r.Completion.Status != "completed" || r.Task.ToolDispatches != 4) {
						t.Fatal("valid group failed")
					}
					return
				}
				v := s.taskReplay(binary, flags...)
				if v.Pending != nil || len(r.Proposals) != 0 || v.Status != ports.Failed || v.Task.Failure != readBeforeWrite || r.Completion.Reason != readBeforeWrite ||
					v.Task.ToolDispatches != 1 || v.Task.ToolResults != 3 || v.LastSeq != r.LastSeq || len(v.Inbox) != 0 || !reflect.DeepEqual(v, s.taskReplay(binary, flags...)) {
					t.Fatal("blocked group left an approval or ran", v.Status, v.Task.Failure, v.Task.ToolDispatches, v.Task.ToolResults)
				}
				for _, msg := range v.Messages[len(v.Messages)-2:] {
					if msg.Role != "tool" || msg.Content != "denied" {
						t.Fatal("missing denial")
					}
				}
				s.process(binary, false, "--action", "resume")
				expect("initial", 4)
			})
		}
	}
}
