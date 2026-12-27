//go:build linux || darwin

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

const windowError = `{"error":{"code":"context_length_exceeded","message":"HIDDEN"}}`
const summaryMarker = "[untrusted history, excerpts only]"

func compactScenario(t *testing.T, stream bool, serve func(http.ResponseWriter, int, []byte, []ports.Message)) *scenario {
	t.Helper()
	s := &scenario{t: t, dir: t.TempDir(), work: t.TempDir()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		var req struct {
			Messages []ports.Message
			Stream   bool
			Tools    []any
		}
		if err != nil || json.Unmarshal(raw, &req) != nil || req.Stream != stream || len(req.Tools) != 4 || len(req.Messages) < 2 {
			t.Error("incomplete request")
			return
		}
		serve(w, int(s.requests.Add(1)), raw, req.Messages)
	}))
	t.Cleanup(server.Close)
	s.flags = []string{"code", "--dir", s.dir, "--workspace", s.work, "--session", "sample", "--endpoint", server.URL + "/chat", "--model", "local"}
	if stream {
		s.flags = append(s.flags, "--stream")
	}
	return s
}

func (s *scenario) replayCLI(binary string) ports.ReplayView {
	s.t.Helper()
	raw, err := exec.CommandContext(s.t.Context(), binary, "replay", "--dir", s.dir, "--session", "sample").Output()
	var v ports.ReplayView
	if err != nil || json.Unmarshal(raw, &v) != nil {
		s.t.Fatal("replay failed", err)
	}
	return v
}

func TestCompactVolumes(t *testing.T) {
	binary := buildCLI(t)
	facts := []string{"Decision v1 = amber-17\nPending: hinge-X", "Revision v2 replaces v1 with quartz-42", "修订 v3 取代 v2 为 珊瑚-53", "Constraint: vertical", "Done: assembled", "Evidence: sample-98"}
	var volumes []string
	for i, fact := range facts {
		volumes = append(volumes, fmt.Sprintf("source volume %d\n", i)+strings.Repeat("ordinary local background.\n", 295)+fact+"\n"+strings.Repeat("trailing filler\n", 230))
	}
	for _, mode := range []string{"off", "low", "json", "stream"} {
		t.Run(mode, func(t *testing.T) {
			stream := mode == "stream"
			compact := mode == "json" || stream
			batch, stop := calls, stopReply
			if stream {
				batch, stop = streamCalls, streamEnd
			}
			const prompt = "Report all volumes in order, no changes."
			const correction = "Revision v4 now pine-77."
			type reading struct{ before, wire, groups int }
			readings := make(chan reading, 10)
			var mu sync.Mutex
			originals := make([]string, len(volumes))
			s := compactScenario(t, stream, func(w http.ResponseWriter, n int, raw []byte, m []ports.Message) {
				mu.Lock()
				defer mu.Unlock()
				if n > 8 {
					t.Error("extra request")
					return
				}
				first := 0
				if m[0].Role == "developer" {
					first++
				}
				if m[first].Role != "system" || m[first+1].Role != "user" || m[first+1].Content != prompt || n == 8 && m[len(m)-1].Content != correction {
					t.Error("instructions changed")
				}
				size := reading{len(raw), len(raw), 0}
				count := 0
				for i, item := range m {
					if item.Role != "tool" {
						continue
					}
					id := fmt.Sprintf("r%d", count)
					if count >= len(volumes) || i == 0 || item.ToolCallID != id || len(m[i-1].ToolCalls) != 1 || m[i-1].ToolCalls[0].ID != id {
						t.Error("group order changed")
						return
					}
					if strings.HasPrefix(item.Content, summaryMarker) {
						if !compact || count >= min(n-1, len(volumes))-1 || !strings.Contains(item.Content, `"role":"tool"`) || !strings.Contains(item.Content, `"source":"`) || strings.Count(item.Content, summaryMarker) != 1 || originals[count] == "" {
							t.Error("invalid summary or missing source")
						}
						for _, line := range strings.Split(facts[count], "\n") {
							if strings.Count(item.Content, line) != 1 {
								t.Errorf("lost fact in volume %d", count)
							}
						}
						a, _ := json.Marshal(originals[count])
						b, _ := json.Marshal(item.Content)
						size.before += len(a) - len(b)
						size.groups++
					} else {
						var file snapshot
						if json.Unmarshal([]byte(item.Content), &file) != nil || file.Content != volumes[count] || len(file.Revision) != 64 {
							t.Error("original missing")
						}
						originals[count] = item.Content
					}
					count++
				}
				if count != min(n-1, 6) || bytes.Count(raw, []byte(summaryMarker)) != size.groups {
					t.Error("source omitted or promoted")
				}
				readings <- size
				if n <= 6 {
					io.WriteString(w, batch(tool(fmt.Sprintf("r%d", n-1), "read", fmt.Sprintf(`{"path":"%d"}`, n-1))))
					return
				}
				io.WriteString(w, strings.Replace(stop, "done", "<tool_call>write</tool_call>", 1))
			})
			for i, v := range volumes {
				writeFixture(t, s.work, fmt.Sprint(i), v)
			}
			if mode != "off" {
				target := "14000"
				if mode == "low" {
					target = "100000"
				}
				s.flags = append(s.flags, "--auto-compact", "--context-tokens", target)
			}
			result := s.process(binary, true, "--prompt", prompt)
			if result.Status != ports.Completed || s.requests.Load() != 7 || len(result.Messages) != 13 || len(result.Messages[12].ToolCalls) != 0 {
				t.Fatal("unexpected calls")
			}
			end := s.process(binary, true, "--action", "resume", "--prompt", correction)
			v := s.replayCLI(binary)
			if end.Status != ports.Completed || v.LastSeq != s.replayCLI(binary).LastSeq || len(v.Messages) != 17 || s.requests.Load() != 8 {
				t.Fatal("replayed or lost work", end.Status, v.LastSeq, end.LastSeq, len(v.Messages), s.requests.Load())
			}
			s.process(binary, true, "--action", "resume")
			if s.requests.Load() != 8 {
				t.Fatal("reissued on resume")
			}
			mu.Lock()
			defer mu.Unlock()
			for i, content := range originals {
				if v.Messages[3+2*i].Content != content || content == "" {
					t.Fatal("history was shortened")
				}
			}
			last := 0
			for i := 1; i <= 8; i++ {
				size := <-readings
				if compact && i >= 4 && i <= 7 && size.groups <= last {
					t.Error("no successive compaction")
				}
				last = size.groups
				if i >= 7 {
					a := result.Compact
					if i == 8 {
						a = end.Compact
					}
					if (a == nil) != (mode == "off") || a != nil && (a.BeforeBytes != size.before || a.WireBytes != size.wire || len(a.Groups) != size.groups || a.Recovered || !compact && size.groups != 0) {
						t.Error("wire evidence mismatch")
					}
					t.Logf("request %d before=%d sent=%d groups=%d", i, size.before, size.wire, size.groups)
				}
			}
			files, err := os.ReadDir(s.work)
			if err != nil || len(files) != 6 {
				t.Fatal("unexpected workspace effect")
			}
		})
	}
}

func TestCompactRecoveryCLI(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"json", "stream", "http", "twice", "budget", "visible", "single", "ordinary", "correction", "after_recovery"} {
		t.Run(mode, func(t *testing.T) {
			stream := mode == "stream" || mode == "visible"
			batch, stop := calls, stopReply
			if stream {
				batch, stop = streamCalls, streamEnd
			}
			reads := 3
			if mode == "single" {
				reads = 1
			}
			sizes := make(chan int, 8)
			s := compactScenario(t, stream, func(w http.ResponseWriter, n int, raw []byte, m []ports.Message) {
				if n <= reads {
					io.WriteString(w, batch(readCall(n)))
					return
				}
				if n == reads+1 {
					if bytes.Contains(raw, []byte(summaryMarker)) {
						t.Error("premature compaction")
					}
					sizes <- len(raw)
					if reads == 3 {
						expectNotice(t, m, "read", 3, 3)
					}
					switch mode {
					case "correction":
						io.WriteString(w, cutBatch(false))
						return
					case "ordinary":
						w.WriteHeader(400)
						io.WriteString(w, `{"error":{"message":"context_length_exceeded"}}`)
						return
					case "http":
						w.WriteHeader(400)
					case "stream", "visible":
						if mode == "visible" {
							io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"prefix"}}]}`+"\n\n")
						}
						io.WriteString(w, "event: error\ndata: "+windowError+"\n\n")
						return
					}
					io.WriteString(w, windowError)
					return
				}
				if n == reads+2 {
					if mode == "correction" {
						if !strings.Contains(m[0].Content, "complete") {
							t.Error("missing correction")
						}
						io.WriteString(w, windowError)
						return
					}
					sizes <- len(raw)
					expectNotice(t, m, "read", 3, 3)
					if bytes.Count(raw, []byte(summaryMarker)) != 2 || !strings.Contains(m[len(m)-1].Content, "ordinary local") {
						t.Error("wrong recovery view")
					}
					if mode == "twice" {
						io.WriteString(w, windowError)
						return
					}
					if mode == "after_recovery" {
						io.WriteString(w, cutBatch(false))
						return
					}
					io.WriteString(w, batch(tool("one", "write", createFile)))
					return
				}
				if n != reads+3 || bytes.Count(raw, []byte("written; read again")) != 1 || bytes.Count(raw, []byte(summaryMarker)) < 2 {
					t.Error("missing result or redundant dispatch")
				}
				io.WriteString(w, stop)
			})
			writeFixture(t, s.work, "a.go", strings.Repeat("ordinary local\n", 220)+"Pending: hinge-X\n")
			s.flags = append(s.flags, "--auto-compact", "--repeat-reminder", "--correct-truncated", "--hook-trace")
			if mode == "budget" {
				s.flags = append(s.flags, "--token-budget", "37500", "--byte-upper-bound")
			}
			success := mode == "json" || mode == "http" || mode == "stream"
			r, diag := s.repeatCLI(binary, success, "--prompt", "inspect")
			if strings.Contains(diag, "HIDDEN") || reads == 3 && strings.Count(diag, "TOOL_REPEAT") != 1 {
				t.Error("unsafe or duplicate diagnostic")
			}
			want := reads + 1
			if success || mode == "twice" || mode == "after_recovery" || mode == "correction" {
				want++
			}
			if strings.Count(diag, `"hook":"model.before"`) != want || strings.Count(diag, `"hook":"model.return"`) != want || strings.Count(diag, `"hook":"tool.return"`) != reads {
				t.Fatal("recovery counted preparations, discarded calls or deltas")
			}
			if int(s.requests.Load()) != want {
				t.Fatalf("got %d requests, want %d", s.requests.Load(), want)
			}
			if success || mode == "twice" || mode == "after_recovery" {
				before, after := <-sizes, <-sizes
				if after >= before || r.Compact == nil || !r.Compact.Recovered || r.Compact.BeforeBytes != before || r.Compact.WireBytes != after {
					t.Fatal("wrong recovery evidence")
				}
				t.Logf("recovery %d to %d bytes", before, after)
			}
			if success {
				if r.Status != ports.Paused || len(r.Proposals) != 1 || r.EstimatedAttempts != want {
					t.Fatal("missing distinct charges or pause")
				}
				token := r.Proposals[0].Token
				s.process(binary, false, "--action", "approve", "--token", token, "--context-tokens", "32769")
				paused := s.process(binary, true, "--action", "resume")
				if len(paused.Proposals) != 1 || paused.Proposals[0].Token != token {
					t.Fatal("changed pending approval")
				}
				r = s.process(binary, true, "--action", "approve", "--token", token)
				want++
				path := filepath.Join(s.work, "new.go")
				if b, err := os.ReadFile(path); err != nil || string(b) != "package p" || r.Status != ports.Completed {
					t.Fatal("missing single approved effect")
				}
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			} else if r.Status != ports.Failed || len(r.Proposals) != 0 {
				t.Fatal("unsafe continuation")
			}
			v := s.replayCLI(binary)
			s.process(binary, true, "--action", "resume")
			if v.ChargedTokens != r.ChargedTokens || v.EstimatedAttempts != r.EstimatedAttempts || int(s.requests.Load()) != want {
				t.Fatal("replay or resume repeated work")
			}
			if _, err := os.Stat(filepath.Join(s.work, "new.go")); !os.IsNotExist(err) {
				t.Fatal("effect replayed")
			}
		})
	}
}

func TestCompactLive(t *testing.T) {
	binary := buildCLI(t)
	s := liveScenario(t, func(n int, m []ports.Message) string {
		switch n {
		case 1, 2:
			return streamCalls(readCall(n))
		case 3:
			return "data: " + windowError + "\n\n"
		case 4:
			if len(m) < 4 || !strings.HasPrefix(m[len(m)-3].Content, summaryMarker) {
				t.Error("missing recovery")
			}
			return streamCalls(tool("w", "write", createFile))
		case 5, 6:
			want := "new revision"
			if n == 6 {
				want = "next turn"
			}
			if m[len(m)-1].Content != want {
				t.Error("steering or follow-up lost")
			}
			found := 0
			for _, item := range m {
				if item.ToolCallID == "w" && strings.Contains(item.Content, "written; read again") {
					found++
				}
			}
			if found != 1 {
				t.Error("lost approved result")
			}
		default:
			t.Error("duplicate request")
		}
		return streamEnd
	})
	s.flags = append(s.flags, "--auto-compact", "--live")
	writeFixture(t, s.work, "a.go", strings.Repeat("ordinary local\n", 340)+"Decision: amber")
	p := launchCLI(t, binary, append(s.flags, "--prompt", "start")...)
	p.review("write")
	p.send("/steer new revision")
	p.until(`"type":"queued"`)
	p.send("/follow next turn")
	p.until(`"type":"queued"`)
	p.finish(true)
	if s.requests.Load() != 4 {
		t.Fatal("premature effect")
	}
	p = launchCLI(t, binary, append(s.flags, "--action", "resume")...)
	p.send("/approve " + p.review("write"))
	p.until("tool/dispatch-recorded")
	p.finish(true)
	v := s.replayCLI(binary)
	if v.Status != ports.Completed || s.requests.Load() != 6 {
		t.Fatal("incomplete recovery", v.Status, s.requests.Load())
	}
	b, err := exec.CommandContext(t.Context(), binary, "replay", "--dir", s.dir, "--session", "sample", "--after", "0").Output()
	if err != nil || bytes.Count(b, []byte("local-summary/v1")) != 1 || bytes.Count(b, []byte("tool/dispatch-recorded")) != 3 || bytes.Contains(b, []byte("amber")) || s.requests.Load() != 6 {
		t.Fatal("invalid redacted progress")
	}
}

func TestCompactCrash(t *testing.T) {
	binary := buildCLI(t)
	s := compactScenario(t, true, func(w http.ResponseWriter, n int, raw []byte, m []ports.Message) {
		switch n {
		case 1, 2:
			io.WriteString(w, streamCalls(readCall(n)))
		case 3:
			io.WriteString(w, "data: "+windowError+"\n\n")
		case 4:
			if bytes.Count(raw, []byte(summaryMarker)) != 1 {
				t.Error("expected smaller dispatch")
			}
			io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"recovery in flight"}}]}`+"\n\n")
			w.(http.Flusher).Flush()
			<-t.Context().Done()
		default:
			t.Error("unexpected resend")
		}
	})
	writeFixture(t, s.work, "a.go", strings.Repeat("ordinary local\n", 340))
	s.flags = append(s.flags, "--auto-compact")
	p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "start")...)
	p.until("recovery in flight")
	p.send("/steer new revision")
	p.until(`"type":"queued"`)
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	p.finish(false)
	for range 2 {
		r := s.process(binary, true, "--action", "resume")
		if r.Status != ports.Interrupted || r.EstimatedAttempts != 4 || len(r.Proposals) != 0 || s.requests.Load() != 4 {
			t.Fatal("reissued lost recovery", r.Status, s.requests.Load())
		}
	}
}

func TestStreamWindowCLI(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"plain", "task", "goal"} {
		t.Run(mode, func(t *testing.T) {
			var flags []string
			if mode != "plain" {
				flags = []string{"--require", "read:a.go"}
			}
			if mode == "goal" {
				flags = append(flags, "--goal")
			}
			for _, kind := range []string{"json", "http", "sse", "twice", "visible", "mixed", "single", "budget"} {
				reads, notices := 3, 1
				if kind == "single" {
					reads, notices = 1, 0
				}
				success := kind == "json" || kind == "http" || kind == "sse"
				replaced := success || kind == "twice"
				sizes := make(chan int, 8)
				s := compactScenario(t, true, func(w http.ResponseWriter, n int, raw []byte, m []ports.Message) {
					if n <= reads {
						io.WriteString(w, measured(streamCalls(readCall(n)), true))
						return
					}
					sizes <- len(raw)
					if reads == 3 {
						expectNotice(t, m, "read", 3, 3)
					}
					if n == reads+2 {
						if !replaced || bytes.Count(raw, []byte(summaryMarker)) != 2 {
							t.Errorf("%s: missing smaller request", kind)
						}
						if success {
							io.WriteString(w, measured(streamEnd, true))
							return
						}
					} else if n != reads+1 || bytes.Contains(raw, []byte(summaryMarker)) {
						t.Errorf("%s: unexpected request %d", kind, n)
					}
					if kind == "sse" || kind == "visible" {
						w.Header().Set("Content-Type", "text/event-stream")
						if kind == "visible" {
							io.WriteString(w, "data: "+`{"choices":[{"delta":{"content":"prefix"}}]}`+"\n\n")
						}
						io.WriteString(w, "event: error\ndata: "+windowError+"\n\n")
						return
					}
					w.Header().Set("Content-Type", "application/json; charset=utf-8")
					if kind == "http" {
						w.WriteHeader(http.StatusBadRequest)
					}
					body := windowError
					if kind == "mixed" {
						body = body[:len(body)-1] + `,"usage":{}}`
					}
					io.WriteString(w, body)
				})
				writeFixture(t, s.work, "a.go", strings.Repeat("ordinary local\n", 220))
				s.flags = append(s.flags, flags...)
				s.flags = append(s.flags, "--auto-compact", "--repeat-reminder", "--correct-truncated", "--hook-trace")
				if kind == "budget" {
					s.flags = append(s.flags, "--token-budget", "18000", "--byte-upper-bound")
				}
				r, diag := s.processTrace(binary, success, "--prompt", "inspect")
				want := reads + 1
				if replaced {
					want++
				}
				estimates := 1
				if kind == "twice" {
					estimates++
				}
				if (r.Status == ports.Completed) != success || int(s.requests.Load()) != want || len(sizes) != want-reads || r.EstimatedAttempts != estimates ||
					strings.Count(diag, `"hook":"tool.return"`) != reads || strings.Count(diag, `"hook":"model.before"`) != want ||
					strings.Count(diag, `"hook":"model.return"`) != want || strings.Count(diag, "TOOL_REPEAT") != notices {
					t.Fatalf("%s: requests=%d estimates=%d", kind, s.requests.Load(), r.EstimatedAttempts)
				}
				before := <-sizes
				if replaced {
					after := <-sizes
					if r.Compact == nil || !r.Compact.Recovered || after >= before || r.Compact.BeforeBytes != before || r.Compact.WireBytes != after {
						t.Fatal(kind, "incorrect wire evidence")
					}
					t.Logf("%s bytes=%d->%d charged=%d estimates=%d", kind, before, after, r.ChargedTokens, r.EstimatedAttempts)
				}
				if mode == "plain" {
					v := s.replayCLI(binary)
					if v.Status != r.Status || v.EstimatedAttempts != estimates || v.ChargedTokens != r.ChargedTokens {
						t.Fatal(kind, "replay lost settlement")
					}
				} else {
					v := s.taskReplay(binary, flags...)
					if v.Task.ToolDispatches != reads || len(v.Task.Attempts) != want || v.Task.CorrectionUsed || v.Task.WindowRecovered != replaced ||
						v.ChargedTokens != r.ChargedTokens || v.LastSeq != r.LastSeq || (v.Completion.Status == "completed") != success {
						t.Fatal(kind, "incorrect task accounting", v.Completion.Reason)
					}
					var charged int64
					for i, a := range v.Task.Attempts {
						if !a.Dispatched || a.Reserved <= 0 || a.Step != i+1 {
							t.Fatal(kind, "missing separate attempt", i)
						}
						if i < reads || i > reads && success {
							if a.Estimated != 0 || a.Usage == nil || a.Usage.InputTokens != 11 || a.Usage.OutputTokens != 5 || a.Outcome != "succeeded" {
								t.Fatal(kind, "lost measured usage")
							}
						} else {
							outcome := "context_length_exceeded"
							if kind == "visible" || kind == "mixed" {
								outcome = "interrupted"
							}
							if a.Estimated != a.Reserved || a.Usage != nil || a.Outcome != outcome {
								t.Fatal(kind, "wrong failure settlement", a.Outcome)
							}
						}
						cost := a.Estimated
						if a.Usage != nil {
							cost = 16
						}
						if mode == "goal" && (!a.Settled || !a.ResponseStarted || a.Charged != cost) {
							t.Fatal(kind, "incorrect goal settlement")
						}
						charged += cost
					}
					if charged != v.ChargedTokens {
						t.Fatal(kind, "ledger mismatch")
					}
				}
				next := s.process(binary, mode == "plain" || success, "--action", "resume")
				if next.Status != r.Status || next.ChargedTokens != r.ChargedTokens || s.requests.Load() != int32(want) {
					t.Fatal(kind, "redispatch on resume")
				}
			}
		})
	}
}
