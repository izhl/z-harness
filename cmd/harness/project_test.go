//go:build linux || darwin

package main

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

func TestRepairProject(t *testing.T) {
	const src = `//go:build darwin
package arithmetic
import "fmt"
func init(){fmt.Println("loaded")}
func Twice(n int) int { return n }
`
	files := project{"math.go": {Revision: "old", Content: src}, "math_test.go": {Revision: "old", Content: fixtureTests}}
	for _, change := range [][3]string{
		{"math_test.go", "!=6", "!=3"},
		{"MATH_TEST.GO", "!=6", "!=3"},
		{"math.go", "darwin", "linux"},
		{"math.go", "fmt", "os"},
		{"math.go", "loaded", "changed"},
		{"math.go", "n int", "n uint"},
		{"math.go", "return n", "return n"},
		{"math.go", "return n", "return n }\nfunc Other() {"},
		{"math.go", "return n", "\n//go:noinline\nreturn n"},
	} {
		if _, err := files.edit(arguments{Path: change[0], Revision: "old", Old: change[1], New: change[2]}); err == nil {
			t.Fatal("changed scope", change)
		}
	}
	if _, err := files.edit(arguments{Path: "math.go", Revision: "old", Old: "return n", New: "return 2*n"}); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "darwin" {
		s := repairScenario(t, func(int, string, []string) string { return stopReply })
		writeFixture(t, s.work, "extra.go", `package arithmetic; import "example.org/external"`)
		if _, err := s.invoke(t.Context(), "--prompt", "repair"); err == nil {
			t.Fatal("third-party dependency allowed")
		}
		writeFixture(t, s.work, "extra.go", "package arithmetic")
		writeFixture(t, s.work, "go.mod", "module example.org/other")
		if _, err := s.invoke(t.Context(), "--prompt", "repair"); err == nil || s.requests.Load() != 0 {
			t.Fatal("module override allowed")
		}
	}
}

func TestRepairHistory(t *testing.T) {
	rev := strings.Repeat("a", 64)
	messages := []ports.Message{{Role: "user", Content: revisionPrefix + rev + "\nrepair"}}
	appendPair := func(name, args string, body any) {
		b, _ := json.Marshal(body)
		messages = append(messages, ports.Message{Role: "assistant", ToolCalls: []ports.ToolCall{{ID: "id", Name: name, Arguments: json.RawMessage(args)}}}, ports.Message{Role: "tool", ToolCallID: "id", Content: string(b)})
	}
	appendPair("go_test", "{}", suiteResult{Status: "passed", Revision: rev})
	if repairProgress(messages).phase != "unverified" {
		t.Fatal("accepted zero tests")
	}
	messages = messages[:1]
	appendPair("go_test", "{}", suiteResult{Status: "failed", Exit: 1, Revision: rev, Failures: []string{"TestPositive"}})
	appendPair("read", `{"path":"math.go"}`, snapshot{Revision: rev, Content: fixtureSource})
	appendPair("edit", `{}`, map[string]string{"project": rev})
	if repairProgress(messages).phase != "no_progress" {
		t.Fatal("repeated a tested revision")
	}
	messages[len(messages)-1].Content = fmt.Sprintf(`{"project":%q}`, strings.Repeat("b", 64))
	if repairProgress(messages).phase != "go_test" {
		t.Fatal("edit did not require rerun")
	}
	messages = append(messages, ports.Message{Role: "assistant", Content: "success"})
	if repairProgress(messages).phase != "early_stop" {
		t.Fatal("accepted claimed success")
	}
	messages = messages[:3]
	messages[2].ToolCallID = "unrelated"
	if repairProgress(messages).phase != "unverified" {
		t.Fatal("mismatched result")
	}
}

func TestGoTestDiagnostics(t *testing.T) {
	var stream strings.Builder
	for _, e := range []struct{ action, name, line string }{
		{"start", "", ""}, {"run", "TestMismatch", ""}, {"output", "TestMismatch", "    token=private"},
		{"output", "TestMismatch", "    /outside/fixture.go"}, {"output", "TestMismatch", "    " + strings.Repeat("bad ✗ ", 600)},
		{"fail", "TestMismatch", ""}, {"fail", "", ""},
	} {
		fmt.Fprintf(&stream, "{\"Package\":%q,\"Action\":%q,\"Test\":%q,\"Output\":%q}\n", testPackage, e.action, e.name, e.line)
	}
	r := parseSuite([]byte(stream.String()), 1)
	if r.Status != "failed" || !r.Truncated || !utf8.ValidString(r.Diagnostic) || len(r.Diagnostic) > 2048 || strings.Count(r.Diagnostic, "[redacted]") != 2 || strings.Contains(r.Diagnostic, "private") {
		t.Fatal(r)
	}
}
