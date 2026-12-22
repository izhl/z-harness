//go:build linux || darwin

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestGoTestIsolation(t *testing.T) {
	if runtime.GOOS != "darwin" {
		if _, err := executorID(); err == nil {
			t.Fatal("unsupported executor enabled")
		}
		return
	}
	if _, err := executorID(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TEST_PARENT_MARKER", "private")
	file := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(file, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	source := fmt.Sprintf(`package sample
import ("net"; "os"; "testing")
func TestSandbox(t *testing.T) {
 if os.Getenv("TEST_PARENT_MARKER")!="" || os.Getenv("GOPROXY")!="off" { t.Fatal("environment") }
 if _,err:=os.ReadFile(%[1]q);err==nil {t.Fatal("read")}
 if err:=os.WriteFile(%[1]q,nil,0600);err==nil {t.Fatal("write")}
 if err:=os.WriteFile("local",nil,0600);err!=nil {t.Fatal(err)}
 if l,err:=net.Listen("tcp","127.0.0.1:0");err==nil { l.Close(); t.Fatal("network") }
}`, file)
	for _, row := range []struct{ src, want string }{
		{source, "passed"},
		{"package sample", "no_tests"},
		{`package sample; import "testing"; func TestAbsent(t *testing.T){ t.Skip() }`, "skipped"},
		{`package sample; import ("strings";"testing");func TestFlood(t *testing.T){ t.Log(strings.Repeat("x",160000)) }`, "output_limit"},
		{"package sample; func Broken() { missing() }", "tool_error"},
		{source, "timeout"}, {source, "canceled"},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		limit := testTimeout
		if row.want == "timeout" {
			limit = 50 * time.Millisecond
		}
		if row.want == "canceled" {
			time.AfterFunc(50*time.Millisecond, cancel)
		}
		r := runSuite(ctx, project{"sample_test.go": {Content: row.src}}, limit)
		cancel()
		if r.Status != row.want {
			t.Errorf("want %s, got %+v", row.want, r)
		}
	}
}

func TestGoTestEvidence(t *testing.T) {
	for _, row := range []struct {
		events string
		exit   int
		want   string
	}{
		{"", 0, "tool_error"},
		{"start run:A pass:A pass", 0, "passed"},
		{"start pass", 0, "no_tests"},
		{"start run:A pass:A pass", 1, "tool_error"},
		{"start run:A pass", 0, "tool_error"},
		{"start run:A fail:A fail", 1, "failed"},
		{"start run:A pass:A pass pass", 0, "tool_error"},
		{"start pass:A pass", 0, "tool_error"},
	} {
		var data strings.Builder
		for _, s := range strings.Fields(row.events) {
			action, name, _ := strings.Cut(s, ":")
			fmt.Fprintf(&data, "{\"Package\":%q,\"Action\":%q,\"Test\":%q}\n", testPackage, action, name)
		}
		r := parseSuite([]byte(data.String()), row.exit)
		if r.Status != row.want {
			t.Errorf("%q: %+v", row.events, r)
		}
	}
}
