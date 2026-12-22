package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

type audit28Count struct {
	review26BeforeStart
	n     int
	reads *[]string
}

func (a audit28Count) CountInputTokens(_ context.Context, b json.RawMessage) (int, error) {
	*a.reads = append(*a.reads, event.Hash(b))
	if a.n < 0 {
		return 0, errors.New("local counter unavailable")
	}
	return a.n, nil
}
func auditMeterCrash28(t *testing.T, cfg *api.Options, steering bool, n int, reads *[]string) (api.Runtime, *contextModel) {
	t.Helper()
	dir := os.Getenv("Z_HARNESS_CRASH_DIR")
	child := dir != ""
	if !child {
		dir = t.TempDir()
		cmd := exec.Command(os.Args[0], "-test.run=^"+strings.ReplaceAll(t.Name(), "/", "$/^")+"$")
		cmd.Env = append(os.Environ(), "Z_HARNESS_CRASH_DIR="+dir)
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 77 {
			t.Fatal(string(out), err)
		}
	}
	cfg.DataDir = filepath.Join(dir, "data")
	cfg.KeyDir = filepath.Join(dir, "keys")
	cfg.RetryUnknown = true
	cfg.Offline = false
	cfg.MaxTokens = 8
	cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
	if cfg.Failover != nil && !cfg.FailoverWindow.Enabled() {
		cfg.FailoverWindow = cfg.Window
	}
	var h api.AgentHandle
	m := review26BeforeStart{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }}}
	if child {
		m.stop = func() {
			if steering {
				r, e := h.Inject(t.Context(), "steer", ports.InboxEntry{Text: "steer", Mode: ports.Steering})
				if e != nil {
					panic(e)
				}
				if r.Ack != "accepted" {
					panic("no ack")
				}
			}
			os.Exit(77)
		}
	}
	if child {
		n = 20
	}
	cfg.Model = audit28Count{m, n, reads}
	rt := runtimeFor(t, *cfg)
	if child {
		h = create(t, rt)
		r, e := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "ask"})
		t.Fatal(r, e)
	}
	return rt, m.contextModel
}

func TestAudit28Meter(t *testing.T) {
	for _, which := range []struct {
		id    string
		n     int
		steer bool
	}{
		{"same_control", 20, true}, {"drift_no_steer", 21, false}, {"drift_steer", 21, true}, {"lost_no_steer", -1, false}, {"lost_steer", -1, true},
	} {
		t.Run(which.id, func(t *testing.T) {
			cfg := options(t)
			var reads []string
			rt, m := auditMeterCrash28(t, &cfg, which.steer, which.n, &reads)
			ctx := t.Context()
			before := replay(t, rt)
			old := before.Context.Evidence
			if old == nil || old.InputTokens != 20 || old.Method != ports.TokensExact {
				t.Fatalf("before=%+v", old)
			}
			h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			after := replay(t, rt)
			rec := budgetEvents(t, h, after.LastSeq)
			if len(reads) == 0 || old.WireHash != reads[0] {
				t.Fatalf("changed wire or no counter read: %+v %v", old, reads)
			}
			t.Logf("before=exact/%d wire=%d bytes; after=%d (negative means counter unavailable); same_wire=%t", old.InputTokens, old.WireBytes, which.n, old.WireHash == reads[0])
			for _, d := range rec["request/failed"] {
				t.Logf("request/failed.reason=%s basis=%q preflight=%+v", d.Reason, d.Basis, d.Preflight)
			}
			for _, d := range rec["request/attempt-ended"] {
				t.Logf("request/attempt-ended.reason=%s retry=%t", d.Reason, d.Retry)
			}
			for _, d := range rec["policy/decision-recorded"] {
				t.Logf("policy=%s", d.Result)
			}
			t.Logf("status=%s after_resume_sends=%d dispatches=%d settled=%d first_charge=%d inbox=%d", after.Status, len(m.requests), len(rec["request/dispatched"]), len(rec["budget/settled"]), rec["budget/settled"][0].Tokens, len(after.Inbox))
			if which.n == 20 && (len(rec["request/attempt-ended"]) < 2 || rec["request/attempt-ended"][0].Reason != "outcome_unknown" || !rec["request/attempt-ended"][0].Retry) {
				t.Fatal("stable meter: original outcome or retry lost")
			}
			if which.n != 20 && (len(m.requests) != 0 || (which.steer && len(after.Inbox) != 1) || len(rec["request/failed"]) != 1 || rec["request/failed"][0].Basis != "outcome_unknown" || rec["request/attempt-ended"][0].Reason != "outcome_unknown") {
				t.Fatal("meter drift: terminal refusal or original attempt basis missing")
			}
		})
	}
}
