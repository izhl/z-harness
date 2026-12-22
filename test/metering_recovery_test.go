package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// 在 B8 已结算、下一次预留尚未发生的计量回调中直接退出。
type retryMeter struct {
	*contextModel
	reads, drift       int
	changedWire, crash bool
}

func (m *retryMeter) Prepare(ctx context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	p, err := m.contextModel.Prepare(ctx, r)
	if m.changedWire && m.reads > 0 {
		p = append(p, ' ')
	}
	return p, err
}

func (m *retryMeter) CountInputTokens(context.Context, json.RawMessage) (int, error) {
	m.reads++
	if m.reads == 3 && m.crash {
		os.Exit(78)
	}
	if m.reads == m.drift {
		return 21, nil
	}
	return 20, nil
}

func retryFixture() *retryMeter {
	return &retryMeter{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) {
		return ports.ModelResponse{}, ports.ErrModelTransport
	}}}
}

func TestMeteringRecoveryB8(t *testing.T) {
	cfg := withFork(t)
	m := retryFixture()
	dir := os.Getenv("Z_HARNESS_RETRY_DIR")
	m.crash = dir != ""
	if !m.crash {
		dir = t.TempDir()
		cmd := exec.Command(os.Args[0], "-test.run=^TestMeteringRecoveryB8$")
		cmd.Env = append(os.Environ(), "Z_HARNESS_RETRY_DIR="+dir)
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		if !errors.As(err, &ee) || ee.ExitCode() != 78 {
			t.Fatal(string(out), err)
		}
		m.drift = 1
	}
	cfg.DataDir, cfg.KeyDir = filepath.Join(dir, "data"), filepath.Join(dir, "keys")
	cfg.Offline, cfg.Model, cfg.MaxTokens, cfg.RetryDelay = false, m, 8, time.Millisecond
	cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
	rt := runtimeFor(t, cfg)
	if m.crash {
		r, err := create(t, rt).Inject(t.Context(), "first", ports.InboxEntry{Text: "ask"})
		t.Fatal(r, err)
	}
	checkMeteringRecovery(t, cfg, rt, m.contextModel, "transport", true)
	if m.reads != 2 {
		t.Fatal("extra measurement after B8", m.reads)
	}
}

func TestMeteringRecoveryFork(t *testing.T) {
	cfg := withFork(t)
	var reads []string
	rt, m := auditMeterCrash28(t, &cfg, true, -1, &reads)
	checkMeteringRecovery(t, cfg, rt, m, "outcome_unknown", false)
	if len(reads) != 2 {
		t.Fatal("replay or duplicate invoked counter", reads)
	}
}

// 接管时的第一次试算成功，B8 落盘后立即漂移，仍应以恢复批闭合。
func TestMeteringRecoveryAfterPreview(t *testing.T) {
	cfg := withFork(t)
	var reads []string
	rt, _ := auditMeterCrash28(t, &cfg, true, 20, &reads)
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	m := retryFixture()
	m.drift = 2
	cfg.Model = m
	checkMeteringRecovery(t, cfg, runtimeFor(t, cfg), m.contextModel, "outcome_unknown", true)
}

func checkMeteringRecovery(t *testing.T, cfg api.Options, rt api.Runtime, m *contextModel, basis string, retry bool) {
	t.Helper()
	ctx := t.Context()
	before := replay(t, rt)
	if before.Status != ports.Running || (before.ChargedTokens == 28) != (basis == "transport") {
		t.Fatal(before)
	}
	if _, err := rt.SubmitControl(ctx, forkCommand("open", before.LastSeq)); !errors.Is(err, ports.ErrInvalidCursor) {
		t.Fatal(err)
	}
	var closed ports.ReplayView
	for i := range 2 {
		if i > 0 {
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			store, err := jsonl.New(cfg.DataDir, cfg.KeyDir)
			if err != nil {
				t.Fatal(err)
			}
			rejectBrokenFailure(t, store, "recovery/turn-closed", nil)
			rejectBrokenFailure(t, store, "recovery/turn-closed", func(d *event.Data) { d.Reason = "interrupted" })
			rejectBrokenFailure(t, store, "recovery/turn-closed", func(d *event.Data) { d.RecoveryToken = event.Hash(nil) })
			rejectBrokenFailure(t, store, "request/failed", nil)
			rt = runtimeFor(t, cfg)
		}
		h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
		if err != nil {
			t.Fatal(err)
		}
		v := replay(t, rt)
		if v.Status != ports.Interrupted || v.EstimatedAttempts != 1 || v.ChargedTokens != 28 ||
			!reflect.DeepEqual(v.Inbox, before.Inbox) || !reflect.DeepEqual(v.Messages, before.Messages) ||
			!reflect.DeepEqual(v.Context.Evidence, before.Context.Evidence) {
			t.Fatal(v)
		}
		if i == 0 {
			closed = v
		}
		receipt, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "ask"})
		if err != nil || receipt.Status != ports.Interrupted || receipt != closed.Receipts["first"] || len(m.requests) != 0 {
			t.Fatal(err, receipt, m.requests)
		}
		log := budgetEvents(t, h, v.LastSeq)
		for _, k := range []string{"budget/reserved", "request/dispatched", "request/usage-recorded", "budget/settled", "request/attempt-ended", "request/failed", "step/ended", "recovery/turn-closed", "turn/ended", "command/executed"} {
			if len(log[k]) != 1 {
				t.Fatal(k, log[k])
			}
		}
		for _, d := range log["policy/decision-recorded"] {
			if d.Result == "resume_next_step" {
				t.Fatal(d)
			}
		}
		d, old := log["request/failed"][0], log["request/attempt-ended"][0]
		if d.Reason != "metering_conflict" || d.Code != "metering/v1" || d.Basis != basis || old.Reason != basis ||
			d.Attempt != old.Attempt || old.Retry != retry || d.Route != "primary" || d.Window == nil ||
			d.Metering == nil || d.Metering.Frozen != *before.Context.Evidence || !d.ValidRejection() ||
			d.Window.WireHash != v.Context.Evidence.WireHash || d.Window.Method == ports.TokensExact && d.Window.InputTokens != 21 ||
			d.Digest == "" || d.Digest != d.RejectionDigest() || d.RecoveryToken == "" || len(d.Wire) != 0 || d.Logical != nil {
			t.Fatal(d, old)
		}
	}
	m.respond = func(int, ports.ModelRequest) (ports.ModelResponse, error) { return contextDone(), nil }
	c := forkCommand("child", closed.LastSeq)
	parent := closed
	for _, id := range []ports.CommandID{"child", "grandchild"} {
		c.ID = id
		r := submit(t, rt, c)
		seed, err := rt.Replay(ctx, session.TenantID, r.ChildSessionID)
		if err != nil || !reflect.DeepEqual(seed.Messages, parent.Messages) || len(seed.Inbox) != 0 || seed.ChargedTokens != 0 || seed.Status != ports.Ready || submit(t, rt, c) != r {
			t.Fatal(seed, err)
		}
		if id == "child" {
			h, err := rt.Resume(ctx, session.TenantID, r.ChildSessionID)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = h.Inject(ctx, "child-work", ports.InboxEntry{Text: "branch"}); err != nil {
				t.Fatal(err)
			}
			parent, err = rt.Replay(ctx, session.TenantID, r.ChildSessionID)
			if err != nil || parent.ChargedTokens == 0 || replay(t, rt).ChargedTokens != 28 || len(m.requests) != 1 {
				t.Fatal(parent, err)
			}
			c.SessionID, c.ThroughSeq = r.ChildSessionID, parent.LastSeq
		}
	}
}

func TestMeteringPriority(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		drift        int
	}{
		{"before_b8", "metering_conflict", 2},
		{"after_b8", "metering_conflict", 3},
		{"changed_wire", "metering_conflict", 0},
		{"budget_first", "budget_exceeded", 2},
		{"window_first", "context_length_exceeded", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, _ := approvalConfig(t)
			m := retryFixture()
			m.drift, m.changedWire = tc.drift, tc.name == "changed_wire"
			cfg.Model, cfg.MaxTokens, cfg.RetryDelay = m, 8, time.Millisecond
			cfg.Window = ports.Window{Tokens: 4096}
			switch tc.name {
			case "budget_first":
				cfg.TokenBudget = 56
			case "window_first":
				cfg.Window.Tokens = 28
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			r, err := h.Inject(t.Context(), "test", ports.InboxEntry{Text: "ask"})
			v := replay(t, rt)
			if err == nil || r.Status != ports.Failed || v.ChargedTokens != 28 || len(m.requests) != 1 {
				t.Fatal(r, err, v)
			}
			log := budgetEvents(t, h, v.LastSeq)
			old, failed := log["request/attempt-ended"], log["request/failed"]
			if len(old) != 1 || len(failed) != 1 || failed[0].Reason != tc.reason || failed[0].Basis != "transport" || old[0].Reason != "transport" || old[0].Retry != (tc.drift == 3) || failed[0].Attempt != old[0].Attempt || failed[0].Digest != failed[0].RejectionDigest() || log["turn/ended"][0].Reason != event.TurnReason(tc.reason) {
				t.Fatal(failed, old)
			}
			if tc.reason == "metering_conflict" {
				want := []string{"input_tokens", "fingerprint"}
				if m.changedWire {
					want = []string{"wire_bytes", "wire_hash", "fingerprint"}
				}
				if d := failed[0]; d.Metering == nil || !reflect.DeepEqual(d.Metering.Conflicts, want) {
					t.Fatal(d)
				}
				checkConflictProof(t, cfg.Log)
			}
		})
	}
}

func checkConflictProof(t *testing.T, log ports.SessionLog) {
	t.Helper()
	for _, tc := range []struct {
		name   string
		change func(*event.Data)
	}{
		{"basis", func(d *event.Data) { d.Basis = "unavailable" }},
		{"attempt", func(d *event.Data) { d.Attempt = "wrong" }},
		{"command", func(d *event.Data) { d.Command = "wrong" }},
		{"route", func(d *event.Data) { d.Route = "fallback" }},
		{"fingerprint", func(d *event.Data) { d.Window.Fingerprint = event.Hash(nil) }},
		{"frozen", func(d *event.Data) { d.Metering.Frozen.InputTokens++ }},
		{"conflicts", func(d *event.Data) { d.Metering.Conflicts = nil }},
		{"version", func(d *event.Data) { d.Code = event.PreflightVersion }},
		{"budget", func(d *event.Data) { d.Budget.SessionLeft++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rejectBrokenFailure(t, log, "request/failed", func(d *event.Data) {
				tc.change(d)
				d.Digest = d.RejectionDigest()
			})
		})
	}
}
