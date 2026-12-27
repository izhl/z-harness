//go:build linux || darwin

package main

import (
	"context"
	"encoding/json"
	"os/exec"
	"reflect"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// Write the old, still valid acceptance batches directly to synthetic storage.
// Current handles must no longer admit these inputs in idle checked sessions.
func seedIdleInbox(t *testing.T, s *scenario, goal, completed bool) {
	ctx := t.Context()
	cfg := s.config()
	if !completed {
		w, err := openWorkspace(s.work, s.dir)
		if err != nil {
			t.Fatal(err)
		}
		defer w.close()
		w.configure(&cfg, "sample")
		o := codeOptions{action: "start", requirements: []string{"read:item"}, goal: goal, rounds: 8, roundSteps: 6, steps: 24, goalTimeout: 15 * time.Minute}
		if err := w.enableChecks(&cfg, o); err != nil {
			t.Fatal(err)
		}
		rt, err := core.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close(context.Background())
		h, err := rt.Create(ctx, ports.CreateOptions{TenantID: "local", SessionID: "sample"})
		if err != nil {
			t.Fatal(err)
		}
		if err := h.Dispose(ctx); err != nil {
			t.Fatal(err)
		}
	}
	store, err := jsonl.New(cfg.DataDir, cfg.KeyDir)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := store.AcquireWrite(ctx, "local", "sample", "legacy", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(context.Background())
	inputs := []ports.InputMode{ports.Steering, ports.FollowUp}
	if completed {
		inputs = inputs[:1]
	}
	for _, mode := range inputs {
		entry := ports.InboxEntry{Mode: mode, Text: "older"}
		accepted := event.New("command/accepted", event.Data{Command: ports.CommandID(mode), Input: &entry, Source: "local", Untrusted: true, Digest: event.Digest([]any{"inject", entry})})
		if _, err := writer.Append(ctx, writer.LastSeq(), writer.Epoch(), accepted); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writer.(ports.AtomicWriter).Commit(ctx, ports.AtomicCommit{ExpectedSeq: writer.LastSeq(), Epoch: writer.Epoch(), Events: []ports.SessionEvent{event.New("session/lease-released", event.Data{})}, Release: true}); err != nil {
		t.Fatal(err)
	}
}

func TestIdleInboxCLI(t *testing.T) {
	binary := buildCLI(t)
	for _, profile := range []string{"task", "goal"} {
		for _, stage := range []string{"ready", "completed"} {
			t.Run(profile+"/"+stage, func(t *testing.T) {
				s := newScenario(t, func(n int, _ []ports.Message) string {
					if n%2 == 1 {
						return measured(calls(tool("read", "read", `{"path":"item"}`)), false)
					}
					return measured(stopReply, false)
				})
				writeFixture(t, s.work, "item", "data")
				flags := []string{"--require", "read:item"}
				if profile == "goal" {
					flags = append(flags, "--goal")
				}
				s.flags = append(s.flags, flags...)
				replay := func() ports.ReplayView {
					t.Helper()
					args := []string{"replay", "--dir", s.dir, "--workspace", s.work, "--session", "sample"}
					out, err := exec.CommandContext(t.Context(), binary, append(args, flags...)...).Output()
					var v ports.ReplayView
					if err != nil || json.Unmarshal(out, &v) != nil || v.SessionID != "sample" {
						t.Fatal("missing private replay", err)
					}
					return v
				}
				var calls int32
				if stage == "completed" {
					s.process(binary, true, "--prompt", "initial")
					calls = 2
				}
				seedIdleInbox(t, s, profile == "goal", stage == "completed")
				before := replay()
				if string(before.Status) != stage || len(before.Inbox) == 0 || s.requests.Load() != calls {
					t.Fatal("bad original fixture")
				}
				for range 2 {
					report := s.process(binary, stage == "completed", "--action", "resume")
					v := replay()
					if report.Session != "sample" || report.LastSeq != v.LastSeq || report.Discard != "steering" || v.DiscardableInput() != "steering" || s.requests.Load() != calls {
						t.Fatal("missing orphan on resume", report.Status, report.LastSeq)
					}
					before.LastSeq += 2
					if !reflect.DeepEqual(before, v) {
						t.Fatal("resume changed the orphan or the ledger")
					}
				}
				for _, q := range before.Inbox {
					report := s.process(binary, true, "--action", "pending")
					if report.Discard != string(q.ID) || report.Cancel != "" {
						t.Fatal("wrong target")
					}
					s.process(binary, true, "--action", "discard", "--token", report.Discard)
					after := replay()
					s.process(binary, false, "--action", "discard", "--token", report.Discard)
					if after.Receipts[q.ID].Status != ports.Canceled || after.Receipts[q.ID].Ack != "executed" || after.Status != before.Status ||
						!reflect.DeepEqual(after.Task, before.Task) || after.ChargedTokens != before.ChargedTokens || s.requests.Load() != calls || !reflect.DeepEqual(replay(), after) {
						t.Fatal("discard repeated or changed task")
					}
				}
				if len(replay().Inbox) != 0 {
					t.Fatal("queue still blocked")
				}
				if profile == "task" {
					s.process(binary, true, "--action", "resume", "--prompt", "fresh")
					after := replay()
					if after.Status != ports.Completed || after.Task == nil || after.Task.ToolDispatches != 1 || s.requests.Load() != calls+2 || after.ChargedTokens != before.ChargedTokens+32 {
						t.Fatal("cannot start the next task")
					}
				}
			})
		}
	}
}
