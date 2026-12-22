package core_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func pausedCancel() ports.ControlCommand {
	return ports.ControlCommand{TenantID: session.TenantID, SessionID: session.SessionID, ID: "cancel", Kind: ports.CancelPaused, Reference: "question"}
}

func assertLateCancel(t *testing.T, got ports.CommandReceipt, err error) {
	t.Helper()
	if err == nil && got.Output == "no_effect" {
		return
	}
	if got != (ports.CommandReceipt{}) || !errors.Is(err, ports.ErrInvalidCommand) && !errors.Is(err, ports.ErrLocked) {
		t.Fatal("late cancel", got, err)
	}
}

func checkPausedEnd(t *testing.T, log ports.SessionLog, v ports.ReplayView, actor string) {
	t.Helper()
	ends, requests := 0, 0
	var canceledBy string
	for _, b := range approvalBatches(t, log) {
		for _, e := range b.Events {
			switch e.Type {
			case "approval/resolved":
				if d := payload(t, e); d.Reason == "canceled" {
					canceledBy = d.Subject
				}
			case "turn/ended":
				ends++
			case "request/dispatched":
				requests++
			case "tool/dispatch-recorded", "turn/resumed":
				if v.Status != ports.Completed {
					t.Fatal("closed approval advanced", e.Type)
				}
			}
		}
	}
	if v.Status == ports.Canceled && canceledBy != actor {
		t.Fatal("wrong cancellation subject", canceledBy)
	}
	if v.Pending != nil || v.Status != v.Receipts["question"].Status || ends != 1 || v.Status != ports.Completed && requests != 1 {
		t.Fatal(v, ends, requests)
	}
}

func TestPausedCancelRestart(t *testing.T) {
	ctx := t.Context()
	cfg, count := approvalConfig(t, "read", "write")
	actor := "reviewer"
	cfg.ControlSubject = func(context.Context, ports.ControlCommand) (string, error) { return actor, nil }
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error {
		if actor == "denied" {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	if got, err := h.Inject(ctx, "question", ports.InboxEntry{Text: "review"}); err != nil || got.Status != ports.Paused {
		t.Fatal(got, err)
	}
	a := replay(t, rt).Pending
	submit(t, rt, control(a, "partial", "read", ports.Approve))
	if got, err := h.Inject(ctx, "next", ports.InboxEntry{Mode: ports.FollowUp, Text: "later"}); err != nil || got.Ack != "accepted" {
		t.Fatal(got, err)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	if handle, err := rt.Resume(ctx, session.TenantID, session.SessionID); handle != nil || !errors.Is(err, ports.ErrApprovalRequired) {
		t.Fatal(handle, err)
	}
	c := pausedCancel()
	reject := func(cmd ports.ControlCommand, want error) {
		t.Helper()
		if got, err := rt.SubmitControl(ctx, cmd); !errors.Is(err, want) || got != (ports.CommandReceipt{}) {
			t.Fatal(cmd, got, err)
		}
	}
	bad := []ports.ControlCommand{c, c, c, c}
	bad[0].Reference, bad[1].CallID, bad[2].Evidence, bad[3].Conclusion = "", "write", "log", ports.Inconclusive
	for _, cmd := range bad {
		reject(cmd, ports.ErrInvalidCommand)
	}
	actor = "denied"
	reject(c, ports.ErrDenied)
	actor = "reviewer"
	first := submit(t, rt, c)
	if first.Output != "cancel_requested" || submit(t, rt, control(a, "late", "write", ports.Approve)).Output != "no_effect" {
		t.Fatal(first)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg)
	v := replay(t, rt)
	checkPausedEnd(t, cfg.Log, v, actor)
	if v.Status != ports.Canceled || len(v.Inbox) != 0 ||
		v.Receipts["next"].Status != ports.Canceled || v.Receipts[c.ID] != first || count.Load() != 0 {
		t.Fatal(v, count.Load())
	}
	actor = "denied"
	reject(c, ports.ErrDenied)
	actor = "other"
	reject(c, ports.ErrCommandConflict)
	actor = "reviewer"
	if submit(t, rt, c) != first || replay(t, rt).LastSeq != v.LastSeq {
		t.Fatal("duplicate changed receipt or log")
	}

	// 旧取消命令改投新轮必须冲突。用新命令取消旧轮也不得误伤新审批。
	h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.Inject(ctx, "new", ports.InboxEntry{Text: "again"}); err != nil || got.Status != ports.Paused {
		t.Fatal(got, err)
	}
	conflict := c
	conflict.Reference = "new"
	reject(conflict, ports.ErrCommandConflict)
	c.ID = "stale"
	got, err := rt.SubmitControl(ctx, c)
	assertLateCancel(t, got, err)
	if v = replay(t, rt); v.Pending == nil || v.Pending.Reference == a.Reference || v.Status != ports.Paused || count.Load() != 0 {
		t.Fatal(v)
	}
}

func TestPausedCancelRace(t *testing.T) {
	for _, opponent := range []string{"approve", "reject", "deadline", "timer"} {
		t.Run(opponent, func(t *testing.T) {
			ctx := t.Context()
			cfg, count := approvalConfig(t, "write")
			clock := &approvalClock{now: time.Unix(1_800_000_000, 0).UTC()}
			cfg.Clock = clock
			rt := runtimeFor(t, cfg)
			a := pause(t, rt)
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			timeout := opponent == "deadline" || opponent == "timer"
			var race func()
			if timeout {
				if opponent == "timer" {
					if _, err := rt.Resume(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrApprovalRequired) {
						t.Fatal(err)
					}
				}
				race = clock.advance(a.Deadline)
			} else {
				race = func() {
					if _, err := rt.SubmitControl(ctx, control(a, "decision", "write", ports.ControlKind(opponent))); err != nil {
						t.Error(err)
					}
				}
			}
			done := make(chan struct{})
			go func() { defer close(done); race() }()
			got, err := rt.SubmitControl(ctx, pausedCancel())
			<-done
			v := replay(t, rt)
			checkPausedEnd(t, cfg.Log, v, cfg.Subject)
			if timeout {
				assertLateCancel(t, got, err)
				if v.Status != ports.Failed || v.Receipts["question"].Output != "approval_timeout" || count.Load() != 0 {
					t.Fatal(v, count.Load())
				}
			} else if v.Status == ports.Canceled {
				if err != nil || got.Output != "cancel_requested" || v.Receipts["decision"].Output != "no_effect" || count.Load() != 0 {
					t.Fatal(got, err, v, count.Load())
				}
			} else {
				assertLateCancel(t, got, err)
				if v.Status != ports.Completed || v.Receipts["decision"].Output != opponent || count.Load() > 1 || (opponent == "approve") != (count.Load() == 1) {
					t.Fatal(v, count.Load())
				}
			}
		})
	}
}
