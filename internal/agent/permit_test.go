package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/event"
)

// Arm just the next clock read, after dispatch or an affirmative decision.
type permitClock struct {
	armed, expired atomic.Bool
	wait           func()
}

func (c *permitClock) Observe(o ports.Observation) {
	if o.Type == "request/dispatched" {
		c.armed.Store(true)
	}
}

func (c *permitClock) Now() time.Time {
	if c.armed.Swap(false) {
		c.wait()
	}
	if c.expired.Load() {
		return time.Now().Add(time.Hour)
	}
	return time.Now()
}

func (*permitClock) AfterFunc(d time.Duration, f func()) ports.Timer {
	return time.AfterFunc(d, f)
}

type permitLog struct {
	ports.SessionLog
	wait func()
	fail bool
}

func (l permitLog) Create(ctx context.Context, header ports.SessionHeader) (ports.WriteHandle, error) {
	w, err := l.SessionLog.Create(ctx, header)
	if err != nil {
		return nil, err
	}
	return permitWriter{w, l}, nil
}

type permitWriter struct {
	ports.WriteHandle
	log permitLog
}

func (w permitWriter) Append(ctx context.Context, seq ports.EventSeq, epoch ports.LeaseEpoch, events ...ports.SessionEvent) (ports.EventSeq, error) {
	if len(events) != 1 || events[0].Type != "request/dispatched" {
		return w.WriteHandle.Append(ctx, seq, epoch, events...)
	}
	if w.log.fail {
		w.log.wait()
		return seq, errDisk
	}
	// The intent is durable, but the driver has not regained control.
	next, err := w.WriteHandle.Append(ctx, seq, epoch, events...)
	if err == nil {
		w.log.wait()
	}
	return next, err
}

func TestRequestPermitTimeout(t *testing.T) {
	for _, mode := range []string{"task", "goal"} {
		for _, stage := range []string{"dispatch", "allow", "append", "disk"} {
			t.Run(mode+"/"+stage, func(t *testing.T) {
				testPermitTimeout(t, mode, stage)
			})
		}
	}
}

func testPermitTimeout(t *testing.T, mode, stage string) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	cfg, store := setup(t, nil)
	cfg.Model = nil
	cfg.MaxTurnDuration = 750 * time.Millisecond
	cfg.Task = ports.TaskPolicy{ID: "check", Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
	if mode == "goal" {
		cfg.Task.Goal = ports.GoalLimits{Items: 1, MaxRounds: 2, MaxRoundSteps: 3}
	}
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
	var parent, child context.Context
	cfg.Discover = func(ctx context.Context, _ ports.TenantID, _ ports.SessionID, _ int, _ []ports.ToolDefinition) ([]string, error) {
		parent = ctx
		return nil, nil
	}
	cfg.HTTP = &ports.HTTPOptions{Model: "local", Endpoint: srv.URL + "/chat", Timeout: 300 * time.Millisecond, APIKey: func(ctx context.Context) (string, error) {
		child = ctx
		return "synthetic", nil
	}}
	// The two Done signals establish the order independently of wall time.
	first := false
	clock := &permitClock{wait: func() {
		<-child.Done()
		first = child.Err() == context.DeadlineExceeded && parent.Err() == nil
		<-parent.Done()
	}}
	cfg.Clock = clock
	var ended, blocked []string
	hook := ports.LoopHook{Observe: func(_ context.Context, e ports.HookEvent) error {
		switch e.Stage {
		case ports.HookAttemptEnd:
			ended = append(ended, e.Code)
		case ports.HookModelBlocked:
			blocked = append(blocked, e.Code)
		}
		return nil
	}}
	switch stage {
	case "dispatch":
		cfg.Observer = clock
	case "allow":
		hook.PolicyID = "allow"
		hook.Decide = func(context.Context, ports.HookEvent) (ports.HookDecision, error) {
			clock.armed.Store(true)
			return ports.HookAllow, nil
		}
	case "append", "disk":
		cfg.MaxTurnDuration = 850 * time.Millisecond
		cfg.Log = permitLog{store, clock.wait, stage == "disk"}
	}
	cfg.Hooks = []ports.LoopHook{hook}
	rt, h := open(t, cfg)
	receipt, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "inspect"})
	if !first || parent.Err() != context.DeadlineExceeded || hits.Load() != 0 {
		t.Fatal("expected request timeout then task timeout before HTTP", err)
	}
	if stage == "disk" {
		if !errors.Is(err, errDisk) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ports.ErrLimit) {
			t.Fatal("append error lost", err)
		}
		return
	}
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ports.ErrLimit) {
		t.Errorf("wrong public error %v", err)
	}
	v := view(t, rt)
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	const reason = "request_timeout"
	var wantBlocked []string
	if stage == "allow" {
		wantBlocked = []string{"deadline_exceeded"}
	}
	if !slices.Equal(ended, []string{reason}) || !slices.Equal(blocked, wantBlocked) {
		t.Errorf("unexpected observations %v %v", ended, blocked)
	}
	if v.Status != ports.Failed || v.Task.Failure != reason || receipt != v.Receipts["first"] || receipt.Ack != "executed" || receipt.Status != ports.Failed || len(v.TaskHistory) != 0 || len(v.Task.Attempts) != 1 {
		t.Fatal("incorrect task or receipt", v.Status, v.Task.Failure)
	}
	a := v.Task.Attempts[0]
	// Only Goal exposes the settlement on the attempt. Both have the same ledger.
	var charged int64
	if mode == "goal" {
		charged = a.Reserved
	}
	if a.Outcome != reason || !a.Dispatched || a.ResponseStarted || a.Settled != (mode == "goal") || a.Charged != charged || v.EstimatedAttempts != 1 || a.Reserved <= 0 || a.Estimated != a.Reserved || v.ChargedTokens != a.Reserved {
		t.Fatal("wrong attempt or settlement", a.Outcome)
	}
	for range 2 {
		restart, err := agent.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		handle, err := restart.Resume(t.Context(), "t", "s")
		if err != nil {
			t.Fatal(err)
		}
		if err := handle.Dispose(t.Context()); err != nil {
			t.Fatal(err)
		}
		after := view(t, restart)
		if err := restart.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(after.Task, v.Task) || !reflect.DeepEqual(after.TaskHistory, v.TaskHistory) || after.EstimatedAttempts != 1 || after.Receipts["first"] != v.Receipts["first"] || after.Status != v.Status || after.ChargedTokens != v.ChargedTokens || hits.Load() != 0 {
			t.Fatal("changed result on recovery")
		}
	}
	count := map[string]int{}
	for _, b := range groups(t, store) {
		for _, e := range b.Events {
			count[e.Type]++
			if e.Type == "budget/settled" {
				var d event.Data
				if json.Unmarshal(e.Payload, &d) != nil || d.Tokens != a.Reserved {
					t.Fatal("wrong ledger charge")
				}
			}
			if e.Type == "request/failed" || e.Type == "request/attempt-ended" {
				var d event.Data
				if json.Unmarshal(e.Payload, &d) != nil || d.Reason != reason {
					t.Fatal("wrong persisted reason", e.Type, d.Reason)
				}
			}
		}
	}
	if count["request/response-started"] != 0 {
		t.Fatal("response started before send")
	}
	for _, kind := range []string{"request/failed", "request/attempt-ended", "request/dispatched", "budget/settled"} {
		if count[kind] != 1 {
			t.Fatal("unexpected event count", kind, count[kind])
		}
	}
}

// Cancellation is already visible when the permit clock returns a later deadline.
func TestPermitCancel(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	defer srv.Close()
	cfg, _ := setup(t, nil)
	cfg.Model = nil
	cfg.MaxTurnDuration = time.Minute
	cfg.Task = ports.TaskPolicy{ID: "check", Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
	entered := make(chan struct{})
	var child context.Context
	cfg.HTTP = &ports.HTTPOptions{Model: "local", Endpoint: srv.URL + "/chat", Timeout: time.Minute, APIKey: func(ctx context.Context) (string, error) {
		child = ctx
		return "synthetic", nil
	}}
	clock := &permitClock{}
	clock.wait = func() {
		close(entered)
		<-child.Done()
		clock.expired.Store(true)
	}
	cfg.Clock, cfg.Observer = clock, clock
	rt, h := open(t, cfg)
	done := make(chan error, 1)
	go func() {
		_, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "inspect"})
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("permit check missing", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no permit check")
	}
	receipt, err := h.Cancel(t.Context(), "stop", ports.CancelOptions{Target: "first"})
	if err != nil || receipt.Output != "cancel_requested" || child.Err() != context.Canceled {
		t.Fatal("missing cancellation", err)
	}
	err = <-done
	v := view(t, rt)
	if !errors.Is(err, context.Canceled) || errors.Is(err, ports.ErrLimit) || v.Status != ports.Canceled || v.Task.Failure != "canceled" || len(v.Task.Attempts) != 1 || v.Task.Attempts[0].Outcome != "canceled" || hits.Load() != 0 || v.EstimatedAttempts != 1 || v.Receipts["stop"] != receipt {
		t.Fatal("earlier cancellation lost", err, v.Task.Attempts)
	}
}
