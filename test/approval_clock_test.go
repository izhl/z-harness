package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 将时钟推进与回调执行拆开，精确控制定时器和晚到决议之间的竞争。
type approvalClock struct {
	mu    sync.Mutex
	now   time.Time
	timer *approvalTimer
}

type approvalTimer struct {
	stopped atomic.Bool
	fn      func()
}

func (t *approvalTimer) Stop() bool { return !t.stopped.Swap(true) }

func (c *approvalClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *approvalClock) AfterFunc(_ time.Duration, fn func()) ports.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.timer = &approvalTimer{fn: fn}
	return c.timer
}

func (c *approvalClock) advance(now time.Time) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
	if t := c.timer; t != nil && t.Stop() {
		return t.fn
	}
	return func() {}
}

func TestApprovalDeadlinePerCall(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset time.Duration
		want   string
	}{
		{"before", -time.Nanosecond, "second"},
		{"exact", 0, "denied"},
		{"after", time.Nanosecond, "denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, count := approvalConfig(t, "first", "second", "free")
			clock := &approvalClock{now: time.Unix(1_800_000_000, 0).UTC()}
			cfg.Clock = clock
			cfg.Tools[2].RequiresApproval = false
			var deadline time.Time
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
				count.Add(1)
				clock.advance(deadline.Add(tc.offset))()
				return "first", nil
			}
			rt := runtimeFor(t, cfg)
			a := pause(t, rt)
			deadline = a.Deadline
			cmd := control(a, "approve", "", ports.Approve)
			receipt := submit(t, rt, cmd)
			if err := rt.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			if submit(t, rt, cmd) != receipt {
				t.Fatal("retry changed the approval receipt")
			}
			v := replay(t, rt)
			if v.Status != ports.Completed || v.Pending != nil || len(v.Messages) != 6 {
				t.Fatal("unexpected approval replay", v.Status, len(v.Messages))
			}
			for i, want := range []string{"first", tc.want, "free"} {
				if m := v.Messages[i+2]; m.ToolCallID != a.Calls[i].ID || m.Content != want {
					t.Fatalf("result %d: got %q, want %q", i, m.Content, want)
				}
			}
			want := []string{"first", "free"}
			if tc.want == "second" {
				want = append(want, "second")
			}
			verifyDispatches(t, cfg.Log, want)
			if int(count.Load()) != len(want) {
				t.Fatal("unexpected callback count", count.Load())
			}
		})
	}
}

// 派发意图已提交时，最后一次策略检查仍可能耗尽原审批期限。
func TestApprovalDeadlineDuringPolicy(t *testing.T) {
	cfg, count := approvalConfig(t, "write")
	clock := &approvalClock{now: time.Unix(1_800_000_000, 0).UTC()}
	cfg.Clock = clock
	cfg.Tools[0].Class = ports.NonIdempotent
	var dispatched atomic.Bool
	cfg.Observer = contextObserver(func(o ports.Observation) {
		if o.Type == "tool/dispatch-recorded" {
			dispatched.Store(true)
		}
	})
	var deadline time.Time
	cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error {
		if dispatched.Load() {
			clock.advance(deadline)()
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	deadline = a.Deadline
	submit(t, rt, control(a, "approve", "", ports.Approve))
	verifyDispatches(t, cfg.Log, []string{"write"})
	v := replay(t, rt)
	if count.Load() != 0 || v.Status != ports.Completed || len(v.Unverified) != 0 ||
		len(v.Messages) != 4 || v.Messages[2].Content != "denied" {
		t.Fatal("expired dispatch must have a known, blocked result", count.Load(), v.Status)
	}
}

func TestApprovalDeadlineParallel(t *testing.T) {
	cfg, count := approvalConfig(t, "slow", "fast", "queued")
	clock := &approvalClock{now: time.Unix(1_800_000_000, 0).UTC()}
	cfg.Clock, cfg.Parallelism = clock, 2
	for i := range cfg.Tools {
		cfg.Tools[i].ParallelSafe = true
	}
	var deadline time.Time
	started, expired := make(chan struct{}), make(chan struct{})
	cfg.Tools[0].Execute = func(ctx context.Context, _ json.RawMessage) (string, error) {
		close(started)
		select {
		case <-expired:
			return "slow", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	cfg.Tools[1].Execute = func(ctx context.Context, _ json.RawMessage) (string, error) {
		select {
		case <-started:
			clock.advance(deadline)()
			close(expired)
			return "fast", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	deadline = a.Deadline
	submit(t, rt, control(a, "approve", "", ports.Approve))
	verifyDispatches(t, cfg.Log, []string{"fast", "slow"})
	v := replay(t, rt)
	if count.Load() != 0 || v.Status != ports.Completed || len(v.Messages) != 6 ||
		v.Messages[2].Content != "slow" || v.Messages[3].Content != "fast" || v.Messages[4].Content != "denied" {
		t.Fatal("expiry must only block the queued call", count.Load(), v.Status)
	}
}

// 已经开始的写操作在到期后被取消，仍需核验，不能当作从未派发。
func TestApprovalDeadlineCancelWrite(t *testing.T) {
	cfg, count := approvalConfig(t, "write", "queued")
	clock := &approvalClock{now: time.Unix(1_800_000_000, 0).UTC()}
	cfg.Clock = clock
	started := make(chan struct{})
	cfg.Tools[0].Class = ports.NonIdempotent
	cfg.Tools[0].Execute = func(ctx context.Context, _ json.RawMessage) (string, error) {
		close(started)
		<-ctx.Done()
		return "", ctx.Err()
	}
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := rt.SubmitControl(ctx, control(a, "approve", "", ports.Approve))
		done <- err
	}()
	select {
	case <-started:
		clock.advance(a.Deadline)()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ports.ErrClosed) {
		t.Fatal("control on closed runtime", err)
	}
	v := replay(t, runtimeFor(t, cfg))
	if count.Load() != 0 || v.Status != ports.NeedsVerification || len(v.Unverified) != 1 ||
		v.Verifications[v.Unverified[0]].CallID != "write" {
		t.Fatal("canceled write lost its verification", count.Load(), v.Status)
	}
	verifyDispatches(t, cfg.Log, []string{"write"})
}

func TestApprovalDeadlineRace(t *testing.T) {
	for _, mode := range []string{"timer", "command", "race", "restart"} {
		t.Run(mode, func(t *testing.T) {
			cfg, count := approvalConfig(t, "free", "approved", "refused", "waiting", "other", "blocked")
			clock := &approvalClock{now: time.Unix(1_800_000_000, 0).UTC()}
			cfg.Clock = clock
			cfg.Tools[0].RequiresApproval = false
			cfg.Policy = func(_ context.Context, _ ports.TenantID, _ ports.SessionID, c ports.ToolCall) error {
				if c.ID == "blocked" {
					return ports.ErrDenied
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			a := pause(t, rt)
			if len(a.Items) != 4 {
				t.Fatal(a.Items)
			}
			submit(t, rt, control(a, "one", "approved", ports.Approve))
			submit(t, rt, control(a, "two", "refused", ports.Reject))
			if mode == "restart" {
				if err := rt.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
				rt = runtimeFor(t, cfg)
			}
			fire := clock.advance(a.Deadline)
			late := control(a, "late", "waiting", ports.Approve)
			switch mode {
			case "timer":
				fire()
			case "command":
				// 回调已开始，但还没有取得写权。
				defer fire()
			case "race":
				start := make(chan struct{})
				done := make(chan struct{})
				go func() { defer close(done); <-start; fire() }()
				close(start)
				submit(t, rt, late)
				<-done
			case "restart":
				h, err := rt.Resume(t.Context(), session.TenantID, session.SessionID)
				if err != nil {
					t.Fatal(err)
				}
				if err = h.Dispose(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			got := submit(t, rt, late)
			if got.Output != "no_effect" || submit(t, rt, late) != got {
				t.Fatal(got)
			}
			assertExpired(t, rt, cfg.Log)
			if count.Load() != 0 {
				t.Fatal("expired group dispatched")
			}
		})
	}
}

func assertExpired(t *testing.T, rt api.Runtime, log ports.SessionLog) {
	t.Helper()
	v := replay(t, rt)
	if v.Status != ports.Failed || v.Pending != nil || v.Receipts["question"].Output != "approval_timeout" {
		t.Fatal(v)
	}
	var codes, reasons []string
	var expiry ports.BatchID
	late, closed := 0, 0
	for _, b := range approvalBatches(t, log) {
		for _, e := range b.Events {
			d := payload(t, e)
			switch e.Type {
			case "turn/resumed", "tool/dispatch-recorded":
				t.Fatal("expired group advanced")
			case "approval/resolved":
				if d.Result == "timed_out" {
					if expiry != "" && expiry != b.BatchID {
						t.Fatal("split group timeout")
					}
					expiry = b.BatchID
					reasons = append(reasons, d.Reason)
				}
				if d.Result == "no_effect" {
					late++
				}
			case "tool/result-committed":
				if expiry == "" || b.BatchID != expiry {
					t.Fatal("split tool results")
				}
				codes = append(codes, d.Code)
			case "turn/ended", "step/ended":
				if b.BatchID != expiry {
					t.Fatal("split timeout")
				}
				closed++
			case "session/lease-released":
				if b.BatchID == expiry {
					closed++
				}
			}
		}
	}
	want := []string{"ABORTED_BEFORE_DISPATCH", "ABORTED_BEFORE_DISPATCH", "TOOL_POLICY_BLOCKED", "APPROVAL_TIMEOUT", "APPROVAL_TIMEOUT", "TOOL_POLICY_BLOCKED"}
	if closed != 3 || late != 1 || !slices.Equal(codes, want) || !slices.Equal(reasons, []string{"deadline", "group_timeout"}) {
		t.Fatal(closed, late, codes, reasons)
	}
}

func TestApprovalDecisionRace(t *testing.T) {
	cfg, count := approvalConfig(t, "write")
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	start := make(chan struct{})
	done := make(chan ports.CommandReceipt, 2)
	for _, kind := range []ports.ControlKind{ports.Approve, ports.Reject} {
		go func() {
			<-start
			c := control(a, string(kind), "write", kind)
			receipt, err := rt.SubmitControl(t.Context(), c)
			if err != nil {
				t.Error(err)
			}
			done <- receipt
		}()
	}
	close(start)
	one, two := <-done, <-done
	if (one.Output == "no_effect") == (two.Output == "no_effect") {
		t.Fatal(one, two)
	}
	if one.Output == "no_effect" {
		one = two
	}
	if (one.Output == "approve") != (count.Load() == 1) || count.Load() > 1 || replay(t, rt).Status != ports.Completed {
		t.Fatal(one, count.Load())
	}
}

func TestLateDecisionDuringDispatch(t *testing.T) {
	cfg, count := approvalConfig(t, "delayed")
	started, finish := make(chan struct{}), make(chan struct{})
	cfg.Tools[0].Execute = func(ctx context.Context, _ json.RawMessage) (string, error) {
		count.Add(1)
		close(started)
		select {
		case <-finish:
			return "done", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	rt := runtimeFor(t, cfg)
	a := pause(t, rt)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := rt.SubmitControl(ctx, control(a, "winner", "delayed", ports.Approve)); done <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	audited := make(chan ports.CommandReceipt, 1)
	go func() {
		receipt, _ := rt.SubmitControl(ctx, control(a, "late", "delayed", ports.Reject))
		audited <- receipt
	}()
	select {
	case got := <-audited:
		if got.Output != "no_effect" {
			t.Errorf("late decision %+v", got)
		}
	case <-ctx.Done():
		t.Error("audit blocked on tool completion")
	}
	close(finish)
	if err := <-done; err != nil || count.Load() != 1 {
		t.Fatal(err, count.Load())
	}
}
