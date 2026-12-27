package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestQueueRetry(t *testing.T) {
	for _, profile := range []string{"plain", "task", "goal"} {
		for _, end := range []string{"completed", "failed", "paused"} {
			t.Run(profile+"/"+end, func(t *testing.T) { checkQueueRetry(t, profile, end) })
		}
	}
}

func checkQueueRetry(t *testing.T, profile, end string) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg := options(t)
	cfg.Offline = false
	cfg.AuthorizeControl = func(context.Context, ports.ControlCommand) error { return nil }
	var denied atomic.Bool
	if profile == "plain" {
		cfg.FilterInput = func(_ context.Context, text string) (string, error) {
			if denied.Load() {
				return "", ports.ErrDenied
			}
			return strings.TrimSpace(text), nil
		}
	} else {
		cfg.Task = ports.TaskPolicy{ID: "inspect", Check: func(context.Context, []ports.Message) ports.TaskAssessment { return ports.TaskAssessment{} }}
		if profile == "goal" {
			cfg.Task.Goal = ports.GoalLimits{Items: 1, MaxRounds: 2, MaxRoundSteps: 2}
		}
	}
	var sends atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	if end == "paused" {
		cfg.Policy = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall) error { return nil }
		cfg.Tools = []ports.ToolSpec{{Definition: ports.ToolDefinition{Name: "review", Schema: json.RawMessage(`{"type":"object"}`)}, Version: "1", Class: ports.ReadOnly, RequiresApproval: true, Execute: func(context.Context, json.RawMessage) (string, error) {
			t.Error("unexpected execution")
			return "", nil
		}}}
	}
	cfg.Model = modelFunc(func(ctx context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
		if err := start(); err != nil {
			return ports.ModelResponse{}, err
		}
		if sends.Add(1) == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ports.ModelResponse{}, ctx.Err()
			}
			switch end {
			case "failed":
				return ports.ModelResponse{}, ports.ErrModelProtocol
			case "paused":
				return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{{ID: "review", Name: "review", Arguments: json.RawMessage("{}")}}}, nil
			}
		}
		return ports.ModelResponse{FinishReason: "stop", Content: "done"}, nil
	})
	rt := runtimeFor(t, cfg).(api.LiveRuntime)
	h := create(t, rt)
	stopped := make(chan error, 1)
	go func() { _, err := h.Inject(ctx, "start", ports.InboxEntry{Text: "first"}); stopped <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	entry := ports.InboxEntry{Mode: ports.FollowUp, Text: "second"}
	queue := func(id ports.CommandID, e ports.InboxEntry) (ports.CommandReceipt, error) {
		return rt.Queue(ctx, session.TenantID, session.SessionID, id, e)
	}
	accepted, err := queue("later", entry)
	if err != nil || accepted.Ack != "accepted" {
		t.Fatal("missing acceptance", err)
	}
	check := func(stage string, want ports.CommandReceipt) {
		t.Helper()
		before := replay(t, rt)
		n := sends.Load()
		same := entry
		if profile == "plain" {
			same.Text = " second "
		}
		got, err := queue("later", same)
		_, conflict := queue("later", ports.InboxEntry{Mode: ports.FollowUp, Text: "different"})
		if err != nil || got != want || !errors.Is(conflict, ports.ErrCommandConflict) {
			t.Errorf("%s expected %s, got %s err=%v conflict=%v", stage, want.Ack, got.Ack, err, conflict)
		}
		if !reflect.DeepEqual(before, replay(t, rt)) || sends.Load() != n {
			t.Errorf("%s redelivery changed history", stage)
		}
	}
	check("active", accepted)
	close(release)
	if err := <-stopped; end == "failed" && !errors.Is(err, ports.ErrModelProtocol) || end != "failed" && err != nil {
		t.Fatal(err)
	}
	if err := rt.WaitIdle(ctx, session.TenantID, session.SessionID); err != nil {
		t.Fatal(err)
	}
	v := replay(t, rt)
	want := v.Receipts["later"]
	if end == "completed" {
		if want.Ack != "executed" || want.Status != ports.Completed || sends.Load() != 2 || len(v.Inbox) != 0 {
			t.Fatal("follow-up incomplete")
		}
	} else if want != accepted || sends.Load() != 1 || len(v.Inbox) != 1 || (v.Pending != nil) != (end == "paused") {
		t.Fatal("missing queued entry")
	}
	check("idle", want)
	if end != "paused" {
		if _, err := queue("new", entry); !errors.Is(err, ports.ErrBusy) {
			t.Fatal("new input admitted", err)
		}
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	rt = runtimeFor(t, cfg).(api.LiveRuntime)
	check("restart", want)
	if end == "failed" && profile != "plain" {
		submit(t, rt, ports.ControlCommand{TenantID: session.TenantID, SessionID: session.SessionID, ID: "drop", Kind: ports.DiscardQueued, Reference: "later"})
		want = replay(t, rt).Receipts["later"]
		if want.Ack != "executed" || want.Status != ports.Canceled {
			t.Fatal("missing discard")
		}
		check("discarded", want)
	}
	before := replay(t, rt)
	dispatches := sends.Load()
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e := entry
			if i%2 == 1 {
				e.Mode = ports.Steering
			}
			got, err := queue("later", e)
			if i%2 == 0 && (got != want || err != nil) || i%2 == 1 && (got.ID != "" || !errors.Is(err, ports.ErrCommandConflict)) {
				t.Error("concurrent retry", err)
			}
		}()
	}
	wg.Wait()
	if profile == "plain" {
		denied.Store(true)
		if got, err := queue("later", entry); got.ID != "" || !errors.Is(err, ports.ErrDenied) {
			t.Fatal("skipped filter", err)
		}
		denied.Store(false)
	}
	if got, err := rt.Queue(ctx, "other", session.SessionID, "later", entry); got.ID != "" || !errors.Is(err, ports.ErrTenantMismatch) {
		t.Fatal("tenant boundary", err)
	}
	if got, err := queue("later", ports.InboxEntry{Text: "second"}); got.ID != "" || !errors.Is(err, ports.ErrInvalidCommand) {
		t.Fatal("accepted invalid mode", err)
	}
	if !reflect.DeepEqual(before, replay(t, rt)) || sends.Load() != dispatches {
		t.Fatal("redelivery wrote or dispatched")
	}
	other := cfg
	other.Subject = "other"
	deniedRuntime := runtimeFor(t, other).(api.LiveRuntime)
	if got, err := deniedRuntime.Queue(ctx, session.TenantID, session.SessionID, "later", entry); got.ID != "" || !errors.Is(err, ports.ErrDenied) {
		t.Fatal("subject boundary", err)
	}
}

func TestQueueRetryRevocation(t *testing.T) {
	ctx := t.Context()
	cfg := withFork(t)
	var revoked atomic.Bool
	cfg.AuthorizeForkSource = func(context.Context, ports.TenantID, ports.ForkOrigin) error {
		if revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := runtimeFor(t, cfg).(api.LiveRuntime)
	if _, err := create(t, rt).Inject(ctx, "seed", ports.InboxEntry{Text: "seed"}); err != nil {
		t.Fatal(err)
	}
	child := submit(t, rt, forkCommand("fork", replay(t, rt).LastSeq)).ChildSessionID
	h, err := rt.Resume(ctx, session.TenantID, child)
	if err != nil {
		t.Fatal(err)
	}
	entry := ports.InboxEntry{Mode: ports.FollowUp, Text: "follow"}
	receipt, err := h.Inject(ctx, "later", entry)
	if err != nil || receipt.Ack != "accepted" {
		t.Fatal("missing queued command", err)
	}
	for _, restart := range []bool{false, true} {
		if restart {
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg).(api.LiveRuntime)
		}
		revoked.Store(false)
		if got, err := rt.Queue(ctx, session.TenantID, child, "later", entry); got != receipt || err != nil {
			t.Fatal("missing authorized receipt", err)
		}
		revoked.Store(true)
		for _, text := range []string{"follow", "different"} {
			got, err := rt.Queue(ctx, session.TenantID, child, "later", ports.InboxEntry{Mode: ports.FollowUp, Text: text})
			if got.ID != "" || !errors.Is(err, ports.ErrDenied) {
				t.Fatal("disclosed command after revocation", err)
			}
		}
	}
}

func TestQueueWriterHandoff(t *testing.T) {
	for _, stage := range []string{"idle", "paused", "next", "completed"} {
		for _, mode := range []string{"same", "conflict", "new", "revoked", "closed"} {
			if stage == "next" && mode != "new" || stage == "completed" && mode != "same" {
				continue
			}
			t.Run(stage+"/"+mode, func(t *testing.T) { checkWriterHandoff(t, stage, mode) })
		}
	}
}

// Block only the retry's first authorization. The driver, Dispose and
// Replay must be able to finish while the callback is waiting.
func checkWriterHandoff(t *testing.T, stage, mode string) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal("barrier", ctx.Err())
		}
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	type retryKey struct{}
	arrived, allow := make(chan struct{}), make(chan struct{})
	var held, revoked atomic.Bool
	cfg, tools := approvalConfig(t, "step")
	cfg.AuthorizeForkSource = func(c context.Context, _ ports.TenantID, _ ports.ForkOrigin) error {
		if c.Value(retryKey{}) != nil && !held.Swap(true) {
			close(arrived)
			select {
			case <-allow:
				return nil
			case <-c.Done():
				return c.Err()
			}
		}
		if revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	entered, release := make(chan struct{}), make(chan struct{})
	next, finish := make(chan struct{}), make(chan struct{})
	var sends atomic.Int32
	cfg.Model = modelFunc(func(c context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
		if err := start(); err != nil {
			return ports.ModelResponse{}, err
		}
		switch sends.Add(1) {
		case 2:
			close(entered)
			select {
			case <-release:
			case <-c.Done():
				return ports.ModelResponse{}, c.Err()
			}
			if stage == "paused" {
				return ports.ModelResponse{FinishReason: "tool_calls", ToolCalls: []ports.ToolCall{{ID: "step", Name: "step", Arguments: json.RawMessage(`{"n":7}`)}}}, nil
			}
		case 3:
			if stage == "next" {
				close(next)
				select {
				case <-finish:
				case <-c.Done():
					return ports.ModelResponse{}, c.Err()
				}
			}
		}
		return ports.ModelResponse{FinishReason: "stop", Content: "done"}, nil
	})
	rt := runtimeFor(t, cfg).(api.LiveRuntime)
	h := create(t, rt)
	_, err := h.Inject(ctx, "seed", ports.InboxEntry{Text: "seed"})
	check(err)
	check(h.Dispose(ctx))
	id := submit(t, rt, forkCommand("fork", replay(t, rt).LastSeq)).ChildSessionID
	tenant := session.TenantID
	child, err := rt.Resume(ctx, tenant, id)
	check(err)
	done := make(chan error, 1)
	go func() { _, e := child.Inject(ctx, "run", ports.InboxEntry{Text: "work"}); done <- e }()
	wait(entered)
	entry := ports.InboxEntry{Mode: ports.FollowUp, Text: "next"}
	accepted, err := rt.Queue(ctx, tenant, id, "q", entry)
	check(err)
	if accepted.Ack != "accepted" {
		t.Fatal("no acceptance")
	}
	if stage == "idle" {
		close(release)
		check(<-done)
		check(rt.WaitIdle(ctx, tenant, id))
	}
	cmd := ports.CommandID("q")
	if mode == "new" {
		cmd = "late"
	}
	if mode == "conflict" {
		entry.Text = "changed"
	}
	type result struct {
		receipt ports.CommandReceipt
		err     error
	}
	out := make(chan result, 1)
	go func() {
		v, e := rt.Queue(context.WithValue(ctx, retryKey{}, true), tenant, id, cmd, entry)
		out <- result{v, e}
	}()
	wait(arrived)
	switch stage {
	case "idle":
		check(child.Dispose(ctx))
	case "paused", "completed":
		close(release)
		check(<-done)
		check(rt.WaitIdle(ctx, tenant, id))
		if stage == "completed" {
			check(child.Dispose(ctx))
		}
	case "next":
		close(release)
		wait(next)
	}
	before, err := rt.Replay(ctx, tenant, id)
	check(err)
	want := before.Receipts["q"]
	if (stage == "idle" || stage == "completed") && (want.Status != ports.Completed || want.Ack != "executed") || stage == "paused" && (before.Pending == nil || want != accepted) {
		t.Fatal("handoff incomplete", before.Status, want)
	}
	n := sends.Load()
	var wantErr error
	switch mode {
	case "conflict":
		wantErr = ports.ErrCommandConflict
	case "new":
		wantErr = ports.ErrBusy
	case "revoked":
		revoked.Store(true)
		wantErr = ports.ErrDenied
	case "closed":
		check(rt.Close(ctx))
		wantErr = ports.ErrClosed
	}
	close(allow)
	if wantErr != nil {
		want = ports.CommandReceipt{}
	}
	select {
	case r := <-out:
		if !errors.Is(r.err, wantErr) || r.receipt != want {
			t.Errorf("overlap got %v %v, want %v %v", r.receipt, r.err, want, wantErr)
		}
	case <-ctx.Done():
		t.Fatal("blocked retry")
	}
	if mode != "new" {
		got, e := rt.Queue(ctx, tenant, id, cmd, entry)
		if !errors.Is(e, wantErr) || got != want {
			t.Errorf("stable got %v %v", got, e)
		}
	}
	if mode == "closed" {
		rt = runtimeFor(t, cfg).(api.LiveRuntime)
	}
	revoked.Store(false)
	after, err := rt.Replay(ctx, tenant, id)
	check(err)
	page, err := rt.Progress(ctx, tenant, id, before.LastSeq)
	check(err)
	if !reflect.DeepEqual(before, after) || len(page.Events) != 0 || page.LastSeq != before.LastSeq || sends.Load() != n || tools.Load() != 0 {
		t.Error("redelivery changed history or dispatched")
	}
	if stage == "next" {
		close(finish)
		check(<-done)
		check(rt.WaitIdle(ctx, tenant, id))
	}
}
