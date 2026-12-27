package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

// The current request fits the default limit. Two more quotes exceed it.
type roundQuote struct{ *streamModel }

func (roundQuote) Prepare(context.Context, ports.ModelRequest) (json.RawMessage, error) {
	return json.RawMessage(`{"data":"` + strings.Repeat("x", 530000) + `"}`), nil
}

type leaseCounter struct {
	ports.SessionLog
	count atomic.Int32
}

func (l *leaseCounter) AcquireWrite(ctx context.Context, tenant ports.TenantID, id ports.SessionID, owner string, ttl time.Duration) (ports.WriteHandle, error) {
	l.count.Add(1)
	return l.SessionLog.AcquireWrite(ctx, tenant, id, owner, ttl)
}

func TestImplicitRoundBudget(t *testing.T) {
	for _, meter := range []string{"unknown", "trusted"} {
		for _, change := range []string{"none", "session", "turn", "cost", "hard", "digest", "explicit_default"} {
			t.Run(meter+"/"+change, func(t *testing.T) {
				testRoundLimits(t, meter == "trusted", change)
			})
		}
	}
}

func testRoundLimits(t *testing.T, trusted bool, change string) {
	const limit = 1 << 20
	m := &streamModel{send: func(context.Context, int, func(string) error) (ports.ModelResponse, error) {
		return ports.ModelResponse{FinishReason: "stop", Usage: ports.Usage{InputTokens: 4, OutputTokens: 2}}, nil
	}}
	cfg, store := setup(t, m)
	cfg.Model = roundQuote{m}
	cfg.MaxTokens = 6
	cfg.Window = ports.Window{MaxBytes: limit, ByteUpperBound: trusted}
	cfg.Price = ports.Price{InputMicros: 1, OutputMicros: 1, Currency: "USD", Source: "test"}
	assessment := ports.TaskAssessment{Missing: []ports.TaskItem{{Number: 2, Kind: "read"}}}
	cfg.Task = ports.TaskPolicy{ID: "pair", Goal: ports.GoalLimits{Items: 2, MaxRounds: 2, MaxRoundSteps: 3}, Check: func(context.Context, []ports.Message) ports.TaskAssessment { return assessment }}
	explicit := change == "explicit_default"
	if explicit {
		cfg.TokenBudget = limit
	}
	rt, h := open(t, cfg)
	_, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "inspect"})
	if explicit && !trusted {
		if !errors.Is(err, ports.ErrLimit) || !errors.Is(err, ports.ErrWindowUnknown) || m.attempts != 0 {
			t.Fatal("explicit default must require trustworthy metering", err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	batches := groups(t, store)
	i := slices.IndexFunc(batches, func(b ports.CommittedBatch) bool { return slices.Contains(names(b), "task/checked") })
	if i < 1 {
		t.Fatal("missing decision")
	}
	s, err := projection.LoadThrough(t.Context(), store, "t", "s", nil, batches[i].FirstSeq-1)
	if err != nil {
		t.Fatal(err)
	}
	if s.Reservation != 530017 || s.Frozen.Window == nil || (s.Frozen.Window.Method == ports.TokensUnknown) == trusted {
		t.Fatal("unexpected quote", s.Reservation)
	}
	var proposal error
	log := cut(t, batches, "task/checked", func(batch []ports.SessionEvent) []ports.SessionEvent {
		last := &batch[len(batch)-1]
		var d event.Data
		if last.Type != "task/checked" || json.Unmarshal(last.Payload, &d) != nil || d.Budget == nil || d.Decision == nil || d.Decision.Reason != "budget_exceeded" {
			t.Fatal("expected budget-bound stop")
		}
		b := d.Budget
		if b.Hard != explicit || b.SessionLimit != limit || b.TurnLimit != limit || b.CostLimit != 0 || b.SessionLeft != limit-6 || b.TurnLeft != limit-6 || b.CostLeft != -6 {
			t.Fatal("wrong default limits or settlement")
		}
		switch change {
		case "session":
			b.SessionLimit, b.SessionLeft = s.Reservation, s.Reservation-6
		case "turn":
			b.TurnLimit, b.TurnLeft = s.Reservation, s.Reservation-6
		case "cost":
			b.CostLimit, b.CostLeft = s.Reservation, s.Reservation-6
		case "hard":
			b.Hard = true
		}
		// Keep every balance and digest valid except the isolated anchor control.
		d.Digest = s.TaskAnchor(assessment, b)
		if change == "digest" {
			d.Digest = event.Digest("wrong")
		}
		*last = event.New("task/checked", d)
		proposal = s.CheckProposal(batch)
		return batch
	})
	before := groups(t, log)
	last := before[len(before)-1]
	if err := ports.ValidateBatch(last, "t", "s", last.FirstSeq-1, before[len(before)-2].Events[0].LeaseEpoch); err != nil {
		t.Fatal(err)
	}
	counter := &leaseCounter{SessionLog: log}
	cfg.Log = counter
	r, err := agent.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	v, replay := r.Replay(t.Context(), "t", "s")
	handle, resume := r.Resume(t.Context(), "t", "s")
	if handle != nil {
		if err := handle.Dispose(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if m.attempts != 1 {
		t.Fatal("repeated model call")
	}
	if change == "none" || explicit || change == "hard" && trusted {
		if proposal != nil || replay != nil || resume != nil || counter.count.Load() != 1 || len(v.TaskHistory) != 1 || v.PendingGoalRound() != "" || !slices.Equal(v.TaskHistory[0].Added, []int{1}) || !slices.Equal(v.Task.Goal.Reached, []int{1}) {
			t.Fatal("valid limits rejected or progress lost", proposal, replay, resume)
		}
		return
	}
	for name, err := range map[string]error{"proposal": proposal, "replay": replay, "resume": resume} {
		if !errors.Is(err, ports.ErrCorrupt) || !errors.Is(err, ports.ErrManualRepair) {
			t.Errorf("%s accepted invalid budget or returned wrong error: %v", name, err)
		}
	}
	if counter.count.Load() != 0 || !reflect.DeepEqual(before, groups(t, log)) {
		t.Error("invalid evidence acquired a lease or changed the log")
	}
}
