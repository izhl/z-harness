package main

import (
	"context"
	"path/filepath"
	"testing"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// TestExternalTask demonstrates a host that needs a tool observation.
// The offline echo adapter cannot supply one.
func TestExternalTask(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	cfg := api.Options{TenantID: "example", Subject: "example", Offline: true, DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys")}
	cfg.Task = ports.TaskPolicy{ID: "observation/v1", Check: func(_ context.Context, history []ports.Message) ports.TaskAssessment {
		for _, m := range history {
			if m.Role == "tool" && m.Content == "observed" {
				return ports.TaskAssessment{}
			}
		}
		return ports.TaskAssessment{Missing: []ports.TaskItem{{Number: 1, Kind: "observe"}}}
	}}
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(context.Background())
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: cfg.TenantID, SessionID: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := h.Inject(ctx, "work", ports.InboxEntry{Text: "Inspect"})
	if err != nil || receipt.Status != ports.Completed {
		t.Fatal("original receipt missing", err)
	}
	v, err := rt.Replay(ctx, cfg.TenantID, "demo")
	if err != nil || v.Task == nil || v.Task.Steps != 2 || len(v.TaskHistory) != 2 || v.TaskHistory[1].Reason != "no_progress" {
		t.Fatal("expected one follow-up and a blocked task", err)
	}
}

// TestExternalGoal shows how a host binds a goal and inspects the first stop.
func TestExternalGoal(t *testing.T) {
	dir := t.TempDir()
	cfg := api.Options{
		TenantID: "example", Subject: "example", Offline: true,
		DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
		Task: ports.TaskPolicy{ID: "read/v1", Goal: ports.GoalLimits{Items: 1, MaxRounds: 4, MaxRoundSteps: 3},
			Check: func(context.Context, []ports.Message) ports.TaskAssessment {
				return ports.TaskAssessment{Missing: []ports.TaskItem{{Number: 1, Kind: "read"}}}
			}},
	}
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(context.Background())
	h, err := rt.Create(t.Context(), ports.CreateOptions{TenantID: cfg.TenantID, SessionID: "goal"})
	if err != nil {
		t.Fatal(err)
	}
	r, err := h.Inject(t.Context(), "inspect", ports.InboxEntry{Text: "Inspect"})
	if err != nil || r.Status != ports.Completed {
		t.Fatal("turn failed", err)
	}
	v, err := rt.Replay(t.Context(), cfg.TenantID, "goal")
	if err != nil || v.Task == nil || v.Task.Goal == nil || v.Task.Goal.Round != 1 || v.Task.Goal.RoundSteps != 1 || len(v.TaskHistory) != 1 || v.TaskHistory[0].Reason != "no_progress" {
		t.Fatal("the echo adapter cannot establish a tool observation", err)
	}
}
