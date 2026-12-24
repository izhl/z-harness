package main

import (
	"context"
	"path/filepath"
	"testing"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// TestExternalHooks uses only public packages and the offline adapter.
func TestExternalHooks(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	var terminal ports.HookEvent
	observer := ports.LoopHook{Observe: func(_ context.Context, e ports.HookEvent) error {
		if e.Stage == ports.HookTurnEnd {
			terminal = e
		}
		return nil
	}}
	readOnly := ports.LoopHook{PolicyID: "read-only/v1", Decide: func(_ context.Context, e ports.HookEvent) (ports.HookDecision, error) {
		if e.Stage == ports.HookToolBefore && e.Effect != ports.ReadOnly {
			return ports.HookDeny, nil
		}
		return ports.HookAllow, nil
	}}
	cfg := api.Options{TenantID: "example", Subject: "example", Offline: true, DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"), Hooks: []ports.LoopHook{observer, readOnly}}
	rt, err := core.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close(context.Background())
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: cfg.TenantID, SessionID: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	r, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "hello"})
	if err != nil || r.Status != ports.Completed {
		t.Fatal("offline turn failed", err)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if terminal.Status != ports.Completed || terminal.Seq == 0 || terminal.Seq >= r.Seq {
		t.Fatal("missing terminal observation")
	}
}
