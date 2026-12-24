package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestExternalLive(t *testing.T) {
	ctx := testContext(t)
	gate := make(chan struct{})
	server := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"unfiltered\"}}]}\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-gate:
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	})
	cfg := options(t.TempDir(), server)
	cfg.HTTP.Stream = true
	cfg.FilterFrame = func(context.Context, string) (string, error) { return "safe", nil }
	rt := openRuntime(t, cfg).(api.LiveRuntime)
	h := create(t, ctx, rt)
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := h.Inject(ctx, "first", ports.InboxEntry{Text: "private"}); done <- err }()
	var seq ports.EventSeq
	for {
		e, err := sub.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if e.Type == "assistant/frame-committed" {
			seq = e.Seq
			break
		}
	}
	sub.Close()
	tenant, id := session.TenantID, session.SessionID
	page, err := rt.Progress(ctx, tenant, id, seq-1)
	if err != nil || len(page.Events) != 1 || page.Events[0].Text != "safe" || page.Status != ports.Running {
		t.Fatal("frame projection", err)
	}
	if _, err = rt.Progress(ctx, tenant, id, seq+1); !errors.Is(err, ports.ErrInvalidCursor) {
		t.Fatal("future cursor", err)
	}
	if _, err = rt.Progress(ctx, "other", id, 0); !errors.Is(err, ports.ErrTenantMismatch) {
		t.Fatal("wrong tenant", err)
	}
	entry := ports.InboxEntry{Mode: ports.Steering, Text: "private"}
	receipt, err := rt.Queue(ctx, tenant, id, "steer", entry)
	if err != nil || receipt.Ack != "accepted" {
		t.Fatal("queue", err)
	}
	if again, e := rt.Queue(ctx, tenant, id, "steer", entry); e != nil || again != receipt {
		t.Fatal("duplicate", e)
	}
	entry.Text = "changed"
	if _, e := rt.Queue(ctx, tenant, id, "steer", entry); !errors.Is(e, ports.ErrCommandConflict) {
		t.Fatal("conflicting input", e)
	}
	if err = rt.CancelActive(ctx, tenant, id, "stop"); err != nil {
		t.Fatal(err)
	}
	if err = rt.WaitIdle(ctx, tenant, id); err != nil {
		t.Fatal(err)
	}
	close(gate)
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatal("cancel", err)
	}
	if _, err = rt.Queue(ctx, tenant, id, "late", entry); !errors.Is(err, ports.ErrBusy) {
		t.Fatal("late input", err)
	}
	page, err = rt.Progress(ctx, tenant, id, seq)
	b, _ := json.Marshal(page)
	if err != nil || page.Status != ports.Canceled || strings.Contains(string(b), "private") || strings.Contains(string(b), "safe") || strings.Contains(string(b), "unfiltered") {
		t.Fatal("unsafe suffix", err)
	}
	for _, p := range page.Events {
		if p.Seq <= seq {
			t.Fatal("repeated cursor")
		}
		seq = p.Seq
	}
}
