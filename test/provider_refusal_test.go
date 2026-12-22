package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

type audit27Log struct {
	ports.SessionLog
	change func(*ports.CommittedBatch)
}
type audit27Reader struct {
	ports.Reader
	change func(*ports.CommittedBatch)
}

func (l audit27Log) OpenRead(ctx context.Context, tenant ports.TenantID, sid ports.SessionID) (ports.Reader, error) {
	rd, err := l.SessionLog.OpenRead(ctx, tenant, sid)
	if err != nil {
		return nil, err
	}
	return audit27Reader{rd, l.change}, nil
}
func (r audit27Reader) ReadBatches(ctx context.Context, after ports.EventSeq, max int) ([]ports.CommittedBatch, error) {
	batches, err := r.Reader.ReadBatches(ctx, after, max)
	for i := range batches {
		r.change(&batches[i])
	}
	return batches, err
}
func TestProviderRefusalWithPrefix(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"structured_400", 400, `{"error":{"code":"context_length_exceeded"}}`},
		{"provider_413", 413, ""},
		{"committed_prefix", 200, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: " + strings.Repeat("x", 160) + "\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				w.(http.Flusher).Flush()
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			cfg, _ := approvalConfig(t)
			cfg.Model = nil
			cfg.Offline = false
			cfg.HTTP = &ports.HTTPOptions{Model: "local", Endpoint: srv.URL + "/chat", Stream: true, MaxResponseBytes: 128}
			checkProviderBatch(t, cfg, tc.status == 200)
		})
	}
}

func TestAudit27ProviderRefusalBatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{{"provider_413", &ports.ModelHTTPError{StatusCode: 413}}, {"response_size", ports.ErrModelTooLarge}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, _ := approvalConfig(t)
			cfg.Model = &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) { return ports.ModelResponse{}, tc.err }}
			checkProviderBatch(t, cfg, false)
		})
	}
}

func checkProviderBatch(t *testing.T, cfg api.Options, prefix bool) {
	t.Helper()
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	rc, err := h.Inject(t.Context(), "command", ports.InboxEntry{Text: "hello"})
	if err == nil || rc.Status != ports.Failed {
		t.Fatalf("expected failure: %v,%v", rc, err)
	}
	original := replay(t, rt)
	if original.Status != ports.Failed || prefix && len(budgetEvents(t, h, original.LastSeq)["assistant/frame-committed"]) != 1 {
		t.Fatal(original)
	}
	var checkErr error
	var checked bool
	s := projection.Empty(session.TenantID, session.SessionID)
	log := audit27Log{cfg.Log, func(b *ports.CommittedBatch) {
		changed := false
		var proposal []ports.SessionEvent
		for i, e := range b.Events {
			if e.Type == "turn/ended" {
				var d event.Data
				if err := json.Unmarshal(e.Payload, &d); err != nil {
					t.Fatal(err)
				}
				t.Logf("real turn reason=%s status=%s", d.Reason, d.Status)
				d.Status = ports.Completed
				e.Payload = event.New(e.Type, d).Payload
				e.PayloadHash, _ = ports.PayloadDigest(e.Payload)
				b.Events[i] = e
				changed = true
			}
			proposal = append(proposal, ports.SessionEvent{Type: e.Type, Payload: e.Payload})
		}
		if !changed {
			for _, p := range proposal {
				if err := s.Apply(p); err != nil {
					t.Fatal(err)
				}
			}
			return
		}
		checked = true
		checkErr = s.CheckProposal(proposal)
		b.BatchHash, _ = ports.BatchDigest(*b)
	}}
	v, err := projection.Load(t.Context(), log, session.TenantID, session.SessionID)
	if !checked {
		t.Fatal("no turn terminal")
	}
	if err == nil {
		t.Logf("replay yielded session=%v, receipt=%v", v.Status, v.Receipts["command"].Status)
	}
	t.Logf("CheckProposal=%v; Load=%v", checkErr, err)
	if !errors.Is(err, ports.ErrCorrupt) || !errors.Is(checkErr, ports.ErrCorrupt) {
		t.Error("inconsistent turn end after a failed request must be rejected")
	}
}
