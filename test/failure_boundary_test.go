package core_test

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

// 重建合法的序号、载荷和批次摘要，确保拒绝来自写前和回放的业务校验。
func rejectBrokenFailure(t *testing.T, log ports.SessionLog, kind string, change func(*event.Data)) {
	t.Helper()
	s := projection.Empty(session.TenantID, session.SessionID)
	var proposalErr error
	rd := audit27Log{log, func(b *ports.CommittedBatch) {
		var proposal []ports.SessionEvent
		terminal := slices.ContainsFunc(b.Events, func(e ports.EventEnvelope) bool { return e.Type == "request/failed" })
		for _, e := range b.Events {
			if terminal && e.Type == kind {
				if change == nil {
					continue
				}
				var d event.Data
				if err := json.Unmarshal(e.Payload, &d); err != nil {
					t.Fatal(err)
				}
				change(&d)
				e.Payload = event.New(kind, d).Payload
				e.PayloadHash, _ = ports.PayloadDigest(e.Payload)
			}
			e.Seq = b.FirstSeq + ports.EventSeq(len(proposal))
			b.Events[len(proposal)] = e
			proposal = append(proposal, ports.SessionEvent{Type: e.Type, Payload: e.Payload})
		}
		if !terminal {
			for _, p := range proposal {
				if err := s.Apply(p); err != nil {
					t.Fatal(err)
				}
			}
			return
		}
		proposalErr = s.CheckProposal(proposal)
		b.Events, b.EventCount = b.Events[:len(proposal)], len(proposal)
		b.LastSeq = b.FirstSeq + ports.EventSeq(b.EventCount-1)
		b.BatchHash, _ = ports.BatchDigest(*b)
		if err := ports.ValidateBatch(*b, session.TenantID, session.SessionID, s.LastSeq, 0); err != nil {
			t.Fatal(err)
		}
	}}
	_, err := projection.Load(t.Context(), rd, session.TenantID, session.SessionID)
	if !errors.Is(proposalErr, ports.ErrCorrupt) || !errors.Is(err, ports.ErrCorrupt) {
		t.Fatalf("%s proposal=%v replay=%v", kind, proposalErr, err)
	}
}

func TestFailureBoundary(t *testing.T) {
	cfg, _ := approvalConfig(t)
	cfg.Model = &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) {
		return ports.ModelResponse{}, ports.ErrModelTooLarge
	}}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	if r, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "ask"}); err == nil || r.Status != ports.Failed {
		t.Fatal(r, err)
	}
	for _, kind := range []string{"request/failed", "request/usage-recorded", "budget/settled", "request/attempt-ended", "step/ended", "turn/ended", "command/executed"} {
		t.Run("missing_"+kind, func(t *testing.T) { rejectBrokenFailure(t, cfg.Log, kind, nil) })
		t.Run("status_"+kind, func(t *testing.T) {
			rejectBrokenFailure(t, cfg.Log, kind, func(d *event.Data) { d.Status = ports.Completed })
		})
	}
	for _, kind := range []string{"request/failed", "request/attempt-ended", "turn/ended"} {
		t.Run("reason_"+kind, func(t *testing.T) {
			rejectBrokenFailure(t, cfg.Log, kind, func(d *event.Data) { d.Reason = "provider_rejected" })
		})
	}
	t.Run("unfounded_basis", func(t *testing.T) {
		rejectBrokenFailure(t, cfg.Log, "request/failed", func(d *event.Data) { d.Basis = d.Reason })
	})
	t.Run("wrong_claim", func(t *testing.T) {
		rejectBrokenFailure(t, cfg.Log, "request/failed", func(d *event.Data) { d.Command = "other" })
	})
}

// 旧拒绝无版本化预检，旧用量无 usage/v1，轮次沿用请求原因。
// 保留原始分类与费用，不能因为新映射要求补写旧记录。
func TestLegacyFailureBoundary(t *testing.T) {
	for _, sent := range []bool{false, true} {
		cfg, _ := approvalConfig(t)
		cfg.Model = &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) {
			return ports.ModelResponse{}, &ports.ModelHTTPError{StatusCode: 413}
		}}
		if !sent {
			cfg.Window = ports.Window{MaxBytes: 1}
		}
		rt := runtimeFor(t, cfg)
		if r, err := create(t, rt).Inject(t.Context(), "old", ports.InboxEntry{Text: "ask"}); err == nil || r.Status != ports.Failed {
			t.Fatal(r, err)
		}
		current := replay(t, rt)
		log := audit27Log{cfg.Log, func(b *ports.CommittedBatch) {
			for i := range b.Events {
				e := &b.Events[i]
				var d event.Data
				if err := json.Unmarshal(e.Payload, &d); err != nil {
					t.Fatal(err)
				}
				switch e.Type {
				case "request/failed":
					d = event.Data{Reason: d.Reason, Attempt: d.Attempt}
				case "request/usage-recorded", "budget/reserved", "budget/settled":
					d.Code = ""
				case "turn/ended":
					d.Reason = "context_length_exceeded"
				default:
					continue
				}
				e.Payload = event.New(e.Type, d).Payload
				e.PayloadHash, _ = ports.PayloadDigest(e.Payload)
			}
			b.BatchHash, _ = ports.BatchDigest(*b)
		}}
		v, err := projection.Load(t.Context(), log, session.TenantID, session.SessionID)
		if err != nil || v.Status != ports.Failed || v.ChargedTokens != current.ChargedTokens || v.Receipts["old"] != current.Receipts["old"] {
			t.Fatal(v, err)
		}
	}
}
