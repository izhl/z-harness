package projection

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 两步刻意复用相同的调用 ID 和结果。下标 1、4 为助手消息，各跟随两个结果。
func twoToolSteps(t *testing.T, approval bool) *State {
	t.Helper()
	s := startStep(t)
	calls := []ports.ToolCall{
		{ID: "a", Name: "lookup", Arguments: json.RawMessage(`{}`)},
		{ID: "b", Name: "lookup", Arguments: json.RawMessage(`{}`)},
	}
	for step := 1; step <= 2; step++ {
		if step > 1 {
			apply(t, s, "step/started", event.Data{Step: step})
		}
		apply(t, s, "assistant/message-committed", event.Data{Message: &ports.Message{Role: "assistant", ToolCalls: calls}})
		for _, call := range calls {
			apply(t, s, "tool/call-declared", event.Data{Call: &call})
			result := "allowed"
			if approval && step == 1 && call.ID == "b" {
				result = "approval_required"
			}
			apply(t, s, "policy/decision-recorded", event.Data{Call: &call, Result: result})
		}
		if approval && step == 1 {
			hash := event.Digest(calls[1].Arguments)
			a := &ports.Approval{Reference: "permit", Deadline: time.Unix(100, 0), Calls: calls, Items: []ports.ApprovalItem{{CallID: "b", ArgumentsHash: hash}}}
			apply(t, s, "approval/requested", event.Data{Approval: a, Reference: a.Reference, CallID: "b", Binding: s.Binding, Subject: s.Subject})
			apply(t, s, "turn/paused", event.Data{Reference: a.Reference})
			apply(t, s, "approval/resolved", event.Data{Reference: a.Reference, CallID: "b", Result: "approved", Subject: "reviewer", Digest: hash})
			apply(t, s, "turn/resumed", event.Data{Command: s.Turn})
		}
		for _, call := range calls {
			ref := fmt.Sprintf("result-%d-%s", step, call.ID)
			apply(t, s, "tool/dispatch-recorded", event.Data{Call: &call, Effect: ports.ReadOnly, Reference: ref})
			m := &ports.Message{Role: "tool", ToolCallID: call.ID, Content: strings.Repeat("值", 128)}
			apply(t, s, "tool/outcome-recorded", event.Data{Message: m, Reference: ref})
			apply(t, s, "tool/result-committed", event.Data{Message: m})
		}
		apply(t, s, "step/ended", event.Data{Step: step})
	}
	apply(t, s, "turn/ended", event.Data{Status: ports.Completed})
	return s
}

const contextApplied = "context/compaction-applied"

func editData(c *event.Compaction) event.Data {
	return event.Data{Edit: c, Digest: event.Digest(c)}
}

func TestContextGroupIntegrity(t *testing.T) {
	s := twoToolSteps(t, false)
	before := s.HistoryDigest()
	if groups := s.Excerpts(1, 16).Groups; len(groups) != 1 || groups[0].Start != 1 || len(groups[0].Sources) != 3 {
		t.Fatalf("expected one complete group, got %+v", groups)
	}
	// 每次都为篡改后的提案重算外层摘要，确保重放还会独立验证组内证据。
	for name, mutate := range map[string]func(*event.Compaction){
		"other branch":     func(c *event.Compaction) { c.Branch = "other" },
		"stale cursor":     func(c *event.Compaction) { c.Through-- },
		"version gap":      func(c *event.Compaction) { c.Result++ },
		"trust escalation": func(c *event.Compaction) { c.Trust = "system" },
		"missing group":    func(c *event.Compaction) { c.Groups = nil },
		"overlap":          func(c *event.Compaction) { c.Groups = append(c.Groups, c.Groups[0]) },
		"other source":     func(c *event.Compaction) { c.Groups[0].Sources[1] = s.ref(5) },
		"split pair":       func(c *event.Compaction) { c.Groups[0].Sources = c.Groups[0].Sources[:2] },
		"out of range":     func(c *event.Compaction) { c.Groups[0].Start = math.MaxInt },
		"user message":     func(c *event.Compaction) { c.Groups[0].Start = 0 },
		"negative excerpt": func(c *event.Compaction) { c.Groups[0].Excerpt = -1 },
		"no reduction":     func(c *event.Compaction) { c.Groups[0].Excerpt = 384 },
		"recent group":     func(c *event.Compaction) { c.KeepRecent = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			c := s.Excerpts(1, 16)
			mutate(c)
			corrupt(t, s, contextApplied, editData(c))
			if s.HistoryDigest() != before || s.Context.Version != 0 {
				t.Fatal("rejected edit changed history")
			}
		})
	}
}

func TestContextProtectedGroups(t *testing.T) {
	s := twoToolSteps(t, true)
	if len(s.Excerpts(1, 16).Groups) != 0 {
		t.Fatal("approval or latest step was compacted")
	}
	for _, i := range []int{2, 3, 5, 6} {
		e := ports.ContextEdit{ExpectedSeq: s.LastSeq, Reference: s.ref(i), Summary: "short"}
		if _, err := s.Propose(e, 1); !errors.Is(err, ports.ErrContextRejected) {
			t.Fatalf("protected result %d: %v", i, err)
		}
	}
	s = twoToolSteps(t, false)
	for _, summary := range []string{"  ", strings.Repeat("x", 768), strings.Repeat(`\`, 390)} {
		// 反斜线原文虽短，经过 JSON 编码后比原组还长。
		e := ports.ContextEdit{ExpectedSeq: s.LastSeq, Reference: s.ref(2), Summary: summary}
		if _, err := s.Propose(e, 1); !errors.Is(err, ports.ErrContextRejected) {
			t.Fatalf("invalid summary of length %d: %v", len(summary), err)
		}
	}
	d := editData(s.Excerpts(1, 16))
	s.Pending = &ports.Approval{}
	corrupt(t, s, contextApplied, d)
	s.Pending = nil
	s.Unverified = []string{"unresolved"}
	corrupt(t, s, contextApplied, d)
}

func TestContextReferences(t *testing.T) {
	s := twoToolSteps(t, false)
	s.ReplayContext()
	other := Empty(s.TenantID, "child")
	other.Binding, other.Messages = s.Binding, s.Messages
	if err := other.ImportContext(s.ExportContext()); err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{2, 3, 5, 6} {
		ref := s.Context.References[i]
		if index, ok := s.Reference(ref); !ok || index != i {
			t.Fatalf("ambiguous source at %d, resolved to %d", i, index)
		}
		if _, ok := other.Reference(ref); ok {
			t.Fatal("child accepted parent reference")
		}
		a := other.Access(i, "read")
		if a.SessionID != other.SessionID || a.SourceSessionID != s.SessionID || a.SourceSeq != s.history.Sources[i].Seq || a.Reference != other.ref(i) {
			t.Fatalf("child lost source provenance at %d", i)
		}
	}
	if _, ok := s.Reference(s.ref(1)); ok {
		t.Fatal("assistant message exposed as tool output")
	}
	if got, err := s.Range(2, 3, 3); err != nil || got != "值" {
		t.Fatal(got, err)
	}
	for _, p := range [][3]int{{-1, 0, 1}, {7, 0, 1}, {1, 0, 1}, {2, -1, 1}, {2, 0, 0}, {2, 1, 3}, {2, 0, 2}, {2, 383, 3}, {2, math.MaxInt, 1}, {2, 0, 4097}} {
		if got, err := s.Range(p[0], p[1], p[2]); !errors.Is(err, ports.ErrDenied) || got != "" {
			t.Fatal("invalid read", p, err)
		}
	}
}

func TestContextRevert(t *testing.T) {
	s := twoToolSteps(t, false)
	original, ref := event.Digest(s.Messages), s.ref(2)
	d := editData(s.Excerpts(1, 16))
	apply(t, s, contextApplied, d)
	if _, ok := s.Reference(ref); ok {
		t.Fatal("previous version reference still resolves")
	}
	visible := s.Visible()
	for _, i := range []int{2, 3} {
		if visible[i].Role != "tool" || visible[i].ToolCallID != s.Messages[i].ToolCallID || !strings.Contains(visible[i].Content, s.ref(i)) {
			t.Fatalf("lost pairing or reference %d", i)
		}
	}
	edit := ports.ContextEdit{ExpectedSeq: s.LastSeq, BaseVersion: 1, RevertsSeq: s.Context.LastEdit}
	c, err := s.Propose(edit, 1)
	if err != nil {
		t.Fatal(err)
	}
	undo := editData(c)
	wrong := *c
	wrong.Groups = []event.Group{{Start: 4}}
	corrupt(t, s, contextApplied, editData(&wrong))
	apply(t, s, contextApplied, undo)
	if s.Context.Version != 2 || event.Digest(s.Visible()) != original || event.Digest(s.Messages) != original {
		t.Fatal("revert did not restore complete history")
	}
	corrupt(t, s, contextApplied, d)
	corrupt(t, s, contextApplied, undo)
	edit.ExpectedSeq, edit.BaseVersion = s.LastSeq, 2
	if _, err := s.Propose(edit, 1); !errors.Is(err, ports.ErrContextRejected) || len(s.Excerpts(1, 16).Groups) != 0 {
		t.Fatal("reverted group was automatically reapplied or reverted twice", err)
	}
	edit.RevertsSeq, edit.Reference, edit.Summary = 0, s.ref(3), "new summary"
	next, err := s.Propose(edit, 1)
	if err != nil {
		t.Fatal("explicit new proposal", err)
	}
	apply(t, s, contextApplied, editData(next))
	if !strings.Contains(s.Visible()[2].Content, edit.Summary) || s.Context.Version != 3 || event.Digest(s.Messages) != original {
		t.Fatal("new summary not confined to derived view")
	}
}

func TestContextEvidence(t *testing.T) {
	s := startStep(t)
	logical := ports.ModelRequest{Messages: s.Messages, MaxTokens: 10}
	wire := []byte("{}")
	window := ports.WindowEvidence{
		Window: ports.Window{MaxBytes: 8}, OutputTokens: 10, Method: ports.TokensUnknown,
		WireBytes: len(wire), WireHash: event.Hash(wire),
	}
	window.Fingerprint = event.WindowFingerprint(window, "primary", logical)
	view := &event.ViewEvidence{Through: s.LastSeq, Window: window, History: "different"}
	env := event.Data{Logical: &logical, Digest: event.Digest(logical), View: view}
	const envelope = "request/envelope-recorded"
	corrupt(t, s, envelope, env)
	view.History = s.HistoryDigest()
	view.Version = 1
	corrupt(t, s, envelope, env)
	view.Version = 0
	view.Through--
	batch := ports.CommittedBatch{Events: []ports.EventEnvelope{{Type: envelope, Payload: event.New(envelope, env).Payload}}}
	if s.checkGroup(batch) == nil {
		t.Fatal("stale source tail")
	}
	view.Through++
	apply(t, s, envelope, env)
	apply(t, s, "budget/reserved", event.Data{Attempt: "one", Tokens: 12})
	attempt := event.Data{Attempt: "one", Route: "primary", Wire: wire, Digest: window.WireHash}
	const started = "request/attempt-started"
	corrupt(t, s, started, attempt)
	attempt.Window = &window
	attempt.Price = &ports.Price{InputMicros: 1}
	corrupt(t, s, started, attempt)
	attempt.Price = nil
	s.Reservation++
	corrupt(t, s, started, attempt)
	s.Reservation--
	apply(t, s, started, attempt)

	other := startStep(t)
	env.View = nil
	apply(t, other, envelope, env)
	apply(t, other, "budget/reserved", event.Data{Attempt: "one", Tokens: 12})
	corrupt(t, other, started, attempt)
}

// 即使外层摘要重新计算，通过改动窗口或余额把可发送报文伪装成预检拒绝也必须失败。
func TestPreflightRejectionReplay(t *testing.T) {
	s := startStep(t)
	wire := []byte("{}")
	logical := ports.ModelRequest{Messages: s.Messages, MaxTokens: 8}
	w := ports.WindowEvidence{Window: ports.Window{MaxBytes: 1}, WireBytes: len(wire), WireHash: event.Hash(wire), OutputTokens: 8, Method: ports.TokensUnknown}
	w.Fingerprint = event.WindowFingerprint(w, "primary", logical)
	d := event.Data{Window: &w, Price: &ports.Price{}, Route: "primary", Budget: &event.Budget{SessionLimit: 100, SessionLeft: 100, TurnLimit: 100, TurnLeft: 100}, Reason: "context_length_exceeded"}
	d.Digest = d.RejectionDigest()
	const failed = "request/failed"
	apply(t, s, failed, d)
	w.Window.MaxBytes = 3
	d.Digest = d.RejectionDigest()
	corrupt(t, s, failed, d)
	d.Reason = "budget_exceeded"
	d.Digest = d.RejectionDigest()
	corrupt(t, s, failed, d)
	d.Budget.Hard = true
	corrupt(t, s, failed, d)
	d.Digest = d.RejectionDigest()
	apply(t, s, failed, d)
}

// 同文、同名调用不能替换引用指定的来源。损坏的范围或正文不得进入可交付视图。
func TestContextReadProof(t *testing.T) {
	s := twoToolSteps(t, false)
	idx := len(s.Messages)
	args := func(ref string, offset int) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"reference":%q,"offset":%d,"limit":3}`, ref, offset))
	}
	if s.recordRead(idx, args("invalid", 0), "值") || s.recordRead(idx, args(s.ref(2), 1), "值") || s.recordRead(idx, args(s.ref(2), 0), "假") || s.HasReads() {
		t.Fatal("accepted missing or inconsistent source evidence")
	}
	if !s.recordRead(idx, args(s.ref(5), 3), "值") {
		t.Fatal("valid read failed")
	}
	a := s.ReadAccesses()[0]
	if a.SourceSeq != s.history.Sources[5].Seq || a.SourceSeq == s.history.Sources[2].Seq || a.Offset != 3 || a.Limit != 3 {
		t.Fatal("ambiguous read", a)
	}
}

// 索引达到上限后继续按原始来源计算，重建与不带索引的派生结果必须一致。
func TestContextReferenceIndex(t *testing.T) {
	s := twoToolSteps(t, false)
	for range maxIndexedRefs {
		s.addMessage(ports.Message{Role: "tool", ToolCallID: "a", Content: "same"}, s.LastSeq+1)
	}
	if len(s.history.refs) != maxIndexedRefs {
		t.Fatal("unbounded reference cache")
	}
	direct := *s
	direct.history.refs = nil
	for i, m := range s.Messages {
		if m.Role == "tool" && s.ref(i) != direct.ref(i) {
			t.Fatal("inconsistent reference", i)
		}
	}
}

func TestRefusalBatch(t *testing.T) {
	s := &State{Turn: "prompt", Claim: &ports.QueuedInput{ID: "prompt", ClaimSeq: 7}}
	w := ports.WindowEvidence{Window: ports.Window{MaxBytes: 1}, Method: ports.TokensUnknown, WireBytes: 2, OutputTokens: 8, WireHash: event.Hash([]byte("{}"))}
	w.Fingerprint = event.WindowFingerprint(w, "primary", ports.ModelRequest{MaxTokens: 8})
	d := event.Data{Command: s.Turn, ClaimSeq: 7, Reason: "context_length_exceeded", Code: event.PreflightVersion, Preflight: &event.Preflight{Stage: "window"}, Window: &w, Price: &ports.Price{}, Route: "primary", Budget: &event.Budget{SessionLimit: 100, SessionLeft: 100, TurnLimit: 100, TurnLeft: 100}}
	envelope := func(kind string, data event.Data) ports.EventEnvelope {
		return ports.EventEnvelope{Type: kind, Payload: event.New(kind, data).Payload}
	}
	batch := ports.CommittedBatch{Events: []ports.EventEnvelope{
		envelope("inbox/spliced", event.Data{Command: s.Turn, ClaimSeq: 7, Result: "discard", Reason: d.Reason}), {},
		envelope("turn/ended", event.Data{Status: ports.Failed, Reason: "context_overflow"}),
		envelope("command/executed", event.Data{Status: ports.Failed, Command: s.Turn}),
	}}
	verify := func(want bool) {
		t.Helper()
		d.Digest = d.RejectionDigest()
		batch.Events[1] = envelope("request/failed", d)
		if (d.ValidRejection() && s.checkGroup(batch) == nil) != want {
			t.Fatal("inconsistent refusal batch")
		}
	}
	verify(true)
	w.OutputTokens = 0
	verify(false)
	w.OutputTokens = 8
	d.ClaimSeq++
	verify(false)
	d.ClaimSeq--
	d.Budget.SessionLeft--
	verify(false)
	d.Budget.SessionLeft++
	batch.Events = append(batch.Events, batch.Events[1])
	verify(false)
	batch.Events = batch.Events[:3]
	verify(false)
}
