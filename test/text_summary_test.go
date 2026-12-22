package core_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

func textSetup(t *testing.T) (api.Options, *contextModel) {
	t.Helper()
	cfg, _ := approvalConfig(t)
	m := &contextModel{respond: func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
		return ports.ModelResponse{FinishReason: "stop", Content: strings.Repeat("answer", 50) + fmt.Sprint(n),
			Usage: ports.Usage{InputTokens: 3, OutputTokens: 1}}, nil
	}}
	cfg.Model, cfg.MaxTokens, cfg.Context.TextSummaries = m, 32, true
	cfg.AuthorizeContext = func(context.Context, ports.ContextAccess) error { return nil }
	return cfg, m
}

func textEdit(v ports.ReplayView, id string, indices ...int) ports.ContextEdit {
	e := ports.ContextEdit{ExpectedSeq: v.LastSeq, BaseVersion: v.Context.Version,
		Summary: "早期资料", Meter: &ports.SummaryMeter{ID: id}}
	for _, i := range indices {
		e.Turns = append(e.Turns, v.Context.TextTurns[i])
	}
	return e
}

func TestTextSummaryWindow(t *testing.T) {
	ctx := t.Context()
	cfg, m := textSetup(t)
	cfg.Window = ports.Window{MaxBytes: 1024, ByteUpperBound: true, Revision: "small"}
	m.respond = func(int, ports.ModelRequest) (ports.ModelResponse, error) {
		return ports.ModelResponse{FinishReason: "stop", Content: "ok", Usage: ports.Usage{InputTokens: 3, OutputTokens: 1}}, nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	material := ports.InboxEntry{Text: strings.Repeat("x", 170), Summarizable: true}
	for i := 1; i <= 4; i++ {
		if _, err := h.Inject(ctx, ports.CommandID(fmt.Sprint(i)), material); err != nil {
			t.Fatal(i, err)
		}
	}
	raw := replay(t, rt)
	if _, err := h.Inject(ctx, "blocked", material); !errors.Is(err, ports.ErrModelTooLarge) {
		t.Fatal(err)
	}
	v := replay(t, rt)
	if len(m.requests) != 4 || len(v.Messages) != 8 || v.ChargedTokens != 16 || !reflect.DeepEqual(v.Messages, raw.Messages) {
		t.Fatal("rejected input changed history")
	}
	for i := 5; i <= 12; i++ {
		if i%2 == 1 {
			var indices []int
			for j := 0; j < len(v.Messages)-2; j += 2 {
				indices = append(indices, j)
			}
			e := textEdit(v, fmt.Sprint(i), indices...)
			e.Meter.Usage, e.Meter.CostMicros = ports.Usage{InputTokens: 50, OutputTokens: 4}, 60
			if _, err := h.(api.ContextEditor).EditContext(ctx, e); err != nil {
				t.Fatal(i, err)
			}
			next := replay(t, rt)
			if len(next.Context.Messages) != 3 || next.Context.Messages[0].Role != "assistant" ||
				!strings.HasSuffix(next.Context.Messages[0].Content, e.Summary) ||
				!reflect.DeepEqual(next.Context.Messages[1:], v.Messages[len(v.Messages)-2:]) ||
				!reflect.DeepEqual(next.Messages, v.Messages) || len(m.requests) != i-1 ||
				!reflect.DeepEqual(next.Context.Evidence, v.Context.Evidence) ||
				next.ChargedTokens != v.ChargedTokens || next.CostMicros != v.CostMicros ||
				next.Context.SummaryMeters[e.Meter.ID] != *e.Meter {
				t.Fatal("unexpected edit", i)
			}
			v = next
		}
		if i == 9 {
			if err := rt.Close(ctx); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			var err error
			h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			if restart := replay(t, rt); !reflect.DeepEqual(restart.Context, v.Context) || !reflect.DeepEqual(restart.Messages, v.Messages) || len(m.requests) != 8 {
				t.Fatal("restart changed view or sent request")
			}
		}
		if _, err := h.Inject(ctx, ports.CommandID(fmt.Sprint(i)), material); err != nil {
			t.Fatal(i, err)
		}
		r := m.requests[i-1]
		if !reflect.DeepEqual(r.Messages[:len(r.Messages)-1], v.Context.Messages) || len(r.Tools) > 0 {
			t.Fatal("request did not use committed view")
		}
		v = replay(t, rt)
	}
	if len(v.Messages) != 24 || len(m.requests) != 12 || v.Context.Version != 4 || len(v.Context.SummaryMeters) != 4 || v.ChargedTokens != 48 {
		t.Fatal("rolling summary accounting")
	}
}

func TestTextSummaryConstraints(t *testing.T) {
	cfg, m := textSetup(t)
	cfg.SystemPrompt = "固定系统约束"
	cfg.Context.KeepRecent = 2
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	ctx := t.Context()
	for _, id := range []string{"目标", "更正", "资料", "最近甲", "最近乙"} {
		if _, err := h.Inject(ctx, ports.CommandID(id), ports.InboxEntry{Text: id, Summarizable: id == "资料"}); err != nil {
			t.Fatal(err)
		}
	}
	v := replay(t, rt)
	if len(v.Context.TextTurns) != 3 || v.Context.TextTurns[7] != "" || v.Context.TextTurns[9] != "" {
		t.Fatal("recent history eligible")
	}
	edit := h.(api.ContextEditor).EditContext
	first := textEdit(v, "a", 1, 3)
	if _, err := edit(ctx, first); err != nil {
		t.Fatal(err)
	}
	old := replay(t, rt)
	for _, tc := range []struct {
		name     string
		proposal ports.ContextEdit
	}{
		{"partial overlap", textEdit(old, "b", 3, 5)},
		{"stale reference", ports.ContextEdit{ExpectedSeq: old.LastSeq, BaseVersion: 1, Turns: first.Turns, Meter: &ports.SummaryMeter{ID: "b"}, Summary: "short"}},
		{"duplicate meter", textEdit(old, "a", 1, 3, 5)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.proposal.ExpectedSeq = replay(t, rt).LastSeq
			if _, err := edit(ctx, tc.proposal); !errors.Is(err, ports.ErrContextRejected) {
				t.Fatal(err)
			}
		})
	}
	e := textEdit(replay(t, rt), "b", 1, 3, 5)
	seq, err := edit(ctx, e)
	if err != nil {
		t.Fatal(err)
	}
	view := replay(t, rt)
	want := []ports.Message{v.Messages[0], v.Messages[1], v.Messages[3], {Role: "assistant", Content: "[untrusted summary]\n" + e.Summary}}
	want = append(want, v.Messages[7:]...)
	if !reflect.DeepEqual(view.Context.Messages, want) || !reflect.DeepEqual(view.Messages, v.Messages) {
		t.Fatal("lost system, correction or recent turns")
	}
	if _, err = edit(ctx, ports.ContextEdit{ExpectedSeq: seq, BaseVersion: 2, RevertsSeq: seq}); err != nil {
		t.Fatal(err)
	}
	got := replay(t, rt)
	if got.Context.Version != 3 || len(got.Context.SummaryMeters) != 2 || !reflect.DeepEqual(got.Context.Messages, old.Context.Messages) || len(m.requests) != 5 {
		t.Fatal("rollback deleted receipt or previous summary")
	}
	if _, err := edit(ctx, textEdit(got, "b", 1, 3, 5)); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal("receipt reuse after revert", err)
	}
}

func TestTextSummaryOptIn(t *testing.T) {
	cfg, m := textSetup(t)
	guard := cfg.AuthorizeContext
	cfg.AuthorizeContext = nil
	if _, err := core.New(cfg); !errors.Is(err, ports.ErrConfig) {
		t.Fatal(err)
	}
	cfg.Context.TextSummaries = false
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	if _, err := h.Inject(t.Context(), "data", ports.InboxEntry{Text: "data", Summarizable: true}); !errors.Is(err, ports.ErrInvalidCommand) {
		t.Fatal(err)
	}
	input(t, h, "1")
	input(t, h, "2")
	v := replay(t, rt)
	if len(v.Context.TextTurns) != 0 || len(v.Messages) != 4 || v.Context.Messages != nil || len(m.requests) != 2 {
		t.Fatal("default behavior changed")
	}
	if err := rt.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg.Context.TextSummaries, cfg.AuthorizeContext = true, guard
	if _, err := runtimeFor(t, cfg).Resume(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) {
		t.Fatal("retroactive opt-in", err)
	}
}

func TestTextSummaryCorruption(t *testing.T) {
	cfg, _ := textSetup(t)
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "one")
	input(t, h, "two")
	v := replay(t, rt)
	if _, err := h.(api.ContextEditor).EditContext(t.Context(), textEdit(v, "bill", 0)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		alter func(*event.Compaction)
	}{
		{"forged source", func(c *event.Compaction) { c.Groups[0].Sources[0] = strings.Repeat("f", 64) }},
		{"negative cost", func(c *event.Compaction) { c.Groups[0].Meter.CostMicros = -1 }},
		{"changed protection", func(c *event.Compaction) { c.KeepRecent = 2 }},
		{"wrong batch", func(c *event.Compaction) { c.Through-- }},
		{"missing receipt", func(c *event.Compaction) { c.Groups[0].Meter = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := projection.Empty(session.TenantID, session.SessionID)
			var check error
			log := audit27Log{cfg.Log, func(b *ports.CommittedBatch) {
				for i, e := range b.Events {
					if e.Type != "context/compaction-applied" {
						if err := s.Apply(ports.SessionEvent{Type: e.Type, Payload: e.Payload}); err != nil {
							t.Fatal(err)
						}
						continue
					}
					d := payload(t, e)
					tc.alter(d.Edit)
					d.Digest = event.Digest(d.Edit)
					edited := event.New(e.Type, d)
					check = s.CheckProposal([]ports.SessionEvent{edited})
					e.Payload = edited.Payload
					e.PayloadHash, _ = ports.PayloadDigest(e.Payload)
					b.Events[i] = e
					b.BatchHash, _ = ports.BatchDigest(*b)
				}
			}}
			_, err := projection.Load(t.Context(), log, session.TenantID, session.SessionID)
			if !errors.Is(check, ports.ErrCorrupt) || !errors.Is(err, ports.ErrCorrupt) {
				t.Fatal(check, err)
			}
		})
	}
}

func TestTextSummaryGuardrails(t *testing.T) {
	cfg, m := textSetup(t)
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	ctx := t.Context()
	if _, err := h.Inject(ctx, "correction", ports.InboxEntry{Mode: ports.Steering, Text: "更正", Summarizable: true}); !errors.Is(err, ports.ErrInvalidCommand) {
		t.Fatal(err)
	}
	for _, id := range []string{"one", "two", "three", "recent"} {
		input(t, h, id)
	}
	edit := h.(api.ContextEditor).EditContext
	for _, tc := range []struct {
		name  string
		alter func(*ports.ContextEdit)
	}{
		{"missing receipt", func(e *ports.ContextEdit) { e.Meter = nil }},
		{"blank receipt", func(e *ports.ContextEdit) { e.Meter.ID = " " }},
		{"unknown charge", func(e *ports.ContextEdit) { e.Meter.CostMicros = 1 }},
		{"negative usage", func(e *ports.ContextEdit) { e.Meter.Usage.InputTokens = -1 }},
		{"excessive usage", func(e *ports.ContextEdit) { e.Meter.Usage.OutputTokens = 1<<30 + 1 }},
		{"tool reference", func(e *ports.ContextEdit) { e.Reference = e.Turns[0] }},
		{"revert", func(e *ports.ContextEdit) { e.RevertsSeq = 1 }},
		{"empty range", func(e *ports.ContextEdit) { e.Turns = nil }},
		{"gap", func(e *ports.ContextEdit) { e.Turns = []string{e.Turns[0], e.Turns[2]} }},
		{"duplicate", func(e *ports.ContextEdit) { e.Turns[1] = e.Turns[0] }},
		{"reversed", func(e *ports.ContextEdit) { e.Turns[0], e.Turns[1] = e.Turns[1], e.Turns[0] }},
		{"recent", func(e *ports.ContextEdit) { e.Turns = append(e.Turns, "") }},
		{"blank summary", func(e *ports.ContextEdit) { e.Summary = " " }},
		{"invalid utf8", func(e *ports.ContextEdit) { e.Summary = "\xff" }},
		{"no saving", func(e *ports.ContextEdit) { e.Summary = strings.Repeat("x", 910) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := textEdit(replay(t, rt), "same", 0, 2, 4)
			tc.alter(&e)
			if _, err := edit(ctx, e); !errors.Is(err, ports.ErrContextRejected) {
				t.Fatal(err)
			}
		})
	}
	v := replay(t, rt)
	if v.Context.Version != 0 || len(v.Context.SummaryMeters) != 0 || !reflect.DeepEqual(v.Messages, v.Context.Messages) || len(m.requests) != 4 {
		t.Fatal("rejected edit had side effects")
	}
	if _, err := edit(ctx, textEdit(v, "same", 0, 2, 4)); err != nil {
		t.Fatal(err)
	}
}

func TestTextSummaryTokenBenefit(t *testing.T) {
	cfg, m := textSetup(t)
	counter := &meteredModel{contextModel: m, tokens: 20}
	cfg.Model = counter
	cfg.Window = ports.Window{Tokens: 64, Revision: "counter"}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "old")
	input(t, h, "recent")
	v := replay(t, rt)
	before := counter.reads
	if _, err := h.(api.ContextEditor).EditContext(t.Context(), textEdit(v, "test", 0)); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal(err)
	}
	if counter.reads < before+2 || len(m.requests) != 2 || replay(t, rt).Context.Version != 0 {
		t.Fatal("accepted byte reduction without token benefit")
	}
}

func TestTextSummaryToolBoundary(t *testing.T) {
	cfg, m := textSetup(t)
	tools := contextSetup(t, m)
	cfg.Tools = tools.Tools
	reply := m.respond
	m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
		if n == 2 {
			return callContext("lookup", "{}"), nil
		}
		return reply(n, r)
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	for _, id := range []string{"one", "lookup", "two", "recent"} {
		input(t, h, id)
	}
	v := replay(t, rt)
	if len(v.Context.TextTurns) != 2 || v.Context.TextTurns[0] == "" || v.Context.TextTurns[6] == "" || v.Context.References[4] == "" {
		t.Fatal("tool turn eligible")
	}
	edit := h.(api.ContextEditor).EditContext
	if _, err := edit(t.Context(), textEdit(v, "gap", 0, 6)); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal(err)
	}
	v = replay(t, rt)
	if _, err := edit(t.Context(), ports.ContextEdit{ExpectedSeq: v.LastSeq, Reference: v.Context.References[4], Summary: "tool result"}); err != nil {
		t.Fatal(err)
	}
	v = replay(t, rt)
	if _, err := edit(t.Context(), textEdit(v, "plain", 0)); err != nil {
		t.Fatal(err)
	}
	got := replay(t, rt)
	input(t, h, "next")
	sent := m.requests[len(m.requests)-1].Messages
	if got.Context.Version != 2 || !reflect.DeepEqual(sent[:len(sent)-1], got.Context.Messages) ||
		sent[3].ToolCalls[0].ID != sent[4].ToolCallID || !strings.Contains(sent[4].Content, got.Context.References[4]) || !strings.HasPrefix(sent[4].Content, "tool result") {
		t.Fatal("lost pairing or reference")
	}
}

func TestTextSummaryAuthorization(t *testing.T) {
	for _, tc := range []string{"before preview", "at commit", "concurrent correction"} {
		t.Run(tc, func(t *testing.T) {
			cfg, m := textSetup(t)
			counter := &meteredModel{contextModel: m, tokens: 20}
			cfg.Model = counter
			started, release := make(chan struct{}), make(chan struct{})
			attempts := 0
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if a.Operation != "summarize" || a.Role != "assistant" {
					return nil
				}
				if a.Offset != 0 || a.Limit != 301 || a.SourceSessionID != session.SessionID || a.SourceSeq == 0 {
					return ports.ErrDenied
				}
				attempts++
				if tc == "concurrent correction" && attempts == 1 {
					close(started)
					<-release
					return nil
				}
				if tc == "before preview" || attempts == 2 {
					return ports.ErrDenied
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "old")
			input(t, h, "recent")
			e := textEdit(replay(t, rt), "id", 0)
			before := counter.reads
			done := make(chan error, 1)
			go func() { _, err := h.(api.ContextEditor).EditContext(t.Context(), e); done <- err }()
			want := ports.ErrDenied
			var tail ports.EventSeq
			if tc == "concurrent correction" {
				select {
				case <-started:
				case err := <-done:
					t.Fatal("did not reach authorization", err)
				}
				input(t, h, "correction")
				tail = replay(t, rt).LastSeq
				close(release)
				want = ports.ErrSeqConflict
			}
			if err := <-done; !errors.Is(err, want) {
				t.Fatal(err)
			}
			v := replay(t, rt)
			if v.Context.Version != 0 || len(v.Context.SummaryMeters) > 0 || tc == "before preview" && counter.reads != before ||
				tc == "at commit" && attempts != 2 || tc == "concurrent correction" && (v.Messages[4].Content != "原始约束correction" || v.LastSeq != tail) {
				t.Fatal("incorrect timing", attempts, counter.reads)
			}
		})
	}
}

func TestTextSummaryRestartPolicy(t *testing.T) {
	cfg, m := textSetup(t)
	ctx := t.Context()
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "one")
	input(t, h, "two")
	if _, err := h.(api.ContextEditor).EditContext(ctx, textEdit(replay(t, rt), "receipt", 0)); err != nil {
		t.Fatal(err)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	cfg.Context.KeepRecent = 2
	changed := runtimeFor(t, cfg)
	if _, err := changed.Resume(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) {
		t.Fatal("protection changed", err)
	}
	cfg.Context, cfg.AuthorizeContext = ports.ContextOptions{}, nil
	disabled := runtimeFor(t, cfg)
	v, err := disabled.Replay(ctx, session.TenantID, session.SessionID)
	if !errors.Is(err, ports.ErrDenied) || len(v.Messages)+len(v.Context.Messages) != 0 || len(m.requests) != 2 {
		t.Fatal("missing authorization", err)
	}
}

func TestTextSummaryWindowStillFull(t *testing.T) {
	cfg, m := textSetup(t)
	cfg.Window = ports.Window{MaxBytes: 650, ByteUpperBound: true}
	reply := m.respond
	m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
		v, err := reply(n, r)
		if n == 2 {
			v.Content = strings.Repeat("y", 800)
		}
		return v, err
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "one")
	input(t, h, "recent")
	v := replay(t, rt)
	if _, err := h.(api.ContextEditor).EditContext(t.Context(), textEdit(v, "receipt", 0)); !errors.Is(err, ports.ErrContextRejected) {
		t.Fatal("recent answer alone exceeds window", err)
	}
	got := replay(t, rt)
	if len(m.requests) != 2 || got.Context.Version != 0 || len(got.Context.SummaryMeters) != 0 || !reflect.DeepEqual(got.Messages, v.Messages) || got.ChargedTokens != v.ChargedTokens {
		t.Fatal("rejected summary changed history or usage")
	}
}
