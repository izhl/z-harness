package core_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestReview26Summary(t *testing.T) { checkDelivery(t, false) }
func TestReview26Excerpt(t *testing.T) { checkDelivery(t, true) }

const deliverySummary = "synthetic approved summary"

func checkDelivery(t *testing.T, excerpt bool) {
	ctx := t.Context()
	m := &contextModel{}
	cfg := contextSetup(t, m)
	if excerpt {
		cfg.Context.ExcerptBytes = 128
	}
	var revoked atomic.Bool
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" {
			if a.SourceSessionID != session.SessionID || a.SourceSeq == 0 || a.ToolCallID != "reused" || a.Offset != 0 || a.Limit != 6000 {
				t.Errorf("wrong root %+v", a)
			}
			if revoked.Load() {
				return ports.ErrDenied
			}
		}
		return nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "one")
	n, next := 2, ports.CommandID("two")
	if excerpt {
		input(t, h, "two")
		n, next = 3, "three"
	} else {
		v := replay(t, rt)
		if _, err := h.(api.ContextEditor).EditContext(ctx, ports.ContextEdit{ExpectedSeq: v.LastSeq, Reference: v.Context.References[2], Summary: deliverySummary}); err != nil {
			t.Fatal(err)
		}
	}
	v := replay(t, rt)
	text := v.Context.Messages[2].Content
	if v.Context.Version != 1 || !strings.Contains(text, v.Context.References[2]) ||
		excerpt && (len(m.requests) != 3 || m.requests[2].Messages[2].Content != text || !strings.HasPrefix(text, strings.Repeat("测", 42)+" …")) ||
		!excerpt && !strings.HasPrefix(text, deliverySummary) {
		t.Fatal("wrong view", v.Context.Version)
	}

	// 缓存到变更前一帧后撤权。拒绝不能推进游标，恢复后应交付同一条变更。
	sub, err := h.Subscribe(ctx, v.Context.LastEdit-2)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if _, err = sub.Next(ctx); err != nil {
		t.Fatal(err)
	}
	revoked.Store(true)
	if got, err := rt.Replay(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrDenied) || len(got.Messages)+len(got.Context.Messages) != 0 {
		t.Fatal("replay", err)
	}
	if e, err := sub.Next(ctx); !errors.Is(err, ports.ErrDenied) || len(e.Payload) != 0 {
		t.Fatal("cached edit", err)
	}
	if old, err := h.Inject(ctx, "one", ports.InboxEntry{Text: "原始约束one"}); !errors.Is(err, ports.ErrDenied) || old != (ports.CommandReceipt{}) {
		t.Fatal("receipt", err)
	}
	if r, err := h.Inject(ctx, next, ports.InboxEntry{Text: "ok"}); !errors.Is(err, ports.ErrDenied) || r != (ports.CommandReceipt{}) || len(m.requests) != n {
		t.Fatal("request", err)
	}
	if err = h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Resume(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("resume", err)
	}
	revoked.Store(false)
	if e, err := sub.Next(ctx); err != nil || e.Seq != v.Context.LastEdit || e.Type != "context/compaction-applied" {
		t.Fatal("cursor", err, e.Seq)
	}
	if err = rt.Close(ctx); err != nil {
		t.Fatal(err)
	}
	missing := cfg
	missing.AuthorizeContext = nil
	if _, err = runtimeFor(t, missing).Replay(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("missing callback", err)
	}
	rt = runtimeFor(t, cfg)
	h, err = rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	input(t, h, "one")
	input(t, h, string(next))
	if len(m.requests) != n+1 || m.requests[n].Messages[2].Content != text {
		t.Fatal("unexpected resumed view")
	}
}

// 合成词表将每 100 个连续 x 记为一个 Token，其余每字节一个。
type reviewWeighted struct {
	*contextModel
	counts, sizes []int
}

func (m *reviewWeighted) CountInputTokens(_ context.Context, w json.RawMessage) (int, error) {
	n := len(w) - 99*bytes.Count(w, []byte(strings.Repeat("x", 100)))
	m.counts = append(m.counts, n)
	m.sizes = append(m.sizes, len(w))
	return n, nil
}

func checkMeasuredView(t *testing.T, v ports.ReplayView, req ports.ModelRequest, tokens int) {
	t.Helper()
	wire, err := json.Marshal(req)
	e := v.Context.Evidence
	if err != nil || v.Context.Version != 1 || e == nil || e.InputTokens != tokens || e.OutputTokens != 8 ||
		e.WireBytes != len(wire) || e.WireHash != fmt.Sprintf("%x", sha256.Sum256(wire)) {
		t.Fatal("wrong final request", e, err)
	}
}

func TestReview26Combo(t *testing.T) {
	for _, skip := range []bool{false, true} {
		t.Run(fmt.Sprintf("protectA_%t", skip), func(t *testing.T) {
			m := &reviewWeighted{contextModel: &contextModel{}}
			cfg := contextSetup(t, m.contextModel)
			cfg.Model = m
			cfg.Window = ports.Window{Tokens: 3620, Revision: "test"}
			cfg.MaxTokens = 8
			i := 0
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
				i++
				if i == 1 {
					return strings.Repeat("x", 5000), nil
				}
				return strings.Repeat("b", 500), nil
			}
			m.respond = func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
				if n == 1 || n == 3 || n == 5 {
					res := callContext("lookup", "{}")
					res.ToolCalls[0].ID = fmt.Sprintf("lookup-%d", n)
					return res, nil
				}
				return contextDone(), nil
			}
			cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
				if skip && a.Operation == "excerpt" && a.ToolCallID == "lookup-1" {
					return ports.ErrDenied
				}
				return nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			for _, s := range []string{"one", "two", "three"} {
				input(t, h, s)
			}
			m.counts, m.sizes = nil, nil
			res, err := h.Inject(t.Context(), "four", ports.InboxEntry{Text: strings.Repeat("z", 2000)})
			t.Logf("skip=%v sends=%d counts=%v status=%v err=%v", skip, len(m.requests), m.counts, res.Status, err)
			if err != nil || res.Status != ports.Completed || len(m.requests) != 7 {
				t.Fatal("feasible B+C skipped")
			}
			req := m.requests[6]
			v := replay(t, rt)
			checkMeasuredView(t, v, req, 3577)
			if len(req.Messages) != 13 || len(m.counts) < 5 || len(m.counts) > 26 ||
				m.counts[0] != 3915 || slices.Contains(m.counts, 3998) == skip || !slices.Contains(m.counts, 3746) ||
				m.counts[len(m.counts)-1] != 3577 || !slices.Contains(m.counts[:len(m.counts)-1], 3577) {
				t.Fatal("wrong measurements", m.counts)
			}
			for j, i := range []int{2, 6, 10} {
				got := req.Messages[i]
				expected := fmt.Sprintf("lookup-%d", 2*j+1)
				if got.Role != "tool" || got.ToolCallID != expected || req.Messages[i-1].ToolCalls[0].ID != expected ||
					got.Content != v.Context.Messages[i].Content || j == 0 && got.Content != strings.Repeat("x", 5000) ||
					j > 0 && got.Content != strings.Repeat("b", 256)+" … [ref:"+v.Context.References[i]+"]" {
					t.Fatalf("wrong result pairing or selection at %d", i)
				}
			}
		})
	}
}

func TestReview26BothWindows(t *testing.T) {
	for _, n := range []int{0, 20000} {
		t.Run(fmt.Sprintf("tokens_%d", n), func(t *testing.T) {
			m := &reviewWeighted{contextModel: &contextModel{}}
			cfg := contextSetup(t, m.contextModel)
			cfg.Model = m
			cfg.Window = ports.Window{Tokens: n, MaxBytes: 8192, Revision: "test"}
			cfg.MaxTokens = 8
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) { return strings.Repeat("x", 5000), nil }
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "one")
			m.counts, m.sizes = nil, nil
			res, err := h.Inject(t.Context(), "two", ports.InboxEntry{Text: strings.Repeat("z", 3200)})
			t.Logf("tokens=%d sends=%d counts=%v bytes=%v status=%v err=%v", n, len(m.requests), m.counts, m.sizes, res.Status, err)
			if err != nil || res.Status != ports.Completed || len(m.requests) != 3 ||
				!slices.Equal(m.counts, []int{3639, 3722, 3722}) || !slices.Equal(m.sizes, []int{8589, 3920, 3920}) {
				t.Fatal("refused byte correction despite token headroom")
			}
			checkMeasuredView(t, replay(t, rt), m.requests[2], 3722)
		})
	}
}
