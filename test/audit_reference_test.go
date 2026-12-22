package core_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

func auditRef(msg ports.Message) string {
	_, suffix, _ := strings.Cut(msg.Content, "[ref:")
	return strings.TrimSuffix(suffix, "]")
}

func auditRead(ref string, start, size int) ports.ModelResponse {
	return callContext("context_read", fmt.Sprintf(`{"reference":%q,"offset":%d,"limit":%d}`, ref, start, size))
}

// 首截与后续整理都须给模型可用的范围引用。仅持有过滤后全文的哈希无权取回。
func TestAuditReference(t *testing.T) {
	for _, limit := range []int{64, 1024} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			m := &contextModel{}
			cfg := contextSetup(t, m)
			cfg.Context = ports.ContextOptions{Tools: true, ExcerptBytes: 256}
			cfg.MaxToolResultBytes = limit
			var first string
			filtered := strings.Repeat("测", 2000)
			cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) { return "raw", nil }
			cfg.Tools[0].FilterOutput = func(context.Context, ports.TenantID, ports.SessionID, ports.ToolCall, string) (string, error) {
				return filtered, nil
			}
			m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
				switch n {
				case 1:
					return callContext("lookup", "{}"), nil
				case 2:
					first = auditRef(r.Messages[2])
					return auditRead(first, 4500, 9), nil
				case 3:
					return auditRead(fmt.Sprintf("%x", sha256.Sum256([]byte(filtered))), 4500, 9), nil
				}
				return contextDone(), nil
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "one")
			v := replay(t, rt)
			prefix, _, _ := strings.Cut(m.requests[1].Messages[2].Content, "…")
			if first == "" || auditRef(m.requests[3].Messages[2]) != v.Context.References[2] || v.Messages[4].Content != "测测测" || len(prefix) > limit || !utf8.ValidString(prefix) || !strings.HasPrefix(filtered, prefix) || strings.Contains(v.Messages[6].Content, "测") {
				t.Fatal("initial reference, range or output filter mismatch", len(prefix), first, v.Messages[4].Content, v.Messages[6].Content)
			}
			input(t, h, "two")
			next := auditRef(m.requests[4].Messages[2])
			if next == "" || next != replay(t, rt).Context.References[2] {
				t.Fatal("stale reference after new turn", next)
			}
		})
	}
}

// 读回结果已持久化，下一请求尚未派发时撤权，包含敏感内容的新交付均须停止。
func TestAuditReadRevoked(t *testing.T) {
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.Context = ports.ContextOptions{Tools: true, ExcerptBytes: 256}
	cfg.MaxToolResultBytes = 1024
	cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
		return strings.Repeat("a", 4500) + "sensitive", nil
	}
	var revoked atomic.Bool
	var results, reads atomic.Int32
	cfg.Observer = contextObserver(func(o ports.Observation) {
		if o.Type == "tool/result-committed" && results.Add(1) == 2 {
			revoked.Store(true)
		}
	})
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" {
			reads.Add(1)
			if revoked.Load() {
				return ports.ErrDenied
			}
		}
		return nil
	}
	m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
		switch n {
		case 1:
			return callContext("lookup", "{}"), nil
		case 3:
			return auditRead(auditRef(r.Messages[2]), 4500, 9), nil
		}
		return contextDone(), nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "one")
	sub, err := h.Subscribe(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if _, err = sub.Next(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err = h.Inject(t.Context(), "two", ports.InboxEntry{Text: "two"})
	if !revoked.Load() || reads.Load() < 2 || len(m.requests) != 3 || err == nil {
		t.Fatal("read revocation ignored", reads.Load(), len(m.requests), err)
	}
	if ev, err := sub.Next(t.Context()); !errors.Is(err, ports.ErrDenied) || len(ev.Payload) != 0 {
		t.Fatal("cached event", err)
	}
	if v, err := rt.Replay(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrDenied) || len(v.Messages) != 0 {
		t.Fatal("replay", err)
	}
	if err = h.Dispose(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = rt.Resume(t.Context(), session.TenantID, session.SessionID); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("resume", err)
	}
	revoked.Store(false)
	if v := replay(t, rt); v.Messages[6].Content != "sensitive" {
		t.Fatal("expected a committed read")
	}
}

func TestAuditDerivative(t *testing.T) {
	for _, mode := range []string{"allowed", "deny-range", "deny-clipped", "revoke-source"} {
		t.Run(mode, func(t *testing.T) { checkDerivative(t, mode) })
	}
}

func checkDerivative(t *testing.T, mode string) {
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.Context = ports.ContextOptions{Tools: true, ExcerptBytes: 64}
	cfg.MaxToolResultBytes = 1024
	if mode == "deny-clipped" {
		cfg.MaxToolResultBytes = 128
	}
	denyRange := strings.HasPrefix(mode, "deny-")
	cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
		return strings.Repeat("a", 4820) + "sensitive" + strings.Repeat("b", 500), nil
	}
	var revoked atomic.Bool
	var source atomic.Uint64
	var denied atomic.Int32
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" {
			source.CompareAndSwap(0, uint64(a.SourceSeq))
			if uint64(a.SourceSeq) != source.Load() || a.SourceSessionID != session.SessionID || a.ToolCallID != "original" {
				t.Error("lost root source", a)
			}
			if revoked.Load() && (mode == "revoke-source" || denyRange && a.Offset == 4820 && a.Limit == 9) {
				denied.Add(1)
				return ports.ErrDenied
			}
		}
		return nil
	}
	m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
		switch n {
		case 1:
			resp := callContext("lookup", "{}")
			resp.ToolCalls[0].ID = "original"
			return resp, nil
		case 3:
			return auditRead(auditRef(r.Messages[2]), 4500, 500), nil
		case 5:
			return auditRead(auditRef(r.Messages[2]), 4820, 9), nil
		case 6:
			return auditRead(auditRef(r.Messages[6]), 320, 9), nil
		}
		return contextDone(), nil
	}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "one")
	input(t, h, "two")
	revoked.Store(true)
	_, err := h.Inject(t.Context(), "three", ports.InboxEntry{Text: "third"})
	if mode == "revoke-source" {
		if err == nil || denied.Load() == 0 || len(m.requests) != 4 {
			t.Fatal("reused revoked source", err, len(m.requests))
		}
		return
	}
	if err != nil || len(m.requests) != 7 {
		t.Fatal(err, len(m.requests))
	}
	for _, r := range m.requests[5:] {
		got := r.Messages[len(r.Messages)-1].Content
		if (got == "sensitive") != (mode == "allowed") {
			t.Fatal("direct/derived access mismatch", got)
		}
	}
	if denyRange && denied.Load() != 2 {
		t.Fatal("unverified range", denied.Load())
	}
}

// 父结果读回后形成分支。分支能使用自己的引用，不能靠另一个会话 ID 绕过根范围撤权。
func TestContextReadFork(t *testing.T) {
	ctx := t.Context()
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.AuthorizeControl = withFork(t).AuthorizeControl
	cfg.Context = ports.ContextOptions{Tools: true}
	cfg.MaxToolResultBytes = 64
	var revoked atomic.Bool
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		// 分叉时另行核验普通结果原文，读回仍须精确匹配 4500+9。
		seed := a.Offset == 0 && a.Limit == 6000 && a.ToolCallID == "reused"
		part := a.Offset == 4500 && a.Limit == 9
		if a.Operation == "read" && (a.SourceSessionID != session.SessionID || !seed && !part || revoked.Load()) {
			return ports.ErrDenied
		}
		return nil
	}
	m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
		switch n {
		case 1:
			return callContext("lookup", "{}"), nil
		case 2:
			return auditRead(auditRef(r.Messages[2]), 4500, 9), nil
		}
		return contextDone(), nil
	}
	rt := runtimeFor(t, cfg)
	input(t, create(t, rt), "parent")
	p := replay(t, rt)
	command := forkCommand("child", p.LastSeq)
	id := submit(t, rt, command).ChildSessionID
	child, err := rt.Resume(ctx, session.TenantID, id)
	if err != nil {
		t.Fatal(err)
	}
	c, err := rt.Replay(ctx, session.TenantID, id)
	if err != nil || c.Messages[4].Content != "测测测" || auditRef(c.Context.Messages[2]) != c.Context.References[2] || c.Context.References[2] == p.Context.References[2] {
		t.Fatal("invalid seed or reference", err)
	}
	revoked.Store(true)
	if _, err = rt.Replay(ctx, session.TenantID, id); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("fork replay", err)
	}
	if _, err = child.Inject(ctx, "continue", ports.InboxEntry{Text: "continue"}); !errors.Is(err, ports.ErrDenied) || len(m.requests) != 3 {
		t.Fatal("fork send", err)
	}
	if _, err = rt.SubmitControl(ctx, forkCommand("new-child", p.LastSeq)); !errors.Is(err, ports.ErrDenied) {
		t.Fatal("new fork", err)
	}
}

// 在包含读回内容的尝试结束时撤权。备用路由不能沿用主路由的读取许可。
func TestContextReadFailover(t *testing.T) {
	m, fallback := &contextModel{}, &contextModel{}
	cfg := contextSetup(t, m)
	cfg.Failover = fallback
	cfg.Context = ports.ContextOptions{Tools: true}
	cfg.MaxToolResultBytes = 64
	var revoked atomic.Bool
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Operation == "read" && revoked.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	m.respond = func(n int, r ports.ModelRequest) (ports.ModelResponse, error) {
		switch n {
		case 1:
			return callContext("lookup", "{}"), nil
		case 2:
			return auditRead(auditRef(r.Messages[2]), 4500, 9), nil
		}
		if r.Messages[4].Content != "测测测" {
			t.Error("missing read")
		}
		revoked.Store(true)
		return ports.ModelResponse{}, ports.ErrModelTransport
	}
	rt := runtimeFor(t, cfg)
	_, err := create(t, rt).Inject(t.Context(), "one", ports.InboxEntry{Text: "one"})
	if !errors.Is(err, ports.ErrDenied) || len(m.requests) != 3 || len(fallback.requests) != 0 {
		t.Fatal(err, len(m.requests), len(fallback.requests))
	}
	revoked.Store(false)
	if v := replay(t, rt); v.ChargedTokens == 0 || v.Status != ports.Failed {
		t.Fatal("lost settlement", v.Status)
	}
}
