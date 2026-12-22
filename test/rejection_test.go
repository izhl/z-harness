package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

type reviewAdapter struct {
	*contextModel
	size int
}

func (m reviewAdapter) Prepare(context.Context, ports.ModelRequest) (json.RawMessage, error) {
	return json.RawMessage(`{"body":"` + strings.Repeat("a", m.size) + `"}`), nil
}

// 同一个逻辑请求，比较适配器报文触发窗口与触发引擎硬上限的记录。
func TestReviewWireEvidence(t *testing.T) {
	for _, size := range []int{1024, 8 << 20} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			cfg := options(t)
			m := &contextModel{}
			cfg.Offline = false
			cfg.Model = reviewAdapter{m, size}
			cfg.Window = ports.Window{MaxBytes: 512, Revision: "review"}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			_, err := h.Inject(t.Context(), "sample", ports.InboxEntry{Text: "small"})
			if !errors.Is(err, ports.ErrModelTooLarge) || len(m.requests) != 0 {
				t.Fatal(err, len(m.requests))
			}
			v := replay(t, rt)
			sub, err := h.Subscribe(t.Context(), 0)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			failures, ends := 0, 0
			for range v.LastSeq {
				ev, err := sub.Next(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if ev.Type == "request/attempt-started" || ev.Type == "budget/reserved" {
					t.Fatal(ev.Type)
				}
				if ev.Type == "turn/ended" {
					var d event.Data
					if json.Unmarshal(ev.Payload, &d) != nil || d.Reason != "context_overflow" || d.Status != ports.Failed {
						t.Fatal(d.Reason, d.Status)
					}
					ends++
				}
				if ev.Type != "request/failed" {
					continue
				}
				failures++
				var d event.Data
				if err := json.Unmarshal(ev.Payload, &d); err != nil {
					t.Fatal(err)
				}
				t.Logf("bytes=%d reason=%s route=%q measurement=%t calls=%d", size+11, d.Reason, d.Route, d.Window != nil, len(m.requests))
				stage := "window"
				if size >= event.RequestLimit {
					stage = "wire"
				}
				if !d.ValidRejection() || d.Preflight == nil || d.Preflight.Stage != stage || d.Logical != nil || d.Wire != nil || len(ev.Payload) > 4096 || d.Window == nil || d.Window.WireBytes != size+11 || d.Route != "primary" || d.Window.Window.MaxBytes != 512 || d.Window.Fingerprint == "" {
					t.Error("无法从拒绝事件复算字节超限")
				}
			}
			if failures != 1 || ends != 1 {
				t.Fatal(failures)
			}
		})
	}
}

// 主路由已经发生费用，备用在渲染时失败。不能抹去主尝试或额外预留。
func TestFallbackOverflow(t *testing.T) {
	p := &meteredModel{contextModel: &contextModel{respond: func(int, ports.ModelRequest) (ports.ModelResponse, error) {
		return ports.ModelResponse{}, ports.ErrModelTransport
	}}, tokens: 90}
	f := reviewAdapter{&contextModel{}, 8 << 20}
	cfg := options(t)
	cfg.Model, cfg.Offline, cfg.Failover, cfg.MaxTokens = p, false, f, 8
	cfg.Window = ports.Window{Tokens: 128, Revision: "p"}
	cfg.FailoverWindow = ports.Window{MaxBytes: 512, Revision: "f"}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	_, err := h.Inject(t.Context(), "ask", ports.InboxEntry{Text: "ok"})
	v := replay(t, rt)
	if !errors.Is(err, ports.ErrModelTooLarge) || len(p.requests) != 1 || len(f.requests) != 0 || v.ChargedTokens != 98 {
		t.Fatal(err, len(p.requests), len(f.requests), v.ChargedTokens)
	}
	sub, err := h.Subscribe(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	var failures, attempts int
	for range v.LastSeq {
		ev, err := sub.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		switch ev.Type {
		case "request/attempt-started":
			attempts++
		case "request/failed":
			failures++
			var d event.Data
			if json.Unmarshal(ev.Payload, &d) != nil || !d.ValidRejection() || d.Route != "fallback" || d.Window.Window != cfg.FailoverWindow || d.Basis != "transport" || d.Budget.SessionLimit-d.Budget.SessionLeft != 98 {
				t.Fatal(d)
			}
		}
	}
	if failures != 1 || attempts != 1 {
		t.Fatal(failures, attempts)
	}
}
