// 只用公开接口读写两类旧失败记录。候选续写时先从订阅核对旧证据。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

const tenant = "local"

func check(err error) {
	if err != nil {
		panic(err)
	}
}

type model struct {
	sends       int
	wantHistory bool
	variance    bool
}

func (*model) Prepare(_ context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	// 首次请求带可变协议开销。后续请求携带全部历史，但无需重复首轮开销。
	var size int
	switch r.Messages[len(r.Messages)-1].Content {
	case "budget":
		size = 500
	case "wire":
		size = 8 << 20
	}
	return json.Marshal(struct {
		ports.ModelRequest
		Padding string `json:"padding,omitempty"`
	}{r, strings.Repeat("x", size)})
}

func (m *model) Send(_ context.Context, wire json.RawMessage, start func() error) (ports.ModelResponse, error) {
	var r ports.ModelRequest
	check(json.Unmarshal(wire, &r))
	if m.variance {
		m.sends++
		check(start())
		return ports.ModelResponse{FinishReason: "stop", Content: "ok", Usage: ports.Usage{InputTokens: 1 << 20, OutputTokens: 1}}, nil
	}
	// 父会话和分叉都应带上历史输入，未接纳报文的会话只有本轮输入。
	if m.wantHistory {
		if len(r.Messages) != 2 || r.Messages[0].Content != "budget" {
			panic("missing accepted history in request")
		}
		r.Messages = r.Messages[1:]
	}
	if len(r.Messages) != 1 || r.Messages[0].Content != "ok" {
		panic("invalid resumed request")
	}
	check(start())
	m.sends++
	return ports.ModelResponse{FinishReason: "stop", Content: "continued"}, nil
}

func replay(ctx context.Context, rt api.Runtime, id ports.SessionID) ports.ReplayView {
	view, err := rt.Replay(ctx, tenant, id)
	check(err)
	return view
}

func reject(ctx context.Context, rt api.Runtime, id ports.SessionID, want error) {
	h, err := rt.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: id})
	check(err)
	got, err := h.Inject(ctx, ports.CommandID(id), ports.InboxEntry{Text: string(id)})
	if !errors.Is(err, want) || got.Status != ports.Failed {
		panic("unexpected rejection")
	}
	check(h.Dispose(ctx))
}

func verifyOriginal(ctx context.Context, h api.AgentHandle, v ports.ReplayView, v2 bool) {
	if v.ChargedTokens != 0 || v.CostMicros != 0 {
		panic("unexpected charge")
	}
	if v2 || v.SessionID == "wire" {
		if len(v.Messages) != 0 {
			panic("unexpected wire history")
		}
	} else if len(v.Messages) != 1 || v.Messages[0].Content != "budget" {
		panic("missing accepted input")
	}
	if v.SessionID != "budget" && v.SessionID != "wire" {
		if v.Fork == nil || v.Fork.SourceSessionID != "budget" || v.Fork.SeedLength != len(v.Messages) {
			panic("invalid fork")
		}
		return
	}
	s, err := h.Subscribe(ctx, 0)
	check(err)
	defer s.Close()
	failures := 0
	for range v.LastSeq {
		e, err := s.Next(ctx)
		check(err)
		if e.Type != "request/failed" {
			continue
		}
		failures++
		var d struct {
			Reason, Route, Digest, Code string
			Window                      *ports.WindowEvidence
			Budget, Price, Preflight    json.RawMessage
		}
		check(json.Unmarshal(e.Payload, &d))
		if v2 {
			want := "budget_exceeded"
			if v.SessionID == "wire" {
				want = "context_length_exceeded"
			}
			if d.Code != "preflight/v2" || d.Preflight == nil || d.Route != "primary" || d.Digest == "" || d.Window == nil || d.Reason != want {
				panic("preflight evidence lost")
			}
			continue
		}
		if d.Code != "" || d.Preflight != nil {
			panic("rewritten legacy evidence")
		}
		if v.SessionID == "wire" {
			if d.Reason != "context_length_exceeded" || d.Route != "" || d.Window != nil ||
				d.Budget != nil || d.Price != nil || d.Digest != "" {
				panic("old missing evidence changed")
			}
		} else if d.Reason != "budget_exceeded" || d.Route != "primary" || d.Window == nil ||
			d.Window.InputTokens < 500 || d.Budget == nil || d.Price == nil || d.Digest == "" {
			panic("old budget evidence changed")
		}
	}
	if failures != 1 {
		panic("expected one rejection")
	}
}

func main() {
	ctx := context.Background()
	action, dir := os.Args[1], os.Args[2]
	action, v2 := strings.CutPrefix(action, "v2-")
	m := &model{variance: action == "reconcile"}
	cfg := api.Options{
		TenantID: tenant, Subject: tenant, Model: m, MaxTokens: 8, MaxTurnTokens: 200,
		DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
		Window:           ports.Window{MaxBytes: 4096, ByteUpperBound: true, Revision: "bytes"},
		AuthorizeControl: func(context.Context, ports.ControlCommand) error { return nil },
	}
	if action == "window" {
		cfg.Window.MaxBytes = 27
	}
	rt, err := core.New(cfg)
	check(err)
	if m.variance {
		h, err := rt.Create(ctx, ports.CreateOptions{TenantID: tenant, SessionID: "pending"})
		check(err)
		_, err = h.Inject(ctx, "pending", ports.InboxEntry{Text: "ok"})
		if err == nil || m.sends != 1 || replay(ctx, rt, "pending").Status != ports.NeedsVerification {
			panic("missing reconciliation")
		}
		check(rt.Close(ctx))
		return
	}
	if action == "window" {
		reject(ctx, rt, "window", ports.ErrModelTooLarge)
		if m.sends != 0 || replay(ctx, rt, "window").Status != ports.Failed {
			panic("invalid current rejection")
		}
		check(rt.Close(ctx))
		return
	}
	var child ports.SessionID
	switch action {
	case "record":
		reject(ctx, rt, "budget", ports.ErrLimit)
		if !v2 {
			f, err := rt.SubmitControl(ctx, ports.ControlCommand{
				TenantID: tenant, SessionID: "budget", Kind: ports.Fork, ID: "branch",
				ThroughSeq: replay(ctx, rt, "budget").LastSeq,
			})
			check(err)
			child = f.ChildSessionID
		}
		reject(ctx, rt, "wire", ports.ErrModelTooLarge)
	case "replay", "resume":
		child = ports.SessionID(os.Args[3])
	default:
		panic("unexpected action")
	}
	var views []ports.ReplayView
	ids := []ports.SessionID{"budget", "wire"}
	if !v2 {
		ids = []ports.SessionID{"budget", child, "wire"}
	}
	for _, id := range ids {
		v := replay(ctx, rt, id)
		if action == "resume" {
			h, err := rt.Resume(ctx, tenant, id)
			check(err)
			verifyOriginal(ctx, h, v, v2)
			m.wantHistory = !v2 && id != "wire"
			_, err = h.Inject(ctx, ports.CommandID("new-"+id), ports.InboxEntry{Text: "ok"})
			check(err)
			check(h.Dispose(ctx))
			v = replay(ctx, rt, id)
		}
		views = append(views, v)
	}
	if action == "resume" && m.sends != len(ids) || action != "resume" && m.sends != 0 {
		panic("unexpected model sends")
	}
	check(rt.Close(ctx))
	check(json.NewEncoder(os.Stdout).Encode(views))
}
