// 只用旧版本生成已知不一致的恢复日志。程序仅在独立临时目录中运行。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

type model struct {
	h     api.AgentHandle
	sends int
}

func (*model) Prepare(_ context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(r)
}

func (m *model) Send(ctx context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
	if m.h != nil {
		r, e := m.h.Inject(ctx, "next", ports.InboxEntry{Text: "steer", Mode: ports.Steering})
		if e != nil || r.Ack != "accepted" {
			panic("missing steering")
		}
		os.Exit(77)
	}
	m.sends++
	return ports.ModelResponse{Content: "done", FinishReason: "stop"}, start()
}

func main() {
	ctx := context.Background()
	dir := os.Args[2]
	m := &model{}
	rt, err := core.New(api.Options{
		TenantID: "local", Subject: "local", DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
		Model: m, MaxTokens: 8, RetryUnknown: true, Failover: &model{},
		Window: ports.Window{MaxBytes: 4096, ByteUpperBound: true}, FailoverWindow: ports.Window{MaxBytes: 1, ByteUpperBound: true},
	})
	if err != nil {
		panic(err)
	}
	if os.Args[1] == "crash" {
		m.h, err = rt.Create(ctx, ports.CreateOptions{TenantID: "local", SessionID: "invalid"})
		if err != nil {
			panic(err)
		}
		_, _ = m.h.Inject(ctx, "first", ports.InboxEntry{Text: "ask"})
		panic("dispatch not reached")
	}
	if _, err = rt.Resume(ctx, "local", "invalid"); err != nil || m.sends != 1 {
		panic("expected legacy continuation")
	}
	if _, err = rt.Replay(ctx, "local", "invalid"); !errors.Is(err, ports.ErrManualRepair) || !errors.Is(err, ports.ErrCorrupt) {
		panic("unexpected legacy result")
	}
	if err = rt.Close(ctx); err != nil {
		panic(err)
	}
}
