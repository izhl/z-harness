package main

import (
	"context"
	"encoding/json"
	"os"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 进程探针在已记录派发、尚无响应头时接纳插入命令，然后异常退出。
type breakpoint struct{ h api.AgentHandle }

type measured struct {
	*breakpoint
	tokens int
}

func (m measured) CountInputTokens(_ context.Context, payload json.RawMessage) (int, error) {
	if len(payload) != 61 {
		panic("unexpected request size")
	}
	if m.tokens < 0 {
		return 0, ports.ErrConfig
	}
	return m.tokens, nil
}

func (*breakpoint) Prepare(_ context.Context, req ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(req)
}

func (m *breakpoint) Send(ctx context.Context, _ json.RawMessage, _ func() error) (ports.ModelResponse, error) {
	if m.h != nil {
		ack, err := m.h.Inject(ctx, "pending", ports.InboxEntry{Text: "pending", Mode: ports.Steering})
		if err == nil && ack.Ack == "accepted" {
			os.Exit(77)
		}
	}
	// 任何额外派发都必须让父进程看见失败。
	os.Exit(78)
	return ports.ModelResponse{}, ports.ErrModelProtocol
}

// 两条路由窗口均充足，备路在生成有效报文前确定性拒绝。
type refusing struct{ breakpoint }

func (*refusing) Prepare(context.Context, ports.ModelRequest) (json.RawMessage, error) {
	return nil, ports.ErrModelProtocol
}
