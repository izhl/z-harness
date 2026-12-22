// Package offline 提供无网络、无工具调用的确定性回显适配器。
package offline

import (
	"context"
	"encoding/json"

	"github.com/izhl/z-harness/api/ports"
)

type Echo struct{}

func (Echo) Prepare(_ context.Context, req ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(req)
}

func (Echo) Send(ctx context.Context, payload json.RawMessage, onStart func() error) (ports.ModelResponse, error) {
	var req ports.ModelRequest
	if json.Unmarshal(payload, &req) != nil || len(req.Messages) == 0 {
		return ports.ModelResponse{}, ports.ErrModelProtocol
	}
	if err := ctx.Err(); err != nil {
		return ports.ModelResponse{}, err
	}
	if err := onStart(); err != nil {
		return ports.ModelResponse{}, err
	}
	return ports.ModelResponse{Content: req.Messages[len(req.Messages)-1].Content, FinishReason: "stop"}, nil
}
