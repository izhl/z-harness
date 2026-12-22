// Package request 冻结请求证据并校验适配器返回的完整答案。
package request

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

const limit = event.RequestLimit

// ErrPrepare 表示适配器在返回完整报文前已拒绝，不能据此推断输入超窗。
var ErrPrepare = errors.New("model request preparation failed")

// Rejection 不保留原文或适配器错误。没有完整有效报文时以 -1 标识未知长度。
type Rejection struct {
	Stage     event.Preflight
	WireBytes int
	WireHash  string
	cause     error
}

func (e *Rejection) Error() string { return e.cause.Error() }
func (e *Rejection) Unwrap() error { return e.cause }

// 准备阶段没有有效报文。只保留已知的取消、超时和瞬态分类，禁止把拒绝当作输入超窗。
func refused(logical []byte, err error) error {
	cause := ErrPrepare
	switch {
	case errors.Is(err, context.Canceled):
		cause = context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		cause = context.DeadlineExceeded
	case errors.Is(err, ports.ErrModelTransport):
		cause = ports.ErrModelTransport
	case errors.Is(err, ports.ErrModelProtocol):
		cause = errors.Join(ErrPrepare, ports.ErrModelProtocol)
	}
	return &Rejection{Stage: event.Preflight{Stage: "prepare", LogicalBytes: len(logical), LogicalHash: event.Hash(logical)}, WireBytes: -1, cause: cause}
}

func overflow(logical, wire []byte) error {
	e := &Rejection{Stage: event.Preflight{Stage: "logical", Limit: limit, LogicalBytes: len(logical), LogicalHash: event.Hash(logical)}, WireBytes: -1, cause: ports.ErrModelTooLarge}
	if wire != nil {
		e.Stage.Stage, e.WireBytes, e.WireHash = "wire", len(wire), event.Hash(wire)
	}
	return e
}

// Freeze 保留一份隔离的输入。适配器不能通过准备请求修改持久历史。
func Freeze(ctx context.Context, model ports.ModelAdapter, logical ports.ModelRequest) (frozen json.RawMessage, err error) {
	b, err := json.Marshal(logical)
	if err != nil {
		return nil, ports.ErrModelProtocol
	}
	if len(b) > limit {
		return nil, overflow(b, nil)
	}
	var copy ports.ModelRequest
	if json.Unmarshal(b, &copy) != nil {
		return nil, ports.ErrModelProtocol
	}
	// 预演和故障恢复也可独立进入此路径，不能依赖主循环兜底。
	defer func() {
		if recover() != nil {
			frozen, err = nil, refused(b, ports.ErrModelProtocol)
		}
	}()
	wire, err := model.Prepare(ctx, copy)
	if err != nil {
		return nil, refused(b, err)
	}
	if len(wire) > limit {
		return nil, overflow(b, wire)
	}
	if !utf8.Valid(wire) || !json.Valid(wire) || event.Digest(copy) != event.Hash(b) {
		return nil, refused(b, ports.ErrModelProtocol)
	}
	return bytes.Clone(wire), nil
}

func Validate(r ports.ModelResponse) error {
	if r.FinishReason == "length" {
		if len(r.ToolCalls) != 0 {
			return ports.ErrToolArgsTruncated
		}
		return ports.ErrModelOutputLimit
	}
	if r.FinishReason != "stop" && r.FinishReason != "tool_calls" {
		return ports.ErrModelTruncated
	}
	if (len(r.ToolCalls) > 0) != (r.FinishReason == "tool_calls") || len(r.ToolCalls) > 64 || !utf8.ValidString(r.Content) || len(r.Content) > limit {
		return ports.ErrModelProtocol
	}
	if r.Usage.InputTokens < 0 || r.Usage.OutputTokens < 0 || r.Usage.InputTokens > 1<<30 || r.Usage.OutputTokens > 1<<30 {
		return ports.ErrModelProtocol
	}
	seen := make(map[string]bool)
	total := len(r.Content)
	for _, c := range r.ToolCalls {
		b := bytes.TrimSpace(c.Arguments)
		total += len(c.Arguments)
		if total > limit || len(b) == 0 || b[0] != '{' || !json.Valid(b) || !utf8.Valid(b) || seen[c.ID] ||
			strings.TrimSpace(c.ID) == "" || strings.TrimSpace(c.Name) == "" || !utf8.ValidString(c.ID+c.Name) || len(c.ID) > 256 || len(c.Name) > 128 {
			return ports.ErrModelProtocol
		}
		seen[c.ID] = true
	}
	return nil
}
