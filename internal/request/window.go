package request

import (
	"bytes"
	"context"
	"fmt"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// Measure 在预处理和路由切换后按最终报文重新计量，不复用过时的前缀读数。
// 超限时仍返回证据，供唯一写者决定是否对尚未冻结的输入尝试整理。
func Measure(ctx context.Context, model ports.ModelAdapter, route string, w ports.Window, logical ports.ModelRequest, wire []byte) (measured ports.WindowEvidence, err error) {
	defer func() {
		if recover() != nil {
			measured, err = ports.WindowEvidence{}, ports.ErrModelProtocol
		}
	}()
	e := ports.WindowEvidence{Window: w, Method: ports.TokensUnknown, OutputTokens: logical.MaxTokens, WireBytes: len(wire), WireHash: event.Hash(wire)}
	if err := ctx.Err(); err != nil {
		return e, err
	}
	if !event.ValidWindowConfig(w, logical.MaxTokens) || (route != "primary" && route != "fallback") {
		return e, ports.ErrConfig
	}
	// 计量同时服务于单次窗口和累计预算，不由窗口开关决定是否调用。
	if counter, ok := model.(ports.TokenCounter); ok {
		n, err := counter.CountInputTokens(ctx, bytes.Clone(wire))
		if ctx.Err() != nil {
			return e, ctx.Err()
		}
		if err == nil && n > 0 && n <= 1<<30 {
			e.InputTokens, e.Method = n, ports.TokensExact
		}
	}
	if e.Method == ports.TokensUnknown && w.ByteUpperBound {
		e.InputTokens, e.Method = len(wire), ports.TokensByBytes
	}
	e.Fingerprint = event.WindowFingerprint(e, route, logical)
	err = event.WindowError(e)
	if err == ports.ErrModelTooLarge {
		return e, fmt.Errorf("context_length_exceeded (input window): %w", err)
	}
	return e, err
}
