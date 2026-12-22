package ports

import (
	"context"
	"encoding/json"
	"errors"
)

// Window 是单个路由的输入限制，独立于累计预算。零值沿用原行为。
type Window struct {
	Tokens         int    `json:"tokens,omitempty"` // 总窗口，先扣除 MaxTokens 和 Margin
	Margin         int    `json:"margin,omitempty"`
	MaxBytes       int    `json:"max_bytes,omitempty"`       // 最终报文的额外硬上限，可单独设置
	TriggerPercent int    `json:"trigger_percent,omitempty"` // 1–100 提前整理，零值仅在超限时整理
	Revision       string `json:"revision,omitempty"`        // 标识模型、模板与计量规则版本
	// 仅当宿主能保证最终报文字节数覆盖输入 Token（含模板开销）时启用。
	ByteUpperBound bool `json:"byte_upper_bound,omitempty"`
}

func (w Window) Enabled() bool { return w.Tokens > 0 || w.MaxBytes > 0 }

// TokenCounter 是模型适配器的可选本地能力。按最终报文及服务端模板精确计量，
// 禁止网络调用。没有可信读数时返回错误，不能把未知表示为零消耗。
type TokenCounter interface {
	CountInputTokens(ctx context.Context, payload json.RawMessage) (int, error)
}

var ErrWindowUnknown = errors.New("model input token bound unavailable")

const (
	TokensUnknown = "unknown"
	TokensExact   = "exact"
	TokensByBytes = "byte_upper_bound"
)

// WindowEvidence 保留本次测量依据。Method 为 unknown 时 InputTokens 无效。
type WindowEvidence struct {
	Window       Window `json:"window"`
	Method       string `json:"method"`
	InputTokens  int    `json:"input_tokens,omitempty"`
	OutputTokens int    `json:"output_tokens"` // 预留值，不是结算值
	WireBytes    int    `json:"wire_bytes"`
	WireHash     string `json:"wire_hash"`
	Fingerprint  string `json:"fingerprint"`
}

// Pressure 标记需要尝试整理的请求。提前整理阈值不改变硬上限。
func (e WindowEvidence) Pressure() bool {
	reached := func(used, capacity int) bool {
		p := e.Window.TriggerPercent
		return used > capacity || (p > 0 && int64(used)*100 >= int64(capacity)*int64(p))
	}
	w := e.Window
	return w.MaxBytes > 0 && reached(e.WireBytes, w.MaxBytes) ||
		w.Tokens > 0 && reached(e.InputTokens, w.Tokens-w.Margin-e.OutputTokens)
}
