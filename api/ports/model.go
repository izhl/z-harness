package ports

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// ModelAdapter 每次只执行一次调用。Prepare 不得发网或读取凭据。
// Prepare 返回 ErrModelTooLarge 表示适配器尚未提供完整报文，不能推断输入超窗。
// Send 返回该错误表示响应超过接收上限。两种情形均不重试。
// Send 原样发送已核准的正文，收到响应头立即调用 onStart，失败时停止处理。
type ModelAdapter interface {
	Prepare(ctx context.Context, req ModelRequest) (json.RawMessage, error)
	Send(ctx context.Context, payload json.RawMessage, onStart func() error) (ModelResponse, error)
}

// MeteredModel 是受信适配器可选的统一发送入口，优先于 SendDeltas 和 Send。
// 每次只发一次请求。同步调用一次 start，按需调用 delta，失败即停止交付。
// 仅在独立核验唯一终态、完整用量和响应归属后返回凭据。断流或无法确认时返回 nil。
type MeteredModel interface {
	ModelAdapter
	SendMetered(ctx context.Context, payload json.RawMessage, attempt AttemptID, start func() error, delta func(string) error) (ModelResponse, *TerminalUsage, error)
}

// TerminalUsage 仅证明一次尝试的用量，不授权交付正文或执行工具。
// 必须显式提供两项读数。FinishReason 为 stop、tool_calls 或 length。
// 流式适配器必须核对结束标志。协议含总数或响应标识时，须先核对其一致性。
type TerminalUsage struct {
	AttemptID                 AttemptID
	FinishReason              string
	InputTokens, OutputTokens *int
}

// ModelRequest 是与传输协议无关的逻辑请求。
type ModelRequest struct {
	Feedback  *Feedback        `json:"feedback,omitempty"`
	Messages  []Message        `json:"messages"`
	Tools     []ToolDefinition `json:"tools,omitempty"`
	MaxTokens int              `json:"max_tokens,omitempty"`
}

// Message 表示输入、助手消息或已提交的工具结果。
type Message struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
}

// ToolCall 的 Arguments 为完整 JSON 对象，保留原始数字精度。
type ToolCall struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// ToolDefinition 只包含发送给模型的工具定义。
type ToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Schema      json.RawMessage `json:"schema"`
}

// ModelResponse 只在完整、有效的终态后返回。失败时不能派发工具。
type ModelResponse struct {
	Content      string     `json:"content"`
	ToolCalls    []ToolCall `json:"tool_calls,omitempty"`
	FinishReason string     `json:"finish_reason"`
	Usage        Usage      `json:"usage"`
}

// Usage 为本次调用的模型用量。全零时不能推断本次免费。
type Usage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

// HTTPOptions 配置原生 Chat Completions 传输。Endpoint 是含路径的完整 URL。
// APIKey 在派发时解析，每次最多调用一次。Timeout 和 MaxResponseBytes 为零时使用默认上限。
type HTTPOptions struct {
	Endpoint         string                                `json:"endpoint"`
	Model            string                                `json:"model"`
	APIKey           func(context.Context) (string, error) `json:"-"`
	Timeout          time.Duration                         `json:"timeout,omitempty"`
	Stream           bool                                  `json:"stream"`
	MaxResponseBytes int64                                 `json:"max_response_bytes,omitempty"`
}

// 传输错误不带凭据、URL、响应正文或模型输出。
var (
	ErrModelProtocol   = errors.New("invalid model request or response")
	ErrModelTruncated  = errors.New("incomplete model response")
	ErrModelTransport  = errors.New("model transport failed")
	ErrModelTooLarge   = errors.New("model input or response exceeds configured limit")
	ErrModelCredential = errors.New("model credential unavailable")

	// 两类截断都可用 errors.Is(err, ErrModelTruncated) 统一处理。
	// 仅缺失终态时返回通用错误，不能推断输出达限或工具参数截断。
	ErrModelOutputLimit  = fmt.Errorf("model output limit reached: %w", ErrModelTruncated)
	ErrToolArgsTruncated = fmt.Errorf("tool arguments truncated: %w", ErrModelTruncated)
)

// ModelHTTPError 表示模型服务返回非 2xx 状态。
type ModelHTTPError struct {
	StatusCode int
}

func (e *ModelHTTPError) Error() string {
	return "model http status " + strconv.Itoa(e.StatusCode)
}
