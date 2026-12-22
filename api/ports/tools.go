package ports

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// EffectClass 由受信宿主声明。零值按 NonIdempotent 处理。
type EffectClass string

const (
	ReadOnly      EffectClass = "read_only"
	Idempotent    EffectClass = "idempotent"
	NonIdempotent EffectClass = "non_idempotent"
)

// IdempotencyMode 声明工具如何处理已派发但结果未知的操作。
type IdempotencyMode string

const (
	Manual    IdempotencyMode = ""
	NativeKey IdempotencyMode = "native_key"
	Queryable IdempotencyMode = "queryable"
)

// ToolSpec 绑定工具定义与受信进程内函数。所有写操作均需审批。
// 只有显式声明 ParallelSafe 的只读工具可并行，Exclusive 优先。
// Timeout 为零时默认 30 秒。Execute 必须响应 ctx 取消，返回前结束全部工作。
// FilterOutput 可在返回结果前脱敏。未配置时，Execute 只能返回可直接给模型的文本。
// 输入与输出分别限制在 1 MiB 以内。进程内函数具备宿主权限，仅适合已审查的代码。
type ToolSpec struct {
	Definition        ToolDefinition
	Version           string
	Class             EffectClass
	RequiresApproval  bool
	IndependentReview bool            `json:"independent_review,omitempty"`
	Idempotency       IdempotencyMode `json:"idempotency,omitempty"`
	// NativeKey 和 Queryable 以 ExecuteWithKey 替代 Execute，第二个参数是持久派发键。
	ExecuteWithKey func(context.Context, string, json.RawMessage) (string, error) `json:"-"`
	// Queryable 必须另提供只读核验函数，返回结论和证据引用。
	LookupOutcome func(context.Context, string) (VerificationConclusion, string, error) `json:"-"`
	Exclusive     bool
	ParallelSafe  bool
	Timeout       time.Duration
	Execute       func(context.Context, json.RawMessage) (string, error)                       `json:"-"`
	FilterOutput  func(context.Context, TenantID, SessionID, ToolCall, string) (string, error) `json:"-"`
}

// Policy 在预检和执行前检查权限。未配置策略或返回非 nil 时拒绝调用。
// 实现应无副作用、支持并发且响应 ctx 取消。
type Policy func(ctx context.Context, tenant TenantID, session SessionID, call ToolCall) error

// 工具错误不包含策略、参数、回调错误或输出原文。
var (
	ErrInvalidTool      = errors.New("invalid tool registration")
	ErrUnknownTool      = errors.New("unknown tool")
	ErrDenied           = errors.New("tool access denied")
	ErrInvalidArguments = errors.New("invalid tool arguments")
	ErrApprovalRequired = errors.New("tool approval required")
	ErrToolFailed       = errors.New("tool execution failed")
	ErrOutputLimit      = errors.New("tool output exceeds byte limit")
)
