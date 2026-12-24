package ports

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrManualRepair      = errors.New("needs_manual_repair")
	ErrOutputBlocked     = errors.New("output policy blocked")
	ErrPolicyUnavailable = errors.New("output policy unavailable")
	ErrBufferExceeded    = errors.New("output buffer exceeded")
	ErrIsolation         = errors.New("required isolation unavailable")
)

// DeltaModel 逐段交付已经完整解码的文本，只同步调用回调，不在内存另存完整回答。
// delta 失败后适配器必须立即停止。工具参数仅通过完整终态返回。
type DeltaModel interface {
	ModelAdapter
	SendDeltas(ctx context.Context, payload json.RawMessage, start func() error, delta func(string) error) (ModelResponse, error)
}

type OperationRef struct {
	TenantID  TenantID
	SessionID SessionID
	AttemptID AttemptID
	Subject   string
}

// Secret 的所有权交给调用方，使用后清理可变缓冲。
type Secret []byte

func (s Secret) Wipe() { clear(s) }

type Resolver interface {
	Resolve(context.Context, string, OperationRef) (Secret, error)
}

type ExecSpec struct {
	ToolName, ToolVersion                    string
	WorkspaceDirs, EgressAllow, EnvAllowlist []string
	Deadline                                 time.Duration
	User                                     string
	MemoryBytes                              int64
}
type ExecutionRequest struct {
	Entrypoint string
	Arguments  json.RawMessage
}
type ExecutionMeta struct {
	Isolated bool
	ExitCode int
	Duration time.Duration
	AuditRef string
}

// Provider 由宿主审查并强制执行隔离。无法满足时必须在执行前拒绝。
type Provider interface {
	Execute(context.Context, ExecSpec, ExecutionRequest) (json.RawMessage, ExecutionMeta, error)
}

// IsolationCheck 在注册和派发前均须验证实际环境能力。
type IsolationCheck interface{ CheckIsolation(ExecSpec) error }
type IsolatedTool struct {
	Spec       ExecSpec
	Entrypoint string
}

// Observation 仅包含标识和计量，不向观察者暴露消息。
type Observation struct {
	Repeat    *ToolRepeat // 仅在携带提醒的逻辑请求首次派发时提供独立副本。
	TenantID  TenantID
	SessionID SessionID
	Seq       EventSeq
	Type      string
	Tokens    int64
	Duration  time.Duration
}
type Observer interface{ Observe(Observation) }

type Price struct {
	Currency                  string
	Source                    string
	InputMicros, OutputMicros int64
}

// ToolRepeat describes a consecutive run without exposing arguments or output.
type ToolRepeat struct {
	Tool      string `json:"tool"`
	Count     int    `json:"count"`
	Threshold int    `json:"threshold"`
}

type Feedback struct {
	Repeat           *ToolRepeat `json:"repeat,omitempty"`
	CorrectTruncated bool        `json:"correct_truncated,omitempty"`
	Used             int64       `json:"used_tokens"`
	RemainingSteps   int         `json:"remaining_steps"`
	ElapsedMS        int64       `json:"elapsed_ms"`
	Cost             string      `json:"cost"`
	Cache            string      `json:"cache"`
}
type InputMode string

const (
	Steering InputMode = "steering"
	FollowUp InputMode = "follow_up"
)

type QueuedInput struct {
	ID       CommandID  `json:"id"`
	Entry    InboxEntry `json:"entry"`
	ClaimSeq EventSeq   `json:"claim_seq,omitempty"`
}

type OutputSnapshot struct {
	Modes       string `json:"modes"`
	Version     string `json:"version"`
	BufferBytes int    `json:"buffer_bytes"`
}
