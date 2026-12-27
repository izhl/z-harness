package ports

import (
	"context"
	"errors"
	"time"
)

var (
	ErrConfig          = errors.New("invalid harness configuration")
	ErrClosed          = errors.New("handle or runtime closed")
	ErrBusy            = errors.New("session is busy")
	ErrInvalidCommand  = errors.New("invalid command")
	ErrCommandConflict = errors.New("command id reused with different content")
	ErrLimit           = errors.New("turn limit reached")
	ErrBinding         = errors.New("session configuration changed")
	ErrUnknownEvent    = errors.New("unsupported session event")
	ErrInterrupted     = errors.New("execution interrupted")
	ErrUnverified      = errors.New("tool outcome or budget requires verification")
)

type CreateOptions struct {
	TenantID  TenantID
	SessionID SessionID
}

type InboxEntry struct {
	Mode InputMode `json:"mode,omitempty"`
	Text string    `json:"text"`
	// Summarizable 仅由受信宿主在输入时标记可缩减的资料。指令、约束和更正保持零值。
	Summarizable bool `json:"summarizable,omitempty"`
}

// CancelOptions 指向确定的一轮，避免延迟取消误伤后来输入。
type CancelOptions struct {
	KeepInbox bool      `json:"keep_inbox,omitempty"`
	Target    CommandID `json:"target"`
}

type ControlKind string

const (
	Fork          ControlKind = "fork"
	Approve       ControlKind = "approve"
	Reject        ControlKind = "reject"
	VerifyOutcome ControlKind = "verify_outcome"
	// CancelPaused targets a pending approval turn or an unclaimed goal round by command ID.
	CancelPaused ControlKind = "cancel_paused"
	// DiscardQueued cancels one unclaimed user input after a checked turn stops abnormally.
	// Reference must match ReplayView.DiscardableInput. Use a separate control ID.
	DiscardQueued ControlKind = "discard_queued"
	// ReconcileBudget 核验已记录的尝试差额，不改写原始用量或入账金额。
	ReconcileBudget ControlKind = "reconcile_budget"
)

type ControlCommand struct {
	TenantID  TenantID    `json:"tenant_id"`
	SessionID SessionID   `json:"session_id"`
	ID        CommandID   `json:"id"`
	Kind      ControlKind `json:"kind"`
	// ThroughSeq 仅供 Fork 使用，指定父会话一个已闭合轮次的完整批尾。
	ThroughSeq EventSeq `json:"through_seq,omitempty"`
	// Reference 分别为审批引用、工具派发键、CancelPaused 或 DiscardQueued 的原输入命令 ID
	// 或 ReconcileBudget 的尝试 ID。Fork 留空。
	Reference string `json:"reference"`
	Evidence  string `json:"evidence,omitempty"`
	// CallID 为空时决定组内所有尚未决议的审批。核验时可与参数摘要一同校验。
	CallID        string                 `json:"call_id,omitempty"`
	ArgumentsHash string                 `json:"arguments_hash,omitempty"`
	Conclusion    VerificationConclusion `json:"conclusion,omitempty"`
}

// Clock 为本地审批提供权威时刻和唤醒机制。AfterFunc 不可同步执行回调。
type Clock interface {
	Now() time.Time
	AfterFunc(time.Duration, func()) Timer
}

// Timer.Stop 仅在成功阻止尚未开始的回调时返回 true。
type Timer interface {
	Stop() bool
}

// VerificationConclusion 区分已核实的成功、失败和证据不足。
type VerificationConclusion string

const (
	ConfirmedSuccess VerificationConclusion = "succeeded"
	ConfirmedFailure VerificationConclusion = "failed"
	Inconclusive     VerificationConclusion = "inconclusive"
	// QueryOutcome 让受信工具适配器按原始派发键查询，禁止重新执行。
	QueryOutcome VerificationConclusion = "query"
)

// Verification 绑定一次派发、参数和证据引用，保留原始未知结果。
type Verification struct {
	Reference     string                 `json:"reference"`
	CallID        string                 `json:"call_id"`
	ArgumentsHash string                 `json:"arguments_hash"`
	Subject       string                 `json:"subject,omitempty"`
	Conclusion    VerificationConclusion `json:"conclusion,omitempty"`
	Evidence      string                 `json:"evidence,omitempty"`
}

// BudgetVariance 为相对原预留的有符号差额。Booked 表示实际用量已入账。
type BudgetVariance struct {
	Input  int64 `json:"input_tokens"`
	Output int64 `json:"output_tokens"`
	Tokens int64 `json:"tokens"`
	Cost   int64 `json:"cost"`
	Booked bool  `json:"booked"`
}

// BudgetReview 保留原尝试事实及最近一次核账。仅 reconciled 解除该项阻断。
type BudgetReview struct {
	Usage      Usage                  `json:"usage"`
	Estimated  bool                   `json:"estimated,omitempty"`
	Price      Price                  `json:"price"`
	Tokens     int64                  `json:"tokens"`
	CostMicros int64                  `json:"cost_micros"`
	Variance   BudgetVariance         `json:"variance"`
	Subject    string                 `json:"subject,omitempty"`
	Evidence   string                 `json:"evidence,omitempty"`
	Conclusion VerificationConclusion `json:"conclusion,omitempty"`
	Result     string                 `json:"result,omitempty"`
}

type Status string

const (
	Ready             Status = "ready"
	Running           Status = "running"
	Paused            Status = "awaiting_approval"
	Completed         Status = "completed"
	Canceled          Status = "canceled"
	Failed            Status = "failed"
	Interrupted       Status = "interrupted"
	NeedsVerification Status = "needs_verification"
)

// CommandReceipt.Seq 为最近一次命令状态变化的持久游标。
type CommandReceipt struct {
	ChildSessionID SessionID              `json:"child_session_id,omitempty"`
	ID             CommandID              `json:"id"`
	Ack            string                 `json:"ack"`
	Status         Status                 `json:"status"`
	Seq            EventSeq               `json:"seq"`
	Output         string                 `json:"output,omitempty"`
	Evidence       string                 `json:"evidence,omitempty"`
	VerifiedBy     string                 `json:"verified_by,omitempty"`
	Conclusion     VerificationConclusion `json:"conclusion,omitempty"`
}

// ApprovalItem 是单个需审批的调用。空 Decision 表示仍在等待。
type ApprovalItem struct {
	CallID            string `json:"call_id"`
	ArgumentsHash     string `json:"arguments_hash"`
	IndependentReview bool   `json:"independent_review,omitempty"`
	Decision          string `json:"decision,omitempty"`
}

type Approval struct {
	Reference string         `json:"reference"`
	Calls     []ToolCall     `json:"calls"`
	Deadline  time.Time      `json:"deadline"`
	Items     []ApprovalItem `json:"items,omitempty"`
	RejectAll bool           `json:"reject_all,omitempty"`
}

// Resolved 表示组内每项审批均已决议，可由新写者重新校验权限。
func (a *Approval) Resolved() bool {
	for _, item := range a.Items {
		if item.Decision == "" {
			return false
		}
	}
	return len(a.Items) > 0
}

// ForkOrigin 指向同租户下的不可变种子。SeedLength 为完整规范消息数。
type ForkOrigin struct {
	SourceSessionID   SessionID `json:"source_session_id"`
	ThroughSeq        EventSeq  `json:"through_seq"`
	ThroughBatchID    BatchID   `json:"through_batch_id"`
	ProjectionVersion uint64    `json:"projection_version"`
	SeedLength        int       `json:"seed_length"`
	SeedRef           string    `json:"seed_ref"`
	SeedHash          string    `json:"seed_hash"`
	CommandID         CommandID `json:"command_id"`
	Depth             int       `json:"depth"`
	Guarded           bool      `json:"guarded,omitempty"`
}

// ToolCorrection 标记最近一轮已丢弃的截断步骤和该轮实际开始的总步数。
type ToolCorrection struct {
	DiscardedStep int `json:"discarded_step"`
	Steps         int `json:"steps"`
}

type ReplayView struct {
	// AwaitingFirstTask distinguishes a checked session before its first
	// claim from an ordinary session. Once Task is set, this stays false.
	AwaitingFirstTask bool                         `json:"awaiting_first_task,omitempty"`
	PastTasks         []TaskResult                 `json:"past_tasks,omitempty"`
	PastGoals         []TaskProgress               `json:"past_goals,omitempty"`
	Task              *TaskProgress                `json:"task,omitempty"`
	TaskHistory       []TaskDecision               `json:"task_history,omitempty"`
	Correction        *ToolCorrection              `json:"correction,omitempty"`
	Fork              *ForkOrigin                  `json:"fork,omitempty"`
	Context           ContextView                  `json:"context,omitzero"`
	Inbox             []QueuedInput                `json:"inbox,omitempty"`
	CostMicros        int64                        `json:"cost_micros,omitempty"`
	EstimatedAttempts int                          `json:"estimated_attempts,omitempty"`
	TenantID          TenantID                     `json:"tenant_id"`
	SessionID         SessionID                    `json:"session_id"`
	LastSeq           EventSeq                     `json:"last_seq"`
	Status            Status                       `json:"status"`
	Messages          []Message                    `json:"messages"`
	Receipts          map[CommandID]CommandReceipt `json:"receipts"`
	Pending           *Approval                    `json:"pending,omitempty"`
	Unverified        []string                     `json:"unverified,omitempty"`
	Verifications     map[string]Verification      `json:"verifications,omitempty"`
	BudgetReviews     map[AttemptID]BudgetReview   `json:"budget_reviews,omitempty"`
	ChargedTokens     int64                        `json:"charged_tokens"`
}

// Subscription 从 after 之后逐条补发，追到批尾后等待提交。只支持一个 Next 读取者。
// 调用方应当按 Seq 去重。关闭订阅不会取消正在执行的命令。
type Subscription interface {
	Next(context.Context) (EventEnvelope, error)
	Close() error
}
