// Package api 定义进程内调用边界。所有标识和适配器契约均在 ports 中。
package api

import (
	"context"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

type Runtime interface {
	Create(context.Context, ports.CreateOptions) (AgentHandle, error)
	Resume(context.Context, ports.TenantID, ports.SessionID) (AgentHandle, error)
	Replay(context.Context, ports.TenantID, ports.SessionID) (ports.ReplayView, error)
	SubmitControl(context.Context, ports.ControlCommand) (ports.CommandReceipt, error)
	Close(context.Context) error
}

type AgentHandle interface {
	Inject(context.Context, ports.CommandID, ports.InboxEntry) (ports.CommandReceipt, error)
	Subscribe(context.Context, ports.EventSeq) (ports.Subscription, error)
	Cancel(context.Context, ports.CommandID, ports.CancelOptions) (ports.CommandReceipt, error)
	Dispose(context.Context) error
}

// Options 由受信宿主提供，一个运行时绑定一个租户和主体。
// 自定义 Log、Model 及工具的生命周期由宿主负责。回调须可并发且响应取消。
type Options struct {
	Task                         ports.TaskPolicy // Optional task checks. A zero value preserves ordinary turns.
	ControlSubject               func(context.Context, ports.ControlCommand) (string, error)
	FilterInput                  func(context.Context, string) (string, error)
	FilterFrame                  func(context.Context, string) (string, error)
	PolicyVersion                string
	BufferBytes                  int
	MaxTurnDuration              time.Duration
	MaxAttempts                  int
	CorrectTruncated             bool // 允许原生 HTTP 模型在工具参数达限时每轮重新生成一次。
	RetryUnknown                 bool // 仅在明确允许再次承担未知计费时，重试已授权但尚未收到响应的请求。
	RetryDelay                   time.Duration
	MaxTurnTokens, MaxCostMicros int64 // 显式额度要求可证明的输入上界。Price 须适用于主、备两条路由。
	Price                        ports.Price
	Failover                     ports.ModelAdapter
	// FailoverWindow 留空表示宿主确认备用路由适用相同限制，每次仍按实际报文计量。
	Window, FailoverWindow ports.Window
	Context                ports.ContextOptions
	AuthorizeContext       func(context.Context, ports.ContextAccess) error
	ResolveCredential      ports.Resolver
	CredentialRef          string
	Observer               ports.Observer
	// Hooks are copied at construction. Only ordered decision IDs bind a session.
	Hooks    []ports.LoopHook
	Sandbox  ports.Provider
	Isolated []ports.IsolatedTool
	// Discover 只能从已注册定义中缩小当前步的可见集合。
	Discover func(context.Context, ports.TenantID, ports.SessionID, int, []ports.ToolDefinition) ([]string, error)
	// RepeatReminder selects complete, comparable read-only results. A nil
	// selector disables reminders. Keep it pure and version changes in Profile.
	RepeatReminder     func(tool, result string) bool
	MaxToolResultBytes int
	TenantID           ports.TenantID
	Subject            string
	// Profile 标记自定义适配器、策略和工作区的版本。变更时应更新。
	Profile         string
	DataDir, KeyDir string
	Log             ports.SessionLog
	// Offline、HTTP、Model 三选一，均未指定时仅支持 Replay。
	Offline      bool
	HTTP         *ports.HTTPOptions
	Model        ports.ModelAdapter
	SystemPrompt string
	Tools        []ports.ToolSpec
	Policy       ports.Policy
	// AuthorizeControl 为 nil 时拒绝所有控制操作。
	AuthorizeControl func(context.Context, ports.ControlCommand) error
	// AuthorizeForkSource 限制分支读取父批尾，启用后重启不能省略。回调不得重入运行时。
	AuthorizeForkSource func(context.Context, ports.TenantID, ports.ForkOrigin) error
	// FilterOutput 在助手内容提交前执行。失败时丢弃整个回答。
	FilterOutput                     func(context.Context, string) (string, error)
	MaxSteps, MaxTokens, Parallelism int
	TokenBudget                      int64 // 显式会话硬额度。零值保留本地资源保护阈值，不承诺计费上限。
	ApprovalTTL                      time.Duration
	Clock                            ports.Clock
}
