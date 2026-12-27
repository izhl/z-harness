package ports

import "errors"

// ContextOptions 控制已闭合历史的派生视图。零值不增加工具或额外模型请求。
type ContextOptions struct {
	// AutoCompactTokens sets a local context target including reserved output.
	// Zero disables local summaries and recovery. This estimate grants no budget.
	AutoCompactTokens int `json:"auto_compact_tokens,omitempty"`
	// VersionedTextTool optionally names one read-only tool whose successful
	// output is canonical JSON with revision (64 hex digits) and content
	// strings, in that order. Requires automatic summaries. Zero selects none.
	VersionedTextTool string `json:"versioned_text_tool,omitempty"`
	ExcerptBytes      int    // 非零时主动缩短长结果。仅配置窗口时，在压力阈值触发。
	KeepRecent        int    // 工具按完整助手步骤、文本按已完成问答分别保护，默认 1。
	Tools             bool   // 注册 context_read 和 context_propose，须显式授权。
	TextSummaries     bool   `json:"text_summaries,omitempty"` // 允许宿主提交旧文本轮次摘要，须配置 AuthorizeContext。
}

var ErrContextRejected = errors.New("context change rejected")

// SummaryMeter 是宿主提供的独立计量凭据。ID 在分支内唯一，本地整理也需提供 ID。
// 使用外部推理时由宿主授权、计费和恢复，不向本轮模型账本重复扣款。
type SummaryMeter struct {
	ID         string `json:"id"`
	Usage      Usage  `json:"usage"`
	CostMicros int64  `json:"cost_micros"`
}

// ContextEdit 选择工具组 Reference、连续文本轮次 Turns 或撤回 RevertsSeq 中的一种。
type ContextEdit struct {
	ExpectedSeq EventSeq      `json:"expected_seq"`
	BaseVersion uint64        `json:"base_version"`
	Reference   string        `json:"reference,omitempty"`
	Summary     string        `json:"summary,omitempty"`
	RevertsSeq  EventSeq      `json:"reverts_seq,omitempty"`
	Turns       []string      `json:"turns,omitempty"` // 按顺序取自同一视图的 TextTurns。
	Meter       *SummaryMeter `json:"meter,omitempty"` // 仅文本摘要使用。
}

// ContextAccess 由宿主核验当前权限。引用与内容摘要均不授予读取权。
// 衍生取回使用根来源的会话、序号、调用和绝对字节范围。后续复用会再次请求 read 授权。
// SessionID、Version 和 Reference 指向当前分支及其视图内的根来源。
type ContextAccess struct {
	TenantID              TenantID
	SessionID             SessionID
	Subject, Profile      string
	Operation             string // read、summarize、revert、excerpt
	SourceSessionID       SessionID
	SourceSeq             EventSeq
	Version               uint64 // 当前分支的视图版本
	ToolCallID, Reference string
	Role                  string // 文本来源为 user 或 assistant，工具沿用 ToolCallID。
	Offset, Limit         int
}

// CompactEvidence describes local selection without duplicating message contents.
// Groups contains original assistant message indices in chronological order.
// BeforeBytes is -1 when the original request exceeded the serialization limit.
type CompactEvidence struct {
	Policy         string `json:"policy"`
	TargetTokens   int    `json:"target_tokens"`
	BeforeBytes    int    `json:"before_bytes"`
	WireBytes      int    `json:"wire_bytes"`
	EstimatedInput int    `json:"estimated_input"`
	Groups         []int  `json:"groups,omitempty"`
	Recovered      bool   `json:"recovered,omitempty"`
}

// ContextView 随只读回放返回。Messages 是当前可见历史，原始历史仍在 ReplayView.Messages。
type ContextView struct {
	Auto          *CompactEvidence        `json:"auto,omitempty"` // Last frozen primary request, independent of later edits.
	Version       uint64                  `json:"version"`
	LastEdit      EventSeq                `json:"last_edit,omitempty"`
	Messages      []Message               `json:"messages,omitempty"`
	References    map[int]string          `json:"references,omitempty"`     // 原始消息下标到当前分支的受控引用
	TextTurns     map[int]string          `json:"text_turns,omitempty"`     // 可提案的完整文本轮次，以规范历史的用户消息下标定位。
	SummaryMeters map[string]SummaryMeter `json:"summary_meters,omitempty"` // 本分支已采纳的独立计量，撤回不冲销。
	Evidence      *WindowEvidence         `json:"window,omitempty"`         // 最近一次冻结的主路由读数，编辑不改写。
}
