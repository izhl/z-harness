// Package ports 定义适配器与内核之间的值类型和最小接口。
package ports

// 标识是不同的静态类型，避免误将租户、会话和命令互换。
type (
	TenantID   string
	SessionID  string
	CommandID  string
	BatchID    string
	TurnID     string
	StepID     string
	AttemptID  string
	EventSeq   uint64
	LeaseEpoch uint64
)
