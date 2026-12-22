package ports

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrNotFound        = errors.New("session not found")
	ErrAlreadyExists   = errors.New("session already exists")
	ErrLocked          = errors.New("session log locked")
	ErrCorrupt         = errors.New("invalid session log")
	ErrLeaseExpired    = errors.New("write lease expired")
	ErrStaleEpoch      = errors.New("stale write epoch")
	ErrSeqConflict     = errors.New("unexpected event sequence")
	ErrTenantMismatch  = errors.New("tenant mismatch")
	ErrSessionReadOnly = errors.New("session is read-only")
	ErrInvalidCursor   = errors.New("invalid batch cursor")
	ErrKeyUnavailable  = errors.New("session key unavailable")
)

// SessionLog 以租户和会话为边界。Create 在取得写权时原子提交首批事件。
type SessionLog interface {
	Create(ctx context.Context, header SessionHeader) (WriteHandle, error)
	OpenRead(ctx context.Context, tenant TenantID, id SessionID) (Reader, error)
	AcquireWrite(ctx context.Context, tenant TenantID, id SessionID, owner string, ttl time.Duration) (WriteHandle, error)
}

type SessionHeader struct {
	TenantID  TenantID
	SessionID SessionID
	Owner     string
	TTL       time.Duration
	Events    []SessionEvent
}

// SessionEvent 由写句柄绑定租户、会话、写入者、代次和序号。
type SessionEvent struct {
	Type    string
	Payload json.RawMessage
}

type ActorRef struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// EventEnvelope 的 Seq 是会话内唯一的排序依据。
type EventEnvelope struct {
	FormatVersion int             `json:"format_version"`
	EventID       string          `json:"event_id"`
	TenantID      TenantID        `json:"tenant_id"`
	SessionID     SessionID       `json:"session_id"`
	Seq           EventSeq        `json:"seq"`
	LeaseEpoch    LeaseEpoch      `json:"lease_epoch"`
	Type          string          `json:"type"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Actor         ActorRef        `json:"actor"`
	TraceID       string          `json:"trace_id,omitempty"`
	Payload       json.RawMessage `json:"payload"`
	PayloadHash   string          `json:"payload_hash"`
}

// Reader 按完整批次分页。after 为 0 或批尾，读到末尾返回空切片和 nil。
type Reader interface {
	ReadBatches(ctx context.Context, after EventSeq, maxBatches int) ([]CommittedBatch, error)
	Close(ctx context.Context) error
}

type CommittedBatch struct {
	BatchID    BatchID         `json:"batch_id"`
	FirstSeq   EventSeq        `json:"first_seq"`
	LastSeq    EventSeq        `json:"last_seq"`
	EventCount int             `json:"event_count"`
	BatchHash  string          `json:"batch_hash"`
	Events     []EventEnvelope `json:"events"`
}

// WriteHandle 仅允许在当前代次和预期批尾写入。Close 放弃写权，不追加事件。
type WriteHandle interface {
	Epoch() LeaseEpoch
	LastSeq() EventSeq
	Append(ctx context.Context, expected EventSeq, epoch LeaseEpoch, events ...SessionEvent) (EventSeq, error)
	Flush(ctx context.Context) error
	Renew(ctx context.Context) error
	Close(ctx context.Context) error
}

// AtomicCommit 的 Release 要求提交事件与放弃写权同时生效。
type AtomicCommit struct {
	ExpectedSeq EventSeq
	Epoch       LeaseEpoch
	Events      []SessionEvent
	Release     bool
}

type AtomicWriter interface {
	WriteHandle
	Commit(ctx context.Context, req AtomicCommit) (EventSeq, error)
}

// VerifiedReader 可为不可变快照提供轻量复核。返回的函数在 Close 后仍可用，
// 必须重新确认原租户、会话、完整前缀及读取资格，失效时返回错误。
// 不得持有事务或读锁。不能证明时返回 nil，订阅将逐帧重读。
type VerifiedReader interface {
	Reader
	PrefixCheck() func(context.Context) error
}

// VerifiedWriter 在同一租约内证明已验证前缀不变，新增完整批与本写者提交一致。
// 必须复核持久存储、代次、权限和批尾，不能仅比较内存计数。缺证返回 false,nil
// 以完整重放。撤权、损坏和失租返回错误。派发前内核另行回读请求与预留批次。
type VerifiedWriter interface {
	AtomicWriter
	VerifyPrefix(ctx context.Context, epoch LeaseEpoch, through EventSeq) (bool, error)
}

// LogTail 唯一定位预读的最后一个完整批次。Epoch 来自该批的事件，可能小于已分配的租约代次。
type LogTail struct {
	Seq       EventSeq
	Epoch     LeaseEpoch
	BatchID   BatchID
	BatchHash string
}

// ConditionalLog 可在接管时把写权和接管事件一次提交。存储须在同一事务中核验
// 租户、会话、原批尾全部字段与租约可用性，分配更高代次，并独立成批追加 header.Events
// 中唯一的 session/lease-acquired。原批尾变化返回 ErrSeqConflict，现任租约有效返回
// ErrLocked。提交结果不明或检查失败均不降级重试。成功句柄的 LastSeq 为 expected.Seq+1。
type ConditionalLog interface {
	SessionLog
	AcquireAt(ctx context.Context, header SessionHeader, expected LogTail) (WriteHandle, error)
}
