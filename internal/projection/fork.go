package projection

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

const maxForkDepth = 32

// ErrForkUnavailable 表示已读到分叉首批，但后续来源或重开的日志不可用。
var ErrForkUnavailable = errors.New("existing branch unavailable")

// 祖先链只有不可变的截点与复核函数。无前缀能力的存储继续完整回放。
type ancestor struct {
	origin ports.ForkOrigin
	check  func(context.Context) error
}

func (s *State) AuthorizeAncestors(ctx context.Context, guard SourceGuard) error {
	for _, p := range s.ancestors {
		if err := CheckSource(ctx, guard, s.TenantID, p.origin); err != nil {
			return err
		}
	}
	return nil
}

// 授权回调返回后再验证所有祖先。缺少可验证的固定前缀时退回完整回放。
func (s *State) VerifyAncestors(ctx context.Context) bool {
	for _, p := range s.ancestors {
		if p.check == nil || p.check(ctx) != nil {
			return false
		}
	}
	return len(s.ancestors) > 0
}

// ConfirmPrefix 在分叉授权回调结束后核实相同的历史截点。父会话可以继续追加。
// 未固定前缀的回执快照及外部存储重新加载到原批尾，逐级复核祖先授权。
func (s *State) ConfirmPrefix(ctx context.Context, log ports.SessionLog, guard SourceGuard) error {
	if s.prefixCheck != nil {
		if err := s.AuthorizeAncestors(ctx, guard); err != nil {
			return err
		}
		if s.Fork == nil || s.VerifyAncestors(ctx) {
			return s.prefixCheck(ctx)
		}
	}
	current, err := LoadThrough(ctx, log, s.TenantID, s.SessionID, guard, s.LastSeq)
	if err != nil {
		return err
	}
	if current.lastBatchHash != s.lastBatchHash || current.forkBatchHash != s.forkBatchHash ||
		current.Subject != s.Subject || current.Binding != s.Binding || current.Extension != s.Extension ||
		current.HistoryDigest() != s.HistoryDigest() {
		return ports.ErrSeqConflict
	}
	return nil
}

type SourceGuard func(context.Context, ports.TenantID, ports.ForkOrigin) error

// LoadAuthorized 打开最新完整投影，分支逐级检查来源，缺失祖先或密钥时拒绝读取。
func LoadAuthorized(ctx context.Context, log ports.SessionLog, tenant ports.TenantID, id ports.SessionID, guard SourceGuard) (*State, error) {
	return loadBranch(ctx, log, tenant, id, guard, 0, 0, nil)
}

// LoadProgress collects a suffix from the same verified snapshot as the
// projection. Parent batches are never included. Authorize before delivery.
func LoadProgress(ctx context.Context, log ports.SessionLog, tenant ports.TenantID, id ports.SessionID, guard SourceGuard, after ports.EventSeq) (*State, []ports.Progress, error) {
	progress := progressLog{after: after, events: []ports.Progress{}}
	s, err := loadBranch(ctx, log, tenant, id, guard, 0, 0, &progress)
	if err != nil {
		return nil, nil, err
	}
	return s, progress.events, nil
}

// LoadThrough 只接受父批尾。即使父会话继续执行，新事件也不会进入种子。
func LoadThrough(ctx context.Context, log ports.SessionLog, tenant ports.TenantID, id ports.SessionID, guard SourceGuard, through ports.EventSeq) (*State, error) {
	if through == 0 {
		return nil, ports.ErrInvalidCursor
	}
	return loadBranch(ctx, log, tenant, id, guard, through, 0, nil)
}

func loadBranch(ctx context.Context, log ports.SessionLog, tenant ports.TenantID, id ports.SessionID, guard SourceGuard, through ports.EventSeq, depth int, progress *progressLog) (*State, error) {
	if depth > maxForkDepth {
		return nil, ports.ErrCorrupt
	}
	s, err := Empty(tenant, id).load(ctx, log, through, progress)
	if err != nil || s.Fork == nil {
		return s, err
	}
	if err = CheckSource(ctx, guard, tenant, *s.Fork); err != nil {
		return nil, err
	}
	s.forkParent, err = loadBranch(ctx, log, tenant, s.Fork.SourceSessionID, guard, s.Fork.ThroughSeq, depth+1, nil)
	if err == nil {
		// 重开快照时必须仍是同一个分叉批次。
		s, err = s.load(ctx, log, through, progress)
	}
	if depth == 0 && errors.Is(err, ports.ErrNotFound) {
		err = errors.Join(ErrForkUnavailable, err)
	}
	if err != nil {
		return nil, err
	}
	return s, nil
}

func CheckSource(ctx context.Context, guard SourceGuard, tenant ports.TenantID, origin ports.ForkOrigin) (err error) {
	if guard == nil && !origin.Guarded {
		return nil
	}
	defer func() {
		if recover() != nil {
			err = ports.ErrDenied
		}
	}()
	if guard == nil || guard(ctx, tenant, origin) != nil {
		return ports.ErrDenied
	}
	return nil
}

// ForkID 由租户和稳定命令标识确定，不把可能冲突的父会话或截点放进幂等键。
func ForkID(t ports.TenantID, id ports.CommandID) ports.SessionID {
	return ports.SessionID("fork-" + event.Digest([]any{t, id}))
}

// ForkOrigin 仅引用已提交的只读前缀。摘要覆盖完整规范消息、来源和可见视图。
func (s *State) ForkOrigin(id ports.CommandID, guarded bool) (ports.ForkOrigin, error) {
	var empty ports.ForkOrigin
	if s.Turn != "" || s.StepOpen || s.Claim != nil || len(s.Calls) > 0 || s.Pending != nil ||
		len(s.Messages) == 0 {
		return empty, ports.ErrInvalidCursor
	}
	if len(s.Unverified) > 0 || s.Status == ports.NeedsVerification {
		return empty, ports.ErrUnverified
	}
	switch s.Status {
	case ports.Completed, ports.Canceled, ports.Interrupted, ports.Failed:
	default:
		return empty, ports.ErrInvalidCursor
	}
	depth := 1
	if s.Fork != nil {
		depth += s.Fork.Depth
	}
	if depth > maxForkDepth {
		return empty, ports.ErrLimit
	}
	ref := event.Digest([]any{s.TenantID, s.SessionID, s.LastSeq, s.lastBatchID, s.lastBatchHash})
	hash := event.Digest([]any{ref, id, guarded, s.Subject, s.Binding, s.Extension, s.Messages, s.ExportContext()})
	if ref == "" || hash == "" {
		return empty, ports.ErrCorrupt
	}
	return ports.ForkOrigin{SourceSessionID: s.SessionID, ThroughSeq: s.LastSeq, ThroughBatchID: s.lastBatchID, SeedLength: len(s.Messages),
		ProjectionVersion: s.Context.Version, SeedRef: ref, SeedHash: hash, CommandID: id, Depth: depth, Guarded: guarded}, nil
}

func (s *State) prepareFork(batch ports.CommittedBatch) (*State, error) {
	var d event.Data
	if len(batch.Events) != 2 || batch.Events[0].Type != "session/created" ||
		json.Unmarshal(batch.Events[1].Payload, &d) != nil || d.Fork == nil || d.Fork.ThroughSeq == 0 ||
		d.Fork.CommandID == "" || d.Fork.SourceSessionID == "" || d.Fork.SourceSessionID == s.SessionID ||
		d.Fork.Depth < 1 || d.Fork.Depth > maxForkDepth || ForkID(s.TenantID, d.Fork.CommandID) != s.SessionID {
		return nil, ports.ErrCorrupt
	}
	s.Fork, s.forkBatchHash = d.Fork, batch.BatchHash
	return s, nil
}

func (s *State) applyFork(d event.Data) error {
	p := s.forkParent
	if p == nil || s.LastSeq != 1 || d.Fork == nil || d.Digest == "" || d.Subject == "" ||
		p.Subject != s.Subject || p.Binding != s.Binding || p.Extension != s.Extension || p.TextKeep() != s.TextKeep() || event.Digest(p.Auto) != event.Digest(s.Auto) {
		return ports.ErrCorrupt
	}
	f := d.Fork
	cmd := ports.ControlCommand{TenantID: s.TenantID, SessionID: f.SourceSessionID, Kind: ports.Fork, ID: f.CommandID, ThroughSeq: f.ThroughSeq}
	if d.Digest != event.Digest([]any{cmd, d.Subject}) {
		return ports.ErrCorrupt
	}
	want, err := p.ForkOrigin(f.CommandID, f.Guarded)
	if err != nil || want != *f {
		return ports.ErrCorrupt
	}
	s.ancestors = append(p.ancestors, ancestor{*f, p.prefixCheck})
	s.Messages = p.Messages
	s.history.automaticReads = p.history.automaticReads
	if err := s.ImportContext(p.ExportContext()); err != nil {
		return err
	}
	s.forkParent = nil
	s.Digests[f.CommandID] = d.Digest
	s.Receipts[f.CommandID] = ports.CommandReceipt{ID: f.CommandID, Ack: "executed", Status: ports.Completed, Seq: 2, ChildSessionID: s.SessionID}
	return nil
}
