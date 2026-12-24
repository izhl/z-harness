package agent

import (
	"context"
	"crypto/rand"
	"errors"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// 分叉不取得父会话写权。稳定子 ID 也是查找已提交 B11 的键。
func (r *runtime) fork(ctx context.Context, c ports.ControlCommand, subject, digest string) (ports.CommandReceipt, error) {
	var zero ports.CommandReceipt
	if r.cfg.Model == nil {
		return zero, ports.ErrSessionReadOnly
	}
	child := projection.ForkID(c.TenantID, c.ID)
	lock := r.controlLock(child)
	lock.Lock()
	defer lock.Unlock()
	// 已读到子分支后，回执复核中的来源失效不能再解释为首次创建。
	existing, err := r.read(ctx, c.TenantID, child)
	if err == nil {
		return r.forkReceipt(ctx, c, existing, digest)
	}
	if !errors.Is(err, ports.ErrNotFound) || errors.Is(err, projection.ErrForkUnavailable) {
		return zero, err
	}
	parent, err := projection.LoadThrough(ctx, r.cfg.Log, c.TenantID, c.SessionID, r.cfg.AuthorizeForkSource, c.ThroughSeq)
	if err != nil {
		return zero, err
	}
	if parent.Subject != r.cfg.Subject {
		return zero, ports.ErrDenied
	}
	if parent.TaskConfig != nil || !r.compatible(parent) {
		return zero, ports.ErrBinding
	}
	if err = r.checkReadAccesses(ctx, r.readAccesses(parent, true)); err != nil {
		return zero, err
	}
	if _, used := parent.Receipts[c.ID]; used {
		return zero, ports.ErrCommandConflict
	}
	origin, err := parent.ForkOrigin(c.ID, r.cfg.AuthorizeForkSource != nil)
	if err != nil {
		return zero, err
	}
	if err = projection.CheckSource(ctx, r.cfg.AuthorizeForkSource, c.TenantID, origin); err != nil {
		return zero, err
	}
	events := []ports.SessionEvent{
		event.New("session/created", event.Data{Subject: parent.Subject, Binding: parent.Binding, Extension: parent.Extension, TextKeep: parent.TextKeep(), Auto: parent.Auto}),
		event.New("session/forked", event.Data{Subject: subject, Digest: digest, Fork: &origin}),
	}
	header := ports.SessionHeader{TenantID: c.TenantID, SessionID: child, Owner: rand.Text(), TTL: ttl, Events: events}
	if err = r.confirmFork(ctx, c, digest, parent, &origin); err != nil {
		return zero, err
	}
	if err = r.createBranch(ctx, header); err != nil && !errors.Is(err, ports.ErrAlreadyExists) {
		return zero, err
	}
	// 重新验证持久批次，不以 Create 的返回值代替分叉回执。
	published, err := r.read(ctx, c.TenantID, child)
	if err != nil {
		return zero, err
	}
	return r.forkReceipt(ctx, c, published, digest)
}

// 发布前新增的直接父来源尚不在祖先链中。交付回执时则从持久 B11 取完整链。
// 控制和根读权回调都可能等待，不能沿用此前的来源许可或假定文件仍可用。
func (r *runtime) confirmFork(ctx context.Context, c ports.ControlCommand, digest string, s *projection.State, parent *ports.ForkOrigin) error {
	if err := r.checkControl(ctx, c, digest); err != nil {
		return err
	}
	accesses := r.readAccesses(s, parent != nil)
	if err := r.checkReadAccesses(ctx, accesses); err != nil {
		return err
	}
	// 后一个根的回调可能等待，回查在此之前已经允许的各根。
	// 宿主还须在策略修订失效时取消请求，或串行化修订与提交。
	for i := len(accesses) - 2; i >= 0; i-- {
		if err := r.allowContext(ctx, accesses[i]); err != nil {
			return err
		}
	}
	guard := r.cfg.AuthorizeForkSource
	if parent != nil {
		if err := projection.CheckSource(ctx, guard, c.TenantID, *parent); err != nil {
			return err
		}
	}
	if err := s.ConfirmPrefix(ctx, r.cfg.Log, guard); err != nil {
		return err
	}
	// 动态策略可绑定本次调用的取消信号。回调即使返回允许也不能忽略撤销。
	return ctx.Err()
}

// 加载父历史和持久化可能耗时。提交及交付前复核控制权限和当前受信主体。
func (r *runtime) checkControl(ctx context.Context, c ports.ControlCommand, digest string) error {
	_, current, err := r.authorizeControl(ctx, c)
	if err != nil {
		return err
	}
	if current != digest {
		return ports.ErrCommandConflict
	}
	return nil
}

func (r *runtime) createBranch(ctx context.Context, header ports.SessionHeader) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.check(header.TenantID); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w, err := r.cfg.Log.Create(ctx, header)
	if err != nil {
		return err
	}
	return w.Close(context.WithoutCancel(ctx))
}

func (r *runtime) forkReceipt(ctx context.Context, c ports.ControlCommand, s *projection.State, digest string) (ports.CommandReceipt, error) {
	if s.Fork == nil || s.Fork.SourceSessionID != c.SessionID || s.Fork.ThroughSeq != c.ThroughSeq ||
		s.Fork.CommandID != c.ID || s.Digests[c.ID] != digest {
		return ports.CommandReceipt{}, ports.ErrCommandConflict
	}
	if !r.compatible(s) {
		return ports.CommandReceipt{}, ports.ErrBinding
	}
	if err := r.confirmFork(ctx, c, digest, s, nil); err != nil {
		return ports.CommandReceipt{}, err
	}
	return s.Receipts[c.ID], nil
}

// 订阅可能缓存已解密的后续事件。即使没有新的写入也要检查来源是否仍可读取。
func (h *handle) checkForkRead(ctx context.Context) error {
	return h.checkPageRead(ctx, nil, nil)
}

func (h *handle) checkPageRead(ctx context.Context, page *jsonl.Cursor, cache *subscriptionPage) error {
	h.mu.Lock()
	s := h.s
	branch, seq := s.Fork != nil, s.LastSeq
	historical := page != nil && h.closed()
	var accesses []ports.ContextAccess
	if cache.matches(seq, historical) {
		accesses = cache.accesses
	} else {
		accesses = h.r.readAccesses(s, historical)
		if cache != nil {
			cache.seq, cache.historical, cache.accesses = seq, historical, accesses
		}
	}
	if !branch && len(accesses) == 0 {
		h.mu.Unlock()
		return nil
	}
	h.mu.Unlock()
	// 只复用当前租约或旧句柄已验证批尾的投影。授权逐次执行，回调期间有新提交则完整重读。
	drain := page != nil && (page.Draining() || historical && cache != nil && cache.check != nil && cache.historicalPage)
	if !h.closed() || drain {
		if branch {
			if err := s.AuthorizeAncestors(ctx, h.r.cfg.AuthorizeForkSource); err != nil {
				return err
			}
		}
		if err := h.r.checkReads(ctx, s, accesses); err != nil {
			return err
		}
		if !branch || s.VerifyAncestors(page.PageContext(ctx)) {
			h.mu.Lock()
			if drain && seq == s.LastSeq {
				h.mu.Unlock()
				return nil // Next 在交付前还会检查旧写者的完整前缀
			}
			if !h.closed() && seq == s.LastSeq {
				ok, err := h.verifyTail(page.PageContext(ctx))
				h.mu.Unlock()
				if ok || err != nil {
					return err
				}
			} else {
				h.mu.Unlock()
			}
		}
	}
	// 旧订阅不能依赖接管后的内容或权限。没有可复用的祖先证明时回到原批尾。
	if historical && cache != nil {
		old, err := projection.LoadThrough(ctx, h.r.cfg.Log, s.TenantID, s.SessionID, h.r.cfg.AuthorizeForkSource, seq)
		if err != nil {
			return err
		}
		if old.Subject != h.r.cfg.Subject || old.HistoryDigest() != s.HistoryDigest() {
			return ports.ErrDenied
		}
		if err = h.r.checkReads(ctx, old, h.r.readAccesses(old, true)); err != nil {
			return err
		}
		return old.ConfirmPrefix(ctx, h.r.cfg.Log, h.r.cfg.AuthorizeForkSource)
	}
	disk, err := h.r.read(ctx, s.TenantID, s.SessionID)
	if err != nil || page == nil {
		return err
	}
	// 完整重放的授权回调也可能再次写入。批尾仍在移动时交还游标，
	// 由消费者重试，不能按过期的来源集合交付，也不能无限重放。
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.closed() && disk.LastSeq != h.s.LastSeq {
		return ports.ErrSeqConflict
	}
	return nil
}
