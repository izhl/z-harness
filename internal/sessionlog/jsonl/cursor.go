package jsonl

import (
	"bufio"
	"context"
	"io"
	"os"

	"github.com/izhl/z-harness/api/ports"
)

// Cursor 始终绑定同一写者。只记已校验的批尾和来源证明，不保留文件或历史明文。
type Cursor struct {
	w      *writer
	offset int64
	seq    ports.EventSeq
	epoch  ports.LeaseEpoch
	drain  fileProof
	page   *pageProof
}

// Check 在交付已缓冲事件前检查租约、文件身份、密钥和代次。
func (c *Cursor) Check(ctx context.Context) error {
	if c.w == nil {
		return ctx.Err()
	}
	w := c.w
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	if c.Draining() {
		if err := w.store.waitSync(ctx, w.tenant); err != nil {
			return err
		}
		if err := w.store.lock(false); err != nil {
			return err
		}
		defer w.store.unlockIdle()
		return c.checkDrain(ctx)
	}
	if err := w.check(ctx); err != nil {
		return err
	}
	return w.validateStorage()
}

func (c *Cursor) Draining() bool { return c.drain.info != nil }

// checkDrain 要求原文件、原密钥和原写者提交的完整密文前缀。
// 接管或文件状态改变后重验前缀，绝不把新写者的批次拼入旧游标。
func (c *Cursor) checkDrain(ctx context.Context) error {
	w := c.w
	if err := w.store.waitSync(ctx, w.tenant); err != nil {
		return err
	}
	if w.file != nil || w.history == nil {
		return ports.ErrInvalidCursor
	}
	if _, err := w.store.paths(w.tenant, w.id, false); err != nil {
		return err
	}
	key, err := w.paths.loadKey()
	if err != nil {
		return err
	}
	if _, err := key.Open(nil, nil, w.keyProof, w.epochAAD()); err != nil {
		return ports.ErrKeyUnavailable
	}
	epoch, err := w.readEpoch(w.paths.epoch, max(w.epoch, c.drain.epoch))
	if err != nil {
		return err
	}
	info, err := os.Lstat(w.paths.log)
	if err != nil {
		return err
	}
	if !os.SameFile(w.stamp, info) || info.Size() < w.end || (epoch == w.epoch && info.Size() != w.end) {
		return ports.ErrCorrupt
	}
	if c.provenAppend(info, epoch) {
		c.drain.info = info
		return ctx.Err()
	}
	return w.store.proveInfo(ctx, info, &c.drain, w.id, w.paths.log, epoch, 0, w.end, w.history.Sum(nil), "tail")
}

// 同一指针表示每代接管全扫都匹配上一代的文件、代次、批尾和完整密文摘要。
// 断链时新建标识，不保留前驱链表、密钥或历史。证明被淘汰时走完整重验。
type leaseChain struct {
	tenant ports.TenantID
	id     ports.SessionID
}

type handoff struct {
	chain *leaseChain
	fileProof
}

// 首次交付和代次切换仍读回原前缀。只沿用同代已核验的原批尾，且文件变化必须
// 完全匹配本 Store 连续接管者的已同步追加。调用方持有 store.mu 和目录锁。
func (c *Cursor) provenAppend(info os.FileInfo, epoch ports.LeaseEpoch) bool {
	w, p := c.w, &c.drain
	if p.info == nil || p.epoch != epoch || epoch <= w.epoch || p.info.Size() >= info.Size() {
		return false
	}
	next := w.store.active[w.paths.log]
	return next != nil && next.file != nil && next.epoch == epoch && w.store.now().Before(next.expires) &&
		next.chain == w.chain && p.n == w.end &&
		info.Mode().IsRegular() && private(info) && info.Mode().Perm() == 0600 &&
		info.Size() == next.end && os.SameFile(next.stamp, info) && unchanged(next.stamp, info)
}

// ReadPage 在锁内固定已提交范围，锁外用原批次解码器补读，中断时游标不前移。
func (s *Store) ReadPage(ctx context.Context, handle ports.WriteHandle, c *Cursor, after, through ports.EventSeq) ([]ports.EventEnvelope, error) {
	return s.readPage(ctx, handle, c, after, through, false)
}

// ReadDrain 仅供已释放句柄的原订阅使用，不能取得写权。
func (s *Store) ReadDrain(ctx context.Context, handle ports.WriteHandle, c *Cursor, after, through ports.EventSeq) ([]ports.EventEnvelope, error) {
	return s.readPage(ctx, handle, c, after, through, true)
}

func (s *Store) readPage(ctx context.Context, handle ports.WriteHandle, c *Cursor, after, through ports.EventSeq, drain bool) ([]ports.EventEnvelope, error) {
	w, ok := handle.(*writer)
	if !ok || w.store != s || c.w != nil && (c.w != w || c.seq != after) {
		return nil, ports.ErrInvalidCursor
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	next := *c
	next.w = w
	check := w.checkRead
	if drain {
		if err := s.lock(false); err != nil {
			return nil, err
		}
		s.readers++
		defer func() { s.readers--; s.unlockIdle() }()
		check = next.checkDrain
	}
	if err := check(ctx); err != nil {
		return nil, err
	}
	if through <= after || through > w.seq || c.offset >= w.end {
		return nil, ports.ErrInvalidCursor
	}
	f, err := privateFile(w.paths.log, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || !os.SameFile(w.stamp, info) {
		return nil, ports.ErrCorrupt
	}
	src := io.NewSectionReader(f, c.offset, w.end-c.offset)
	next.page = &pageProof{store: s}
	events, err := next.read(ctx, src, after, through)
	if err != nil {
		return nil, err
	}
	if err := check(ctx); err != nil {
		return nil, err
	}
	*c = next
	return events, nil
}

func (c *Cursor) read(ctx context.Context, src *io.SectionReader, after, through ports.EventSeq) ([]ports.EventEnvelope, error) {
	s := c.w.store
	s.readers++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.readers--
		s.unlockIdle()
	}()
	kind := "page"
	if c.offset == 0 {
		kind = "scan"
	}
	defer func() {
		n, _ := src.Seek(0, io.SeekCurrent) // 包含缓冲预读
		s.observe(c.w.id, kind, n, c.seq)
	}()
	r := bufio.NewReader(src)
	var events []ports.EventEnvelope
	for batches := 0; c.seq < through && batches < 8; {
		b, n, err := c.w.decode(ctx, r, c.seq, c.epoch)
		if err == io.EOF {
			return nil, ports.ErrCorrupt // 独占租约已确认 through 为持久批尾
		}
		if err != nil {
			return nil, err
		}
		if b.LastSeq > through {
			return nil, ports.ErrInvalidCursor
		}
		c.offset += n
		c.seq, c.epoch = b.LastSeq, b.Events[0].LeaseEpoch
		if c.seq <= after {
			continue
		}
		batches++
		for _, e := range b.Events {
			if e.Seq > after {
				events = append(events, e)
			}
		}
	}
	return events, nil
}
