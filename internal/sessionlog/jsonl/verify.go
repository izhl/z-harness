package jsonl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"hash"
	"io"
	"os"

	"github.com/izhl/z-harness/api/ports"
)

// readback 只跟随一个已验证的独占写租约。恢复一律从完整校验开始。
// 记录每个已同步批次的实际编码，保持常数空间，不缓存第二套历史。
type readback struct {
	start             int64
	digest            hash.Hash
	envelope, attempt bool
}

func (b *readback) reset(end int64) {
	b.start = end
	if b.digest == nil {
		b.digest = sha256.New()
	} else {
		b.digest.Reset()
	}
	b.envelope, b.attempt = false, false
}

func (b *readback) append(data []byte, events []ports.SessionEvent) {
	b.digest.Write(data)
	for _, e := range events {
		switch e.Type {
		case "request/envelope-recorded":
			b.envelope, b.attempt = true, false
		case "request/attempt-started":
			b.attempt = true
		}
	}
}

func (s *Store) observe(id ports.SessionID, kind string, n int64, seq ports.EventSeq) {
	if s.ObserveRead != nil {
		s.ObserveRead(id, kind, n, seq)
	}
}

// VerifyTail 按真实持久字节复核自上次派发检查以来的全部批次。无本次逻辑
// 请求（包括重试）时调用方须走完整重放。来源复核和授权由 Driver 另行执行。
func (s *Store) VerifyTail(ctx context.Context, handle ports.WriteHandle, dispatch bool) (bool, error) {
	w, ok := handle.(*writer)
	if !ok || w.store != s {
		return false, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := w.check(ctx); err != nil {
		return false, err
	}
	b := &w.tail
	if dispatch && (!b.envelope || !b.attempt) {
		return false, nil
	}
	if err := w.validateStorage(); err != nil {
		return false, err
	}
	if b.start < 0 || b.start > w.end {
		return false, ports.ErrCorrupt
	}
	var proof *fileProof
	if !dispatch {
		proof = s.pageFile(ctx, w.paths.log)
		// validateStorage 已核对当前文件、密钥和代次，相同密文范围无需再次打开。
		if proof != nil && proof.matches(w.stamp, w.epoch, b.start, w.end-b.start, b.digest.Sum(nil)) {
			return true, ctx.Err()
		}
	}
	if err := s.prove(ctx, proof, w.id, w.paths.log, w.epoch, b.start, w.end-b.start, b.digest.Sum(nil), "tail"); err != nil {
		return false, err
	}
	if err := w.validateStorage(); err != nil {
		return false, err
	}
	if dispatch {
		b.reset(w.end)
	}
	return true, nil
}

func (s *Store) match(ctx context.Context, id ports.SessionID, path string, start, n int64, expected []byte, kind string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f, err := privateFile(path, os.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	got, err := io.Copy(h, io.NewSectionReader(f, start, n))
	s.observe(id, kind, got, 0)
	if err != nil || got != n || !bytes.Equal(h.Sum(nil), expected) {
		return ports.ErrCorrupt
	}
	return ctx.Err()
}

func (r *reader) PrefixCheck() func(context.Context) error { return r.verify }

// 订阅每帧重验固定祖先的密钥和密文，不再解码、投影全部祖先。
func (s *Store) verifyPrefix(ctx context.Context, t ports.TenantID, id ports.SessionID, epoch ports.LeaseEpoch, n int64, expected, seal []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.waitSync(ctx, t); err != nil {
		return err
	}
	if err := s.lock(false); err != nil {
		return err
	}
	defer s.unlockIdle()
	p, err := s.paths(t, id, false)
	if err != nil {
		return err
	}
	key, err := p.loadKey()
	if err != nil {
		return err
	}
	st := stream{tenant: t, id: id, aead: key}
	current, err := st.readEpoch(p.epoch, epoch)
	if err != nil {
		return err
	}
	if _, err := key.Open(nil, nil, seal, expected); err != nil {
		return ports.ErrCorrupt
	}
	return s.prove(ctx, s.pageFile(ctx, p.log), id, p.log, current, 0, n, expected, "prefix")
}

// 仅同一页的订阅复核可复用已读回的密文字节。密钥、授权、代次和文件身份每帧检查。
// 新一页、代次改变或追加都重新读回。派发和普通重放不使用这些证明。
type fileProof struct {
	info     os.FileInfo
	epoch    ports.LeaseEpoch
	start, n int64
	digest   [sha256.Size]byte
}

type pageProof struct {
	store *Store
	files map[string]*fileProof // 受 store.mu 保护，每个祖先及本会话至多一项
}

type pageContext struct {
	context.Context
	proof *pageProof
}

func (c *Cursor) PageContext(ctx context.Context) context.Context {
	if c == nil || c.page == nil {
		return ctx
	}
	return pageContext{ctx, c.page}
}

func (s *Store) pageFile(ctx context.Context, path string) *fileProof {
	c, ok := ctx.(pageContext)
	if !ok || c.proof.store != s {
		return nil
	}
	if c.proof.files == nil {
		c.proof.files = make(map[string]*fileProof)
	}
	if c.proof.files[path] == nil {
		c.proof.files[path] = new(fileProof)
	}
	return c.proof.files[path]
}

func (p *fileProof) matches(info os.FileInfo, epoch ports.LeaseEpoch, start, n int64, expected []byte) bool {
	return p.info != nil && p.epoch == epoch && p.start == start && p.n == n && bytes.Equal(p.digest[:], expected) &&
		os.SameFile(p.info, info) && p.info.Size() == info.Size() && unchanged(p.info, info)
}

func (s *Store) prove(ctx context.Context, p *fileProof, id ports.SessionID, path string, epoch ports.LeaseEpoch, start, n int64, expected []byte, kind string) error {
	if p == nil {
		return s.match(ctx, id, path, start, n, expected, kind)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	return s.proveInfo(ctx, info, p, id, path, epoch, start, n, expected, kind)
}

// 仅复用本次锁内取得的文件状态。失配读回后仍须重新检查。
func (s *Store) proveInfo(ctx context.Context, info os.FileInfo, p *fileProof, id ports.SessionID, path string, epoch ports.LeaseEpoch, start, n int64, expected []byte, kind string) error {
	if !info.Mode().IsRegular() || !private(info) || info.Mode().Perm() != 0600 || info.Size() < start+n {
		return ports.ErrCorrupt
	}
	if p.matches(info, epoch, start, n, expected) {
		return ctx.Err()
	}
	if err := s.match(ctx, id, path, start, n, expected, kind); err != nil {
		return err
	}
	after, err := os.Lstat(path)
	if err != nil || !os.SameFile(info, after) || info.Size() != after.Size() || !unchanged(info, after) {
		return ports.ErrCorrupt
	}
	*p = fileProof{info: info, epoch: epoch, start: start, n: n, digest: [sha256.Size]byte(expected)}
	return nil
}
