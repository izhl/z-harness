// Package jsonl 提供单机、单写者的加密会话日志。
package jsonl

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

// Store 在本实例内串行化同租户的落盘和快照，跨进程使用数据目录独占锁。
type Store struct {
	commands map[ports.TenantID]*claims
	// ObserveRead 仅用于独立基准测试，记录逻辑读量与解码截止点。
	ObserveRead func(ports.SessionID, string, int64, ports.EventSeq)
	readers     int
	// CreationCheckpoint 仅用于内部进程故障测试，须在首次使用前设置。
	CreationCheckpoint func(string)
	data, keys         string
	now                func() time.Time

	mu       sync.Mutex
	dir      *os.File
	active   map[string]*writer
	tenants  map[ports.TenantID]int // 只计入当前仍登记的写者
	syncing  map[ports.TenantID]chan struct{}
	handoffs []handoff // 按正常释放顺序有界保留，逐会话消费
}

// 单实例内只保留最近 16 个尚未接管的会话。线性查找的上限固定，
// 不为长期闲置的会话保存写者、密钥或索引。调用方持有 s.mu。
const maxHandoffs = 16

func (s *Store) takeHandoff(t ports.TenantID, id ports.SessionID) handoff {
	for i, proof := range s.handoffs {
		if proof.chain.tenant == t && proof.chain.id == id {
			s.handoffs = slices.Delete(s.handoffs, i, i+1)
			return proof
		}
	}
	return handoff{}
}

var _ ports.SessionLog = (*Store)(nil)

// New 不访问磁盘。两个独立的私有目录会在首次 Create 时创建。
func New(dataDir, keyDir string) (*Store, error) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		return nil, errors.ErrUnsupported
	}
	if dataDir == "" || keyDir == "" || !filepath.IsAbs(dataDir) || !filepath.IsAbs(keyDir) {
		return nil, errors.New("absolute data and key directories required")
	}
	data, keys := filepath.Clean(dataDir), filepath.Clean(keyDir)
	if contains(data, keys) || contains(keys, data) {
		return nil, errors.New("data and key directories must be separate")
	}
	return &Store{data: data, keys: keys, now: time.Now, active: make(map[string]*writer), tenants: make(map[ports.TenantID]int)}, nil
}

// 同租户共享命令索引。等待期间不持有全局锁，返回时恢复调用方的锁。
// 只允许取消等待，已写入的批次仍须完成同步。
func (s *Store) waitSync(ctx context.Context, t ports.TenantID) error {
	for s.syncing[t] != nil {
		done := s.syncing[t]
		s.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			s.mu.Lock()
			return ctx.Err()
		}
		s.mu.Lock()
	}
	return ctx.Err()
}

func (s *Store) lock(create bool) error {
	if s.dir != nil {
		return nil
	}
	if err := privateDir(s.data, create); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ports.ErrNotFound
		}
		return err
	}
	dir, err := os.OpenFile(s.data, os.O_RDONLY|safeOpen, 0)
	if err != nil {
		return err
	}
	if err := lockDir(dir); err != nil {
		dir.Close()
		return err
	}
	s.dir = dir
	return nil
}

func (s *Store) unlockIdle() {
	if len(s.active) == 0 && s.readers == 0 && s.dir != nil {
		s.dir.Close()
		s.dir = nil
		s.commands = nil
	}
}

func (s *Store) Create(ctx context.Context, header ports.SessionHeader) (ports.WriteHandle, error) {
	return s.write(ctx, header, true, nil)
}

func (s *Store) AcquireWrite(ctx context.Context, tenant ports.TenantID, id ports.SessionID, owner string, ttl time.Duration) (ports.WriteHandle, error) {
	return s.write(ctx, ports.SessionHeader{TenantID: tenant, SessionID: id, Owner: owner, TTL: ttl}, false, nil)
}

// AcquireForResume 让取得租约后的投影复用本次完整校验结果。快照只交给调用方，
// 不留在写句柄或 Store 内。祖先仍按原始批尾读取、授权。
func (s *Store) AcquireForResume(ctx context.Context, tenant ports.TenantID, id ports.SessionID, owner string, ttl time.Duration) (ports.WriteHandle, ports.SessionLog, error) {
	v := &resumeView{Store: s}
	w, err := s.write(ctx, ports.SessionHeader{TenantID: tenant, SessionID: id, Owner: owner, TTL: ttl}, false, v)
	if err != nil {
		return nil, nil, err
	}
	return w, v, nil
}

type resumeView struct {
	*Store
	w       *writer
	batches []ports.CommittedBatch
}

func (v *resumeView) OpenRead(ctx context.Context, tenant ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	w := v.w
	if tenant != w.tenant || id != w.id {
		return v.Store.OpenRead(ctx, tenant, id)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := w.checkRead(ctx); err != nil {
		return nil, err
	}
	if len(v.batches) == 0 {
		return nil, ports.ErrCorrupt
	}
	if w.seq != v.batches[len(v.batches)-1].LastSeq {
		return nil, ports.ErrSeqConflict
	}
	return &reader{batches: v.batches}, nil
}

func (w *writer) checkRead(ctx context.Context) error {
	if err := w.check(ctx); err != nil {
		return err
	}
	if _, err := w.store.paths(w.tenant, w.id, false); err != nil {
		return err
	}
	return w.validateStorage()
}

func (s *Store) write(ctx context.Context, h ports.SessionHeader, create bool, view *resumeView) (ports.WriteHandle, error) {
	if !validID(string(h.TenantID)) || !validID(string(h.SessionID)) || h.Owner == "" || !utf8.ValidString(h.Owner) || h.TTL < 0 {
		return nil, os.ErrInvalid
	}
	if h.TTL == 0 {
		h.TTL = 30 * time.Second
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.waitSync(ctx, h.TenantID); err != nil {
		return nil, err
	}
	// 尝试即消费。即使打开目录、文件或密钥失败，旧证明也不能被复用。
	last := s.takeHandoff(h.TenantID, h.SessionID)
	if err := s.lock(create); err != nil {
		return nil, err
	}
	defer s.unlockIdle()
	p, err := s.paths(h.TenantID, h.SessionID, create)
	if err != nil {
		return nil, err
	}
	if prev := s.active[p.log]; prev != nil {
		if s.now().Before(prev.expires) {
			return nil, ports.ErrLocked
		}
		if err := prev.detach(); err != nil {
			return nil, err
		}
	}
	w := &writer{
		store: s, paths: p, owner: h.Owner, ttl: h.TTL, history: sha256.New(),
		stream: stream{tenant: h.TenantID, id: h.SessionID},
	}
	if create {
		err = w.create(ctx, p, h.Events)
	} else if w.aead, err = p.loadKey(); err == nil {
		err = w.resume(ctx, p, view, last)
	}
	if err != nil {
		if w.file != nil {
			w.file.Close()
		}
		return nil, err
	}
	if create {
		w.stamp, err = w.file.Stat()
		if err != nil {
			w.file.Close()
			return nil, err
		}
	}
	if w.chain == nil {
		w.chain = &leaseChain{tenant: h.TenantID, id: h.SessionID}
	}
	w.keyProof = w.aead.Seal(nil, nil, nil, w.epochAAD())
	w.tail.reset(w.end)
	w.expires = s.now().Add(w.ttl)
	s.active[p.log] = w
	s.tenants[w.tenant]++
	return w, nil
}

func (w *writer) resume(ctx context.Context, p files, view *resumeView, last handoff) error {
	f, err := privateFile(p.log, os.O_RDWR|os.O_APPEND)
	if err != nil {
		return err
	}
	w.file = f
	before, err := f.Stat()
	if err != nil {
		return err
	}
	snap, err := w.scan(ctx, io.TeeReader(f, w.history), view != nil)
	if pos, e := f.Seek(0, io.SeekCurrent); e == nil {
		w.store.observe(w.id, "resume", pos, snap.seq)
	}
	if err != nil {
		return err
	}
	epoch, err := w.readEpoch(p.epoch, snap.epoch)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w.stamp, err = f.Stat()
	if err != nil {
		return err
	}
	if !unchanged(before, w.stamp) || before.Size() != w.stamp.Size() {
		return ports.ErrCorrupt
	}
	if w.stamp.Size() == snap.end {
		if last.chain != nil && last.matches(w.stamp, epoch, 0, snap.end, w.history.Sum(nil)) {
			w.chain = last.chain
		}
	} else {
		// 未闭合尾部可能已被预读，只保留校验成功的完整批次。
		w.history.Reset()
		n, err := io.Copy(w.history, io.NewSectionReader(f, 0, snap.end))
		w.store.observe(w.id, "tail", n, snap.seq)
		if err != nil || n != snap.end {
			return ports.ErrCorrupt
		}
		if err := f.Truncate(snap.end); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		w.stamp, err = f.Stat()
		if err != nil {
			return err
		}
	}
	if view != nil {
		view.w, view.batches = w, snap.batches
	}
	w.seq, w.epoch = snap.seq, epoch+1
	w.end = snap.end
	return w.writeEpoch(p.epoch, w.epoch)
}

func (s *Store) OpenRead(ctx context.Context, tenant ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	return s.OpenThrough(ctx, tenant, id, 0)
}

// OpenThrough 仅解码完整批次至指定批尾。锁内固定文件与长度，解密不阻塞其他会话。
func (s *Store) OpenThrough(ctx context.Context, tenant ports.TenantID, id ports.SessionID, through ports.EventSeq) (ports.Reader, error) {
	if !validID(string(tenant)) || !validID(string(id)) {
		return nil, os.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.waitSync(ctx, tenant); err != nil {
		return nil, err
	}
	if err := s.lock(false); err != nil {
		return nil, err
	}
	defer s.unlockIdle()
	p, err := s.paths(tenant, id, false)
	if err != nil {
		return nil, err
	}
	aead, err := p.loadKey()
	if err != nil {
		return nil, err
	}
	st := stream{tenant: tenant, id: id, aead: aead}
	f, err := privateFile(p.log, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	s.readers++
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.readers-- }()
	limited := &io.LimitedReader{R: f, N: info.Size()}
	var input io.Reader = limited
	digest := sha256.New()
	if through != 0 {
		input = io.TeeReader(limited, digest)
	}
	snap, err := st.scanTo(ctx, input, true, through)
	count := info.Size() - limited.N
	s.observe(id, "scan", count, snap.seq)
	if err != nil {
		return nil, err
	}
	if _, err := st.readEpoch(p.epoch, snap.epoch); err != nil {
		return nil, err
	}
	rd := &reader{batches: snap.batches}
	if through != 0 {
		// 只保留固定范围的密文摘要，不把种子或解密密钥放进校验器。
		expected := digest.Sum(nil)
		seal := aead.Seal(nil, nil, nil, expected)
		epoch := snap.epoch
		rd.verify = func(ctx context.Context) error { return s.verifyPrefix(ctx, tenant, id, epoch, count, expected, seal) }
	}
	return rd, nil
}
