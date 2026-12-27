package jsonl

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/izhl/z-harness/api/ports"
)

// 租户级占用先于接纳批次或分叉创建意图。只保留定长摘要，不复制指令正文、回执或执行状态。
// 同文重试仍从目标日志核对提交结果。跨进程以目录锁排他，锁释放后内存索引失效。
type commandHash [sha256.Size]byte
type claims struct {
	byKey map[commandHash]commandHash
	seal  commandHash
	stamp os.FileInfo
}

func newClaims(tenant ports.TenantID) *claims {
	return &claims{byKey: make(map[commandHash]commandHash), seal: sha256.Sum256([]byte("claims/v1:" + tenant))}
}

func commandPair(t ports.TenantID, session ports.SessionID, id ports.CommandID, digest string) (commandHash, commandHash) {
	key, _ := json.Marshal([]string{"command/v1", string(t), string(id)})
	value, _ := json.Marshal([]string{"target/v1", string(t), string(id), string(session), digest})
	return sha256.Sum256(key), sha256.Sum256(value)
}

func (m *claims) check(key, value commandHash) (bool, error) {
	prior, ok := m.byKey[key]
	if ok && value != prior {
		return false, ports.ErrCommandConflict
	}
	return ok, nil
}

// 每条记录只写键和绑定摘要。固定尾封覆盖租户、顺序及全部既有占用。
// 下一次追加只替换尾封，已提交记录字节不变，截掉整条记录也不能静默重用命令。
const recordSize = 2 * sha256.Size

func (m *claims) extend(record []byte) {
	m.seal = sha256.Sum256(append(m.seal[:], record...))
}

func (s *Store) observeCommands(f *os.File, id ports.SessionID, last ports.EventSeq) {
	if pos, err := f.Seek(0, io.SeekCurrent); err == nil {
		s.observe(id, "commands", pos, last)
	}
}

func (s *Store) readClaims(path string, t ports.TenantID, id ports.SessionID) (*claims, error) {
	f, err := privateFile(path, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	defer s.observeCommands(f, id, 0)
	index := newClaims(t)
	index.stamp, err = f.Stat()
	if err != nil {
		return nil, err
	}
	in := bufio.NewReader(f)
	var b [recordSize]byte
	for {
		n, err := io.ReadFull(in, b[:])
		if err == io.ErrUnexpectedEOF && n == sha256.Size && index.seal == commandHash(b[:]) {
			return index, nil
		}
		if err != nil {
			return nil, ports.ErrCorrupt
		}
		index.extend(b[:])
		key, value := commandHash(b[:]), commandHash(b[sha256.Size:])
		if _, exists := index.byKey[key]; exists {
			return nil, ports.ErrCorrupt
		}
		index.byKey[key] = value
	}
}

// 缺少索引时在目录锁下逐批核对旧日志，遇到历史冲突、缺钥或未能核验的事实时拒绝。
func (s *Store) scanClaims(ctx context.Context, tenant ports.TenantID, dir string) (*claims, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	// 有未完成的创建时，单凭已发布会话无法证明全部占用，不能把丢失索引视为旧库。
	keys, err := os.ReadDir(filepath.Join(s.keys, string(tenant)))
	if err != nil {
		return nil, err
	}
	for _, file := range keys {
		if strings.HasSuffix(file.Name(), ".key.intent") {
			return nil, ports.ErrCorrupt
		}
	}
	index := newClaims(tenant)
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".jsonl.pending") {
			return nil, ports.ErrCorrupt
		}
		id, ok := strings.CutSuffix(entry.Name(), ".jsonl")
		if !ok {
			continue
		}
		if !validID(id) {
			return nil, ports.ErrCorrupt
		}
		if err := s.importSession(ctx, tenant, ports.SessionID(id), index); err != nil {
			return nil, err
		}
	}
	return index, nil
}

func (m *claims) publish(path string) error {
	var data []byte
	for key, value := range m.byKey {
		data = append(append(data, key[:]...), value[:]...)
		m.extend(data[len(data)-recordSize:])
	}
	if err := replace(path, append(data, m.seal[:]...)); err != nil {
		return err
	}
	var err error
	m.stamp, err = os.Lstat(path)
	return err
}

func (s *Store) importSession(ctx context.Context, t ports.TenantID, id ports.SessionID, index *claims) error {
	p, err := s.paths(t, id, false)
	if err != nil {
		return err
	}
	key, err := p.loadKey()
	if err != nil {
		return err
	}
	st := stream{tenant: t, id: id, aead: key}
	f, err := privateFile(p.log, os.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	in := bufio.NewReader(f)
	var seq ports.EventSeq
	defer func() { s.observeCommands(f, id, seq) }()
	var epoch ports.LeaseEpoch
	for {
		batch, _, err := st.decode(ctx, in, seq, epoch)
		if err == io.EOF && seq != 0 {
			_, err = st.readEpoch(p.epoch, epoch)
			return err
		}
		if err != nil {
			return err
		}
		seq, epoch = batch.LastSeq, batch.Events[0].LeaseEpoch
		for _, e := range batch.Events {
			cmd, digest, err := claimOf(e.Type, e.Payload)
			if err != nil {
				return err
			}
			if cmd != "" {
				k, v := commandPair(t, id, cmd, digest)
				if _, err := index.check(k, v); err != nil {
					return err
				}
				index.byKey[k] = v
			}
		}
	}
}

func claimOf(kind string, payload []byte) (ports.CommandID, string, error) {
	if kind != "session/forked" && kind != "command/accepted" {
		return "", "", nil
	}
	var e struct {
		Command ports.CommandID
		Digest  string
		Fork    *ports.ForkOrigin
	}
	if json.Unmarshal(payload, &e) != nil || e.Digest == "" {
		return "", "", ports.ErrCorrupt
	}
	if kind == "session/forked" {
		if e.Fork == nil {
			return "", "", ports.ErrCorrupt
		}
		e.Command = e.Fork.CommandID
	}
	if e.Command == "" {
		return "", "", ports.ErrCorrupt
	}
	return e.Command, e.Digest, nil
}

func (s *Store) claim(ctx context.Context, t ports.TenantID, sid ports.SessionID, id ports.CommandID, digest string, reserve bool) error {
	dir := filepath.Join(s.data, "sessions", string(t))
	path := filepath.Join(dir, ".commands")
	index := s.commands[t]
	if index == nil {
		for _, d := range []string{filepath.Dir(dir), dir} {
			if err := privateDir(d, false); err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return ports.ErrNotFound
				}
				return err
			}
		}
		var err error
		index, err = s.readClaims(path, t, sid)
		if errors.Is(err, os.ErrNotExist) {
			index, err = s.scanClaims(ctx, t, dir)
			if err != nil {
				return err
			}
			if !reserve {
				// 查询不发布或缓存临时索引。真正占用时须在写锁下重新核对。
				_, err = index.check(commandPair(t, sid, id, digest))
				return err
			}
			err = index.publish(path)
		}
		if err != nil {
			return err
		}
		if s.commands == nil {
			s.commands = make(map[ports.TenantID]*claims)
		}
		s.commands[t] = index
	}
	st, err := os.Lstat(path)
	if err != nil || !os.SameFile(index.stamp, st) || !unchanged(index.stamp, st) || st.Size() != int64(len(index.byKey))*recordSize+sha256.Size {
		return ports.ErrCorrupt
	}
	key, value := commandPair(t, sid, id, digest)
	if exists, err := index.check(key, value); err != nil || exists || !reserve {
		return err
	}
	f, err := privateFile(path, os.O_WRONLY)
	if err != nil {
		return err
	}
	if _, err = f.Seek(st.Size()-sha256.Size, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	record := append(key[:], value[:]...)
	index.extend(record)
	if err = syncedWrite(f, append(record, index.seal[:]...)); err != nil {
		delete(s.commands, t)
		return err
	}
	index.byKey[key] = value
	index.stamp, err = os.Lstat(path)
	if err != nil {
		delete(s.commands, t)
	}
	return err
}

// CheckCommand 供受信控制入口提前拒绝已知冲突，最终判定与占用在同一写临界区。
func (s *Store) CheckCommand(ctx context.Context, t ports.TenantID, sid ports.SessionID, id ports.CommandID, digest string) error {
	if !validID(string(t)) || !validID(string(sid)) {
		return ports.ErrInvalidCommand
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.waitSync(ctx, t); err != nil {
		return err
	}
	if err := s.lock(false); err != nil {
		return err
	}
	defer s.unlockIdle()
	return s.claim(ctx, t, sid, id, digest, false)
}

func (w *writer) reserve(ctx context.Context, events []ports.SessionEvent) error {
	for _, e := range events {
		id, digest, err := claimOf(e.Type, e.Payload)
		if err != nil {
			return err
		}
		if id != "" {
			if err := w.store.claim(ctx, w.tenant, w.id, id, digest, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// ReserveCommand 只在核验需要先查询外部状态时提前占用。一般命令由提交路径占用。
func (w *writer) ReserveCommand(ctx context.Context, id ports.CommandID, digest string) error {
	w.store.mu.Lock()
	defer w.store.mu.Unlock()
	if err := w.check(ctx); err != nil {
		return err
	}
	if err := w.validateStorage(); err != nil {
		return err
	}
	return w.store.claim(ctx, w.tenant, w.id, id, digest, true)
}
