package jsonl

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/izhl/z-harness/api/ports"
)

var errPrivate = errors.New("session storage requires owned, private directories (0700) and regular files (0600)")

func contains(a, b string) bool {
	rel, err := filepath.Rel(a, b)
	return err == nil && (rel == "." || filepath.IsLocal(rel))
}

// 检查目录身份，覆盖父路径中的符号链接及不区分大小写的文件系统。
func separateRoots(a, b string) error {
	// 两个末级目录必须是真目录，每次检查各自的身份。同父目录只解析、
	// 遍历一次祖先，不在两次调用间缓存校验结果。
	left, err := os.Lstat(a)
	if err != nil {
		return err
	}
	right, err := os.Lstat(b)
	if err != nil {
		return err
	}
	if !left.IsDir() || !right.IsDir() || os.SameFile(left, right) {
		return ports.ErrKeyUnavailable
	}
	first, second := filepath.Dir(a), filepath.Dir(b)
	for _, parent := range []string{first, second} {
		path, err := filepath.EvalSymlinks(parent)
		if err != nil {
			return err
		}
		for {
			info, err := os.Stat(path)
			if err != nil {
				return err
			}
			if os.SameFile(left, info) || os.SameFile(right, info) {
				return ports.ErrKeyUnavailable
			}
			next := filepath.Dir(path)
			if next == path {
				break
			}
			path = next
		}
		if first == second {
			break
		}
	}
	return nil
}

func privateDir(path string, create bool) error {
	if create {
		if err := os.MkdirAll(path, 0700); err != nil {
			return err
		}
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || !private(info) || info.Mode().Perm() != 0700 {
		return errPrivate
	}
	return nil
}

func privateFile(path string, flags int) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || !private(info) || info.Mode().Perm() != 0600 {
		return nil, errPrivate
	}
	f, err := os.OpenFile(path, flags|safeOpen, 0)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		f.Close()
		return nil, errPrivate
	}
	return f, nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// replace 在同一目录发布已同步的文件，读取者不会看到半份初始批次或代次。
func replace(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".staging-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := syncedWrite(f, data); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncedWrite(f *os.File, data []byte) error {
	_, err := f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

type files struct {
	log, key, epoch string
}

func (s *Store) paths(tenant ports.TenantID, id ports.SessionID, create bool) (files, error) {
	sessions := filepath.Join(s.data, "sessions")
	dir := filepath.Join(sessions, string(tenant))
	for _, path := range []string{sessions, dir} {
		if err := privateDir(path, create); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return files{}, ports.ErrNotFound
			}
			return files{}, err
		}
		if create {
			if err := syncDir(filepath.Dir(path)); err != nil {
				return files{}, err
			}
		}
	}
	base := filepath.Join(dir, string(id))
	result := files{
		log: base + ".jsonl", epoch: base + ".epoch",
		key: filepath.Join(s.keys, string(tenant), string(id)+".key"),
	}
	_, err := os.Lstat(result.log)
	switch {
	case err == nil && create:
		return files{}, ports.ErrAlreadyExists
	case errors.Is(err, os.ErrNotExist) && !create:
		return files{}, ports.ErrNotFound
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return files{}, err
	}
	if err := privateDir(s.keys, create); err != nil {
		return files{}, errors.Join(ports.ErrKeyUnavailable, err)
	}
	if err := separateRoots(s.data, s.keys); err != nil {
		return files{}, err
	}
	if err := privateDir(filepath.Dir(result.key), create); err != nil {
		return files{}, errors.Join(ports.ErrKeyUnavailable, err)
	}
	if create {
		if err := syncDir(s.keys); err != nil {
			return files{}, err
		}
	}
	return result, nil
}

func readSmall(path string, size int) ([]byte, error) {
	f, err := privateFile(path, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	// 密钥和代次每帧重新读取。按固定长度多读一字节，拒绝短读和多余尾部。
	b := make([]byte, size+1)
	if n, err := f.ReadAt(b, 0); n != size || err != io.EOF {
		clear(b)
		return nil, ports.ErrCorrupt
	}
	return b[:size], nil
}

const keySize = 32

func (p files) loadKey() (cipher.AEAD, error) {
	key, err := readSmall(p.key, keySize)
	if err != nil {
		return nil, errors.Join(ports.ErrKeyUnavailable, err)
	}
	defer clear(key)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// 单独持久化代次，防止进程在取得写权和追加第一个事件之间退出后复用代次。
func (s stream) epochAAD() []byte {
	return fmt.Appendf(nil, "epoch/v1:%s/%s", s.tenant, s.id)
}

func (s stream) readEpoch(path string, minimum ports.LeaseEpoch) (ports.LeaseEpoch, error) {
	data, err := readSmall(path, 8+s.aead.Overhead())
	if err != nil {
		return 0, errors.Join(ports.ErrCorrupt, err)
	}
	raw, err := s.aead.Open(nil, nil, data, s.epochAAD())
	if err != nil {
		return 0, errors.Join(ports.ErrKeyUnavailable, ports.ErrCorrupt)
	}
	epoch := ports.LeaseEpoch(binary.BigEndian.Uint64(raw))
	if epoch < minimum || epoch == 0 {
		return 0, ports.ErrCorrupt
	}
	return epoch, nil
}

func (s stream) writeEpoch(path string, epoch ports.LeaseEpoch) error {
	if epoch == 0 {
		return ports.ErrCorrupt
	}
	raw := binary.BigEndian.AppendUint64(nil, uint64(epoch))
	return replace(path, s.aead.Seal(nil, nil, raw, s.epochAAD()))
}

func validID(s string) bool {
	return len(s) >= 1 && len(s) <= 160 && s != "." && s != ".." &&
		strings.IndexFunc(s, func(c rune) bool {
			return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.')
		}) < 0
}
