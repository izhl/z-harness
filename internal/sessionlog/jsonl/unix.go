//go:build linux || darwin

package jsonl

import (
	"errors"
	"os"
	"syscall"

	"github.com/izhl/z-harness/api/ports"
)

const safeOpen = syscall.O_NOFOLLOW | syscall.O_NONBLOCK

func lockDir(f *os.File) error {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_NB|syscall.LOCK_EX)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return ports.ErrLocked
	}
	return err
}

func private(info os.FileInfo) bool {
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Geteuid() && (info.IsDir() || st.Nlink == 1)
}
