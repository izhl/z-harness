package jsonl

import (
	"os"
	"syscall"
)

func unchanged(before, after os.FileInfo) bool {
	return before.Sys().(*syscall.Stat_t).Ctim == after.Sys().(*syscall.Stat_t).Ctim
}
