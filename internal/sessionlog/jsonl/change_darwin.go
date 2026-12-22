package jsonl

import (
	"os"
	"syscall"
)

// 只作额外的失效信号。完整性另由批次校验、独占写租约和密文读回保障。
func unchanged(before, after os.FileInfo) bool {
	return before.Sys().(*syscall.Stat_t).Ctimespec == after.Sys().(*syscall.Stat_t).Ctimespec
}
