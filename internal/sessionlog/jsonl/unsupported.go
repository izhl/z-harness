//go:build !linux && !darwin

package jsonl

import (
	"errors"
	"os"
)

func unchanged(before, after os.FileInfo) bool { return false }

const safeOpen = 0

func lockDir(*os.File) error   { return errors.ErrUnsupported }
func private(os.FileInfo) bool { return false }
