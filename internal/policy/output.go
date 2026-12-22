// Package policy 负责输出检查。整条审核的片段只能进入有界加密缓冲。
package policy

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

const MaxFrame = 8192

func Snapshot(o api.Options) *ports.OutputSnapshot {
	frame, message := "audit", "audit"
	if o.FilterFrame != nil {
		frame = "enforce"
	}
	if o.FilterOutput != nil {
		message = "enforce"
	}
	return &ports.OutputSnapshot{Modes: "per-frame/" + frame + "+per-message/" + message, Version: o.PolicyVersion, BufferBytes: o.BufferBytes}
}
func Buffered(s *ports.OutputSnapshot) bool {
	return s != nil && strings.Contains(s.Modes, "per-message/enforce")
}

type Buffer struct {
	cfg   api.Options
	send  func(string) error
	plain strings.Builder
	aead  cipher.AEAD
	data  [][]byte
	size  int
}

func New(o api.Options, send func(string) error) (*Buffer, error) {
	b := &Buffer{cfg: o, send: send}
	if o.FilterOutput == nil {
		return b, nil
	}
	key := make([]byte, 32)
	rand.Read(key)
	block, err := aes.NewCipher(key)
	clear(key)
	if err != nil {
		return nil, err
	}
	b.aead, err = cipher.NewGCMWithRandomNonce(block)
	return b, err
}

func frames(s string, emit func(string) error) error {
	if !utf8.ValidString(s) {
		return ports.ErrModelProtocol
	}
	for len(s) > 0 {
		n := min(len(s), MaxFrame)
		for n < len(s) && !utf8.RuneStart(s[n]) {
			n--
		}
		if err := emit(s[:n]); err != nil {
			return err
		}
		s = s[n:]
	}
	return nil
}

func filter(ctx context.Context, f func(context.Context, string) (string, error), s string) (text string, err error) {
	if f == nil {
		return s, nil
	}
	defer func() {
		if recover() != nil {
			text, err = "", ports.ErrPolicyUnavailable
		}
	}()
	text, err = f(ctx, s)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if errors.Is(err, ports.ErrPolicyUnavailable) {
		return "", ports.ErrPolicyUnavailable
	}
	if err != nil || !utf8.ValidString(text) {
		return "", errors.Join(ports.ErrDenied, ports.ErrOutputBlocked)
	}
	return text, nil
}

// Add 不跨增量等待，按 UTF-8 边界切帧。多粒度策略先执行帧检查再执行整条检查。
func (b *Buffer) Add(ctx context.Context, delta string) error {
	return frames(delta, func(piece string) error {
		text, err := filter(ctx, b.cfg.FilterFrame, piece)
		if err != nil {
			return err
		}
		if text == "" {
			return nil
		}
		if b.aead != nil {
			b.size += len(text) + b.aead.Overhead()
			if b.size > b.cfg.BufferBytes {
				return ports.ErrBufferExceeded
			}
			b.data = append(b.data, b.aead.Seal(nil, nil, []byte(text), nil))
			return nil
		}
		if b.plain.Len()+len(text) > 8<<20 {
			return ports.ErrBufferExceeded
		}
		return frames(text, func(part string) error {
			if err := b.send(part); err != nil {
				return err
			}
			b.plain.WriteString(part)
			return nil
		})
	})
}

func (b *Buffer) Finish(ctx context.Context) (string, []string, error) {
	if b.aead == nil {
		return b.plain.String(), nil, nil
	}
	plain := make([]byte, 0, b.size)
	defer func() { clear(plain) }()
	for _, ciphertext := range b.data {
		var err error
		plain, err = b.aead.Open(plain, nil, ciphertext, nil)
		if err != nil {
			return "", nil, ports.ErrPolicyUnavailable
		}
	}
	out, err := filter(ctx, b.cfg.FilterOutput, string(plain))
	if err != nil {
		return "", nil, err
	}
	if len(out) > b.cfg.BufferBytes {
		return "", nil, ports.ErrBufferExceeded
	}
	var chunks []string
	err = frames(out, func(s string) error { chunks = append(chunks, s); return nil })
	return out, chunks, err
}
