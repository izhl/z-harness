package agent

import (
	"context"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

// 只保留本租约内最近的逻辑请求批和预留批的位置与内容摘要，不保留报文副本。
type requestBatch struct {
	after  ports.EventSeq
	digest string
}
type requestProofs struct {
	envelope, attempt requestBatch
}

func (p *requestProofs) observe(after ports.EventSeq, events []ports.SessionEvent) {
	for _, e := range events {
		switch e.Type {
		case "request/envelope-recorded":
			*p = requestProofs{envelope: requestBatch{after, event.Digest(events)}}
		case "request/attempt-started":
			p.attempt = requestBatch{after, event.Digest(events)}
		}
	}
}

// 派发前仍从同一持久快照取回两批，逐批校验完整性及与原提交的对应关系。
func (h *handle) verifyDispatch(ctx context.Context) (bool, error) {
	if l, ok := h.r.cfg.Log.(*jsonl.Store); ok {
		return l.VerifyTail(ctx, h.w, true)
	}
	w, ok := h.w.(ports.VerifiedWriter)
	if !ok {
		return false, nil
	}
	h.mu.Lock()
	p, through := h.proofs, h.s.LastSeq
	h.mu.Unlock()
	if p.envelope.digest == "" || p.attempt.digest == "" || p.envelope.after >= p.attempt.after {
		return false, nil // 跨租约重试缺少原请求批，完整重建。
	}
	if err := h.readRequestBatches(ctx, p, through); err != nil {
		return false, err
	}
	return w.VerifyPrefix(ctx, w.Epoch(), through)
}

func (h *handle) readRequestBatches(ctx context.Context, p requestProofs, through ports.EventSeq) error {
	t, id := h.s.TenantID, h.s.SessionID
	rd, err := h.r.cfg.Log.OpenRead(ctx, t, id)
	if err != nil {
		return err
	}
	defer rd.Close(context.WithoutCancel(ctx))
	for _, want := range []requestBatch{p.envelope, p.attempt} {
		page, err := rd.ReadBatches(ctx, want.after, 1)
		if err != nil {
			return err
		}
		if len(page) != 1 {
			return ports.ErrCorrupt
		}
		b := page[0]
		if err := ports.ValidateBatch(b, t, id, want.after, h.w.Epoch()); err != nil {
			return err
		}
		if b.Events[0].LeaseEpoch != h.w.Epoch() || b.LastSeq > through {
			return ports.ErrCorrupt
		}
		events := make([]ports.SessionEvent, len(b.Events))
		for i, e := range b.Events {
			events[i] = ports.SessionEvent{Type: e.Type, Payload: e.Payload}
		}
		if event.Digest(events) != want.digest {
			return ports.ErrCorrupt
		}
	}
	return nil
}

// 调用方持有句柄锁，无法证明原前缀时仍走完整读取。
func (h *handle) verifyTail(ctx context.Context) (bool, error) {
	if l, ok := h.r.cfg.Log.(*jsonl.Store); ok {
		return l.VerifyTail(ctx, h.w, false)
	}
	if w, ok := h.w.(ports.VerifiedWriter); ok {
		return w.VerifyPrefix(ctx, w.Epoch(), h.s.LastSeq)
	}
	return false, nil
}

func (h *handle) verifiedHistory(ctx context.Context) (ports.EventSeq, string, error) {
	if err := h.checkForkRead(ctx); err != nil {
		return 0, "", err
	}
	h.mu.Lock()
	ok, err := h.verifyTail(ctx)
	if ok {
		seq, digest := h.s.LastSeq, h.s.HistoryDigest()
		h.mu.Unlock()
		return seq, digest, nil
	}
	h.mu.Unlock()
	if err != nil {
		return 0, "", err
	}
	disk, err := h.r.read(ctx, h.s.TenantID, h.s.SessionID)
	if err != nil {
		return 0, "", err
	}
	return disk.LastSeq, disk.HistoryDigest(), nil
}
