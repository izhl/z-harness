package agent

import (
	"bytes"
	"context"
	"errors"
	"sync"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

type subscription struct {
	h         *handle
	closeOnce sync.Once
	mu        sync.Mutex
	done      chan struct{}
	after     ports.EventSeq
	batch     *subscriptionPage
	cursor    jsonl.Cursor
	position  batchPosition
}

// 只在这一页内复用同一投影的来源描述。授权结果不随页保存。
type subscriptionPage struct {
	events         []ports.EventEnvelope
	seq            ports.EventSeq
	historical     bool
	accesses       []ports.ContextAccess
	check          func(context.Context) error
	historicalPage bool
	bounds         []batchPosition
}

func (p *subscriptionPage) matches(seq ports.EventSeq, historical bool) bool {
	return p != nil && p.seq != 0 && p.seq == seq && p.historical == historical
}

func (h *handle) Subscribe(ctx context.Context, after ports.EventSeq) (ports.Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.available() {
		return nil, ports.ErrClosed
	}
	if after > h.s.LastSeq {
		return nil, ports.ErrInvalidCursor
	}
	return &subscription{h: h, after: after, done: make(chan struct{})}, nil
}

func (s *subscription) Close() error {
	s.closeOnce.Do(func() { close(s.done); s.swap(nil) })
	return nil
}

// Close 可与慢消费者并发。换出一页再检查授权，回调期间不持锁。
func (s *subscription) swap(page *subscriptionPage) *subscriptionPage {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.batch
	select {
	case <-s.done:
		s.batch = nil
	default:
		s.batch = page
	}
	return old
}

func (s *subscription) Next(ctx context.Context) (ports.EventEnvelope, error) {
	var zero ports.EventEnvelope
	for {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		select {
		case <-s.done:
			return zero, ports.ErrClosed
		default:
		}
		if batch := s.swap(nil); batch != nil {
			// 活动页不能跨越写者释放。重新按原写者的最终批尾读取并授权。
			if _, ok := s.h.r.cfg.Log.(*jsonl.Store); ok && s.h.closed() && !s.cursor.Draining() {
				s.cursor = jsonl.Cursor{}
				continue
			}
			if len(batch.bounds) > 0 && !batch.historicalPage && s.h.closed() {
				continue
			}
			if err := s.h.checkPageRead(ctx, &s.cursor, batch); err != nil {
				s.cursor = jsonl.Cursor{}
				return zero, err
			}
			if batch.check != nil {
				if err := batch.check(ctx); err != nil {
					return zero, err
				}
			}
			if err := s.cursor.Check(ctx); err != nil {
				s.cursor = jsonl.Cursor{}
				if errors.Is(err, ports.ErrClosed) || errors.Is(err, ports.ErrLeaseExpired) {
					continue
				}
				return zero, err
			}
			select {
			case <-s.done:
				return zero, ports.ErrClosed
			default:
			}
			e := batch.events[0]
			if e.Seq != s.after+1 {
				return zero, ports.ErrInvalidCursor
			}
			if len(batch.bounds) > 0 {
				if !batch.historicalPage && s.h.closed() {
					continue
				}
				s.position = batch.bounds[0]
				if e.Seq == s.position.last {
					batch.bounds = batch.bounds[1:]
				}
			}
			if len(batch.events) > 1 {
				batch.events[0] = zero
				batch.events = batch.events[1:]
				s.swap(batch)
			}
			s.after = e.Seq
			return e, nil
		}
		h := s.h
		h.mu.Lock()
		last, changed, closed := h.s.LastSeq, h.changed, h.closed()
		h.mu.Unlock()
		if s.after < last {
			if err := s.fetch(ctx, last); err != nil {
				return zero, err
			}
			continue
		}
		if closed {
			return zero, ports.ErrClosed
		}
		select {
		case <-s.done:
			return zero, ports.ErrClosed
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-h.done:
		case <-changed:
		}
	}
}

// 持久读取按批尾定位。外部游标允许落在批内，首次补拉时跳过已见前缀。
func (s *subscription) fetch(ctx context.Context, last ports.EventSeq) error {
	h := s.h
	if store, ok := h.r.cfg.Log.(*jsonl.Store); ok {
		read := store.ReadPage
		if h.closed() {
			read = store.ReadDrain
		}
		page, err := read(ctx, h.w, &s.cursor, s.after, last)
		if err != nil {
			s.cursor = jsonl.Cursor{}
			if errors.Is(err, ports.ErrClosed) && h.closed() {
				return nil // 读页时释放，重新获取旧写者最终批尾。
			}
			return err
		}
		if len(page) == 0 {
			return ports.ErrInvalidCursor
		}
		s.swap(&subscriptionPage{events: page})
		return nil
	}
	s.cursor = jsonl.Cursor{}
	return s.fetchExternal(ctx, last)
}

// 批内断点只记位置和原批摘要。没有前缀证明时每帧重新读取该批，不缓存正文。
type batchPosition struct {
	before, last ports.EventSeq
	epoch        ports.LeaseEpoch
	hash         string
}

func (s *subscription) fetchExternal(ctx context.Context, last ports.EventSeq) error {
	h := s.h
	t, id := h.s.TenantID, h.s.SessionID
	page := &subscriptionPage{historicalPage: h.closed()}
	rd, err := h.r.cfg.Log.OpenRead(ctx, t, id)
	if err != nil {
		return err
	}
	defer rd.Close(context.WithoutCancel(ctx))
	if r, ok := rd.(ports.VerifiedReader); ok {
		page.check = r.PrefixCheck()
	}
	limit := 1
	if page.check != nil {
		limit = 8
	}
	cursor, epoch := s.after, s.position.epoch
	if cursor < s.position.last {
		cursor = s.position.before
	}
	// 初次订阅允许任意事件游标。仅第一次需要从头查找所属批次。
	locate := s.position.last == 0 && cursor != 0
	size := 0
	for len(page.bounds) < limit && cursor < last {
		want := limit - len(page.bounds)
		batches, err := rd.ReadBatches(ctx, cursor, want)
		if locate && errors.Is(err, ports.ErrInvalidCursor) {
			cursor, locate = 0, false
			continue
		}
		locate = false
		if err != nil {
			return err
		}
		if len(batches) == 0 || len(batches) > want {
			return ports.ErrInvalidCursor
		}
		for _, b := range batches {
			if err := ports.ValidateBatch(b, t, id, cursor, epoch); err != nil {
				return err
			}
			epoch = b.Events[0].LeaseEpoch
			if epoch > h.w.Epoch() || b.LastSeq > last {
				return ports.ErrCorrupt
			}
			if s.position.last > s.after && cursor == s.position.before && b.BatchHash != s.position.hash {
				return ports.ErrSeqConflict
			}
			if b.LastSeq > s.after {
				page.bounds = append(page.bounds, batchPosition{cursor, b.LastSeq, epoch, b.BatchHash})
				for _, e := range b.Events {
					if e.Seq > s.after {
						e.Payload = bytes.Clone(e.Payload) // 下一次读取或关闭可能复用适配器缓冲区。
						page.events = append(page.events, e)
						size += len(e.Payload)
						if page.check == nil {
							break
						}
					}
				}
			}
			cursor = b.LastSeq
			// 只在完整批边界截页。新写者可能已在旧订阅的最终批尾后继续追加。
			if cursor == last || size >= 1<<20 || len(page.bounds) == limit {
				s.swap(page)
				return nil
			}
		}
	}
	return ports.ErrInvalidCursor
}
