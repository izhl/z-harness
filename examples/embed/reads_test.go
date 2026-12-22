package main

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 只统计公开端口的逻辑读量，不用内存快照的耗时推断数据库性能。
type readJournal struct {
	*testJournal
	opens, batchesRead, invalid atomic.Int64
}

func newReadJournal() *readJournal { return &readJournal{testJournal: new(testJournal)} }

type readCounter struct {
	ports.Reader
	log *readJournal
}

func (j *readJournal) OpenRead(ctx context.Context, tenant ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	j.opens.Add(1)
	rd, err := j.testJournal.OpenRead(ctx, tenant, id)
	if err != nil {
		return nil, err
	}
	return &readCounter{rd, j}, nil
}

func (r *readCounter) ReadBatches(ctx context.Context, after ports.EventSeq, max int) ([]ports.CommittedBatch, error) {
	page, err := r.Reader.ReadBatches(ctx, after, max)
	if errors.Is(err, ports.ErrInvalidCursor) {
		r.log.invalid.Add(1)
	}
	r.log.batchesRead.Add(int64(len(page)))
	return page, err
}

type readCount struct{ opens, batches, invalid int64 }

func (j *readJournal) take() readCount {
	return readCount{j.opens.Swap(0), j.batchesRead.Swap(0), j.invalid.Swap(0)}
}

// 仅在此模拟存储中，testJournal 按租户和会话隔离并仅追加不可变批次。
// revision 模拟后端提供的前缀失效信号。正常追加不改变该值。
type verifiedJournal struct {
	*readJournal
	revision atomic.Uint64
}

func newVerifiedJournal() *verifiedJournal { return &verifiedJournal{readJournal: newReadJournal()} }

type verifiedReader struct {
	*readCounter
	check func(context.Context) error
}

func (r *verifiedReader) PrefixCheck() func(context.Context) error { return r.check }

func (j *verifiedJournal) OpenRead(ctx context.Context, tenant ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	revision := j.revision.Load()
	rd, err := j.readJournal.OpenRead(ctx, tenant, id)
	if err != nil {
		return nil, err
	}
	counter := rd.(*readCounter)
	batches := counter.Reader.(*testReader).batches
	index := len(batches) - 1
	boundary, hash := batches[index].BatchID, batches[index].BatchHash
	// 只保留边界标识，不持有整页或打开的读取器。
	return &verifiedReader{counter, func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		j.mu.Lock()
		defer j.mu.Unlock()
		if revision != j.revision.Load() || index >= len(j.batches) ||
			j.batches[index].BatchID != boundary || j.batches[index].BatchHash != hash {
			return ports.ErrSeqConflict
		}
		return nil
	}}, nil
}

type verifiedLease struct {
	*testLease
	journal  *verifiedJournal
	revision uint64
}

func (j *verifiedJournal) Create(ctx context.Context, h ports.SessionHeader) (ports.WriteHandle, error) {
	revision := j.revision.Load()
	w, err := j.testJournal.Create(ctx, h)
	if err != nil {
		return nil, err
	}
	return &verifiedLease{w.(*testLease), j, revision}, nil
}

func (j *verifiedJournal) AcquireWrite(ctx context.Context, tenant ports.TenantID, id ports.SessionID, owner string, ttl time.Duration) (ports.WriteHandle, error) {
	revision := j.revision.Load()
	w, err := j.testJournal.AcquireWrite(ctx, tenant, id, owner, ttl)
	if err != nil {
		return nil, err
	}
	return &verifiedLease{w.(*testLease), j, revision}, nil
}

func (w *verifiedLease) VerifyPrefix(ctx context.Context, epoch ports.LeaseEpoch, through ports.EventSeq) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	j := w.journal
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.active || epoch != w.epoch || epoch != j.epoch {
		return false, ports.ErrStaleEpoch
	}
	if w.revision != j.revision.Load() {
		return false, nil
	}
	if through != j.seq || len(j.batches) == 0 {
		return false, ports.ErrSeqConflict
	}
	tail := j.batches[len(j.batches)-1]
	if tail.LastSeq != through {
		return false, ports.ErrCorrupt
	}
	if err := ports.ValidateBatch(tail, session.TenantID, session.SessionID, tail.FirstSeq-1, epoch); err != nil {
		return false, err
	}
	return true, nil
}

var (
	_ ports.VerifiedReader = (*verifiedReader)(nil)
	_ ports.VerifiedWriter = (*verifiedLease)(nil)
)

func TestExternalReadVolume(t *testing.T) {
	for _, turns := range []int{4, 8, 16, 32} {
		for _, mode := range []string{"plain", "verified"} {
			t.Run(fmt.Sprintf("%d-%s", turns, mode), func(t *testing.T) {
				ctx := testContext(t)
				backend := newVerifiedJournal()
				j := backend.readJournal
				var log ports.SessionLog = j
				if mode == "verified" {
					log = backend
				}
				rt := openRuntime(t, api.Options{TenantID: session.TenantID, Subject: "reader", Log: log, Model: new(testModel)})
				h := create(t, ctx, rt)
				for i := 1; i <= turns; i++ {
					j.take()
					ack, err := h.Inject(ctx, ports.CommandID(fmt.Sprint(i)), ports.InboxEntry{Text: "short"})
					if err != nil || ack.Status != ports.Completed || ack.Output != "short" {
						t.Fatal(i, ack, err)
					}
				}
				last := j.take()
				sub, err := h.Subscribe(ctx, 1)
				if err != nil {
					t.Fatal(err)
				}
				defer sub.Close()
				delivered := 0
				for _, b := range j.batches {
					for _, want := range b.Events {
						if want.Seq == 1 {
							continue
						}
						got, err := sub.Next(ctx)
						if err != nil || !reflect.DeepEqual(got, want) {
							t.Fatalf("event %d: got %d, %v", want.Seq, got.Seq, err)
						}
						delivered++
					}
				}
				catchup := j.take()
				t.Logf("turns=%d history=%d last=%+v catchup=%+v delivered=%d", turns, len(j.batches), last, catchup, delivered)
				if delivered != int(j.seq)-1 {
					t.Fatal("incomplete catch-up")
				}
				if last.invalid != 0 || last.opens != 1 || catchup.invalid > 1 {
					t.Fatal("repeated cursor rewind or request replay")
				}
				if mode == "verified" {
					if last.batches != 2 || catchup.batches != int64(len(j.batches)) || catchup.opens > int64((len(j.batches)+7)/8) {
						t.Fatal("expected bounded tail read and one pass over verified pages")
					}
				} else if last.batches < 2 || catchup.batches > int64(delivered) {
					t.Fatal("fallback skipped request verification or rescanned history")
				}
			})
		}
	}
}
