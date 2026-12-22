//go:build linux || darwin

package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"testing/quick"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
)

// fixtureLog 只供公开端口测试。故意保留未经校验的输入，验证内核在信任
// 新适配器前仍会检查批次。每个测试独占一个实例。
type fixtureLog struct {
	batches []ports.CommittedBatch
	page    int
	writes  int
}

func (log *fixtureLog) Create(context.Context, ports.SessionHeader) (ports.WriteHandle, error) {
	log.writes++
	return nil, ports.ErrSessionReadOnly
}

func (log *fixtureLog) AcquireWrite(context.Context, ports.TenantID, ports.SessionID, string, time.Duration) (ports.WriteHandle, error) {
	log.writes++
	return nil, ports.ErrSessionReadOnly
}

func (log *fixtureLog) OpenRead(_ context.Context, t ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	if t != tenant || id != session {
		return nil, ports.ErrNotFound
	}
	return log, nil
}

func (log *fixtureLog) ReadBatches(_ context.Context, after ports.EventSeq, limit int) ([]ports.CommittedBatch, error) {
	index := 0
	if after != 0 {
		index = 1 + slices.IndexFunc(log.batches, func(batch ports.CommittedBatch) bool { return batch.LastSeq == after })
		if index == 0 {
			return nil, ports.ErrInvalidCursor
		}
	}
	return log.batches[index:min(index+limit, index+log.page, len(log.batches))], nil
}

func (*fixtureLog) Close(context.Context) error { return nil }

func (log *fixtureLog) replay(t *testing.T, wantErr error) ports.ReplayView {
	t.Helper()
	ctx := t.Context()
	config := options("")
	config.DataDir, config.KeyDir, config.Log, config.Offline = "", "", log, true
	runtime, err := core.New(config)
	check(t, err)
	view, err := runtime.Replay(ctx, tenant, session)
	if !errors.Is(err, wantErr) {
		t.Fatalf("replay: %v, want %v", err, wantErr)
	}
	if wantErr != nil {
		if _, err := runtime.Resume(ctx, tenant, session); !errors.Is(err, wantErr) {
			t.Fatalf("resume: %v, want %v", err, wantErr)
		}
	}
	check(t, runtime.Close(ctx))
	if log.writes != 0 {
		t.Fatal("projection tried to acquire a writer")
	}
	return view
}

func rehash(t *testing.T, batch *ports.CommittedBatch) {
	t.Helper()
	hash, err := ports.BatchDigest(*batch)
	check(t, err)
	batch.BatchHash = hash
}

// 每个合法旧批尾与独立本地存储对照。随机改变分页、事件与批次身份、
// 时间先后关系和代次跳跃，逻辑投影应只依赖保序的事件事实。
func TestReplayProperties(t *testing.T) {
	old := legacy(t)
	expected := make([]ports.ReplayView, len(old.Batches))
	for i := range old.Batches {
		dir := restore(t, old.Batches[:i+1], false)
		view, err := replay(t.Context(), dir)
		check(t, err)
		expected[i] = view
	}
	property := func(cut, page, gap uint8, seed uint32) bool {
		end := int(cut)%len(old.Batches) + 1
		batches := legacy(t).Batches[:end]
		for i := range batches {
			batch := &batches[i]
			batch.BatchID = ports.BatchID(fmt.Sprintf("batch-%d-%d", seed, i))
			for j := range batch.Events {
				e := &batch.Events[j]
				e.EventID = fmt.Sprintf("event-%d-%d", seed, e.Seq)
				e.LeaseEpoch += ports.LeaseEpoch(i * int(gap))
				e.OccurredAt = time.Unix(int64(seed)-int64(e.Seq), int64(e.Seq)).UTC()
				e.TraceID = fmt.Sprintf("trace-%d", seed)
			}
			rehash(t, batch)
		}
		log := &fixtureLog{batches: batches, page: int(page)%end + 1}
		view := log.replay(t, nil)
		return reflect.DeepEqual(view, expected[end-1]) && reflect.DeepEqual(log.replay(t, nil), view)
	}
	check(t, quick.Check(property, &quick.Config{MaxCount: 64, Rand: rand.New(rand.NewSource(42))}))
}

// 除摘要与序号外，即使有合法重算的摘要，也拒绝错租户、回退代次与重复身份。
func TestCrossStoreCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func([]ports.CommittedBatch)
		want   error
	}{
		{"checksum", func(b []ports.CommittedBatch) { b[2].BatchHash = "wrong" }, ports.ErrCorrupt},
		{"business-time", func(b []ports.CommittedBatch) { b[2].Events[0].OccurredAt = b[2].Events[0].OccurredAt.Add(time.Second) }, ports.ErrCorrupt},
		{"gap", func(b []ports.CommittedBatch) { b[2].FirstSeq++; rehash(t, &b[2]) }, ports.ErrCorrupt},
		{"missing", func(b []ports.CommittedBatch) { b[2].Events = b[2].Events[1:]; rehash(t, &b[2]) }, ports.ErrCorrupt},
		{"mixed-epoch", func(b []ports.CommittedBatch) { b[2].Events[1].LeaseEpoch++; rehash(t, &b[2]) }, ports.ErrCorrupt},
		{"epoch-regression", func(b []ports.CommittedBatch) { b[3].Events[0].LeaseEpoch++; rehash(t, &b[3]) }, ports.ErrCorrupt},
		{"batch-id", func(b []ports.CommittedBatch) { b[2].BatchID = b[1].BatchID; rehash(t, &b[2]) }, ports.ErrCorrupt},
		{"event-id", func(b []ports.CommittedBatch) { b[2].Events[0].EventID = b[1].Events[0].EventID; rehash(t, &b[2]) }, ports.ErrCorrupt},
		{"tenant", func(b []ports.CommittedBatch) { b[2].Events[0].TenantID = "other"; rehash(t, &b[2]) }, ports.ErrTenantMismatch},
		{"session", func(b []ports.CommittedBatch) { b[2].Events[0].SessionID = "other"; rehash(t, &b[2]) }, ports.ErrCorrupt},
		{"required-event", func(b []ports.CommittedBatch) { b[6].Events[0].Type = "future/required"; rehash(t, &b[6]) }, ports.ErrUnknownEvent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &fixtureLog{batches: legacy(t).Batches, page: 1}
			tc.change(log.batches)
			log.replay(t, tc.want)
		})
	}
}

// 把一次成功的 attempt 终态和最终响应拆成两个摘要均正确且相邻的批次。
func TestSplitAtomicBatch(t *testing.T) {
	batches := legacy(t).Batches
	first, second := batches[5], batches[5]
	first.Events = first.Events[:3]
	first.EventCount, first.LastSeq = 3, first.Events[2].Seq
	second.Events = second.Events[3:]
	second.BatchID, second.EventCount, second.FirstSeq = "split", len(second.Events), first.LastSeq+1
	rehash(t, &first)
	rehash(t, &second)
	check(t, ports.ValidateBatch(first, tenant, session, batches[4].LastSeq, 1))
	check(t, ports.ValidateBatch(second, tenant, session, first.LastSeq, 1))
	batches = slices.Replace(batches, 5, 6, first, second)
	log := &fixtureLog{batches: batches, page: 1}
	log.replay(t, ports.ErrCorrupt)
}
