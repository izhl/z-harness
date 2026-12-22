package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// testJournal 仅用于独立消费方的单会话测试。mu 保护租约、不可变批次列表及写入断点。
type testJournal struct {
	mu      sync.Mutex
	epoch   ports.LeaseEpoch
	seq     ports.EventSeq
	active  bool
	batches []ports.CommittedBatch
	failOn  string
}

type testLease struct {
	log   *testJournal
	epoch ports.LeaseEpoch
}

type testReader struct{ batches []ports.CommittedBatch }

var (
	_          ports.SessionLog   = (*testJournal)(nil)
	_          ports.AtomicWriter = (*testLease)(nil)
	_          ports.Reader       = (*testReader)(nil)
	errStopped                    = errors.New("injected storage failure")
)

func (j *testJournal) Create(ctx context.Context, h ports.SessionHeader) (ports.WriteHandle, error) {
	if h.TenantID != session.TenantID || h.SessionID != session.SessionID {
		return nil, ports.ErrTenantMismatch
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.epoch != 0 {
		return nil, ports.ErrAlreadyExists
	}
	j.epoch, j.active = 1, true
	w := &testLease{j, j.epoch}
	if _, err := w.commitLocked(ctx, ports.AtomicCommit{Epoch: w.epoch, Events: h.Events}); err != nil {
		j.epoch, j.active = 0, false
		return nil, err
	}
	return w, nil
}

func (j *testJournal) AcquireWrite(ctx context.Context, tenant ports.TenantID, id ports.SessionID, _ string, _ time.Duration) (ports.WriteHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tenant != session.TenantID || id != session.SessionID {
		return nil, ports.ErrTenantMismatch
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.epoch == 0 {
		return nil, ports.ErrNotFound
	}
	if j.active {
		return nil, ports.ErrLocked
	}
	j.epoch++
	j.active = true
	return &testLease{j, j.epoch}, nil
}

func (j *testJournal) OpenRead(ctx context.Context, tenant ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tenant != session.TenantID || id != session.SessionID {
		return nil, ports.ErrTenantMismatch
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.epoch == 0 {
		return nil, ports.ErrNotFound
	}
	return &testReader{batches: slices.Clone(j.batches)}, nil
}

// 每次只返回一整个批次，迫使消费方跨分页重建投影。
func (r *testReader) ReadBatches(ctx context.Context, after ports.EventSeq, maxBatches int) ([]ports.CommittedBatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.batches == nil {
		return nil, ports.ErrClosed
	}
	if maxBatches <= 0 {
		return nil, ports.ErrInvalidCursor
	}
	for _, b := range r.batches {
		if b.FirstSeq == after+1 {
			b.Events = slices.Clone(b.Events)
			for i := range b.Events {
				b.Events[i].Payload = bytes.Clone(b.Events[i].Payload)
			}
			return []ports.CommittedBatch{b}, nil
		}
	}
	if r.batches[len(r.batches)-1].LastSeq != after {
		return nil, ports.ErrInvalidCursor
	}
	return nil, nil
}

func (r *testReader) Close(context.Context) error { r.batches = nil; return nil }

func (w *testLease) Epoch() ports.LeaseEpoch { return w.epoch }
func (w *testLease) LastSeq() ports.EventSeq {
	w.log.mu.Lock()
	defer w.log.mu.Unlock()
	return w.log.seq
}
func (w *testLease) Flush(ctx context.Context) error { return ctx.Err() }
func (w *testLease) Renew(ctx context.Context) error { return ctx.Err() }
func (w *testLease) Close(context.Context) error {
	w.log.mu.Lock()
	defer w.log.mu.Unlock()
	if w.log.epoch == w.epoch {
		w.log.active = false
	}
	return nil
}
func (w *testLease) Append(ctx context.Context, after ports.EventSeq, epoch ports.LeaseEpoch, events ...ports.SessionEvent) (ports.EventSeq, error) {
	return w.Commit(ctx, ports.AtomicCommit{ExpectedSeq: after, Epoch: epoch, Events: events})
}
func (w *testLease) Commit(ctx context.Context, req ports.AtomicCommit) (ports.EventSeq, error) {
	w.log.mu.Lock()
	defer w.log.mu.Unlock()
	return w.commitLocked(ctx, req)
}
func (w *testLease) commitLocked(ctx context.Context, req ports.AtomicCommit) (ports.EventSeq, error) {
	journal := w.log
	if err := ctx.Err(); err != nil {
		return journal.seq, err
	}
	if w.epoch != journal.epoch || req.Epoch != w.epoch {
		return journal.seq, ports.ErrStaleEpoch
	}
	if !journal.active {
		return journal.seq, ports.ErrClosed
	}
	if req.ExpectedSeq != journal.seq {
		return journal.seq, ports.ErrSeqConflict
	}
	batch := ports.CommittedBatch{
		BatchID: ports.BatchID(rand.Text()), FirstSeq: journal.seq + 1,
		LastSeq: journal.seq + ports.EventSeq(len(req.Events)), EventCount: len(req.Events),
	}
	for i, e := range req.Events {
		if e.Type == journal.failOn {
			return journal.seq, errStopped
		}
		hash, err := ports.PayloadDigest(e.Payload)
		if err != nil {
			return journal.seq, err
		}
		batch.Events = append(batch.Events, ports.EventEnvelope{
			FormatVersion: 1, EventID: rand.Text(), TenantID: session.TenantID, SessionID: session.SessionID,
			Seq: batch.FirstSeq + ports.EventSeq(i), LeaseEpoch: w.epoch, Type: e.Type, OccurredAt: time.Now().UTC(),
			Actor: ports.ActorRef{Kind: "runtime", ID: "test"}, Payload: bytes.Clone(e.Payload), PayloadHash: hash,
		})
	}
	digest, err := ports.BatchDigest(batch)
	if err != nil {
		return journal.seq, err
	}
	batch.BatchHash = digest
	if err := ports.ValidateBatch(batch, session.TenantID, session.SessionID, journal.seq, journal.epoch); err != nil {
		return journal.seq, err
	}
	journal.batches = append(journal.batches, batch)
	journal.seq = batch.LastSeq
	journal.active = !req.Release
	return journal.seq, nil
}

type testModel struct{ calls atomic.Int32 }

func (*testModel) Prepare(_ context.Context, req ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(req)
}
func (m *testModel) Send(ctx context.Context, payload json.RawMessage, start func() error) (ports.ModelResponse, error) {
	m.calls.Add(1)
	if err := start(); err != nil {
		return ports.ModelResponse{}, err
	}
	var req ports.ModelRequest
	if err := json.Unmarshal(payload, &req); err != nil || len(req.Messages) == 0 {
		return ports.ModelResponse{}, ports.ErrModelProtocol
	}
	return ports.ModelResponse{Content: req.Messages[len(req.Messages)-1].Content, FinishReason: "stop"}, ctx.Err()
}

// 验证另一模块能够实现模型和存储端口，旧收执在更换写租约后仍可复用。
func TestExternalPorts(t *testing.T) {
	ctx := testContext(t)
	journal, model := new(testJournal), new(testModel)
	rt := openRuntime(t, api.Options{TenantID: session.TenantID, Subject: "reader", Log: journal, Model: model, Profile: "custom-v1"})
	handle := create(t, ctx, rt)
	entry := ports.InboxEntry{Text: "public contracts"}
	receipt, err := handle.Inject(ctx, "first", entry)
	if err != nil || receipt.Ack != "executed" || receipt.Output != entry.Text {
		t.Fatalf("首次注入 %+v %v", receipt, err)
	}
	if err := handle.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	if journal.epoch != 1 || journal.active || journal.batches[0].FirstSeq != 1 || journal.batches[0].EventCount < 2 {
		t.Fatal("首批、写租约或释放错误")
	}
	last := journal.seq
	next, err := rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil || journal.epoch != 2 || journal.seq <= last {
		t.Fatalf("恢复租约失败 %v", err)
	}
	if got, err := next.Inject(ctx, "first", entry); err != nil || got != receipt || model.calls.Load() != 1 {
		t.Fatalf("重复命令被执行 %+v %v", got, err)
	}
	if _, err := next.Inject(ctx, "first", ports.InboxEntry{Text: "changed"}); !errors.Is(err, ports.ErrCommandConflict) {
		t.Fatal(err)
	}
	if _, err := rt.Replay(ctx, "other", session.SessionID); !errors.Is(err, ports.ErrTenantMismatch) {
		t.Fatal(err)
	}
	if err := next.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	journal.batches[0].BatchHash = "tampered"
	if _, err := rt.Replay(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrCorrupt) {
		t.Fatalf("损坏批次未拒绝 %v", err)
	}
}

// 只有派发事实落盘后适配器才能被调用。
func TestDispatchFailure(t *testing.T) {
	t.Run("single-attempt", func(t *testing.T) { checkDispatchFailure(t, 1) })
	t.Run("retry-on-resume", func(t *testing.T) { checkDispatchFailure(t, 2) })
}

func checkDispatchFailure(t *testing.T, attempts int) {
	t.Helper()
	ctx := testContext(t)
	journal, model := &testJournal{failOn: "request/dispatched"}, new(testModel)
	rt, err := core.New(api.Options{TenantID: session.TenantID, Subject: "reader", Log: journal, Model: model, Profile: "custom-v1", MaxAttempts: attempts})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rt.Close(context.Background()); err != nil && !errors.Is(err, errStopped) {
			t.Error(err)
		}
	}()
	handle := create(t, ctx, rt)
	if _, err := handle.Inject(ctx, "fail", ports.InboxEntry{Text: "blocked"}); !errors.Is(err, errStopped) || model.calls.Load() != 0 {
		t.Fatalf("预写失败仍发起模型调用 %v", err)
	}
	// 故障消除后才允许新的写者恢复。原尝试从未派发，结算必须为零。
	journal.mu.Lock()
	journal.failOn = ""
	journal.mu.Unlock()
	if _, err := rt.Resume(ctx, session.TenantID, session.SessionID); err != nil {
		t.Fatal(err)
	}
	view, err := rt.Replay(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if attempts == 1 && (view.ChargedTokens != 0 || model.calls.Load() != 0 || view.Status != ports.Interrupted) {
		t.Fatalf("未派发请求被计费或重做 %+v %v", view, err)
	}
	if attempts == 2 && (view.Status != ports.Completed || model.calls.Load() != 1 || view.Receipts["fail"].Output != "blocked" || view.ChargedTokens <= 0) {
		t.Fatalf("首个已授权尝试未完成 %+v", view)
	}
	var charges []int64
	for _, batch := range journal.batches {
		for _, event := range batch.Events {
			if event.Type == "budget/settled" {
				var usage struct {
					Tokens int64 `json:"tokens"`
				}
				if err := json.Unmarshal(event.Payload, &usage); err != nil {
					t.Fatal(err)
				}
				charges = append(charges, usage.Tokens)
			}
		}
	}
	if len(charges) != attempts || charges[0] != 0 || charges[len(charges)-1] != view.ChargedTokens {
		t.Fatalf("结算重做或缺失 %v", charges)
	}
}
