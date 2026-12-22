package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

// 互斥区模拟同一存储事务。前后钩子仅供测试在两次快照之间注入故障。
type takeoverJournal struct {
	*testJournal
	before, after          func()
	opens, calls, fallback int
}

var _ ports.ConditionalLog = (*takeoverJournal)(nil)

func (j *takeoverJournal) OpenRead(ctx context.Context, t ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	j.opens++
	return j.testJournal.OpenRead(ctx, t, id)
}

func (j *takeoverJournal) AcquireWrite(context.Context, ports.TenantID, ports.SessionID, string, time.Duration) (ports.WriteHandle, error) {
	j.fallback++
	return nil, ports.ErrSessionReadOnly
}

func (j *takeoverJournal) AcquireAt(ctx context.Context, h ports.SessionHeader, expected ports.LogTail) (ports.WriteHandle, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.calls++
	if h.TenantID != session.TenantID || h.SessionID != session.SessionID {
		return nil, ports.ErrTenantMismatch
	}
	if h.Owner == "" || h.TTL <= 0 || len(h.Events) != 1 || h.Events[0].Type != "session/lease-acquired" {
		return nil, ports.ErrConfig
	}
	if j.before != nil {
		j.before()
	}
	if j.active {
		return nil, ports.ErrLocked
	}
	b := j.batches[len(j.batches)-1]
	if expected.Seq != b.LastSeq || expected.BatchID != b.BatchID ||
		expected.BatchHash != b.BatchHash || expected.Epoch != b.Events[0].LeaseEpoch {
		return nil, ports.ErrSeqConflict
	}
	j.epoch++
	j.active = true
	w := &testLease{j.testJournal, j.epoch}
	if _, err := w.commitLocked(ctx, ports.AtomicCommit{ExpectedSeq: expected.Seq, Epoch: w.epoch, Events: h.Events}); err != nil {
		j.epoch--
		j.active = false
		return nil, err
	}
	if j.after != nil {
		j.after()
	}
	return w, nil
}

func TestExternalTakeover(t *testing.T) {
	for _, mode := range []string{"legacy", "conditional", "expired writer"} {
		t.Run(mode, func(t *testing.T) {
			ctx := testContext(t)
			j := &takeoverJournal{testJournal: new(testJournal)}
			var log ports.SessionLog = j
			if mode == "legacy" {
				log = j.testJournal
			}
			observer, model := new(integrations), new(testModel)
			rt := openRuntime(t, api.Options{TenantID: session.TenantID, Subject: "reader", Log: log, Model: model, Observer: observer})
			h := create(t, ctx, rt)
			entry := ports.InboxEntry{Text: "read once"}
			receipt, err := h.Inject(ctx, "first", entry)
			if err != nil {
				t.Fatal(err)
			}
			if err := h.Dispose(ctx); err != nil {
				t.Fatal(err)
			}
			var stale ports.WriteHandle
			if mode == "expired writer" {
				stale, err = j.testJournal.AcquireWrite(ctx, session.TenantID, session.SessionID, "stale", time.Second)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := rt.Resume(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrLocked) {
					t.Fatal("active writer replaced", err)
				}
				// 已分配但尚未写入事件的代次过期，最后一批仍属前代。
				j.active = false
			}
			seq, epoch, calls, reads := j.seq, j.epoch, j.calls, j.opens
			observer.seen = nil
			next, err := rt.Resume(ctx, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			if mode != "legacy" && (j.calls != calls+1 || j.opens != reads+2 || j.fallback != 0) {
				t.Fatal("missing conditional write or readback", j.calls, j.opens, j.fallback)
			}
			if j.epoch != epoch+1 || j.seq != seq+1 || len(observer.seen) != 1 ||
				observer.seen[0].Type != "session/lease-acquired" || observer.seen[0].Seq != j.seq {
				t.Fatal("invalid takeover boundary", j.epoch, j.seq, observer.seen)
			}
			if stale != nil {
				if _, err := stale.Append(ctx, j.seq, stale.Epoch()); !errors.Is(err, ports.ErrStaleEpoch) {
					t.Fatal("stale writer retained", err)
				}
			}
			if got, err := next.Inject(ctx, "first", entry); err != nil || got != receipt || model.calls.Load() != 1 {
				t.Fatal("receipt changed or model sent twice", err)
			}
		})
	}
}

func TestExternalTakeoverRefusal(t *testing.T) {
	for _, mode := range []string{"changed tail", "transaction failure", "missing marker", "wrong marker", "wrong subject", "wrong epoch", "changed prefix"} {
		t.Run(mode, func(t *testing.T) {
			ctx := testContext(t)
			j := &takeoverJournal{testJournal: new(testJournal)}
			observer := new(integrations)
			rt := openRuntime(t, api.Options{TenantID: session.TenantID, Subject: "reader", Log: j, Model: new(testModel), Observer: observer})
			if err := create(t, ctx, rt).Dispose(ctx); err != nil {
				t.Fatal(err)
			}
			seq, epoch, reads := j.seq, j.epoch, j.opens
			observer.seen = nil
			// 篡改后重算格式摘要，保证测试确实覆盖接管一致性检查。
			change := func() {
				i := len(j.batches) - 1
				if mode == "changed prefix" {
					i = 0
				}
				b := &j.batches[i]
				e := &b.Events[0]
				switch mode {
				case "missing marker":
					j.batches = j.batches[:i]
					j.seq = seq
					return
				case "wrong marker":
					e.Type = "session/lease-released"
				case "wrong subject":
					e.Payload = []byte("{\"subject\":\"other\"}")
					e.PayloadHash, _ = ports.PayloadDigest(e.Payload)
				case "wrong epoch":
					e.LeaseEpoch = epoch
				default:
					e.TraceID = "replaced"
				}
				b.BatchHash, _ = ports.BatchDigest(*b)
			}
			want := ports.ErrCorrupt
			switch mode {
			case "changed tail":
				j.before, want = change, ports.ErrSeqConflict
			case "transaction failure":
				j.failOn, want = "session/lease-acquired", errStopped
			default:
				j.after = change
			}
			h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
			if !errors.Is(err, want) || h != nil || j.active || j.calls != 1 || j.fallback != 0 || len(observer.seen) != 0 {
				t.Fatal("invalid takeover or fallback", err, j.active, j.calls, j.fallback, observer.seen)
			}
			if j.after == nil && (j.epoch != epoch || j.seq != seq || j.opens != reads+1) || j.after != nil && j.opens != reads+2 {
				t.Fatal("partial commit or missing readback", j.epoch, j.seq, j.opens)
			}
		})
	}
}
