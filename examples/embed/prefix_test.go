package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func TestExternalPageProof(t *testing.T) {
	ctx := testContext(t)
	j := newVerifiedJournal()
	var deny atomic.Bool
	cfg := api.Options{TenantID: session.TenantID, Subject: "test", Log: j, Model: new(testModel)}
	cfg.Context.TextSummaries = true
	cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
		if a.Role == "user" && deny.Load() {
			return ports.ErrDenied
		}
		return nil
	}
	rt := openRuntime(t, cfg)
	h := create(t, ctx, rt)
	if _, err := h.Inject(ctx, "one", ports.InboxEntry{Text: "one"}); err != nil {
		t.Fatal(err)
	}
	sub, err := h.Subscribe(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	next := func(seq ports.EventSeq, want error) {
		t.Helper()
		e, err := sub.Next(ctx)
		if !errors.Is(err, want) || e.Seq != seq {
			t.Fatal("unexpected event", e.Seq, err)
		}
	}
	next(1, nil)
	deny.Store(true)
	next(0, ports.ErrDenied)
	deny.Store(false)
	next(2, nil)
	next(3, nil)
	j.revision.Add(1)
	next(0, ports.ErrSeqConflict)
	next(4, nil)
	// 缺少当前写者证明时完整重放，回调仍逐次生效。
	j.take()
	if _, err := h.Inject(ctx, "two", ports.InboxEntry{Text: "two"}); err != nil {
		t.Fatal(err)
	}
	if n := j.take(); n.batches <= 2 {
		t.Fatal("missing prefix did not force full verification", n)
	}
	if err := h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	last := j.seq
	reopened, err := rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = reopened.Inject(ctx, "three", ports.InboxEntry{Text: "new writer"}); err != nil {
		t.Fatal(err)
	}
	for seq := ports.EventSeq(5); seq <= last; seq++ {
		next(seq, nil)
	}
	next(0, ports.ErrClosed)
}

type alteredJournal struct {
	*verifiedJournal
	kind string
}

func (j *alteredJournal) OpenRead(ctx context.Context, t ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	r, err := j.verifiedJournal.OpenRead(ctx, t, id)
	if err != nil {
		return nil, err
	}
	return &alteredPage{r.(ports.VerifiedReader), j.kind}, nil
}

type alteredPage struct {
	ports.VerifiedReader
	kind string
}

func (r *alteredPage) ReadBatches(ctx context.Context, after ports.EventSeq, n int) ([]ports.CommittedBatch, error) {
	page, err := r.VerifiedReader.ReadBatches(ctx, after, n)
	for i := range page {
		b := &page[i]
		for k := range b.Events {
			e := &b.Events[k]
			if e.Type != r.kind {
				continue
			}
			// 合法批外形和自洽摘要不代表与原始提交一致。
			e.Payload = []byte("{}")
			e.PayloadHash, _ = ports.PayloadDigest(e.Payload)
			b.BatchHash, _ = ports.BatchDigest(*b)
		}
	}
	return page, err
}

func TestExternalRequestProof(t *testing.T) {
	for _, kind := range []string{"request/envelope-recorded", "request/attempt-started", "budget/reserved"} {
		t.Run(kind, func(t *testing.T) {
			ctx := testContext(t)
			log := &alteredJournal{newVerifiedJournal(), kind}
			m := new(testModel)
			rt := openRuntime(t, api.Options{TenantID: session.TenantID, Subject: "test", Log: log, Model: m})
			h := create(t, ctx, rt)
			if _, err := h.Inject(ctx, "one", ports.InboxEntry{Text: "one"}); err == nil || m.calls.Load() != 0 {
				t.Fatal("unverified request sent", err)
			}
		})
	}
}

// 真实后端可一次返回多批，旧订阅必须在其写者的最终批尾停止。
type multiBatchJournal struct{ *verifiedJournal }

func (j multiBatchJournal) OpenRead(ctx context.Context, t ports.TenantID, id ports.SessionID) (ports.Reader, error) {
	rd, err := j.verifiedJournal.OpenRead(ctx, t, id)
	if err != nil {
		return nil, err
	}
	return multiReader{rd.(ports.VerifiedReader)}, nil
}

type multiReader struct{ ports.VerifiedReader }

func (r multiReader) ReadBatches(ctx context.Context, after ports.EventSeq, max int) ([]ports.CommittedBatch, error) {
	var batches []ports.CommittedBatch
	for len(batches) < max {
		b, err := r.VerifiedReader.ReadBatches(ctx, after, 1)
		if err != nil || len(b) == 0 {
			return batches, err
		}
		batches = append(batches, b[0])
		after = b[0].LastSeq
	}
	return batches, nil
}

func TestExternalBatchCursor(t *testing.T) {
	ctx := testContext(t)
	j := multiBatchJournal{newVerifiedJournal()}
	rt := openRuntime(t, api.Options{TenantID: session.TenantID, Subject: "test", Log: j, Model: new(testModel)})
	h := create(t, ctx, rt)
	for _, id := range []ports.CommandID{"one", "two", "three"} {
		if _, err := h.Inject(ctx, id, ports.InboxEntry{Text: "hi"}); err != nil {
			t.Fatal(err)
		}
	}
	after := j.batches[8].FirstSeq
	if after >= j.batches[8].LastSeq {
		t.Fatal("expected batch interior")
	}
	sub, err := h.Subscribe(ctx, after)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if err = h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	last := j.seq
	next, err := rt.Resume(ctx, session.TenantID, session.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = next.Inject(ctx, "four", ports.InboxEntry{Text: "new writer"}); err != nil {
		t.Fatal(err)
	}
	j.take()
	for seq := after + 1; seq <= last; seq++ {
		e, err := sub.Next(ctx)
		if err != nil || e.Seq != seq || e.LeaseEpoch != 1 {
			t.Fatal(e, err)
		}
	}
	if _, err := sub.Next(ctx); !errors.Is(err, ports.ErrClosed) {
		t.Fatal(err)
	}
	if n := j.take(); n.invalid != 1 || n.opens > 3 {
		t.Fatal("repeated prefix scan", n)
	}
}
