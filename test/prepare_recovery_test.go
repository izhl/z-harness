package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

type audit27MalformedAdapter struct {
	*contextModel
	prepared int
	err      error
}

func (m *audit27MalformedAdapter) Prepare(context.Context, ports.ModelRequest) (json.RawMessage, error) {
	m.prepared++
	if m.err != nil {
		return nil, m.err
	}
	return json.RawMessage("["), nil
}

func TestAudit27RecoveryMalformedAdapter(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"malformed_json", nil},
		{"unsupported_configuration", errors.New("unsupported configuration")},
		{"protocol_error", ports.ErrModelProtocol},
		{"size_error", ports.ErrModelTooLarge},
	} {
		for _, mode := range []string{"no_steering", "steering"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				reviewCrash(t, mode, "prepare_failed", &audit27MalformedAdapter{contextModel: &contextModel{}, err: tc.err})
			})
		}
	}
}

// 瞬态、取消及超时分别保留事实分类，不能以准备失败覆盖，也不能抹去原尝试。
func TestPrepareRecoveryCauses(t *testing.T) {
	for _, tc := range []struct {
		reason string
		err    error
	}{
		{"transport", ports.ErrModelTransport},
		{"canceled", context.Canceled},
		{"budget_exceeded", context.DeadlineExceeded},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			reviewCrash(t, "steering", tc.reason, &audit27MalformedAdapter{contextModel: &contextModel{}, err: tc.err})
		})
	}
}

func TestOrdinaryPrepareFailure(t *testing.T) {
	cfg := options(t)
	model := &audit27MalformedAdapter{contextModel: &contextModel{}, err: errors.New("private detail")}
	cfg.Model, cfg.Offline = model, false
	checkFailure(t, cfg, "prepare_failed", 0)
	if model.prepared != 1 || len(model.requests) != 0 {
		t.Fatal(model.prepared, len(model.requests))
	}
}

// 适配器可独立取消本次准备。调用者仍在等待，回执和拒绝批都必须按取消闭合。
func TestPrepareCanceledBeforeDispatch(t *testing.T) {
	ctx := t.Context()
	cfg := options(t)
	model := &audit27MalformedAdapter{contextModel: &contextModel{}, err: context.Canceled}
	cfg.Model, cfg.Offline = model, false
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	r, err := h.Inject(ctx, "cancel", ports.InboxEntry{Text: "ask"})
	v := replay(t, rt)
	if !errors.Is(err, context.Canceled) || ctx.Err() != nil || r.Status != ports.Canceled || v.Status != r.Status ||
		v.Receipts["cancel"] != r || v.ChargedTokens != 0 || len(v.Messages) != 0 || len(model.requests) != 0 {
		t.Fatal(r, err, v)
	}
	log := budgetEvents(t, h, v.LastSeq)
	failed := log["request/failed"]
	if len(failed) != 1 || failed[0].Reason != "canceled" || !failed[0].ValidRejection() || failed[0].Preflight.Stage != "prepare" ||
		len(log["budget/reserved"])+len(log["request/dispatched"])+len(log["budget/settled"]) != 0 {
		t.Fatal(log)
	}
}
