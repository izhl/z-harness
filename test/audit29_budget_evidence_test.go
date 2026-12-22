package core_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 在旧记录和预检失败之间明确界限；预检记录必须明确实际超限项和真实路由。
func TestAudit29BudgetEvidence(t *testing.T) {
	cfg, _ := approvalConfig(t)
	cfg.MaxTokens, cfg.TokenBudget = 8, 200
	cfg.Window = ports.Window{MaxBytes: 4096}
	cfg.Model = &meteredModel{contextModel: &contextModel{}, tokens: 500}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	rc, err := h.Inject(t.Context(), "one", ports.InboxEntry{Text: "ask"})
	if !errors.Is(err, ports.ErrLimit) || rc.Status != ports.Failed {
		t.Fatal(rc, err)
	}
	v := replay(t, rt)
	ev := budgetEvents(t, h, v.LastSeq)
	refusal := ev["request/failed"][0]
	if refusal.Result != "session_tokens" || refusal.Route != "primary" || refusal.Code != "preflight/v2" || refusal.Reason != "budget_exceeded" || v.ChargedTokens != 0 {
		t.Fatalf("合法原批未通过 %+v", refusal)
	}
	t.Logf("code=%s stage=%s actual=%d+%d limit=%d reason=%s result=%s route=%s", refusal.Code, refusal.Preflight.Stage, refusal.Window.InputTokens, refusal.Window.OutputTokens, refusal.Budget.SessionLimit, refusal.Reason, refusal.Result, refusal.Route)
	for _, name := range []string{"wrong_result", "missing_result", "wrong_route", "invalid_hash"} {
		t.Run(name, func(t *testing.T) {
			rejectBrokenFailure(t, cfg.Log, "request/failed", func(d *event.Data) {
				switch name {
				case "wrong_result":
					d.Result = "cost_micros"
				case "missing_result":
					d.Result = ""
				case "wrong_route":
					d.Route = "fallback"
				case "invalid_hash":
					d.Window.WireHash = strings.Repeat("z", 64)
				}
				d.Digest = d.RejectionDigest()
			})
		})
	}
}
