package core_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 预检失败没有可重传的报文。摘要的形状、阶段和实际触发项仍然必须自洽。
func TestPreflightEvidence(t *testing.T) {
	for _, stage := range []string{"prepare", "window", "budget"} {
		t.Run(stage, func(t *testing.T) {
			cfg, _ := approvalConfig(t)
			cfg.MaxTokens, cfg.TokenBudget = 8, 200
			cfg.Model = &contextModel{}
			cfg.Window = ports.Window{MaxBytes: 4096}
			switch stage {
			case "prepare":
				cfg.Model = &audit27MalformedAdapter{contextModel: &contextModel{}}
			case "window":
				cfg.Window.MaxBytes = 1
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			r, err := h.Inject(t.Context(), "first", ports.InboxEntry{Text: "ask"})
			if err == nil || errors.Is(err, ports.ErrCorrupt) || r.Status != ports.Failed {
				t.Fatal(r, err)
			}
			v := replay(t, rt)
			d := budgetEvents(t, h, v.LastSeq)["request/failed"][0]
			if d.Preflight == nil || d.Preflight.Stage != stage || v.ChargedTokens != 0 || !d.ValidRejection() {
				t.Fatal(d)
			}
			if stage == "budget" {
				if d.Preflight.Rule != event.BudgetRule || d.Result != "metering" {
					t.Fatal(d.Result)
				}
				rejectBrokenFailure(t, cfg.Log, "request/failed", func(bad *event.Data) {
					bad.Preflight.Rule, bad.Result = "", ""
					bad.Digest = bad.RejectionDigest()
				})
				rejectBrokenFailure(t, cfg.Log, "turn/ended", func(bad *event.Data) { bad.Code = "" })
				// v1 未要求记录命中项，仍按旧版阈值和摘要验证。
				old := event.Data{Reason: d.Reason, Route: d.Route, Window: d.Window, Budget: d.Budget, Price: d.Price}
				old.Digest = old.RejectionDigest()
				if !old.ValidRejection() {
					t.Fatal(old)
				}
			}
			for _, field := range []string{"hash", "fingerprint", "stage", "result", "route"} {
				t.Run(field, func(t *testing.T) {
					rejectBrokenFailure(t, cfg.Log, "request/failed", func(bad *event.Data) {
						switch field {
						case "hash":
							if stage == "prepare" {
								bad.Preflight.LogicalHash = strings.Repeat("z", 64)
								bad.Window.Fingerprint = bad.Preflight.Fingerprint(bad.Route, *bad.Window)
							} else {
								bad.Window.WireHash = strings.Repeat("z", 64)
							}
						case "fingerprint":
							bad.Window.Fingerprint = strings.Repeat("x", 64)
						case "stage":
							bad.Preflight.Stage = "wire"
						case "result":
							if stage == "budget" {
								bad.Result = ""
							} else {
								bad.Result = "session_tokens"
							}
						case "route":
							bad.Route = "fallback"
							if stage == "prepare" {
								bad.Window.Fingerprint = bad.Preflight.Fingerprint(bad.Route, *bad.Window)
							}
						}
						bad.Digest = bad.RejectionDigest()
					})
				})
			}
		})
	}
}

// 早期 v2 预算拒绝没有结果字段。现行记录不能删掉新标记后退回原表示。
func TestBudgetRuleCompatibility(t *testing.T) {
	cfg, _ := approvalConfig(t)
	cfg.MaxTokens, cfg.TokenBudget = 8, 200
	cfg.Window = ports.Window{MaxBytes: 4096}
	cfg.Model = &meteredModel{contextModel: &contextModel{}, tokens: 500}
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	if _, err := h.Inject(t.Context(), "one", ports.InboxEntry{Text: "ask"}); !errors.Is(err, ports.ErrLimit) {
		t.Fatal(err)
	}
	d := budgetEvents(t, h, replay(t, rt).LastSeq)["request/failed"][0]
	if d.Preflight.Rule != event.BudgetRule || d.Result != "session_tokens" {
		t.Fatal("当前记录缺少规则或触发项")
	}
	legacy := func(d *event.Data) {
		d.Preflight.Rule, d.Result = "", ""
		d.Digest = d.RejectionDigest()
	}
	rejectBrokenFailure(t, cfg.Log, "request/failed", legacy)
	legacy(&d)
	if !d.ValidRejection() {
		t.Fatal("旧版合法记录被拒绝")
	}
	d.Budget.SessionLimit, d.Budget.SessionLeft, d.Budget.TurnLimit, d.Budget.TurnLeft = 1000, 1000, 1000, 1000
	d.Digest = d.RejectionDigest()
	if d.ValidRejection() {
		t.Fatal("历史记录也必须实际超限")
	}
}
