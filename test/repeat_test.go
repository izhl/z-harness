package core_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

type repeatCounter struct{ count atomic.Int32 }

func (o *repeatCounter) Observe(e ports.Observation) {
	if e.Repeat != nil {
		o.count.Add(1)
	}
}

func TestRepeatExcerpt(t *testing.T) {
	model := &contextModel{respond: func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
		if n <= 10 {
			return callContext("lookup", "{}"), nil
		}
		return contextDone(), nil
	}}
	cfg := contextSetup(t, model)
	var observer repeatCounter
	cfg.Observer = &observer
	cfg.Context.ExcerptBytes = 32
	cfg.MaxToolResultBytes = 512
	cfg.RepeatReminder = func(name, result string) bool { return name == "lookup" && len(result) == 6000 }
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "lookup")
	v := replay(t, rt)
	if len(model.requests) != 11 || v.Context.Version == 0 || observer.count.Load() != 3 || !strings.Contains(model.requests[3].Messages[2].Content, "[ref:") {
		t.Fatal("no excerpts or wrong dispatch count", v.Context.Version, observer.count.Load())
	}
	for i, r := range model.requests {
		var hint *ports.ToolRepeat
		if r.Feedback != nil {
			hint = r.Feedback.Repeat
		}
		switch i + 1 {
		case 4, 6, 9:
			if hint == nil || hint.Count != i || hint.Threshold != i || hint.Tool != "lookup" {
				t.Fatal("wrong threshold", i+1)
			}
		default:
			if hint != nil {
				t.Fatal("duplicate reminder", i+1)
			}
		}
	}
}

func TestRepeatResultEvidence(t *testing.T) {
	for _, mode := range []string{"changed", "panic", "failed", "ignored"} {
		model := &contextModel{respond: func(n int, _ ports.ModelRequest) (ports.ModelResponse, error) {
			if n <= 5 {
				return callContext("lookup", "{}"), nil
			}
			return contextDone(), nil
		}}
		cfg := contextSetup(t, model)
		cfg.MaxToolResultBytes = 8
		var calls int
		cfg.Tools[0].Execute = func(context.Context, json.RawMessage) (string, error) {
			calls++
			if calls == 3 {
				switch mode {
				case "changed":
					return "same prefix B", nil
				case "failed":
					return "", ports.ErrToolFailed
				default:
					return "insufficient", nil
				}
			}
			return "same prefix A", nil
		}
		cfg.RepeatReminder = func(_, result string) bool {
			if result == "insufficient" && mode == "panic" {
				panic("bad selector")
			}
			return result != "insufficient"
		}
		rt := runtimeFor(t, cfg)
		input(t, create(t, rt), "inspect")
		if len(model.requests) != 6 || calls != 5 {
			t.Fatal("execution changed", mode, calls)
		}
		for _, req := range model.requests {
			if req.Feedback != nil && req.Feedback.Repeat != nil {
				t.Fatal("bridged incomplete or changed evidence", mode)
			}
		}
	}
}
