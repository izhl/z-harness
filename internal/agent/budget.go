package agent

import (
	"context"
	"errors"
	"fmt"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/request"
)

var errMeteringConflict = fmt.Errorf("metering_conflict: %w", ports.ErrModelProtocol)

// 换路前按即将结算的旧尝试扣除余额，不能把旧尝试的预留当成下一条路由报价。
func (h *handle) budget() event.Budget {
	s, cfg := h.s, h.r.cfg
	var tokens, cost int64
	if s.Attempt != "" {
		charge := s.Charge(h.usage)
		tokens, cost = charge.Tokens, charge.Cost
	}
	return event.Budget{Hard: h.r.hardBudget, SessionLimit: cfg.TokenBudget, TurnLimit: cfg.MaxTurnTokens, CostLimit: cfg.MaxCostMicros,
		SessionLeft: cfg.TokenBudget - s.ChargedTokens - tokens, TurnLeft: cfg.MaxTurnTokens - s.TurnTokens - tokens,
		CostLeft: cfg.MaxCostMicros - s.CostMicros - cost}
}

// 只在逻辑请求最终失败时附带计量依据，预演未采用的候选不冒充派发尝试。
func (h *handle) decline(err error, route string, e *ports.WindowEvidence) error {
	p := &event.Preflight{Stage: "window"}
	var rejection *request.Rejection
	if errors.As(err, &rejection) {
		p = &rejection.Stage
		cfg := h.r.cfg
		limits := cfg.Window
		if route == "fallback" {
			limits = cfg.FailoverWindow
		}
		e = &ports.WindowEvidence{Window: limits, Method: ports.TokensUnknown, OutputTokens: cfg.MaxTokens, WireBytes: rejection.WireBytes, WireHash: rejection.WireHash}
		e.Fingerprint = p.Fingerprint(route, *e)
	} else if errors.Is(err, ports.ErrLimit) {
		p.Stage = "budget"
	}
	if e != nil && e.Fingerprint != "" && (rejection != nil || errors.Is(err, ports.ErrLimit) || errors.Is(err, ports.ErrModelTooLarge) || errors.Is(err, ports.ErrWindowUnknown)) {
		budget := h.budget()
		d := &event.Data{Code: event.PreflightVersion, Command: h.s.Turn, Preflight: p, Window: e, Route: route, Price: &h.r.cfg.Price, Budget: &budget, Reason: classify(err)}
		if q := h.s.Claim; q != nil {
			d.Command, d.ClaimSeq = q.ID, q.ClaimSeq
		}
		if p.Stage == "budget" {
			p.Rule = event.BudgetRule
			d.Result = budget.Refusal(*e, *d.Price)
		}
		h.declined = d
	}
	return err
}

// quote 用冻结逻辑输入计算当次价格，既用于 B8 前预判，也用于真正的独立预留。
// 首次尝试复用刚刚通过 B1 的本地读数。重试按实际下一路由重新计量。
func (h *handle) quote(ctx context.Context, wire []byte, route string, model ports.ModelAdapter) (*ports.WindowEvidence, int64, int64, error) {
	s, cfg := h.s, h.r.cfg
	w := s.Context.Evidence
	if s.Attempts > 0 {
		var err error
		if w != nil {
			limits := cfg.Window
			if route == "fallback" {
				limits = cfg.FailoverWindow
			}
			var m ports.WindowEvidence
			m, err = request.Measure(ctx, model, route, limits, *s.Logical, wire)
			w = &m
		}
		if ctx.Err() != nil {
			return nil, 0, 0, ctx.Err()
		}
		if denied := h.checkForkRead(ctx); denied != nil {
			return nil, 0, 0, denied
		}
		if err != nil {
			return nil, 0, 0, h.decline(err, route, w)
		}
	}
	measurement, tokens, cost, err := h.trial(ctx, *s.Logical, wire, route, w)
	if err == nil && route == "primary" && w != nil && *w != *s.Context.Evidence {
		frozen, budget := *s.Context.Evidence, h.budget()
		h.declined = &event.Data{Code: event.MeteringVersion, Reason: "metering_conflict", Command: s.Turn, Route: route,
			Metering: &event.Metering{Frozen: frozen, Conflicts: event.MeteringDiff(frozen, *w)}, Window: w, Price: &cfg.Price, Budget: &budget}
		return nil, 0, 0, errMeteringConflict
	}
	return measurement, tokens, cost, err
}

// trial 只做试算。B1 前检查最终视图，每次尝试仍按实际路由和余额复核。
func (h *handle) trial(ctx context.Context, logical ports.ModelRequest, wire []byte, route string, w *ports.WindowEvidence) (*ports.WindowEvidence, int64, int64, error) {
	cfg := h.r.cfg
	if w == nil {
		// 沿用零配置的旧表示。旧会话的估计不能用于追认显式硬额度。
		m := ports.WindowEvidence{WireBytes: len(wire), OutputTokens: cfg.MaxTokens, Method: ports.TokensUnknown}
		tokens, cost, err := h.budget().Reserve(m, cfg.Price)
		if err != nil {
			m, measureErr := request.Measure(ctx, nil, route, ports.Window{}, logical, wire)
			if measureErr != nil {
				return nil, 0, 0, measureErr
			}
			return nil, 0, 0, h.decline(err, route, &m)
		}
		return nil, tokens, cost, nil
	}
	tokens, cost, err := h.budget().Reserve(*w, cfg.Price)
	if err != nil {
		return nil, 0, 0, h.decline(err, route, w)
	}
	return w, tokens, cost, nil
}

// 在旧尝试终态提交前完成资格判断。回调在句柄锁外运行，不能借重试重新选择消息或工具。
func (h *handle) retryable(ctx context.Context, reason string, recovering bool) (bool, error) {
	h.mu.Lock()
	s := h.s
	allowed := !s.Canceled && s.RetryCause(reason, recovering) &&
		s.Attempts < h.r.cfg.MaxAttempts && s.ActiveNS < int64(h.r.cfg.MaxTurnDuration)
	h.mu.Unlock()
	if !allowed || ctx.Err() != nil || reason == "outcome_unknown" && !h.r.cfg.RetryUnknown {
		return false, nil
	}
	if err := h.checkForkRead(ctx); err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	model, route := h.route()
	wire, err := request.Freeze(ctx, model, *s.Logical)
	if err != nil {
		err = h.decline(err, route, nil)
	} else {
		_, _, _, err = h.quote(ctx, wire, route, model)
	}
	if err != nil {
		if h.declined != nil {
			h.declined.Basis = reason
		}
		return false, err
	}
	h.candidate = wire
	return true, nil
}
