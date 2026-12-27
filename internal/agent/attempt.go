package agent

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/model/native"
	"github.com/izhl/z-harness/internal/policy"
	"github.com/izhl/z-harness/internal/request"
)

func (h *handle) definitions(ctx context.Context, step int) ([]ports.ToolDefinition, error) {
	defs := h.r.registry.Definitions()
	if h.r.cfg.Policy == nil {
		return nil, nil
	}
	if h.r.cfg.Discover == nil {
		return defs, nil
	}
	names, err := h.r.cfg.Discover(ctx, h.s.TenantID, h.s.SessionID, step, h.r.registry.Definitions())
	if err != nil {
		return nil, ports.ErrDenied
	}
	visible := make([]ports.ToolDefinition, 0, len(names))
	for _, d := range defs {
		if slices.Contains(names, d.Name) {
			visible = append(visible, d)
		}
	}
	if len(visible) != len(names) {
		return nil, ports.ErrDenied
	}
	return visible, nil
}

// freeze 只在新逻辑请求时调用。候选输入、反馈和工具集合通过预检才一起接纳。
func (h *handle) freeze(ctx context.Context) error {
	s, cfg := h.s, h.r.cfg
	defs, err := h.definitions(ctx, s.Step+1)
	if err != nil {
		return err
	}
	logical := ports.ModelRequest{Tools: defs, MaxTokens: cfg.MaxTokens}
	var batch []ports.SessionEvent
	if q := s.Claim; q != nil {
		m := ports.Message{Role: "user", Content: q.Entry.Text}
		batch = append(batch, event.New("user/message-accepted", event.Data{Command: q.ID, Message: &m, ClaimSeq: q.ClaimSeq}))
		if q.ID != s.Turn {
			batch = append(batch, executed(q.ID, ports.Completed, "accepted"))
		}
	}
	batch = append(batch, event.New("step/started", event.Data{Step: s.Step + 1}))
	if s.TaskSteps() > 0 {
		cost := "unknown"
		if cfg.Price.Currency != "" {
			cost = fmt.Sprintf("%d micro-%s", s.CostMicros, cfg.Price.Currency)
		}
		logical.Feedback = &ports.Feedback{Used: s.ChargedTokens, RemainingSteps: cfg.MaxSteps - s.TaskSteps(), ElapsedMS: h.elapsed() / 1e6, Cache: "unknown", Cost: cost}
		if s.Task != nil && s.Task.Goal != nil {
			g := s.Task.Goal
			logical.Feedback.RemainingSteps = min(logical.Feedback.RemainingSteps, g.MaxRoundSteps-g.RoundSteps)
		}
		logical.Feedback.CorrectTruncated = s.Correction != nil && s.Correction.DiscardedStep == s.Step
		if cfg.RepeatReminder != nil && s.Claim == nil {
			logical.Feedback.Repeat = s.PendingRepeat()
		}
		batch = append(batch, event.New("developer/message-added", event.Data{Feedback: logical.Feedback}))
	}
	wire, measure, err := h.prepareView(ctx, &logical)
	wire, measure, auto, err := h.localView(ctx, &logical, wire, measure, err, false)
	if err != nil {
		return h.decline(err, "primary", measure)
	}
	if _, _, _, err = h.trial(ctx, logical, wire, "primary", measure); err != nil {
		return err
	}
	if err := h.checkForkRead(ctx); err != nil {
		return err
	}
	h.candidate = wire
	versions := make(map[string]string)
	for _, tool := range defs {
		versions[tool.Name] = h.r.versions[tool.Name]
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	d := event.Data{ToolVersions: versions, Logical: &logical, Digest: event.Digest(logical), Elapsed: h.elapsed()}
	if measure != nil {
		d.View = &event.ViewEvidence{Auto: auto, Through: s.LastSeq, Version: s.Context.Version, History: s.CandidateDigest(), Window: *measure}
	}
	batch = append(batch, event.New("request/envelope-recorded", d))
	return h.write(ctx, false, batch...)
}

func (h *handle) route() (ports.ModelAdapter, string) {
	if h.s.Attempts > 0 && h.r.cfg.Failover != nil {
		return h.r.cfg.Failover, "fallback"
	}
	return h.r.cfg.Model, "primary"
}

func (h *handle) startAttempt(ctx context.Context) error {
	s, cfg := h.s, h.r.cfg
	if err := h.checkDeadline(); err != nil {
		return err
	}
	h.usage = ports.Usage{}
	model, route := h.route()
	wire := h.candidate
	h.candidate = nil
	if wire == nil {
		var err error
		wire, err = request.Freeze(ctx, model, *s.Logical)
		if err != nil {
			return h.decline(err, route, nil)
		}
	}
	measurement, reserve, cost, err := h.quote(ctx, wire, route, model)
	if err != nil {
		return err
	}
	attempt := ports.AttemptID(rand.Text())
	d := event.Data{Attempt: attempt, Wire: wire, Digest: event.Hash(wire), Policy: policy.Snapshot(cfg), Price: &cfg.Price, Route: route, CredentialRef: cfg.CredentialRef, Elapsed: h.elapsed()}
	d.Window = measurement
	if err := h.commit(ctx, event.New("budget/reserved", event.Data{Code: "reserve/v1", Attempt: attempt, Tokens: reserve, Cost: cost}), event.New("request/attempt-started", d)); err != nil {
		return err
	}
	// 必须回读含逻辑请求和实际报文的已同步批次。缺少前缀证明或跨租约重试走完整重建。
	verified, err := h.verifyDispatch(ctx)
	if err != nil {
		return err
	}
	disk := s
	if !verified {
		disk, err = h.r.read(ctx, s.TenantID, s.SessionID)
		if err != nil {
			return err
		}
		if event.Digest(disk.Logical) != event.Digest(s.Logical) {
			return ports.ErrManualRepair
		}
	}
	if event.Digest(disk.Frozen) != event.Digest(d) || disk.Reservation != reserve {
		return ports.ErrManualRepair
	}
	return nil
}

func (h *handle) checkModelPermit(ctx context.Context) error {
	if err := h.checkForkRead(ctx); err != nil {
		return err
	}
	// 提交和读钟都可能阻塞。读钟后再查上下文，保留已确定的取消或超时。
	// 原生客户端和回合驱动分别根据各自的取消原因区分两个定时器。
	err := h.checkDeadline()
	if stopped := ctx.Err(); stopped != nil && (err == nil || errors.Is(err, errTaskDeadline)) {
		return stopped
	}
	return err
}

func (h *handle) dispatch(ctx context.Context) error {
	if err := h.checkModelPermit(ctx); err != nil {
		return err
	}
	return h.commit(ctx, event.New("request/dispatched", event.Data{Attempt: h.s.Attempt, Digest: h.s.Frozen.Digest}))
}

func (h *handle) settlement(usage ports.Usage, reason string, retry bool) []ports.SessionEvent {
	d := h.s.Charge(usage)
	batch := []ports.SessionEvent{event.New("request/usage-recorded", d)}
	if d.Variance != nil {
		batch = append(batch, event.New("budget/reconciliation-required", d))
	}
	if d.Variance == nil || d.Variance.Booked {
		batch = append(batch, event.New("budget/settled", d))
	}
	return append(batch, event.New("request/attempt-ended", event.Data{Attempt: h.s.Attempt, Reason: reason, Retry: retry, Elapsed: h.elapsed()}))
}

var errResponseLimit = fmt.Errorf("response_too_large: %w", ports.ErrModelTooLarge)

func classify(err error) string {
	var httpErr *ports.ModelHTTPError
	var failure taskFailure
	switch {
	case errors.As(err, &failure):
		return string(failure)
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, ports.ErrLimit), errors.Is(err, context.DeadlineExceeded):
		return "budget_exceeded"
	case errors.Is(err, ports.ErrPolicyUnavailable):
		return "policy_unavailable"
	case errors.Is(err, ports.ErrBufferExceeded):
		return "output_buffer_exceeded"
	case errors.Is(err, ports.ErrDenied):
		return "policy_blocked"
	case errors.Is(err, ports.ErrModelTransport):
		return "transport"
	case errors.Is(err, ports.ErrModelCredential):
		return "credential_unavailable"
	case errors.Is(err, ports.ErrToolArgsTruncated):
		return event.ToolArgsTruncated
	case errors.Is(err, ports.ErrModelOutputLimit):
		return "output_truncated"
	case errors.Is(err, ports.ErrModelTruncated):
		return "response_incomplete"
	case errors.Is(err, request.ErrPrepare):
		return "prepare_failed"
	case errors.Is(err, errMeteringConflict):
		return "metering_conflict"
	case errors.Is(err, errResponseLimit):
		return "response_too_large"
	case errors.Is(err, native.ErrContextLength), errors.Is(err, ports.ErrModelTooLarge):
		return "context_length_exceeded"
	case errors.Is(err, ports.ErrWindowUnknown):
		return "window_unknown"
	case errors.As(err, &httpErr):
		if httpErr.StatusCode == 429 {
			return "limited"
		}
		if httpErr.StatusCode >= 500 {
			return "unavailable"
		}
		if httpErr.StatusCode == 413 {
			return "context_length_exceeded"
		}
		return "provider_rejected"
	}
	return "interrupted"
}

func (h *handle) send(ctx context.Context) error {
	s := h.s
	attempt := s.Attempt
	model := h.r.cfg.Model
	if s.Frozen.Route == "fallback" {
		model = h.r.cfg.Failover
	}
	// 仅带凭据的原生请求可以推迟发送许可。其他适配器一经调用便可能发网。
	client, nativeClient := model.(*native.Client)
	deferDispatch := nativeClient && client.HasCredential()
	if !deferDispatch {
		if err := h.dispatch(ctx); err != nil {
			return err
		}
	}
	payload := slices.Clone(s.Frozen.Wire)
	ctx = context.WithValue(ctx, credentialOp{}, ports.OperationRef{TenantID: s.TenantID, SessionID: s.SessionID, AttemptID: attempt, Subject: h.r.cfg.Subject})
	buffer, err := policy.New(h.r.cfg, func(text string) error {
		if err := h.checkForkRead(ctx); err != nil {
			return err
		}
		return h.commit(ctx, frame(attempt, text))
	})
	if err != nil {
		return ports.ErrPolicyUnavailable
	}
	started, validStart := false, false
	sawDelta := false
	var gate error
	start := func() error {
		if started || gate != nil {
			validStart = false
			gate = ports.ErrModelProtocol
			return gate
		}
		started = true
		gate = h.commit(ctx, event.New("request/response-started", event.Data{Attempt: attempt}))
		validStart = gate == nil
		return gate
	}
	if deferDispatch {
		// 凭据回调本身也需要来源授权。
		if err := h.checkForkRead(ctx); err != nil {
			return err
		}
	}
	var point ports.HookEvent
	var sent bool
	permit := func(ctx context.Context) error {
		if deferDispatch {
			if err := h.dispatch(ctx); err != nil {
				return err
			}
		}
		// 提交派发意图可能耗尽剩余时间。所有路由都在实际入口复查，
		// 有决策回调时 beforeModel 还会在放行后再核验一次。
		if err := h.checkModelPermit(ctx); err != nil {
			return err
		}
		if h.r.hooks.enabled() {
			h.mu.Lock()
			point = s.DispatchHook("")
			h.mu.Unlock()
			if err := h.beforeModel(ctx, point); err != nil {
				point.Stage, point.Code = ports.HookModelBlocked, blockedCode(err, "denied")
				h.r.hooks.emit(point)
				return err
			}
			sent = true
		}
		return nil
	}
	// Custom adapters may send as soon as they are entered. The native client
	// can wait until credentials are available and the request is ready.
	if !nativeClient {
		if err := permit(ctx); err != nil {
			return err
		}
	}
	var answer ports.ModelResponse
	metered, trusted := model.(ports.MeteredModel)
	live, streaming := model.(ports.DeltaModel)
	if streaming || trusted {
		delta := func(text string) error {
			if gate != nil {
				return gate
			}
			if !started {
				gate = ports.ErrModelProtocol
				return gate
			}
			if !sawDelta {
				sawDelta = true
				gate = h.commit(ctx, event.New("policy/decision-recorded", event.Data{Attempt: attempt, Result: "first_delta", Elapsed: h.elapsed()}))
				if gate != nil {
					return gate
				}
			}
			gate = h.checkForkRead(ctx)
			if gate == nil {
				gate = buffer.Add(ctx, text)
			}
			return gate
		}
		if trusted {
			var receipt *ports.TerminalUsage
			answer, receipt, err = metered.SendMetered(ctx, payload, attempt, start, delta)
			if validStart && event.Hash(payload) == s.Frozen.Digest {
				h.usage = terminalUsage(attempt, receipt, answer, err)
			}
		} else if nativeClient {
			answer, err = client.SendWithDispatch(ctx, payload, permit, start, delta)
		} else {
			answer, err = live.SendDeltas(ctx, payload, start, delta)
		}
	} else {
		answer, err = model.Send(ctx, json.RawMessage(payload), start)
	}
	if sent {
		point.Stage = ports.HookModelReturn
		h.r.hooks.emit(point)
	}
	// 原生传输内部核验终态。普通适配器的失败返回值不能替代预留。
	if nativeClient && started {
		h.usage = answer.Usage
	}
	// The native child records which timer fired first. A late frame
	// callback can also return a gate error from the enclosing context.
	if s.Task != nil && errors.Is(err, native.ErrRequestTimeout) {
		return errors.Join(context.DeadlineExceeded, taskFailure("request_timeout"))
	}
	if gate != nil {
		return gate
	}
	if s.Task != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		if h.taskExpired() {
			return errTaskDeadline
		}
		return errors.Join(err, taskFailure("request_timeout"))
	}
	if errors.Is(err, ports.ErrModelTooLarge) {
		return errResponseLimit
	}
	if err != nil {
		// Only the native decoder can attest both the terminal boundary
		// and an unfinished batch. A broken stream shares the public error.
		if nativeClient && validStart && errors.Is(err, ports.ErrToolArgsTruncated) && answer.FinishReason == "length" &&
			h.r.cfg.CorrectTruncated && (s.Task == nil || !s.Task.CorrectionUsed) && !s.RecoveringWindow() && s.Correction == nil && len(s.Logical.Tools) != 0 && s.Charge(h.usage).Variance == nil {
			return h.discardTruncated(ctx)
		}
		return err
	}
	if !started || event.Hash(payload) != s.Frozen.Digest {
		return ports.ErrModelProtocol
	}
	if err = request.Validate(answer); err != nil {
		return err
	}
	if trusted {
		// 可选端口以凭据为唯一读数，缺证时即使正文可用也按预留估算。
		answer.Usage = h.usage
	} else {
		h.usage = answer.Usage
	}
	if s.Charge(h.usage).Variance != nil {
		return errors.Join(ports.ErrLimit, ports.ErrUnverified)
	}
	if err := h.checkForkRead(ctx); err != nil {
		return err
	}
	if err = buffer.Add(ctx, answer.Content); err != nil {
		return err
	}
	var parts []string
	answer.Content, parts, err = buffer.Finish(ctx)
	if err != nil {
		return err
	}
	if err := h.checkForkRead(ctx); err != nil {
		return err
	}
	return h.success(ctx, answer, parts)
}

// Settle and consume the allowance atomically. The driver then runs the
// ordinary next-step checks, discovery and reservation on the same turn.
func (h *handle) discardTruncated(ctx context.Context) error {
	s := h.s
	d := event.Data{Attempt: s.Attempt, Reason: event.ToolArgsTruncated, Code: event.CorrectionCode}
	batch := []ports.SessionEvent{event.New("request/failed", d)}
	batch = append(batch, h.settlement(h.usage, d.Reason, false)...)
	if s.Frames > 0 {
		d.Result = s.Prefix
		batch = append(batch, event.New("assistant/message-interrupted", d))
	}
	batch = append(batch, event.New("step/ended", event.Data{Step: s.Step, Code: event.CorrectionCode}))
	return h.commit(ctx, batch...)
}

// 异常返回与用量分开核验。即使封装错误包含多个原因，也不能把传输失败当作完整终态。
func terminalUsage(attempt ports.AttemptID, u *ports.TerminalUsage, answer ports.ModelResponse, err error) ports.Usage {
	var unknown ports.Usage
	if u == nil || attempt == "" || u.AttemptID != attempt || u.InputTokens == nil || u.OutputTokens == nil ||
		(u.FinishReason != "stop" && u.FinishReason != "length" && u.FinishReason != "tool_calls") ||
		(answer.FinishReason != "" || err == nil) && u.FinishReason != answer.FinishReason {
		return unknown
	}
	if err != nil {
		var httpErr *ports.ModelHTTPError
		switch {
		case errors.As(err, &httpErr), errors.Is(err, ports.ErrModelTransport), errors.Is(err, ports.ErrModelTooLarge), errors.Is(err, ports.ErrModelCredential):
			return unknown
		case errors.Is(err, ports.ErrModelTruncated):
			if u.FinishReason != "length" || !(errors.Is(err, ports.ErrModelOutputLimit) || errors.Is(err, ports.ErrToolArgsTruncated)) {
				return unknown
			}
		case errors.Is(err, ports.ErrModelProtocol):
			if u.FinishReason != "tool_calls" {
				return unknown
			}
		case errors.Is(err, ports.ErrDenied), errors.Is(err, ports.ErrOutputBlocked), errors.Is(err, ports.ErrBufferExceeded), errors.Is(err, ports.ErrPolicyUnavailable), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		default:
			return unknown
		}
	}
	v := ports.Usage{InputTokens: *u.InputTokens, OutputTokens: *u.OutputTokens}
	total, _, ok := event.Totals(int64(v.InputTokens), int64(v.OutputTokens), ports.Price{})
	if !ok || total == 0 || answer.Usage != unknown && answer.Usage != v {
		return unknown
	}
	return v
}

func frame(id ports.AttemptID, text string) ports.SessionEvent {
	return event.New("assistant/frame-committed", event.Data{Attempt: id, Reference: rand.Text(), Result: text})
}

func (h *handle) success(ctx context.Context, a ports.ModelResponse, parts []string) error {
	var assessment ports.TaskAssessment
	if len(a.ToolCalls) == 0 && h.s.Task != nil {
		assessment = h.assess(ctx)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	s := h.s
	m := ports.Message{Role: "assistant", Content: a.Content, ToolCalls: a.ToolCalls}
	var batch []ports.SessionEvent
	for _, text := range parts {
		batch = append(batch, frame(s.Attempt, text))
	}
	batch = append(batch, event.New("policy/decision-recorded", event.Data{Attempt: s.Attempt, Result: "allowed", Digest: event.Digest(s.Frozen.Policy)}))
	batch = append(batch, h.settlement(a.Usage, "succeeded", false)...)
	batch = append(batch, event.New("assistant/message-committed", event.Data{Attempt: s.Attempt, Message: &m}))
	for i := range m.ToolCalls {
		batch = append(batch, event.New("tool/call-declared", event.Data{Call: &m.ToolCalls[i]}))
	}
	if len(m.ToolCalls) == 0 {
		batch = append(batch, event.New("step/ended", event.Data{Step: s.Step}))
		if h.steering() == "" {
			batch = append(batch, event.New("turn/ended", event.Data{Status: ports.Completed}), executed(s.Turn, ports.Completed, m.Content))
			batch = h.checkStop(batch, assessment)
		}
	}
	return h.write(context.WithoutCancel(ctx), false, batch...)
}
