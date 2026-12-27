package agent

import (
	"context"
	"errors"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/model/native"
	"github.com/izhl/z-harness/internal/request"
)

// Pressure includes the entire encoded request. Only a trusted count or
// upper bound can satisfy a hard window or a hard ledger.
func pressure(e ports.WindowEvidence, target int) bool {
	w := e.Window
	input := event.Estimate(e.WireBytes)
	if e.Method == ports.TokensExact {
		input = e.InputTokens
	}
	if w.Tokens != 0 {
		target = min(target, w.Tokens)
	}
	capacity := target - w.Margin - e.OutputTokens
	return e.Pressure() || int64(input)*5 >= int64(capacity)*4 ||
		w.MaxBytes > 0 && int64(e.WireBytes)*5 >= int64(w.MaxBytes)*4
}

// localView never sends a request. Only the winning measurement and its
// exact bytes proceed to the normal reservation and dispatch checks.
func (h *handle) localView(ctx context.Context, logical *ports.ModelRequest, wire []byte, before *ports.WindowEvidence, original error, recovery bool) ([]byte, *ports.WindowEvidence, *event.AutoView, error) {
	s, p := h.s, h.s.Auto
	if p == nil || original != nil && !errors.Is(original, ports.ErrModelTooLarge) {
		return wire, before, nil, original
	}
	auto := &event.AutoView{CompactEvidence: ports.CompactEvidence{
		Policy: event.SummaryPolicy, TargetTokens: p.Target, BeforeBytes: -1,
	}, Deadline: h.r.now().Add(h.r.cfg.MaxTurnDuration - time.Duration(h.elapsed()))}
	budget, price := h.budget(), h.r.cfg.Price
	// Retain earlier choices across steps, including a server rejection
	// below the local target. Rebuild from sources and reauthorize each time.
	var prior []int
	if s.Context.Auto != nil && (recovery || s.SameContextVersion()) {
		prior = s.Context.Auto.Groups
	}
	if before != nil {
		auto.BeforeBytes = before.WireBytes
		auto.WireBytes = before.WireBytes
		auto.EstimatedInput = event.Estimate(before.WireBytes)
		if _, _, err := budget.Reserve(*before, price); !recovery && len(prior) == 0 && err == nil && original == nil && !pressure(*before, p.Target) {
			return wire, before, auto, nil
		}
	}
	if recovery {
		auto.Recovered = true
		auto.Previous = s.Attempt
		auto.Original = event.Digest(s.Logical)
		auto.Deadline = s.AutoView().Deadline
	}
	groups := s.CompactGroups()
	if p.Controlled {
		allowed := groups[:0]
		for _, g := range groups {
			ok := true
			for _, a := range g.Access {
				if h.r.allowContext(ctx, a) != nil {
					ok = false
					break
				}
				a.Operation = "read"
				if err := h.r.allowContext(ctx, a); err != nil {
					return nil, nil, nil, err
				}
			}
			if ok {
				allowed = append(allowed, g)
			}
		}
		groups = allowed
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	// Bound full serializations even for a long session. Always try the
	// whole eligible prefix last. Recovery preserves every earlier choice.
	const maxPreviews = 24
	first := 1
	if len(prior) != 0 {
		for i, g := range groups {
			if g.Start <= prior[len(prior)-1] {
				first = i + 1
			}
		}
	}
	best, measure, result := wire, before, original
	for n, trial := first, 1; n <= len(groups); n, trial = n+1, trial+1 {
		if trial == maxPreviews || recovery {
			n = len(groups)
		}
		candidate := *logical
		candidate.Messages = withInput(s.CompactMessages(groups[:n]), s.Claim)
		body, next, err := h.render(ctx, candidate, true)
		if err != nil {
			if errors.Is(err, ports.ErrModelTooLarge) {
				continue
			}
			return nil, nil, nil, err
		}
		if measure != nil && !event.Smaller(*measure, *next) {
			continue
		}
		if _, _, err = budget.Reserve(*next, price); err != nil {
			continue
		}
		starts := make([]int, n)
		for i, g := range groups[:n] {
			starts[i] = g.Start
		}
		if recovery && !event.Extends(prior, starts) {
			break
		}
		best, measure, result = body, next, nil
		logical.Messages = candidate.Messages
		auto.Groups = starts
		auto.WireBytes = next.WireBytes
		auto.EstimatedInput = event.Estimate(next.WireBytes)
		if !pressure(*next, p.Target) {
			break
		}
	}
	if recovery && len(auto.Groups) == 0 {
		return nil, nil, nil, native.ErrContextLength
	}
	return best, measure, auto, result
}

func (h *handle) checkDeadline() error {
	if h.taskExpired() {
		return errTaskDeadline
	}
	if h.s.RecoveringWindow() && (!h.r.now().Before(h.s.AutoView().Deadline) || h.elapsed() >= int64(h.r.cfg.MaxTurnDuration)) {
		return ports.ErrLimit
	}
	return nil
}

// Consume the right to recover in the same durable batch as the entire
// original settlement. A lost writer never has to infer eligibility.
func (h *handle) recoverWindow(ctx context.Context) error {
	s, cfg := h.s, h.r.cfg
	if _, nativeRoute := cfg.Model.(*native.Client); !nativeRoute || s.Auto == nil || !s.WindowEligible() ||
		s.TaskSteps() >= cfg.MaxSteps || h.roundFull() || (s.Task == nil && s.Attempts >= cfg.MaxAttempts) || (s.Task != nil && s.Task.WindowRecovered) || h.taskExpired() || !h.r.now().Before(s.AutoView().Deadline) {
		return native.ErrContextLength
	}
	// Confirm the same request still encodes exactly as dispatched.
	original, err := request.Freeze(ctx, cfg.Model, *s.Logical)
	if err != nil || event.Hash(original) != s.Frozen.Digest {
		return native.ErrContextLength
	}
	defs, err := h.definitions(ctx, s.Step+1)
	if err != nil || len(defs) != len(s.Logical.Tools) || len(defs) > 0 && event.Digest(defs) != event.Digest(s.Logical.Tools) {
		return native.ErrContextLength
	}
	logical := *s.Logical
	wire, measure, auto, err := h.localView(ctx, &logical, original, s.Frozen.Window, nil, true)
	if err != nil {
		return err
	}
	if err = h.checkForkRead(ctx); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if err = ctx.Err(); err != nil {
		return err
	}
	if s.Canceled || !h.r.now().Before(auto.Deadline) || h.elapsed() >= int64(cfg.MaxTurnDuration) {
		return native.ErrContextLength
	}
	d := event.Data{Attempt: s.Attempt, Reason: "context_length_exceeded", Code: event.CompactPolicy}
	batch := []ports.SessionEvent{event.New("request/failed", d)}
	batch = append(batch, h.settlement(h.usage, d.Reason, false)...)
	batch = append(batch, event.New("step/ended", event.Data{Step: s.Step, Code: event.CompactPolicy}),
		event.New("step/started", event.Data{Step: s.Step + 1}))
	if logical.Feedback != nil {
		batch = append(batch, event.New("developer/message-added", event.Data{Feedback: logical.Feedback}))
	}
	envelope := event.Data{Logical: &logical, Digest: event.Digest(logical), Elapsed: h.elapsed(), ToolVersions: s.ToolVersions,
		View: &event.ViewEvidence{Through: s.LastSeq, History: s.HistoryDigest(), Version: s.Context.Version, Window: *measure, Auto: auto}}
	batch = append(batch, event.New("request/envelope-recorded", envelope))
	if err = h.write(ctx, false, batch...); err != nil {
		return err
	}
	h.candidate = wire
	return nil
}
