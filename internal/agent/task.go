package agent

import (
	"context"
	"crypto/rand"
	"slices"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

func (r *runtime) taskConfig() *event.TaskConfig {
	if r.cfg.Task.ID == "" {
		return nil
	}
	return &event.TaskConfig{ID: r.cfg.Task.ID, Steps: r.cfg.MaxSteps, Duration: int64(r.cfg.MaxTurnDuration), Goal: r.cfg.Task.Goal}
}

// Replay needs the contract ID but no adapter. Writable sessions must also
// match the complete configuration, even when inspecting a pending proposal.
func (r *runtime) matchesTask(s *projection.State) bool {
	if s.TaskConfig == nil || r.cfg.Task.ID == "" {
		return s.TaskConfig == nil && r.cfg.Task.ID == ""
	}
	return s.TaskConfig.ID == r.cfg.Task.ID && (r.cfg.Model == nil || *s.TaskConfig == *r.taskConfig() && s.Extension == r.extension && r.compatible(s))
}

func (h *handle) taskExpired() bool {
	return h.s.Task != nil && !h.r.now().Before(h.s.Task.Deadline)
}

func (h *handle) roundFull() bool {
	t := h.s.Task
	return t != nil && t.Goal != nil && t.Goal.RoundSteps >= t.Goal.MaxRoundSteps
}

func (h *handle) taskRemaining() time.Duration {
	left := h.r.cfg.MaxTurnDuration - time.Duration(h.elapsedBase)
	if t := h.s.Task; t != nil {
		left = min(left, t.Deadline.Sub(h.r.now()))
	}
	return left
}

// Only the driver changes message history. Concurrent control commands
// can change the inbox, which is checked under the lock at the stop.
func (h *handle) assess(ctx context.Context) (a ports.TaskAssessment) {
	if h.s.Task == nil {
		return a
	}
	defer func() {
		if recover() != nil || !h.s.ValidTaskAssessment(a) {
			a = ports.TaskAssessment{Blocked: "invalid_assessment"}
		}
	}()
	messages := slices.Clone(h.s.Messages[h.s.Task.Start:])
	if len(h.s.Calls) > 0 {
		messages = messages[:len(messages)-1]
	}
	for i, m := range messages {
		messages[i].ToolCalls = slices.Clone(m.ToolCalls)
		for j, c := range m.ToolCalls {
			messages[i].ToolCalls[j].Arguments = slices.Clone(c.Arguments)
		}
	}
	a = h.r.cfg.Task.Check(ctx, messages)
	a.Missing = slices.Clone(a.Missing)
	return a
}

type taskFailure string

func (e taskFailure) Error() string { return string(e) }

// The queued command is accepted in the same commit as the original
// receipt. Only the normal queue driver can claim and dispatch it.
func (h *handle) checkStop(batch []ports.SessionEvent, a ports.TaskAssessment) []ports.SessionEvent {
	s := h.s
	if s.Task == nil {
		return batch
	}
	if h.taskExpired() {
		a.Blocked = "deadline"
	}
	decision := s.DecideTask(a, h.r.cfg.Task.PauseAfterRound)
	if decision.Status == "continue" || decision.Status == "paused" {
		// Future tool output is unknown. Require room for two requests
		// at the current quote, then check the real wire on every step.
		if s.Task.Goal != nil && !h.roomForRound() {
			a.Blocked = "budget_exceeded"
			decision = s.DecideTask(a, false)
		} else {
			decision.Next = ports.CommandID(rand.Text())
		}
	}
	batch = append(batch, event.New("task/checked", event.Data{Decision: &decision, Reason: a.Blocked, Digest: s.TaskAnchor(a)}))
	if decision.Next != "" {
		input := event.TaskInput(decision.Missing)
		batch = append(batch, event.New("command/accepted", event.Data{Command: decision.Next, Input: &input, Source: s.Subject, Untrusted: true, Digest: event.Digest([]any{"inject", input})}))
	}
	return batch
}

func (h *handle) roomForRound() bool {
	reserved := h.s.Reservation
	out := int64(h.r.cfg.MaxTokens)
	_, cost, ok := event.Totals(reserved-out, out, h.r.cfg.Price)
	return ok && h.budget().Exceeded(2*reserved, 2*cost) == ""
}
