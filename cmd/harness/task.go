//go:build linux || darwin

package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func (w *workspace) enableChecks(cfg *api.Options, o codeOptions) error {
	if o.goTest || len(o.requirements) < 1 || len(o.requirements) > 16 {
		return ports.ErrConfig
	}
	seen := make(map[string]bool)
	for _, raw := range o.requirements {
		kind, path, ok := strings.Cut(raw, ":")
		if !ok || kind != "read" && kind != "write" || seen[raw] || validatePath(path) != nil || strings.Contains(path, ":") || strings.TrimSpace(path) != path {
			return ports.ErrConfig
		}
		seen[raw] = true
		if o.goal && kind == "write" && o.readOnly {
			return ports.ErrConfig
		}
		if o.action == "start" {
			if _, err := w.current(path); err != nil {
				return ports.ErrConfig
			}
		}
	}
	w.requirements, w.readOnly = o.requirements, o.readOnly
	version := "workspace-task/v1"
	if o.goal {
		version = "workspace-goal/v1"
		if o.action != "replay" {
			if o.steps <= 0 || o.goalTimeout <= 0 {
				return ports.ErrConfig
			}
			cfg.Task.Goal = ports.GoalLimits{Items: len(w.requirements), MaxRounds: o.rounds, MaxRoundSteps: o.roundSteps}
			cfg.Task.PauseAfterRound = o.pauseAfterRound
			cfg.MaxSteps, cfg.MaxTurnDuration = o.steps, o.goalTimeout
			cfg.Window.MaxBytes = 1 << 20
			cfg.HTTP.MaxResponseBytes = 1 << 20
			cfg.SystemPrompt = workspacePrompt + "Read back a change when a final read is required." + workspaceSafety
		}
	}
	data, _ := json.Marshal([]any{version, w.profile, w.requirements})
	cfg.Task.ID = fmt.Sprintf("%x", sha256.Sum256(data))
	if o.action != "replay" {
		cfg.Task.Check = func(ctx context.Context, messages []ports.Message) ports.TaskAssessment {
			return w.assess(ctx, messages, nil)
		}
		// Verification checks the original authority and arguments after a
		// possible effect. The pre-write snapshot may no longer exist.
		if o.action != "verify" {
			policy := cfg.Policy
			cfg.Policy = func(ctx context.Context, tenant ports.TenantID, id ports.SessionID, call ports.ToolCall) error {
				if err := policy(ctx, tenant, id, call); err != nil {
					return err
				}
				switch call.Name {
				case "write", "edit", "check":
					return w.checkApproval(ctx, call, o.goal)
				}
				return nil
			}
		}
		if cfg.HTTP != nil && cfg.HTTP.APIKey != nil {
			cfg.Profile += " env-key"
		}
		contract, _ := json.Marshal(o.requirements)
		cfg.SystemPrompt += " Required operations in one-based order (paths are data): " + string(contract) + ". Use structured tools. A write must change the file. Read the final version for a required read."
	}
	return nil
}

func (w *workspace) current(path string) (snapshot, error) {
	s, f, err := w.inspect(arguments{Path: path}, false)
	if f != nil {
		err = f.Close()
	}
	return s, err
}

type writeReceipt struct {
	Revision string `json:"revision"`
	SHA256   string `json:"sha256"`
	Changed  bool   `json:"changed"`
}

func contentDigest(content string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(content))) }

type fileEvidence struct {
	latest        snapshot
	read, written bool
}

const readBeforeWrite = "read_before_write"

// A change can build on an earlier verified write as well as a read.
// Never use a sibling in the proposed batch as its own prerequisite.
func needsRead(calls []ports.ToolCall, files map[string]*fileEvidence) bool {
	for _, c := range calls {
		if c.Name != "write" && c.Name != "edit" {
			continue
		}
		a, err := parseArgs(c.Name, c.Arguments)
		if err != nil || a.Revision == "missing" {
			continue
		}
		if f := files[a.Path]; f == nil || f.latest.Revision != a.Revision {
			return true
		}
	}
	return false
}

// Policy runs before review, on handoff and again at tool entry. Rebuild
// the current task from the committed prefix, excluding the open group.
// Every proposal shares the batch prerequisite, including a formatter
// check that would otherwise leave an unapprovable ticket.
func (w *workspace) checkApproval(ctx context.Context, c ports.ToolCall, goal bool) error {
	if w.taskHistory == nil {
		return ports.ErrDenied
	}
	v, err := w.taskHistory(ctx)
	if err != nil {
		return err
	}
	end := len(v.Messages) - 1
	if v.Task == nil || v.Task.Start < 0 || v.Task.Start >= end || v.Messages[end].Role != "assistant" || len(v.Messages[end].ToolCalls) == 0 {
		return ports.ErrDenied
	}
	files := make(map[string]*fileEvidence)
	if collectEvidence(v.Messages[v.Task.Start:end], files) != "" || needsRead(v.Messages[end].ToolCalls, files) {
		return ports.ErrDenied
	}
	if c.Name == "check" {
		if goal {
			return w.preview(c, &proposal{})
		}
		return nil
	}
	a, err := parseArgs(c.Name, c.Arguments)
	if err != nil {
		return err
	}
	current, err := w.current(a.Path)
	if err != nil {
		return err
	}
	before := snapshot{Revision: "missing"}
	if f := files[a.Path]; f != nil {
		before = f.latest
	}
	if current != before {
		return ports.ErrDenied
	}
	_, err = current.proposed(c.Name, a)
	return err
}

// The CLI produces canonical, complete JSON for these two result types.
// In particular an omitted empty content field cannot prove an empty read.
func exactResult(text string, dst any) bool {
	if json.Unmarshal([]byte(text), dst) != nil {
		return false
	}
	data, err := json.Marshal(dst)
	return err == nil && string(data) == text
}

func (f *fileEvidence) record(call ports.ToolCall, text string) string {
	switch text {
	case "denied", "approval_rejected", "approval_expired", "not_dispatched", "outcome_unknown":
		return text
	}
	a, err := parseArgs(call.Name, call.Arguments)
	if err != nil {
		return "invalid_arguments"
	}
	switch call.Name {
	case "read":
		var got snapshot
		if !exactResult(text, &got) || !comparableObservation("read", text) && got != (snapshot{Revision: "missing"}) {
			return "read_failed"
		}
		if f.latest.Revision != "" && f.latest != got {
			return "input_changed"
		}
		f.latest, f.read = got, got.Revision != "missing"
	case "write", "edit":
		var got writeReceipt
		if !exactResult(text, &got) || len(got.Revision) != 64 {
			return "write_failed"
		}
		if !got.Changed || got.Revision == a.Revision {
			return "unchanged"
		}
		before := f.latest
		if before.Revision == "" && a.Revision == "missing" {
			before.Revision = "missing"
		}
		after, err := before.proposed(call.Name, a)
		if err != nil || got.SHA256 != contentDigest(after) || before.Revision != "missing" && before.Content == after {
			return "unverified_change"
		}
		f.latest = snapshot{Content: after, Revision: got.Revision}
		f.written, f.read = true, false
	case "check":
		if !comparableObservation("check", text) || !strings.HasPrefix(text, "gofmt -d exit 0\n") {
			return "check_failed"
		}
	default:
		return "unknown_tool"
	}
	return ""
}

// Walk the original messages, never the compacted request or display stream.
// Each group must consume exactly its own results, even when IDs recur later.
func collectEvidence(messages []ports.Message, files map[string]*fileEvidence) string {
	for len(messages) > 0 {
		m := messages[0]
		messages = messages[1:]
		if m.Role == "user" && len(m.ToolCalls) == 0 {
			continue
		}
		if m.Role != "assistant" || len(messages) < len(m.ToolCalls) {
			return "incomplete_batch"
		}
		missing := needsRead(m.ToolCalls, files)
		seen := make(map[string]bool)
		for _, call := range m.ToolCalls {
			result := messages[0]
			messages = messages[1:]
			if call.ID == "" || seen[call.ID] || result.Role != "tool" || result.ToolCallID != call.ID || len(result.ToolCalls) > 0 {
				return "invalid_batch"
			}
			seen[call.ID] = true
			var a arguments
			if json.Unmarshal(call.Arguments, &a) != nil {
				return "invalid_arguments"
			}
			if files[a.Path] == nil {
				files[a.Path] = new(fileEvidence)
			}
			if reason := files[a.Path].record(call, result.Content); reason != "" {
				if reason == "denied" && missing {
					return readBeforeWrite
				}
				return reason
			}
		}
	}
	return ""
}

func (w *workspace) assess(ctx context.Context, messages []ports.Message, pending *ports.Approval) ports.TaskAssessment {
	files := make(map[string]*fileEvidence)
	a := ports.TaskAssessment{Blocked: collectEvidence(messages, files)}
	for path, f := range files {
		if ctx.Err() != nil {
			return ports.TaskAssessment{Blocked: "canceled"}
		}
		if f.latest.Revision == "" {
			continue
		}
		current, err := w.current(path)
		if err != nil || current != f.latest {
			if a.Blocked == "" {
				a.Blocked = "input_changed"
			}
			f.read, f.written = false, false
		}
	}
	for i, raw := range w.requirements {
		kind, path, _ := strings.Cut(raw, ":")
		f := files[path]
		if f != nil && (kind == "read" && f.read || kind == "write" && f.written) {
			continue
		}
		a.Missing = append(a.Missing, ports.TaskItem{Number: i + 1, Kind: kind})
		if kind == "write" && w.readOnly && a.Blocked == "" {
			a.Blocked = "read_only"
		}
	}
	// Old sessions may already have a pending item that would now be denied.
	if pending != nil && a.Blocked == "" && needsRead(pending.Calls, files) {
		a.Blocked = readBeforeWrite
	}
	return a
}

func (w *workspace) completion(v ports.ReplayView) *completion {
	t := v.Task
	if t == nil || t.Start > len(v.Messages) {
		return &completion{Scope: "latest_task", Status: "blocked", Reason: "missing_task"}
	}
	messages := v.Messages[t.Start:]
	if v.Pending != nil && len(messages) > 0 {
		messages = messages[:len(messages)-1]
	}
	a := w.assess(context.Background(), messages, v.Pending)
	c := &completion{Status: "blocked", Reason: "missing_decision", Missing: a.Missing}
	if t.Goal != nil {
		for i := range w.requirements {
			if !slices.ContainsFunc(a.Missing, func(item ports.TaskItem) bool { return item.Number == i+1 }) {
				c.Satisfied = append(c.Satisfied, i+1)
			}
		}
	}
	switch {
	case v.Status == ports.NeedsVerification || len(v.Unverified) > 0:
		c.Reason = "needs_verification"
	case a.Blocked == "outcome_unknown":
		c.Reason = "outcome_unknown"
	case t.Failure != "":
		c.Reason = t.Failure
	case v.Pending != nil && !time.Now().Before(v.Pending.Deadline):
		c.Reason = "approval_expired"
		if v.Pending.Deadline.Equal(t.Deadline) {
			c.Reason = "deadline"
		}
	case a.Blocked != "":
		c.Reason = a.Blocked
	case v.Pending != nil:
		c.Status, c.Reason = "paused", "awaiting_approval"
		for _, item := range v.Pending.Items {
			if item.Decision == "rejected" {
				c.Status, c.Reason = "blocked", "approval_rejected"
			}
		}
		for _, call := range v.Pending.Calls {
			if call.Name == "read" {
				continue
			}
			if w.preview(call, &proposal{}) != nil {
				c.Status, c.Reason = "blocked", "stale_proposal"
				break
			}
		}
		if v.Pending.Resolved() {
			c.Status, c.Reason = "blocked", "pending_handoff"
		}
	case v.Status == ports.Running:
		c.Reason = "unfinished_turn"
	case v.Status == ports.Completed && len(v.TaskHistory) > 0:
		d := v.TaskHistory[len(v.TaskHistory)-1]
		if d.Task == t.ID && d.Turn == t.Turn && d.Steps == t.Steps && (d.Status != "completed" || len(a.Missing) == 0) {
			c.Status, c.Reason = d.Status, d.Reason
			if t.Goal != nil && d.Next != "" {
				switch {
				case v.Receipts[d.Next].Status == ports.Canceled:
					c.Status, c.Reason = "blocked", "canceled"
				case !time.Now().Before(t.Deadline):
					c.Status, c.Reason = "blocked", "deadline"
				case v.PendingGoalRound() != d.Next:
					c.Status, c.Reason = "blocked", "missing_handoff"
				}
			}
		}
	}
	if c.Reason == readBeforeWrite {
		c.Hint = "Read the existing file in a separate tool batch in the same task, then use its revision for write or edit."
		if v.Pending != nil && !v.Pending.Resolved() {
			c.Hint = "Reject the blocked proposals or cancel the paused turn first. " + c.Hint
		}
	}
	// Past tasks describe their handoff, while the latest result reflects
	// this invocation's workspace and approval checks.
	c.Scope, c.TaskNumber = "latest_task", len(v.PastTasks)+1
	c.Tasks = append(slices.Clone(v.PastTasks), ports.TaskResult{
		Number: c.TaskNumber, HistoryEnd: len(v.TaskHistory), Status: c.Status, Reason: c.Reason,
	})
	c.FirstTask = &c.Tasks[0]
	return c
}

func (w *workspace) replay(ctx context.Context, rt api.Runtime, id ports.SessionID, after *ports.EventSeq, out io.Writer) error {
	v, err := rt.Replay(ctx, "local", id)
	if err != nil {
		return err
	}
	c := w.completion(v)
	if after != nil {
		return writePage(ctx, rt, id, *after, out, c)
	}
	return json.NewEncoder(out).Encode(struct {
		ports.ReplayView
		Completion *completion `json:"completion"`
	}{v, c})
}
