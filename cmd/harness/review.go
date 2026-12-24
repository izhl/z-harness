//go:build linux || darwin

package main

import (
	"crypto/rand"
	"strings"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// Show only the literal operation to be reviewed. The private pending
// report remains available for a full workspace preview after detaching.
func (w *workspace) liveReport(v ports.ReplayView) codeReport {
	r := w.report(v)
	if v.Pending == nil {
		return r
	}
	calls := make(map[string]ports.ToolCall)
	for _, call := range v.Pending.Calls {
		calls[call.ID] = call
	}
	for i := range r.Proposals {
		p := &r.Proposals[i]
		p.Before, p.After = "", ""
		if p.Blocked != "" {
			continue
		}
		switch p.Tool {
		case "edit", "write":
			a, err := parseArgs(p.Tool, calls[p.CallID].Arguments)
			if err != nil {
				p.Blocked = "invalid change"
				continue
			}
			if p.Tool == "write" {
				p.After = a.Content
			} else {
				p.Before, p.After = a.Old, a.New
			}
		}
	}
	return r
}

// A hidden change must be inspected through the private pending report.
func hidePreview(p proposal) bool {
	return privateDetail.MatchString(p.Path) || privateDetail.MatchString(strings.Join(p.Files, " ")) ||
		(p.Tool == "edit" || p.Tool == "write") && (privateDetail.MatchString(p.Before) || privateDetail.MatchString(p.After))
}

// review binds a fresh console selector to a single immutable proposal.
// A replayed keystroke or a model-supplied call ID cannot select a later item.
func (c *console) review(r codeReport) {
	choices := make(map[string]reviewChoice)
	for _, p := range r.Proposals {
		if p.Decision != "" || p.Token == "" {
			continue
		}
		id := rand.Text()[:12]
		for existing, choice := range c.choices {
			if choice.token == p.Token {
				id = existing
				break
			}
		}
		if hidePreview(p) {
			p.Path, p.Before, p.After, p.Files = "[redacted]", "", "", nil
			p.Blocked = "inspect with pending before approval"
		}
		if p.Blocked != "" {
			p.Revision = ""
		}

		choices[id] = reviewChoice{token: p.Token, blocked: p.Blocked != ""}
		c.emit(struct {
			Type     string     `json:"type"`
			Before   string     `json:"before,omitempty"`
			After    string     `json:"after,omitempty"`
			ID       string     `json:"id"`
			Tool     string     `json:"tool"`
			Path     string     `json:"path,omitempty"`
			Revision string     `json:"revision,omitempty"`
			Command  []string   `json:"command,omitempty"`
			Files    []string   `json:"files,omitempty"`
			Project  string     `json:"project,omitempty"`
			Executor string     `json:"executor,omitempty"`
			Deadline *time.Time `json:"deadline"`
			Blocked  string     `json:"blocked,omitempty"`
		}{
			Type: "review", ID: id, Tool: p.Tool, Path: p.Path, Revision: p.Revision,
			Before: p.Before, After: p.After, Command: p.Command, Files: p.Files,
			Project: p.Project, Executor: p.Executor, Deadline: r.Deadline, Blocked: p.Blocked,
		})
	}
	c.choices = choices
}
