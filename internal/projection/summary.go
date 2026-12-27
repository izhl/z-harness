package projection

import (
	"encoding/json"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// Extract only source spans. In particular a reported check or decision
// remains a quotation, never a new state transition or instruction.
type quotation struct {
	Line int    `json:"line"`
	Kind string `json:"kind"`
	Text string `json:"text"`
}

func category(line string) string {
	lower := strings.ToLower(line)
	for _, c := range []struct{ kind, words string }{
		{"revision", "revision|version|replace|supersed|obsolete|current|update|修订|版本|替代|取代|现行|废弃|变更"},
		{"open", "pending|unresolved|todo|blocked|open issue|follow-up|未决|待办|待确认|阻塞"},
		{"constraint", "constraint|must|never|require|禁止|必须|约束|要求"},
		{"decision", "decision|decided|chosen|adopt|决定|决策|采用|选择"},
		{"evidence", "evidence|passed|failed|error|result|证据|结果|失败|通过"},
		{"work", "done|completed|implemented|fixed|已完成|完成|修复"},
		{"fact", "fact|key|事实|关键|=|:|："},
	} {
		for word := range strings.SplitSeq(c.words, "|") {
			if strings.Contains(lower, word) {
				return c.kind
			}
		}
	}
	return "sample"
}

func fragment(line string) string {
	const width = 96
	if len(line) <= 3*width {
		return line
	}
	var spans []string
	for _, start := range []int{0, (len(line) - width) / 2, len(line) - width} {
		end := start + width
		for !utf8.RuneStart(line[start]) {
			start++
		}
		for end < len(line) && !utf8.RuneStart(line[end]) {
			end--
		}
		spans = append(spans, line[start:end])
	}
	return strings.Join(spans, " … ")
}

// Only reconstruction of an existing v1 envelope may infer a wrapper.
func legacyText(raw string) (string, string) {
	var old struct{ Revision, Content string }
	if strings.HasPrefix(raw, "{") && json.Unmarshal([]byte(raw), &old) == nil && old.Content != "" && old.Revision != "" {
		return old.Content, old.Revision
	}
	return raw, ""
}

func summarize(raw, role, source, revision string) string {
	// Bound memory independently of line count. Retain the first and
	// latest distinct lines of each kind, then restore their source order.
	selected := make(map[string][]quotation)
	number := 0
	for line := range strings.SplitSeq(raw, "\n") {
		number++
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		kind := category(line)
		text := fragment(line)
		bucket := selected[kind]
		if slices.ContainsFunc(bucket, func(q quotation) bool { return q.Text == text }) {
			continue
		}
		q := quotation{number, kind, text}
		if len(bucket) < 4 {
			bucket = append(bucket, q)
		} else {
			bucket[2], bucket[3] = bucket[3], q
		}
		selected[kind] = bucket
	}
	var quotes []quotation
	for _, bucket := range selected {
		quotes = append(quotes, bucket...)
	}
	if len(quotes) == 0 {
		return ""
	}
	slices.SortFunc(quotes, func(a, b quotation) int { return a.Line - b.Line })
	summary := struct {
		Role     string      `json:"role"`
		Source   string      `json:"source"`
		Revision string      `json:"reported_revision,omitempty"`
		Quotes   []quotation `json:"quotes"`
	}{role, source, fragment(revision), quotes}
	data, _ := json.Marshal(summary)
	return "[untrusted history, excerpts only]\n" + string(data)
}

// CompactGroup replaces contents in place. Indices are canonical even
// when a manual text edit collapses earlier pairs in the final view.
type CompactGroup struct {
	Start    int
	Contents []string
	Access   []ports.ContextAccess
}

// CompactGroups collects complete eligible units in original source order.
func (s *State) CompactGroups() []CompactGroup {
	return s.compactGroups(event.SummaryPolicy)
}

func (s *State) compactGroups(policy string) []CompactGroup {
	p, h := s.Auto, &s.history
	if p == nil {
		return nil
	}
	var groups []CompactGroup
	// A later text reply must not displace the newest complete call pair.
	protectedFrom := len(s.Messages)
	for i, left := len(s.Messages)-1, p.Keep; i >= 0 && left > 0; i-- {
		if len(s.Messages[i].ToolCalls) > 0 {
			protectedFrom = i
			left--
		}
	}
	covered := 0
	for i, m := range s.Messages {
		if g := h.Active[i]; g.Meter != nil {
			covered = g.End()
		}
		if i < covered || m.Role != "assistant" || h.Steps-h.Sources[i].Step < p.Keep {
			continue
		}
		width := len(m.ToolCalls)
		if width == 0 {
			t, ok := h.Text[i-1]
			if !ok || len(h.Text)-t.Number < p.Keep || h.Held[i-1] {
				continue
			}
		} else if i >= protectedFrom || h.Held[i] || h.Active[i].Summary != "" || i+width >= len(s.Messages) {
			continue
		}
		eligible := true
		for j, c := range m.ToolCalls {
			k := i + 1 + j
			if h.Sources[k].Protected || h.Sources[k].Index != j+1 || s.Messages[k].Role != "tool" || s.Messages[k].ToolCallID != c.ID {
				eligible = false
				break
			}
		}
		if !eligible {
			continue
		}
		group := CompactGroup{Start: i, Contents: make([]string, 1+width)}
		for j := range group.Contents {
			k := i + j
			original := s.Messages[k]
			raw, before := original.Content, original.Content
			if j > 0 {
				before = s.initial(k)
				if g, ok := h.Active[i]; ok {
					before = s.render(g, k)
				}
				if full := h.Sources[k].Full; full != "" {
					raw = full
				}
			}
			// A source identifier, role and first quote alone exceed 128 bytes.
			if len(before) < 128 {
				continue
			}
			var revision string
			if policy == event.CompactPolicy {
				raw, revision = legacyText(raw)
			} else if j > 0 && p.VersionedTextTool != "" && m.ToolCalls[j-1].Name == p.VersionedTextTool {
				raw, revision = event.VersionedText(raw)
			}
			value := summarize(raw, original.Role, s.ref(k), revision)
			if value == "" {
				continue
			}
			_, clipped := h.Clips[k]
			if j > 0 && (clipped || h.Active[i].Excerpt != 0) {
				value += " … [ref:" + s.ref(k) + "]"
			}
			b, _ := json.Marshal(before)
			a, _ := json.Marshal(value)
			if len(value) >= len(before) || len(a) >= len(b) {
				continue
			}
			group.Contents[j] = value
		}
		if !slices.ContainsFunc(group.Contents, func(value string) bool { return value != "" }) {
			continue
		}
		// Treat a tool batch as one authorization unit, including any short siblings.
		for j, value := range group.Contents {
			if j > 0 || value != "" {
				group.Access = append(group.Access, s.Access(i+j, "summarize"))
			}
		}
		groups = append(groups, group)
	}
	return groups
}

// CompactMessages renders a local selection alongside committed view edits.
func (s *State) CompactMessages(groups []CompactGroup) []ports.Message {
	msgs := s.editedMessages()
	for _, g := range groups {
		for j, content := range g.Contents {
			if content != "" {
				msgs[g.Start+j].Content = content
			}
		}
	}
	return s.renderText(msgs)
}

// validView recomputes every replacement from the original event sources.
// The envelope cannot inject a new message, role, call, or summary.
func (s *State) validView(d event.Data) bool {
	if s.Auto == nil {
		return (d.View == nil || d.View.Auto == nil) && event.Digest(d.Logical.Messages) == event.Digest(s.Visible())
	}
	if d.View == nil || d.View.Auto == nil {
		return false
	}
	a := d.View.Auto
	// Old sessions can continue with generic v2 sampling. Once upgraded,
	// later envelopes may not switch back to the legacy decoder.
	if a.Policy != event.SummaryPolicy && (a.Policy != event.CompactPolicy || s.Auto.Version != a.Policy ||
		s.Context.Auto != nil && s.Context.Auto.Policy != a.Policy) {
		return false
	}
	if a.TargetTokens != s.Auto.Target || a.TargetTokens <= d.Logical.MaxTokens+d.View.Window.Window.Margin ||
		a.Deadline.IsZero() || a.WireBytes != d.View.Window.WireBytes || a.EstimatedInput != event.Estimate(a.WireBytes) ||
		a.Recovered != (a.Previous != "") || a.Recovered != (a.Original != "") {
		return false
	}
	s.Context.Auto = &a.CompactEvidence
	if len(a.Groups) == 0 {
		return !a.Recovered && a.BeforeBytes == a.WireBytes && event.Digest(d.Logical.Messages) == event.Digest(s.Visible())
	}
	if a.BeforeBytes != -1 && a.BeforeBytes <= a.WireBytes {
		return false
	}
	var selected []CompactGroup
	for _, g := range s.compactGroups(a.Policy) {
		if len(selected) == len(a.Groups) {
			break
		}
		if a.Groups[len(selected)] != g.Start {
			continue
		}
		selected = append(selected, g)
		if s.Auto.Controlled {
			if s.history.automaticReads == nil {
				s.history.automaticReads = map[int]bool{}
			}
			for j, value := range g.Contents {
				if j > 0 || value != "" {
					s.history.automaticReads[g.Start+j] = true
				}
			}
		}
	}
	return len(selected) == len(a.Groups) && event.Digest(d.Logical.Messages) == event.Digest(s.CompactMessages(selected))
}
