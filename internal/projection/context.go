package projection

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

// 提案只作用于紧接的 B1。分叉种子不继承父会话的裁决。
type ContextProposal struct {
	Arguments json.RawMessage
	Multiple  bool
	Through   ports.EventSeq
	Resolved  bool
	rejected  bool
}

// 只从已派发并成功的内置工具重建。宿主可在关闭上下文工具时注册同名工具。
func (s *State) recordProposal(call ports.ToolCall) {
	if call.Name != event.ContextPropose || s.SentCalls[call.ID].Reference == "" ||
		s.OutcomeCodes[call.ID] != "" || s.Outcomes[call.ID].Content != "proposed" || s.Logical == nil {
		return
	}
	for _, def := range s.Logical.Tools {
		if def.Name == call.Name && def.Description == event.ProposeDescription {
			s.Proposal.Multiple = s.Proposal.Arguments != nil
			s.Proposal.Arguments = call.Arguments
			return
		}
	}
}

// 同批的强制事件阻止旧写者忽略新裁决。未带版本的旧策略记录仍按原事实重放。
func (s *State) validProposalRejection(batch []ports.EventEnvelope) bool {
	if len(batch) != 2 || batch[0].Type != "policy/decision-recorded" || batch[1].Type != event.ProposalRejected ||
		s.StepOpen || s.Turn == "" || s.Proposal.Arguments == nil || s.Proposal.Resolved {
		return false
	}
	var decision, marker event.Data
	return json.Unmarshal(batch[0].Payload, &decision) == nil && json.Unmarshal(batch[1].Payload, &marker) == nil &&
		decision.Code == event.ProposalCode && decision.Result == "context_rejected" && decision.Reason != "" &&
		decision.Command == s.Turn && decision.Step == s.Step && decision.ProposalVersion != nil &&
		*decision.ProposalVersion == s.Context.Version && marker.Digest == event.Digest(decision)
}

// 历史始终来自消息事件。索引和缩减记录只决定下次请求的视图。
type contextState struct {
	automaticReads map[int]bool
	event.ContextSeed
	turnStart          int
	material, answered bool
	last               *event.Compaction
	previous           map[int]event.Group
	full               map[string]string
	evidence           *event.ViewEvidence
	refs               map[int]string
}

func (s *State) ExportContext() event.ContextSeed {
	out := s.history.ContextSeed
	out.Sources = slices.Clone(out.Sources)
	out.Active = maps.Clone(out.Active)
	out.Text = maps.Clone(out.Text)
	out.Held = maps.Clone(out.Held)
	out.Reads = maps.Clone(out.Reads)
	out.Clips = maps.Clone(out.Clips)
	return out
}
func (s *State) ImportContext(seed event.ContextSeed) error {
	if len(seed.Sources) != len(s.Messages) {
		return ports.ErrCorrupt
	}
	s.history.ContextSeed = seed
	s.Context.Version = seed.Version
	s.refreshRefs()
	return nil
}

func (s *State) addMessage(m ports.Message, seq ports.EventSeq) {
	c := &s.history
	if m.Role == "assistant" {
		c.Steps++
		c.full = nil
	}
	o := event.Origin{Session: s.SessionID, Seq: seq, Step: c.Steps}
	if m.Role == "tool" {
		id := m.ToolCallID
		o.Full = c.full[id]
		o.Protected = s.decisions[id] != "allowed" || s.SentCalls[id].Effect != ports.ReadOnly || s.OutcomeCodes[id] != ""
		if len(c.Sources) > 0 {
			o.Index = c.Sources[len(c.Sources)-1].Index + 1
		}
	}
	o.Digest = event.Digest([]any{m, o.Full})
	c.Sources = append(c.Sources, o)
	s.Messages = append(s.Messages, m)
	if m.Role == "tool" {
		s.indexRef(len(s.Messages) - 1)
	}
}

// 只在单写者推进或重建投影时更新。订阅、预演和读取不在原视图上填充缓存。
const maxIndexedRefs = 128

func (s *State) indexRef(i int) {
	if len(s.history.refs) >= maxIndexedRefs {
		return
	}
	if s.history.refs == nil {
		s.history.refs = make(map[int]string)
	}
	s.history.refs[i] = s.ref(i)
}

func (s *State) refreshRefs() {
	s.history.refs = nil
	for i, m := range s.Messages {
		if m.Role == "tool" {
			s.indexRef(i)
			if len(s.history.refs) == maxIndexedRefs {
				break
			}
		}
	}
}

func (s *State) ref(i int) string {
	if value := s.history.refs[i]; value != "" {
		return value
	}
	return event.Digest([]any{s.TenantID, s.SessionID, s.Binding, s.Extension, s.Context.Version, s.history.Sources[i]})
}

// Reference 是当前分支内的精确定位符，不能单凭结果哈希或调用 ID 取回。
func (s *State) Reference(ref string) (int, bool) {
	if len(ref) != 64 {
		return 0, false
	}
	for i, m := range s.Messages {
		if m.Role == "tool" && s.ref(i) == ref {
			return i, true
		}
	}
	return 0, false
}
func (s *State) Access(i int, op string) ports.ContextAccess {
	r, derived := s.history.Reads[i]
	if derived {
		i = r.Root
	}
	o := s.history.Sources[i]
	if !derived {
		// 摘要与摘录均按过滤后原文核验，不能用可见片段长度缩窄授权范围。
		r.Limit = len(s.Messages[i].Content)
		if o.Full != "" {
			r.Limit = len(o.Full)
		}
	}
	var role string
	if s.Messages[i].Role != "tool" {
		role = s.Messages[i].Role
	}
	return ports.ContextAccess{
		Operation: op, Role: role, TenantID: s.TenantID, SessionID: s.SessionID, Subject: s.Subject,
		SourceSessionID: o.Session, SourceSeq: o.Seq, Version: s.Context.Version,
		Reference: s.ref(i), ToolCallID: s.Messages[i].ToolCallID,
		Offset: r.Offset, Limit: r.Limit,
	}
}
func (s *State) Range(i, off, n int) (string, error) {
	if i < 0 || i >= len(s.Messages) || s.Messages[i].Role != "tool" || off < 0 || n < 1 || n > 4096 {
		return "", ports.ErrDenied
	}
	content := s.history.Sources[i].Full
	if content == "" {
		content = s.Messages[i].Content
	}
	if off >= len(content) || n > len(content)-off || !utf8.ValidString(content[off:off+n]) {
		return "", ports.ErrDenied
	}
	return content[off : off+n], nil
}

// 原始截断记录带内容摘要，实际送模时只附当前版本可用的受控引用。
func (s *State) initial(i int) string {
	raw := s.Messages[i].Content
	if n, ok := s.history.Clips[i]; ok {
		return raw[:n] + "… [ref:" + s.ref(i) + "]"
	}
	return raw
}

// 对完整组逐一渲染。所有替换文本保持 tool 角色，绝不拼接到系统或用户消息。
func (s *State) render(g event.Group, i int) string {
	raw := s.initial(i)
	tail := " … [ref:" + s.ref(i) + "]"
	if g.Summary != "" {
		if i == g.Start+1 {
			return g.Summary + tail
		}
		return tail
	}
	if len(raw) <= g.Excerpt+len(tail) {
		return raw
	}
	end := g.Excerpt
	for end > 0 && !utf8.RuneStart(raw[end]) {
		end--
	}
	return raw[:end] + tail
}
func (s *State) Visible() []ports.Message {
	msgs := s.editedMessages()
	if s.TextKeep() > 0 {
		return s.renderText(msgs)
	}
	return msgs
}

func (s *State) editedMessages() []ports.Message {
	msgs := slices.Clone(s.Messages)
	for i := range s.history.Clips {
		if i < len(msgs) {
			msgs[i].Content = s.initial(i)
		}
	}

	for _, g := range s.history.Active {
		if g.Meter != nil {
			continue
		}
		for j := 1; j < len(g.Sources); j++ {
			i := g.Start + j
			msgs[i].Content = s.render(g, i)
		}
	}
	return msgs
}

// 仅在回放出口构建派生字段，不把第二份可变消息作为执行状态。
func (s *State) ReplayContext() {
	s.Context.Messages = s.Visible()
	for i := range s.history.Text {
		if ref := s.textRef(i); ref != "" {
			if s.Context.TextTurns == nil {
				s.Context.TextTurns = make(map[int]string)
			}
			s.Context.TextTurns[i] = ref
		}
	}
	for i, m := range s.Messages {
		if m.Role == "tool" {
			if s.Context.References == nil {
				s.Context.References = map[int]string{}
			}
			s.Context.References[i] = s.ref(i)
		}
	}
}

func (s *State) group(start, keep, excerpt int, summary string) (event.Group, bool) {
	g := event.Group{Start: start, Excerpt: excerpt, Summary: summary}
	if start < 0 || start >= len(s.Messages) || keep < 1 || keep > 1024 {
		return g, false
	}
	a := s.Messages[start]
	if a.Role != "assistant" || len(a.ToolCalls) == 0 || len(a.ToolCalls) >= len(s.Messages)-start ||
		s.history.Steps-s.history.Sources[start].Step < keep {
		return g, false
	}
	old, edited := s.history.Active[start]
	if summary == "" {
		if edited || s.history.Held[start] || excerpt < 1 || excerpt > 1<<20 {
			return g, false
		}
	} else if excerpt != 0 || len(summary) > 4096 || !utf8.ValidString(summary) || strings.TrimSpace(summary) == "" {
		return g, false
	}
	var saved, encoded int
	g.Sources = []string{s.ref(start)}
	for j, call := range a.ToolCalls {
		i := start + j + 1
		o, m := s.history.Sources[i], s.Messages[i]
		if o.Protected || m.Role != "tool" || m.ToolCallID != call.ID || o.Index != j+1 {
			return g, false
		}
		g.Sources = append(g.Sources, s.ref(i))
		before, after := s.initial(i), s.render(g, i)
		if edited {
			before = s.render(old, i)
		}
		saved += len(before) - len(after)
		b, _ := json.Marshal(before)
		a, _ := json.Marshal(after)
		encoded += len(b) - len(a)
	}
	g.Saved = encoded
	return g, saved > 0 && encoded > 0
}

func (s *State) change(keep int) *event.Compaction {
	return &event.Compaction{Branch: s.SessionID, Through: s.LastSeq, Base: s.Context.Version, Result: s.Context.Version + 1, KeepRecent: keep, Trust: "untrusted"}
}

func (s *State) Excerpts(keep, size int) *event.Compaction {
	change := s.change(keep)
	for i, m := range s.Messages {
		if len(m.ToolCalls) == 0 {
			continue
		}
		if g, ok := s.group(i, keep, size, ""); ok {
			change.Groups = append(change.Groups, g)
		}
	}
	return change
}

func (s *State) Propose(e ports.ContextEdit, keep int) (*event.Compaction, error) {
	if e.ExpectedSeq != s.LastSeq || e.BaseVersion != s.Context.Version {
		return nil, ports.ErrSeqConflict
	}
	c := s.change(keep)
	if e.Turns != nil || e.Meter != nil {
		g, ok := s.textGroup(e)
		if !ok {
			return nil, ports.ErrContextRejected
		}
		c.Groups = []event.Group{g}
		return c, nil
	}
	if e.RevertsSeq != 0 {
		if e.Reference != "" || e.Summary != "" || s.history.last == nil || e.RevertsSeq != s.Context.LastEdit {
			return nil, ports.ErrContextRejected
		}
		c.Reverts = e.RevertsSeq
		c.Groups = s.history.last.Groups
		return c, nil
	}
	i, ok := s.Reference(e.Reference)
	if !ok || e.Summary == "" {
		return nil, ports.ErrContextRejected
	}
	g, ok := s.group(i-s.history.Sources[i].Index, keep, 0, e.Summary)
	if !ok {
		return nil, ports.ErrContextRejected
	}
	c.Groups = []event.Group{g}
	return c, nil
}

// Preview 复用回放的版本和组校验。只复制可能被修改的索引，原消息及编辑保持不变。
func (s *State) Preview(c *event.Compaction) ([]ports.Message, error) {
	if c.Through != s.LastSeq {
		return nil, ports.ErrSeqConflict
	}
	next := *s
	next.history.Held = maps.Clone(s.history.Held)
	if err := next.applyChange(c, s.LastSeq+1); err != nil {
		return nil, err
	}
	return next.Visible(), nil
}

func (s *State) applyChange(c *event.Compaction, seq ports.EventSeq) error {
	if c == nil || s.StepOpen || s.Proposal.rejected || s.Pending != nil || len(s.Unverified) > 0 || s.Canceled && s.Turn != "" ||
		c.Through != s.LastSeq || c.Base != s.Context.Version || c.Result != c.Base+1 || c.Branch != s.SessionID ||
		c.Trust != "untrusted" || c.KeepRecent < 1 || c.KeepRecent > 1024 || len(c.Groups) == 0 {
		return ports.ErrCorrupt
	}
	h := &s.history
	if c.Groups[0].Meter != nil && (len(c.Groups) != 1 || c.KeepRecent != h.TextKeep ||
		s.Turn != "" || len(s.Inbox) != 0 || s.PendingBudget != "") {
		return ports.ErrCorrupt
	}
	if c.Reverts != 0 {
		if h.last == nil || s.Context.LastEdit != c.Reverts || event.Digest(h.last.Groups) != event.Digest(c.Groups) {
			return ports.ErrCorrupt
		}
		h.Active, h.last, h.previous = h.previous, nil, nil
		if h.Held == nil {
			h.Held = map[int]bool{}
		}
		for _, g := range c.Groups {
			h.Held[g.Start] = true
		}
	} else {
		last := -1
		for _, g := range c.Groups {
			if g.Meter != nil {
				if len(c.Groups) != 1 || !s.validTextGroup(g) {
					return ports.ErrCorrupt
				}
				break
			}
			expected, ok := s.group(g.Start, c.KeepRecent, g.Excerpt, g.Summary)
			if !ok || g.Start <= last || event.Digest(g) != event.Digest(expected) {
				return ports.ErrCorrupt
			}
			last = g.Start + len(g.Sources) - 1
		}
		h.previous, h.last = h.Active, c
		h.Active = maps.Clone(h.Active)
		if h.Active == nil {
			h.Active = map[int]event.Group{}
		}
		for _, g := range c.Groups {
			if g.Meter != nil {
				// 已核对完整覆盖。撤回时 previous 仍保留被替代的旧摘要。
				for i := g.Start; i < g.End(); i += 2 {
					delete(h.Active, i)
				}
			}
			h.Active[g.Start] = g
			delete(h.Held, g.Start)
		}
	}
	h.Version, s.Context.Version, s.Context.LastEdit = c.Result, c.Result, seq
	s.refreshRefs()
	return nil
}

// HistoryDigest 和候选输入使用相同的序号与来源编码。正文的摘要包含过滤后的全文。
func (s *State) HistoryDigest() string {
	return event.Digest([]any{s.TenantID, s.SessionID, s.history.ContextSeed})
}
func (s *State) CandidateDigest() string {
	if s.Claim == nil {
		return s.HistoryDigest()
	}
	copy := *s
	copy.history.Sources = slices.Clip(copy.history.Sources)
	copy.Messages = slices.Clip(copy.Messages)
	copy.addMessage(ports.Message{Role: "user", Content: s.Claim.Entry.Text}, s.LastSeq+1)
	return copy.HistoryDigest()
}
