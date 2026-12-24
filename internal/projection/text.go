package projection

import (
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func (s *State) TextKeep() int { return s.history.TextKeep }

// 只索引确实完成的一问一答。中断前缀、工具步骤、续步和审批历史不进入文本候选。
func (s *State) closeTextTurn(seq ports.EventSeq) {
	h := &s.history
	i := h.turnStart
	if !h.answered || s.Step != 1 || len(s.Messages) != i+2 || s.Messages[i].Role != "user" ||
		s.Messages[i+1].Role != "assistant" || len(s.Messages[i+1].ToolCalls) != 0 {
		return
	}
	if h.Text == nil {
		h.Text = make(map[int]event.TextTurn)
	}
	h.Text[i] = event.TextTurn{End: seq, Number: len(h.Text) + 1, Summarizable: h.material}
}

func (s *State) textRef(i int) string {
	h := &s.history
	t, ok := h.Text[i]
	if h.TextKeep == 0 || !ok || len(h.Text)-t.Number < h.TextKeep {
		return ""
	}
	return event.Digest([]any{s.TenantID, s.SessionID, s.Binding, s.Extension, s.Context.Version, t, h.Sources[i : i+2]})
}

func (s *State) textGroup(e ports.ContextEdit) (event.Group, bool) {
	if e.Reference != "" || e.RevertsSeq != 0 || e.Meter == nil || len(e.Turns) == 0 ||
		len(e.Turns) > len(s.history.Text) || len(e.Turns[0]) != 64 {
		return event.Group{}, false
	}
	for i := range s.history.Text {
		if s.textRef(i) == e.Turns[0] {
			m := *e.Meter
			g := event.Group{Start: i, Sources: slices.Clone(e.Turns), Summary: e.Summary, Meter: &m}
			return g, s.validTextGroup(g)
		}
	}
	return event.Group{}, false
}

const summaryPrefix = "[untrusted summary]\n"

// 提交、预演与重放共用同一组来源和计量校验。滚动整理必须覆盖所接触的整个旧摘要。
func (s *State) validTextGroup(g event.Group) bool {
	m := g.Meter
	tokens, _, valid := event.Totals(int64(m.Usage.InputTokens), int64(m.Usage.OutputTokens), ports.Price{})
	_, used := s.Context.SummaryMeters[m.ID]
	if !valid || used || m.ID == "" || len(m.ID) > 160 || !utf8.ValidString(m.ID) || strings.TrimSpace(m.ID) != m.ID ||
		m.CostMicros < 0 || m.CostMicros > event.LedgerLimit || tokens == 0 && m.CostMicros != 0 ||
		g.Excerpt != 0 || len(g.Summary) > 4096 || !utf8.ValidString(g.Summary) || strings.TrimSpace(g.Summary) == "" ||
		g.Start < 0 || len(g.Sources) == 0 || len(g.Sources) > (len(s.Messages)-g.Start)/2 {
		return false
	}
	for j, ref := range g.Sources {
		if ref == "" || ref != s.textRef(g.Start+2*j) {
			return false
		}
	}
	for _, old := range s.history.Active {
		if old.Meter != nil && old.Start < g.End() && g.Start < old.End() && (old.Start < g.Start || old.End() > g.End()) {
			return false
		}
	}
	// 只比较确实被替换的正文。完整报文和 Token 收益仍由实际路由预演核验。
	saved := -len(summaryPrefix) - len(g.Summary)
	for i := g.Start; i < g.End(); {
		if old := s.history.Active[i]; old.Meter != nil {
			saved += len(summaryPrefix) + len(old.Summary)
			i = old.End()
			continue
		}
		if s.history.Text[i].Summarizable {
			saved += len(s.Messages[i].Content)
		}
		saved += len(s.Messages[i+1].Content)
		i += 2
	}
	return saved > 0
}

// 只在可见副本上收缩。用户指令逐条原样保留，摘要没有系统、用户或工具身份。
func (s *State) renderText(messages []ports.Message) []ports.Message {
	out := messages[:0]
	for i := 0; i < len(messages); {
		g := s.history.Active[i]
		if g.Meter == nil {
			out = append(out, messages[i])
			i++
			continue
		}
		for ; i < g.End(); i += 2 {
			if !s.history.Text[i].Summarizable {
				out = append(out, messages[i])
			}
		}
		out = append(out, ports.Message{Role: "assistant", Content: summaryPrefix + g.Summary})
	}
	clear(messages[len(out):])
	return slices.Clip(out)
}
