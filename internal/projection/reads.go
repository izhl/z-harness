package projection

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func (s *State) HasReads() bool {
	return len(s.history.Reads) > 0 || s.TextKeep() > 0 && len(s.history.Text) > 0 || len(s.history.automaticReads) > 0
}

func (s *State) ReadAccesses() []ports.ContextAccess {
	if s.Fork != nil {
		return s.readAccesses(s.Fork.SeedLength)
	}
	return s.readAccesses(0)
}

// 分叉和已释放的旧订阅只能看到历史截点。父会话可能已在截点后整理并撤权，
// 因此核验前缀中的普通根结果，不读取父会话的未来记录。
func (s *State) PrefixReadAccesses() []ports.ContextAccess {
	return s.readAccesses(len(s.Messages))
}

func (s *State) readAccesses(prefix int) []ports.ContextAccess {
	// 撤回只还原可见正文，不解除历史编辑、订阅和分支对根来源的依赖。
	h := &s.history
	indices := make([]int, 0, len(h.Reads)+len(h.Active)+len(h.Held)+2*len(h.Text))
	for i, m := range s.Messages[:prefix] {
		if m.Role == "tool" && !h.Sources[i].Protected {
			indices = append(indices, i)
		}
	}
	// 文本摘要前的分叉和撤回后的历史同样按原始问答逐条鉴权。
	if s.TextKeep() > 0 {
		for i := range h.Text {
			indices = append(indices, i, i+1)
		}
	}
	for i := range h.automaticReads {
		indices = append(indices, i)
	}
	for i := range h.Reads {
		indices = append(indices, i)
	}
	add := func(start int) {
		for j := range s.Messages[start].ToolCalls {
			indices = append(indices, start+1+j)
		}
	}
	for start := range h.Active {
		add(start)
	}
	for start := range h.Held {
		add(start)
	}
	slices.Sort(indices)
	out := make([]ports.ContextAccess, 0, len(indices))
	for _, i := range slices.Compact(indices) {
		out = append(out, s.Access(i, "read"))
	}
	return out
}

// ResolveRead 先约束当前片段内的相对范围，再换算成根来源的绝对范围。
func (s *State) ResolveRead(ref string, off, n int) (ports.ContextAccess, string, error) {
	r, text, err := s.sourceRange(ref, off, n)
	if err != nil {
		return ports.ContextAccess{}, "", err
	}
	a := s.Access(r.Root, "read")
	a.Offset, a.Limit = r.Offset, r.Limit
	return a, text, nil
}

func (s *State) sourceRange(ref string, off, n int) (event.ResultRange, string, error) {
	i, ok := s.Reference(ref)
	if !ok {
		return event.ResultRange{}, "", ports.ErrDenied
	}
	text, err := s.Range(i, off, n)
	if err != nil {
		return event.ResultRange{}, "", err
	}
	if parent, derived := s.history.Reads[i]; derived {
		i = parent.Root
		off += parent.Offset
	}
	return event.ResultRange{Root: i, Offset: off, Limit: n}, text, nil
}

// 工具按声明顺序提交结果，但 outcome 可以乱序。先绑定其最终下标，避免在结果
// 尚未成组提交时，订阅或恢复路径缺少已落盘正文的撤权依据。
func (s *State) recordResult(d event.Data) bool {
	m := d.Message
	j := slices.IndexFunc(s.Calls, func(c ports.ToolCall) bool { return c.ID == m.ToolCallID })
	c := s.Calls[j] // validOutcome 已核验声明和调用 ID。
	i := len(s.Messages) + j
	full := m.Content
	if d.FullResult != "" {
		full = d.FullResult
		hash := event.Hash([]byte(full)) + "]"
		prefix, controlled := strings.CutSuffix(m.Content, "… [sha256:"+hash)
		if !controlled {
			var ok bool
			prefix, ok = strings.CutSuffix(m.Content, "… ["+hash)
			if !ok {
				return false
			}
		}
		if len(prefix) >= len(full) || !strings.HasPrefix(full, prefix) {
			return false
		}
		if controlled {
			if s.history.Clips == nil {
				s.history.Clips = make(map[int]int)
			}
			s.history.Clips[i] = len(prefix)
		}
		if s.history.full == nil {
			s.history.full = make(map[string]string)
		}
		s.history.full[m.ToolCallID] = full
	}
	if c.Name != event.ContextRead {
		return true
	}
	if s.Logical == nil {
		return false
	}
	for _, def := range s.Logical.Tools {
		if def.Name == event.ContextRead && def.Description == event.ReadDescription {
			if d.Code != "" {
				switch full {
				case "denied", "approval_rejected", "approval_expired", "not_dispatched", "outcome_unknown":
					return true
				default:
					return false
				}
			}
			return s.recordRead(i, c.Arguments, full)
		}
	}
	return true
}

func (s *State) recordRead(i int, b json.RawMessage, full string) bool {
	var args struct {
		Reference     string
		Offset, Limit int
	}
	if json.Unmarshal(b, &args) != nil {
		return full == "tool_failed"
	}
	r, text, err := s.sourceRange(args.Reference, args.Offset, args.Limit)
	if err != nil || text != full {
		// 旧读取器把失败内容写成常量，且没有结果码。不能把失败伪装为读回。
		return full == "tool_failed"
	}
	if s.history.Reads == nil {
		s.history.Reads = make(map[int]event.ResultRange)
	}
	s.history.Reads[i] = r
	return true
}
