package event

import (
	"encoding/json"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

// 旧日志未另存读回标志，重放按冻结工具描述区分内置工具与同名自定义工具。
const (
	ContextRead        = "context_read"
	ReadDescription    = "Read an authorized [ref:...] tool result by UTF-8 byte offset and length, at most 4096 bytes."
	ContextPropose     = "context_propose"
	ProposeDescription = "Propose a shorter untrusted summary for a complete old tool group via [ref:...]."
	ProposalCode       = "proposal/v1"
	ProposalRejected   = "context/proposal-rejected"
)

// Origin 由追加与重放共同推导。当前每条消息独占一个事件，组内序位由 Index 给出。
type Origin struct {
	Session     ports.SessionID
	Seq         ports.EventSeq
	Step, Index int
	Digest      string
	Protected   bool
	Full        string `json:"-"` // 仅保留已过滤输出的内存引用，Digest 覆盖原文。
}

// ResultRange 由已验证的取回参数及原始结果推导。Root 为完整消息历史中的下标。
type ResultRange struct {
	Root, Offset, Limit int
}

// ContextSeed 由已验证父批尾导出。子会话继承当前视图，不继承父撤销权。
type ContextSeed struct {
	TextKeep int              `json:"text_keep,omitempty"`
	Text     map[int]TextTurn `json:"text_turns,omitempty"`
	Sources  []Origin
	Steps    int
	Version  uint64
	Active   map[int]Group
	Held     map[int]bool        // 已补偿的组不再自动缩短
	Reads    map[int]ResultRange `json:"-"` // 加载日志后重建，不能信任外部传入的独立索引。
	Clips    map[int]int         `json:"-"` // 首次截断的正文长度，引用随当前分支及版本重算。
}

// TextTurn 从已完成的单步问答重建。End 指向原分支的轮次闭合事件。
type TextTurn struct {
	End          ports.EventSeq
	Number       int
	Summarizable bool
}

// Group 的 Sources 为完整工具组的消息引用，或连续旧文本轮次的成对引用。
type Group struct {
	Saved   int                 `json:"-"` // 仅用于预演排序，回放不依赖估值。
	Start   int                 `json:"start"`
	Sources []string            `json:"source_ids"`
	Excerpt int                 `json:"excerpt_bytes,omitempty"`
	Summary string              `json:"summary,omitempty"`
	Meter   *ports.SummaryMeter `json:"meter,omitempty"`
}

func (g Group) End() int {
	if g.Meter != nil {
		return g.Start + 2*len(g.Sources)
	}
	return g.Start + len(g.Sources)
}

type Compaction struct {
	Branch     ports.SessionID `json:"branch_id"`
	Through    ports.EventSeq  `json:"through_seq"`
	Base       uint64          `json:"base_version"`
	Result     uint64          `json:"result_version"`
	KeepRecent int             `json:"keep_recent"`
	Groups     []Group         `json:"shadowed_range"`
	Trust      string          `json:"trust_level"`
	Reverts    ports.EventSeq  `json:"reverts_seq,omitempty"`
}

// CompactPolicy remains the recovery code and legacy selection version.
// SummaryPolicy requires an explicit source for versioned text.
const (
	CompactPolicy = "local-summary/v1"
	SummaryPolicy = "local-summary/v2"
)

// AutoPolicy is recorded at creation so offline readers can validate selection.
type AutoPolicy struct {
	Version           string `json:"version"`
	VersionedTextTool string `json:"versioned_text_tool,omitempty"`
	Target            int    `json:"target"`
	Keep              int    `json:"keep"`
	Controlled        bool   `json:"controlled,omitempty"`
}

// Valid checks the session declaration before it can affect reconstruction.
func (p AutoPolicy) Valid() bool {
	if p.Keep < 1 || p.Keep > 1024 || p.Target <= 0 || p.Target > 1<<30 {
		return false
	}
	switch p.Version {
	case CompactPolicy:
		return p.VersionedTextTool == ""
	case SummaryPolicy:
		return len(p.VersionedTextTool) <= 128
	}
	return false
}

// VersionedText accepts only the exact two-string encoding declared by
// the host. A round trip rejects extra, duplicate, folded or malformed keys
// and lossy decoding. All other outputs retain their original line boundaries.
func VersionedText(raw string) (text, revision string) {
	var value struct {
		Revision string `json:"revision"`
		Content  string `json:"content"`
	}
	if len(raw) <= 1<<20 && json.Unmarshal([]byte(raw), &value) == nil && validHash(value.Revision) && value.Content != "" {
		if canonical, err := json.Marshal(value); err == nil && string(canonical) == raw {
			return value.Content, value.Revision
		}
	}
	return raw, ""
}

// AutoView binds the single recovery to the rejected attempt and its frozen
// envelope. The deadline never restarts when the writer changes.
type AutoView struct {
	ports.CompactEvidence
	Deadline time.Time       `json:"deadline"`
	Previous ports.AttemptID `json:"previous_attempt,omitempty"`
	Original string          `json:"original_digest,omitempty"`
}

// Estimate is the local pressure heuristic only.
func Estimate(n int) int { return (n + 2) / 3 }

// Smaller requires both local readings and any trusted token count to fall.
func Smaller(a, b ports.WindowEvidence) bool {
	return a.Method == b.Method && b.WireBytes < a.WireBytes && Estimate(b.WireBytes) < Estimate(a.WireBytes) &&
		(a.Method == ports.TokensUnknown || b.InputTokens < a.InputTokens)
}

// Extends requires a strict superset of the previous sorted selection.
func Extends(prior, next []int) bool {
	if len(next) <= len(prior) {
		return false
	}
	for _, n := range next {
		if len(prior) > 0 && n == prior[0] {
			prior = prior[1:]
		}
	}
	return len(prior) == 0
}

type ViewEvidence struct {
	Auto    *AutoView            `json:"auto,omitempty"`
	Through ports.EventSeq       `json:"through_seq"`
	Version uint64               `json:"projection_version"`
	History string               `json:"history_digest"`
	Window  ports.WindowEvidence `json:"window"`
}
