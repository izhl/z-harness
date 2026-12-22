package agent

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
)

const (
	readName    = event.ContextRead
	proposeName = event.ContextPropose
)

// 仅由当前派发注入本次执行权。工具无写句柄，不能自行提交整理。
type contextKey struct{}
type contextArgs struct {
	Reference string `json:"reference"`
	Offset    int    `json:"offset"`
	Limit     int    `json:"limit"`
	Summary   string `json:"summary"`
}

func contextTools() []ports.ToolSpec {
	return []ports.ToolSpec{
		{Class: ports.ReadOnly, Version: "1", Definition: ports.ToolDefinition{Name: readName,
			Description: event.ReadDescription,
			Schema:      json.RawMessage(`{"type":"object","properties":{"reference":{"type":"string"},"offset":{"type":"integer"},"limit":{"type":"integer"}},"required":["reference","offset","limit"],"additionalProperties":false}`)}, Execute: readContext},
		{Class: ports.ReadOnly, Version: "1", Definition: ports.ToolDefinition{Name: proposeName,
			Description: event.ProposeDescription,
			Schema:      json.RawMessage(`{"type":"object","properties":{"reference":{"type":"string"},"summary":{"type":"string"}},"required":["reference","summary"],"additionalProperties":false}`)},
			Execute: func(_ context.Context, _ json.RawMessage) (string, error) { return "proposed", nil }},
	}
}

func readContext(ctx context.Context, b json.RawMessage) (string, error) {
	h, ok := ctx.Value(contextKey{}).(*handle)
	var args contextArgs
	if !ok || json.Unmarshal(b, &args) != nil {
		return "", ports.ErrDenied
	}
	// 从已提交来源复核，不使用先前缓存的明文作为读取授权。
	s, err := h.r.read(ctx, h.s.TenantID, h.s.SessionID)
	if err != nil {
		return "", err
	}
	a, text, err := s.ResolveRead(args.Reference, args.Offset, args.Limit)
	if err != nil {
		return "", err
	}
	if err = h.r.allowContext(ctx, a); err != nil {
		return "", err
	}
	return text, nil
}

// 仅当绑定能证明该会话原来无需授权时，才允许无回调的基础嵌入复用自动摘录。
func (r *runtime) readAccesses(s *projection.State, historical bool) []ports.ContextAccess {
	if historical && r.cfg.AuthorizeContext != nil {
		return s.PrefixReadAccesses()
	}
	if !s.HasReads() && (s.Context.Version == 0 && s.Fork == nil || r.cfg.AuthorizeContext == nil && r.compatible(s)) {
		return nil
	}
	return s.ReadAccesses()
}

// 加载或订阅时已检查过祖先。根范围回调返回后，动态策略可能已经撤回分叉读权。
func (r *runtime) checkReads(ctx context.Context, s *projection.State, accesses []ports.ContextAccess) error {
	if err := r.checkReadAccesses(ctx, accesses); err != nil {
		return err
	}
	if len(accesses) != 0 && s.Fork != nil && r.cfg.AuthorizeForkSource != nil {
		if err := s.AuthorizeAncestors(ctx, r.cfg.AuthorizeForkSource); err != nil {
			return err
		}
		return ctx.Err()
	}
	return nil
}

func (r *runtime) checkReadAccesses(ctx context.Context, accesses []ports.ContextAccess) error {
	for _, a := range accesses {
		if err := r.allowContext(ctx, a); err != nil {
			return err
		}
	}
	return nil
}

// 只有无提案时才允许自动摘录。闭合批尾之后的领取、更正或接管使旧提案过期。
func (h *handle) contextProposal(ctx context.Context) (*event.Compaction, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.s
	p := s.Proposal
	if p.Resolved {
		return nil, false, nil
	}
	if !h.r.cfg.Context.Tools || p.Arguments == nil {
		return nil, true, nil
	}
	var args contextArgs
	switch {
	case p.Multiple:
		return nil, false, h.recordRejection(ctx, errors.New("multiple proposals"))
	case len(s.Inbox) > 0 || s.Canceled || s.LastSeq != p.Through:
		return nil, false, h.recordRejection(ctx, ports.ErrSeqConflict)
	case json.Unmarshal(p.Arguments, &args) != nil:
		return nil, false, ports.ErrCorrupt
	}
	edit := ports.ContextEdit{ExpectedSeq: p.Through, BaseVersion: s.Context.Version, Reference: args.Reference, Summary: args.Summary}
	change, err := s.Propose(edit, h.keepRecent())
	if err != nil {
		return nil, false, h.recordRejection(ctx, err)
	}
	return change, false, nil
}

// 在句柄锁内提交。只有模型的显式提案才需记录禁止自动改选的版本化裁决。
func (h *handle) recordRejection(ctx context.Context, reason error) error {
	s := h.s
	d := event.Data{Result: "context_rejected", Reason: reason.Error()}
	if !h.r.cfg.Context.Tools || s.Proposal.Arguments == nil {
		return h.write(ctx, false, event.New("policy/decision-recorded", d))
	}
	d.Command, d.Step, d.Code, d.ProposalVersion = s.Turn, s.Step, event.ProposalCode, &s.Context.Version
	return h.write(ctx, false, event.New("policy/decision-recorded", d),
		event.New(event.ProposalRejected, event.Data{Digest: event.Digest(d)}))
}
