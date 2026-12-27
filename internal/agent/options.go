package agent

import (
	"context"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/policy"
	"github.com/izhl/z-harness/internal/projection"
)

type credentialOp struct{}

// 只读观测失败不能改变已持久化的结果。观察者不得阻塞或重入运行时。
func notify(o ports.Observer, m ports.Observation) {
	defer func() { _ = recover() }()
	o.Observe(m)
}

func configure(o *api.Options) error {
	if n := o.Context.AutoCompactTokens; n != 0 && (n <= o.MaxTokens+o.Window.Margin || n > 1<<30) {
		return ports.ErrConfig
	}
	if name := o.Context.VersionedTextTool; name != "" {
		if o.Context.AutoCompactTokens == 0 || !slices.ContainsFunc(o.Tools, func(spec ports.ToolSpec) bool {
			return spec.Definition.Name == name && spec.Class == ports.ReadOnly
		}) {
			return ports.ErrConfig
		}
	}
	if !event.ValidWindowConfig(o.Window, o.MaxTokens) || !event.ValidWindowConfig(o.FailoverWindow, o.MaxTokens) {
		return ports.ErrConfig
	}
	if o.FailoverWindow.Enabled() && o.Failover == nil {
		return ports.ErrConfig
	}
	if !o.FailoverWindow.Enabled() && o.Failover != nil {
		o.FailoverWindow = o.Window
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 3
	}
	if o.RetryDelay == 0 {
		o.RetryDelay = 50 * time.Millisecond
	}
	if o.MaxTurnDuration == 0 {
		o.MaxTurnDuration = 30 * time.Minute
	}
	if o.BufferBytes == 0 {
		o.BufferBytes = 1 << 20
	}
	if o.MaxToolResultBytes == 0 {
		o.MaxToolResultBytes = 8192
	}
	if o.MaxTurnTokens == 0 {
		o.MaxTurnTokens = o.TokenBudget
	}
	if o.MaxCostMicros < 0 || o.Price.InputMicros < 0 || o.Price.OutputMicros < 0 || o.Price.InputMicros > 1<<30 || o.Price.OutputMicros > 1<<30 {
		return ports.ErrConfig
	}
	if o.MaxCostMicros > 0 || o.Price.InputMicros+o.Price.OutputMicros > 0 {
		if len(o.Price.Currency) != 3 || o.Price.Source == "" || o.Price.InputMicros+o.Price.OutputMicros == 0 {
			return ports.ErrConfig
		}
	}
	if o.MaxToolResultBytes < 4 || o.MaxToolResultBytes > 1<<20 || o.MaxTurnTokens < 1 || o.MaxAttempts < 1 || o.MaxAttempts > 10 || o.RetryDelay < 0 || o.RetryDelay > time.Minute || o.MaxTurnDuration < 0 || o.BufferBytes < 1 || o.BufferBytes > 8<<20 {
		return ports.ErrConfig
	}
	if o.CredentialRef != "" || o.ResolveCredential != nil {
		if o.HTTP == nil || o.HTTP.APIKey != nil || o.ResolveCredential == nil || !validText(o.CredentialRef, 256) {
			return ports.ErrConfig
		}
		http := *o.HTTP
		http.APIKey = func(ctx context.Context) (string, error) {
			op, ok := ctx.Value(credentialOp{}).(ports.OperationRef)
			if !ok {
				return "", ports.ErrModelCredential
			}
			secret, err := o.ResolveCredential.Resolve(ctx, o.CredentialRef, op)
			defer secret.Wipe()
			if err != nil {
				return "", ports.ErrModelCredential
			}
			return string(secret), nil
		}
		o.HTTP = &http
	}
	return nil
}

func binding(o api.Options) string {
	return event.Digest([]any{o.Profile, o.HTTP, o.Offline, o.SystemPrompt, o.Tools, o.MaxSteps, o.MaxTokens, o.TokenBudget, o.ApprovalTTL, o.Policy != nil, o.FilterOutput != nil})
}

func extension(o api.Options) string {
	fields := []any{policy.Snapshot(o), o.MaxAttempts, o.RetryUnknown, o.RetryDelay, o.MaxTurnDuration, o.MaxTurnTokens, o.MaxCostMicros, o.Price, o.Failover != nil, o.CredentialRef, o.Isolated, o.Discover != nil, o.FilterInput != nil, o.MaxToolResultBytes}
	// 两者均关闭时保留旧版绑定，避免仅升级二进制就无法恢复。
	if o.Window.Enabled() || o.FailoverWindow.Enabled() {
		fields = append(fields, o.Window, o.FailoverWindow)
	}
	if o.Context != (ports.ContextOptions{}) || o.AuthorizeContext != nil {
		// The source is bound separately in AutoPolicy. Preserve the extension
		// digest so existing sessions can continue without a source declaration.
		o.Context.VersionedTextTool = ""
		fields = append(fields, o.Context, o.AuthorizeContext != nil)
	}
	_, primary := o.Model.(ports.MeteredModel)
	_, fallback := o.Failover.(ports.MeteredModel)
	if primary || fallback {
		fields = append(fields, "terminal-usage/v1", primary, fallback)
	}
	if o.Context.AutoCompactTokens != 0 {
		fields = append(fields, event.CompactPolicy)
	}
	if o.Task.ID != "" {
		fields = append(fields, "task/v1", o.Task.ID)
		if o.Task.Goal != (ports.GoalLimits{}) {
			fields = append(fields, "goal/v1", o.Task.Goal)
		}
	}
	if o.CorrectTruncated {
		fields = append(fields, event.CorrectionCode)
	}
	if o.RepeatReminder != nil {
		fields = append(fields, "repeat-reminder/v1")
	}
	var policies []string
	for _, hook := range o.Hooks {
		if hook.Decide != nil {
			policies = append(policies, hook.PolicyID)
		}
	}
	if len(policies) != 0 {
		fields = append(fields, "loop-hooks/v1", policies)
	}
	return event.Digest(fields)
}

func hardExtension(v string) string {
	return event.Digest([]any{v, "hard-budget/v1"})
}

func equalPolicy(a, b *event.AutoPolicy) bool {
	return a == b || a != nil && b != nil && *a == *b
}

func (r *runtime) textKeep() int {
	if r.cfg.Context.TextSummaries {
		return max(1, r.cfg.Context.KeepRecent)
	}
	return 0
}

func (r *runtime) autoPolicy() *event.AutoPolicy {
	o := r.cfg
	if o.Context.AutoCompactTokens == 0 {
		return nil
	}
	return &event.AutoPolicy{Version: event.SummaryPolicy, VersionedTextTool: o.Context.VersionedTextTool, Target: o.Context.AutoCompactTokens, Keep: max(1, o.Context.KeepRecent), Controlled: o.AuthorizeContext != nil}
}

func (r *runtime) compatible(s *projection.State) bool {
	p := r.autoPolicy()
	if p != nil && s.Auto != nil && s.Auto.Version == event.CompactPolicy {
		// A v1 session has no designated source. Never infer one on upgrade.
		p.Version, p.VersionedTextTool = event.CompactPolicy, ""
	}
	if s.TextKeep() != r.textKeep() || !equalPolicy(s.Auto, p) {
		return false
	}
	if s.Extension == "" {
		// 旧日志没有这些配置的授权和计量快照，只能按原有配置续跑。
		o := &r.cfg
		_, metered := o.Model.(ports.MeteredModel)
		_, meteredFailover := o.Failover.(ports.MeteredModel)
		if len(r.hooks.decisions) != 0 || o.RepeatReminder != nil || o.CorrectTruncated || metered || meteredFailover || o.Window.Enabled() || o.FailoverWindow.Enabled() || o.Context != (ports.ContextOptions{}) || o.AuthorizeContext != nil {
			return false
		}
		return s.Binding == r.legacy || s.Binding == r.binding
	}
	// 旧版没有区分数值等于默认值的显式额度。允许以更严格的约束恢复，反向不放宽。
	return s.Binding == r.binding && (s.Extension == r.extension || r.hardBudget && hardExtension(s.Extension) == r.extension)
}

func (h *handle) limitResult(d *event.Data) {
	m := d.Message
	n := h.r.cfg.MaxToolResultBytes
	if m == nil || len(m.Content) <= n {
		return
	}
	for !utf8.RuneStart(m.Content[n]) {
		n--
	}
	d.FullResult = m.Content
	label := ""
	if h.r.cfg.Context.Tools && d.Code == "" {
		// 落盘仅保存过滤后的片段和摘要。模型引用须在完整组提交后按分支与版本派生。
		label = "sha256:"
	}
	m.Content = m.Content[:n] + "… [" + label + event.Hash([]byte(m.Content)) + "]"
}
