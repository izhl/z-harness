package agent

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/request"
)

func (h *handle) keepRecent() int { return max(1, h.r.cfg.Context.KeepRecent) }

// prepareView 只在新请求上选择视图。重试不再运行整理或接纳输入。
func (h *handle) prepareView(ctx context.Context, logical *ports.ModelRequest) ([]byte, *ports.WindowEvidence, error) {
	s, o := h.s, h.r.cfg
	change, automatic, err := h.contextProposal(ctx)
	if err != nil {
		return nil, nil, err
	}
	render := func() ([]byte, *ports.WindowEvidence, error) {
		logical.Messages = withInput(s.Visible(), s.Claim)
		return h.render(ctx, *logical, s.Context.Evidence != nil || s.Context.Version > 0)
	}
	// Preserve explicit excerpting. Under implicit window pressure the
	// local selector needs the full evidence before a prefix can hide it.
	implicit := o.Context.ExcerptBytes == 0 && !o.Context.Tools
	if change == nil && (!automatic || s.Auto != nil && implicit) {
		return render()
	}
	wire, before, err := render()
	if err != nil && !errors.Is(err, ports.ErrModelTooLarge) {
		return nil, before, err
	}
	op := "summarize"
	pressure := err != nil || before != nil && before.Pressure()
	budget := h.budget()
	if before != nil && budget.Hard && before.Method != ports.TokensUnknown {
		_, _, costErr := budget.Reserve(*before, o.Price)
		pressure = pressure || costErr != nil
	}
	if automatic {
		size := o.Context.ExcerptBytes
		if size == 0 && !o.Context.Tools && !pressure {
			return wire, before, err
		}
		if size == 0 {
			size = 256
		}
		h.mu.Lock()
		change = s.Excerpts(h.keepRecent(), size)
		h.mu.Unlock()
		if len(change.Groups) == 0 {
			return wire, before, err
		}
		op = "excerpt"
	}
	var test error
	if automatic {
		test = h.choose(ctx, change, *logical, before, pressure, budget)
	} else {
		_, test = h.preview(ctx, change, *logical, before, budget)
	}
	if test != nil {
		h.mu.Lock()
		rejectErr := h.recordRejection(ctx, test)
		h.mu.Unlock()
		if rejectErr != nil {
			return nil, nil, rejectErr
		}
		if !automatic {
			return render()
		}
		return wire, before, err
	}
	if _, applyErr := h.commitContext(ctx, change, op, false); applyErr != nil {
		if errors.Is(applyErr, ports.ErrSeqConflict) || errors.Is(applyErr, ports.ErrContextRejected) {
			return render()
		}
		return nil, nil, applyErr
	}
	// B1 前只使用持久事件导出的新视图，再次执行真实计量。
	if err := h.checkForkRead(ctx); err != nil {
		return nil, nil, err
	}
	return render()
}

func withInput(messages []ports.Message, q *ports.QueuedInput) []ports.Message {
	if q == nil {
		return messages
	}
	return append(messages, ports.Message{Role: "user", Content: q.Entry.Text})
}

func (h *handle) render(ctx context.Context, logical ports.ModelRequest, tracked bool) ([]byte, *ports.WindowEvidence, error) {
	o := h.r.cfg
	wire, err := request.Freeze(ctx, o.Model, logical)
	if err != nil {
		return nil, nil, err
	}
	_, primary := o.Model.(ports.TokenCounter)
	_, fallback := o.Failover.(ports.TokenCounter)
	if !tracked && !h.r.hardBudget && !primary && !fallback && !o.Window.Enabled() && !o.FailoverWindow.Enabled() && o.Context == (ports.ContextOptions{}) && o.AuthorizeContext == nil {
		return wire, nil, nil
	}
	e, err := request.Measure(ctx, o.Model, "primary", o.Window, logical, wire)
	return wire, &e, err
}

// 对每个完整组单独检查权限，提交前再检查一次。回调不能持有句柄锁。
func (h *handle) authorizeGroup(ctx context.Context, g event.Group, op string) error {
	h.mu.Lock()
	start := g.Start
	if g.Meter == nil {
		start++ // 工具组首项是调用声明。
	}
	accesses := make([]ports.ContextAccess, 0, g.End()-start)
	for i := start; i < g.End(); i++ {
		accesses = append(accesses, h.s.Access(i, op))
	}
	h.mu.Unlock()
	for _, a := range accesses {
		if err := h.r.allowContext(ctx, a); err != nil {
			return err
		}
	}
	return nil
}

// 同一轴内限额固定，读数越小表示缺口越小。另一轴优先保留余量。
// 两项都相同时优先保留历史靠前的原文。groups 是已按历史排序的独立预演切片。
type nearFit struct {
	groups      []event.Group
	used, other int
}

func (n *nearFit) consider(groups []event.Group, used, other int) {
	if n.groups != nil {
		if used > n.used || used == n.used && other > n.other {
			return
		}
		if used == n.used && other == n.other && slices.CompareFunc(groups, n.groups,
			func(a, b event.Group) int { return a.Start - b.Start }) <= 0 {
			return
		}
	}
	*n = nearFit{groups, used, other}
}

// choose 只拆分自动摘录。预估减量用于排序，能否接纳由真实报文和预算决定。
func (h *handle) choose(ctx context.Context, c *event.Compaction, logical ports.ModelRequest, before *ports.WindowEvidence, pressure bool, budget event.Budget) error {
	groups := slices.DeleteFunc(c.Groups, func(g event.Group) bool { return h.authorizeGroup(ctx, g, "excerpt") != nil })
	if len(groups) == 0 {
		return ports.ErrDenied
	}
	c.Groups = groups
	if !pressure || len(groups) == 1 {
		_, err := h.preview(ctx, c, logical, before, budget)
		return err
	}
	slices.SortStableFunc(groups, func(a, b event.Group) int { return b.Saved - a.Saved })
	const maxTrials = 24
	// Through 与基础版本固定，按历史顺序串接的组起点即可唯一标识一次预演。
	seen := make(map[string]*ports.WindowEvidence)
	var last *ports.WindowEvidence
	var best []event.Group
	var skip []int
	// 两个维度的收益无法直接相加，保留互补项用于实际报文的组合预演。
	var byteWins, tokenWins []event.Group
	var needBytes, needTokens nearFit
	joint := false
	if before != nil {
		bytes, tokens := pressureAxes(*before, budget, h.r.cfg.Price)
		joint = bytes && tokens
	}
	try := func(selection []event.Group) bool {
		if len(seen) >= maxTrials {
			return false
		}
		c.Groups = slices.Clone(selection)
		slices.SortFunc(c.Groups, func(a, b event.Group) int { return a.Start - b.Start })
		key := make([]byte, 0, len(selection))
		for _, g := range c.Groups {
			key = binary.AppendUvarint(key, uint64(g.Start))
		}
		if measured, ok := seen[string(key)]; ok {
			last = measured
			return false
		}
		next, err := h.preview(ctx, c, logical, before, budget)
		seen[string(key)], last = next, next
		if err != nil && next != nil && before != nil && next.Method == before.Method && len(selection) == 1 {
			g := selection[0]
			if !reduced(*before, *next, budget, h.r.cfg.Price) {
				skip = append(skip, g.Start)
			}
			if next.WireBytes < before.WireBytes {
				byteWins = append(byteWins, g)
			}
			if next.InputTokens < before.InputTokens {
				tokenWins = append(tokenWins, g)
			}
		}
		if err != nil {
			if joint && next != nil && next.Method == before.Method && len(selection) > 1 {
				bytes, tokens := pressureAxes(*next, budget, h.r.cfg.Price)
				if bytes && !tokens {
					needBytes.consider(c.Groups, next.WireBytes, next.InputTokens)
				} else if tokens && !bytes {
					needTokens.consider(c.Groups, next.InputTokens, next.WireBytes)
				}
			}
			return false
		}
		still := next.Pressure()
		if !still || best == nil {
			best = slices.Clone(selection)
		}
		return !still
	}
	for i := range min(8, len(groups)) {
		if try(groups[i : i+1]) {
			return nil
		}
	}
	// 单项压力下优先删去拖累组，不耗费次数试算无关的互补对。
	if joint && len(skip) > 0 {
		limit := len(seen) + 4
		for _, a := range byteWins {
			for _, b := range tokenWins {
				if a.Start == b.Start || len(seen) >= limit ||
					!slices.Contains(skip, a.Start) && !slices.Contains(skip, b.Start) {
					continue
				}
				if try([]event.Group{a, b}) {
					return nil
				}
			}
		}
	}
	// 未单测的组仍然保留。先试递增前缀，为补组、反向剔除和全集留出次数。
	useful := groups
	if len(skip) > 0 {
		useful = slices.DeleteFunc(slices.Clone(groups), func(g event.Group) bool { return slices.Contains(skip, g.Start) })
	}
	for n := min(2, len(useful)); n > 0; n = min(len(useful), n*2) {
		if len(seen) >= maxTrials-8 {
			n = len(useful)
		}
		if try(useful[:n]) || n == len(useful) {
			break
		}
	}
	// 某项已缓解时，可用它的余量换取另一项的减量。只补回单测确实有益的一组。
	if best == nil && joint && len(useful) > 0 && last != nil {
		bytes, tokens := pressureAxes(*last, budget, h.r.cfg.Price)
		var extra []event.Group
		if bytes && !tokens {
			extra = byteWins
		} else if tokens && !bytes {
			extra = tokenWins
		}
		for _, g := range extra {
			if len(seen) >= maxTrials-4 {
				break
			}
			if slices.Contains(skip, g.Start) && try(append(slices.Clip(useful), g)) {
				break
			}
		}
	}
	// 优先从已筛选集合剔除小减量组，避免把已知拖累项反复带回来。
	removeOne := func(set []event.Group, limit int) {
		for i := len(set) - 1; best == nil && i >= 0 && len(set) > 1 && len(seen) < limit; i-- {
			try(slices.Delete(slices.Clone(set), i, i+1))
		}
	}
	if len(skip) > 0 {
		removeOne(useful, maxTrials-2)
		if best == nil {
			try(groups)
		}
	}
	removeOne(groups, maxTrials)
	// 单删或补入一组仍不足时，固定这次最接近的组合，再走一步，避免搜索树膨胀。
	// 字节有余量时还原一个原文组；Token 有余量时补入实测减小报文的组。
	if best == nil && len(seen) < maxTrials {
		small, short := needTokens.groups, needBytes.groups
		for i := range small {
			if best != nil || len(seen) >= maxTrials {
				break
			}
			try(slices.Delete(slices.Clone(small), i, i+1))
		}
		for _, g := range byteWins {
			if best != nil || len(short) == 0 || len(seen) >= maxTrials {
				break
			}
			if !slices.ContainsFunc(short, func(x event.Group) bool { return x.Start == g.Start }) {
				try(append(slices.Clip(short), g))
			}
		}
	}
	if best == nil {
		return ports.ErrContextRejected
	}
	for i := len(best) - 1; i >= 0 && len(best) > 1 && len(seen) < maxTrials; i-- {
		try(slices.Delete(slices.Clone(best), i, i+1))
	}
	c.Groups = best
	slices.SortFunc(c.Groups, func(a, b event.Group) int { return a.Start - b.Start })
	return nil
}

func (h *handle) preview(ctx context.Context, c *event.Compaction, logical ports.ModelRequest, before *ports.WindowEvidence, budget event.Budget) (*ports.WindowEvidence, error) {
	h.mu.Lock()
	messages, err := h.s.Preview(c)
	logical.Messages = withInput(messages, h.s.Claim)
	h.mu.Unlock()
	if err != nil {
		return nil, err
	}
	_, next, err := h.render(ctx, logical, true)
	if err != nil || next == nil {
		if !errors.Is(err, ports.ErrModelTooLarge) {
			next = nil
		}
		return next, errors.Join(ports.ErrContextRejected, errors.New("context proposal failed route preflight"))
	}
	if _, _, err = budget.Reserve(*next, h.r.cfg.Price); err != nil {
		return next, errors.Join(ports.ErrContextRejected, errors.New("context proposal exceeds remaining budget"))
	}
	if c.Reverts == 0 && before != nil && !reduced(*before, *next, budget, h.r.cfg.Price) {
		return next, errors.Join(ports.ErrContextRejected, errors.New("context proposal does not reduce input pressure"))
	}
	return next, nil
}

func pressureAxes(before ports.WindowEvidence, budget event.Budget, price ports.Price) (bool, bool) {
	byBytes, byTokens := before, before
	byBytes.Window.Tokens, byTokens.Window.MaxBytes = 0, 0
	bytes, tokens := byBytes.Pressure(), byTokens.Pressure()
	if budget.Hard {
		_, _, err := budget.Reserve(before, price)
		tokens = tokens || err != nil
	}
	return bytes, tokens
}

func reduced(before, after ports.WindowEvidence, budget event.Budget, price ports.Price) bool {
	// 只要求已触发的指标下降。未触发的指标仍在预演与最终请求上检查硬限。
	bytes, tokens := pressureAxes(before, budget, price)
	if !bytes && !tokens {
		// 无压力的主动整理仍须对所有已配置指标有益。
		tokens = before.Window.Tokens > 0 || budget.Hard
		bytes = before.Window.MaxBytes > 0 || !tokens
	}
	return (!bytes || after.WireBytes < before.WireBytes) &&
		(!tokens || before.Method == after.Method && after.InputTokens < before.InputTokens)
}

func (r *runtime) allowContext(ctx context.Context, a ports.ContextAccess) (err error) {
	fn := r.cfg.AuthorizeContext
	if fn == nil {
		if a.Operation == "excerpt" {
			return nil
		}
		return ports.ErrDenied
	}
	defer func() {
		if recover() != nil {
			err = ports.ErrDenied
		}
	}()
	a.Profile = r.cfg.Profile
	if fn(ctx, a) != nil {
		return ports.ErrDenied
	}
	return ctx.Err()
}

// EditContext 只在空闲边界接受宿主的条件提交。模型工具另走正常派发账本。
func (h *handle) EditContext(ctx context.Context, e ports.ContextEdit) (ports.EventSeq, error) {
	if err := h.checkForkRead(ctx); err != nil {
		return 0, err
	}
	h.mu.Lock()
	if !h.available() {
		h.mu.Unlock()
		return 0, ports.ErrClosed
	}
	if h.active != nil || h.s.Turn != "" || len(h.s.Inbox) != 0 || len(h.s.Unverified) != 0 || h.s.PendingBudget != "" {
		h.mu.Unlock()
		return 0, ports.ErrBusy
	}
	change, err := h.s.Propose(e, h.keepRecent())
	if err != nil {
		defer h.mu.Unlock()
		return 0, h.rejectLocked(ctx, err)
	}
	original := h.s.Visible()
	budget := h.budget()
	budget.TurnLeft = budget.TurnLimit
	h.mu.Unlock()
	op := "summarize"
	if change.Reverts != 0 {
		op = "revert"
	}
	// 文本提案在交给适配器试算前先核验用途，提交时再核验。
	if g := change.Groups[0]; g.Meter != nil {
		if err := h.authorizeGroup(ctx, g, op); err != nil {
			return 0, h.rejectEdit(ctx, change, err)
		}
	}
	// 空闲时没有待接纳输入，不猜测下一轮内容。其真正冻结仍需独立复测。
	defs, err := h.definitions(ctx, 1)
	if err != nil {
		return 0, err
	}
	logical := ports.ModelRequest{Tools: defs, MaxTokens: h.r.cfg.MaxTokens, Messages: original}
	_, before, err := h.render(ctx, logical, true)
	if err != nil && !errors.Is(err, ports.ErrModelTooLarge) {
		return 0, err
	}
	if _, err = h.preview(ctx, change, logical, before, budget); err != nil {
		return 0, h.rejectEdit(ctx, change, err)
	}
	return h.commitContext(ctx, change, op, true)
}

// 宿主在锁外等待授权或预演时，新轮可能已产生模型提案。旧编辑不能裁决新提案。
func (h *handle) rejectEdit(ctx context.Context, c *event.Compaction, reason error) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.available() {
		return ports.ErrClosed
	}
	if h.active != nil || h.s.Turn != "" || h.s.LastSeq != c.Through || h.s.Context.Version != c.Base {
		return ports.ErrSeqConflict
	}
	return h.rejectLocked(ctx, reason)
}

func (h *handle) rejectLocked(ctx context.Context, reason error) error {
	if err := h.recordRejection(ctx, reason); err != nil {
		return err
	}
	return reason
}

// 先固定来源，再在锁外核验读取权。并发更正或取消使旧提案失效。
func (h *handle) commitContext(ctx context.Context, c *event.Compaction, op string, idle bool) (ports.EventSeq, error) {
	var err error
	for _, g := range c.Groups {
		if err = h.authorizeGroup(ctx, g, op); err != nil {
			if !idle && errors.Is(err, ports.ErrDenied) {
				err = errors.Join(ports.ErrContextRejected, err)
			}
			break
		}
		if h.r.cfg.AuthorizeContext != nil {
			if err = h.authorizeGroup(ctx, g, "read"); err != nil {
				break
			}
		}
	}
	// 入口检查后，授权回调可能已等待很久。重新读取来源并核对持久批尾。
	seq, digest, readErr := h.verifiedHistory(ctx)
	if readErr != nil {
		return 0, readErr
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.available() {
		return 0, ports.ErrClosed
	}
	if idle && (h.active != nil || h.s.Turn != "") {
		return 0, ports.ErrBusy
	}
	if h.s.LastSeq != c.Through || seq != c.Through || digest != h.s.HistoryDigest() ||
		c.Base != h.s.Context.Version || h.s.Canceled && h.s.Turn != "" {
		if idle {
			return 0, ports.ErrSeqConflict
		}
		err = ports.ErrSeqConflict
	}
	if err != nil {
		return 0, h.rejectLocked(ctx, err)
	}
	d := event.Data{Edit: c, Digest: event.Digest(c)}
	if err = h.write(ctx, false, event.New("context/compaction-applied", d)); err != nil {
		return 0, err
	}
	return h.s.LastSeq, nil
}
