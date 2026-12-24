// Package projection 从已提交事实重建状态，不执行适配器或策略回调。
package projection

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"hash"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

type Dispatch struct {
	Seq        ports.EventSeq
	Reference  string
	Effect     ports.EffectClass
	comparable bool
}

// TakeoverProof 仅用于条件接管前后两次完整回读。末批相同不足以证明更早的批次未变。
type TakeoverProof struct {
	Tail                     ports.LogTail
	prefix, before, acquired string
}

func (p *TakeoverProof) Confirms(old *TakeoverProof, epoch ports.LeaseEpoch, payloadHash string) bool {
	return p != nil && epoch > old.Tail.Epoch && p.Tail.Epoch == epoch && p.Tail.Seq == old.Tail.Seq+1 &&
		p.before == old.prefix && p.acquired != "" && p.acquired == payloadHash
}

type State struct {
	TaskConfig   *event.TaskConfig
	Auto         *event.AutoPolicy
	ToolVersions map[string]string
	repeat       repeatRun
	history      contextState
	Proposal     ContextProposal
	// 只在从持久记录读取分支首批时暂存父投影，应用后立即释放。
	prefixCheck   func(context.Context) error
	ancestors     []ancestor
	forkParent    *State
	forkBatchHash string
	lastBatchID   ports.BatchID
	lastBatchHash string
	Takeover      *TakeoverProof
	Repairs       map[string]bool
	Continue      bool
	Extension     string
	Claim         *ports.QueuedInput
	Logical       *ports.ModelRequest
	Frozen        event.Data
	Attempts      int
	TurnTokens    int64
	ActiveNS      int64
	Retry         bool
	RetryReason   string // B8 已结清的终因，只在 Retry 时引用。
	Prefix        string
	Frames        int
	Anchor        bool
	Canceled      bool
	Feedback      *ports.Feedback
	ports.ReplayView
	Subject, Binding  string
	Digests           map[ports.CommandID]string
	Turn              ports.CommandID
	Step              int
	StepOpen          bool
	Attempt           ports.AttemptID
	Sent              bool
	Reservation       int64
	Calls             []ports.ToolCall
	SentCalls         map[string]Dispatch
	Outcomes          map[string]ports.Message
	OutcomeCodes      map[string]string
	Declared          map[string]ports.EventSeq
	turnSeq, modelSeq ports.EventSeq
	Approvals         map[string]*ports.Approval
	VerificationCalls map[string]ports.ToolCall
	PendingBudget     ports.AttemptID
	decisions         map[string]string

	envelopeRecorded bool
	inputAccepted    bool
	inputClaimed     bool
	reservedAttempt  ports.AttemptID
	legacyReserve    bool
	reservedCost     int64
	wireDigest       string
	responseStarted  bool
	usageDigest      string
}

func Empty(tenant ports.TenantID, id ports.SessionID) *State {
	return &State{ReplayView: ports.ReplayView{TenantID: tenant, SessionID: id, Status: ports.Ready, Receipts: make(map[ports.CommandID]ports.CommandReceipt)}, Digests: make(map[ports.CommandID]string)}
}

func Load(ctx context.Context, log ports.SessionLog, tenant ports.TenantID, id ports.SessionID) (*State, error) {
	return LoadAuthorized(ctx, log, tenant, id, nil)
}

func (s *State) load(ctx context.Context, log ports.SessionLog, through ports.EventSeq, progress *progressLog) (*State, error) {
	tenant, id := s.TenantID, s.SessionID
	var rd ports.Reader
	var err error
	if p, ok := log.(interface {
		OpenThrough(context.Context, ports.TenantID, ports.SessionID, ports.EventSeq) (ports.Reader, error)
	}); ok && through != 0 {
		rd, err = p.OpenThrough(ctx, tenant, id, through)
	} else {
		rd, err = log.OpenRead(ctx, tenant, id)
	}
	if err != nil {
		return nil, err
	}
	defer rd.Close(context.WithoutCancel(ctx))
	if pin, ok := rd.(ports.VerifiedReader); ok && through != 0 {
		s.prefixCheck = pin.PrefixCheck()
	}
	var prefix hash.Hash
	if _, ok := log.(ports.ConditionalLog); ok && through == 0 {
		prefix = sha256.New()
		s.Takeover = &TakeoverProof{}
	}
	var epoch ports.LeaseEpoch
	ids := make(map[string]bool)
	for {
		batches, err := rd.ReadBatches(ctx, s.LastSeq, 32)
		if err != nil {
			return nil, err
		}
		if len(batches) == 0 {
			break
		}
		for _, batch := range batches {
			if err := ports.ValidateBatch(batch, tenant, id, s.LastSeq, epoch); err != nil {
				return nil, err
			}
			if through != 0 && batch.LastSeq > through {
				return nil, ports.ErrInvalidCursor
			}
			if s.LastSeq == 0 {
				if s.forkParent != nil && batch.BatchHash != s.forkBatchHash {
					return nil, ports.ErrCorrupt
				}
				if len(batch.Events) > 1 && batch.Events[1].Type == "session/forked" && s.forkParent == nil {
					// 先关闭当前快照，再读父会话，不跨会话持有存储锁。
					return s.prepareFork(batch)
				}
			}
			if ids["b"+string(batch.BatchID)] {
				return nil, ports.ErrCorrupt
			}
			ids["b"+string(batch.BatchID)] = true
			epoch = batch.Events[0].LeaseEpoch
			if err := s.checkGroup(batch); err != nil {
				return nil, err
			}
			if !s.validApprovalBatch(batch.Events) {
				return nil, ports.ErrCorrupt
			}
			for _, e := range batch.Events {
				if ids["e"+e.EventID] {
					return nil, ports.ErrCorrupt
				}
				ids["e"+e.EventID] = true
				if e.TenantID != tenant || e.SessionID != id || e.Seq != s.LastSeq+1 || e.FormatVersion != 1 {
					return nil, ports.ErrCorrupt
				}
				entry := ports.SessionEvent{Type: e.Type, Payload: e.Payload}
				if err := s.apply(entry, progress, nil); err != nil {
					if errors.Is(err, ports.ErrCorrupt) {
						return nil, errors.Join(ports.ErrManualRepair, err)
					}
					return nil, err
				}
			}
			// 预留和尝试开始同批，结算和尝试结束同批。允许崩溃时留下开放尝试。
			if s.LastSeq != batch.LastSeq || (s.Reservation > 0) != (s.Attempt != "") || s.usageDigest != "" ||
				(s.Turn != "" && !s.inputAccepted && s.Claim == nil) || (s.Pending != nil) != (s.Status == ports.Paused) {
				return nil, ports.ErrCorrupt
			}
			s.lastBatchID, s.lastBatchHash = batch.BatchID, batch.BatchHash
			if prefix != nil {
				// BatchHash 已验证且长度固定。仅接管单事件批需要保留追加前的摘要。
				if e := batch.Events[0]; len(batch.Events) == 1 && e.Type == "session/lease-acquired" {
					s.Takeover.before, s.Takeover.acquired = string(prefix.Sum(nil)), e.PayloadHash
				} else {
					s.Takeover.before, s.Takeover.acquired = "", ""
				}
				prefix.Write([]byte(batch.BatchHash))
			}
			if through != 0 && through == s.LastSeq {
				return s, nil
			}
		}
	}
	if through != 0 {
		return nil, ports.ErrInvalidCursor
	}
	if s.Subject == "" {
		return nil, ports.ErrCorrupt
	}
	if prefix != nil {
		s.Takeover.prefix = string(prefix.Sum(nil))
		s.Takeover.Tail = ports.LogTail{Seq: s.LastSeq, Epoch: epoch, BatchID: s.lastBatchID, BatchHash: s.lastBatchHash}
	}
	return s, nil
}

func (s *State) openCall(id string) *ports.ToolCall {
	for i := range s.Calls {
		if s.Calls[i].ID == id {
			return &s.Calls[i]
		}
	}
	return nil
}

func (s *State) matchesCall(c *ports.ToolCall) bool {
	if c == nil {
		return false
	}
	want := s.openCall(c.ID)
	return want != nil && event.Digest(want) == event.Digest(c)
}

func (s *State) validOutcome(d event.Data) bool {
	m := d.Message
	if m == nil || m.Role != "tool" || len(m.ToolCalls) > 0 || s.Outcomes == nil || s.Declared[m.ToolCallID] == 0 || s.openCall(m.ToolCallID) == nil || s.Outcomes[m.ToolCallID].Role != "" {
		return false
	}
	sent, dispatched := s.SentCalls[m.ToolCallID]
	if d.Reference != sent.Reference {
		return false
	}
	if d.Status == ports.NeedsVerification {
		return dispatched && sent.Effect != ports.ReadOnly
	}
	// 拒绝、过期和恢复时补齐的未派发结果没有派发引用。
	if !dispatched {
		switch m.Content {
		case "denied", "approval_expired", "approval_rejected", "not_dispatched":
		default:
			return false
		}
	}
	return true
}

// Apply 只由单写者调用。未知事件和非法配对不得静默跳过。
func (s *State) Apply(e ports.SessionEvent) error {
	return s.apply(e, nil, nil)
}

// ApplyLive projects one newly appended event and optionally returns its
// lifecycle boundary. Reading history only reconstructs the sequence anchors.
func (s *State) ApplyLive(e ports.SessionEvent, hook *ports.HookEvent) error {
	return s.apply(e, nil, hook)
}

func (s *State) apply(e ports.SessionEvent, progress *progressLog, hook *ports.HookEvent) error {
	var d event.Data
	if json.Unmarshal(e.Payload, &d) != nil || (s.LastSeq == 0 && e.Type != "session/created") {
		return ports.ErrCorrupt
	}
	recovering := d.RecoveryToken != ""
	if recovering {
		if s.Repairs == nil {
			s.Repairs = make(map[string]bool)
		}
		if s.Repairs[d.RecoveryToken] || len(d.RecoveryToken) != 64 {
			return ports.ErrCorrupt
		}
		s.Repairs[d.RecoveryToken] = true
		// 修复标识不参与 usage 与 settlement 的内容比较。
		d.RecoveryToken = ""
	}
	if d.Elapsed > s.ActiveNS {
		s.ActiveNS = d.Elapsed
	}
	seq := s.LastSeq + 1
	if progress != nil && seq > progress.after {
		progress.record(s, seq, e.Type, d)
	}
	if err := s.taskEvent(e.Type, d); err != nil {
		return err
	}
	switch e.Type {
	case "task/configured", "goal/configured", "task/checked":
		// Applied by taskEvent alongside the corresponding turn facts.
	case "session/created":
		if s.LastSeq != 0 || d.Subject == "" || d.Binding == "" || d.TextKeep < 0 || d.TextKeep > 1024 {
			return ports.ErrCorrupt
		}
		if p := d.Auto; p != nil && (p.Version != event.CompactPolicy || p.Keep < 1 || p.Keep > 1024 || p.Target <= 0 || p.Target > 1<<30) {
			return ports.ErrCorrupt
		}
		s.Auto = d.Auto
		s.history.TextKeep = d.TextKeep
		s.Subject, s.Binding = d.Subject, d.Binding
		s.Extension = d.Extension
	case "session/forked":
		if err := s.applyFork(d); err != nil {
			return err
		}
	case "command/accepted":
		if d.Command == "" || d.Digest == "" || s.Digests[d.Command] != "" {
			return ports.ErrCorrupt
		}
		if d.Input != nil {
			if event.Digest([]any{"inject", *d.Input}) != d.Digest ||
				d.Input.Summarizable && (s.TextKeep() == 0 || d.Input.Mode == ports.Steering) {
				return ports.ErrCorrupt
			}
			s.Inbox = append(s.Inbox, ports.QueuedInput{ID: d.Command, Entry: *d.Input})
		}
		if d.Reason == "cancel" {
			s.Canceled = true
		}
		s.Digests[d.Command] = d.Digest
		s.Receipts[d.Command] = ports.CommandReceipt{ID: d.Command, Ack: "accepted", Seq: seq, Status: ports.Running}
	case "command/executed":
		if s.Receipts[d.Command].Ack != "accepted" {
			return ports.ErrCorrupt
		}
		receipt := ports.CommandReceipt{ID: d.Command, Ack: "executed", Seq: seq, Status: d.Status, Output: d.Result}
		if v := d.Verification; v != nil {
			receipt.Evidence, receipt.VerifiedBy, receipt.Conclusion = v.Evidence, v.Subject, v.Conclusion
		}
		if d.Code == budgetReviewCode {
			v := s.BudgetReviews[d.Attempt]
			receipt.Evidence, receipt.VerifiedBy, receipt.Conclusion = v.Evidence, v.Subject, v.Conclusion
		}
		s.Receipts[d.Command] = receipt
	case "turn/started":
		if s.Turn != "" || s.Status == ports.NeedsVerification || s.Receipts[d.Command].Ack != "accepted" {
			return ports.ErrCorrupt
		}
		s.turnSeq, s.modelSeq = seq, 0
		s.Turn, s.Status, s.Step = d.Command, ports.Running, 0
		s.repeat = repeatRun{}
		s.Correction = nil
		s.history.turnStart, s.history.material, s.history.answered = len(s.Messages), false, false
		s.inputAccepted, s.inputClaimed, s.Continue = false, false, false
		if s.Task == nil || s.Task.ID == d.Command {
			s.ActiveNS, s.TurnTokens = 0, 0
		}
		s.Canceled = false
	case "inbox/spliced":
		if d.Result != "" {
			if err := s.splice(d, seq); err != nil {
				return err
			}
			break
		}
		if s.Turn == "" || d.Command != s.Turn || s.inputClaimed {
			return ports.ErrCorrupt
		}
		s.inputClaimed = true
	case "step/started":
		if s.Turn == "" || !s.inputAccepted || s.StepOpen || d.Step != s.Step+1 {
			return ports.ErrCorrupt
		}
		s.modelSeq = 0
		s.Step, s.StepOpen, s.Continue = d.Step, true, false
		if s.Correction != nil {
			s.Correction.Steps = d.Step
		}
		s.Proposal = ContextProposal{}
		s.envelopeRecorded = false
		s.Attempts, s.Prefix, s.Frames, s.Anchor, s.Retry, s.Logical, s.Feedback = 0, "", 0, false, false, nil, nil
	case "step/ended":
		if !s.StepOpen || d.Step != s.Step || len(s.Calls) > 0 || s.Attempt != "" || s.Reservation != 0 {
			return ports.ErrCorrupt
		}
		if d.Code == event.CorrectionCode {
			s.repeat = repeatRun{}
			s.Correction = &ports.ToolCorrection{DiscardedStep: s.Step, Steps: s.Step}
			s.Continue = true
		}
		s.StepOpen = false
		s.Proposal.Through = seq
		s.Retry = false
	case "turn/ended":
		if s.Turn == "" || s.StepOpen || s.Pending != nil {
			return ports.ErrCorrupt
		}
		if d.Status == ports.Completed && (s.TextKeep() > 0 || s.Auto != nil) {
			s.closeTextTurn(seq)
		}
		s.Turn, s.Status = "", d.Status
		s.Proposal = ContextProposal{}
	case "system/message-set", "user/message-accepted", "assistant/message-committed":
		if d.Message == nil || len(s.Calls) != 0 {
			return ports.ErrCorrupt
		}
		switch e.Type {
		case "system/message-set":
			if d.Message.Role != "system" || len(s.Messages) != 0 || s.Turn != "" || d.Message.ToolCallID != "" || len(d.Message.ToolCalls) > 0 {
				return ports.ErrCorrupt
			}
		case "user/message-accepted":
			s.repeat = repeatRun{}
			if s.Claim != nil {
				if d.ClaimSeq != s.Claim.ClaimSeq || d.Command != s.Claim.ID || d.Message.Role != "user" || d.Message.Content != s.Claim.Entry.Text || len(d.Message.ToolCalls) > 0 || d.Message.ToolCallID != "" {
					return ports.ErrCorrupt
				}
				s.history.material = s.Claim.Entry.Summarizable
				s.Claim = nil
				s.inputAccepted = true
				break
			}
			digest := event.Digest([]any{"inject", ports.InboxEntry{Text: d.Message.Content}})
			if !s.inputClaimed || s.inputAccepted || s.Turn == "" || d.Command != s.Turn || digest != s.Digests[s.Turn] ||
				d.Message.Role != "user" || d.Message.ToolCallID != "" || len(d.Message.ToolCalls) > 0 {
				return ports.ErrCorrupt
			}
			s.inputAccepted = true
		case "assistant/message-committed":
			if d.Message.Role != "assistant" || !s.StepOpen || s.Attempt != "" || s.Reservation != 0 {
				return ports.ErrCorrupt
			}
			seen := make(map[string]bool)
			for _, c := range d.Message.ToolCalls {
				if c.ID == "" || c.Name == "" || seen[c.ID] {
					return ports.ErrCorrupt
				}
				seen[c.ID] = true
			}
			s.Anchor = true
			s.history.answered = true
			s.Calls = d.Message.ToolCalls
			s.SentCalls = make(map[string]Dispatch)
			s.Outcomes = make(map[string]ports.Message)
			s.OutcomeCodes = make(map[string]string)
			s.Declared = make(map[string]ports.EventSeq)
			s.decisions = make(map[string]string)
		}
		s.addMessage(*d.Message, seq)
	case "assistant/frame-committed":
		if !s.StepOpen || s.Anchor || d.Attempt != s.Frozen.Attempt || s.Frames > 1<<20 || len(s.Prefix)+len(d.Result) > 8<<20 {
			return ports.ErrCorrupt
		}
		s.Prefix += d.Result
		s.Frames++
	case "assistant/message-interrupted":
		if s.Anchor || !s.StepOpen || d.Attempt != s.Frozen.Attempt || s.Prefix != d.Result {
			return ports.ErrCorrupt
		}
		s.Anchor = true
		// 已展示的帧仍可续读，纠正请求及工具历史不继承残片。
		if s.Prefix != "" && d.Code != event.CorrectionCode {
			s.addMessage(ports.Message{Role: "assistant", Content: s.Prefix}, seq)
		}
	case "developer/message-added":
		if d.Feedback == nil || !s.StepOpen || s.Feedback != nil {
			return ports.ErrCorrupt
		}
		s.Feedback = d.Feedback
	case "context/compaction-applied":
		if event.Digest(d.Edit) != d.Digest || s.applyChange(d.Edit, seq) != nil {
			return ports.ErrCorrupt
		}
		if meter := d.Edit.Groups[0].Meter; meter != nil && d.Edit.Reverts == 0 {
			if s.Context.SummaryMeters == nil {
				s.Context.SummaryMeters = make(map[string]ports.SummaryMeter)
			}
			s.Context.SummaryMeters[meter.ID] = *meter
		}
		s.Proposal.Resolved = s.Turn != ""
	case event.ProposalRejected:
		s.Proposal.rejected = true
	case "request/envelope-recorded":
		if !s.StepOpen || s.envelopeRecorded || d.Logical == nil || event.Digest(d.Logical) != d.Digest ||
			!s.validView(d) {
			return ports.ErrCorrupt
		}
		if d.View != nil {
			if d.View.Version != s.Context.Version || d.View.History != s.HistoryDigest() ||
				!event.ValidWindow(d.View.Window, "primary", *d.Logical, nil) {
				return ports.ErrCorrupt
			}
			s.Context.Evidence = &d.View.Window
		} else if s.Context.Version != 0 || s.history.evidence != nil {
			return ports.ErrCorrupt
		}
		s.history.evidence = d.View
		correcting := s.Correction != nil && s.Correction.DiscardedStep+1 == s.Step
		if correcting != (s.Feedback != nil && s.Feedback.CorrectTruncated) || !s.RecoveringWindow() && !s.repeat.matches(s.Feedback) ||
			event.Digest(s.Feedback) != event.Digest(d.Logical.Feedback) {
			return ports.ErrCorrupt
		}
		s.envelopeRecorded = true
		s.Logical = d.Logical
		s.ToolVersions = d.ToolVersions
	case "request/attempt-started":
		if (d.Window == nil) != (s.history.evidence == nil) {
			return ports.ErrCorrupt
		}
		input := int64(len(d.Wire))
		if d.Window != nil {
			if s.Logical == nil || !event.ValidWindow(*d.Window, d.Route, *s.Logical, d.Wire) {
				return ports.ErrCorrupt
			}
			if d.Window.Method == ports.TokensExact {
				input = int64(d.Window.InputTokens)
			}
			if s.Reservation != input+int64(d.Window.OutputTokens) ||
				d.Route == "primary" && *d.Window != s.history.evidence.Window {
				return ports.ErrCorrupt
			}
		}
		if d.Price != nil {
			if s.Logical == nil {
				return ports.ErrCorrupt
			}
			tokens, cost, ok := event.Totals(input, int64(s.Logical.MaxTokens), *d.Price)
			if !ok || s.Reservation != tokens || cost != s.reservedCost {
				return ports.ErrCorrupt
			}
		}
		if s.Attempt != "" || d.Attempt == "" || d.Attempt != s.reservedAttempt || !json.Valid(d.Wire) || event.Hash(d.Wire) != d.Digest {
			return ports.ErrCorrupt
		}
		s.modelSeq = 0
		s.Attempt, s.Sent = d.Attempt, false
		s.wireDigest = d.Digest
		s.Attempts++
		s.Frozen = d
		s.Retry = false
	case "request/dispatched":
		if s.Sent || s.Attempt == "" || d.Attempt != s.Attempt || d.Digest != s.wireDigest {
			return ports.ErrCorrupt
		}
		s.modelSeq = seq
		s.Sent = true
		s.repeat.notice.Threshold = 0
	case "request/response-started":
		if !s.Sent || d.Attempt != s.Attempt || s.responseStarted {
			return ports.ErrCorrupt
		}
		s.responseStarted = true
	case "request/failed":
		if !s.validFailure(d, recovering) {
			return ports.ErrCorrupt
		}
	case "request/usage-recorded":
		if s.Attempt == "" || d.Attempt != s.Attempt || s.usageDigest != "" || d.Tokens < 0 || (!s.Sent && d.Tokens != 0) {
			return ports.ErrCorrupt
		}
		s.usageDigest = event.Digest(d)
	case "request/attempt-ended":
		if s.Attempt == "" || s.Attempt != d.Attempt || s.Reservation != 0 || (d.Result != "" && !s.responseStarted) {
			return ports.ErrCorrupt
		}
		s.Retry, s.RetryReason = d.Retry, d.Reason
		s.Attempt, s.Sent = "", false
		s.wireDigest, s.responseStarted = "", false
	case "budget/reserved":
		if !s.StepOpen || !s.envelopeRecorded || s.Attempt != "" || s.Reservation != 0 || d.Tokens <= 0 || d.Attempt == "" || d.Cost < 0 || d.Cost > event.LedgerLimit || d.Tokens > event.LedgerLimit {
			return ports.ErrCorrupt
		}
		s.Reservation, s.reservedCost = d.Tokens, d.Cost
		s.legacyReserve = d.Code == ""
		s.reservedAttempt = d.Attempt
	case "budget/settled", "budget/reconciliation-required":
		if s.Reservation <= 0 || s.Attempt == "" || d.Attempt != s.Attempt || d.Attempt != s.reservedAttempt ||
			event.Digest(d) != s.usageDigest {
			return ports.ErrCorrupt
		}
		if e.Type == "budget/reconciliation-required" {
			if !s.requireBudgetReview(d) {
				return ports.ErrCorrupt
			}
			if d.Variance.Booked {
				break
			}
		} else {
			if !s.canBook(d.Tokens, d.Cost) {
				return ports.ErrCorrupt
			}
			s.CostMicros += d.Cost
			s.TurnTokens += d.Tokens
			if d.Estimated {
				s.EstimatedAttempts++
			}
			s.ChargedTokens += d.Tokens
		}
		s.Reservation, s.reservedCost = 0, 0
		s.reservedAttempt, s.usageDigest = "", ""
	case "budget/reconciled":
		if d.Review == nil || d.Attempt == "" || d.Attempt != s.PendingBudget {
			return ports.ErrCorrupt
		}
		s.BudgetReviews[d.Attempt] = *d.Review
		if d.Review.Result == "reconciled" {
			s.PendingBudget = ""
			if len(s.Unverified) == 0 {
				s.Status = ports.Interrupted
			}
		}
	case "approval/requested":
		if !s.requestApproval(d) {
			return ports.ErrCorrupt
		}
	case "turn/paused", "turn/resumed":
		if e.Type == "turn/paused" {
			if s.Pending == nil || s.Status != ports.Running || s.Pending.Reference != d.Reference || !s.allRequested() {
				return ports.ErrCorrupt
			}
			s.Status = ports.Paused
		} else {
			if s.Status != ports.Paused || s.Pending == nil || !s.Pending.Resolved() || d.Command != s.Turn {
				return ports.ErrCorrupt
			}
			s.Pending = nil
			s.Status = ports.Running
		}
		receipt := s.Receipts[s.Turn]
		receipt.Status, receipt.Seq = s.Status, seq
		s.Receipts[s.Turn] = receipt
	case "approval/resolved":
		if !s.resolveApproval(d) {
			return ports.ErrCorrupt
		}
	case "tool/call-declared":
		if !s.matchesCall(d.Call) || s.Declared[d.Call.ID] != 0 {
			return ports.ErrCorrupt
		}
		s.Declared[d.Call.ID] = seq
	case "tool/dispatch-recorded":
		if !s.matchesCall(d.Call) || !s.canDispatch(d.Call.ID) || s.SentCalls == nil || s.SentCalls[d.Call.ID].Reference != "" || s.Outcomes[d.Call.ID].Role != "" || s.Pending != nil ||
			d.Reference == "" ||
			(d.Effect != ports.ReadOnly && d.Effect != ports.Idempotent && d.Effect != ports.NonIdempotent) {
			return ports.ErrCorrupt
		}
		for _, other := range s.SentCalls {
			if other.Reference == d.Reference {
				return ports.ErrCorrupt
			}
		}
		s.SentCalls[d.Call.ID] = Dispatch{Seq: seq, Reference: d.Reference, Effect: d.Effect}
	case "tool/outcome-recorded":
		if !s.validOutcome(d) || !s.recordResult(d) {
			return ports.ErrCorrupt
		}
		s.Outcomes[d.Message.ToolCallID] = *d.Message
		s.OutcomeCodes[d.Message.ToolCallID] = d.Code
		if d.Comparable {
			id := d.Message.ToolCallID
			sent := s.SentCalls[id]
			decision := s.decisions[id]
			if sent.Effect != ports.ReadOnly || decision != "allowed" && decision != "approved" || d.Status != "" || d.Code != "" || recovering {
				return ports.ErrCorrupt
			}
			sent.comparable = true
			s.SentCalls[id] = sent
		}
		if d.Status == ports.NeedsVerification {
			s.trackUnknown(d)
		}
	case "tool/result-committed":
		if d.Message == nil || len(s.Calls) == 0 || s.Calls[0].ID != d.Message.ToolCallID || d.Message.Role != "tool" ||
			event.Digest(s.Outcomes[d.Message.ToolCallID]) != event.Digest(d.Message) {
			return ports.ErrCorrupt
		}
		s.addMessage(*d.Message, seq)
		s.recordProposal(s.Calls[0])
		s.observeResult(s.Calls[0], d)
		s.Calls = s.Calls[1:]
	case "policy/decision-recorded":
		if d.Result == "context_rejected" && s.Turn != "" {
			s.Proposal.Resolved = true
		}
		if d.Result == "resume_next_step" {
			s.Continue = true
		}
		if !s.recordDecision(d) {
			return ports.ErrCorrupt
		}
	case "session/lease-acquired", "session/lease-released",

		"recovery/tool-result-synthesized", "recovery/turn-closed":
		// 这些证据不改变模型历史。
	default:
		return ports.ErrUnknownEvent
	}
	s.LastSeq = seq
	if hook != nil {
		*hook = s.committedHook(e.Type, d)
	}
	return nil
}
