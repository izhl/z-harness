// Package agent 管理会话写租约和单轮执行循环。
package agent

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/model/native"
	"github.com/izhl/z-harness/internal/model/offline"
	"github.com/izhl/z-harness/internal/projection"
	"github.com/izhl/z-harness/internal/sandbox"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
	"github.com/izhl/z-harness/internal/tools"
)

const ttl = 30 * time.Second
const defaultTokenBudget = 1 << 20

type runtime struct {
	hooks loopHooks
	// 显式额度必须可证明，默认兼容阈值仅是本地资源保护。
	hardBudget        bool
	versions          map[string]string
	extension, legacy string
	cfg               api.Options
	binding           string
	registry          *tools.Registry
	cleanup           func()
	mu                sync.Mutex
	handles           map[*handle]bool
	timers            map[string]ports.Timer
	timerWG           sync.WaitGroup
	controlLocks      [32]sync.Mutex
	closing           chan struct{}
	closed            chan struct{}
	closeErr          error
}

func New(o api.Options) (api.Runtime, error) {
	if !validText(o.Subject, 256) || o.TenantID == "" || !utf8.ValidString(o.Profile) || len(o.SystemPrompt) > 1<<20 || !utf8.ValidString(o.SystemPrompt) {
		return nil, ports.ErrConfig
	}
	if o.Task.ID != "" {
		if !validText(o.Task.ID, 256) || o.Task.Check == nil && (o.Model != nil || o.HTTP != nil || o.Offline) || o.FilterInput != nil || o.MaxAttempts > 1 || o.MaxAttempts < 0 {
			return nil, ports.ErrConfig
		}
		o.MaxAttempts = 1
	} else if o.Task.Check != nil || o.Task.Goal != (ports.GoalLimits{}) {
		return nil, ports.ErrConfig
	}
	legacy := o
	hardBudget := o.TokenBudget != 0 || o.MaxTurnTokens != 0 || o.MaxCostMicros != 0
	if legacy.MaxSteps == 0 {
		legacy.MaxSteps = 8
	}
	if legacy.ApprovalTTL == 0 {
		legacy.ApprovalTTL = 10 * time.Minute
	}
	if o.MaxSteps == 0 {
		o.MaxSteps = 25
	}
	if o.MaxTokens == 0 {
		o.MaxTokens = 1024
	}
	if o.TokenBudget == 0 {
		o.TokenBudget = defaultTokenBudget
	}
	if o.Parallelism == 0 {
		o.Parallelism = 10
	}
	if o.ApprovalTTL == 0 {
		o.ApprovalTTL = 24 * time.Hour
	}
	if o.MaxSteps < 1 || o.MaxSteps > 1024 || o.MaxTokens < 1 || o.MaxTokens > 1<<24 || o.TokenBudget < 1 || o.Parallelism < 1 || o.Parallelism > 64 || o.ApprovalTTL < 0 {
		return nil, ports.ErrConfig
	}
	if o.Log == nil {
		store, err := jsonl.New(o.DataDir, o.KeyDir)
		if err != nil {
			return nil, errors.Join(ports.ErrConfig, err)
		}
		o.Log = store
	} else if o.DataDir != "" || o.KeyDir != "" {
		return nil, ports.ErrConfig
	}
	if (o.Offline && (o.Model != nil || o.HTTP != nil)) || (o.HTTP != nil && o.Model != nil) {
		return nil, ports.ErrConfig
	}
	legacy.MaxTokens, legacy.TokenBudget = o.MaxTokens, o.TokenBudget
	if o.Context.ExcerptBytes < 0 || o.Context.ExcerptBytes > 1<<20 || o.Context.KeepRecent < 0 || o.Context.KeepRecent > 1024 ||
		o.Context.TextSummaries && o.AuthorizeContext == nil {
		return nil, ports.ErrConfig
	}
	if o.Context.Tools {
		if o.AuthorizeContext == nil || o.Policy == nil {
			return nil, ports.ErrConfig
		}
		o.Tools = append(o.Tools[:len(o.Tools):len(o.Tools)], contextTools()...)
	}
	if err := configure(&o); err != nil {
		return nil, err
	}
	if o.Task.Goal != (ports.GoalLimits{}) {
		cfg := event.TaskConfig{Goal: o.Task.Goal, Steps: o.MaxSteps, Duration: int64(o.MaxTurnDuration)}
		if !cfg.ValidGoal() {
			return nil, ports.ErrConfig
		}
	} else if o.Task.PauseAfterRound {
		return nil, ports.ErrConfig
	}
	bound, err := sandbox.Bind(o.Tools, o.Isolated, o.Sandbox)
	if err != nil {
		return nil, err
	}
	registry, err := tools.New(bound, o.Policy)
	if err != nil {
		return nil, err
	}
	r := &runtime{hardBudget: hardBudget, registry: registry, handles: make(map[*handle]bool), closing: make(chan struct{}), closed: make(chan struct{})}
	if err := r.hooks.configure(o.Hooks); err != nil {
		return nil, err
	}
	r.timers = make(map[string]ports.Timer)
	if o.Offline {
		o.Model = offline.Echo{}
	}
	if o.HTTP != nil {
		client, err := native.New(*o.HTTP)
		if err != nil {
			return nil, err
		}
		client.DetectIncomplete = o.CorrectTruncated
		client.DetectOverflow = o.Context.AutoCompactTokens != 0
		o.Model = client
		r.cleanup = client.CloseIdleConnections
	}
	// 绑定所有可序列化配置。宿主负责用 Profile 和工具版本标记回调语义变更。
	r.binding, r.legacy, r.extension = binding(o), binding(legacy), extension(o)
	// 数值刚好等于默认值时也区分显式硬预算，防止重启省略配置而降级为估算。
	if hardBudget && o.TokenBudget == defaultTokenBudget && o.MaxTurnTokens == defaultTokenBudget && o.MaxCostMicros == 0 {
		r.extension = hardExtension(r.extension)
	}
	if r.binding == "" {
		return nil, ports.ErrConfig
	}
	r.versions = map[string]string{}
	for _, t := range o.Tools {
		r.versions[t.Definition.Name] = t.Version
	}
	o.Tools = nil
	o.HTTP = nil
	o.Hooks = nil
	r.cfg = o
	r.hooks.start()
	return r, nil
}

func validText(s string, max int) bool {
	return len(s) <= max && utf8.ValidString(s) && strings.TrimSpace(s) != ""
}

func (r *runtime) check(t ports.TenantID) error {
	if t != r.cfg.TenantID {
		return ports.ErrTenantMismatch
	}
	select {
	case <-r.closing:
		return ports.ErrClosed
	default:
		return nil
	}
}

func (r *runtime) read(ctx context.Context, t ports.TenantID, id ports.SessionID) (*projection.State, error) {
	return r.readFrom(ctx, r.cfg.Log, t, id)
}

func (r *runtime) readFrom(ctx context.Context, log ports.SessionLog, t ports.TenantID, id ports.SessionID) (*projection.State, error) {
	if err := r.check(t); err != nil {
		return nil, err
	}
	s, err := projection.LoadAuthorized(ctx, log, t, id, r.cfg.AuthorizeForkSource)
	if err != nil {
		return nil, err
	}
	return r.authorized(ctx, log, s, false)
}

func (r *runtime) authorized(ctx context.Context, log ports.SessionLog, s *projection.State, historical bool) (*projection.State, error) {
	if !r.matchesTask(s) {
		return nil, ports.ErrBinding
	}
	if s.Subject != r.cfg.Subject || (s.TextKeep() != 0 || s.Auto != nil && s.Auto.Controlled) && r.cfg.AuthorizeContext == nil {
		return nil, ports.ErrDenied
	}
	accesses := r.readAccesses(s, historical)
	if err := r.checkReads(ctx, s, accesses); err != nil {
		return nil, err
	}
	// 根范围检查可能等待，返回回放视图前确认祖先仍可读取。
	if s.Fork != nil && len(accesses) > 0 && !s.VerifyAncestors(ctx) {
		if err := s.ConfirmPrefix(ctx, log, r.cfg.AuthorizeForkSource); err != nil {
			return nil, errors.Join(projection.ErrForkUnavailable, err)
		}
	}
	return s, nil
}

func (r *runtime) Replay(ctx context.Context, t ports.TenantID, id ports.SessionID) (ports.ReplayView, error) {
	s, err := r.read(ctx, t, id)
	if err != nil {
		return ports.ReplayView{}, err
	}
	if s.Context.Version != 0 || s.Context.Evidence != nil || r.cfg.Context != (ports.ContextOptions{}) || r.cfg.AuthorizeContext != nil {
		s.ReplayContext()
	}
	return s.ReplayView, nil
}

func (r *runtime) Create(ctx context.Context, o ports.CreateOptions) (api.AgentHandle, error) {
	h, err := r.open(ctx, o.TenantID, o.SessionID, true, false)
	if err != nil {
		return nil, err
	}
	return h, nil
}

func (r *runtime) Resume(ctx context.Context, t ports.TenantID, id ports.SessionID) (api.AgentHandle, error) {
	h, err := r.open(ctx, t, id, false, false)
	if err != nil {
		return nil, err
	}
	if h.closed() {
		h, err = r.open(ctx, t, id, false, false)
		if err != nil {
			return nil, err
		}
	}
	h.mu.Lock()
	resolved := h.s.Pending != nil && h.s.Pending.Resolved()
	h.mu.Unlock()
	if resolved {
		if err := h.resumeApproval(ctx); err != nil {
			h.Dispose(context.Background())
			return nil, err
		}
	}
	if !resolved {
		if err := h.resumeWork(ctx); err != nil {
			h.Dispose(context.Background())
			return nil, err
		}
	}
	return h, nil
}

func (r *runtime) open(ctx context.Context, t ports.TenantID, id ports.SessionID, create, control bool) (*handle, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.check(t); err != nil {
		return nil, err
	}
	if r.cfg.Model == nil {
		return nil, ports.ErrSessionReadOnly
	}
	var w ports.WriteHandle
	var err error
	var before *projection.TakeoverProof
	var acquiredHash string
	log := r.cfg.Log
	owner := rand.Text()
	acquired := event.New("session/lease-acquired", event.Data{Subject: r.cfg.Subject})
	if create {
		initial := []ports.SessionEvent{event.New("session/created", event.Data{Subject: r.cfg.Subject, Binding: r.binding, Extension: r.extension, TextKeep: r.textKeep(), Auto: r.autoPolicy()})}
		if policy := r.taskConfig(); policy != nil {
			kind := "task/configured"
			if policy.ValidGoal() {
				kind = "goal/configured"
			}
			initial = append(initial, event.New(kind, event.Data{Task: policy}))
		}
		initial = append(initial, acquired)
		if r.cfg.SystemPrompt != "" {
			initial = append(initial, event.New("system/message-set", event.Data{Message: &ports.Message{Role: "system", Content: r.cfg.SystemPrompt}}))
		}
		w, err = r.cfg.Log.Create(ctx, ports.SessionHeader{TenantID: t, SessionID: id, Owner: owner, TTL: ttl, Events: initial})
	} else {
		// 在允许写模式修复撕裂尾部之前，先验证已有日志、归属和配置。
		s, e := r.read(ctx, t, id)
		if e != nil {
			return nil, e
		}
		if !r.compatible(s) {
			return nil, ports.ErrBinding
		}
		if !control && s.Pending != nil && !s.Pending.Resolved() && r.now().Before(s.Pending.Deadline) {
			r.watchLocked(s)
			return nil, ports.ErrApprovalRequired
		}
		if store, ok := log.(*jsonl.Store); ok {
			w, log, err = store.AcquireForResume(ctx, t, id, owner, ttl)
		} else if store, ok := log.(ports.ConditionalLog); ok {
			before = s.Takeover
			if before == nil {
				return nil, ports.ErrCorrupt
			}
			acquiredHash, err = ports.PayloadDigest(acquired.Payload)
			if err != nil {
				return nil, err
			}
			header := ports.SessionHeader{TenantID: t, SessionID: id, Owner: owner, TTL: ttl, Events: []ports.SessionEvent{acquired}}
			w, err = store.AcquireAt(ctx, header, before.Tail)
		} else {
			w, err = log.AcquireWrite(ctx, t, id, owner, ttl)
		}
	}
	if err != nil {
		return nil, err
	}
	if w == nil {
		return nil, ports.ErrCorrupt
	}
	ok := false
	defer func() {
		if !ok {
			w.Close(context.WithoutCancel(ctx))
		}
	}()
	s, err := r.readFrom(ctx, log, t, id)
	if err != nil {
		return nil, err
	}
	if before != nil && !s.Takeover.Confirms(before, w.Epoch(), acquiredHash) {
		return nil, ports.ErrCorrupt
	}
	if s.LastSeq != w.LastSeq() || !r.compatible(s) {
		return nil, ports.ErrBinding
	}
	h := &handle{r: r, w: w, s: s, changed: make(chan struct{}), done: make(chan struct{})}
	if !create {
		if before == nil {
			if err = h.write(ctx, false, acquired); err != nil {
				return nil, err
			}
		} else if observer := r.cfg.Observer; observer != nil {
			notify(observer, ports.Observation{TenantID: t, SessionID: id, Seq: s.LastSeq, Type: acquired.Type, Tokens: s.ChargedTokens, Duration: time.Duration(s.ActiveNS)})
		}
		if !control {
			if err = h.recoverTurn(ctx); err != nil {
				if errors.Is(err, ports.ErrApprovalRequired) || ctx.Err() != nil {
					return nil, err
				}
				return nil, errors.Join(ports.ErrManualRepair, err)
			}
		}
	}
	r.handles[h] = true
	ok = true
	go h.maintain()
	return h, nil
}

func (r *runtime) Close(ctx context.Context) error {
	r.mu.Lock()
	select {
	case <-r.closing:
	default:
		close(r.closing)
		r.stopTimersLocked()
		pending := make([]*handle, 0, len(r.handles))
		for h := range r.handles {
			pending = append(pending, h)
		}
		go func() {
			for _, h := range pending {
				h.stop()
			}
			r.timerWG.Wait()
			for _, h := range pending {
				r.closeErr = errors.Join(r.closeErr, h.Dispose(context.Background()))
			}
			if r.cleanup != nil {
				r.cleanup()
			}
			r.hooks.close()
			close(r.closed)
		}()
	}
	r.mu.Unlock()
	select {
	case <-r.closed:
		return r.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
