package tools

import (
	"bytes"
	"context"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

// Execute 再次检查权限和审批。同步等待函数退出，避免超时后仍有后台副作用。
func (r *Registry) Execute(ctx context.Context, tenant ports.TenantID, session ports.SessionID, call ports.ToolCall, approved bool) (content string, err error) {
	return r.ExecuteWithKey(ctx, tenant, session, call, approved, "", nil, nil)
}

// Invocation distinguishes failure before entry, panic during execution
// and actual return, including a return rejected by the output filter.
type Invocation struct {
	Entered  bool
	OnReturn func()
}

// ExecuteWithKey 只接受 Driver 已持久记录的派发键。
func (r *Registry) ExecuteWithKey(ctx context.Context, tenant ports.TenantID, session ports.SessionID, call ports.ToolCall, approved bool, key string, guard func(context.Context) error, invocation *Invocation) (content string, err error) {
	e, ok := r.byName[call.Name]
	if !ok {
		return "", ports.ErrUnknownTool
	}
	if len(call.Arguments) > maxArgumentBytes {
		return "", ports.ErrInvalidArguments
	}
	// 校验、授权和执行必须基于同一份快照，共享一个超时上限。
	call.Arguments = bytes.Clone(call.Arguments)
	ctx, cancel := context.WithTimeout(ctx, e.spec.Timeout)
	defer cancel()
	s, err := r.Check(ctx, tenant, session, call)
	if err != nil {
		return "", err
	}
	if s.RequiresApproval && !approved {
		return "", ports.ErrApprovalRequired
	}
	defer func() {
		if recover() != nil {
			content, err = "", ports.ErrToolFailed
		}
	}()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// 策略回调和派发意图落盘期间也可能发生来源撤权。
	if guard != nil && guard(ctx) != nil {
		return "", ports.ErrDenied
	}
	if s.Idempotency != ports.Manual && key == "" {
		return "", ports.ErrDenied
	}
	// The guard can block. Check again at entry even without an observer.
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if invocation != nil {
		invocation.Entered = true
	}
	if s.Idempotency != ports.Manual {
		content, err = s.ExecuteWithKey(ctx, key, bytes.Clone(call.Arguments))
	} else {
		content, err = s.Execute(ctx, bytes.Clone(call.Arguments))
	}
	if invocation != nil && invocation.OnReturn != nil {
		invocation.OnReturn()
	}
	if err := checkOutput(ctx, content, err); err != nil {
		return "", err
	}
	if s.FilterOutput != nil {
		content, err = s.FilterOutput(ctx, tenant, session, call, content)
		if err := checkOutput(ctx, content, err); err != nil {
			return "", err
		}
	}
	return content, nil
}

func checkOutput(ctx context.Context, content string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return ports.ErrToolFailed
	}
	if len(content) > maxOutputBytes {
		return ports.ErrOutputLimit
	}
	if !utf8.ValidString(content) {
		return ports.ErrToolFailed
	}
	return nil
}
