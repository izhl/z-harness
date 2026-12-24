package agent

import (
	"context"
	"errors"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/model/native"
)

// run 是模型和工具的唯一调度入口。暂停后由下一位合法写者继续。
func (h *handle) run(ctx context.Context, approvalDeadline time.Time) (err error) {
	var resumed ports.AttemptID
	var basis string
	if h.s.Retry {
		resumed = h.s.Frozen.Attempt
	}
	defer func() {
		if recover() != nil {
			err = ports.ErrInterrupted
		}
		if err == nil {
			return
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.closed() || h.s.Turn == "" {
			return
		}
		status := ports.Failed
		if h.s.Canceled || errors.Is(ctx.Err(), context.Canceled) {
			status, err = ports.Canceled, context.Canceled
		} else if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = ports.ErrLimit
			if h.s.Task != nil && h.s.Attempt == "" && h.declined == nil {
				err = errors.Join(err, taskFailure("deadline"))
			}
		}
		h.failure = classify(err)
		h.noteRetryStop(basis)
		// 接管 B8 时在真正发起下一次预留前只重测一次。拒绝闭合原轮，
		// 返回可用句柄。后续已派发的新尝试仍按正常错误路径处理。
		if resumed != "" && h.s.Retry && h.s.Frozen.Attempt == resumed && h.declined != nil && h.declined.Reason == h.failure {
			err = h.closeTurn(context.WithoutCancel(ctx), ports.Interrupted, true)
			return
		}
		if closeErr := h.closeTurn(context.WithoutCancel(ctx), status, false); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	if !approvalDeadline.IsZero() {
		if err = h.executeCalls(ctx, approvalDeadline); err != nil {
			return err
		}
	}
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = h.checkForkRead(ctx); err != nil {
			return err
		}
		if !h.s.Retry {
			if h.s.Task != nil && h.s.Task.Steps > 0 {
				if h.taskExpired() {
					return taskFailure("deadline")
				}
				if a := h.assess(ctx); a.Blocked != "" {
					return taskFailure(a.Blocked)
				}
			}
			if h.s.TaskSteps() >= h.r.cfg.MaxSteps {
				if h.s.Task != nil {
					return errors.Join(ports.ErrLimit, taskFailure("step_limit"))
				}
				return ports.ErrLimit
			}
			if h.roundFull() {
				return errors.Join(ports.ErrLimit, taskFailure("round_step_limit"))
			}
			if err = h.claim(ctx); err != nil {
				return err
			}
			if err = h.freeze(ctx); err != nil {
				return err
			}
		}
		if basis, err = h.attempts(ctx); err != nil {
			return err
		}
		if h.s.Turn == "" {
			return nil
		}
		if len(h.s.Calls) == 0 {
			continue
		}
		if h.budget().Exceeded(0, 0) != "" {
			return ports.ErrLimit
		}
		paused, err := h.planCalls(ctx)
		if err != nil || paused {
			return err
		}
		if err = h.executeCalls(ctx, time.Time{}); err != nil {
			return err
		}
	}
}

func (h *handle) attempts(ctx context.Context) (string, error) {
	for {
		if h.s.Retry {
			timer := time.NewTimer(h.r.cfg.RetryDelay * time.Duration(h.s.Attempts))
			select {
			case <-ctx.Done():
				timer.Stop()
				return "", ctx.Err()
			case <-timer.C:
			}
		}
		if err := h.checkForkRead(ctx); err != nil {
			return "", err
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if err := h.startAttempt(ctx); err != nil {
			return "", err
		}
		err := h.send(ctx)
		if err == nil {
			return "", nil
		}
		if h.s.Attempt != "" && h.s.Charge(h.usage).Variance != nil {
			return "", err
		}
		if errors.Is(err, native.ErrContextLength) && h.s.Auto != nil {
			if recoveryErr := h.recoverWindow(ctx); recoveryErr == nil {
				continue
			} else if !errors.Is(recoveryErr, native.ErrContextLength) {
				return "", recoveryErr
			}
			return "", err
		}
		reason := classify(err)
		ok, checkErr := h.retryable(ctx, reason, false)
		if checkErr != nil {
			return reason, checkErr
		}
		if !ok {
			return reason, err
		}
		if err = h.commit(ctx, h.settlement(h.usage, reason, true)...); err != nil {
			return reason, err
		}
	}
}
