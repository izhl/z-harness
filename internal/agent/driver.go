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
		// Resolve the timer before applying a later cancel to the turn.
		// A completed preflight already has its own refusal evidence.
		if h.declined == nil && !errors.Is(err, taskFailure("request_timeout")) {
			switch {
			case errors.Is(context.Cause(ctx), errTaskDeadline):
				err = errTaskDeadline
			case errors.Is(ctx.Err(), context.DeadlineExceeded):
				err = ports.ErrLimit
			}
		}
		h.failure = classify(err)
		if h.s.Canceled || errors.Is(ctx.Err(), context.Canceled) {
			status = ports.Canceled
			if h.s.Canceled && h.s.Attempt != "" && h.s.Task != nil && (h.failure == "request_timeout" || h.failure == "deadline") {
				basis = h.failure
			} else {
				err = context.Canceled
			}
			h.failure = "canceled"
		}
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
					return errTaskDeadline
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
		if h.taskExpired() {
			return errTaskDeadline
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
