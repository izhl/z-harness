package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

var privateDetail = regexp.MustCompile(`(?i)authorization|bearer|password|secret|token|api[_-]?key|sk-|[a-z0-9_+=-]{32,}|/\S+/|[a-z]:\\`)

func consoleText(text string) string {
	if privateDetail.MatchString(text) {
		return "[redacted]"
	}
	return text
}

func checkCursor(ctx context.Context, rt api.Runtime, id ports.SessionID, after ports.EventSeq) error {
	v, err := rt.Replay(ctx, "local", id)
	if err != nil {
		return err
	}
	if after > v.LastSeq {
		return ports.ErrInvalidCursor
	}
	return nil
}

func writeProgress(ctx context.Context, rt api.Runtime, id ports.SessionID, after ports.EventSeq, out io.Writer) error {
	return writePage(ctx, rt, id, after, out, nil)
}

func writePage(ctx context.Context, rt api.Runtime, id ports.SessionID, after ports.EventSeq, out io.Writer, delivery *completion) error {
	page, err := rt.(api.LiveRuntime).Progress(ctx, "local", id, after)
	if err != nil {
		return err
	}
	for i := range page.Events {
		page.Events[i].Text = consoleText(page.Events[i].Text)
	}
	return json.NewEncoder(out).Encode(struct {
		ports.ProgressPage
		Completion *completion `json:"completion,omitempty"`
	}{page, delivery})
}

type completion struct {
	Scope      string             `json:"scope"`
	TaskNumber int                `json:"task_number,omitempty"`
	FirstTask  *ports.TaskResult  `json:"first_task,omitempty"`
	Tasks      []ports.TaskResult `json:"tasks,omitempty"`
	Satisfied  []int              `json:"satisfied,omitempty"`
	Status     string             `json:"status"`
	Reason     string             `json:"reason"`
	Hint       string             `json:"hint,omitempty"`
	Missing    []ports.TaskItem   `json:"missing,omitempty"`
}

type reviewChoice struct {
	token   string
	blocked bool
}

type console struct {
	id       ports.SessionID
	in       io.Reader
	out      io.Writer
	changed  chan struct{}
	repeats  repeatNotices
	events   chan any
	detached chan struct{}
	cursor   ports.EventSeq
	repair   bool
	goal     bool
	choices  map[string]reviewChoice
	preview  func(ports.ReplayView)
	decide   func(ports.ReplayView, string, string) (ports.ControlCommand, error)
}

func newConsole(in io.Reader, out io.Writer, id ports.SessionID) *console {
	return &console{
		id: id, in: in, out: out, changed: make(chan struct{}, 1),
		events: make(chan any, 128), detached: make(chan struct{}),
	}
}

// Observe runs inside the writer. Coalesce wakeups and do all delivery
// outside the lock. Only verified projection data goes to the console.
func (c *console) Observe(o ports.Observation) {
	if o.SessionID != c.id {
		return
	}
	switch o.Type {
	case "request/dispatched":
		if o.Repeat == nil {
			return
		}
		c.repeats.Observe(o)
	case "turn/started", "request/failed", "turn/ended", "turn/paused", "turn/resumed", "approval/resolved", "command/accepted", "assistant/frame-committed", "tool/dispatch-recorded", "tool/result-committed":
	default:
		return
	}
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

func (c *console) emit(v any) {
	if c.events == nil {
		return
	}
	select {
	case c.events <- v:
		return
	default:
	}
	// Give a healthy reader a chance to drain a large replay page. A
	// stalled viewer cannot hold the control loop indefinitely.
	select {
	case c.events <- v:
		return
	case <-c.detached:
	case <-time.After(100 * time.Millisecond):
	}
	close(c.events)
	c.events = nil
}

func (c *console) notice(kind string) {
	c.emit(struct {
		Type string `json:"type"`
	}{kind})
}

func (c *console) display(events <-chan any) {
	defer close(c.detached)
	enc := json.NewEncoder(c.out)
	for v := range events {
		if enc.Encode(v) != nil {
			return
		}
	}
}

// The process owns stdin. A blocked terminal read ends on process exit.
// Only one bounded line may wait for admission. Never echo command text.
func (c *console) read(ctx context.Context, lines chan<- string) {
	defer close(lines)
	if c.in == nil {
		return
	}
	scanner := bufio.NewScanner(c.in)
	scanner.Buffer(nil, 1<<20)
	for scanner.Scan() {
		select {
		case lines <- scanner.Text():
		case <-ctx.Done():
			return
		}
	}
	if scanner.Err() != nil {
		select {
		case lines <- "":
		case <-ctx.Done():
		}
	}
}

func (c *console) refresh(ctx context.Context, rt api.LiveRuntime) (ports.Status, error) {
	page, err := rt.Progress(ctx, "local", c.id, c.cursor)
	if err != nil {
		return "", err
	}
	for _, e := range page.Events {
		e.Text = consoleText(e.Text)
		c.emit(e)
	}
	for len(c.repeats) > 0 {
		c.emit(<-c.repeats)
	}
	c.cursor = page.LastSeq
	return page.Status, nil
}

type operation struct {
	receipt ports.CommandReceipt
	err     error
}

// A terminal goal needs only replay, including any requested live suffix.
func goalStopped(v ports.ReplayView) bool {
	return v.Task != nil && v.Task.Goal != nil && v.Status != ports.Running && v.Pending == nil && len(v.Inbox) == 0
}

func (c *console) start(ctx context.Context, rt api.LiveRuntime, h api.AgentHandle, cmd ports.CommandID, prompt string) (op operation) {
	var err error
	if h == nil {
		h, err = rt.Resume(ctx, "local", c.id)
		if errors.Is(err, ports.ErrApprovalRequired) && prompt == "" {
			return operation{}
		}
	}
	if c.goal && h != nil {
		defer func() { op.err = errors.Join(op.err, h.Dispose(context.Background())) }()
	}
	if err != nil || prompt == "" {
		return operation{err: err}
	}
	r, err := h.Inject(ctx, cmd, ports.InboxEntry{Text: prompt})
	return operation{receipt: r, err: errors.Join(err, rt.WaitIdle(ctx, "local", c.id))}
}

func (c *console) drive(parent context.Context, runtime api.Runtime, resume bool, cmd ports.CommandID, prompt string, after *ports.EventSeq) (ports.CommandReceipt, error) {
	rt := runtime.(api.LiveRuntime)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	var receipt ports.CommandReceipt
	if err := parent.Err(); err != nil {
		return receipt, err
	}
	var h api.AgentHandle
	var stopped bool
	if resume {
		v, err := rt.Replay(ctx, "local", c.id)
		if err != nil {
			return receipt, err
		}
		c.cursor = v.LastSeq
		stopped = goalStopped(v)
		if after != nil {
			c.cursor = *after
		}
	} else {
		var err error
		h, err = rt.Create(parent, ports.CreateOptions{TenantID: "local", SessionID: c.id})
		if err != nil {
			return receipt, err
		}
	}
	// A closed stderr pipe detaches a viewer. The CLI still owns the work.
	pipe := make(chan os.Signal, 1)
	signal.Notify(pipe, syscall.SIGPIPE)
	defer signal.Stop(pipe)
	go c.display(c.events)
	defer func() {
		if c.events != nil {
			close(c.events)
		}
		select {
		case <-c.detached:
		case <-time.After(time.Second):
		}
	}()
	input := make(chan string)
	go c.read(ctx, input)
	detached := c.detached
	interrupt := parent.Done()
	done := make(chan operation, 1)
	busy := true
	if stopped {
		done <- operation{}
	} else {
		go func() { done <- c.start(ctx, rt, h, cmd, prompt) }()
	}
	defer func() {
		if busy {
			rt.Close(context.Background())
			<-done
		}
	}()
	var reviewed bool
	var canceling bool
	var result error
	var pending string
	for {
		// Keep stdin open across the short lease handoff. Do not read an
		// approval before displaying its fresh, process-local selector.
		var lines <-chan string
		if pending == "" && !canceling {
			lines = input
		}
		select {
		case <-interrupt:
			interrupt = nil
			canceling = true
		case <-detached:
			detached = nil
		case line, ok := <-lines:
			if !ok {
				input = nil
				break
			}
			if line == "/cancel" {
				canceling = true
				break
			}
			pending = line
			if pending == "" {
				c.notice("invalid_command")
			}
		case op := <-done:
			busy = false
			if op.receipt.ID != "" {
				receipt = op.receipt
			}
			result = op.err
		case <-c.changed:
		}
		if parent.Err() != nil && input != nil {
			canceling = true
		}
		if canceling && busy {
			if err := rt.CancelActive(ctx, "local", c.id, ports.CommandID(rand.Text())); err == nil {
				c.notice("cancel_requested")
				canceling = false
				input = nil
				pending = ""
			}
		}
		status, err := c.refresh(ctx, rt)
		if err != nil {
			return receipt, errors.Join(result, err)
		}
		if !busy && status == ports.Paused && result == nil && !reviewed && c.preview != nil {
			v, e := rt.Replay(ctx, "local", c.id)
			if e != nil {
				return receipt, e
			}
			c.preview(v)
			reviewed = true
		}
		if canceling && !busy {
			if (status == ports.Paused || c.goal && status == ports.Completed) && result == nil && c.decide != nil {
				return receipt, c.cancelPause(ctx, rt)
			}
			return receipt, errors.Join(result, context.Canceled)
		}
		if pending != "" && !canceling {
			if result != nil {
				c.notice("input_not_queued")
			} else {
				started, retry := c.command(ctx, rt, pending, busy, done)
				if retry {
					continue
				}
				if started {
					reviewed = false
					busy = true
				}
			}
			pending = ""
		}
		if !busy && (status != ports.Paused || input == nil || result != nil || c.events == nil || detached == nil || c.preview == nil) {
			if result == nil {
				switch status {
				case ports.NeedsVerification:
					result = ports.ErrUnverified
				case ports.Canceled:
					result = context.Canceled
				case ports.Failed, ports.Interrupted:
					result = ports.ErrInterrupted
				}
			}
			return receipt, result
		}
	}
}

func (c *console) cancelPause(ctx context.Context, rt api.LiveRuntime) error {
	v, err := rt.Replay(ctx, "local", c.id)
	if err != nil {
		return err
	}
	if v.Pending == nil && v.PendingGoalRound() == "" {
		return context.Canceled
	}
	control, err := c.decide(v, "cancel", "")
	if err != nil {
		return err
	}
	if _, err = rt.SubmitControl(ctx, control); err != nil {
		return err
	}
	_, err = c.refresh(ctx, rt)
	return errors.Join(context.Canceled, err)
}

// Only a pending approval can start another driver. Retain a single
// unacknowledged command across the lease exchange, preserving FIFO order.
func (c *console) command(ctx context.Context, rt api.LiveRuntime, line string, busy bool, done chan<- operation) (started, retry bool) {
	verb, arg, _ := strings.Cut(line, " ")
	arg = strings.TrimSpace(arg)
	switch {
	case (verb == "/steer" || verb == "/follow") && arg != "" && !(c.repair && verb == "/follow"):
		mode := ports.Steering
		if verb == "/follow" {
			mode = ports.FollowUp
		}
		_, err := rt.Queue(ctx, "local", c.id, ports.CommandID(rand.Text()), ports.InboxEntry{Mode: mode, Text: arg})
		if errors.Is(err, ports.ErrBusy) && busy {
			return false, true
		}
		if err != nil {
			c.notice("input_not_queued")
		}
	case (verb == "/approve" || verb == "/reject") && c.choices[arg].token != "":
		if busy {
			return false, true
		}
		v, err := rt.Replay(ctx, "local", c.id)
		if err != nil {
			c.notice("decision_refused")
			break
		}
		choice := c.choices[arg]
		if verb == "/approve" && choice.blocked {
			c.notice("decision_refused")
			break
		}
		control, err := c.decide(v, verb[1:], choice.token)
		if err != nil {
			c.notice("decision_refused")
			break
		}
		delete(c.choices, arg)
		go func() {
			r, err := rt.SubmitControl(ctx, control)
			if err == nil && r.Output == "no_effect" {
				err = ports.ErrInvalidCommand
			}
			done <- operation{err: err}
		}()
		return true, false
	default:
		c.notice("invalid_command")
	}
	return false, false
}
