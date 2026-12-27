// Command harness 提供单机命令行入口。标准输出为单行 JSON。
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

const usage = `harness demo --offline [--session ID]
harness run --session ID --prompt TEXT (--offline | --endpoint URL --model NAME)
harness code --workspace DIR --dir STATE --session ID --endpoint URL --model NAME
  [--action start|pending|approve|reject|cancel|discard|resume|verify] [--prompt TEXT] [--token ID]
  [--require read:PATH | --require write:PATH] [--hook-trace] [--hook-read-only] [--stream | --live]
  [--goal [--goal-rounds N] [--goal-round-steps N] [--goal-steps N] [--goal-timeout DURATION] [--pause-after-round]]
  [--auto-compact [--context-tokens N]] [--repeat-reminder] [--correct-truncated] [--go-test] [--token-budget N --byte-upper-bound] [--conclusion RESULT --evidence ID]
harness resume --session ID (--offline | --endpoint URL --model NAME) [--prompt TEXT]
harness replay --session ID [--after SEQ] [--workspace DIR [--goal] --require KIND:PATH ...]
run, code and resume: --live enables SSE and interactive commands on stdin (progress on stderr).
resume and code --action resume: --after SEQ selects a progress suffix.
harness fork --session ID --through SEQ [--command ID] [--offline | --endpoint URL --model NAME]
所有命令支持 --dir，默认 .z-harness。非交互 run 省略 --prompt 时从标准输入读取。
resume 恢复时须使用同一模型配置，省略 --prompt 仅恢复并读取当前状态。
Ctrl+C 请求取消本轮并关闭运行时。replay 仅解密读取，不能传模型参数。`

type codeOptions struct {
	goal, pauseAfterRound                          bool
	rounds, roundSteps, steps                      int
	goalTimeout                                    time.Duration
	requirements                                   []string
	readOnly                                       bool
	live                                           *console
	after                                          *ports.EventSeq
	workspace, action, token, conclusion, evidence string
	tokenBudget                                    int64
	byteUpperBound                                 bool
	goTest                                         bool
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) (err error) {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" {
		_, err = fmt.Fprintln(out, usage)
		return err
	}
	mode := args[0]
	if mode != "demo" && mode != "run" && mode != "resume" && mode != "replay" && mode != "fork" && mode != "code" {
		return errors.New(usage)
	}
	fs := flag.NewFlagSet(mode, flag.ContinueOnError)
	var coding codeOptions
	var correctTruncated, repeatReminder, autoCompact bool
	var hookTrace, hookReadOnly bool
	var contextTokens int
	if mode == "code" || mode == "replay" {
		fs.BoolVar(&coding.goal, "goal", false, "Drive bounded rounds for one ordered set of required operations")
		fs.Func("require", "Require a recorded read:PATH or write:PATH (repeat in order, up to 16)", func(value string) error {
			if len(coding.requirements) >= 16 || len(value) > 518 {
				return ports.ErrConfig
			}
			coding.requirements = append(coding.requirements, value)
			return nil
		})
		fs.StringVar(&coding.workspace, "workspace", "", "Existing workspace separate from state")
	}
	if mode == "code" {
		fs.IntVar(&coding.rounds, "goal-rounds", 8, "Maximum rounds per goal (1-16)")
		fs.IntVar(&coding.roundSteps, "goal-round-steps", 6, "Maximum model steps per goal round (2-25)")
		fs.IntVar(&coding.steps, "goal-steps", 24, "Maximum total model steps per goal (2-25)")
		fs.DurationVar(&coding.goalTimeout, "goal-timeout", 15*time.Minute, "Absolute goal duration including pauses (positive, at most 30m)")
		fs.BoolVar(&coding.pauseAfterRound, "pause-after-round", false, "Leave the next eligible goal round queued for resume")
		fs.BoolVar(&hookTrace, "hook-trace", false, "Write best-effort lifecycle JSON lines to stderr (no inputs or results)")
		fs.BoolVar(&hookReadOnly, "hook-read-only", false, "Veto write, edit and go_test after approval (repeat for all writable operations)")
		fs.BoolVar(&autoCompact, "auto-compact", false, "Summarize older history locally and allow one smaller request after a window rejection (extra usage, repeat flags on resume and approval)")
		fs.IntVar(&contextTokens, "context-tokens", 32768, "Advisory target including reserved output for --auto-compact")
		fs.BoolVar(&repeatReminder, "repeat-reminder", false, "Advise after 3, 5 and 8 identical reads or checks (repeat this flag on resume and approval)")
		fs.BoolVar(&correctTruncated, "correct-truncated", false, "Request a complete tool batch once per turn after an output limit (extra step and usage, repeat on resume and approval)")
		fs.BoolVar(&coding.goTest, "go-test", false, "Run approved tests and repair a reviewed Go package on macOS")
		fs.StringVar(&coding.action, "action", "start", "start, pending, approve, reject, cancel, discard, resume or verify")
		fs.StringVar(&coding.token, "token", "", "Proposal token, paused or queued input ID, or verification reference")
		fs.StringVar(&coding.conclusion, "conclusion", "", "Verification result (succeeded, failed or inconclusive)")
		fs.StringVar(&coding.evidence, "evidence", "", "Verification evidence reference")
		fs.Func("token-budget", "Positive session token limit, requires --byte-upper-bound", func(value string) error {
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n <= 0 {
				return errors.New("expected a positive token budget")
			}
			coding.tokenBudget = n
			return nil
		})
		fs.BoolVar(&coding.byteUpperBound, "byte-upper-bound", false, "Confirm request bytes bound input tokens including server templates")
	}
	dir := fs.String("dir", ".z-harness", "本地数据和密钥的父目录")
	id := fs.String("session", "", "会话 ID")
	var through uint64
	var parent string
	if mode == "fork" {
		fs.Uint64Var(&through, "through", 0, "已闭合轮次的批尾序号")
		if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
			parent = args[1]
			args = args[1:]
		}
	}
	command := fs.String("command", "", "稳定的输入命令 ID，默认随机生成")
	text := fs.String("prompt", "", "本轮用户输入")
	offline := fs.Bool("offline", false, "使用确定性离线回显")
	endpoint := fs.String("endpoint", "", "Chat Completions 完整 URL")
	model := fs.String("model", "", "端点上的模型名")
	live := fs.Bool("live", false, "Show committed SSE frames and read controls from stdin")
	var after *ports.EventSeq
	fs.Func("after", "Read progress after this sequence on replay or resume", func(raw string) error {
		n, e := strconv.ParseUint(raw, 10, 64)
		if e != nil || after != nil {
			return ports.ErrInvalidCursor
		}
		v := ports.EventSeq(n)
		after = &v
		return nil
	})
	stream := fs.Bool("stream", false, "接收 SSE 并校验完整终态")
	key := fs.Bool("use-env-key", false, "派发时读取 Z_HARNESS_API_KEY")
	if err = fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || *dir == "" {
		return ports.ErrConfig
	}
	if coding.goal {
		if len(coding.requirements) == 0 || coding.goTest || coding.action == "resume" && *text != "" {
			return ports.ErrConfig
		}
	} else {
		fs.Visit(func(f *flag.Flag) {
			if strings.HasPrefix(f.Name, "goal-") || f.Name == "pause-after-round" {
				err = ports.ErrConfig
			}
		})
		if err != nil {
			return err
		}
	}
	if after != nil && (mode != "replay" && mode != "resume" && !(mode == "code" && coding.action == "resume") || *text != "" || *command != "") {
		return ports.ErrConfig
	}
	if *live {
		if mode != "run" && mode != "resume" && mode != "code" || mode == "run" && *text == "" || mode == "code" && coding.action != "start" && coding.action != "resume" {
			return ports.ErrConfig
		}
		*stream = true
	}
	if parent != "" {
		if *id != "" {
			return ports.ErrConfig
		}
		*id = parent
	}
	if mode == "demo" {
		if !*offline {
			return errors.New("demo 需要 --offline")
		}
		if *id == "" {
			*id = rand.Text()
		}
		if *text == "" {
			*text = "你好，z-harness！"
		}
	}
	if *id == "" {
		return errors.New("需要 --session ID")
	}
	root, err := filepath.Abs(*dir)
	if err != nil {
		return err
	}
	cfg := api.Options{TenantID: "local", Subject: "local", DataDir: filepath.Join(root, "data"), KeyDir: filepath.Join(root, "keys"), Offline: *offline}
	if mode == "fork" {
		if through == 0 || *text != "" {
			return ports.ErrConfig
		}
		if *endpoint == "" && *model == "" {
			cfg.Offline = true
		}
		cfg.AuthorizeControl = func(_ context.Context, c ports.ControlCommand) error {
			if c.Kind != ports.Fork {
				return ports.ErrDenied
			}
			return nil
		}
	}
	if mode == "replay" {
		if *text != "" || *key || *model != "" || *endpoint != "" || *stream || *offline || *command != "" {
			return ports.ErrConfig
		}
	} else if !cfg.Offline {
		if *endpoint == "" || *model == "" {
			return errors.New("请选择 --offline 或同时提供 --endpoint 与 --model")
		}
		cfg.HTTP = &ports.HTTPOptions{Endpoint: *endpoint, Model: *model, Stream: *stream}
		if *key {
			cfg.HTTP.APIKey = func(context.Context) (string, error) { return os.Getenv("Z_HARNESS_API_KEY"), nil }
		}
	} else if *key || *endpoint != "" || *model != "" || *stream {
		return ports.ErrConfig
	}
	if *live {
		coding.live = newConsole(in, os.Stderr, ports.SessionID(*id))
		cfg.Observer = coding.live
	}
	coding.after = after
	if mode == "replay" && (len(coding.requirements) > 0 || coding.workspace != "") {
		if len(coding.requirements) == 0 || coding.workspace == "" {
			return ports.ErrConfig
		}
		coding.action = "replay"
		return coding.run(ctx, cfg, ports.SessionID(*id), "", out)
	}
	if mode == "code" {
		coding.readOnly = hookReadOnly
		if cfg.HTTP == nil || *command != "" || coding.action == "replay" {
			return ports.ErrConfig
		}
		if autoCompact {
			if contextTokens <= 0 {
				return ports.ErrConfig
			}
			cfg.Context.AutoCompactTokens = contextTokens
		} else {
			fs.Visit(func(f *flag.Flag) {
				if f.Name == "context-tokens" {
					err = errors.New("--context-tokens requires --auto-compact")
				}
			})
			if err != nil {
				return err
			}
		}
		cfg.CorrectTruncated = correctTruncated
		if hookTrace {
			// A detached diagnostic reader cannot terminate a coding session.
			pipe := make(chan os.Signal, 1)
			signal.Notify(pipe, syscall.SIGPIPE)
			defer signal.Stop(pipe)
			trace := json.NewEncoder(os.Stderr)
			cfg.Hooks = append(cfg.Hooks, ports.LoopHook{Observe: func(_ context.Context, e ports.HookEvent) error {
				return trace.Encode(e)
			}})
		}
		if hookReadOnly {
			cfg.Hooks = append(cfg.Hooks, ports.LoopHook{PolicyID: "code/read-only/v1", Decide: func(_ context.Context, e ports.HookEvent) (ports.HookDecision, error) {
				if e.Stage == ports.HookToolBefore && e.Effect != ports.ReadOnly {
					return ports.HookDeny, nil
				}
				return ports.HookAllow, nil
			}})
		}
		if repeatReminder {
			cfg.RepeatReminder = comparableObservation
			notices := make(repeatNotices, 128)
			if coding.live != nil {
				coding.live.repeats = notices
			} else {
				cfg.Observer = notices
				defer notices.flush(json.NewEncoder(os.Stderr))
			}
		}
		return coding.run(ctx, cfg, ports.SessionID(*id), *text, out)
	}
	if mode == "run" && *text == "" {
		data, err := io.ReadAll(io.LimitReader(in, (1<<20)+1))
		if err != nil {
			return err
		}
		if len(data) == 0 || len(data) > 1<<20 {
			return ports.ErrInvalidCommand
		}
		*text = string(data)
	}
	rt, err := core.New(cfg)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rt.Close(context.Background())) }()
	session := ports.SessionID(*id)
	enc := json.NewEncoder(out)
	if mode == "fork" {
		if *command == "" {
			*command = rand.Text()
		}
		receipt, err := rt.SubmitControl(ctx, ports.ControlCommand{TenantID: cfg.TenantID, SessionID: session,
			ID: ports.CommandID(*command), Kind: ports.Fork, ThroughSeq: ports.EventSeq(through)})
		if err != nil {
			return err
		}
		return enc.Encode(struct {
			Session ports.SessionID `json:"session_id"`
			ports.CommandReceipt
		}{receipt.ChildSessionID, receipt})
	}
	if after != nil {
		if mode == "replay" {
			return writeProgress(ctx, rt, session, *after, out)
		}
		if err = checkCursor(ctx, rt, session, *after); err != nil {
			return err
		}
	}
	if mode == "replay" {
		view, err := rt.Replay(ctx, cfg.TenantID, session)
		if err != nil {
			return err
		}
		return enc.Encode(view)
	}
	if *live {
		if *command == "" {
			*command = rand.Text()
		}
		receipt, runErr := coding.live.drive(ctx, rt, mode == "resume", ports.CommandID(*command), *text, after)
		receipt.Output = consoleText(receipt.Output)
		if receipt.ID == "" {
			view, e := rt.Replay(context.Background(), "local", session)
			if e != nil {
				return errors.Join(runErr, e)
			}
			return errors.Join(runErr, enc.Encode(struct {
				Session ports.SessionID `json:"session_id"`
				Status  ports.Status    `json:"status"`
				LastSeq ports.EventSeq  `json:"last_seq"`
			}{session, view.Status, view.LastSeq}))
		}
		return errors.Join(runErr, enc.Encode(struct {
			Session ports.SessionID `json:"session_id"`
			ports.CommandReceipt
		}{session, receipt}))
	}
	var h api.AgentHandle
	if mode == "resume" {
		h, err = rt.Resume(ctx, cfg.TenantID, session)
	} else {
		h, err = rt.Create(ctx, ports.CreateOptions{TenantID: cfg.TenantID, SessionID: session})
	}
	if err != nil {
		return err
	}
	if after != nil {
		return writeProgress(ctx, rt, session, *after, out)
	}
	if *text == "" {
		view, err := rt.Replay(ctx, cfg.TenantID, session)
		if err != nil {
			return err
		}
		return enc.Encode(view)
	}
	if *command == "" {
		*command = rand.Text()
	}
	receipt, err := h.Inject(ctx, ports.CommandID(*command), ports.InboxEntry{Text: *text})
	if err != nil {
		return err
	}
	return enc.Encode(struct {
		Session ports.SessionID `json:"session_id"`
		ports.CommandReceipt
	}{session, receipt})
}
