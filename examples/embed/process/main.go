// process 是跨进程验收使用的独立嵌入程序。每次启动只做一次操作，直接调用公开 API。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() (err error) {
	if len(os.Args) != 4 {
		return ports.ErrConfig
	}
	action, root, endpoint := os.Args[1], os.Args[2], os.Args[3]
	cfg := api.Options{
		TenantID: "local", Subject: "example", Profile: "process-v1",
		DataDir: filepath.Join(root, "data"), KeyDir: filepath.Join(root, "keys"),
	}
	var stop breakpoint
	switch action {
	case "queue", "recover":
		cfg.Model, cfg.RetryUnknown, cfg.MaxTokens, cfg.TokenBudget = &stop, true, 8, 100
		cfg.Window = ports.Window{MaxBytes: 4096, ByteUpperBound: true}
		if endpoint == "reject" {
			cfg.TokenBudget = 500
			cfg.Failover, cfg.FailoverWindow = &refusing{}, cfg.Window
		} else if endpoint == "drift" || endpoint == "unavailable" {
			n := 20
			if action == "recover" {
				n = 21
				if endpoint == "unavailable" {
					n = -1
				}
			}
			cfg.Model = measured{&stop, n}
		}
	case "run", "resume":
		cfg.HTTP = &ports.HTTPOptions{Endpoint: endpoint, Model: "local", Stream: true}
	case "replay":
		if endpoint != "" {
			return ports.ErrConfig
		}
	default:
		return ports.ErrConfig
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rt, err := core.New(cfg)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rt.Close(context.Background())) }()
	session := ports.CreateOptions{TenantID: cfg.TenantID, SessionID: "probe"}
	if action == "queue" {
		stop.h, err = rt.Create(ctx, session)
		if err != nil {
			return err
		}
		_, err = stop.h.Inject(ctx, "original", ports.InboxEntry{Text: "ask"})
		return err
	}
	if action == "run" {
		handle, err := rt.Create(ctx, session)
		if err != nil {
			return err
		}
		return inject(ctx, handle)
	}
	if action == "resume" || action == "recover" {
		h, err := rt.Resume(ctx, session.TenantID, session.SessionID)
		if err != nil {
			return err
		}
		if action == "recover" && (endpoint == "drift" || endpoint == "unavailable") {
			r, _ := h.Inject(ctx, "original", ports.InboxEntry{Text: "ask"})
			if r.Status != ports.Interrupted || r.ID != "original" {
				return ports.ErrModelProtocol
			}
		}
	}
	view, err := rt.Replay(ctx, session.TenantID, session.SessionID)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(view)
}

// 只取消目标命令。等待 Inject 退出后，父调用再关闭运行时。
func inject(ctx context.Context, handle api.AgentHandle) error {
	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)
	defer signal.Stop(interrupt)
	const id ports.CommandID = "prompt"
	finished := make(chan error, 1)
	go func() {
		receipt, err := handle.Inject(ctx, id, ports.InboxEntry{Text: "local request"})
		if err == nil {
			err = json.NewEncoder(os.Stdout).Encode(receipt)
		}
		finished <- err
	}()
	select {
	case err := <-finished:
		return err
	case <-interrupt:
		_, err := handle.Cancel(ctx, "cancel", ports.CancelOptions{Target: id})
		return errors.Join(err, <-finished)
	}
}
