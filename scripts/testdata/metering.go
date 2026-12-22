// 两版消费程序使用相同配置。旧制品写下未知估扣和提供方拒绝，候选不能从新响应反推旧账。
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	action, dir := os.Args[1], os.Args[2]
	cfg := api.Options{TenantID: "local", Subject: "host", Profile: "usage",
		DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
		HTTP: &ports.HTTPOptions{Endpoint: os.Getenv("METERING_ENDPOINT"), Model: "local"}, MaxTokens: 8,
		Window: ports.Window{MaxBytes: 4096, ByteUpperBound: true}, TokenBudget: 4096}
	ctx := context.Background()
	rt, err := core.New(cfg)
	check(err)
	var views []ports.ReplayView
	for _, id := range []ports.SessionID{"truncated", "refused"} {
		switch action {
		case "record":
			h, err := rt.Create(ctx, ports.CreateOptions{TenantID: cfg.TenantID, SessionID: id})
			check(err)
			r, err := h.Inject(ctx, ports.CommandID("first-"+id), ports.InboxEntry{Text: "ok"})
			if err == nil || r.Status != ports.Failed {
				panic("expected refusal")
			}
			check(h.Dispose(ctx))
		case "resume":
			h, err := rt.Resume(ctx, cfg.TenantID, id)
			check(err)
			_, err = h.Inject(ctx, ports.CommandID("new-"+id), ports.InboxEntry{Text: "next"})
			check(err)
			check(h.Dispose(ctx))
		case "replay":
		default:
			panic("invalid action")
		}
		v, err := rt.Replay(ctx, cfg.TenantID, id)
		check(err)
		var expected int64 = 99
		if action == "resume" {
			expected += 14
		}
		if v.EstimatedAttempts != 1 || v.ChargedTokens != expected || len(v.Messages) == 0 || v.Messages[0].Content != "ok" {
			panic(fmt.Sprintf("old usage or input changed: %+v", v))
		}
		views = append(views, v)
	}
	check(rt.Close(ctx))
	check(json.NewEncoder(os.Stdout).Encode(views))
}
