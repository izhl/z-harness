// 单独观察租户命令索引的冷启动成本与工具引用反查。不计入四条请求路径。
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
	"github.com/izhl/z-harness/internal/projection"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// 只测给定可见投影内的反查耗时，不计存储读取或模型调用。
func referenceCosts() map[int]int64 {
	s := projection.Empty("demo", "refs")
	seed := event.ContextSeed{}
	for i := 1; i <= 256; i++ {
		message := ports.Message{Role: "tool", ToolCallID: fmt.Sprint(i), Content: "ok"}
		s.Messages = append(s.Messages, message)
		seed.Sources = append(seed.Sources, event.Origin{Session: "refs", Seq: ports.EventSeq(i), Digest: event.Digest(message)})
	}
	must(s.ImportContext(seed))
	s.ReplayContext()
	elapsed := map[int]int64{}
	for _, position := range []int{1, 128, 129, 256} {
		ref := s.Context.References[position-1]
		start := time.Now()
		for range 100 {
			if i, ok := s.Reference(ref); !ok || i != position-1 {
				panic("wrong result location")
			}
		}
		elapsed[position] = time.Since(start).Nanoseconds()
	}
	return elapsed
}

func main() {
	ctx := context.Background()
	mode, dir := os.Args[1], os.Args[2]
	if mode == "references" {
		must(json.NewEncoder(os.Stdout).Encode(map[string]any{"mode": mode, "iterations": 100, "ns": referenceCosts()}))
		return
	}
	store, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
	must(err)
	var commands, total int64
	store.ObserveRead = func(_ ports.SessionID, kind string, n int64, _ ports.EventSeq) {
		if kind == "commands" {
			commands += n
		}
		total += n
	}
	start := time.Now()
	rt, err := core.New(api.Options{Subject: "owner", TenantID: "demo", Log: store, Offline: true})
	must(err)
	count := 32
	for i := 0; i < count; i++ {
		id := ports.SessionID(fmt.Sprintf("s%d", i))
		var h api.AgentHandle
		if mode == "cold" {
			h, err = rt.Resume(ctx, "demo", id)
		} else {
			h, err = rt.Create(ctx, ports.CreateOptions{TenantID: "demo", SessionID: id})
		}
		must(err)
		r, err := h.Inject(ctx, ports.CommandID(fmt.Sprintf("%s-%d", mode, i)), ports.InboxEntry{Text: "ok"})
		must(err)
		if r.Status != ports.Completed {
			panic("input failed")
		}
		if mode == "cold" {
			break
		}
	}
	must(rt.Close(ctx))
	must(json.NewEncoder(os.Stdout).Encode(map[string]any{"mode": mode, "sessions": count, "index_bytes": commands, "read_bytes": total, "ns": time.Since(start).Nanoseconds()}))
}
