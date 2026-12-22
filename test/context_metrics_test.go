package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

// 保守字节上界对照合成计量器（每个 Unicode 码点一个 Token）。不推断供应商分词。
type metricModel struct {
	sizes       []int
	errorTokens int
}

func (m *metricModel) Prepare(_ context.Context, r ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(r)
}
func (m *metricModel) Send(_ context.Context, wire json.RawMessage, start func() error) (ports.ModelResponse, error) {
	if err := start(); err != nil {
		return ports.ModelResponse{}, err
	}
	n := utf8.RuneCount(wire)
	m.sizes = append(m.sizes, len(wire))
	m.errorTokens = max(m.errorTokens, len(wire)-n)
	return ports.ModelResponse{Content: "尚未达标。", FinishReason: "stop", Usage: ports.Usage{InputTokens: n, OutputTokens: 5}}, nil
}

const byteLimit = 8192

func toolPressure(t *testing.T, limit int) int {
	t.Helper()
	m := &contextModel{}
	cfg := contextSetup(t, m)
	cfg.Window.MaxBytes = limit
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	input(t, h, "tool")
	got, err := h.Inject(t.Context(), "tail", ports.InboxEntry{Text: strings.Repeat("x", 3000)})
	if err != nil || got.Status != ports.Completed || len(m.requests) != 3 {
		t.Fatal(got, err)
	}
	b, err := json.Marshal(m.requests[2])
	if err != nil || len(replay(t, rt).Messages[2].Content) != 6000 {
		t.Fatal("history")
	}
	return len(b)
}

// 这组上限用于发现固定样本的资源失控。扫描量按每次派发前完整 JSONL 文件长度累计。
func TestContextMetrics(t *testing.T) {
	const turns = 32
	m := &metricModel{}
	cfg := options(t)
	cfg.Offline = false
	cfg.Model = m
	cfg.Window = ports.Window{Tokens: 65536, ByteUpperBound: true, Revision: "rune-fixture-1"}
	file := filepath.Join(cfg.DataDir, "sessions", "demo", "test.jsonl")
	var scans int
	var scanBytes int64
	var peak uint64
	cfg.Observer = contextObserver(func(o ports.Observation) {
		if o.Type != "request/attempt-started" {
			return
		}
		info, err := os.Stat(file)
		if err == nil {
			scans++
			scanBytes += info.Size()
		}
	})
	rt := runtimeFor(t, cfg)
	h := create(t, rt)
	start := time.Now()
	for i := range turns {
		receipt, err := h.Inject(t.Context(), ports.CommandID(fmt.Sprintf("c%d", i)), ports.InboxEntry{Text: strings.Repeat("x", 1024)})
		if err != nil || receipt.Status != ports.Completed {
			t.Fatal(err)
		}
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		peak = max(peak, stats.HeapAlloc)
	}
	elapsed := time.Since(start)
	if len(replay(t, rt).Messages) != 2*turns || scans != turns || len(m.sizes) != turns {
		t.Fatal(scans)
	}
	if scanBytes > 64<<20 || peak > 256<<20 || elapsed > 180*time.Second || m.errorTokens > 512 {
		t.Fatal(scanBytes, peak, elapsed, m.errorTokens)
	}
	total := 0
	for _, size := range m.sizes {
		total += size
	}
	before, after := toolPressure(t, 0), toolPressure(t, byteLimit)
	if before <= byteLimit || after > byteLimit || after >= before {
		t.Fatal(before, after)
	}
	blocked := &metricModel{}
	tiny := options(t)
	tiny.Offline, tiny.Model, tiny.Window.MaxBytes = false, blocked, byteLimit
	if _, err := create(t, runtimeFor(t, tiny)).Inject(t.Context(), "fixed", ports.InboxEntry{Text: strings.Repeat("x", byteLimit)}); !errors.Is(err, ports.ErrModelTooLarge) || len(blocked.sizes) != 0 {
		t.Fatal(err)
	}
	b, err := json.Marshal(map[string]any{"turns": turns, "first_bytes": m.sizes[0], "last_bytes": m.sizes[turns-1], "total_bytes": total,
		"before_bytes": before, "after_bytes": after, "limit_bytes": byteLimit, "scan_bytes": scanBytes, "elapsed_ns": elapsed.Nanoseconds(),
		"peak_heap_bytes": peak, "estimate_error_tokens": m.errorTokens, "protected_sends": len(blocked.sizes)})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("CONTEXT_METRICS %s", b)
}
