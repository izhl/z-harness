package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/agent"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

var errDisk = errors.New("injected append failure")

type faultyLog struct {
	ports.SessionLog
	failAt string
}

func (l faultyLog) Create(ctx context.Context, header ports.SessionHeader) (ports.WriteHandle, error) {
	w, err := l.SessionLog.Create(ctx, header)
	if err != nil {
		return nil, err
	}
	return faultyWriter{w, l.failAt}, nil
}

type faultyWriter struct {
	ports.WriteHandle
	failAt string
}

func (w faultyWriter) Append(ctx context.Context, seq ports.EventSeq, epoch ports.LeaseEpoch, events ...ports.SessionEvent) (ports.EventSeq, error) {
	for _, e := range events {
		if e.Type == w.failAt {
			return seq, errDisk
		}
	}
	return w.WriteHandle.Append(ctx, seq, epoch, events...)
}

type stub struct{ sent int }

func (m *stub) Prepare(_ context.Context, req ports.ModelRequest) (json.RawMessage, error) {
	return json.Marshal(req)
}
func (m *stub) Send(_ context.Context, _ json.RawMessage, start func() error) (ports.ModelResponse, error) {
	m.sent++
	if err := start(); err != nil {
		return ports.ModelResponse{}, err
	}
	return ports.ModelResponse{FinishReason: "stop", Content: "filtered answer"}, nil
}

func TestCommitBeforeDelivery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wantErr error
		sent    int
	}{
		{"request/attempt-started", errDisk, 0},
		{"request/dispatched", errDisk, 0},
		{"request/response-started", errDisk, 1},
		{"assistant/frame-committed", errDisk, 1},
		{"filter", ports.ErrDenied, 1},
		{"budget", ports.ErrLimit, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			store, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
			if err != nil {
				t.Fatal(err)
			}
			m := &stub{}
			cfg := api.Options{MaxAttempts: 1, TenantID: "demo", Subject: "owner", Log: faultyLog{store, tc.name}, Model: m}
			if tc.name == "budget" {
				cfg.TokenBudget = 1
			}
			if tc.name == "filter" {
				cfg.FilterOutput = func(context.Context, string) (string, error) { return "", errors.New("private error") }
			}
			rt, err := agent.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close(context.Background())
			h, err := rt.Create(ctx, ports.CreateOptions{TenantID: "demo", SessionID: "test"})
			if err != nil {
				t.Fatal(err)
			}
			got, err := h.Inject(ctx, "cmd", ports.InboxEntry{Text: "question"})
			if !errors.Is(err, tc.wantErr) || got.Output != "" || m.sent != tc.sent {
				t.Fatalf("%+v %v sends=%d", got, err, m.sent)
			}
			if tc.wantErr == errDisk {
				// 失败后旧写者失效，获取新代次，只依据已经提交的内容恢复。
				if _, err := rt.Resume(ctx, "demo", "test"); err != nil {
					t.Fatal(err)
				}
			}
			view, err := rt.Replay(ctx, "demo", "test")
			if err != nil {
				t.Fatal(err)
			}
			buf, _ := json.Marshal(view)
			wantMessages := 1
			if tc.name == "budget" {
				wantMessages = 0 // 预算拒绝发生在接纳之前，其余断点已经提交 B1。
			}
			if len(view.Messages) != wantMessages || strings.Contains(string(buf), "filtered answer") || m.sent != tc.sent {
				t.Fatal(string(buf))
			}
			if (tc.sent != 0) != (view.ChargedTokens > 0) {
				t.Fatalf("unexpected charge %d", view.ChargedTokens)
			}
		})
	}
}
