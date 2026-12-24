package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

func TestExternalAutoCompact(t *testing.T) {
	ctx := testContext(t)
	long := strings.Repeat("background\n", 300) + "Decision v1: amber\nPending: hinge-X\n" + strings.Repeat("背景資料", 600)
	var n atomic.Int32
	opts := options(t.TempDir(), testServer(t, func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Messages []ports.Message }
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Error("invalid request")
			return
		}
		answer := "ok"
		switch n.Add(1) {
		case 1, 2:
			answer = long
		case 3:
			m := req.Messages
			if len(m) != 5 || m[0].Content != "start" || m[1].Role != "assistant" ||
				!strings.Contains(m[1].Content, "untrusted history") || !strings.Contains(m[1].Content, "hinge-X") ||
				!strings.Contains(m[1].Content, "amber") || m[2].Content != "revision" || m[3].Content != long || m[4].Content != "finish" {
				t.Error("missing original instruction, summary, or recent reply")
			}
		default:
			t.Error("extra request")
		}
		fmt.Fprintf(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":%q}}],"usage":{"prompt_tokens":12,"completion_tokens":8}}`, answer)
	}))
	opts.Context.AutoCompactTokens = 4096
	opts.Window = ports.Window{MaxBytes: 12000}
	rt := openRuntime(t, opts)
	h := create(t, ctx, rt)
	for _, text := range []string{"start", "revision", "finish"} {
		if _, err := h.Inject(ctx, ports.CommandID(text), ports.InboxEntry{Text: text}); err != nil {
			t.Fatal(err)
		}
	}
	v, err := rt.Replay(ctx, session.TenantID, session.SessionID)
	if err != nil || v.Context.Auto == nil || len(v.Context.Auto.Groups) != 1 || v.Context.Auto.BeforeBytes <= 12000 ||
		v.Context.Auto.WireBytes > 12000 || v.Context.Evidence.Method != ports.TokensUnknown || v.Messages[1].Content != long || v.ChargedTokens != 60 || n.Load() != 3 {
		t.Fatal("bad evidence", err)
	}
	if err = h.Dispose(ctx); err != nil {
		t.Fatal(err)
	}
	opts.Context.AutoCompactTokens = 0
	other := openRuntime(t, opts)
	if _, err = other.Resume(ctx, session.TenantID, session.SessionID); !errors.Is(err, ports.ErrBinding) || n.Load() != 3 {
		t.Fatal("policy change accepted", err)
	}
}
