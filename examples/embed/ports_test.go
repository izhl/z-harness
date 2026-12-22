package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api/ports"
)

// 外部模块自行构造端口，既不需要内部类型也不需要服务凭据。
type integrations struct {
	keys []ports.Secret
	seen []ports.Observation
	runs int
}

func (i *integrations) Resolve(_ context.Context, ref string, op ports.OperationRef) (ports.Secret, error) {
	if ref != "model" || op.TenantID != session.TenantID || op.SessionID != session.SessionID || op.AttemptID == "" || op.Subject != "reader" {
		return nil, ports.ErrDenied
	}
	key := ports.Secret("synthetic-token")
	i.keys = append(i.keys, key)
	return key, nil
}
func (i *integrations) Observe(o ports.Observation) { i.seen = append(i.seen, o) }
func (i *integrations) CheckIsolation(spec ports.ExecSpec) error {
	if spec.User != "worker" || len(spec.EgressAllow) != 0 || len(spec.EnvAllowlist) != 0 {
		return ports.ErrIsolation
	}
	return nil
}
func (i *integrations) Execute(ctx context.Context, spec ports.ExecSpec, req ports.ExecutionRequest) (json.RawMessage, ports.ExecutionMeta, error) {
	if ctx.Err() != nil || req.Entrypoint != "count" || spec.ToolName != "count_books" || !json.Valid(req.Arguments) {
		return nil, ports.ExecutionMeta{}, ports.ErrDenied
	}
	i.runs++
	return json.RawMessage("3"), ports.ExecutionMeta{Isolated: true, AuditRef: "sandbox-1"}, nil
}

func TestHostPorts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer synthetic-token" {
			w.WriteHeader(401)
			return
		}
		localModel(w, r)
	}))
	defer srv.Close()
	port := &integrations{}
	o := options(t.TempDir(), srv.URL)
	o.Observer, o.ResolveCredential, o.CredentialRef = port, port, "model"
	o.Tools[0].Execute = nil
	o.Isolated = []ports.IsolatedTool{{Spec: ports.ExecSpec{ToolName: "count_books", ToolVersion: "1", User: "worker", Deadline: time.Second, MemoryBytes: 1 << 20}, Entrypoint: "count"}}
	if _, err := core.New(o); !errors.Is(err, ports.ErrIsolation) {
		t.Fatal(err)
	}
	o.Sandbox = port
	o.FilterInput = func(context.Context, string) (string, error) { return "count", nil }
	rt := openRuntime(t, o)
	h := create(t, t.Context(), rt)
	receipt, err := h.Inject(t.Context(), "external", ports.InboxEntry{Text: "private-input"})
	if err != nil || receipt.Output != "3" || port.runs != 1 || len(port.keys) != 2 || len(port.seen) == 0 {
		t.Fatal(receipt, err)
	}
	for _, key := range port.keys {
		for _, b := range key {
			if b != 0 {
				t.Fatal("credential retained")
			}
		}
	}
	sub, err := h.Subscribe(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	for seq := ports.EventSeq(1); seq <= receipt.Seq; seq++ {
		e, err := sub.Next(t.Context())
		if err != nil || strings.Contains(string(e.Payload), "synthetic-token") || strings.Contains(string(e.Payload), "private-input") {
			t.Fatalf("event %d %v", seq, err)
		}
	}
}

func TestIsolationRefusals(t *testing.T) {
	o := options(t.TempDir(), "http://127.0.0.1:1")
	o.Tools[0].Execute = nil
	probe := &integrations{}
	o.Sandbox = probe
	for _, mutate := range []func(*ports.ExecSpec){
		func(s *ports.ExecSpec) { s.EgressAllow = []string{"127.0.0.1:443"} },
		func(s *ports.ExecSpec) { s.EnvAllowlist = []string{"HOME"} },
		func(s *ports.ExecSpec) { s.User = "root" },
		func(s *ports.ExecSpec) { s.WorkspaceDirs = []string{filepath.FromSlash("../private")} },
		func(s *ports.ExecSpec) { s.Deadline = 0 },
	} {
		spec := ports.ExecSpec{ToolName: "count_books", ToolVersion: "1", User: "worker", Deadline: time.Second, MemoryBytes: 1024}
		mutate(&spec)
		o.Isolated = []ports.IsolatedTool{{Entrypoint: "count", Spec: spec}}
		if _, err := core.New(o); !errors.Is(err, ports.ErrIsolation) {
			t.Fatal(err)
		}
	}
	if probe.runs != 0 {
		t.Fatal("unsafe dispatch")
	}
}
