// Package sandbox 把声明的外部工具绑定到宿主提供的隔离执行器。
package sandbox

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func clone(s ports.ExecSpec) ports.ExecSpec {
	s.WorkspaceDirs = slices.Clone(s.WorkspaceDirs)
	s.EgressAllow = slices.Clone(s.EgressAllow)
	s.EnvAllowlist = slices.Clone(s.EnvAllowlist)
	return s
}

func validate(s ports.ExecSpec) error {
	if s.Deadline <= 0 || s.Deadline > 10*time.Minute || s.User == "" || s.User == "root" || s.User == "0" || s.MemoryBytes <= 0 {
		return ports.ErrIsolation
	}
	for _, dir := range s.WorkspaceDirs {
		if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == "/" {
			return ports.ErrIsolation
		}
		path, err := filepath.EvalSymlinks(dir)
		if err != nil || path != dir {
			return ports.ErrIsolation
		}
	}
	// 只接受精确地址。网络隔离、重定向和资源上限仍须由执行器强制实施。
	for _, addr := range s.EgressAllow {
		host, port, err := net.SplitHostPort(addr)
		ip := net.ParseIP(host)
		if err != nil || port != "443" || ip == nil || !ip.IsGlobalUnicast() || ip.IsPrivate() {
			return ports.ErrIsolation
		}
	}
	for _, key := range s.EnvAllowlist {
		if key != "LANG" && key != "TZ" {
			return ports.ErrIsolation
		}
	}
	return nil
}

func Bind(tools []ports.ToolSpec, external []ports.IsolatedTool, p ports.Provider) ([]ports.ToolSpec, error) {
	if len(external) == 0 {
		return tools, nil
	}
	check, ok := p.(ports.IsolationCheck)
	if !ok {
		return nil, ports.ErrIsolation
	}
	result := slices.Clone(tools)
	for _, entry := range external {
		spec := clone(entry.Spec)
		if entry.Entrypoint == "" || strings.ContainsAny(entry.Entrypoint, "/ \\;\n") || validate(spec) != nil || check.CheckIsolation(clone(spec)) != nil {
			return nil, ports.ErrIsolation
		}
		i := slices.IndexFunc(result, func(t ports.ToolSpec) bool {
			return t.Definition.Name == spec.ToolName && t.Version == spec.ToolVersion
		})
		if i < 0 || result[i].Execute != nil {
			return nil, ports.ErrIsolation
		}
		result[i].Timeout = spec.Deadline
		result[i].Execute = func(ctx context.Context, args json.RawMessage) (string, error) {
			if validate(spec) != nil || check.CheckIsolation(clone(spec)) != nil {
				return "", ports.ErrIsolation
			}
			output, meta, err := p.Execute(ctx, clone(spec), ports.ExecutionRequest{Entrypoint: entry.Entrypoint, Arguments: args})
			if err != nil || !meta.Isolated || meta.ExitCode != 0 || meta.Duration < 0 || meta.AuditRef == "" || !json.Valid(output) {
				return "", ports.ErrIsolation
			}
			return string(output), nil
		}
	}
	return result, nil
}
