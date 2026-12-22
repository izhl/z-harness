// Package tools 校验、授权和调度受信的进程内工具。
package tools

import (
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

const (
	maxSchemaBytes   = 64 << 10
	maxArgumentBytes = 1 << 20
	maxOutputBytes   = 1 << 20
	defaultTimeout   = 30 * time.Second
)

var identifier = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9_.+-]{0,127}$`)

type entry struct {
	spec   ports.ToolSpec
	schema *schema
}

// Registry 创建后只读，定义按注册顺序返回。
type Registry struct {
	byName map[string]entry
	names  []string
	policy ports.Policy
}

// New 在接收请求前冻结所有定义。遇到未知约束时拒绝整个配置。
func New(specs []ports.ToolSpec, policy ports.Policy) (*Registry, error) {
	r := &Registry{byName: make(map[string]entry, len(specs)), policy: policy}
	for i, spec := range specs {
		name := spec.Definition.Name
		if _, duplicate := r.byName[name]; duplicate {
			return nil, fmt.Errorf("%w at index %d: duplicate name", ports.ErrInvalidTool, i)
		}
		e, err := freeze(spec)
		if err != nil {
			return nil, fmt.Errorf("%w at index %d: %w", ports.ErrInvalidTool, i, err)
		}
		r.byName[name] = e
		r.names = append(r.names, name)
	}
	return r, nil
}

func freeze(s ports.ToolSpec) (entry, error) {
	if !identifier.MatchString(s.Definition.Name) || !identifier.MatchString(s.Version) ||
		!utf8.ValidString(s.Definition.Description) || !validHandler(s) || s.Timeout < 0 {
		return entry{}, fmt.Errorf("invalid name, version, description, handler or timeout")
	}
	if s.Timeout == 0 {
		s.Timeout = defaultTimeout
	}
	if s.Class == "" {
		s.Class = ports.NonIdempotent
	}
	switch s.Class {
	case ports.Idempotent, ports.NonIdempotent:
		s.RequiresApproval = true
	case ports.ReadOnly:
	default:
		return entry{}, fmt.Errorf("invalid effect class")
	}
	s.RequiresApproval = s.RequiresApproval || s.IndependentReview
	s.Exclusive = s.Exclusive || !s.ParallelSafe || s.Class != ports.ReadOnly
	s.ParallelSafe = !s.Exclusive
	if len(s.Definition.Schema) > maxSchemaBytes {
		return entry{}, fmt.Errorf("schema exceeds byte limit")
	}
	s.Definition.Schema = bytes.Clone(s.Definition.Schema)
	compiled, err := compileSchema(s.Definition.Schema)
	if err != nil {
		return entry{}, err
	}
	return entry{spec: s, schema: compiled}, nil
}

// Definitions 返回互不共享字节切片的模型工具定义。
func (r *Registry) Definitions() []ports.ToolDefinition {
	out := make([]ports.ToolDefinition, 0, len(r.names))
	for _, name := range r.names {
		def := r.byName[name].spec.Definition
		def.Schema = bytes.Clone(def.Schema)
		out = append(out, def)
	}
	return out
}

// Check 使用注册时的原始约束校验参数。通过预检不代表已获审批。
func (r *Registry) Check(ctx context.Context, tenant ports.TenantID, session ports.SessionID, call ports.ToolCall) (ports.ToolSpec, error) {
	e, ok := r.byName[call.Name]
	if !ok {
		return ports.ToolSpec{}, ports.ErrUnknownTool
	}
	if tenant == "" || session == "" || r.policy == nil {
		return ports.ToolSpec{}, ports.ErrDenied
	}
	if err := ctx.Err(); err != nil {
		return ports.ToolSpec{}, err
	}
	if strings.TrimSpace(call.ID) == "" || len(call.Arguments) > maxArgumentBytes || !e.schema.valid(call.Arguments) {
		return ports.ToolSpec{}, ports.ErrInvalidArguments
	}
	ctx, cancel := context.WithTimeout(ctx, e.spec.Timeout)
	defer cancel()
	call.Arguments = bytes.Clone(call.Arguments)
	if err := r.authorize(ctx, tenant, session, call); err != nil {
		return ports.ToolSpec{}, err
	}
	e.spec.Definition.Schema = bytes.Clone(e.spec.Definition.Schema)
	return e.spec, nil
}

func (r *Registry) authorize(ctx context.Context, tenant ports.TenantID, session ports.SessionID, call ports.ToolCall) (err error) {
	defer func() {
		if recover() != nil {
			err = ports.ErrDenied
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	denial := r.policy(ctx, tenant, session, call)
	if err := ctx.Err(); err != nil {
		return err
	}
	if denial != nil {
		return ports.ErrDenied
	}
	return nil
}
