package api

import (
	"context"

	"github.com/izhl/z-harness/api/ports"
)

// ContextEditor 是内置句柄的可选能力。仅在会话空闲且宿主授权时提交一次变更。
type ContextEditor interface {
	EditContext(context.Context, ports.ContextEdit) (ports.EventSeq, error)
}
