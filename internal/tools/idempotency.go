package tools

import (
	"context"

	"github.com/izhl/z-harness/api/ports"
)

func validHandler(spec ports.ToolSpec) bool {
	switch spec.Idempotency {
	case ports.Manual:
		return spec.Execute != nil && spec.ExecuteWithKey == nil && spec.LookupOutcome == nil
	case ports.NativeKey, ports.Queryable:
		return spec.Execute == nil && spec.ExecuteWithKey != nil && (spec.LookupOutcome != nil) == (spec.Idempotency == ports.Queryable)
	default:
		return false
	}
}

// Lookup 调用受信只读接口。核验超时、异常或未返回证据时保持结果未知。
func Lookup(ctx context.Context, spec ports.ToolSpec, key string) (conclusion ports.VerificationConclusion, evidence string, err error) {
	if key == "" || spec.Idempotency != ports.Queryable {
		return "", "", ports.ErrInvalidCommand
	}
	ctx, cancel := context.WithTimeout(ctx, spec.Timeout)
	defer cancel()
	defer func() {
		if recover() != nil {
			conclusion, evidence, err = "", "", ports.ErrUnverified
		}
	}()
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	conclusion, evidence, err = spec.LookupOutcome(ctx, key)
	if ctx.Err() != nil || err != nil || evidence == "" {
		return "", "", ports.ErrUnverified
	}
	return conclusion, evidence, nil
}
