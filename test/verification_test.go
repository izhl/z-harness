package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 三档工具均保留未知账本。显式查证不复发原执行，也不替换已提交的工具消息。
func TestVerifyAmbiguousWrite(t *testing.T) {
	for _, mode := range []ports.IdempotencyMode{ports.Manual, ports.NativeKey, ports.Queryable} {
		t.Run("mode-"+string(mode), func(t *testing.T) {
			cfg, count := approvalConfig(t, "write")
			var key string
			var queries atomic.Int32
			exec := func(context.Context, json.RawMessage) (string, error) {
				count.Add(1)
				return "", errors.New("reply lost")
			}
			spec := &cfg.Tools[0]
			spec.Class, spec.Idempotency = ports.NonIdempotent, mode
			spec.Execute = exec
			if mode != ports.Manual {
				spec.Execute = nil
				spec.ExecuteWithKey = func(ctx context.Context, k string, raw json.RawMessage) (string, error) {
					key = k
					return exec(ctx, raw)
				}
			}
			if mode == ports.Queryable {
				spec.LookupOutcome = func(_ context.Context, k string) (ports.VerificationConclusion, string, error) {
					if k != key || k == "" {
						t.Error("query did not use dispatch key")
					}
					queries.Add(1)
					return ports.ConfirmedSuccess, "receipt/7", nil
				}
			}
			rt := runtimeFor(t, cfg)
			a := pause(t, rt)
			ack, err := rt.SubmitControl(t.Context(), control(a, "allow", "write", ports.Approve))
			if !errors.Is(err, ports.ErrUnverified) || ack.Output != "approve" || count.Load() != 1 {
				t.Fatal(ack, err, count.Load())
			}
			before := replay(t, rt)
			if len(before.Unverified) != 1 || before.Status != ports.NeedsVerification {
				t.Fatal(before)
			}
			ref := before.Unverified[0]
			if mode != ports.Manual && key != ref {
				t.Fatal("dispatch key mismatch")
			}
			check := control(a, "insufficient", "write", ports.VerifyOutcome)
			check.Reference, check.Conclusion = ref, ports.Inconclusive
			if _, err := rt.SubmitControl(t.Context(), check); !errors.Is(err, ports.ErrInvalidCommand) {
				t.Fatal("missing evidence", err)
			}
			check.Evidence = "review/1"
			check.ArgumentsHash = strings.Repeat("0", 64)
			if _, err := rt.SubmitControl(t.Context(), check); !errors.Is(err, ports.ErrInvalidCommand) {
				t.Fatal("wrong arguments", err)
			}
			check.ArgumentsHash = a.Items[0].ArgumentsHash
			if got := submit(t, rt, check); got.Output != "inconclusive" || len(replay(t, rt).Unverified) != 1 {
				t.Fatal(got)
			}
			check.ID, check.Conclusion, check.Evidence = "verify", ports.ConfirmedSuccess, "receipt/7"
			if mode == ports.Queryable {
				check.Conclusion, check.Evidence = ports.QueryOutcome, ""
			}
			got := submit(t, rt, check)
			if got.VerifiedBy != cfg.Subject || got.Conclusion != ports.ConfirmedSuccess || got.Evidence != "receipt/7" || submit(t, rt, check) != got {
				t.Fatal(got)
			}
			check.ID, check.Conclusion, check.Evidence = "conflict", ports.ConfirmedFailure, "receipt/8"
			for range 2 {
				conflict, err := rt.SubmitControl(t.Context(), check)
				if !errors.Is(err, ports.ErrCommandConflict) || conflict.Output != "verification_conflict" {
					t.Fatal(conflict, err)
				}
			}
			after := replay(t, rt)
			if count.Load() != 1 || len(after.Unverified) != 0 || !reflect.DeepEqual(after.Messages, before.Messages) ||
				after.Verifications[ref].Conclusion != ports.ConfirmedSuccess || (mode == ports.Queryable) != (queries.Load() == 1) {
				t.Fatal(after, count.Load(), queries.Load())
			}
		})
	}
}
