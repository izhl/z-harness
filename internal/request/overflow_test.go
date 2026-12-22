package request

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

type sizedAdapter struct {
	ports.ModelAdapter
	n, calls int
}

func (a *sizedAdapter) Prepare(context.Context, ports.ModelRequest) (json.RawMessage, error) {
	a.calls++
	return json.RawMessage(`"` + strings.Repeat("a", a.n-2) + `"`), nil
}

func TestFreezeBoundary(t *testing.T) {
	for _, stage := range []string{"logical", "wire"} {
		for _, delta := range []int{-1, 0, 1} {
			t.Run(fmt.Sprintf("%s/%d", stage, delta), func(t *testing.T) {
				model := &sizedAdapter{n: 2}
				logical := ports.ModelRequest{Messages: []ports.Message{{Role: "user", Content: "x"}}, MaxTokens: 8}
				if stage == "logical" {
					b, _ := json.Marshal(logical)
					logical.Messages[0].Content = strings.Repeat("x", limit+delta-len(b)+1)
				} else {
					model.n = limit + delta
				}
				wire, err := Freeze(t.Context(), model, logical)
				if delta <= 0 {
					if err != nil || len(wire) != model.n || model.calls != 1 {
						t.Fatal(err, len(wire), model.calls)
					}
					return
				}
				var size *Rejection
				if wire != nil || !errors.Is(err, ports.ErrModelTooLarge) || !errors.As(err, &size) || size.Stage.Stage != stage {
					t.Fatal(err)
				}
				if stage == "logical" && (model.calls != 0 || size.Stage.LogicalBytes != limit+1 || size.WireBytes != -1) ||
					stage == "wire" && (model.calls != 1 || size.WireBytes != limit+1) {
					t.Fatal(size.Stage, model.calls, size.WireBytes)
				}
				w := ports.WindowEvidence{Method: ports.TokensUnknown, WireBytes: size.WireBytes, WireHash: size.WireHash, OutputTokens: 8}
				d := event.Data{Command: "id", Code: event.PreflightVersion, Preflight: &size.Stage, Window: &w, Route: "fallback", Reason: "context_length_exceeded", Price: &ports.Price{}, Budget: &event.Budget{SessionLimit: 100, SessionLeft: 100, TurnLimit: 100, TurnLeft: 100}}
				w.Fingerprint = size.Stage.Fingerprint(d.Route, w)
				d.Digest = d.RejectionDigest()
				if !d.ValidRejection() {
					t.Fatal(d)
				}
				d.Preflight = nil
				d.Digest = d.RejectionDigest()
				if d.ValidRejection() {
					t.Fatal("missing preflight evidence")
				}
				d.Preflight = &size.Stage
				size.Stage.Limit++
				w.Fingerprint = size.Stage.Fingerprint(d.Route, w)
				d.Digest = d.RejectionDigest()
				if d.ValidRejection() {
					t.Fatal("invalid threshold")
				}
			})
		}
	}
}
