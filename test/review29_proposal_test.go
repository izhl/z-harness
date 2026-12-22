package core_test

import (
	"context"
	"testing"

	"github.com/izhl/z-harness/api/ports"
)

// 拒绝、正常提交、恢复重投和下一轮独立决策。
func TestReview29ProposalReplay(t *testing.T) {
	for _, mode := range []string{"stale", "denied", "valid"} {
		t.Run(mode, func(t *testing.T) {
			m := &contextModel{}
			cfg := proposalSetup(t, m, mode == "stale")
			if mode == "denied" {
				cfg.AuthorizeContext = func(_ context.Context, a ports.ContextAccess) error {
					if a.Operation == "summarize" {
						return ports.ErrDenied
					}
					return nil
				}
			}
			rt := runtimeFor(t, cfg)
			h := create(t, rt)
			input(t, h, "one")
			v := replay(t, rt)
			before := budgetEvents(t, h, v.LastSeq)
			if len(m.requests) != 3 {
				t.Fatal("send count")
			}
			length := len(m.requests[2].Messages[2].Content)
			decisions := len(before["context/proposal-rejected"])
			t.Logf("version=%d bytes=%d decisions=%d", v.Context.Version, length, decisions)
			if mode == "valid" {
				if v.Context.Version != 1 || decisions != 0 || length >= 1097 {
					t.Fatal("valid proposal")
				}
			} else if v.Context.Version != 0 || decisions != 1 || length != 1097 {
				t.Fatal("rejected view")
			}
			check := t.Context()
			if err := rt.Close(check); err != nil {
				t.Fatal(err)
			}
			rt = runtimeFor(t, cfg)
			h, err := rt.Resume(check, session.TenantID, session.SessionID)
			if err != nil {
				t.Fatal(err)
			}
			input(t, h, "one")
			after := replay(t, rt)
			if len(m.requests) != 3 || after.Context.Version != v.Context.Version || after.ChargedTokens != v.ChargedTokens ||
				len(budgetEvents(t, h, after.LastSeq)["context/proposal-rejected"]) != decisions {
				t.Fatal("unstable receipt or context")
			}
			input(t, h, "later")
			if len(m.requests) != 4 || replay(t, rt).Context.Version != 1 {
				t.Fatal("next decision")
			}
		})
	}
}
