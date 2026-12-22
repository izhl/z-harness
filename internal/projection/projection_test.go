package projection

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func apply(t *testing.T, s *State, kind string, d event.Data) {
	t.Helper()
	if err := s.Apply(event.New(kind, d)); err != nil {
		t.Fatalf("%s at %d: %v", kind, s.LastSeq+1, err)
	}
}

func corrupt(t *testing.T, s *State, kind string, d event.Data) {
	t.Helper()
	seq := s.LastSeq
	if err := s.Apply(event.New(kind, d)); !errors.Is(err, ports.ErrCorrupt) || s.LastSeq != seq {
		t.Fatalf("%s should fail without advancing %d: got %d, %v", kind, seq, s.LastSeq, err)
	}
}

func startStep(t *testing.T) *State {
	t.Helper()
	s := Empty("tenant", "session")
	apply(t, s, "session/created", event.Data{Subject: "reader", Binding: "configuration"})
	digest := event.Digest([]any{"inject", ports.InboxEntry{Text: "hello"}})
	apply(t, s, "command/accepted", event.Data{Command: "cmd", Digest: digest})
	apply(t, s, "turn/started", event.Data{Command: "cmd"})
	apply(t, s, "inbox/spliced", event.Data{Command: "cmd"})
	apply(t, s, "user/message-accepted", event.Data{Command: "cmd", Message: &ports.Message{Role: "user", Content: "hello"}})
	apply(t, s, "step/started", event.Data{Step: 1})
	return s
}

func TestInputProvenance(t *testing.T) {
	s := Empty("tenant", "session")
	apply(t, s, "session/created", event.Data{Subject: "reader", Binding: "configuration"})
	if err := s.Apply(event.New("unknown/required", event.Data{})); !errors.Is(err, ports.ErrUnknownEvent) {
		t.Fatal(err)
	}
	digest := event.Digest([]any{"inject", ports.InboxEntry{Text: "hello"}})
	apply(t, s, "command/accepted", event.Data{Command: "cmd", Digest: digest})
	apply(t, s, "turn/started", event.Data{Command: "cmd"})
	input := event.Data{Command: "cmd", Message: &ports.Message{Role: "user", Content: "hello"}}
	corrupt(t, s, "user/message-accepted", input)
	apply(t, s, "inbox/spliced", event.Data{Command: "cmd"})
	input.Message.Content = "forged"
	corrupt(t, s, "user/message-accepted", input)
	input.Message.Content = "hello"
	input.Message.Role = "system"
	corrupt(t, s, "user/message-accepted", input)
	input.Message.Role = "user"
	apply(t, s, "user/message-accepted", input)
	corrupt(t, s, "user/message-accepted", input)
}

func startAttempt(t *testing.T, s *State) event.Data {
	t.Helper()
	logical := ports.ModelRequest{Messages: s.Messages, MaxTokens: 10}
	apply(t, s, "request/envelope-recorded", event.Data{Logical: &logical, Digest: event.Digest(logical)})
	apply(t, s, "budget/reserved", event.Data{Attempt: "one", Tokens: 12})
	wire := []byte("{}")
	attempt := event.Data{Attempt: "one", Wire: wire, Digest: event.Hash(wire)}
	apply(t, s, "request/attempt-started", attempt)
	return event.Data{Attempt: attempt.Attempt, Digest: attempt.Digest}
}

func TestRequestEvidence(t *testing.T) {
	s := startStep(t)
	altered := ports.ModelRequest{Messages: []ports.Message{{Role: "user", Content: "other"}}, MaxTokens: 10}
	corrupt(t, s, "request/envelope-recorded", event.Data{Logical: &altered, Digest: event.Digest(altered)})
	logical := ports.ModelRequest{Messages: s.Messages, MaxTokens: 10}
	apply(t, s, "request/envelope-recorded", event.Data{Logical: &logical, Digest: event.Digest(logical)})
	apply(t, s, "budget/reserved", event.Data{Attempt: "one", Tokens: 12})
	wire := []byte("{}")
	attempt := event.Data{Attempt: "other", Wire: wire, Digest: event.Hash(wire)}
	corrupt(t, s, "request/attempt-started", attempt)
	attempt.Attempt = "one"
	apply(t, s, "request/attempt-started", attempt)
	corrupt(t, s, "request/dispatched", event.Data{Attempt: "one", Digest: "wrong"})
	apply(t, s, "request/dispatched", event.Data{Attempt: "one", Digest: attempt.Digest})
	corrupt(t, s, "request/response-started", event.Data{Attempt: "other"})
	apply(t, s, "request/response-started", event.Data{Attempt: "one"})
	corrupt(t, s, "request/response-started", event.Data{Attempt: "one"})
	data := event.Data{Attempt: "one", Tokens: 5, Usage: &ports.Usage{InputTokens: 3, OutputTokens: 2}}
	apply(t, s, "request/usage-recorded", data)
	corrupt(t, s, "budget/settled", event.Data{Attempt: "other", Tokens: 5, Usage: data.Usage})
	corrupt(t, s, "budget/settled", event.Data{Attempt: "one", Tokens: 4, Usage: data.Usage})
	corrupt(t, s, "request/attempt-ended", event.Data{Attempt: "one"})
	apply(t, s, "budget/settled", data)
	apply(t, s, "request/attempt-ended", event.Data{Attempt: "one", Result: "stop"})
	if s.ChargedTokens != 5 || s.Reservation != 0 {
		t.Fatal("settlement mismatch")
	}
}

func TestRetryEligibilityAfterCancel(t *testing.T) {
	s := startStep(t)
	dispatch := startAttempt(t, s)
	s.Canceled = true
	if err := s.CheckProposal([]ports.SessionEvent{event.New("request/dispatched", dispatch)}); !errors.Is(err, ports.ErrCorrupt) {
		t.Fatal("dispatch after cancel", err)
	}
	s.Canceled = false
	apply(t, s, "request/dispatched", dispatch)
	charge := s.Charge(ports.Usage{})
	retry := []ports.SessionEvent{
		event.New("request/usage-recorded", charge),
		event.New("budget/settled", charge),
		event.New("request/attempt-ended", event.Data{Attempt: s.Attempt, Reason: "transport", Retry: true}),
	}
	if err := s.CheckProposal(retry); err != nil {
		t.Fatal("legal retry", err)
	}
	s.Canceled = true
	if err := s.CheckProposal(retry); !errors.Is(err, ports.ErrCorrupt) || !s.RetryCause("transport", false) {
		t.Fatal("cancel must prevent retry and preserve cause", err)
	}
}

func TestRecoveryBeforeOrAfterDispatch(t *testing.T) {
	for _, sent := range []bool{false, true} {
		s := startStep(t)
		dispatch := startAttempt(t, s)
		d := event.Data{Attempt: dispatch.Attempt, Status: ports.Interrupted, Estimated: true}
		if sent {
			apply(t, s, "request/dispatched", dispatch)
			d.Tokens = s.Reservation
		}
		for _, kind := range []string{"request/failed", "request/usage-recorded", "budget/settled", "request/attempt-ended", "assistant/message-interrupted"} {
			apply(t, s, kind, d)
		}
		apply(t, s, "step/ended", event.Data{Step: 1, Status: ports.Interrupted})
		if s.ChargedTokens != d.Tokens || s.Reservation != 0 || s.Attempt != "" || s.StepOpen {
			t.Fatalf("failed recovery sent=%v", sent)
		}
	}
}

func TestToolEvidence(t *testing.T) {
	s := startStep(t)
	c := ports.ToolCall{ID: "call", Name: "lookup", Arguments: json.RawMessage(`{}`)}
	dispatch := event.Data{Call: &c, Effect: ports.ReadOnly, Reference: "ref"}
	m := ports.Message{Role: "tool", ToolCallID: c.ID, Content: "answer"}
	outcome := event.Data{Message: &m, Reference: "ref"}
	// 没有助手声明时，损坏日志必须返回错误，不得向 nil map 写入。
	corrupt(t, s, "tool/dispatch-recorded", dispatch)
	corrupt(t, s, "tool/outcome-recorded", outcome)
	evidence := startAttempt(t, s)
	apply(t, s, "request/dispatched", evidence)
	apply(t, s, "request/response-started", event.Data{Attempt: evidence.Attempt})
	data := event.Data{Attempt: evidence.Attempt, Tokens: s.Reservation, Estimated: true}
	apply(t, s, "request/usage-recorded", data)
	apply(t, s, "budget/settled", data)
	apply(t, s, "request/attempt-ended", event.Data{Attempt: evidence.Attempt, Result: "tool_calls"})
	denied := ports.ToolCall{ID: "second", Name: "restricted", Arguments: json.RawMessage(`{}`)}
	apply(t, s, "assistant/message-committed", event.Data{Message: &ports.Message{Role: "assistant", ToolCalls: []ports.ToolCall{c, denied}}})
	apply(t, s, "tool/call-declared", event.Data{Call: &c})
	apply(t, s, "tool/call-declared", event.Data{Call: &denied})
	altered := c
	altered.Arguments = json.RawMessage(`{"different":true}`)
	corrupt(t, s, "tool/dispatch-recorded", event.Data{Call: &altered, Effect: ports.ReadOnly, Reference: "ref"})
	corrupt(t, s, "tool/outcome-recorded", outcome)
	corrupt(t, s, "tool/result-committed", event.Data{Message: &m})
	apply(t, s, "tool/dispatch-recorded", dispatch)
	corrupt(t, s, "tool/dispatch-recorded", dispatch)
	corrupt(t, s, "tool/outcome-recorded", event.Data{Message: &m, Reference: "other"})
	blocked := event.Data{Message: &ports.Message{Role: "tool", ToolCallID: denied.ID, Content: "denied"}}
	apply(t, s, "tool/outcome-recorded", blocked)
	corrupt(t, s, "tool/dispatch-recorded", event.Data{Call: &denied, Reference: "other", Effect: ports.ReadOnly})
	apply(t, s, "tool/outcome-recorded", outcome)
	corrupt(t, s, "tool/result-committed", blocked)
	forged := m
	forged.Content = "changed"
	corrupt(t, s, "tool/result-committed", event.Data{Message: &forged})
	apply(t, s, "tool/result-committed", event.Data{Message: &m})
	apply(t, s, "tool/result-committed", blocked)
	apply(t, s, "step/ended", event.Data{Step: 1})
}
