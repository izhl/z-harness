package projection

import (
	"errors"
	"testing"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/event"
)

func TestCheckedClaimProposal(t *testing.T) {
	s := &State{TaskConfig: &event.TaskConfig{ID: "check"}}
	entry := ports.InboxEntry{Mode: ports.FollowUp, Text: "old"}
	s.Inbox = []ports.QueuedInput{{ID: "old", Entry: entry}}
	proposal := func(id ports.CommandID) []ports.SessionEvent {
		return []ports.SessionEvent{
			event.New("turn/started", event.Data{Command: id, Deadline: 1}),
			event.New("inbox/spliced", event.Data{Command: id, Result: "claim"}),
		}
	}
	if err := s.CheckProposal(proposal("old")); err != nil {
		t.Fatal(err)
	}
	accepted := event.New("command/accepted", event.Data{Command: "new", Input: &ports.InboxEntry{Text: "new"}})
	mixed := []ports.SessionEvent{proposal("old")[0], proposal("new")[1]}
	for _, batch := range [][]ports.SessionEvent{proposal("new"), append([]ports.SessionEvent{accepted}, proposal("new")...), mixed, proposal("old")[:1]} {
		if err := s.CheckProposal(batch); !errors.Is(err, ports.ErrCorrupt) {
			t.Fatal("bad claim allowed before append", err)
		}
	}
	s.Inbox[0].Entry.Mode = ports.Steering
	if err := s.CheckProposal(proposal("old")); !errors.Is(err, ports.ErrCorrupt) {
		t.Fatal("steering opened a turn", err)
	}
}
