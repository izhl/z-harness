//go:build linux || darwin

package main

import (
	"bytes"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/sessionlog/jsonl"
)

func TestLiveFailedFollowUp(t *testing.T) {
	binary := buildCLI(t)
	for _, mode := range []string{"task", "goal"} {
		t.Run(mode, func(t *testing.T) {
			gate := make(chan struct{})
			s := compactScenario(t, true, func(w http.ResponseWriter, n int, _ []byte, _ []ports.Message) {
				switch n {
				case 2:
					io.WriteString(w, measured(streamCalls(tool("fresh", "read", `{"path":"item"}`)), true))
					return
				case 3:
					io.WriteString(w, measured(streamEnd, true))
					return
				}
				if n != 1 {
					t.Error("unexpected dispatch")
					return
				}
				io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"prefix\"}}]}\n\n")
				w.(http.Flusher).Flush()
				select {
				case <-gate:
				case <-time.After(15 * time.Second):
					t.Error("missing queue acknowledgement")
					return
				}
				io.WriteString(w, measured(strings.Replace(streamEnd, "stop", "length", 1), true))
			})
			flags := []string{"--require", "read:item"}
			if mode == "goal" {
				flags = append(flags, "--goal")
			}
			s.flags = append(s.flags, flags...)
			p := launchCLI(t, binary, append(s.flags, "--live", "--prompt", "first")...)
			p.until("prefix")
			p.send("/follow second")
			p.until(`"type":"queued"`)
			close(gate)
			p.finish(false)
			if bytes.Contains(p.out.Bytes(), []byte("discard_token")) {
				t.Fatal("control exposed in live report")
			}
			first := s.taskReplay(binary, flags...)
			if first.Status != ports.Failed || first.Task.Failure != "output_truncated" || len(first.Inbox) != 1 {
				t.Fatal("missing queued input after truncation", first.Status, first.Task.Failure)
			}
			target := first.Inbox[0].ID
			if target == "" || first.Inbox[0].Entry.Mode != ports.FollowUp || first.Receipts[target].Ack != "accepted" ||
				first.Receipts[first.Task.ID].Status != ports.Failed || first.Task.ToolDispatches != 0 || len(first.Task.Attempts) != 1 {
				t.Fatal("unexpected initial queue or dispatch history")
			}
			// A binding failure used to pass the unchanged-queue check.
			rejected := func(before taskReplay, extra ...string) {
				t.Helper()
				args := append(s.flags, "--action", "resume")
				out, err := exec.CommandContext(t.Context(), binary, append(args, extra...)...).Output()
				if _, failed := err.(*exec.ExitError); !failed || len(out) != 0 || !reflect.DeepEqual(before, s.taskReplay(binary, flags...)) || s.requests.Load() != 1 {
					t.Fatal("expected early refusal without report or session changes")
				}
			}
			rejected(first, "--stream=false")
			before := first
			var epoch ports.LeaseEpoch
			for range 2 {
				report := s.process(binary, false, "--action", "resume")
				v := s.taskReplay(binary, flags...)
				if report.Session != first.SessionID || report.Status != ports.Failed || report.Discard != string(target) ||
					report.Completion == nil || report.Completion.Reason != first.Task.Failure ||
					!reflect.DeepEqual(report.Task, first.Task) || report.LastSeq != v.LastSeq || v.LastSeq != before.LastSeq+2 {
					t.Fatal("missing failed resume report or wrong cursor", before.LastSeq, report.LastSeq, v.LastSeq)
				}
				epoch = checkResumeLease(t, s.dir, before.LastSeq, epoch)
				t.Logf("failed resume tail=%d->%d epoch=%d requests=%d tools=%d", before.LastSeq, v.LastSeq, epoch, s.requests.Load(), v.Task.ToolDispatches)
				before.LastSeq = v.LastSeq
				if !reflect.DeepEqual(v, before) || s.requests.Load() != 1 {
					t.Fatal("resume changed failed task, receipts or queue")
				}
			}
			pending := s.process(binary, true, "--action", "pending")
			if pending.Discard != string(target) || pending.Cancel != "" {
				t.Fatal("no discard target after two resumes")
			}
			s.process(binary, false, "--action", "cancel", "--token", pending.Discard)
			s.process(binary, true, "--action", "discard", "--token", pending.Discard)
			v := s.taskReplay(binary, flags...)
			s.process(binary, false, "--action", "discard", "--token", pending.Discard)
			if v.Status != first.Status || v.ChargedTokens != first.ChargedTokens || v.Receipts[first.Task.ID] != first.Receipts[first.Task.ID] ||
				len(v.Inbox) != 0 || v.Receipts[target].Status != ports.Canceled || v.Receipts[target].Ack != "executed" ||
				s.requests.Load() != 1 || s.taskReplay(binary, flags...).LastSeq != v.LastSeq {
				t.Fatal("stale discard or lost outcome")
			}
			if mode == "goal" {
				rejected(v, "--prompt", "fresh")
			} else {
				writeFixture(t, s.work, "item", "fresh")
				r := s.process(binary, true, "--action", "resume", "--prompt", "fresh")
				next := s.taskReplay(binary, flags...)
				if r.Status != ports.Completed || r.LastSeq != next.LastSeq || next.Completion.Status != "completed" ||
					next.Task.ID == first.Task.ID || next.Task.ToolDispatches != 1 || len(next.Inbox) != 0 ||
					next.Receipts[target] != v.Receipts[target] || next.Receipts[first.Task.ID] != first.Receipts[first.Task.ID] || s.requests.Load() != 3 {
					t.Fatal("new task did not complete independently")
				}
			}
			t.Logf("status=%s reason=%s requests=%d inbox=1->0 target=executed/canceled", v.Status, v.Task.Failure, s.requests.Load())
		})
	}
}

// Progress omits lease events. Inspect the committed batches at the previous
// replay cursor to distinguish a real takeover from an early refusal.
func checkResumeLease(t *testing.T, dir string, after ports.EventSeq, previous ports.LeaseEpoch) ports.LeaseEpoch {
	t.Helper()
	store, err := jsonl.New(filepath.Join(dir, "data"), filepath.Join(dir, "keys"))
	if err != nil {
		t.Fatal(err)
	}
	r, err := store.OpenRead(t.Context(), "local", "sample")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(t.Context())
	batches, err := r.ReadBatches(t.Context(), after, 3)
	if err != nil || len(batches) != 2 || len(batches[0].Events) != 1 || len(batches[1].Events) != 1 {
		t.Fatal("unexpected recovery batches", err)
	}
	acquire, release := batches[0].Events[0], batches[1].Events[0]
	if acquire.Type != "session/lease-acquired" || release.Type != "session/lease-released" || acquire.Seq != after+1 || release.Seq != after+2 ||
		acquire.LeaseEpoch <= previous || release.LeaseEpoch != acquire.LeaseEpoch {
		t.Fatal("missing lease handoff")
	}
	return acquire.LeaseEpoch
}
