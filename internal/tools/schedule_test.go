package tools

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func TestParallelBarriersAndOrderedResults(t *testing.T) {
	read, barrier := example("read"), example("exclusive")
	read.ParallelSafe, barrier.ParallelSafe, barrier.Exclusive = true, true, true
	r := mustRegister(t, allow, read, barrier)
	calls := []ports.ToolCall{call("read"), call("read"), call("read"), call("exclusive"), call("read")}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	third := make(chan struct{})
	var active, finished atomic.Int32
	results := r.Schedule(ctx, calls, 2, func(ctx context.Context, i int, c ports.ToolCall) (string, error) {
		if n := active.Add(1); n > 2 {
			t.Errorf("exceeded parallelism limit with %d active calls", n)
		}
		defer active.Add(-1)
		defer finished.Add(1)
		switch i {
		case 0:
			select {
			case <-third:
			case <-ctx.Done():
				t.Error("parallel pool stalled")
			}
		case 1:
			return "", ports.ErrToolFailed
		case 2:
			close(third)
		case 3, 4:
			if active.Load() != 1 || int(finished.Load()) != i || calls[i].Name != c.Name {
				t.Errorf("crossed exclusive barrier at %d", i)
			}
		}
		return strconv.Itoa(i), nil
	})
	if len(results) != len(calls) {
		t.Fatal("missing results")
	}
	for i, got := range results {
		want := Result{Content: strconv.Itoa(i)}
		if i == 1 {
			want = Result{Err: ports.ErrToolFailed}
		}
		if got != want {
			t.Errorf("result %d = %+v, want %+v", i, got, want)
		}
	}
}

func TestScheduleCancelSkipsPendingCalls(t *testing.T) {
	read := example("read")
	read.ParallelSafe = true
	r := mustRegister(t, allow, read, example("exclusive"))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := []ports.ToolCall{call("read"), call("read"), call("exclusive"), call("missing"), call("read")}
	invocations := 0
	results := r.Schedule(ctx, calls, 1, func(context.Context, int, ports.ToolCall) (string, error) {
		invocations++
		cancel()
		return "completed", nil
	})
	if invocations != 1 || results[0].Content != "completed" {
		t.Fatalf("unexpected invocations %d or lost first result", invocations)
	}
	for _, got := range results[1:] {
		if got.Err != context.Canceled {
			t.Errorf("pending call = %+v", got)
		}
	}
}
