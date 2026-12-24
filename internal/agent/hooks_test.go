package agent

import (
	"context"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func TestHookBackpressure(t *testing.T) {
	var hooks loopHooks
	entered, release := make(chan struct{}), make(chan struct{})
	if err := hooks.configure([]ports.LoopHook{{Observe: func(ctx context.Context, _ ports.HookEvent) error {
		close(entered)
		<-release
		return ctx.Err()
	}}}); err != nil {
		t.Fatal(err)
	}
	hooks.start()
	hooks.emit(ports.HookEvent{})
	<-entered
	for range 2 * hookQueueSize {
		hooks.emit(ports.HookEvent{})
	}
	if len(hooks.queue) != hookQueueSize {
		t.Fatal("unbounded queue")
	}
	done := make(chan struct{})
	go func() { hooks.close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Error("shutdown waited for a stuck observer")
	}
	close(release)
	<-hooks.done
}
