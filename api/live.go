package api

import (
	"context"

	"github.com/izhl/z-harness/api/ports"
)

// LiveRuntime is an optional capability of the built-in runtime. Queue accepts
// new steering and follow-ups only during an open turn, including approval pauses.
// Retrying an accepted ID with the same filtered entry returns its current
// receipt even after the turn ends. Different input yields ErrCommandConflict.
// Even retries require a writable runtime with compatible bindings and read
// authorization. Replay can succeed on a read-only runtime where Queue returns
// ports.ErrSessionReadOnly. An incompatible profile yields ports.ErrBinding.
// CancelActive targets the current local execution. Use CancelPaused for a
// durable pause. WaitIdle waits for the current local queue runner to return.
// Progress reads a verified session suffix without acquiring a writer.
type LiveRuntime interface {
	Runtime
	Queue(context.Context, ports.TenantID, ports.SessionID, ports.CommandID, ports.InboxEntry) (ports.CommandReceipt, error)
	CancelActive(context.Context, ports.TenantID, ports.SessionID, ports.CommandID) error
	WaitIdle(context.Context, ports.TenantID, ports.SessionID) error
	Progress(context.Context, ports.TenantID, ports.SessionID, ports.EventSeq) (ports.ProgressPage, error)
}
