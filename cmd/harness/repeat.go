package main

import (
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/izhl/z-harness/api/ports"
)

// Only complete workspace snapshots and completed formatter invocations
// qualify. Missing files, policy messages and clipped diffs are inconclusive.
func comparableObservation(tool, result string) bool {
	switch tool {
	case "read":
		var file struct {
			Revision string  `json:"revision"`
			Content  *string `json:"content"`
		}
		if json.Unmarshal([]byte(result), &file) != nil || file.Content == nil || len(file.Revision) != 64 {
			return false
		}
		_, err := hex.DecodeString(file.Revision)
		return err == nil
	case "check":
		header, _, ok := strings.Cut(result, "\n")
		code, matched := strings.CutPrefix(header, "gofmt -d exit ")
		_, err := strconv.ParseUint(code, 10, 8)
		return ok && matched && err == nil && !strings.HasSuffix(result, "\n[output truncated]")
	}
	return false
}

type repeatNotice struct {
	Code string         `json:"code"`
	Seq  ports.EventSeq `json:"seq"`
	ports.ToolRepeat
}

// Observe runs under the writer lock. Leave I/O to the console or to the
// command after shutdown. Replay never invokes this observer.
type repeatNotices chan repeatNotice

func (q repeatNotices) Observe(o ports.Observation) {
	if o.Repeat != nil {
		select {
		case q <- repeatNotice{"TOOL_REPEAT", o.Seq, *o.Repeat}:
		default:
		}
	}
}

func (q repeatNotices) flush(enc *json.Encoder) {
	for len(q) > 0 {
		_ = enc.Encode(<-q)
	}
}
