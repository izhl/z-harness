package event

import (
	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/strictjson"
)

// ObservationKey excludes the pairing ID. Parse keeps json.Number and array
// order, then Digest encodes object members in sorted order.
func ObservationKey(call ports.ToolCall, result string) string {
	// Stay within the tool input and output limits even during replay.
	if len(call.Arguments) > 1<<20 || len(result) > 1<<20 || result == "" {
		return ""
	}
	value, ok := strictjson.Parse(call.Arguments)
	args, object := value.(map[string]any)
	if !ok || !object {
		return ""
	}
	return Digest([]any{call.Name, args, result})
}
