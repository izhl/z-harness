package native

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/izhl/z-harness/api/ports"
)

type chatRequest struct {
	Model         string          `json:"model"`
	Messages      []message       `json:"messages"`
	Tools         []tool          `json:"tools,omitempty"`
	MaxTokens     int             `json:"max_tokens,omitempty"`
	Stream        bool            `json:"stream"`
	StreamOptions map[string]bool `json:"stream_options,omitempty"`
}

type tool struct {
	Type     string     `json:"type"`
	Function definition `json:"function"`
}

type definition struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
}

type message struct {
	Role       string          `json:"role"`
	Content    string          `json:"content"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
	ToolCalls  []call          `json:"tool_calls,omitempty"`
	LegacyCall json.RawMessage `json:"function_call,omitempty"`
	Refusal    string          `json:"refusal,omitempty"`
}

type call struct {
	Index    *int     `json:"index,omitempty"`
	ID       string   `json:"id"`
	Type     string   `json:"type"`
	Function function `json:"function"`
}

type function struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

func object(b []byte) bool {
	return utf8.Valid(b) && json.Valid(b) && bytes.TrimSpace(b)[0] == '{'
}

func validName(s string) bool { return utf8.ValidString(s) && strings.TrimSpace(s) != "" }

func (c *Client) Prepare(ctx context.Context, req ports.ModelRequest) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(req.Messages) == 0 || req.MaxTokens < 0 {
		return nil, ports.ErrModelProtocol
	}
	body := chatRequest{Model: c.opts.Model, MaxTokens: req.MaxTokens, Stream: c.opts.Stream}
	if req.Feedback != nil {
		feedback := *req.Feedback
		if r := feedback.Repeat; r != nil {
			hint := fmt.Sprintf("TOOL_REPEAT tool=%s count=%d threshold=%d. Identical arguments and results. Try a different approach or explain the blocker.", r.Tool, r.Count, r.Threshold)
			body.Messages = append(body.Messages, message{Role: "system", Content: hint})
			feedback.Repeat = nil
		}
		b, err := json.Marshal(feedback)
		if err != nil {
			return nil, ports.ErrModelProtocol
		}
		report := "Resource report " + string(b)
		if req.Feedback.CorrectTruncated {
			report += "\nOutput limit interrupted the last tool batch. None ran. Send a shorter, complete request for remaining work only."
		}
		body.Messages = append(body.Messages, message{Role: "developer", Content: report})
	}
	if c.opts.Stream {
		body.StreamOptions = map[string]bool{"include_usage": true}
	}
	for _, m := range req.Messages {
		switch m.Role {
		case "user", "system", "developer", "assistant", "tool":
		default:
			return nil, ports.ErrModelProtocol
		}
		if !utf8.ValidString(m.Content) || (m.Role == "tool") != (m.ToolCallID != "") || (m.Role != "assistant" && len(m.ToolCalls) > 0) ||
			(m.Role == "tool" && !validName(m.ToolCallID)) {
			return nil, ports.ErrModelProtocol
		}
		msg := message{Role: m.Role, Content: m.Content, ToolCallID: m.ToolCallID}
		for _, tc := range m.ToolCalls {
			if !validName(tc.ID) || !validName(tc.Name) || !object(tc.Arguments) {
				return nil, ports.ErrModelProtocol
			}
			msg.ToolCalls = append(msg.ToolCalls, call{ID: tc.ID, Type: "function", Function: function{Name: tc.Name, Arguments: string(tc.Arguments)}})
		}
		body.Messages = append(body.Messages, msg)
	}
	seen := make(map[string]bool)
	for _, t := range req.Tools {
		if !validName(t.Name) || !utf8.ValidString(t.Description) || seen[t.Name] || !object(t.Schema) {
			return nil, ports.ErrModelProtocol
		}
		seen[t.Name] = true
		body.Tools = append(body.Tools, tool{Type: "function", Function: definition{Name: t.Name, Description: t.Description, Parameters: t.Schema}})
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, ports.ErrModelProtocol
	}
	return payload, ctx.Err()
}
