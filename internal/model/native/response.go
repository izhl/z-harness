package native

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/strictjson"
)

type chunk struct {
	ID      json.RawMessage `json:"id"`
	Error   json.RawMessage `json:"error"`
	Choices []struct {
		Index   int      `json:"index"`
		Message *message `json:"message"`
		Delta   *message `json:"delta"`
		Finish  string   `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		Prompt     *int            `json:"prompt_tokens"`
		Completion *int            `json:"completion_tokens"`
		Total      json.RawMessage `json:"total_tokens"`
	} `json:"usage"`
}

// 流式工具参数可能交错到达。只拼接片段，不在流结束前发布调用。
type partialCall struct {
	id, name, args strings.Builder
	isFunction     bool
}

type assembly struct {
	detectIncomplete bool
	detectOverflow   bool
	id               string
	delta            func(string) error
	reported         bool
	sinkErr          error
	finish           string
	text             strings.Builder
	hasTool          bool
	calls            map[int]*partialCall
	usage            ports.Usage
	hasUsage         bool
}

func decode(r io.Reader, stream bool) (ports.ModelResponse, error) {
	return decodeWithSink(r, stream, nil)
}

func decodeWithSink(r io.Reader, stream bool, delta func(string) error) (ports.ModelResponse, error) {
	a := assembly{delta: delta}
	return a.decode(r, stream)
}

func (a *assembly) decode(r io.Reader, stream bool) (ports.ModelResponse, error) {
	a.calls = make(map[int]*partialCall)
	if stream {
		if err := a.readStream(r); err != nil {
			return ports.ModelResponse{}, err
		}
	} else {
		data, err := io.ReadAll(r)
		if errors.Is(err, ports.ErrModelTooLarge) {
			return ports.ModelResponse{}, ports.ErrModelTooLarge
		}
		if err != nil || len(data) == 0 {
			return ports.ModelResponse{}, ports.ErrModelTruncated
		}
		if a.detectOverflow && contextError(data, true) {
			return ports.ModelResponse{}, ErrContextLength
		}
		if err := a.consume(data, false); err != nil {
			return ports.ModelResponse{}, err
		}
	}
	return a.result()
}

// SSE 的空行分隔事件，多行 data 之间补换行。仅闭合连接不足以证明响应完整。
func (a *assembly) readStream(r io.Reader) error {
	reader := bufio.NewReader(r)
	var event bytes.Buffer
	var errorEvent, consumed, overflow, done, named bool
	for {
		line, err := reader.ReadString('\n')
		if errors.Is(err, ports.ErrModelTooLarge) {
			return ports.ErrModelTooLarge
		}
		if err != nil {
			if overflow {
				if err == io.EOF && line == "" && event.Len() == 0 && !errorEvent {
					return ErrContextLength
				}
				return ports.ErrModelProtocol
			}
			if errorEvent {
				return ports.ErrModelProtocol
			}
			if value, ok := strings.CutPrefix(line, "data:"); ok {
				event.WriteString(value)
			}
			// 已有终态但缺 DONE，不能采信计量或把未闭合的 length 当作确定达限。
			if a.finish != "" {
				return ports.ErrModelTruncated
			}
			if a.hasTool {
				return ports.ErrToolArgsTruncated
			}
			if cause := interruptedTail(event.Bytes()); cause != nil {
				return cause
			}
			// 只有 Driver 知道已有内容是否持久提交，是否允许重试由其决定。
			return errors.Join(ports.ErrModelTransport, ports.ErrModelTruncated)
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if line == "" {
			if a.detectOverflow && !consumed && contextError(bytes.TrimSpace(event.Bytes()), true) {
				// Require a closed first event and a clean end, with at most
				// one optional DONE. A mixed or torn stream is ambiguous.
				consumed, overflow, errorEvent = true, true, false
				event.Reset()
				continue
			}
			if errorEvent {
				return ports.ErrModelProtocol
			}
			if event.Len() == 0 {
				continue
			}
			data := bytes.TrimSpace(event.Bytes())
			if overflow {
				if done || !bytes.Equal(data, []byte("[DONE]")) {
					return ports.ErrModelProtocol
				}
				done = true
				event.Reset()
				continue
			}
			consumed = true
			if bytes.Equal(data, []byte("[DONE]")) {
				return nil
			}
			if err := a.consume(data, true); err != nil {
				return err
			}
			event.Reset()
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		if a.detectOverflow && !consumed && field == "event" {
			if named || value != "" && value != "message" && value != "error" {
				consumed = true
			}
			named = true
		}
		if field == "event" && value == "error" {
			// 错误事件也要计入终止空行。只在事件闭合或流中断时确认协议错误。
			errorEvent = true
		}
		if overflow && field != "" && field != "data" {
			return ports.ErrModelProtocol
		}
		if field == "data" {
			event.WriteString(value)
			event.WriteByte('\n')
		}
	}
}

// 网络可能在一个 data 行中途断开。按 JSON 键检查尚未提交的事件，
// 防止把工具参数截断当成文本断流，也避免误判文本中引用的字段名称。
func interruptedTail(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var cause error
	for {
		token, err := dec.Token()
		if err != nil {
			return cause
		}
		key, ok := token.(string)
		if !ok || !bytes.HasPrefix(bytes.TrimLeft(raw[dec.InputOffset():], " \r\n\t"), []byte(":")) {
			continue
		}
		switch {
		case strings.EqualFold(key, "tool_calls"), strings.EqualFold(key, "function_call"):
			value, err := dec.Token()
			if err != nil {
				return ports.ErrModelTruncated
			}
			if value == json.Delim('[') {
				// More 在空数组和断在左括号时均返回 false，只有读到 ] 才能确认空数组。
				first, err := dec.Token()
				if err != nil {
					return ports.ErrModelTruncated
				}
				if first == json.Delim(']') {
					continue
				}
			}
			if value != nil {
				return ports.ErrToolArgsTruncated
			}
		case strings.EqualFold(key, "finish_reason"):
			value, _ := dec.Token()
			if value == "length" || value == "tool_calls" {
				cause = ports.ErrModelTruncated
			}
		}
	}
}

func (a *assembly) consume(data []byte, stream bool) error {
	var part chunk
	// 不能让第二个 finish_reason 覆盖已报告的截断。
	if !strictjson.ValidFold(data) || json.Unmarshal(data, &part) != nil || !absent(part.Error) {
		return ports.ErrModelProtocol
	}
	// 缺省标识沿用当前响应。显式 null、空串或冲突的标识不能关联本次计量。
	if part.ID != nil {
		var id string
		if json.Unmarshal(part.ID, &id) != nil || id == "" || a.id != "" && id != a.id {
			return ports.ErrModelProtocol
		}
		a.id = id
	}
	if u := part.Usage; u != nil {
		if a.hasUsage || stream && a.finish == "" && (len(part.Choices) != 1 || part.Choices[0].Finish == "") ||
			u.Prompt != nil && (*u.Prompt < 0 || *u.Prompt > 1<<30) ||
			u.Completion != nil && (*u.Completion < 0 || *u.Completion > 1<<30) {
			return ports.ErrModelProtocol
		}
		complete := u.Prompt != nil && u.Completion != nil
		if u.Total != nil {
			total, err := strconv.ParseInt(string(u.Total), 10, 64)
			if err != nil || total < 0 || complete && total != int64(*u.Prompt)+int64(*u.Completion) {
				return ports.ErrModelProtocol
			}
		}
		// 只有完整计量才可替代预算预留，部分缺失时由调用方保守结算。
		if complete {
			a.usage = ports.Usage{InputTokens: *u.Prompt, OutputTokens: *u.Completion}
		}
		a.hasUsage = true
	}
	// 末帧可以只携带用量，且必须位于唯一终态之后。
	if stream && a.finish != "" && len(part.Choices) == 0 && part.Usage != nil {
		return nil
	}
	if len(part.Choices) != 1 || part.Choices[0].Index != 0 || a.finish != "" {
		return ports.ErrModelProtocol
	}
	ch := part.Choices[0]
	if ch.Finish != "length" && ch.Finish != "" && ch.Finish != "tool_calls" && ch.Finish != "stop" {
		return ports.ErrModelProtocol
	}
	msg := ch.Message
	if stream {
		msg = ch.Delta
	}
	if msg == nil || (ch.Message != nil && ch.Delta != nil) || (msg.Role != "" && msg.Role != "assistant") {
		return ports.ErrModelProtocol
	}
	if !stream && ch.Finish == "" {
		return ports.ErrModelTruncated
	}
	// 截断内容不能发布。流仍须通过唯一终态、可选计量尾帧及 DONE 检查。
	a.finish = ch.Finish
	// length 帧本身可能首次出现工具。仅用于判断是否未完成，不发布调用。
	a.hasTool = a.hasTool || len(msg.ToolCalls) != 0 || !absent(msg.LegacyCall)
	if msg.Refusal != "" || !absent(msg.LegacyCall) {
		if a.finish == "" {
			return ports.ErrModelProtocol
		}
		a.sinkErr = ports.ErrModelProtocol
		return nil
	}
	if a.finish == "length" {
		// Preserve the original failure and metering even for malformed terminal calls.
		if a.detectIncomplete {
			a.sinkErr = a.collect(msg.ToolCalls, stream)
		}
		return nil
	}
	if err := a.collect(msg.ToolCalls, stream); err != nil {
		return err
	}
	if a.delta == nil {
		a.text.WriteString(msg.Content)
	} else if msg.Content != "" || (!a.reported && len(msg.ToolCalls) > 0) {
		// 本地拒绝后不再交付。仅在已收终态时继续核验受限的计量尾帧。
		a.sinkErr = a.delta(msg.Content)
		if a.sinkErr != nil && a.finish == "" {
			return a.sinkErr
		}
		a.reported = true
	}
	return nil
}

func (a *assembly) collect(calls []call, stream bool) error {
	for i, tc := range calls {
		if stream {
			if tc.Index == nil || *tc.Index < 0 {
				return ports.ErrModelProtocol
			}
			i = *tc.Index
		}
		if tc.Type != "" && tc.Type != "function" {
			return ports.ErrModelProtocol
		}
		entry := a.calls[i]
		if entry == nil {
			entry = new(partialCall)
			a.calls[i] = entry
		}
		if tc.Type == "function" {
			entry.isFunction = true
		}
		entry.id.WriteString(tc.ID)
		entry.name.WriteString(tc.Function.Name)
		entry.args.WriteString(tc.Function.Arguments)
	}
	return nil
}

// A length signal alone cannot distinguish a complete batch from a cut
// argument. Check for an unfinished object without repairing or exposing it.
// An early syntax error or a complete non-object is not a partial argument.
func (a *assembly) incomplete() bool {
	partial := false
	for _, tc := range a.calls {
		args := strings.TrimSpace(tc.args.String())
		if args == "" {
			if tc.id.Len() == 0 && tc.name.Len() == 0 && !tc.isFunction {
				return false
			}
			partial = true
			continue
		}
		if args[0] != '{' {
			return false
		}
		var raw json.RawMessage
		err := json.NewDecoder(strings.NewReader(args)).Decode(&raw)
		if errors.Is(err, io.ErrUnexpectedEOF) {
			partial = true
		} else if err != nil || len(raw) != len(args) {
			return false
		}
	}
	return partial
}

func absent(v json.RawMessage) bool { return len(v) == 0 || string(v) == "null" }

func (a *assembly) result() (ports.ModelResponse, error) {
	if a.finish == "" {
		return ports.ModelResponse{}, ports.ErrModelTruncated
	}
	// 此时完整文档或唯一终态与 DONE 已核验。内容失败仍须交回计量，
	// 不能把半组调用或失败正文作为可执行结果交给调用方。
	usageOnly := ports.ModelResponse{Usage: a.usage}
	if a.finish == "length" {
		if a.hasTool {
			if a.detectIncomplete && a.sinkErr == nil && a.incomplete() {
				usageOnly.FinishReason = "length"
			}
			return usageOnly, ports.ErrToolArgsTruncated
		}
		return usageOnly, ports.ErrModelOutputLimit
	}
	if (a.finish == "tool_calls") != (len(a.calls) > 0) {
		return usageOnly, ports.ErrModelProtocol
	}
	out := ports.ModelResponse{Content: a.text.String(), FinishReason: a.finish, Usage: a.usage}
	seen := make(map[string]bool)
	for i := 0; i < len(a.calls); i++ {
		tc := a.calls[i]
		if tc == nil || !tc.isFunction {
			return usageOnly, ports.ErrModelProtocol
		}
		id, name, args := tc.id.String(), tc.name.String(), json.RawMessage(tc.args.String())
		parsed, ok := strictjson.Parse(args)
		_, isObject := parsed.(map[string]any)
		if seen[id] || !validName(id) || !validName(name) || !ok || !isObject {
			return usageOnly, ports.ErrModelProtocol
		}
		seen[id] = true
		out.ToolCalls = append(out.ToolCalls, ports.ToolCall{ID: id, Name: name, Arguments: args})
	}
	if a.sinkErr != nil {
		return usageOnly, a.sinkErr
	}
	return out, nil
}
