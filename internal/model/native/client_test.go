package native

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

const answer = `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":3}}`

func newClient(t *testing.T, opts ports.HTTPOptions, h http.HandlerFunc) *Client {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	opts.Endpoint = s.URL + "/v1/chat/completions"
	opts.Model = "chat"
	opts.Timeout = 3 * time.Second
	c, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func started() error { return nil }

func TestEndpoint(t *testing.T) {
	for _, u := range []string{"http://example.org/v1", "http://localhost.invalid/v1", "https://name:pass@host/path", "https://host/path#frag", "/api", "https://host", "file:///foo"} {
		if _, err := New(ports.HTTPOptions{Endpoint: u, Model: "m"}); !errors.Is(err, ports.ErrModelProtocol) {
			t.Errorf("accepted %q", u)
		}
	}
	for _, u := range []string{"https://example.org/v1", "http://localhost:9090/test", "http://127.0.0.1/v1", "http://[::1]/api"} {
		if _, err := New(ports.HTTPOptions{Endpoint: u, Model: "m"}); err != nil {
			t.Errorf("rejected %q: %v", u, err)
		}
	}
}

func TestPrepareSend(t *testing.T) {
	var keyCalls, starts int
	got := make(chan []byte, 1)
	headersRead := make(chan struct{})
	c := newClient(t, ports.HTTPOptions{APIKey: func(context.Context) (string, error) { keyCalls++; return "secret", nil }},
		func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("Content-Type") != "application/json" {
				t.Error("unexpected request")
			}
			data, _ := io.ReadAll(r.Body)
			got <- data
			w.Header().Set("Content-Type", "application/json")
			w.(http.Flusher).Flush()
			select {
			case <-headersRead:
				fmt.Fprint(w, answer)
			case <-r.Context().Done():
				t.Error("body requested before onStart")
			}
		})
	input := ports.ModelRequest{MaxTokens: 10,
		Messages: []ports.Message{
			{Role: "user", Content: "hello"},
			{Role: "assistant", ToolCalls: []ports.ToolCall{{ID: "1", Name: "lookup", Arguments: json.RawMessage(`{"n":9007199254740993}`)}}},
			{Role: "tool", ToolCallID: "1", Content: "ok"},
		},
		Tools: []ports.ToolDefinition{{Name: "lookup", Schema: json.RawMessage(`{"type":"object","required":["n"],"properties":{"n":{"type":"integer","minimum":9007199254740993}}}`)}},
	}
	payload, err := c.Prepare(t.Context(), input)
	if err != nil || keyCalls != 0 || bytes.Contains(payload, []byte("secret")) {
		t.Fatalf("prepare: %s %v", payload, err)
	}
	var parsed chatRequest
	if json.Unmarshal(payload, &parsed) != nil || parsed.Model != "chat" || parsed.MaxTokens != 10 || parsed.Messages[2].ToolCallID != "1" ||
		parsed.Messages[1].ToolCalls[0].Function.Arguments != string(input.Messages[1].ToolCalls[0].Arguments) ||
		!bytes.Equal(parsed.Tools[0].Function.Parameters, input.Tools[0].Schema) {
		t.Fatalf("request changed: %s", payload)
	}
	resp, err := c.Send(t.Context(), payload, func() error { starts++; close(headersRead); return nil })
	if err != nil || resp.Content != "ok" || resp.Usage != (ports.Usage{InputTokens: 4, OutputTokens: 3}) || starts != 1 || keyCalls != 1 || !bytes.Equal(<-got, payload) {
		t.Fatalf("send: %#v %v, starts=%d keys=%d", resp, err, starts, keyCalls)
	}
}

func TestPrepareRejectsAmbiguity(t *testing.T) {
	c, err := New(ports.HTTPOptions{Endpoint: "https://example.org/v1/chat/completions", Model: "chat"})
	if err != nil {
		t.Fatal(err)
	}
	msg := []ports.Message{{Role: "user", Content: "hi"}}
	def := ports.ToolDefinition{Name: "lookup", Schema: json.RawMessage(`{"type":"object","additionalProperties":false}`)}
	req := ports.ModelRequest{Messages: msg, Tools: []ports.ToolDefinition{def}}
	before, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.Tools[0].Schema = json.RawMessage(`{"type":"object","additionalProperties":true}`)
	after, err := c.Prepare(t.Context(), req)
	if err != nil || bytes.Equal(before, after) {
		t.Fatalf("schema not reflected: %s, %s, %v", before, after, err)
	}
	for _, invalid := range []ports.ModelRequest{
		{},
		{Messages: msg, Tools: []ports.ToolDefinition{def, req.Tools[0]}},
		{Messages: msg, Tools: []ports.ToolDefinition{{Name: "lookup", Schema: json.RawMessage("[]")}}},
		{Messages: []ports.Message{{Role: "untrusted"}}},
		{Messages: []ports.Message{{Role: "tool"}}},
		{Messages: []ports.Message{{Role: "user", Content: "\xff"}}},
		{Messages: []ports.Message{{Role: "assistant", ToolCalls: []ports.ToolCall{{ID: "a", Name: "lookup"}}}}},
	} {
		if _, err := c.Prepare(t.Context(), invalid); !errors.Is(err, ports.ErrModelProtocol) {
			t.Errorf("accepted %+v", invalid)
		}
	}
}

func TestPartialUsageIsUnknown(t *testing.T) {
	out, err := decode(strings.NewReader(strings.Replace(answer, `"prompt_tokens":4,`, "", 1)), false)
	if err != nil || out.Usage != (ports.Usage{}) {
		t.Fatal(out, err)
	}
}

// 兼容省略标识的提供方。显式无效标识或互相矛盾的声明不能作为结算依据。
func TestResponseAttribution(t *testing.T) {
	const id = `"id":"one",`
	const text = `"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]`
	const usage = `"usage":{"prompt_tokens":4,"completion_tokens":3,"total_tokens":7}`
	frame := func(fields string) string { return "data: {" + fields + "}\n\n" }
	end := frame(id + text)
	tail := frame(id + usage)
	for _, tc := range []struct {
		name, body    string
		stream, valid bool
	}{
		{"omitted", frame(text) + frame(usage), true, true},
		{"terminal_only", end + frame(usage), true, true},
		{"tail_only", frame(text) + tail, true, true},
		{"same_frame", frame(id + text + "," + usage), true, true},
		{"early_conflict", frame(`"id":"other","choices":[{"delta":{}}]`) + end + tail, true, false},
		{"null_terminal", frame(`"id":null,`+text) + tail, true, false},
		{"null_tail", end + frame(`"id":null,`+usage), true, false},
		{"number", end + frame(`"id":1,`+usage), true, false},
		{"duplicate_id", end + frame(id+id+usage), true, false},
		{"null_total", end + strings.Replace(tail, ":7", ":null", 1), true, false},
		{"document", answer, false, true},
		{"null_document", `{"id":null,` + answer[1:], false, false},
		{"empty_document", `{"id":"",` + answer[1:], false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := tc.body
			if tc.stream {
				body += "data: [DONE]\n\n"
			}
			got, err := decode(strings.NewReader(body), tc.stream)
			if tc.valid {
				if err != nil || got.Content != "ok" || got.Usage != (ports.Usage{InputTokens: 4, OutputTokens: 3}) {
					t.Fatal(got, err)
				}
			} else if !errors.Is(err, ports.ErrModelProtocol) || !reflect.DeepEqual(got, ports.ModelResponse{}) {
				t.Fatal(got, err)
			}
		})
	}
}

func TestStream(t *testing.T) {
	c := newClient(t, ports.HTTPOptions{Stream: true}, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"choices":[{"delta":{"role":"assistant","content":"查","tool_calls":[{"index":1,"id":"b","type":"function","function":{"name":"fetch","arguments":"{"}}]}}]}`,
			`{"choices":[{"delta":{"content":"询","tool_calls":[{"index":0,"id":"a","type":"function","function":{"name":"get","arguments":"{\"x\":"}},{"index":1,"function":{"arguments":"}"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"12}"}}]},"finish_reason":"tool_calls"}]}`,
			`{"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":8}}`,
			"[DONE]",
		}
		fmt.Fprint(w, ": ping\r\n\r\n")
		for _, frame := range frames {
			fmt.Fprintf(w, "data: %s\r\n\r\n", frame)
			w.(http.Flusher).Flush()
		}
	})
	payload, err := c.Prepare(t.Context(), ports.ModelRequest{Messages: []ports.Message{{Role: "user", Content: "查询"}}})
	if err != nil || !bytes.Contains(payload, []byte(`"stream":true`)) || !bytes.Contains(payload, []byte(`"include_usage":true`)) {
		t.Fatal(string(payload), err)
	}
	got, err := c.Send(t.Context(), payload, started)
	want := ports.ModelResponse{Content: "查询", ToolCalls: []ports.ToolCall{
		{ID: "a", Name: "get", Arguments: json.RawMessage(`{"x":12}`)},
		{ID: "b", Name: "fetch", Arguments: json.RawMessage(`{}`)},
	}, FinishReason: "tool_calls", Usage: ports.Usage{InputTokens: 7, OutputTokens: 8}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%#v %v", got, err)
	}
}

func TestIncompleteResponseNeverExposesCalls(t *testing.T) {
	const call = `{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"1","type":"function","function":{"name":"tool","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`
	const done = "\n\ndata: [DONE]\n\n"
	for name, input := range map[string]string{
		"missing_done":   "data: " + call + "\n\n",
		"after_finish":   "data: " + call + "\n\ndata: " + call + done,
		"length":         "data: " + strings.Replace(call, `"finish_reason":"tool_calls"`, `"finish_reason":"length"`, 1) + done,
		"no_finish":      "data: " + strings.Replace(call, `"finish_reason":"tool_calls"`, `"finish_reason":null`, 1) + done,
		"stop_with_tool": "data: " + strings.Replace(call, `"finish_reason":"tool_calls"`, `"finish_reason":"stop"`, 1) + done,
		"sparse":         "data: " + strings.Replace(call, `"index":0`, `"index":1000000000`, 1) + done,
		"partial_args":   "data: " + strings.Replace(call, "{}", "{", 1) + done,
		"provider_error": "data: " + call + "\n\ndata: {\"error\":{\"message\":\"secret\"}}" + done,
	} {
		t.Run(name, func(t *testing.T) {
			out, err := decode(strings.NewReader(input), true)
			if err == nil || strings.Contains(err.Error(), "secret") || !reflect.DeepEqual(out, ports.ModelResponse{}) {
				t.Fatalf("unsafe response: %#v %v", out, err)
			}
		})
	}
	for _, input := range []string{
		answer + "{}",
		strings.Replace(answer, `"finish_reason"`, `"FINISH_REASON":"length","finish_reason"`, 1),
		strings.Replace(answer, "stop", "length", 1),
		strings.Replace(answer, "stop", "content_filter", 1),
		strings.Replace(answer, "stop", "tool_calls", 1),
		strings.Replace(answer, `"prompt_tokens":4`, `"prompt_tokens":-4`, 1),
	} {
		if _, err := decode(strings.NewReader(input), false); err == nil {
			t.Errorf("accepted %q", input)
		}
	}
}

func TestHTTPFailureDoesNotRedirectRetryOrLeak(t *testing.T) {
	for _, status := range []int{302, 307, 429, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var requests atomic.Int32
			var starts int
			c := newClient(t, ports.HTTPOptions{}, func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Header().Set("Location", "/token-secret")
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(status)
				fmt.Fprint(w, "secret")
			})
			_, err := c.Send(t.Context(), json.RawMessage("{}"), func() error { starts++; return nil })
			var e *ports.ModelHTTPError
			if !errors.As(err, &e) || e.StatusCode != status || strings.Contains(err.Error(), "secret") || starts != 1 || requests.Load() != 1 {
				t.Errorf("err=%v starts=%d requests=%d", err, starts, requests.Load())
			}
		})
	}
}

func TestSendAborts(t *testing.T) {
	c := newClient(t, ports.HTTPOptions{MaxResponseBytes: 32}, func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush()
		fmt.Fprint(w, answer)
	})
	payload := json.RawMessage("{}")
	if _, err := c.Send(t.Context(), payload, started); !errors.Is(err, ports.ErrModelTooLarge) {
		t.Fatal(err)
	}
	rejected := errors.New("persistence failed")
	if _, err := c.Send(t.Context(), payload, func() error { return rejected }); !errors.Is(err, rejected) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := c.Send(ctx, payload, func() error { cancel(); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	c.opts.APIKey = func(context.Context) (string, error) { return "", errors.New("secret") }
	if _, err := c.Send(t.Context(), payload, started); err != ports.ErrModelCredential {
		t.Fatal(err)
	}
}

func gzipBytes(t *testing.T, text string, level int) []byte {
	t.Helper()
	var compressed bytes.Buffer
	w, err := gzip.NewWriterLevel(&compressed, level)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.WriteString(w, text); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	return compressed.Bytes()
}

// 已声明的编码长度、分块传输中的实际读量、解压后的长度分别受限。
func TestGzipBodyLimits(t *testing.T) {
	const overflow = `{"error":{"code":"context_length_exceeded"}}`
	padded := answer + strings.Repeat(" ", 4096)
	for _, tc := range []struct {
		name, body string
		status     int
		chunked    bool
		limit      int
		want       error
	}{
		{"encoded", answer, 200, true, len(answer), ports.ErrModelTooLarge},
		{"header", answer, 200, true, 6, ports.ErrModelTooLarge},
		{"decoded", padded, 200, false, len(padded) - 1, ports.ErrModelTooLarge},
		{"decoded_chunked", padded, 200, true, len(padded) - 1, ports.ErrModelTooLarge},
		{"exact", padded, 200, true, len(padded), nil},
		{"context", overflow, 400, false, 512, ErrContextLength},
		{"bad_request", overflow, 400, true, 8, nil},
		{"entity_too_large", overflow, 413, false, 8, nil},
		{"unknown_length", overflow, 429, true, 8, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			level := gzip.DefaultCompression
			if tc.body == answer {
				level = gzip.NoCompression
			}
			compressed := gzipBytes(t, tc.body, level)
			c := newClient(t, ports.HTTPOptions{MaxResponseBytes: int64(tc.limit)}, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.WriteHeader(tc.status)
				if tc.chunked {
					w.(http.Flusher).Flush()
				}
				w.Write(compressed)
			})
			var text string
			got, err := c.SendDeltas(t.Context(), json.RawMessage("{}"), started, func(s string) error { text += s; return nil })
			if tc.status != 200 {
				var httpErr *ports.ModelHTTPError
				if !errors.As(err, &httpErr) || httpErr.StatusCode != tc.status ||
					errors.Is(err, ports.ErrModelTooLarge) || errors.Is(err, ErrContextLength) != (tc.want == ErrContextLength) {
					t.Fatal(err)
				}
			} else if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			if err == nil && (text != "ok" || got.Usage.InputTokens != 4) || err != nil && (text != "" || got.Usage != (ports.Usage{})) {
				t.Fatal(text, got, err)
			}
		})
	}
}

// gzip 尾部越界时，合法的前缀可以交付，但已缓冲的 DONE 不能证实最终计量。
func TestGzipStreamTrailer(t *testing.T) {
	body := "data: " + strings.Replace(answer, `"message"`, `"delta"`, 1) + "\n\ndata: [DONE]\n\n"
	wire := gzipBytes(t, body, gzip.NoCompression)
	for _, tc := range []struct {
		name    string
		limit   int
		want    error
		charged int
	}{
		{"exact", len(wire), nil, 4},
		{"trailer", len(wire) - 1, ports.ErrModelTooLarge, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newClient(t, ports.HTTPOptions{Stream: true, MaxResponseBytes: int64(tc.limit)}, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.(http.Flusher).Flush()
				w.Write(wire)
			})
			var text string
			got, err := c.SendDeltas(t.Context(), json.RawMessage("{}"), started, func(s string) error { text += s; return nil })
			if !errors.Is(err, tc.want) || text != "ok" || got.Usage.InputTokens != tc.charged {
				t.Fatal(got, text, err)
			}
		})
	}
}

func TestExplicitWindowRejection(t *testing.T) {
	const signal = `{"error":{"type":"invalid_request_error","code":"context_length_exceeded","message":"HIDDEN","param":null}}`
	const first = "data: " + signal + "\n\n"
	const delta = "data: " + `{"choices":[{"delta":{"role":"assistant"}}]}` + "\n\n"
	for i, tc := range []struct {
		status       int
		body         string
		stream, want bool
	}{
		{200, signal, false, true}, {400, signal, false, true}, {413, signal, false, true},
		{413, "", false, false}, {429, signal, false, false}, {500, signal, false, false}, {400, `{"error":{"message":"context_length_exceeded"}}`, false, false},
		{400, signal[:len(signal)-1] + `,"choices":[]}`, false, false},
		{200, signal[:len(signal)-1] + `,"usage":{}}`, false, false},
		{200, strings.Replace(signal, "\"code\"", "\"CODE\":null,\"code\"", 1), false, false},
		{200, signal + signal, false, false}, {200, first, true, true}, {200, "event: error\n" + first + "data: [DONE]\n\n", true, true},
		{200, delta + first, true, false}, {200, first + delta, true, false}, {200, "event: refusal\n" + first, true, false}, {200, first + first, true, false}, {200, strings.TrimSuffix(first, "\n"), true, false},
		{200, "data: " + `{"choices":[{"delta":{"refusal":"no"},"finish_reason":"stop"}]}` + "\n\n" + first, true, false},
		{200, "data: " + `{"choices":[{"delta":{},"finish_reason":"length"}]}` + "\n\n" + first, true, false},
	} {
		client := newClient(t, ports.HTTPOptions{Stream: tc.stream}, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
			io.WriteString(w, tc.body)
		})
		client.DetectOverflow = true
		_, err := client.Send(t.Context(), json.RawMessage("{}"), func() error { return nil })
		if err == nil || errors.Is(err, ErrContextLength) != tc.want || strings.Contains(err.Error(), "HIDDEN") {
			t.Errorf("case %d wrong rejection %T", i, err)
		}
	}
}

func TestStreamJSONRejection(t *testing.T) {
	const signal = `{"error":{"code":"context_length_exceeded"}}`
	const media = "application/json; charset=utf-8"
	oversized := signal + strings.Repeat(" ", 64<<10)
	for _, tc := range []struct {
		media, body string
		want        error
	}{
		{media, signal, ErrContextLength},
		{"Application/JSON", signal, ErrContextLength},
		{"application/json; broken", signal, ports.ErrModelTransport},
		{"text/event-stream", signal, ports.ErrModelTransport},
		{media, answer, ports.ErrModelProtocol},
		{media, signal + signal, ports.ErrModelProtocol},
		{media, signal[:len(signal)-1], ports.ErrModelProtocol},
		{media, signal[:len(signal)-1] + `,"choices":[]}`, ports.ErrModelProtocol},
		{media, signal[:len(signal)-1] + `,"usage":{}}`, ports.ErrModelProtocol},
		{media, strings.Replace(signal, `"code"`, `"CODE":null,"code"`, 1), ports.ErrModelProtocol},
		{media, strings.Replace(signal, `"code"`, `"message"`, 1), ports.ErrModelProtocol},
		{media, strings.Replace(signal, `"code"`, `"extra":1,"code"`, 1), ports.ErrModelProtocol},
		{media, oversized, ports.ErrModelTooLarge},
	} {
		c := newClient(t, ports.HTTPOptions{Stream: true}, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", tc.media)
			io.WriteString(w, tc.body)
		})
		c.DetectOverflow = true
		got, err := c.SendDeltas(t.Context(), json.RawMessage("{}"), started, func(string) error { t.Fatal("unexpected delta"); return nil })
		if !errors.Is(err, tc.want) || errors.Is(err, ErrContextLength) != (tc.want == ErrContextLength) ||
			errors.Is(err, ports.ErrModelTransport) != (tc.want == ports.ErrModelTransport) || !reflect.DeepEqual(got, ports.ModelResponse{}) {
			t.Errorf("stream rejection got %T, want %v", err, tc.want)
		}
	}
	for _, body := range []string{signal, oversized} {
		wire := gzipBytes(t, body, gzip.DefaultCompression)
		for _, limit := range []int{len(wire) - 1, len(wire)} {
			c := newClient(t, ports.HTTPOptions{Stream: true, MaxResponseBytes: int64(limit)}, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", media)
				w.Header().Set("Content-Encoding", "gzip")
				w.(http.Flusher).Flush()
				w.Write(wire)
			})
			c.DetectOverflow = true
			_, err := c.Send(t.Context(), json.RawMessage("{}"), started)
			want := ports.ErrModelTooLarge
			if body == signal && limit == len(wire) {
				want = ErrContextLength
			}
			if !errors.Is(err, want) || errors.Is(err, ErrContextLength) != (want == ErrContextLength) {
				t.Fatal("gzip boundary", limit, err)
			}
		}
	}
}
