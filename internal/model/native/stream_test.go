package native

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/izhl/z-harness/api/ports"
)

func TestErrorEventBoundary(t *testing.T) {
	const first = `data: {"choices":[{"delta":{"content":"ok"}}]}` + "\r\n\r\n"
	const body = first + "event: error\r\ndata: private\r\n\r\n"
	for _, tc := range []struct {
		name  string
		limit int
		split bool
		want  error
	}{
		{"exact", len(body), false, ports.ErrModelProtocol},
		{"prefetch", len(body) - 1, false, ports.ErrModelTooLarge},
		{"split", len(body) - 1, true, ports.ErrModelTooLarge},
		{"denied", len(body) - 1, true, ports.ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r io.Reader = strings.NewReader(body)
			if tc.split {
				r = iotest.OneByteReader(r)
			}
			var deltas []string
			_, err := decodeWithSink(&responseReader{R: r, N: int64(tc.limit + 1)}, true, func(s string) error {
				deltas = append(deltas, s)
				if tc.want == ports.ErrDenied {
					return tc.want
				}
				return nil
			})
			if !errors.Is(err, tc.want) || !slices.Equal(deltas, []string{"ok"}) {
				t.Fatal(deltas, err)
			}
		})
	}
}

func TestErrorEventCancellation(t *testing.T) {
	for _, name := range []string{"canceled", "timeout"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := newClient(t, ports.HTTPOptions{Stream: true}, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, "event: error\n")
				w.(http.Flusher).Flush()
				if name == "canceled" {
					cancel()
				}
				<-r.Context().Done()
			})
			want := context.Canceled
			if name == "timeout" {
				c.opts.Timeout = 150 * time.Millisecond
				want = context.DeadlineExceeded
			}
			if _, err := c.Send(ctx, json.RawMessage("{}"), started); !errors.Is(err, want) {
				t.Fatal(err)
			}
		})
	}
}

// 与真实 HTTP 服务器交互，分别验证网络断流、明确长度截断和工具参数中断。
func TestStreamInterrupted(t *testing.T) {
	const (
		role   = `data: {"choices":[{"delta":{"role":"assistant"}}]}` + "\n\n"
		text   = `data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n"
		tool   = `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"one","type":"function","function":{"name":"lookup","arguments":"{"}}]}}]}` + "\n\n"
		length = `data: {"choices":[{"delta":{},"finish_reason":"length"}]}`
	)
	for _, tc := range []struct {
		name, body string
		transport  bool
		deltas     []string
	}{
		{"before-text", role, true, nil},
		{"text", text, true, []string{"hi"}},
		{"split-text", `data: {"choices":[{"delta":{"content":"tool_calls"`, true, nil},
		{"empty-tool-field", `data: {"choices":[{"delta":{"tool_calls":null,"content":"hi"`, true, nil},
		{"split-tool", `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{`, false, nil},
		{"tool", tool, false, []string{""}},
		{"text-before-tool", text + tool, false, []string{"hi"}},
		{"tool-before-text", tool + text, false, []string{"", "hi"}},
		{"length", text + length + "\n\ndata: [DONE]\n\n", false, []string{"hi"}},
		{"split-length", text + length, false, []string{"hi"}},
		{"tool-length", tool + length + "\n\n", false, []string{""}},
		{"done-without-finish", text + "data: [DONE]\n\n", false, []string{"hi"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			c := newClient(t, ports.HTTPOptions{Stream: true}, func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				// 声明比实际正文长，令网络读取产生 unexpected EOF。
				w.Header().Set("Content-Length", strconv.Itoa(len(tc.body)+1))
				fmt.Fprint(w, tc.body)
			})
			var deltas []string
			starts := 0
			got, err := c.SendDeltas(t.Context(), json.RawMessage("{}"), func() error { starts++; return nil }, func(text string) error {
				if starts != 1 {
					t.Fatal("delta before headers")
				}
				deltas = append(deltas, text)
				return nil
			})
			if !errors.Is(err, ports.ErrModelTruncated) || errors.Is(err, ports.ErrModelTransport) != tc.transport ||
				starts != 1 || requests.Load() != 1 || !slices.Equal(deltas, tc.deltas) || !reflect.DeepEqual(got, ports.ModelResponse{}) {
				t.Fatalf("err=%v starts=%d requests=%d deltas=%q response=%#v", err, starts, requests.Load(), deltas, got)
			}
		})
	}
}

// 角色、心跳和后续纯参数片段不产生额外通知。拒绝首个增量时不得返回完整工具。
func TestToolDeltaNotification(t *testing.T) {
	c := newClient(t, ports.HTTPOptions{Stream: true}, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `: ping

data: {"choices":[{"delta":{"role":"assistant","content":""}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"one","type":"function","function":{"name":"lookup","arguments":"{"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"}"}}]},"finish_reason":"tool_calls"}]}

data: [DONE]

`)
	})
	for _, reject := range []error{nil, errors.New("evidence write failed")} {
		var deltas []string
		got, err := c.SendDeltas(t.Context(), json.RawMessage("{}"), started, func(text string) error {
			deltas = append(deltas, text)
			return reject
		})
		if !slices.Equal(deltas, []string{""}) || !errors.Is(err, reject) {
			t.Fatalf("deltas=%q err=%v", deltas, err)
		}
		if reject == nil {
			if len(got.ToolCalls) != 1 || string(got.ToolCalls[0].Arguments) != "{}" {
				t.Fatal(got)
			}
		} else if !reflect.DeepEqual(got, ports.ModelResponse{}) {
			t.Fatal("callback failure exposed tool")
		}
	}
}
