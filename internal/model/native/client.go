// Package native 实现原生 Chat Completions 适配器。
package native

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/izhl/z-harness/api/ports"
	"github.com/izhl/z-harness/internal/strictjson"
)

// ErrContextLength 只标识提供方明确返回的输入超窗。
var ErrContextLength = errors.New("provider context length exceeded")

// ErrRequestTimeout identifies the request timer even if a callback
// returns after the enclosing turn has also ended.
var ErrRequestTimeout = fmt.Errorf("request timeout: %w", context.DeadlineExceeded)

type Client struct {
	// DetectIncomplete enables inspection of discarded length frames.
	DetectIncomplete bool
	DetectOverflow   bool
	opts             ports.HTTPOptions
	transport        *http.Transport
}

var _ ports.DeltaModel = (*Client)(nil)

func New(opts ports.HTTPOptions) (*Client, error) {
	u, err := url.Parse(opts.Endpoint)
	if err != nil || u.Hostname() == "" || u.Path == "" || u.User != nil || u.Fragment != "" ||
		!validName(opts.Model) || opts.Timeout < 0 || opts.MaxResponseBytes < 0 || opts.MaxResponseBytes == math.MaxInt64 {
		return nil, ports.ErrModelProtocol
	}
	if port := u.Port(); port != "" || strings.HasSuffix(u.Host, ":") {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, ports.ErrModelProtocol
		}
	}
	if opts.Timeout == 0 {
		opts.Timeout = 2 * time.Minute
	}
	if opts.MaxResponseBytes == 0 {
		opts.MaxResponseBytes = 8 << 20
	}
	if u.Scheme != "https" {
		host := u.Hostname()
		if u.Scheme != "http" || !(net.ParseIP(host).IsLoopback() || strings.EqualFold(host, "localhost")) {
			return nil, ports.ErrModelProtocol
		}
		// 明文本地请求不经过 DNS，避免将凭据发送到非回环地址。
		if strings.EqualFold(host, "localhost") {
			port := u.Port()
			u.Host = "127.0.0.1"
			if port != "" {
				u.Host = net.JoinHostPort(u.Host, port)
			}
			opts.Endpoint = u.String()
		}
	}
	// 直接 RoundTrip，不跟随重定向，不读取环境代理，不启用 HTTP/2 隐式重发。
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return &Client{opts: opts, transport: &http.Transport{
		Protocols:              protocols,
		IdleConnTimeout:        90 * time.Second,
		MaxResponseHeaderBytes: 64 << 10,
	}}, nil
}

func (c *Client) CloseIdleConnections() { c.transport.CloseIdleConnections() }

// HasCredential 表示此次传输需要先解析凭据。
func (c *Client) HasCredential() bool { return c.opts.APIKey != nil }

func (c *Client) Send(ctx context.Context, payload json.RawMessage, onStart func() error) (ports.ModelResponse, error) {
	return c.SendDeltas(ctx, payload, onStart, nil)
}

// SendDeltas 先报告响应头。若首个有效增量只有工具片段，以一次空串通知调用方。
// 后续仅报告非空文本，工具参数在完整终态后统一返回。
func (c *Client) SendDeltas(ctx context.Context, payload json.RawMessage, onStart func() error, delta func(string) error) (ports.ModelResponse, error) {
	return c.SendWithDispatch(ctx, payload, nil, onStart, delta)
}

// SendWithDispatch 在凭据校验后、唯一一次 RoundTrip 前同步取得本次发送许可。
// 许可仅属于本次调用，不能保存在跨会话共享的 Client 上。
func (c *Client) SendWithDispatch(ctx context.Context, payload json.RawMessage, dispatch func(context.Context) error, onStart func() error, delta func(string) error) (answer ports.ModelResponse, err error) {
	var zero ports.ModelResponse
	ctx, cancel := context.WithTimeoutCause(ctx, c.opts.Timeout, ErrRequestTimeout)
	defer cancel()
	defer func() {
		if context.Cause(ctx) == ErrRequestTimeout && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
			err = ErrRequestTimeout
		}
	}()
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if !object(payload) || onStart == nil {
		return zero, ports.ErrModelProtocol
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.opts.Endpoint, bytes.NewReader(payload))
	if err != nil {
		return zero, ports.ErrModelProtocol
	}
	req.GetBody = nil // 防止在失效的持久连接上重放请求。
	req.Header.Set("Content-Type", "application/json")
	// 显式协商 gzip，避免 Transport 自动解压并丢弃原始 Content-Length。
	req.Header.Set("Accept-Encoding", "gzip")
	if c.opts.Stream {
		req.Header.Set("Accept", "text/event-stream")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	if c.opts.APIKey != nil {
		key, err := c.opts.APIKey(ctx)
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		if err != nil || key == "" || strings.IndexFunc(key, func(r rune) bool { return r <= ' ' || r > '~' }) >= 0 {
			return zero, ports.ErrModelCredential
		}
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if dispatch != nil {
		if err := dispatch(ctx); err != nil {
			return zero, err
		}
	}
	resp, err := c.transport.RoundTrip(req)
	if err != nil {
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		return zero, ports.ErrModelTransport
	}
	defer resp.Body.Close()
	if err := onStart(); err != nil {
		return zero, err
	}
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	out, err := c.readResponse(resp, delta)
	if ctx.Err() != nil {
		return ports.ModelResponse{Usage: out.Usage}, ctx.Err()
	}
	return out, err
}

func (c *Client) readResponse(resp *http.Response, delta func(string) error) (ports.ModelResponse, error) {
	var zero ports.ModelResponse
	// 413 及受限解析的 400 有独立的输入拒绝语义，其余已知超长响应均不可重试。
	limit := c.opts.MaxResponseBytes
	switch {
	case resp.StatusCode == http.StatusBadRequest || c.DetectOverflow && resp.StatusCode == http.StatusRequestEntityTooLarge:
		status := &ports.ModelHTTPError{StatusCode: resp.StatusCode}
		if errors.Is(readContextError(resp, limit, c.DetectOverflow), ErrContextLength) {
			return zero, errors.Join(status, ErrContextLength)
		}
		return zero, status
	case resp.StatusCode != http.StatusRequestEntityTooLarge && resp.ContentLength > limit:
		return zero, ports.ErrModelTooLarge
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		return zero, &ports.ModelHTTPError{StatusCode: resp.StatusCode}
	case c.DetectOverflow && c.opts.Stream && resp.StatusCode == http.StatusOK:
		// A streaming endpoint can reject the request with a JSON document.
		// Never deliver a JSON success as SSE or wait for EOF on a live stream.
		if types := resp.Header.Values("Content-Type"); len(types) == 1 {
			if media, _, err := mime.ParseMediaType(types[0]); err == nil && media == "application/json" {
				return zero, readContextError(resp, limit, true)
			}
		}
	}
	body, wire, err := responseBody(resp, limit)
	if err != nil {
		return zero, err
	}
	defer body.Close()
	a := assembly{delta: delta, detectIncomplete: c.DetectIncomplete, detectOverflow: c.DetectOverflow && resp.StatusCode == http.StatusOK}
	out, err := a.decode(&responseReader{R: body, N: limit + 1}, c.opts.Stream)
	// SSE 可能先读到缓冲内的 DONE，而 gzip 已经在读取校验尾时触发限额。
	// 保留在先的交付错误和合法前缀，但不能采信越界响应的计量。
	if wire != nil && wire.N == 0 {
		if err == nil || errors.Is(err, ErrContextLength) {
			err = ports.ErrModelTooLarge
		}
		return zero, err
	}
	return out, err
}

// 编码层按实际读取的字节限量，解压后由调用方独立限量。原始响应由 SendDeltas 关闭。
func responseBody(resp *http.Response, limit int64) (io.ReadCloser, *responseReader, error) {
	encoding := strings.Join(resp.Header.Values("Content-Encoding"), ",")
	switch {
	case encoding == "" || strings.EqualFold(encoding, "identity"):
		return io.NopCloser(resp.Body), nil, nil
	case strings.EqualFold(encoding, "gzip"):
		wire := &responseReader{R: resp.Body, N: limit + 1}
		body, err := gzip.NewReader(wire)
		if err == nil {
			return body, wire, nil
		}
		if errors.Is(err, ports.ErrModelTooLarge) {
			return nil, nil, ports.ErrModelTooLarge
		}
	}
	return nil, nil, ports.ErrModelProtocol
}

// 最后一个字节只用于探测越界。bufio 会先交付缓冲内已闭合的事件，
// 再在读到跨界事件时报告错误，预读量不影响前缀的交付或拒绝原因。
type responseReader io.LimitedReader

func (r *responseReader) Read(p []byte) (int, error) {
	if r.N == 0 {
		return 0, ports.ErrModelTooLarge
	}
	n, err := (*io.LimitedReader)(r).Read(p)
	if r.N == 0 {
		return n - 1, ports.ErrModelTooLarge
	}
	return n, err
}

// 只匹配完整、无重复键的结构化错误码。正文不进入错误或日志。
func readContextError(resp *http.Response, limit int64, exclusive bool) error {
	limit = min(limit, 64<<10)
	r, wire, err := responseBody(resp, limit)
	if err != nil {
		return err
	}
	defer r.Close()
	data, err := io.ReadAll(&responseReader{R: r, N: limit + 1})
	if errors.Is(err, ports.ErrModelTooLarge) || wire != nil && wire.N == 0 {
		return ports.ErrModelTooLarge
	}
	if err != nil || len(data) == 0 {
		return ports.ErrModelTruncated
	}
	if contextError(data, exclusive) {
		return ErrContextLength
	}
	return ports.ErrModelProtocol
}

func contextError(data []byte, exclusive bool) bool {
	if len(data) > 64<<10 || !strictjson.ValidFold(data) {
		return false
	}
	var reply, detail map[string]json.RawMessage
	var code string
	if json.Unmarshal(data, &reply) != nil || json.Unmarshal(reply["error"], &detail) != nil ||
		json.Unmarshal(detail["code"], &code) != nil || code != "context_length_exceeded" {
		return false
	}
	if !exclusive {
		return true
	}
	if len(reply) != 1 {
		return false
	}
	for k, v := range detail {
		switch k {
		case "code", "message", "type", "param":
			var value string
			if json.Unmarshal(v, &value) != nil {
				return false
			}
		default:
			return false
		}
	}
	return true
}
