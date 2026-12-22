// 只通过公开 API 嵌入内核。运行 go run ./examples/embed，无须 API 密钥。
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"time"

	core "github.com/izhl/z-harness"
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

var session = ports.CreateOptions{TenantID: "demo", SessionID: "shelf"}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	dir, err := os.MkdirTemp("", "z-harness-embed-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	model := httptest.NewServer(http.HandlerFunc(localModel))
	defer model.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	runtime, err := core.New(options(dir, model.URL))
	if err != nil {
		return err
	}
	defer runtime.Close(context.Background())
	handle, err := runtime.Create(ctx, session)
	if err != nil {
		return err
	}
	receipt, err := handle.Inject(ctx, "question", ports.InboxEntry{Text: "书架上有几本书？"})
	if err != nil {
		return err
	}
	if receipt.Status != ports.Completed {
		return fmt.Errorf("本轮状态为 %s", receipt.Status)
	}
	fmt.Println(receipt.Output)
	return nil
}

func options(dir, url string) api.Options {
	shelf := []string{"红楼梦", "西游记", "三国演义"}
	return api.Options{
		TenantID: session.TenantID, Subject: "reader", Profile: "shelf-v1",
		DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
		HTTP: &ports.HTTPOptions{Endpoint: url + "/v1/chat/completions", Model: "local"},
		Tools: []ports.ToolSpec{{
			Definition: ports.ToolDefinition{
				Name: "count_books", Description: "查询当前书架上的书籍数量",
				Schema: json.RawMessage(`{"type":"object","additionalProperties":false}`),
			},
			Version: "1", Class: ports.ReadOnly,
			Execute: func(context.Context, json.RawMessage) (string, error) {
				return fmt.Sprintf("书架上有 %d 本书。", len(shelf)), nil
			},
		}},
		Policy: func(_ context.Context, tenant ports.TenantID, id ports.SessionID, call ports.ToolCall) error {
			if tenant != session.TenantID || id != session.SessionID || call.Name != "count_books" {
				return ports.ErrDenied
			}
			return nil
		},
	}
}

// 本地模拟 Chat Completions。第一次请求工具，第二次将配对的结果作为回答。
func localModel(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Messages []ports.Message `json:"messages"`
		Tools    []struct {
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		} `json:"tools"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Messages) == 0 || len(req.Tools) != 1 || req.Tools[0].Function.Name != "count_books" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	last := req.Messages[len(req.Messages)-1]
	w.Header().Set("Content-Type", "application/json")
	switch {
	case last.Role == "user":
		fmt.Fprint(w, `{"choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","tool_calls":[{"id":"call1","type":"function","function":{"name":"count_books","arguments":"{}"}}]}}],"usage":{"prompt_tokens":12,"completion_tokens":8}}`)
	case last.Role == "tool" && last.ToolCallID == "call1":
		text, _ := json.Marshal(last.Content)
		fmt.Fprintf(w, `{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":%s}}],"usage":{"prompt_tokens":22,"completion_tokens":6}}`, text)
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}
