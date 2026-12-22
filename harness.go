// Package core 提供 Go 应用嵌入 z-harness 的组装入口。
package core

import (
	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/internal/agent"
)

// New 仅校验和装配配置，不发起网络请求或创建会话。
func New(options api.Options) (api.Runtime, error) { return agent.New(options) }
