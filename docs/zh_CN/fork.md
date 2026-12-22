# 从已完成的轮次分叉

[z-harness](../../README.zh_CN.md) · [English](../fork.md) · 简体中文

分叉让两段对话共享截至某个批尾的历史，再各自续写。创建分支不会触发模型推理、重新执行工具或改动父会话。

## 本地试用

在模块根目录运行以下命令。示例用 `jq` 读取 JSON 字段，内核运行不需要它。分叉点要选 `replay` 的 `last_seq`，输入命令回执中的 `seq` 可能位于批次中间。

```sh
dir=$(mktemp -d)
go build -o "$dir/harness" ./cmd/harness
"$dir/harness" run --dir "$dir" --session parent --offline --prompt '原始问题'
seq=$("$dir/harness" replay --dir "$dir" --session parent | jq -er '.last_seq')
child=$("$dir/harness" fork --dir "$dir" --session parent --offline \
  --through "$seq" --command branch-1 | jq -er '.child_session_id')
"$dir/harness" resume --dir "$dir" --session "$child" --offline --prompt '换一个方案'
"$dir/harness" replay --dir "$dir" --session "$child"
"$dir/harness" replay --dir "$dir" --session parent
```

两次回放中只有子会话包含“换一个方案”。HTTP 会话分叉与续写时请提供与父会话一致的模型和路由配置。CLI 适用于本地单主体，默认使用离线配置执行 `fork`。

## 在 Go 中调用

创建运行时前，在 `api.Options.AuthorizeControl` 中按调用者权限、`ports.Fork`、租户、父会话和截点授权。未设置时拒绝控制操作。用 `rt.Replay` 获取已闭合的父会话视图，保存选定的批尾和稳定命令 ID，再调用下列函数。成功后用 `rt.Resume(ctx, parent.TenantID, childID)` 打开子会话并注入新输入。

```go
package example

import (
	"context"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func Branch(ctx context.Context, rt api.Runtime, parent ports.ReplayView, id ports.CommandID) (ports.SessionID, error) {
	receipt, err := rt.SubmitControl(ctx, ports.ControlCommand{
		TenantID: parent.TenantID, SessionID: parent.SessionID,
		Kind: ports.Fork, ID: id, ThroughSeq: parent.LastSeq,
	})
	if err != nil {
		return "", err
	}
	return receipt.ChildSessionID, nil
}
```

## 重试、恢复和权限

- 每个分叉意图使用租户内唯一的命令 ID。内置 JSONL 把输入、取消、审批、核验和分叉的命令 ID 放在[同一个租户命令空间](log-compatibility.md)，父子会话也不能复用同一 ID。CLI 省略 `--command` 会随机生成 ID。丢失回执或进程中断后，用原 ID、原操作者、原父会话和原批尾重试。已提交时返回原分支，改变参数会得到 `ErrCommandConflict`。父会话继续写入后也要保留原批尾。
- 分叉要求同租户、同主体、同数据域和兼容配置。宿主通过 `Profile` 标记数据域和自定义适配器版本。只读回放可用于兼容性核查，宿主必须先验证主体和旧数据的读取权，配置名称不授予访问权。运行中、待审批、外部效果未核验、空会话和批次中间均不能作为截点。最多连续分叉 32 层。
- 子会话首批同时记录 `session/created` 与 `session/forked`。后者指向父日志前缀，记录父批次、投影版本 `projection_version`、种子引用、摘要和规范消息数 `seed_length`。回放据此校验并重建原消息、视图版本和工具来源。子会话拥有独立序号、写租约和计费，不继承可执行的审批、队列或凭据。跨会话总额度由宿主限制。
- 恢复需要祖先日志和密钥。需要动态撤权时，创建分支前配置 `AuthorizeForkSource` 逐级校验父来源，重启时保留该回调。撤权、缺少必需的回调或祖先密钥、日志不完整时，依赖该来源的分支无法继续读取。宿主自行管理已交付的文本、导出和缓存，勿将种子引用当作权限凭证。

### 分叉期间的授权变更

内核在发布子批次前、交付首次和重投回执前分别复核控制命令及主体、根来源读取范围、直接父来源、祖先链和原始批尾。父会话可以继续追加，分支只保留选定前缀。授权回调可能重复执行，不能依赖调用次数或在回调中重入运行时。

动态策略宿主须让同次调用中的回调共享一致的授权状态。例如在提交前从策略服务取得当前修订及其取消信号，将该信号绑定到传给 `SubmitControl` 的上下文。修订失效时立即取消，无法确认修订时由回调拒绝。若需与外部策略更新严格互斥，宿主应串行化更新与分叉提交。独立回调的返回值本身无法证明多次读取期间策略始终未变。

发布前的复核失败时不创建子批次。若已完成发布，交付前的复核失败会阻止回执和子 ID 返回，保留已提交的分支。读到子批次后，祖先日志或已打开的分支暂时不可用也不会再次尝试创建。授权和来源恢复后用原命令重投即可取得同一分支。

可用 `go test -count=1 -run '^TestFork' ./test` 运行回调等待、来源离线、撤权及恢复场景。[授权修订示例](../../test/fork_roots_test.go)演示如何在最后一个来源回调中撤回此前已放行的控制权或根读权，并通过同次调用的取消信号阻止发布或交付。
