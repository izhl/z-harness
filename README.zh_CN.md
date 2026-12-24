# z-harness

[English](README.md) · 简体中文

一个可嵌入 Go 应用的单机 Agent 内核。它把输入、模型请求、工具调用、审批和结果写入同一份会话日志。应用可以订阅已提交事件，退出后恢复会话，或只读回放某次运行。

**当前为公开开发版，尚未发布稳定版本。** 模块路径为 `github.com/izhl/z-harness`，根包名为 `core`。只有 Go 标准库依赖，无需外部服务即可运行下面的例子。内置文件存储支持 macOS 和 Linux。

[MIT 许可证](LICENSE) · [ZIT 声明与独立协议](ZIT.md)

## 在本地试一次

需要 Git 和 Go。`go.mod` 最低为 Go 1.24.0，CI 使用 Go 1.27.5 和 1.26.12。克隆仓库后，在模块根目录执行以下命令。

```sh
git clone https://github.com/izhl/z-harness.git
cd z-harness
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off
go build -o ./harness ./cmd/harness
state=$(mktemp -d)
./harness demo --offline --dir "$state" --session notebook
./harness resume --offline --dir "$state" --session notebook --command q2 --prompt '第二次输入'
./harness replay --dir "$state" --session notebook
```

`demo --offline` 使用确定性回显，适合检查安装。`resume` 在原会话中追加输入，省略 `--prompt` 时只做恢复。最后一条命令输出包含两轮消息和命令回执的 JSON。再次运行 `replay` 不会重新调用模型或写入事件。每次新建请使用不同的会话 ID。

要从当前批尾另开一段对话，可用 [`harness fork`](docs/zh_CN/fork.md)。Go 应用可配置[窗口上限、受控读回和摘要撤回](docs/zh_CN/context.md)。分支需要祖先日志和密钥，视图整理保留原始历史。

要看模型选择工具、内核检查权限并将结果回传给模型，请运行嵌入示例。

```sh
go run ./examples/embed
# 书架上有 3 本书。
go test -v ./examples/embed
go run ./examples/replay
```

[示例源码](examples/embed/main.go) 在回环地址启动临时 Chat Completions 端点，注册只读工具 `count_books`。测试还覆盖拒绝、截断、订阅和取消。示例只使用公开包，无需 API 密钥。

## 嵌入应用

应用通过 `core.New(api.Options)` 构造运行时。[api](api/api.go) 定义生命周期，[api/ports](api/ports) 定义值类型、可替换端口和共享错误。最小调用如下，`dir` 为应用控制的绝对路径，`ctx` 来自调用方。

```go
func ask(ctx context.Context, dir string) (ports.CommandReceipt, error) {
    rt, err := core.New(api.Options{
        TenantID: "local", Subject: "owner", Offline: true,
        DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
    })
    if err != nil {
        return ports.CommandReceipt{}, err
    }
    defer rt.Close(context.Background())
    h, err := rt.Create(ctx, ports.CreateOptions{TenantID: "local", SessionID: "s1"})
    if err != nil {
        return ports.CommandReceipt{}, err
    }
    return h.Inject(ctx, "q1", ports.InboxEntry{Text: "hello"})
}
```

- `Offline`、`HTTP`、`Model` 三选一。全部省略时只能回放。`Log` 可以替代两个本地目录。
- `Inject` 等待本轮完成或暂停。等待超时后用相同命令 ID 重查，显式中止使用 `Cancel`。一个会话同时运行一轮。指定 `ports.Steering` 可在下一步追加输入，`ports.FollowUp` 在当前轮自然结束后开启新轮。
- 只有受信宿主可以赋予工具和控制权限。默认拒绝执行工具，写工具还需要单独审批。不要把未审核代码注册为进程内工具。
- `Subscribe` 按序号补发和跟随事件。订阅包含解密后的请求和参数，仅交给受信调用者。`Replay` 提供投影。`Dispose` 释放会话，`Close` 关闭运行时。
- [执行与恢复契约](docs/zh_CN/architecture.md) 说明审批、去重、写入、失败恢复、端口责任与当前限制。

## 使用自己的模型

`run` 新建会话，接受 `--prompt` 或标准输入。配置完整路径和模型名。只有显式传入 `--use-env-key` 才会在请求时读取 `Z_HARNESS_API_KEY`。SSE 端点可加 `--stream`。下例需要已有本地服务。

```sh
printf '%s' '介绍一下这本书' | ./harness run --session book1 \
  --endpoint http://127.0.0.1:8080/v1/chat/completions --model local
```

远程端点使用 HTTPS。请确认模型可接收这段历史及工具结果。CLI 默认把状态放在当前目录的 `.z-harness/`，可用 `--dir` 指定私有目录。数据与密钥分开存储，正式使用时应分开保护和备份。密钥遗失无法回放。

[`harness code --require read:input.txt --require write:result.txt`](docs/coding.md#required-reads-and-writes) 可按已提交的操作记录与当前文件核对交付条件。请查看 `completion.status` 判断是否完成。缺项最多触发两次补问，审批、恢复和回放须按原顺序指定条件。

新会话可加 [`--goal`](docs/coding.md#coding-goals) 按目标推进，每轮独立留存回执。只有首次满足新条件且余量充足时才自动续轮。需要回读最终版本时另加 `--require read:result.txt`。用 `--pause-after-round` 在轮间暂停，随后可查看、取消或恢复。

[`harness code --hook-trace`](docs/coding.md#loop-hooks) 在标准错误输出生命周期记录，可随时开关。新会话启用 `--hook-read-only` 后，即使审批通过也会拦截写入、编辑和 Go 测试。审批和恢复须沿用此限制。Go 应用可通过 `api.Options.Hooks` [组合受信回调](examples/embed/hooks_test.go)。详见[事件与结算语义](docs/zh_CN/event-contract.md#loop-hooks)。

[`harness code --correct-truncated`](docs/coding.md#incomplete-tool-calls) 允许模型在输出达限、工具参数未完成时每轮重新生成一次。默认关闭。整批丢弃，下一步单独计量，替代提案仍需逐项审批。审批和恢复沿用相同开关。支持普通响应、`--stream`、`--live` 和 macOS 的 `--go-test`。普通 `run`、`resume` 不注册工作区工具。只读 `replay` 无需开关。

长会话可选 [`harness code --auto-compact`](docs/zh_CN/context.md#local-summaries)。程序在本地从较早的历史中摘取原句，`--context-tokens` 默认目标为 32,768，含输出预留。明确超窗时可能多用一步和一次请求。默认关闭，审批和恢复时须沿用原配置。

[`harness code --repeat-reminder`](docs/coding.md#repeated-observations) 默认关闭。连续 3、5、8 次相同读取或已审批的格式检查得到相同结果时，下一次原定模型请求会提示尝试其他做法。提醒占用输入预算，模型可以忽略。审批与恢复时须沿用开关。

## 独立构建与抽取

```sh
go test -race ./...
go vet ./...
python3 scripts/check-standalone.py
```

最后一步需要 Python 3、Git 和 Go。脚本在临时目录检查模块与包依赖，编译 CLI，验证重启与回放，并通过临时文件代理运行独立的 `example.org/consumer`。验证提交快照时使用 `python3 scripts/check-standalone.py --commit HEAD`。临时版本仅用于本地验证。

详见[独立验收](docs/zh_CN/standalone.md)、[批次与旧格式](docs/zh_CN/log-compatibility.md)、[依赖检查](docs/zh_CN/architecture-checks.md)和[审批约定](docs/zh_CN/approvals.md)。

可在本地提交后用 `git archive` 抽取完整模块。完整仓库包含 `go.mod`、`LICENSE`、独立声明 `ZIT.md`、源码及全部测试，包括根包场景测试目录 [test/](test/)。单独运行这组测试用 `go test ./test`。

```sh
dest=$(mktemp -d)
git archive HEAD | tar -x -C "$dest"
(cd "$dest" && python3 scripts/check-standalone.py --archive)
```

使用方可以将完整模块放在自己的仓库里，保留原模块路径。若采用目录副本，仅在**使用方的主模块**声明对应版本和本地 `replace`。升级时以经过验证的完整目录替换，记录源提交及摘要，并在隔离环境复验。公共模块自身无 `replace`、`go.work` 或嵌套模块。

## 参与项目

从[可认领任务](docs/zh_CN/roadmap.md)选择一个合成样本或改进。请阅读[贡献指南](CONTRIBUTING.md)、[维护和发布规则](GOVERNANCE.md)、[安全报告方式](SECURITY.md)与[变更记录](CHANGELOG.md)。

## 许可与 ZIT

本项目采用标准 [MIT 许可证](LICENSE)（SPDX 标识 `MIT`）。允许使用、修改、嵌入、抽取、商用和再分发，复制全部或实质部分时须保留版权和许可声明。

[ZIT 1.0 独立声明与协议](ZIT.md)鼓励依法学习 Claude Code 等工具的公开设计并独立实现。项目明确反对 Anthropic 将本项目用于模型训练、向量嵌入、检索索引及产品集成。ZIT 的合同限制仅对另行签署的当事人适用，不改变 MIT 授权。详见[来源和许可范围](docs/zh_CN/provenance.md)。
