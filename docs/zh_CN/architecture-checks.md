# 公开包与导入检查

[z-harness](../../README.zh_CN.md) · [English](../architecture-checks.md) · 简体中文

在模块根目录执行以下检查。只使用当前 Go 工具链和标准库。

```sh
GOWORK=off GOPROXY=off go test -count=1 -v ./internal/architecture
```

[依赖方向检查](../../internal/architecture/dependencies_test.go)用 Go 语法树读取所有平台的生产源码，包括当前平台未启用的构建文件。普通子包属于相同实现层，跨层直接导入按 `edges` 表核对。新增包或调整依赖方向时，先核对设计和反例，再更新表格。Go 编译器负责实际构建目标的循环导入检查。

| 来源 | 可直接依赖的模块内包 |
| --- | --- |
| `api/ports` | 无 |
| `api` | `api/ports` |
| 根包 | `api`、`internal/agent` |
| 命令行与示例 | 根包和两个公开 API 包 |
| 存储、沙箱、凭据 | `api/ports` |
| 请求和投影 | 请求可引用投影和事件。投影可引用事件。两者都可使用端口。 |
| 执行循环 | 负责组合公开契约与模型、工具、策略、存储等内部实现 |

检查还会定位与 `api/ports` 中 `errors.New` 重复的字面量。重新创建相同文本的错误会破坏 `errors.Is` 的身份比较。调用方应复用公开哨兵，按需用 `%w` 包装。动态构造的错误和第三方行为仍需端口测试。

[签名检查](../../internal/architecture/signatures_test.go)在关闭工作区和工具链下载的条件下读取当前构建和 `linux/amd64`、`linux/arm64`、`darwin/arm64` 三个固定目标的编译器导出数据。固定目标关闭 cgo，跨平台检查只验证类型，不执行其他平台的二进制文件。它通过 `go/types` 检查根包、`api` 与 `api/ports` 的导出对象，包括推导类型、指针方法、嵌入接口、别名、回调及泛型约束。标准库的公开命名类型可以直接使用。模块内类型必须公开、可访问，结构字段与接口方法须允许外部构造或实现。

测试内含反向导入、内部包类型、不可见字段和方法等拒绝样本。使用 `-count=1` 可以让新增源码参与本次检查。独立模块导入、错误身份和真实构建产物的验证见[外部消费检查](standalone.md)。
