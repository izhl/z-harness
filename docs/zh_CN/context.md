# 控制模型每次看到的内容

[z-harness](../../README.zh_CN.md) · [English](../context.md) · 简体中文

会话日志保留规范历史和已交付内容。模型请求可以使用较短的工具结果，或由宿主提交已闭合旧问答的摘要。两者共用同一份追加日志。默认不注册上下文工具、不发起摘要推理。只读回放无需模型或分词服务。

<a id="local-summaries"></a>
## 本地自动摘要

新建会话前设置 `cfg.Context.AutoCompactTokens = 32768`，或使用 `harness code --auto-compact --context-tokens 32768`。默认关闭，开启时 CLI 可省略目标值。目标须大于 `MaxTokens + Window.Margin` 且不超过 2³⁰。JSON、`--stream`、`--live`、审批和恢复均须沿用原配置。[独立消费方示例](../../examples/embed/compact_test.go)同时设置了硬字节上限。

运行时按完整编码报文判断压力，包含工具定义、系统消息和反馈。在本地目标和硬窗口中取较小值，扣除输出和余量，达到 80% 时尝试整理。优先用精确读数，否则按每 3 字节估算一个 Token 并向上取整。字节压力、配置的触发值和剩余预算也能触发整理。目标只作参考，硬预算仍要求可信计量。

每次最多预演 24 次，按历史顺序选择完整旧组。保留用户任务和修订原文、调用与结果配对、参数及顺序，分别保护最近的工具组和已完成的单步问答，默认各一组。审批、拒绝、未决结果、人工摘要和撤销恢复的原文不参与。显式摘录设置仍有效。必要时从被截短前的完整过滤结果提取证据，可能包含原前缀以外的原句。配置了 `AuthorizeContext` 时须允许相应来源的 `summarize` 和 `read`，后续读取继续核权。

默认按原文分行采样。助手回复中的 JSON 和恰好名为 `read` 的工具都不会自动解包。启用自动摘要时，宿主可在 `Context.VersionedTextTool` 中指定一个已注册的只读工具，编程 CLI 指定工作区的 `read`。只有该工具符合整理条件的成功结果才能按 `content` 内部的换行摘录并带上不可信的 `reported_revision`。过滤后结果必须逐字节符合 Go `json.Marshal` 的紧凑编码，依次只有两个字符串字段 `revision`（64 位十六进制）和非空的 `content`。多字段、歧义或非规范编码仍按原文采样。摘录里的操作和版本不计入任务证据。

摘要保留原有助手或工具角色，按来源和行号记录决定、版本、约束、工作、证据和待办等类别的早期与近期原句。长行只取部分片段。分类和引文均不可信，可能遗漏信息或包含过期结论。后续整理从原记录重建，沿用仍有效的选择，避免摘要重复嵌套。普通文本里的工具样式不会执行，修复通过仍须有当前版本的测试证据。

`ReplayView.Messages` 保留规范历史，`Context.Messages` 反映已提交的编辑，`Context.Auto` 与 CLI 的 `compact` 记录最近冻结的主路由报文大小、估算输入和原始组下标。整理前没有完整报文时大小记为 -1。自动摘要不改变编辑版本，不调用模型。日志和回放仍需处理原始历史。

仅原生主路由首次尝试可在明确超窗后额外请求一次。HTTP 400、413 或 200 的完整独立错误对象必须包含 `error.code=context_length_exceeded`。流式请求的 HTTP 200 也可用 `application/json`（可带媒体类型参数）返回此错误，错误文档同时受 64 KiB 和响应大小配置限制。其他 JSON 文档不能代替成功的流式响应。首个 SSE 错误须完整，允许随后仅有一个 `[DONE]`，并正常结束。仅有状态码、歧义响应、已有可见输出、输出截断、拒绝或断流都不会触发。重新核对原请求和工具后，须有额外可整理的历史，编码字节和估算输入均下降。原尝试照常结算，新请求另占一步，须有剩余尝试、时间和预算。`--go-test` 只允许一次尝试，因此只做主动整理。恢复与普通重试、截断纠正互斥。重启后不重发已进入恢复的请求或不明的已派发请求，即使启用 `RetryUnknown`。详见[事件顺序](event-contract.md#window-recovery)与[升级规则](log-compatibility.md#local-summaries)。

## 配置一次请求的上限

在调用 `core.New` 之前配置已有的 `api.Options`。这个例子限制模型实际发送的 JSON 字节数，在达到上限的 85% 时尝试缩短较早的工具组。

```go
cfg.Window = ports.Window{
    MaxBytes: 64 << 10, TriggerPercent: 85, Revision: "chat-template-1",
}
cfg.Context.KeepRecent = 2
```

- `Window.Tokens` 限制单次窗口。可用输入为 `Tokens - MaxTokens - Margin`。自定义适配器可实现 [ports.TokenCounter](../../api/ports/window.go)，在本地按最终报文和服务端模板计量。无法确定上界时返回 `ErrWindowUnknown`，不发请求。仅当宿主能保证字节数覆盖全部输入 Token 时，才可显式设置 `ByteUpperBound`。只配置 `MaxBytes` 或关闭单次窗口也会使用计量器。精确计量优先，缺测时仅在已声明可信上界的路由使用字节数。
- 显式设置 `TokenBudget`、`MaxTurnTokens` 或 `MaxCostMicros` 即启用硬预算。因硬预算缺少可信输入上界而拒发时，错误同时匹配 `ErrLimit` 和 `ErrWindowUnknown`。均未显式指定时，保留原有 1,048,576 的本地资源保护阈值。缺少计量的默认模式按字节估算，不提供费用保证。无可靠实测用量的已发送请求按预留保守结算。
- 重试复用同一逻辑请求，备用路由按自身报文重新计量。`FailoverWindow` 留空沿用主路由限制。备用路由装不下相同输入就停止。两路共用 `Price`，宿主应提供对两路都成立的计价上界，无法保证时不要配置该备用路由。
- 每个新逻辑请求在接纳用户消息前用最终报文试算会话、单轮及费用预算。被拒的领取项单独闭合，后续消息、已有历史与实际费用保留。试算不扣款，每次真实尝试单独预留。
- 订阅 `request/failed` 可核对路由、窗口、读数、版本、价格与剩余额度。`preflight.stage` 区分逻辑序列化、适配器准备、报文、路由窗口和预算。逻辑请求与完整报文各限 8 MiB，检查时尚未分词。逻辑层提前停止或准备失败时 `wire_bytes=-1` 表示没有完整报文，失败证据仅保留已知长度、摘要及判定依据。
- 适配器在 Prepare 返回无效报文、确定性协议或配置错误（含 `ErrModelTooLarge`）时记 `prepare_failed`，不派发。取消、超时和传输失败保留各自原因。响应超限记 `response_too_large`，策略缓冲超限记 `output_buffer_exceeded`。原生客户端对 HTTP 400 最多读取 64 KiB 且受响应上限约束，仅在完整 JSON 明确给出 `error.code=context_length_exceeded` 时按输入超窗处理。HTTP 413 沿用输入超窗分类。其余状态先检查已知长度，包含 429 和 5xx。读取未知长度成功响应时最多取上限加一字节。多读的一字节仅用于发现越界。整份普通响应或 SSE 事件结束空行必须在限内才会交给本地审核，已提交的合法前帧保留。上述失败均不走普通重试，已发送尝试照常结算。
- 原生响应仅在有效终态接受本次完整计量。流式还须收到 `[DONE]`，用量可在终态或随后的唯一计量帧给出。工具参数字符串非法或不符合对象约束、拒绝交付、撤权、取消或 `length` 截断都不退回已确认的费用。未闭合、重复、缺项或无效的用量无法替代预留。全零沿用未知语义。普通外部适配器的失败返回值不作为可信用量。实现[独立终态计量](event-contract.md#adapter-meter)后，可在失败时提交可核对的本次用量。
- 同一主路由重试时按冻结报文、计量方法和读数核对有效报价。不一致时记录 `metering_conflict` 与旧终因，停止重试并保留未领取输入。换路按实际备用路由另作报价。
- 账本累计 Token 和微单位费用各最多 2⁶²，即使未设置业务费用上限也受此约束。可信用量超出预留时暂停会话，按 `budget/reconciliation-required` 核对真实用量、差额和入账标记。能表示时按实入账，无法表示时不写虚假结算。
- `TriggerPercent` 为零时只在超限时触发。设置 `Context.ExcerptBytes` 可主动截取长结果。按压力整理或开启工具且未指定片段长度时，默认取前 256 字节，截点保持 UTF-8 完整。每个片段另附定位符。若保护内容仍超窗则返回 `ErrModelTooLarge`。外层请求仍受 8 MiB 保护上限约束。
- 使用 `Profile` 标明数据域、适配器与回调语义版本，并用 `Revision` 标明计量和模板版本。配置变化后新建会话，旧会话按原配置恢复。

## 查看、提案与撤回

`rt.Replay` 返回的 `Messages` 保留最初提交的消息。启用上下文配置、授权回调或已有视图证据时，`Context.Messages` 给出当前派生视图，`Context.References` 按原消息下标提供工具引用。`Context.Evidence` 是最近一次冻结的主路由读数，后续编辑不会改写它。零配置旧日志保持原输出。

新请求先按当次工具、反馈和待接纳输入试算整理结果。若整理增加压力、超出限制或丢失授权，放弃提案并留存决策。提交成功后再从已提交历史构建报文，复测后方可派发。空闲会话编辑只对当时已有历史预演，新一轮仍单独检查。

使用 [api.ContextEditor](../../api/context.go) 对空闲会话提交条件编辑。宿主提供 `AuthorizeContext` 核验当前主体、来源、版本、操作和范围。下面的 `i` 为选定的历史工具消息下标。

```go
editor, ok := h.(api.ContextEditor)
if !ok {
    return ports.ErrConfig
}
v, err := rt.Replay(ctx, tenant, id)
if err != nil {
    return err
}
_, err = editor.EditContext(ctx, ports.ContextEdit{
    ExpectedSeq: v.LastSeq, BaseVersion: v.Context.Version,
    Reference: v.Context.References[i], Summary: "已核对库存，剩余 3 本。",
})
return err
```

撤回时重新回放，传入新的 `ExpectedSeq` 和 `BaseVersion`，改用 `RevertsSeq: v.Context.LastEdit`，不传 `Reference`、`Turns`、`Summary` 和 `Meter`。只允许补偿本分支最近一次尚未撤回的变更。补偿追加新版本，被恢复的组不再自动缩短，仍可显式提交新提案。遇到冲突先重新回放并检查用户更正。拒绝记录也可能推进批尾。宿主等待授权或预演期间若批尾改变，旧编辑不得对新一轮追加拒绝记录。

**自动整理。** 先排除受保护或无整理权的完整组，按预计净减量和历史次序选取候选。按当前受压项预演单组和互补组，保留前八组以外的候选。失败时从已选集合反向剔除拖累组，并按需补入可缓解另一项压力的组。

同时受字节和 Token 约束时，分别记录仍缺字节或 Token 的最佳实测组合。优先选剩余缺口较小、另一项余量较大的组合。两项读数相同则优先保留较早的原文。单删或补入一组仍未达标时，允许在这两组候选上再尝试一步。按组身份去重，最多预演 24 次，原文和提交后的最终复测单列。有限搜索不保证全局最优。

**工具提案。** 只有无提案时才自动摘录。多提案、失效引用、无净减量、过期或无权提交均保留原视图和拒绝原因。恢复时依据已提交的工具组和拒绝事件继续，原视图超限仍按硬限拒绝。后续独立编辑重新校验版本与权限。

触发整理的指标必须下降，所有硬限仍须满足。例如只有字节超窗时，允许引用增加少量 Token，前提是报文缩短且仍符合 Token 窗口和预算。主动整理时若没有压力，仍要求已配置的窗口指标与硬预算所用的输入 Token 各自减少。提交后从持久视图重新计量。

**工具组保护范围。** 只缩短已闭合、获准且全为只读的旧工具组。默认保留最近一个助手步骤，可由 `KeepRecent` 增大。用户、系统、助手原文及调用配对均保留。审批、未决和被拒绝的组不参与整理。摘要最多 4096 字节，始终为不受信的 `tool` 内容，整组在原文和 JSON 编码后都要缩短。工具应先脱敏再返回内容，受信宿主负责保护日志和回放输出。

<a id="text-summaries"></a>
## 长纯文本会话的跨轮摘要

新建会话前启用 `cfg.Context.TextSummaries = true` 并配置 `cfg.AuthorizeContext`。无需注册上下文工具。单独开启此选项不会自动生成摘要、发起额外请求或重发已拒绝的输入。宿主可在接近上限时主动整理，或在超窗失败后先整理，再用新命令 ID 提交需要继续处理的输入。

- **选范围。** 只选已完成、单步、无工具的一问一答。`KeepRecent` 保护最近的完整文本轮次，默认一轮。系统提示、审批、工具组、中断前缀和未决历史不会成为文本候选。`Context.TextTurns` 的键是 `ReplayView.Messages` 中用户消息的下标。按原文顺序选连续的引用，每个引用覆盖一对问答。不能跨过工具组、拆开已生效的摘要或沿用其他分支与旧版本的引用。
- **保留指令。** 默认只缩短助手回答，所有用户原文和更正按序保留。只有受信宿主在注入时将独立资料标为 `ports.InboxEntry{Text: data, Summarizable: true}`，才可连同该轮回答缩短。不能从客户端透传此标记，也不要标记混有目标、约束或更正的输入。Steering 禁止该标记。内核不推断文本语义。
- **授权与计量。** 宿主按 `ContextAccess.Role`、原会话、事件序号和完整字节范围核验 `user` 与 `assistant`。启用后，已闭合文本问答在读取和继续使用时均须获准，即使尚未摘要或已撤回。宿主负责授权、生成和核实摘要。若使用外部模型，宿主须独立预留、计费并处理失败及恢复，禁用工具及递归摘要。内核只接收已完成的结果。
- **提交。** 在空闲批尾使用 `EditContext`。下面的 `i` 是首轮原始下标，`summary` 是宿主依据两轮原文生成的本地摘要，`receiptID` 在本分支唯一。再次整理时重新回放，可以用更多原始问答完整覆盖上次摘要。

```go
v, err := rt.Replay(ctx, tenant, id)
if err != nil {
    return err
}
first, second := v.Context.TextTurns[i], v.Context.TextTurns[i+2]
if first == "" || second == "" {
    return ports.ErrContextRejected
}
_, err = editor.EditContext(ctx, ports.ContextEdit{
    ExpectedSeq: v.LastSeq, BaseVersion: v.Context.Version,
    Turns: []string{first, second}, Summary: summary,
    Meter: &ports.SummaryMeter{ID: receiptID},
})
return err
```

摘要限 4096 字节，以带 `[untrusted summary]` 标记的 `assistant` 消息进入派生视图。正文须净缩短，实际报文还须通过窗口、Token 与预算预演。若保留的指令或近期回答本身超限，仍会拒绝。`Context.Evidence` 仍代表上次冻结的请求，不能作为编辑后的新读数。

本地整理只需凭据 ID。外部推理应同时填写 `Usage` 和 `CostMicros`。`Context.SummaryMeters` 仅记录本分支已采纳的凭据，撤回不退款，子分支不重复计费，主请求账本保持独立。未采纳提案的外部费用由宿主另行核对。撤回仍需通过原文的窗口检查。见[滚动整理样本](../../test/text_summary_test.go)与[分叉撤权样本](../../test/text_summary_fork_test.go)。

## 让模型按需读回原文

只有同时配置 `Context.Tools`、`Policy` 和 `AuthorizeContext` 才能使用以下工具。它们走普通工具的发现、参数检查、派发和结果账本。成功工具结果超过 `MaxToolResultBytes` 时，首次发送就附上 `[ref:…]`。即使截取长度小于 `ExcerptBytes` 也能按范围读回。模型只传 `ref:` 后的 64 个十六进制字符。引用绑定当前租户、数据域、分支、版本、来源事件及内容。内容摘要不能用于取回，引用也不能充当权限凭证。

| 工具 | 参数与结果 |
| --- | --- |
| `context_read` | `reference`、`offset`、`limit` 按 UTF-8 字节读取已保存的工具结果。每次从持久日志重建来源并授权，最多 4096 字节。越界、切断字符或来源失效时拒绝。 |
| `context_propose` | `reference` 和 `summary` 提议替换完整旧组。`proposed` 仅表示收到提案。每步最多一条，多个成功提案一并拒绝。唯一写者在整组闭合后重新校验并决定是否提交。 |

`AuthorizeContext` 分开核验整理操作与读取权限。`summarize`、`revert`、`excerpt` 只批准对应操作。对普通结果生成摘要或摘录时，还要用 `read` 核验组内每个根来源。此时 `Offset` 为零，`Limit` 为过滤后原文的字节长度，可能超过单次 `context_read` 的 4096 字节上限。升级现有回调时须同时处理原文范围和按需读回的子范围。保留原会话配置即可重建旧日志，无需迁移。

回放、恢复、逐帧订阅、返回历史回执和后续派发都会重新检查读取权。补偿后仍须核验原来源。未启用回调的基础嵌入可继续自动摘录，已受控的会话不能通过删除回调解除限制。[分叉](fork.md)后用子会话引用，不能沿用父会话引用。动态撤权还应配置 `AuthorizeForkSource` 逐级复核祖先。整理不会删除完整结果，也不会省去发送前校验历史的读取成本。

分叉截点和已释放写者的订阅尾部可能早于父会话中的首次摘要。启用回调时，创建分叉、交付继承内容或排空旧订阅都会检查该前缀内可整理的普通工具结果。即使截点处尚无摘要，宿主也须允许这些来源的原文范围和已读回的子范围，才能交付历史内容。子会话不会载入截点之后的父消息。

取回始终基于工具输出过滤后的内容。若先从偏移 4500 读回 500 字节，再从这段结果的偏移 320 读回 9 字节，回调将看到原始工具的会话、消息序号、调用 ID 和从偏移 4820 开始的 9 字节。超出上一次取回范围的请求会直接拒绝。再次截取、整理和分叉保留这条映射。授权回调须支持并发和重复检查，不能依赖调用次数。读取权失效或回调缺失时，含已读回内容的会话会拒绝继续派发、回放和订阅交付。恢复授权后才能继续使用。

可运行 `go test -count=1 -run 'Context|Audit' ./test ./internal/projection` 和 [外部嵌入测试](../../examples/embed/history_test.go) 检查全过程。
