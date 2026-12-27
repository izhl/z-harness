# 事件格式 1 的边界

[z-harness](../../README.zh_CN.md) · [English](../event-contract.md) · 简体中文

事件按租户、会话和递增序号定位。批次由存储校验头尾、事件摘要、顺序及同一写入代次。外部存储应使用 [格式契约](../../api/ports/batch.go) 和[固定样本](../../examples/replay/testdata/v1.json) 检查兼容性。读取完整批次才发布投影。回放不需要工具实现、凭据解析器或当前路由。

<a id="loop-hooks"></a>
## 循环生命周期回调

通过 [`api.Options.Hooks`](../../api/api.go) 注册受信任的 [Go 回调](../../api/ports/hooks.go)。`Observe` 接收只读值副本，`Decide` 只在 `model.before` 与 `tool.before` 执行。两条链各自按注册顺序运行，可以互相重叠。不同进程可用会话摘要、`turn_seq` 和 `call_seq` 关联同轮、同一声明的记录。回调不接收调用方上下文值、消息、参数、原始标识、结果正文、凭据或原始错误。请保护包含已注册工具名与会话摘要的诊断记录。

| 阶段 | 对应事实 |
| --- | --- |
| `turn.start/end`、`step.start/end`、`attempt.start/end` | 分别对应轮次、步骤和尝试的持久起止事件。插话和审批续行沿用原轮，后续输入另起一轮。重试仅增加尝试，截断纠正和超窗恢复进入新步骤。预演与流式分片都不计次。 |
| `model.before/return/blocked` | 对应 `request/dispatched` 的派发意图。自定义适配器在发送函数前检查，原生 HTTP 在凭据解析后、实际发送前检查。发送函数返回错误也算返回。否决时不发 HTTP，不报返回。 |
| `approval.wait/decision/resume` | 等待审批、逐项有效决议、全部决议后的继续执行。重复决议无效时不重复通知。 |
| `tool.before/return/blocked` | 以 `tool/dispatch-recorded` 为锚点。原函数实际返回后、过滤输出前才发送返回通知。函数 panic 没有返回通知。人工拒绝没有派发意图，以结果记录为锚点。 |
| `result.commit` | 对应 `tool/result-committed`，包含拒绝或恢复补齐的结果，按声明顺序配对。 |

`seq` 表示锚点序号，派发前、返回及派发拦截共用 `intent_seq`。并行工具返回可乱序。只有持久事件推进游标，回放和游标读取均不触发回调。模型在意图提交后被否决时，实际收包为零，缺少用量证据仍按预留估扣。解析凭据失败且没有意图时释放预留。工具否决使用原有受控拒绝结果。写入结果未知仍需核验。接管只报告新提交和新调用，进程崩溃可能丢失通知，无法保证进程外效果恰好一次。

派发意图落盘后，所有路由都在自定义发送函数或原生 HTTP 传输入口前复核来源授权、取消和任务绝对期限。未配置回调、凭据或仅启用观察时也会检查。决策放行后再核验一次。在回调链前已到期时可以没有 `model.before` 通知。即使实际调用为零，落盘意图在没有用量证据时仍按预留估扣一次，回放与恢复保留该结果。

每个运行时只允许一条活跃决策链，整个链最多等待一秒，并受调用期限和取消约束。并发争用、重入、超时、异常、错误和无效值均拒绝。每项明确返回 `HookAllow` 后仍需通过原有策略、来源、审批期限和取消检查。观察队列容量为 256，满时丢弃新通知。单个观察工作协程为每次回调提供一秒的上下文，关闭时最多再等一秒排空。观察失败不影响已完成操作。回调需响应取消、同步共享状态、避免在回调内启动新工作。Go 不能强制停止不合作的函数。它可以活到运行时关闭之后，阻塞后续观察或继续占用决策名额，运行时不会补开替代协程。

外层请求或回合的期限早于或等于决策期限时，决策链共用外层定时器。决策自身的一秒上限先到时仍阻止派发，模型尝试记为 `policy_blocked`。`model.blocked` 和 `tool.blocked` 在超时时报告 `deadline_exceeded`，取消时报告 `canceled`。回调明确否决时，模型报告 `denied`，工具报告 `hook_denied`。驱动在派发工具前和进入函数前都复核任务绝对期限，即使回调已经放行也要复核。已提交的模型成功记录保持不变。

工具派发意图落盘后，进入函数前发生的超时或取消可在 `tool.blocked` 中看到 `deadline_exceeded` 或 `canceled`。这些仅用于现场诊断。末次策略检查超时时，读工具记录 `tool_failed`，写工具即使未进入函数也保守地保留待核验状态。实际策略否决仍记录 `denied`。增减观察者不改变这些结果。

## 已启用的转换

| 起点 | 合法事件和必要条件 | 投影结果 |
| --- | --- | --- |
| 无会话 | `session/created` 绑定主体和配置，`session/lease-acquired` 取得写权 | 就绪，可接受命令 |
| 已接收 | `command/accepted` 保存摘要、来源和受信边界，`turn/started` 开启一轮，`inbox/spliced` 记录领取或丢弃 | 可恢复的队列，按命令 ID 去重 |
| 已领取 | `user/message-accepted` 与逻辑请求同批，引用领取序号。旧输入按原版规则读取 | 消息已进入历史，悬空领取显式丢弃 |
| 步开始 | `step/started` 绑定轮内序号，`request/envelope-recorded` 对照消息投影，`developer/message-added` 记录当前步可用的计量反馈 | 冻结逻辑请求，工具集合只可缩小 |
| 单次尝试 | `budget/reserved` 和 `request/attempt-started` 同批。`request/dispatched` 单独提交后允许发送，`request/response-started` 最多一次 | 预留和发送证据可区分 |
| 流式交付 | `assistant/frame-committed` 持久化后可见，`policy/decision-recorded` 保存检查结果 | 断流只保留已提交前缀 |
| 尝试结束 | `request/usage-recorded` 与 `request/attempt-ended` 同批。超预留附 `budget/reconciliation-required`。仅已入账或释放时写 `budget/settled`。成功须含 `assistant/message-committed`。策略阻断包含安全锚点，最终失败含 `request/failed`。中断按前缀生成 `assistant/message-interrupted` | 重试保留同一逻辑请求，最终失败不可再次尝试 |
| 工具组 | `tool/call-declared` 与锚点配对。`approval/requested`、`turn/paused` 与 `session/lease-released` 原子暂停。`approval/resolved` 逐项决议，换代后 `turn/resumed` | 审批未完成时整组不派发 |
| 待审取消 | 在原期限内，取消命令、剩余决议、工具结果、排队输入处置、步骤及轮次闭合、回执与租约释放同批提交 | 保留已决项，不写 `turn/resumed`，不派发 |
| 预算核验 | `command/accepted`、`budget/reconciled`、`command/executed`、`session/lease-released` 按序同批提交。前三项标记 `budget-review/v1` | 从批前差额及累计值复核原尝试、证据、主体、余额和回执。只有 `reconciled` 解除预算阻断，不重复结算 |
| 授权后 | `tool/dispatch-recorded` 在执行前写入，`tool/outcome-recorded` 保存证据，`tool/result-committed` 按声明顺序配对 | 只有完整结果进入下一步 |
| 关闭 | `step/ended`、`turn/ended`、`command/executed` 固定对应状态。`Dispose` 释放租约，历史可再次打开 | 可只读重放，后续命令独立去重 |

本地配置用 `system/message-set` 保存初始提示。修复事件 `recovery/tool-result-synthesized` 与 `recovery/turn-closed` 及所属修复批次使用稳定 `recovery_token`。标识包含租户、会话、轮次、步、尝试、调用、关联命令和修复种类，排除租约代次与变化的日志尾。重复修复跳过已有事实。非法组合拒绝写入并返回 `ErrManualRepair`。未知必需事件单独返回 `ErrUnknownEvent`。

<a id="output-truncation"></a>
## 文本达限与不完整响应

| 已确认的事实 | 失败原因 | 交付与结算 |
|---|---|---|
| 完整响应以 `finish_reason=length` 结束，全程无工具调用 | `output_truncated` | 不发布截断的终帧。有可信终态用量时按实结算 |
| `length` 终帧或此前已出现工具调用，或流在工具参数片段中断 | `TOOL_ARGS_TRUNCATED` | 不声明、不派发工具，即使参数恰好是完整 JSON。未闭合的流不采信用量 |
| 普通响应未给出结束原因，SSE 收到 `[DONE]` 但没有结束原因，已收到结束原因却缺少 `[DONE]`，或工具数组刚打开即中断且尚无调用项 | `response_incomplete` | 普通响应不交付正文。流式只保留已提交前缀。缺少完整计量时按预留估扣 |

截断导致本轮结束时，`request/failed`、`request/attempt-ended` 和 `turn/ended` 记录同一原因。已有可见帧时，`assistant/message-interrupted` 记录原前缀和原因。失败回执的 `Output` 为空，超预留仍进入 `needs_verification`。同键重投返回原回执。已有日志沿用当时记录的原因，不根据缺失的原始响应推断历史分类。

普通文本传输中断仍走 `transport` 规则，已有交付帧时禁止自动重试。响应字节超限沿用 `response_too_large`，输入超窗沿用 `context_length_exceeded`。

### 工具参数纠正

原生 HTTP 客户端可通过 `api.Options.CorrectTruncated` 启用。仅当本步提供了工具、确认 `length` 终态，且存在已开始但缺少参数或参数对象未写完的调用时才允许纠正。自定义适配器返回截断错误无法触发。SSE 还须收到 `[DONE]`。

失败、用量、结算、尝试结束、可选的中断锚点与步骤结束同批提交。失败、中断锚点和步骤结束使用 `code=correct-truncated/v1`。原尝试保留 `TOOL_ARGS_TRUNCATED`，不重试、不声明工具。已提交文本帧仍可续读，纠正时不把中断前缀加入消息历史。仅下一逻辑步设置 `Feedback.CorrectTruncated`，照常预检和计量，超预留仍需核验。

`ReplayView.Correction` 记录最近一轮丢弃的步骤和已开始的总步数，仅新轮开始时清空。纠正请求一旦派发，传输失败或重启也不会自动重发。[升级与回退](log-compatibility.md#tool-correction)沿用会话配置绑定。

## 可选的重复工具调用提醒

宿主可设置 `api.Options.RepeatReminder`，从执行成功的只读工具中选择证据完整的结果。回调接收工具名和经过过滤、尚未由运行时截短的结果。返回 false 或发生 panic 时放弃该观察值。回调应无副作用、支持并发，语义变更时更新 `Profile`。参见[外部消费者测试](../../examples/embed/repeat_test.go)。

可比较的 `tool/outcome-recorded` 记录 `comparable=true`。只有配对的 `tool/result-committed` 才按声明顺序推进计数。调用 ID 只用于组内配对。比较工具名、对象键排序后的严格 JSON 参数和经存储摘要核实的完整结果，保留数字写法和数组顺序。投影仅为当前连续段保留一个比较键、次数和待提示的最高阈值。回放不调用宿主回调，也不从整理后的可见历史推断次数。

下一步的 `developer/message-added` 和 `request/envelope-recorded` 记录一致的可选 `feedback.repeat`，包含 `tool`、`count`、`threshold`。回放拒绝与已提交证据不符的次数。原生适配器在计量前生成一条系统消息，自定义适配器自行处理 `Feedback.Repeat`。首次 `request/dispatched` 消耗待提示档位，并通过 `Observation.Repeat` 交付副本。该事件仅证明获准发送，无法证明服务端收到或模型改变行动。传输重试保持冻结内容，不再通知观察者。

<a id="window-recovery"></a>
## 本地摘要与超窗恢复

启用[本地摘要](context.md#local-summaries)时，新会话的 `session/created.auto_policy` 记录 `local-summary/v2`、可选的 `versioned_text_tool`、目标值、保护组数和授权回调状态。旧 v1 会话没有指定来源，旧请求按 v1 规则重建，升级后新请求使用 v2。下列恢复标记保持原值。主路由逻辑请求的 `context_evidence.auto` 保存选择、大小、估算和期限。回放从原始来源与组下标重建逻辑消息。派发时按冻结读数核验报文摘要，账本仍按原规则预留和结算。

符合恢复条件的拒绝没有助手帧。以下事件按顺序在同一批提交。

1. `request/failed` 记录 `context_length_exceeded`，标记 `code=local-summary/v1`，进度按原序号显示标记。
2. `request/usage-recorded`、`budget/settled`、`request/attempt-ended` 闭合原尝试，未知用量按预留结算，普通重试标志为假。
3. `step/ended` 带相同标记。新的 `step/started`、原开发者反馈（如有）和 `request/envelope-recorded` 冻结更小的视图。保留 `previous_attempt`、`original_digest` 和原期限。工具定义及版本、输出上限和重复提醒不变，不领取新输入，也不重复发送观察通知。

新尝试另行预留并取得派发许可。恢复机会在整批提交时消耗，即使派发前进程终止也不重发。缺少结算或新请求、来源不符、期限变化和摘要不匹配均拒绝回放。二次超窗按失败闭合，拒绝响应与摘要不会派发工具。

## 预检拒绝与重试停止

- 已预留的原生 HTTP 尝试在本地获取凭据失败、凭据为空或格式无效时，保留 `request/attempt-started`，不写 `request/dispatched`。以 `credential_unavailable` 闭合失败尝试，`request/usage-recorded` 和 `budget/settled` 对本次尝试的 Token 与费用均记零，不增加估扣次数。先前已发送的尝试独立结算。同键重投沿用原回执，凭据恢复后用新命令继续。
- 服务端返回 HTTP 401 表示已经发送。外部适配器返回凭据错误也不足以证明未发送。存在发送许可且缺少可信用量时仍按预留保守估扣，包括许可提交后发生中断的情况。旧日志按当时的派发及结算记录重放，不追溯改账。
- `request/failed` 的 `preflight/v2` 记录首个拒绝阶段。无尝试时使用主路由。重试沿用冻结的逻辑请求，并按实际路由计量。预算阶段在 `result` 记录最先触发的 `session_tokens`、`turn_tokens` 或 `cost_micros`，硬额度缺少可信计量时记录 `metering`。其他预检阶段不写限制项。检查已知摘要的十六进制格式和可重建的关联。首次预检失败不保存报文原文，回放无法从摘要还原它。
- 取消请求的 `cancel_requested` 回执只说明取消已接收。原命令的执行回执与步骤、轮次闭合同批提交。原尝试已知的失败原因仍写入 `request/attempt-ended.reason`，重试准备中止在 `request/failed.basis` 引用该原因。已派发且无可靠用量时按预留估扣一次，未派发则释放预留。
- 普通 Task 和 Goal 的原生单请求先超时，尝试记为 `request_timeout`，错误匹配 `context.DeadlineExceeded`。任务绝对期限先到则记为 `deadline`，匹配 `ports.ErrLimit`。派发提交或 Hook 放行后的许可复核跨过两个截止点时，也按最先触发的定时器归类。若定时器先到、尝试尚未闭合时再接收到取消，公开错误和 `attempt.end` 保留先前超时，回合、原命令状态及 `Task.Failure` 记为 `canceled`，取消命令保留 `cancel_requested` 回执。终态批次以 `retry-stop/v1` 的 `basis` 引用原超时，停止原因为 `canceled`，不允许重试。取消先发生则仍记为 `canceled`。
- 若取消或超时发生在等待、重测等无完整预检依据的阶段，使用 `request/failed.code=retry-stop/v1`，只记录命令、原尝试、原终因和本次停止原因。已有准备阶段拒绝依据时继续用 `preflight/v2`。重试终态已提交时只引用原尝试，不重复结算。如果取消后立即崩溃，接管者只使用持久化事实，不推测尚未记录的传输结果。详见[兼容与回退](log-compatibility.md)。

## 分支与视图

- `session/forked` 与子会话的 `session/created` 同批出现。载荷中的 `fork` 固定父批尾、种子长度、版本及摘要。读取子会话时逐级核验并重建父前缀，拒绝截断批次、未闭合轮次和未核验的外部效果。详见[分叉](fork.md)。
- `context/compaction-applied` 独占一批。`compaction` 固定分支、来源批尾、版本变化和不受信级别。每个 `shadowed_range` 组保存起始下标、配对的来源标识及截取长度或内联摘要。`digest` 校验变更。撤回使用 `reverts_seq` 指向原事件，不改写历史。
- [跨轮文本摘要](context.md#text-summaries)按会话选用。`session/created.text_keep` 固定保护轮数。`command/accepted` 内的输入标记 `summarizable` 绑定到命令摘要。只从成功闭合的单步纯文本问答重建索引。未启用时省略这两个字段。
- 文本编辑独占一个 `shadowed_range` 组，`source_ids` 每项覆盖原始问答一对，按原始下标连续排列。`meter` 记录本分支唯一的凭据、用量和费用。首批提交与重放均核对版本、来源、近期保护、覆盖范围及计量。撤回沿用被补偿组，不再登记凭据。分支继承截点的视图，重新生成引用，不继承父分支的撤回权或账本。
- 启用视图时，`request/envelope-recorded` 的 `context_evidence` 记录接纳前批尾、投影版本、历史摘要和主路由计量。每次 `request/attempt-started` 用自身 `window` 核对实际报文与预留。重放只使用已提交的记录，不调用计量器。见[上下文管理](context.md)和[持久载荷](../../internal/event/context.go)。
- 委托事件 `delegation/started` 与 `delegation/ended` 仍未实现，按未知强制事件处理。

<a id="external-storage"></a>
## 外部日志与增量读取

[存储端口](../../api/ports/storage.go)保留原有 `SessionLog`、`Reader` 和 `WriteHandle`。外部存储按需实现以下能力，各自独立。存储负责租户隔离、不可变批次、跨批标识唯一性、写权互斥、失效信号和事务耐久性。读取器提供一致快照，分页只接受零值或已提交批尾，结束时返回空页。内核核对每批的身份、序号、代次与摘要。

| 可选能力 | 存储保证 | 内核核对和失效处理 |
|---|---|---|
| `ConditionalLog.AcquireAt` | 同一事务核验租户、会话、批尾序号、代次、批标识、摘要及现有租约，取得新代次并独立提交唯一接管事件 | 前后完整回读，对照原前缀和接管事件。冲突、错误或结果未知时不改走 `AcquireWrite`。旧实现仍须自行保证单写和代次隔离 |
| `VerifiedReader.PrefixCheck` | 关闭读取器后仍能验证原快照前缀和读取资格。无锁、无持久连接，不可只比较最大序号 | 每页最多八批，累计载荷达到 1 MiB 后在完整批尾截页。交付每帧前复核授权和前缀，失效则弃页、报错并保留游标。返回空验证函数时按原批逐帧重读 |
| `VerifiedWriter.VerifyPrefix` | 实现 `AtomicWriter`，证明本租约的已验证前缀未变、后续持久批次与提交一致。不能用进程内计数代替后端证明 | 派发前独立核对当次逻辑请求、预留和尝试两批。缺证返回 `false, nil`，跨租约缺原请求或缺证时完整重放。撤权、失租、损坏返回错误并阻止派发 |

订阅 `after` 可以落在批内，首次查找后只保留批尾位置与摘要。旧订阅只排空本写者截至释放时的记录。授权结果不跨帧复用。验证函数须有界，不能回调同一句柄或把整次历史扫描转移到适配器。无法提供这些保证时只实现基础端口。内存样例见[接管](../../examples/embed/takeover_test.go)、[读量](../../examples/embed/reads_test.go)和[前缀失效](../../examples/embed/prefix_test.go)。

<a id="adapter-meter"></a>
## 自定义模型的终态计量

宿主选择受信的 [`ports.MeteredModel`](../../api/ports/model.go) 后，内核每次尝试仅调用一次 `SendMetered`，优先于 `SendDeltas` 和 `Send`。普通适配器无需改动，仍只在完整有效响应后接受 `ModelResponse.Usage`。发送前的 `TokenCounter` 估量和发送后的实际结算相互独立。

1. 适配器使用本次收到的 `AttemptID`。收到响应头后同步调用一次 `start`，流式内容经 `delta` 交付，不得在返回值中重复输出。回调失败立即停止交付。不得为补取计量再次请求或延迟取消。
2. 适配器负责核实服务端响应身份、唯一终态、协议结束标志、完整用量及总数一致性。流式缺尾、断流、多份冲突读数或无法归属时返回空凭据。内核无法独立查验上游账单。只给实现这些检查的适配器启用此端口。
3. `TerminalUsage` 必须绑定本次尝试、`stop`、`tool_calls` 或 `length` 及两项显式 Token 数。两项均须在 0 至 2³⁰ 内且总和大于零。内核核对响应开始、冻结报文、终态和重复提供的非空读数。无错误时凭据终态必须与响应相同。工具参数错误或明确的输出达限可单独返回终态凭据和错误。
4. 已核验的用量按冻结价格入账一次。即使文本达限、工具参数无效或已确认终态后审核拒绝，结算也不退回预留。计量不能让失败正文或工具调用通过。缺证、错配、传输失败、泛化的未闭合响应和全零均按预留估扣。使用可选端口时，成功正文若缺凭据也按预留估扣。
5. 重试和换路重新生成尝试 ID。超预留时保留失败原因和差额，进入 `needs_verification`。回放读取原结算，不调用适配器。主备路由是否具备此能力写入配置绑定，切换时新建会话，并使用 `Profile` 标明适配器实现版本。

参见[独立嵌入样本](../../examples/embed/metering_test.go)及[错误归属、跨尝试和换路测试](../../test/adapter_metering_test.go)。
