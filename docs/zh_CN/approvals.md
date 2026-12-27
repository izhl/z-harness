# 审批、取消与核验

[z-harness](../../README.zh_CN.md) · [English](../approvals.md) · 简体中文

## 先配置可信入口

`Policy` 每次接收租户、会话和工具调用。未配置时禁止执行工具。`AuthorizeControl` 单独授权控制命令，默认拒绝。请求内容和模型输出都不能授予权限。

写工具始终需要审批。只读工具也能设置 `RequiresApproval`。启用 `IndependentReview` 时，宿主还须通过 `ControlSubject` 从已认证上下文返回复核人的稳定身份。宿主负责解析别名、代理和共享账号，无法确定实际人员时应拒绝。与发起人相同的身份不能批准或核验独立复核工具。

## 按调用决定

出现 `awaiting_approval` 后，从 `Replay(ctx, tenant, session)` 返回的 `Pending` 读取整组 `Calls`、待审批项 `Items` 和绝对期限 `Deadline`。按 `CallID` 关联工具名、参数和审批项。以下代码提交已经由可信界面确认的一项决议。

```go
item := view.Pending.Items[index]
receipt, err := runtime.SubmitControl(ctx, ports.ControlCommand{
    TenantID:      view.TenantID,
    SessionID:     view.SessionID,
    ID:            decisionID,
    Kind:          ports.Approve,
    Reference:     view.Pending.Reference,
    CallID:        item.CallID,
    ArgumentsHash: item.ArgumentsHash,
})
```

- `Approve` 和 `Reject` 只影响未决项。省略 `CallID` 和 `ArgumentsHash` 可一次处理全部未决项。兼容原整组拒绝行为，首次决议直接拒绝全组时，组内无需审批的工具也会跳过。
- 每次操作分配稳定命令 ID。重投同一命令返回原收执。同 ID 改变内容会返回 `ErrCommandConflict`。晚到的新命令记录 `no_effect`，不改写终态。
- 全部决议前禁止任何派发。完成决议时原子写入并释放短租约。新写者重新核验参数、权限、期限及配置，失败只阻断对应调用。只读工具需显式声明 `ParallelSafe` 才能并行。独占工具等待前一段完成，所有结果均按模型声明顺序提交。
- 控制收执表示决议已执行。若接管或执行失败，调用可能同时返回收执和错误。先查询原输入的 `ReplayView.Receipts`，已完成决议但尚未恢复时可调用 `Resume`。重复投递决议不会重新派发。

暂停时原写租约已释放。原句柄可用 `Steering` 或 `FollowUp` 明确排队，均不能替代审批。`Cancel` 的 `Target` 必须是原输入命令 ID。取消会关闭本组并丢弃待处理输入，`KeepInbox` 可保留队列。关闭运行时不会自动取消已持久化的审批。

## 重启后取消待审轮次

即使 `Resume` 返回 `ErrApprovalRequired` 且没有句柄，宿主也可以直接提交取消。先从原输入回执或 `ReplayView.Receipts` 中状态为 `Paused` 的记录取得原命令 ID。`Pending.Reference` 只用于批准和拒绝。

```go
receipt, err := runtime.SubmitControl(ctx, ports.ControlCommand{
    TenantID: view.TenantID, SessionID: view.SessionID, ID: cancelID,
    Kind: ports.CancelPaused, Reference: string(originalInputID),
})
```

只取消目标轮次中仍有未决项的审批组。取消胜出时返回 `cancel_requested`，原命令和排队输入均为 `Canceled`，保留已决项，整组不再派发。需要保留队列时，仍须使用原句柄的 `Cancel` 和 `KeepInbox`。已经到期时按原期限闭合，触发超时的取消返回 `no_effect`。目标已结束或已换轮时新取消会被拒绝。重投使用原取消 ID 和同一主体。

## 逐项丢弃未领取的用户输入

受检查任务和 Goal 的首条提示使用普通 `AgentHandle.Inject`。新插话只属于尚未结束的轮次。新的后续输入可在轮内排队，也可在自然完成、写者空闲且队列为空时通过 `Inject` 开启独立任务。`LiveRuntime.Queue` 仅在有可接收轮次时接纳新输入。空闲时不符合条件的新输入返回 `ErrBusy`，不追加事件。通过授权的同 ID、同输入重投取得当前回执，异文冲突。旧审批句柄不能给另一次暂停添加输入。普通会话保留原行为。

有效旧日志中，`ready` 时滞留的用户队首或 `completed` 后滞留的插话也可按下文逐项丢弃。自然完成后可正常领取的后续输入仍按原路径推进。

启用任务检查或 Goal 后，失败、保留队列的取消或中断可能留下用户输入。先私下回放并核对队首，释放仍持有的写句柄。使用支持原子提交的存储，并在 `AuthorizeControl` 中单独授权 `DiscardQueued`。只有 `view.DiscardableInput()` 返回非空且用户确认丢弃时才提交。

```go
receipt, err := runtime.SubmitControl(ctx, ports.ControlCommand{
    TenantID: view.TenantID, SessionID: view.SessionID, ID: discardID,
    Kind: ports.DiscardQueued, Reference: string(view.DiscardableInput()),
})
```

本次只处理队首的一条插话或后续输入。控制回执为 `cancel_requested`，原输入在同一批次中得到 `executed` / `canceled` 回执。重试使用同一主体、控制 ID 和原目标 ID。新控制指向过期目标时会被拒绝。审批、待核验写入、待核账和自动续轮不能用此命令跳过。每次丢弃后重新回放，再决定是否处理下一项。队列清空后可通过 `Resume` 和新 ID 的 `Inject` 开始独立任务，沿用会话账本。参见 [CLI 操作示例](../live.md#discard-a-queued-input-after-a-failed-task)。

## 期限与重启

本地运行时使用 `ApprovalTTL` 计算一次绝对期限。`Clock` 可注入受信时钟和单次计时器。回调只能唤醒检查，取得写权后再读取时刻，恰好到期时按超时处理。重启后宿主应对已知会话调用 `Resume`，以恢复原期限的定时器。单纯 `Replay` 不启动调度。仍有未决项时 `Resume` 返回 `ErrApprovalRequired`。

全部决议完成后，内核对每个需审批的调用分别在记录派发意图前和启动工具前复核原始期限。任一次检查时已到期，该项返回 `denied`，结果码为 `TOOL_POLICY_BLOCKED`。已经启动的工具沿用自身超时设置，无需审批的调用仍按原策略执行。

任一未决项超时，整个步骤在同一批次写入剩余决议、按序结果、失败终态和写权释放。该路径不恢复模型或工具。结果事件的 `code` 区分三种情况。

| 调用状态 | 结果码 |
|---|---|
| 尚未决议 | `APPROVAL_TIMEOUT` |
| 已批准或无需审批，尚未派发 | `ABORTED_BEFORE_DISPATCH` |
| 策略拒绝或审批拒绝 | `TOOL_POLICY_BLOCKED` |

## 结果未知时

每项工具在执行前提交派发键。该键绑定租户、会话、轮次、步骤、调用、参数、版本与配置。它限定在这一次调用，应用仍应自行防止跨会话的业务重复。

| `ToolSpec.Idempotency` | 宿主回调 |
|---|---|
| `Manual`，默认 | `Execute`，由人员查证外部状态 |
| `NativeKey` | `ExecuteWithKey`，将持久派发键传给接收方 |
| `Queryable` | `ExecuteWithKey` 和只读 `LookupOutcome`，按同一键查证 |

对结果未知的写入，运行时保留 `outcome_unknown` 历史并阻止新增操作。释放仍持有的写句柄后，针对 `ReplayView.Unverified` 中的派发引用提交 `VerifyOutcome`。在 `Verifications[reference]` 读取对应的 `CallID`、`ArgumentsHash` 并原样附上。

人工核验填写 `Conclusion` 和非空 `Evidence`。只提供可审计的证据标识，禁止填入凭据或报告正文。`ConfirmedSuccess` 和 `ConfirmedFailure` 可解除该项阻断。`Inconclusive` 保留未知状态。旧客户端仅提交证据标识时按已核验处理，不推断成功或失败。查询型工具可指定 `QueryOutcome` 并留空 `Evidence`，由只读回调返回结论及证据标识。

核验人、结论及证据引用进入控制命令收执。矛盾结论产生冲突审计，不覆盖此前结论。核验不调用执行函数，不追加第二个工具结果，不自动重发。

## 超预留用量核账

`needs_verification` 也可能来自预算差额。按模型尝试 ID 查看 `ReplayView.BudgetReviews` 中的用量、冻结价格、费用及 `Variance`。输入、输出、总 Token 和费用差额均为相对预留的有符号值，`Booked` 表示是否已经入账。即使总量未超预留，单项超额也须核验。

先释放仍持有的写句柄，或重启后在 `Resume` 前提交。宿主在 `AuthorizeControl` 中按命令种类、租户、会话、尝试及证据授权，通过 `ControlSubject` 绑定核账人。宿主负责对照实际账单，`Evidence` 只传可审计的非空引用，避免写入凭据和账单正文。

```go
receipt, err := runtime.SubmitControl(ctx, ports.ControlCommand{
    TenantID: view.TenantID, SessionID: view.SessionID, ID: reviewID,
    Kind: ports.ReconcileBudget, Reference: string(attemptID),
    Conclusion: ports.ConfirmedSuccess, Evidence: invoiceRef,
})
```

| 控制回执 `Output` | 后续处理 |
|---|---|
| `inconclusive` | 证据不足时提交 `ports.Inconclusive` 和工单引用。保持暂停，补证后换新命令 ID |
| `unbooked` | 原账本无法容纳该笔用量，保留未入账事实，继续阻断 |
| `budget_exhausted` | 已确认用量，累计 Token 或费用余额耗尽，继续阻断 |
| `reconciled` | 已确认且已入账，累计余额仍可用。无其他待核验项时会话转为 `Interrupted`，宿主可 `Resume` 后提交新输入，仍须通过完整预检 |

核账不会修改原输入回执、补扣、退款或重发。`VerifyOutcome` 只处理工具派发键。两种新增控制均须在提交和交付回执时通过授权。若提交后失去交付权限，恢复授权再以同一主体、同一内容及同一命令 ID 重投，读取原回执。
