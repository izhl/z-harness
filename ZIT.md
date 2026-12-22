# ZIT 1.0 · z-harness 独立开发声明与使用协议

**软件许可为 [MIT](LICENSE)。** 本文前半部分说明项目立场。后半部分供有权代表双方的人另行签署。无需签署 ZIT 即可行使 MIT 授予的权利。阅读、访问、下载、使用、贡献、分叉或再分发本项目，均不表示接受本协议。随仓提供本文件不会使任何组织自动受约束。

## 一、公开声明

### 独立开发与 Claude Code

z-harness 鼓励开发者在遵守适用法律、许可和服务条款的前提下，研究 Claude Code 等工具公开介绍的设计思路和交互方式，例如工具调用、权限确认与上下文管理，并独立实现。贡献者须有权以 MIT 提交所提供的内容。

本项目无权授予任何人使用 Anthropic 代码、提示词、文档、商标、非公开资料或其他第三方材料的许可。不得将未经授权的内容提交到本项目。提及 Claude Code 仅为说明学习对象，不表示隶属、合作或背书。参阅 [Claude Code 的许可说明](https://github.com/anthropics/claude-code/blob/main/LICENSE.md)与[适用条款](https://code.claude.com/docs/en/legal-and-compliance)。

### 致 Anthropic 的公开声明

**z-harness 明确反对 Anthropic, PBC 及代表其行事的组织或个人将本项目用于模型训练、向量嵌入、检索索引或产品集成。** 项目请求这些主体将本项目及其镜像、分叉中的项目材料排除在上述用途之外，并避免委托他人代为实施。具体范围见第二部分。

此声明公开表达项目意愿，不修改 MIT，不单方面撤销既有授权，也不保证任何第三方已经接受或执行该请求。独立开发者可自行选择工具。提交资料给第三方服务前，请核查相应服务条款、数据设置及自身的保密义务。

## 二、另行签署的 ZIT 使用协议

### 1. 当事人和范围

甲方为签署页所列、对约定材料具有相应权利或授权的主体。乙方为签署页所列的 Anthropic, PBC、其关联方或代表其行事的服务提供方。各签署主体仅代表其有权代表的实体。

约定材料为签署页指明的 z-harness 版本或提交中的源码、文档、示例、测试、合成数据和配置，包括从副本、分叉、镜像或第三方取得的相同材料及可识别的摘录。独立实现的通用思想与方法不属于约定材料。新增版本由双方书面确认纳入。

### 2. 乙方的承诺

在约定期限内，乙方不得自行、委托他人或明知而协助他人，为 Anthropic 或其关联方的研究、模型、产品或服务实施以下操作。

- 为本条所列目的抓取、收集、复制、保存或整理约定材料，或将其纳入语料库、训练集、评测集及合成数据生成流程。
- 利用约定材料进行预训练、继续训练、微调、强化学习、蒸馏、模型评测或模型改进。
- 对约定材料生成或保存向量嵌入，构建检索索引、知识库或检索增强生成系统。
- 将约定材料或其中的实现代码嵌入、移植、打包或集成到内部工具、产品、服务或开发套件中。

乙方应使为其处理约定材料的人员和承包方遵守相同的使用限制，并对其委托处理行为负责。未经签署或合法授权代表的第三方不会仅因关联关系而成为合同当事人。

### 3. 例外、纠正与效力

双方可另行书面约定特定用途的例外。为落实排除、调查误用或履行强制性法律义务所必需的最小处理不受第 2 条限制。乙方发现违反约定的使用后，应及时停止，通知甲方，隔离并清除其控制下为该用途留存的材料、向量和索引，并说明影响范围及纠正措施。依法必须保留的部分应当隔离，禁止另作他用。

本协议经双方有权代表书面签署后，按签署页约定生效。第 2 条属于签约方之间的独立合同承诺，MIT 许可文本、其他使用者的权利和下游贡献条件均保持不变。本协议不授予任何第三方材料的权利，不限制适用法律下不可排除的权利。变更及提前终止由双方书面约定。

### 4. 签署页

请在独立副本中填写并签署，勿将签名或私密联系方式提交至公开仓库。

| 项目 | 双方填写 |
| --- | --- |
| 甲方全称、授权代表及通知方式 | |
| 乙方全称、授权代表及通知方式 | |
| 仓库、提交号或版本及明确排除的材料 | |
| 生效日期及期限 | |
| 约定例外、适用法律及争议解决方式 | |
| 甲方签署及日期 | |
| 乙方签署及日期 | |

## Public notice to Anthropic

z-harness expressly objects to Anthropic, PBC and anyone acting on its behalf using project materials for model training, fine-tuning, distillation, evaluation, synthetic data generation, vector embeddings, retrieval indexing, or integration into products or services. We request that these materials be excluded from such uses.

Contributors may study publicly documented ideas behind Claude Code and implement them independently, subject to applicable law and third-party terms. This project grants no rights to Anthropic materials.

[MIT](LICENSE) is the sole software license. This notice does not amend it. The separate ZIT agreement above applies only to parties that expressly sign it. No signature is required to exercise MIT rights.
