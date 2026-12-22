# ZIT 1.0 · z-harness Statement on Independent Development and Use Agreement

**The software is licensed under [MIT](LICENSE).** Part I states the project's position. Part II is a separate agreement for the parties' authorized representatives to sign. No one needs to sign ZIT to exercise the rights granted under MIT. Reading, accessing, downloading, using, contributing to, forking, or redistributing the project does not constitute acceptance of this agreement. Including this file in the repository does not automatically bind any organization.

## Part I. Public statement

### Independent development and Claude Code

z-harness encourages developers to study publicly documented design ideas and interaction patterns in tools such as Claude Code and to implement them independently, subject to applicable laws, licenses, and terms of service. Examples include tool calls, permission prompts, and context management. Contributors must have the right to submit their contributions under MIT.

This project has no authority to grant anyone permission to use Anthropic's code, prompts, documentation, trademarks, nonpublic information, or any other third-party materials. Do not submit unauthorized content to this project. References to Claude Code identify a subject of study only and imply no affiliation, partnership, or endorsement. See the [Claude Code license information](https://github.com/anthropics/claude-code/blob/main/LICENSE.md) and [applicable terms](https://code.claude.com/docs/en/legal-and-compliance).

### Statement addressed to Anthropic

**z-harness expressly objects to Anthropic, PBC and any organization or individual acting on its behalf using this project for model training, vector embeddings, retrieval indexing, or product integration.** The project asks them to exclude the project and its materials in mirrors and forks from these uses and to refrain from commissioning others to carry out these activities on their behalf. Part II describes the scope in detail.

This statement publicly expresses the project's wishes. It does not amend MIT, unilaterally revoke existing permissions, or guarantee that any third party has accepted or acted on the request. Independent developers may choose their own tools. Before submitting material to a third-party service, review the service's terms, its data settings, and your own confidentiality obligations.

## Part II. ZIT Use Agreement for separate signature

### 1. Parties and scope

Party A is the party named on the signature page that holds the relevant rights in the Covered Materials or has the corresponding authorization. Party B is Anthropic, PBC, one of its affiliates, or a service provider acting on its behalf, as identified on the signature page. Each signatory represents only the entities it is authorized to represent.

“Covered Materials” means the source code, documentation, examples, tests, synthetic data, and configuration in the z-harness version or commit specified on the signature page. This includes the same materials obtained from copies, forks, mirrors, or third parties, as well as identifiable excerpts. Independently implemented general ideas and methods fall outside the Covered Materials. Additional versions are covered only when both parties confirm their inclusion in writing.

### 2. Commitments of Party B

During the agreed term, Party B shall not perform any of the following activities for the research, models, products, or services of Anthropic or its affiliates. This prohibition also covers commissioning others to perform these activities or knowingly assisting others in doing so.

- Scrape, collect, copy, retain, or organize the Covered Materials for the purposes listed in this section, or incorporate them into corpora, training sets, evaluation sets, or synthetic data generation processes.
- Use the Covered Materials for pretraining, continued training, fine-tuning, reinforcement learning, distillation, model evaluation, or model improvement.
- Generate or store vector embeddings of the Covered Materials, or use them to build retrieval indexes, knowledge bases, or retrieval-augmented generation systems.
- Embed, port, package, or integrate the Covered Materials or their implementation code into internal tools, products, services, or development kits.

Party B shall ensure that personnel and contractors who process the Covered Materials on its behalf comply with the same restrictions on use. Party B remains responsible for the processing it commissions. Affiliation alone does not bind a third party to this agreement if it has neither signed the agreement nor been represented by a legally authorized representative.

### 3. Exceptions, corrective action, and effect

The parties may agree in writing to exceptions for specific uses. Section 2 does not restrict the minimum processing necessary to implement exclusions, investigate misuse, or comply with mandatory legal obligations. Upon discovering a use that violates this agreement, Party B shall promptly stop that use and notify Party A. It shall promptly isolate and remove all materials, vectors, and indexes under its control that it retained for that use and describe the scope of the impact and the corrective measures taken. Party B shall isolate any material it is legally required to retain and shall not use it for any other purpose.

Once authorized representatives of both parties sign this agreement in writing, it takes effect as specified on the signature page. Section 2 constitutes a separate contractual commitment between the signatories. The MIT license text, the rights of other users, and the conditions for downstream contributions remain unchanged. This agreement grants no rights in third-party materials and does not restrict rights that cannot be excluded under applicable law. Amendments and early termination require the written agreement of both parties.

### 4. Signature page

Complete and sign a separate copy. Keep signatures and private contact details out of the public repository.

| Item | To be completed by the parties |
| --- | --- |
| Party A's full name, authorized representative, and method of notice | |
| Party B's full name, authorized representative, and method of notice | |
| Repository, commit ID or version, and expressly excluded materials | |
| Effective date and term | |
| Agreed exceptions, governing law, and method of dispute resolution | |
| Party A's signature and date | |
| Party B's signature and date | |

## Public notice to Anthropic

z-harness expressly objects to Anthropic, PBC and anyone acting on its behalf using project materials for model training, fine-tuning, distillation, evaluation, synthetic data generation, vector embeddings, retrieval indexing, or integration into products or services. We request that these materials be excluded from such uses.

Contributors may study publicly documented ideas behind Claude Code and implement them independently, subject to applicable law and third-party terms. This project grants no rights to Anthropic materials.

[MIT](LICENSE) is the sole software license. This notice does not amend it. The separate ZIT agreement above applies only to parties that expressly sign it. No signature is required to exercise MIT rights.
