# Agent Memory Lab 工程规则

本项目是一个不依赖 Docker、PostgreSQL、Redis 或真实 LLM 的本地记忆链路验证项目。

## 事实来源与范围

- 领域语义参考 `D:\project\memorydemo\backend\docs\agent-memory-design.html`。
- 本项目只验证原始事件、Working Memory、Consolidate Once、Short-Term Memory、Long-Term Candidate、Long-Term Memory、read、gc 和本地调度。
- 运行数据保存在 `runtime/` 下的 Markdown 文件中；`runtime/` 不得提交到 Git。
- 本项目不是生产数据库实现。将来可以替换 MarkdownStore，但领域服务和测试应保持可复用。

## 不变量

- `tenant_id` 只能来自服务端创建的冻结 `TenantContext`，请求正文不得覆盖它。
- 所有 Store 和 Scheduler 操作必须显式接收 `TenantContext`，并且首先限定租户目录。
- Working Memory 定位为 `(tenant_id, workspace_id)`。
- Short-Term Memory 按 `(tenant_id, task_id)` 恢复。
- Long-Term Memory 定位为 `(tenant_id, memory_id)`。
- Consolidate Once 只处理游标之后的事件，并行生成 Evidence、TaskCheckpoint 和 LongTermCandidate。
- 三类收束结果都准备成功后才推进游标。失败可以留下 staging 文件，但不可推进游标；重试必须使用稳定批次 ID 幂等覆盖。
- Long-Term Candidate 只能引用原始事件和 Evidence，不能从 TaskCheckpoint 派生。
- read 不得隐式治理候选；候选治理由本地调度任务执行。
- GC 不删除原始事件。显式删除使用 `pending_delete -> tombstoned -> purged` 的本地简化流程，tombstone 不包含正文。
- Markdown 是事实存储；调度任务、审计和索引都只能保存安全标识，不保存跨租户正文。

## Python 环境与执行流程

- 所有 Python 命令必须在名为 `memory` 的 conda 环境中执行。
- 开发前检查 `conda run -n memory python --version`，要求 Python 3.12。
- 修改前检查现有代码并给出计划；修改后运行测试、格式检查和编译检查。
- 不使用真实网络模型；默认 Consolidator 是确定性的。
- 新增能力必须有测试，禁止用空 `pass` 或伪成功替代实现。
