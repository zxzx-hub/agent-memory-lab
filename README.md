# Agent Memory Lab

一个完全本地运行的 Agent Memory 链路验证项目。

它不需要 Docker、PostgreSQL、Redis、pgvector 或真实 LLM。所有运行数据以带 JSON front matter 的 Markdown 文件保存，方便查看、回放和提交安全的示例数据。

## 目标

验证以下闭环：

```text
write 原始事件
  → Working Memory
  → 本地 Job Dispatcher
  → Consolidate Once
  → Evidence + TaskCheckpoint + LongTermCandidate
  → 确定性候选治理
  → LongTermMemory
  → read ContextPackage
  → gc 降权/归档/删除
```

## 运行环境

必须使用 conda 环境 `memory`：

```powershell
cd D:\project\agent-memory-lab
conda run -n memory python --version
conda run -n memory python -m pip install -e ".[dev]"
```

## 演示

```powershell
cd D:\project\agent-memory-lab
conda run -n memory python -m memory_lab.demo --root .\runtime
```

演示会依次写入事件、创建 Consolidate Job、执行 worker、读取 Context Package、执行 GC，并打印 Markdown 文件位置。

也可以只运行一个 worker 批次：

```powershell
conda run -n memory python -m memory_lab.demo --worker --root .\runtime
```

## 数据布局

```text
runtime/tenants/{tenant_id}/
├── events/              # 不可变原始事件
├── workspaces/          # Working Memory
├── evidence/            # Consolidate Once 证据
├── short_term/{task}/   # TaskCheckpoint
├── candidates/          # LongTermCandidate
├── long_term/           # LongTermMemory
├── jobs/{status}/       # pending/running/completed/failed
├── batches/              # 收束批次提交标记
└── audit/               # 不含正文的最小审计
```

每个 Markdown 文件的元数据是 JSON front matter，正文仍然是普通 Markdown。解析器使用 JSON 而不是不完整的手写 YAML 解析，确保列表引用在重启后不丢失。

## Browser demo

The project also includes an independent static page in `front/`. It talks to
the local standard-library JSON API; Markdown remains the only persistence
backend.

Start the API in one PowerShell:

```powershell
cd D:\project\agent-memory-lab
conda run -n memory python -m memory_lab.http_api --host 127.0.0.1 --port 8780 --root .\runtime
```

Start the static page in a second PowerShell:

```powershell
cd D:\project\agent-memory-lab\front
conda run -n memory python -m http.server 5500 --bind 127.0.0.1
```

Open <http://127.0.0.1:5500>. The page can write events, run the local worker,
execute Consolidate Once, display Context Package, and evaluate GC. The
development Tenant ID is sent as an HTTP header and is converted to a
server-side `TenantContext`; it is never trusted from a request body.

## Python API

```python
from pathlib import Path

from memory_lab.domain import (
    EventWriteRequest,
    ReadRequest,
    TenantContext,
)
from memory_lab.services.memory_service import MemoryService
from memory_lab.storage.markdown_store import MarkdownStore

ctx = TenantContext(
    tenant_id="tenant_a",
    principal_id="user_demo",
    auth_source="development",
    trace_id="trace_001",
)
service = MemoryService(MarkdownStore(Path("runtime")))

result = service.write(
    ctx,
    EventWriteRequest(
        workspace_id="ws_001",
        task_id="task_001",
        content="以后讲技术方案时，先讲总体架构，再展开字段和代码。",
        idempotency_key="event_001",
    ),
)

# 调度任务不会由 read 隐式执行；显式运行单租户 worker。
service.dispatcher.run_once(ctx)
package = service.read(ctx, ReadRequest(workspace_id="ws_001", query="总体架构"))
```

## 测试

```powershell
conda run -n memory python -m pytest -q
conda run -n memory python -m ruff check .
conda run -n memory python -m compileall -q src tests
```

## 设计边界

这是验证项目，不是生产存储。Markdown 文件适合观察状态机、失败恢复和租户隔离，不适合高并发、多进程写入或大规模语义检索。未来可以在不改动领域服务的情况下替换 `MarkdownStore` 和 `LocalJobDispatcher`。
