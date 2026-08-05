"""Command-line demo for the full local memory loop."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from pathlib import Path

from memory_lab.domain import (
    EventWriteRequest,
    GCMode,
    GCRequest,
    ReadRequest,
    TenantContext,
)
from memory_lab.services.memory_service import MemoryService
from memory_lab.storage.markdown_store import MarkdownStore

if sys.platform == "win32":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def _context(tenant_id: str = "tenant_demo") -> TenantContext:
    return TenantContext(
        tenant_id=tenant_id,
        principal_id="user_demo",
        auth_source="development",
        trace_id="demo_trace",
    )


def _run_worker(service: MemoryService, ctx: TenantContext) -> None:
    for _ in range(8):
        completed = service.dispatcher.run_once(ctx)
        if not completed:
            break


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="runtime")
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--worker", action="store_true")
    args = parser.parse_args()
    root = Path(args.root)
    if args.reset and root.exists():
        shutil.rmtree(root)

    service = MemoryService(MarkdownStore(root))
    ctx = _context()
    if args.worker:
        _run_worker(service, ctx)
        print(json.dumps(service.store.stats(ctx), ensure_ascii=False, indent=2))
        return

    messages = [
        "我正在验证本地 Agent Memory 工作区。",
        "当前任务是验证 write、read、gc 和本地调度。",
        "以后讲技术方案时，先讲总体架构，再展开字段和代码。",
    ]
    print("[1] write 原始事件")
    for index, content in enumerate(messages, 1):
        result = service.write(
            ctx,
            EventWriteRequest(
                workspace_id="demo_workspace",
                task_id="demo_task",
                content=content,
                idempotency_key=f"demo_event_{index}",
            ),
        )
        print(f"  {result.status}: {result.event_id or result.scheduled_job_id}")

    print("[2] worker 执行 Consolidate Once 和候选治理")
    _run_worker(service, ctx)

    print("[3] read ContextPackage")
    result = service.read(
        ctx,
        ReadRequest(
            workspace_id="demo_workspace", task_id="demo_task", query="总体架构"
        ),
    )
    package = result.context_package
    working_messages = (
        package.working_memory.message_count if package.working_memory else 0
    )
    checkpoint_no = (
        package.task_checkpoint.checkpoint_no if package.task_checkpoint else None
    )
    print(f"  working messages: {working_messages}")
    print(f"  checkpoint: {checkpoint_no}")
    print(f"  preferences: {[item.content for item in package.preferences]}")

    print("[4] gc evaluate")
    gc_result = service.gc(ctx, GCRequest(mode=GCMode.EVALUATE, min_confidence=0.95))
    print(f"  evaluated={gc_result.evaluated_count}, actions={len(gc_result.actions)}")
    print("[5] persisted files")
    for path in sorted(root.rglob("*.md")):
        print(f"  {path.relative_to(root)}")


def worker_main() -> None:
    """Console-script-compatible worker entry point."""
    if "--worker" not in sys.argv[1:]:
        sys.argv.append("--worker")
    main()


if __name__ == "__main__":
    main()
