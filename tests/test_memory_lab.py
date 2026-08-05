from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from memory_lab.domain import (
    ConsolidateWriteRequest,
    ConsolidationFailure,
    EventWriteRequest,
    GCMode,
    GCRequest,
    MemoryStatus,
    ReadMode,
    ReadRequest,
    TenantContext,
)
from memory_lab.service import MemoryService as LegacyMemoryService
from memory_lab.services.consolidate_once import ConsolidationPolicy
from memory_lab.services.memory_service import MemoryService
from memory_lab.storage.markdown_store import MarkdownStore


@pytest.fixture
def ctx() -> TenantContext:
    return TenantContext(
        tenant_id="tenant_a",
        principal_id="user_shared",
        auth_source="test",
        trace_id="trace_a",
    )


@pytest.fixture
def service(tmp_path: Path) -> MemoryService:
    return MemoryService(
        MarkdownStore(tmp_path / "runtime"), policy=ConsolidationPolicy(3)
    )


def drain(service: MemoryService, ctx: TenantContext) -> None:
    for _ in range(8):
        if not service.dispatcher.run_once(ctx):
            return


def test_legacy_service_import_remains_compatible() -> None:
    assert LegacyMemoryService is MemoryService


def consolidate(
    service: MemoryService, ctx: TenantContext, workspace: str = "ws_shared"
):
    result = service.write(
        ctx,
        ConsolidateWriteRequest(workspace_id=workspace),
    )
    assert result.consolidation is not None
    return result.consolidation


def write_event(
    service: MemoryService,
    ctx: TenantContext,
    content: str,
    key: str,
    *,
    workspace: str = "ws_shared",
    task: str = "task_shared",
    force: bool = False,
):
    return service.write(
        ctx,
        EventWriteRequest(
            workspace_id=workspace,
            task_id=task,
            content=content,
            idempotency_key=key,
            force_consolidate=force,
        ),
    )


def prepare_long_term(
    service: MemoryService, ctx: TenantContext, prefix: str = "a"
) -> None:
    for index, content in enumerate(
        [
            f"{prefix} event one",
            f"{prefix} event two",
            f"{prefix} preference: 以后先讲总体架构",
        ],
        1,
    ):
        write_event(service, ctx, content, f"{prefix}-{index}")
    drain(service, ctx)


def test_tenant_context_is_frozen_and_request_cannot_supply_tenant() -> None:
    context = TenantContext(
        tenant_id="tenant_a", principal_id="user", auth_source="test", trace_id="t"
    )
    with pytest.raises(ValidationError):
        context.tenant_id = "tenant_b"  # type: ignore[misc]
    with pytest.raises(ValidationError):
        EventWriteRequest(workspace_id="ws", content="x", tenant_id="tenant_b")


def test_write_is_idempotent_and_updates_working_memory(
    service: MemoryService, ctx: TenantContext
) -> None:
    first = write_event(service, ctx, "hello", "same-event")
    second = write_event(service, ctx, "hello", "same-event")
    assert first.status == "created"
    assert second.status == "duplicate"
    working = service.store.load_working_memory(ctx, "ws_shared")
    assert working.message_count == 1
    assert len(service.store.list_events_after(ctx, "ws_shared", None)) == 1


def test_write_schedules_consolidation_instead_of_running_it_inline(
    service: MemoryService, ctx: TenantContext
) -> None:
    results = [write_event(service, ctx, f"message {i}", f"key-{i}") for i in range(3)]
    assert results[-1].status == "scheduled"
    assert service.store.stats(ctx)["jobs_pending"] == 1
    assert service.store.stats(ctx)["evidence"] == 0
    service.dispatcher.run_once(ctx)
    assert service.store.stats(ctx)["evidence"] == 3


def test_consolidate_once_creates_three_siblings_and_advances_cursor(
    service: MemoryService, ctx: TenantContext
) -> None:
    write_event(service, ctx, "one", "one")
    write_event(
        service, ctx, "以后讲技术方案时，先讲总体架构，再展开字段和代码。", "two"
    )
    output = consolidate(service, ctx)
    assert len(output.evidence) == 2
    assert output.task_checkpoint is not None
    assert output.long_term_candidates
    assert output.cursor_after is not None
    working = service.store.load_working_memory(ctx, "ws_shared")
    assert working.consolidated_until_event_id == output.cursor_after
    candidates = service.store.list_candidates(ctx)
    assert candidates[0].source_event_ids
    assert candidates[0].evidence_ids
    assert candidates[0].source_event_ids[0] != output.task_checkpoint.checkpoint_id


@pytest.mark.parametrize("stage", ["evidence", "checkpoint", "candidate"])
def test_consolidation_failure_does_not_advance_cursor_and_retry_is_safe(
    service: MemoryService,
    ctx: TenantContext,
    stage: str,
) -> None:
    write_event(service, ctx, "one", "one")
    write_event(service, ctx, "two", "two")
    service.store.failure_stage = stage
    with pytest.raises(ConsolidationFailure):
        consolidate(service, ctx)
    assert (
        service.store.load_working_memory(ctx, "ws_shared").consolidated_until_event_id
        is None
    )
    output = consolidate(service, ctx)
    assert output.cursor_after is not None
    assert len(service.store.list_events_after(ctx, "ws_shared", None)) == 2


def test_cursor_failure_retries_same_batch_without_duplicate_files(
    service: MemoryService, ctx: TenantContext
) -> None:
    write_event(service, ctx, "one", "one")
    write_event(service, ctx, "two", "two")
    service.store.failure_stage = "cursor"
    with pytest.raises(ConsolidationFailure):
        consolidate(service, ctx)
    assert (
        service.store.load_working_memory(ctx, "ws_shared").consolidated_until_event_id
        is None
    )
    consolidate(service, ctx)
    assert len(service.store.list_candidates(ctx)) == 2
    assert len(service.store.list_events_after(ctx, "ws_shared", None)) == 2


def test_scheduler_governs_candidates_but_read_does_not_mutate_candidates(
    service: MemoryService, ctx: TenantContext
) -> None:
    write_event(service, ctx, "以后先讲总体架构", "one")
    consolidate(service, ctx)
    assert service.store.list_candidates(ctx)[0].governance_status.value == "pending"
    service.read(ctx, ReadRequest(mode=ReadMode.SEARCH, query="总体架构"))
    assert service.store.list_candidates(ctx)[0].governance_status.value == "pending"
    service.dispatcher.run_once(ctx)
    service.dispatcher.run_once(ctx)
    assert service.store.list_active_memories(ctx)


def test_read_returns_workspace_checkpoint_and_grouped_long_term(
    service: MemoryService, ctx: TenantContext
) -> None:
    prepare_long_term(service, ctx)
    result = service.read(
        ctx,
        ReadRequest(workspace_id="ws_shared", task_id="task_shared", query="总体架构"),
    )
    package = result.context_package
    assert package.working_memory is not None
    assert package.task_checkpoint is not None
    assert package.preferences
    assert package.preferences[0].memory_id


def test_read_token_budget_separates_recall_from_use(
    service: MemoryService, ctx: TenantContext
) -> None:
    prepare_long_term(service, ctx)
    result = service.read(
        ctx, ReadRequest(workspace_id="ws_shared", token_budget=1, top_k=10)
    )
    assert result.context_package.excluded_memory_ids
    for memory in service.store.list_active_memories(ctx):
        assert memory.recalled_count >= 1


def test_same_ids_are_isolated_between_tenants(tmp_path: Path) -> None:
    store = MarkdownStore(tmp_path / "runtime")
    service = MemoryService(store)
    a = TenantContext(
        tenant_id="tenant_a",
        principal_id="user_shared",
        auth_source="test",
        trace_id="a",
    )
    b = TenantContext(
        tenant_id="tenant_b",
        principal_id="user_shared",
        auth_source="test",
        trace_id="b",
    )
    prepare_long_term(service, a, "AONLYTOKEN")
    prepare_long_term(service, b, "BONLYTOKEN")
    a_result = service.read(
        a, ReadRequest(workspace_id="ws_shared", query="BONLYTOKEN")
    )
    b_result = service.read(
        b, ReadRequest(workspace_id="ws_shared", query="BONLYTOKEN")
    )
    assert not a_result.context_package.facts
    assert b_result.context_package.facts
    assert len(store.list_events_after(a, "ws_shared", None)) == 3
    assert len(store.list_events_after(b, "ws_shared", None)) == 3


def test_resume_is_tenant_scoped_with_same_task_id(tmp_path: Path) -> None:
    store = MarkdownStore(tmp_path / "runtime")
    service = MemoryService(store)
    a = TenantContext(
        tenant_id="tenant_a", principal_id="user", auth_source="test", trace_id="a"
    )
    b = TenantContext(
        tenant_id="tenant_b", principal_id="user", auth_source="test", trace_id="b"
    )
    write_event(service, a, "A checkpoint", "a", force=True)
    write_event(service, b, "B checkpoint", "b", force=True)
    service.dispatcher.run_once(a)
    service.dispatcher.run_once(b)
    a_result = service.read(a, ReadRequest(mode=ReadMode.RESUME, task_id="task_shared"))
    b_result = service.read(b, ReadRequest(mode=ReadMode.RESUME, task_id="task_shared"))
    assert a_result.context_package.task_checkpoint is not None
    assert b_result.context_package.task_checkpoint is not None
    assert (
        a_result.context_package.task_checkpoint.source_event_ids
        != b_result.context_package.task_checkpoint.source_event_ids
    )


def test_gc_downrank_archive_and_explicit_delete_preserve_raw_events(
    service: MemoryService, ctx: TenantContext
) -> None:
    prepare_long_term(service, ctx)
    downrank = service.gc(ctx, GCRequest(mode=GCMode.EXECUTE, min_confidence=0.95))
    assert any(item.action.value == "DOWNRANK" for item in downrank.actions)
    active_after_downrank = service.store.list_active_memories(ctx)
    assert active_after_downrank
    target = active_after_downrank[0].memory_id
    deleted = service.gc(ctx, GCRequest(mode=GCMode.EXECUTE, memory_ids=(target,)))
    assert any(item.action.value == "DELETE" for item in deleted.actions)
    tombstone = service.store.get_memory(ctx, target)
    assert tombstone is not None
    assert tombstone.status == MemoryStatus.TOMBSTONED
    assert tombstone.content == ""
    assert len(service.store.list_events_after(ctx, "ws_shared", None)) == 3
    audit_dir = service.store.root / "tenants" / ctx.tenant_id / "audit"
    assert all(
        "event one" not in path.read_text(encoding="utf-8")
        for path in audit_dir.glob("*.md")
    )


def test_gc_can_be_deferred_to_tenant_scoped_worker(
    service: MemoryService, ctx: TenantContext
) -> None:
    prepare_long_term(service, ctx)
    result = service.gc(
        ctx, GCRequest(mode=GCMode.EXECUTE, min_confidence=0.95, defer=True)
    )
    assert result.scheduled_job_id is not None
    assert service.store.stats(ctx)["jobs_pending"] == 1
    service.dispatcher.run_once(ctx)
    assert service.store.stats(ctx)["jobs_pending"] == 0
