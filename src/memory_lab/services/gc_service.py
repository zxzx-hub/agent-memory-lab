"""Lifecycle evaluation and explicit deletion for the local lab."""

from __future__ import annotations

from contextlib import suppress
from datetime import UTC, datetime

from memory_lab.domain import (
    GCAction,
    GCEntry,
    GCMode,
    GCRequest,
    GCResult,
    MemoryStatus,
    TenantContext,
    utc_now,
)
from memory_lab.storage.markdown_store import MarkdownStore


class GCService:
    """Evaluate or execute tenant-scoped lifecycle actions."""

    def __init__(self, store: MarkdownStore) -> None:
        self.store = store

    def execute(self, ctx: TenantContext, request: GCRequest) -> GCResult:
        now = datetime.now(UTC)
        memories = self.store.list_active_memories(ctx, request.workspace_id)
        actions = []
        requested = set(request.memory_ids)
        for memory in memories:
            action = GCAction.KEEP
            reason = "protected by default policy"
            if memory.memory_id in requested:
                action, reason = GCAction.DELETE, "explicit user deletion"
            else:
                age = 0
                with suppress(ValueError):
                    age = int(
                        (
                            now - datetime.fromisoformat(memory.created_at)
                        ).total_seconds()
                    )
                if (
                    request.max_age_seconds is not None
                    and age > request.max_age_seconds
                ):
                    action, reason = GCAction.ARCHIVE, "exceeded configured age"
                elif (
                    request.min_confidence is not None
                    and memory.confidence < request.min_confidence
                ):
                    action, reason = GCAction.DOWNRANK, "below configured confidence"
            actions.append(
                {"memory_id": memory.memory_id, "action": action, "reason": reason}
            )
            if request.mode == GCMode.EXECUTE and action != GCAction.KEEP:
                if action == GCAction.DELETE:
                    self.store.tombstone_memory(ctx, memory.memory_id)
                elif action == GCAction.ARCHIVE:
                    self.store.update_memory(
                        ctx,
                        memory.model_copy(
                            update={
                                "status": MemoryStatus.ARCHIVED,
                                "updated_at": utc_now(),
                            }
                        ),
                    )
                elif action == GCAction.DOWNRANK:
                    self.store.update_memory(
                        ctx,
                        memory.model_copy(
                            update={
                                "retrieval_weight": 0.25,
                                "updated_at": utc_now(),
                            }
                        ),
                    )
                self.store.audit(ctx, "gc", action.value, (memory.memory_id,), reason)
        return GCResult(
            mode=request.mode,
            evaluated_count=len(memories),
            actions=tuple(GCEntry(**item) for item in actions),
        )
