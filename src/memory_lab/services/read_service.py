"""Read and ContextPackage assembly for the local lab."""

from __future__ import annotations

from typing import Any

from memory_lab.domain import (
    ContextPackage,
    LongTermMemory,
    MemoryType,
    ReadMode,
    ReadRequest,
    ReadResult,
    TenantContext,
    context_item,
)
from memory_lab.storage.markdown_store import MarkdownStore


class ReadService:
    """Perform tenant-scoped recall and build a bounded context package."""

    def __init__(self, store: MarkdownStore) -> None:
        self.store = store

    def read(self, ctx: TenantContext, request: ReadRequest) -> ReadResult:
        working = (
            self.store.load_working_memory(ctx, request.workspace_id)
            if request.workspace_id
            else None
        )
        checkpoint = (
            self.store.latest_checkpoint(ctx, request.task_id)
            if request.task_id
            else None
        )
        matched: list[tuple[LongTermMemory, float]] = []
        if request.mode not in (ReadMode.WORKSPACE, ReadMode.RESUME):
            for memory in self.store.list_active_memories(ctx, request.workspace_id):
                if (
                    request.memory_types
                    and memory.memory_type not in request.memory_types
                ):
                    continue
                score = self._score(memory, request.query)
                if score > 0:
                    matched.append((memory, score))
        matched.sort(
            key=lambda item: (item[1], item[0].confidence, item[0].importance),
            reverse=True,
        )

        selected: list[LongTermMemory] = []
        excluded: list[str] = []
        used_tokens = 0
        for memory, _ in matched[: request.top_k]:
            estimate = max(1, (len(memory.content) + 3) // 4)
            if used_tokens + estimate > request.token_budget:
                excluded.append(memory.memory_id)
                self.store.update_usage(ctx, memory.memory_id, used=False)
                continue
            selected.append(memory)
            used_tokens += estimate
            self.store.update_usage(ctx, memory.memory_id, used=True)
        selected_ids = {item.memory_id for item in selected}
        for memory, _ in matched:
            if (
                memory.memory_id not in selected_ids
                and memory.memory_id not in excluded
            ):
                self.store.update_usage(ctx, memory.memory_id, used=False)

        groups: dict[MemoryType, list[Any]] = {
            memory_type: [] for memory_type in MemoryType
        }
        for memory in selected:
            groups[memory.memory_type].append(
                context_item(
                    memory, "keyword_match" if request.query else "workspace_scope"
                )
            )
        package = ContextPackage(
            tenant_id=ctx.tenant_id,
            principal_id=ctx.principal_id,
            workspace_id=request.workspace_id,
            working_memory=working
            if request.mode in (ReadMode.CONTEXT, ReadMode.WORKSPACE)
            else None,
            task_checkpoint=checkpoint
            if request.mode in (ReadMode.CONTEXT, ReadMode.RESUME)
            else None,
            facts=tuple(groups[MemoryType.FACT]),
            preferences=tuple(groups[MemoryType.PREFERENCE]),
            constraints=tuple(groups[MemoryType.CONSTRAINT]),
            decisions=tuple(groups[MemoryType.DECISION]),
            progress=tuple(groups[MemoryType.PROGRESS]),
            excluded_memory_ids=tuple(excluded),
            token_usage={
                "estimated_tokens": used_tokens,
                "budget": request.token_budget,
                "truncated": bool(excluded),
            },
        )
        self.store.audit(
            ctx, "read", "allowed", tuple(item.memory_id for item in selected)
        )
        return ReadResult(mode=request.mode, context_package=package)

    @staticmethod
    def _score(memory: LongTermMemory, query: str | None) -> float:
        if not query:
            return memory.retrieval_weight
        content = memory.content.casefold()
        query_words = {word for word in query.casefold().split() if word}
        if query.casefold() in content:
            return memory.retrieval_weight * 1.0
        overlap = sum(word in content for word in query_words)
        return memory.retrieval_weight * (
            overlap / len(query_words) if query_words else 0.0
        )
