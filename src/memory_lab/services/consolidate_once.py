"""Consolidate Once and deterministic sibling-result generation."""

from __future__ import annotations

from memory_lab.domain import (
    ConsolidationOutput,
    ConsolidationTrigger,
    Evidence,
    LongTermCandidate,
    MemoryType,
    RawEvent,
    TaskCheckpoint,
    TenantContext,
    WorkingMemory,
    stable_id,
)
from memory_lab.storage.markdown_store import MarkdownStore


class ConsolidationPolicy:
    """Configuration-driven trigger policy."""

    def __init__(self, message_count: int = 3) -> None:
        if message_count < 1:
            raise ValueError("message_count must be positive")
        self.message_count = message_count

    def evaluate(
        self, *, unprocessed_events: int, force: bool
    ) -> ConsolidationTrigger | None:
        if force:
            return ConsolidationTrigger.EXPLICIT
        if unprocessed_events >= self.message_count:
            return ConsolidationTrigger.MESSAGE_COUNT
        return None


class DeterministicConsolidator:
    """Create siblings directly from the frozen raw-event window."""

    def build(
        self,
        ctx: TenantContext,
        events: list[RawEvent],
        working: WorkingMemory,
        batch_id: str,
        checkpoint_no: int | None,
    ) -> tuple[
        tuple[Evidence, ...], TaskCheckpoint | None, tuple[LongTermCandidate, ...]
    ]:
        evidence: list[Evidence] = []
        candidates: list[LongTermCandidate] = []
        for event in events:
            evidence_item = Evidence(
                evidence_id=stable_id("evidence", batch_id, event.event_id),
                tenant_id=ctx.tenant_id,
                consolidation_batch_id=batch_id,
                source_event_ids=(event.event_id,),
                excerpt=event.content[:240],
            )
            evidence.append(evidence_item)

            if event.role != "user":
                continue
            content = self._normalize_preference(event.content)
            memory_type = (
                MemoryType.PREFERENCE if content != event.content else MemoryType.FACT
            )
            normalized_key = (
                "preference.solution_explanation_order"
                if memory_type == MemoryType.PREFERENCE
                else stable_id("fact", event.content.lower()[:120])
            )
            candidates.append(
                LongTermCandidate(
                    candidate_id=stable_id(
                        "candidate", batch_id, event.event_id, memory_type.value
                    ),
                    tenant_id=ctx.tenant_id,
                    workspace_id=event.workspace_id,
                    memory_type=memory_type,
                    content=content,
                    normalized_key=normalized_key,
                    confidence=0.9 if memory_type == MemoryType.PREFERENCE else 0.72,
                    importance=0.8 if memory_type == MemoryType.PREFERENCE else 0.55,
                    explicitness=0.9 if memory_type == MemoryType.PREFERENCE else 0.6,
                    source_event_ids=(event.event_id,),
                    evidence_ids=(evidence[-1].evidence_id,),
                    consolidation_batch_id=batch_id,
                )
            )

        checkpoint: TaskCheckpoint | None = None
        task_id = working.active_task_id or next(
            (event.task_id for event in events if event.task_id), None
        )
        if task_id is not None and checkpoint_no is not None:
            checkpoint = TaskCheckpoint(
                checkpoint_id=stable_id("checkpoint", batch_id, task_id),
                tenant_id=ctx.tenant_id,
                task_id=task_id,
                task_memory_id=stable_id("task_memory", ctx.tenant_id, task_id),
                checkpoint_no=checkpoint_no,
                consolidation_batch_id=batch_id,
                source_event_ids=tuple(event.event_id for event in events),
                summary=(
                    f"冻结 {len(events)} 个原始事件，"
                    f"生成 {len(candidates)} 个长期候选。"
                ),
            )
        return tuple(evidence), checkpoint, tuple(candidates)

    @staticmethod
    def _normalize_preference(content: str) -> str:
        phrases = ("以后", "每次", "总是", "喜欢", "习惯", "偏好", "希望", "请")
        if not any(phrase in content for phrase in phrases):
            return content
        if "总体架构" in content or "整体架构" in content:
            return "说明技术方案时，先给出总体架构，再展开字段和代码"
        return content


class ConsolidateOnceService:
    """Execute one tenant/workspace incremental consolidation batch."""

    def __init__(
        self,
        store: MarkdownStore,
        consolidator: DeterministicConsolidator | None = None,
    ) -> None:
        self.store = store
        self.consolidator = consolidator or DeterministicConsolidator()

    def execute(
        self,
        ctx: TenantContext,
        workspace_id: str,
        trigger: ConsolidationTrigger,
    ) -> ConsolidationOutput:
        """Read an incremental window and atomically persist all siblings."""
        del trigger  # The frozen window is determined by the tenant cursor.
        with self.store.workspace_lock(ctx, workspace_id):
            working = self.store.load_working_memory(ctx, workspace_id)
            events = self.store.list_events_after(
                ctx, workspace_id, working.consolidated_until_event_id
            )
            if not events:
                return ConsolidationOutput(
                    batch_id=stable_id(
                        "batch",
                        ctx.tenant_id,
                        workspace_id,
                        "empty",
                        str(working.consolidated_until_event_id),
                    ),
                    cursor_before=working.consolidated_until_event_id,
                    cursor_after=working.consolidated_until_event_id,
                    idempotent=True,
                )

            cursor_before = working.consolidated_until_event_id
            cursor_after = events[-1].event_id
            batch_id = stable_id(
                "batch",
                ctx.tenant_id,
                workspace_id,
                cursor_before or "start",
                *[event.event_id for event in events],
            )
            existing_checkpoint = self.store.find_checkpoint_by_batch(ctx, batch_id)
            checkpoint_no = (
                existing_checkpoint.checkpoint_no
                if existing_checkpoint
                else (
                    self.store.next_checkpoint_no(ctx, working.active_task_id)
                    if working.active_task_id
                    else None
                )
            )
            evidence, checkpoint, candidates = self.consolidator.build(
                ctx, events, working, batch_id, checkpoint_no
            )
            was_committed = self.store.batch_committed(ctx, batch_id)
            self.store.apply_consolidation(
                ctx,
                workspace_id,
                batch_id,
                evidence,
                checkpoint,
                candidates,
                cursor_before,
                cursor_after,
            )
            self.store.audit(ctx, "consolidate", "committed", (batch_id,))
            return ConsolidationOutput(
                batch_id=batch_id,
                evidence=evidence,
                task_checkpoint=checkpoint,
                long_term_candidates=candidates,
                cursor_before=cursor_before,
                cursor_after=cursor_after,
                idempotent=was_committed,
            )
