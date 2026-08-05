"""Deterministic long-term candidate governance."""

from __future__ import annotations

from memory_lab.domain import (
    CandidateStatus,
    LongTermMemory,
    TenantContext,
    stable_id,
)
from memory_lab.storage.markdown_store import MarkdownStore


class CandidateGovernanceService:
    """Promote only validated, tenant-scoped candidates to long-term memory."""

    def __init__(self, store: MarkdownStore) -> None:
        self.store = store

    def govern_pending(self, ctx: TenantContext) -> tuple[LongTermMemory, ...]:
        promoted: list[LongTermMemory] = []
        for candidate in self.store.list_candidates(ctx, CandidateStatus.PENDING):
            if not all(
                self.store.evidence_exists(ctx, evidence_id)
                for evidence_id in candidate.evidence_ids
            ):
                self.store.mark_candidate(ctx, candidate, CandidateStatus.DEFERRED)
                self.store.audit(
                    ctx,
                    "govern",
                    "deferred",
                    (candidate.candidate_id,),
                    "missing_evidence",
                )
                continue
            if (
                candidate.confidence < 0.5
                or candidate.importance < 0.3
                or candidate.explicitness < 0.4
            ):
                self.store.mark_candidate(ctx, candidate, CandidateStatus.DEFERRED)
                self.store.audit(
                    ctx,
                    "govern",
                    "deferred",
                    (candidate.candidate_id,),
                    "quality_gate",
                )
                continue
            duplicate = self.store.find_active_memory_by_key(
                ctx, candidate.workspace_id, candidate.normalized_key
            )
            if duplicate is not None:
                self.store.mark_candidate(
                    ctx, candidate, CandidateStatus.IGNORED, duplicate.memory_id
                )
                self.store.audit(
                    ctx,
                    "govern",
                    "ignored",
                    (candidate.candidate_id, duplicate.memory_id),
                    "exact_duplicate",
                )
                continue
            memory = LongTermMemory(
                memory_id=stable_id("memory", ctx.tenant_id, candidate.candidate_id),
                tenant_id=ctx.tenant_id,
                workspace_id=candidate.workspace_id,
                memory_type=candidate.memory_type,
                content=candidate.content,
                normalized_key=candidate.normalized_key,
                confidence=candidate.confidence,
                importance=candidate.importance,
                explicitness=candidate.explicitness,
                source_event_ids=candidate.source_event_ids,
                evidence_ids=candidate.evidence_ids,
            )
            self.store.save_memory(ctx, memory)
            self.store.mark_candidate(
                ctx, candidate, CandidateStatus.GOVERNED, memory.memory_id
            )
            self.store.audit(
                ctx,
                "govern",
                "created",
                (candidate.candidate_id, memory.memory_id),
            )
            promoted.append(memory)
        return tuple(promoted)
