"""Deterministic write/read/gc orchestration for the local lab."""

from __future__ import annotations

from contextlib import suppress
from datetime import UTC, datetime
from typing import Any

from memory_lab.domain import (
    CandidateStatus,
    ConsolidateWriteRequest,
    ConsolidationOutput,
    ConsolidationTrigger,
    ContextPackage,
    EventWriteRequest,
    Evidence,
    GCAction,
    GCEntry,
    GCMode,
    GCRequest,
    GCResult,
    Job,
    JobType,
    LongTermCandidate,
    LongTermMemory,
    MemoryStatus,
    MemoryType,
    RawEvent,
    ReadMode,
    ReadRequest,
    ReadResult,
    TaskCheckpoint,
    TenantContext,
    WorkingMemory,
    WriteRequest,
    WriteResult,
    context_item,
    new_id,
    stable_id,
    utc_now,
)
from memory_lab.scheduler.local_dispatcher import LocalJobDispatcher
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


class MemoryService:
    """Expose only write/read/gc while keeping scheduling internal."""

    def __init__(
        self,
        store: MarkdownStore | None = None,
        dispatcher: LocalJobDispatcher | None = None,
        policy: ConsolidationPolicy | None = None,
    ) -> None:
        self.store = store or MarkdownStore()
        self.dispatcher = dispatcher or LocalJobDispatcher(self.store)
        self.policy = policy or ConsolidationPolicy()
        self.consolidator = DeterministicConsolidator()
        self.dispatcher.register(JobType.CONSOLIDATE, self._handle_consolidate_job)
        self.dispatcher.register(JobType.GOVERN_CANDIDATES, self._handle_govern_job)
        self.dispatcher.register(JobType.GC, self._handle_gc_job)

    # ── write ─────────────────────────────────────────────────────────────

    def write(self, ctx: TenantContext, request: WriteRequest) -> WriteResult:
        if isinstance(request, EventWriteRequest):
            return self._write_event(ctx, request)
        if isinstance(request, ConsolidateWriteRequest):
            output = self._consolidate_once(ctx, request.workspace_id, request.trigger)
            self._schedule_governance(ctx, output)
            return WriteResult(
                event_id=None,
                status="consolidated",
                workspace_id=request.workspace_id,
                consolidation=output,
            )
        raise TypeError("unsupported write request")

    def _write_event(
        self, ctx: TenantContext, request: EventWriteRequest
    ) -> WriteResult:
        if request.idempotency_key:
            existing = self.store.find_event_by_idempotency(
                ctx, request.idempotency_key
            )
            if existing is not None:
                return WriteResult(
                    event_id=existing.event_id,
                    status="duplicate",
                    workspace_id=existing.workspace_id,
                )
        event_id = request.event_id or (
            stable_id("event", ctx.tenant_id, request.idempotency_key)
            if request.idempotency_key
            else new_id("event", ctx.tenant_id, request.workspace_id)
        )
        existing_by_id = self.store.read_event(ctx, event_id)
        if existing_by_id is not None:
            if (
                existing_by_id.content != request.content
                or existing_by_id.workspace_id != request.workspace_id
            ):
                raise ValueError("event_id already exists with different content")
            return WriteResult(
                event_id=event_id, status="duplicate", workspace_id=request.workspace_id
            )
        event = RawEvent(
            event_id=event_id,
            tenant_id=ctx.tenant_id,
            workspace_id=request.workspace_id,
            session_id=request.session_id,
            task_id=request.task_id,
            role=request.role,
            content=request.content,
            idempotency_key=request.idempotency_key,
        )
        self.store.save_event(ctx, event)
        working = self.store.load_working_memory(ctx, request.workspace_id)
        window = tuple(
            [
                *working.conversation_window,
                {
                    "event_id": event.event_id,
                    "role": event.role,
                    "content": event.content,
                    "task_id": event.task_id,
                    "created_at": event.created_at,
                },
            ]
        )
        updated = working.model_copy(
            update={
                "conversation_window": window,
                "active_task_id": request.task_id or working.active_task_id,
                "message_count": working.message_count + 1,
                "last_activity_at": event.created_at,
            }
        )
        self.store.save_working_memory(ctx, updated)
        unprocessed = len(
            self.store.list_events_after(
                ctx, request.workspace_id, updated.consolidated_until_event_id
            )
        )
        trigger = self.policy.evaluate(
            unprocessed_events=unprocessed, force=request.force_consolidate
        )
        job_id = None
        if trigger is not None:
            job_id = stable_id(
                "job",
                ctx.tenant_id,
                "consolidate",
                request.workspace_id,
                event.event_id,
            )
            self.dispatcher.enqueue(
                ctx,
                JobType.CONSOLIDATE,
                workspace_id=request.workspace_id,
                payload={"trigger": trigger.value},
                job_id=job_id,
            )
        self.store.audit(ctx, "write", "created", (event.event_id,))
        return WriteResult(
            event_id=event.event_id,
            status="scheduled" if job_id else "created",
            workspace_id=request.workspace_id,
            scheduled_job_id=job_id,
        )

    def _handle_consolidate_job(self, ctx: TenantContext, job: Job) -> None:
        if not job.workspace_id:
            raise ValueError("consolidate job requires workspace_id")
        output = self._consolidate_once(
            ctx,
            job.workspace_id,
            ConsolidationTrigger(
                job.payload.get("trigger", ConsolidationTrigger.MANUAL.value)
            ),
        )
        self._schedule_governance(ctx, output)

    def _schedule_governance(
        self, ctx: TenantContext, output: ConsolidationOutput
    ) -> None:
        if not output.long_term_candidates:
            return
        self.dispatcher.enqueue(
            ctx,
            JobType.GOVERN_CANDIDATES,
            payload={"batch_id": output.batch_id},
            job_id=stable_id("job", ctx.tenant_id, "govern", output.batch_id),
        )

    def _consolidate_once(
        self,
        ctx: TenantContext,
        workspace_id: str,
        trigger: ConsolidationTrigger,
    ) -> ConsolidationOutput:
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

    # ── deterministic candidate governance ───────────────────────────────

    def _handle_govern_job(self, ctx: TenantContext, job: Job) -> None:
        self._govern_candidates(ctx)

    def _govern_candidates(self, ctx: TenantContext) -> tuple[LongTermMemory, ...]:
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
                    ctx, "govern", "deferred", (candidate.candidate_id,), "quality_gate"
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
                ctx, "govern", "created", (candidate.candidate_id, memory.memory_id)
            )
            promoted.append(memory)
        return tuple(promoted)

    # ── read ──────────────────────────────────────────────────────────────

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
        for memory, _ in matched:
            if (
                memory.memory_id not in {item.memory_id for item in selected}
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

    # ── gc ────────────────────────────────────────────────────────────────

    def gc(self, ctx: TenantContext, request: GCRequest) -> GCResult:
        if request.defer:
            job_id = stable_id("job", ctx.tenant_id, "gc", request.model_dump_json())
            self.dispatcher.enqueue(
                ctx, JobType.GC, payload=request.model_dump(mode="json"), job_id=job_id
            )
            return GCResult(
                mode=request.mode, evaluated_count=0, scheduled_job_id=job_id
            )
        return self._gc_execute(ctx, request)

    def _handle_gc_job(self, ctx: TenantContext, job: Job) -> None:
        request = GCRequest(**job.payload).model_copy(update={"defer": False})
        self._gc_execute(ctx, request)

    def _gc_execute(self, ctx: TenantContext, request: GCRequest) -> GCResult:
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
                            update={"retrieval_weight": 0.25, "updated_at": utc_now()}
                        ),
                    )
                self.store.audit(ctx, "gc", action.value, (memory.memory_id,), reason)
        return GCResult(
            mode=request.mode,
            evaluated_count=len(memories),
            actions=tuple(GCEntry(**item) for item in actions),
        )
