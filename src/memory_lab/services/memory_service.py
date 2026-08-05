"""Public write/read/gc facade for the local Agent Memory lab."""

from __future__ import annotations

from memory_lab.domain import (
    ConsolidateWriteRequest,
    ConsolidationOutput,
    ConsolidationTrigger,
    EventWriteRequest,
    GCRequest,
    GCResult,
    Job,
    JobType,
    LongTermMemory,
    RawEvent,
    ReadRequest,
    ReadResult,
    TenantContext,
    WriteRequest,
    WriteResult,
    new_id,
    stable_id,
)
from memory_lab.scheduler.local_dispatcher import LocalJobDispatcher
from memory_lab.services.candidate_governance import CandidateGovernanceService
from memory_lab.services.consolidate_once import (
    ConsolidateOnceService,
    ConsolidationPolicy,
    DeterministicConsolidator,
)
from memory_lab.services.gc_service import GCService
from memory_lab.services.read_service import ReadService
from memory_lab.storage.markdown_store import MarkdownStore


class MemoryService:
    """Expose only write/read/gc while keeping internal jobs coordinated."""

    def __init__(
        self,
        store: MarkdownStore | None = None,
        dispatcher: LocalJobDispatcher | None = None,
        policy: ConsolidationPolicy | None = None,
    ) -> None:
        self.store = store or MarkdownStore()
        self.dispatcher = dispatcher or LocalJobDispatcher(self.store)
        self.policy = policy or ConsolidationPolicy()
        self.consolidation = ConsolidateOnceService(self.store)
        self.consolidator: DeterministicConsolidator = self.consolidation.consolidator
        self.governance = CandidateGovernanceService(self.store)
        self.reader = ReadService(self.store)
        self.gc_service = GCService(self.store)
        self.dispatcher.register(JobType.CONSOLIDATE, self._handle_consolidate_job)
        self.dispatcher.register(JobType.GOVERN_CANDIDATES, self._handle_govern_job)
        self.dispatcher.register(JobType.GC, self._handle_gc_job)

    def write(self, ctx: TenantContext, request: WriteRequest) -> WriteResult:
        if isinstance(request, EventWriteRequest):
            return self._write_event(ctx, request)
        if isinstance(request, ConsolidateWriteRequest):
            output = self.consolidation.execute(
                ctx, request.workspace_id, request.trigger
            )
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

    def read(self, ctx: TenantContext, request: ReadRequest) -> ReadResult:
        return self.reader.read(ctx, request)

    def gc(self, ctx: TenantContext, request: GCRequest) -> GCResult:
        if request.defer:
            job_id = stable_id("job", ctx.tenant_id, "gc", request.model_dump_json())
            self.dispatcher.enqueue(
                ctx, JobType.GC, payload=request.model_dump(mode="json"), job_id=job_id
            )
            return GCResult(
                mode=request.mode, evaluated_count=0, scheduled_job_id=job_id
            )
        return self.gc_service.execute(ctx, request)

    def _handle_consolidate_job(self, ctx: TenantContext, job: Job) -> None:
        if not job.workspace_id:
            raise ValueError("consolidate job requires workspace_id")
        output = self.consolidation.execute(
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

    def _handle_govern_job(self, ctx: TenantContext, job: Job) -> None:
        del job
        self.governance.govern_pending(ctx)

    def _handle_gc_job(self, ctx: TenantContext, job: Job) -> None:
        request = GCRequest(**job.payload).model_copy(update={"defer": False})
        self.gc_service.execute(ctx, request)

    # Compatibility helpers for callers that previously reached private methods.
    def _consolidate_once(
        self,
        ctx: TenantContext,
        workspace_id: str,
        trigger: ConsolidationTrigger,
    ) -> ConsolidationOutput:
        return self.consolidation.execute(ctx, workspace_id, trigger)

    def _govern_candidates(self, ctx: TenantContext) -> tuple[LongTermMemory, ...]:
        return self.governance.govern_pending(ctx)

    def _gc_execute(self, ctx: TenantContext, request: GCRequest) -> GCResult:
        return self.gc_service.execute(ctx, request)

    @staticmethod
    def _score(memory: LongTermMemory, query: str | None) -> float:
        return ReadService._score(memory, query)
