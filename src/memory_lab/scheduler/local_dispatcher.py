"""A small Markdown-backed outbox/worker implementation."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from memory_lab.domain import Job, JobStatus, JobType, TenantContext, new_id
from memory_lab.storage.markdown_store import MarkdownStore

JobHandler = Callable[[TenantContext, Job], None]


class LocalJobDispatcher:
    """Persist jobs before execution and process one tenant at a time."""

    def __init__(self, store: MarkdownStore) -> None:
        self.store = store
        self._handlers: dict[JobType, JobHandler] = {}

    def register(self, job_type: JobType, handler: JobHandler) -> None:
        self._handlers[job_type] = handler

    def enqueue(
        self,
        ctx: TenantContext,
        job_type: JobType,
        *,
        workspace_id: str | None = None,
        payload: dict[str, Any] | None = None,
        job_id: str | None = None,
    ) -> str:
        identifier = job_id or new_id(
            "job", ctx.tenant_id, job_type.value, workspace_id or ""
        )
        existing = next(
            (
                job
                for status in JobStatus
                for job in self.store.list_jobs(ctx, status)
                if job.job_id == identifier
            ),
            None,
        )
        if existing is not None:
            return identifier
        self.store.save_job(
            ctx,
            Job(
                job_id=identifier,
                tenant_id=ctx.tenant_id,
                job_type=job_type,
                workspace_id=workspace_id,
                payload=payload or {},
            ),
        )
        return identifier

    def run_once(self, ctx: TenantContext, *, max_jobs: int = 20) -> list[str]:
        completed: list[str] = []
        for pending in self.store.list_jobs(ctx, JobStatus.PENDING):
            if len(completed) >= max_jobs:
                break
            job = self.store.claim_job(ctx, pending.job_id)
            if job is None:
                continue
            handler = self._handlers.get(job.job_type)
            if handler is None:
                self.store.fail_job(
                    ctx, job, f"no handler registered for {job.job_type.value}"
                )
                continue
            try:
                handler(ctx, job)
            except Exception as exc:  # noqa: BLE001 - worker must record failure
                self.store.fail_job(ctx, job, str(exc))
            else:
                self.store.complete_job(ctx, job)
                completed.append(job.job_id)
        return completed

    def retry_failed(self, ctx: TenantContext, job_id: str) -> str | None:
        job = self.store.requeue_failed(ctx, job_id)
        return job.job_id if job else None
