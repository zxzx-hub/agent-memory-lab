"""Atomic, tenant-scoped Markdown file store.

The store uses JSON front matter so lists and nested metadata survive process
restarts without depending on a partial YAML parser. Every public operation
receives a TenantContext and resolves paths only below that tenant directory.
"""

from __future__ import annotations

import json
import re
import shutil
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from memory_lab.domain import (
    CandidateStatus,
    ConsolidationFailure,
    Evidence,
    Job,
    JobStatus,
    LongTermCandidate,
    LongTermMemory,
    MemoryStatus,
    RawEvent,
    TaskCheckpoint,
    TenantContext,
    WorkingMemory,
    utc_now,
)


class TenantMismatchError(RuntimeError):
    """A persisted record does not belong to the current TenantContext."""


class RecordNotFoundError(LookupError):
    """A tenant-scoped record was not found."""


_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def _validate_id(value: str, field_name: str) -> str:
    if not _SAFE_ID.fullmatch(value):
        raise ValueError(f"invalid {field_name}: only safe id characters are allowed")
    return value


def _render(meta: dict[str, Any], body: str = "") -> str:
    encoded = json.dumps(
        meta, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return f"---\n{encoded}\n---\n{body}".rstrip() + "\n"


def _parse(path: Path) -> tuple[dict[str, Any], str]:
    text = path.read_text(encoding="utf-8")
    lines = text.splitlines()
    if len(lines) < 3 or lines[0] != "---":
        raise ValueError(f"invalid Markdown record: {path}")
    try:
        end = lines.index("---", 1)
        metadata = json.loads("\n".join(lines[1:end]))
    except (ValueError, json.JSONDecodeError) as exc:
        raise ValueError(f"invalid JSON front matter: {path}") from exc
    body = "\n".join(lines[end + 1 :])
    return metadata, body


class MarkdownStore:
    """Filesystem adapter with atomic per-file writes and tenant partitions."""

    def __init__(self, root: str | Path = "runtime") -> None:
        self.root = Path(root)
        self.failure_stage: str | None = None
        self._locks: dict[tuple[str, str], threading.RLock] = {}
        self._global_lock = threading.RLock()

    def _tenant_dir(self, ctx: TenantContext) -> Path:
        return self.root / "tenants" / _validate_id(ctx.tenant_id, "tenant_id")

    @staticmethod
    def _assert_tenant(ctx: TenantContext, metadata: dict[str, Any]) -> None:
        if metadata.get("tenant_id") != ctx.tenant_id:
            raise TenantMismatchError("persisted record tenant does not match context")

    @staticmethod
    def _assert_record_tenant(ctx: TenantContext, tenant_id: str) -> None:
        if tenant_id != ctx.tenant_id:
            raise TenantMismatchError("record tenant does not match context")

    def _path(self, ctx: TenantContext, *parts: str) -> Path:
        safe_parts = [_validate_id(part, "resource_id") for part in parts]
        return self._tenant_dir(ctx).joinpath(*safe_parts)

    @staticmethod
    def _atomic_write(path: Path, content: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_name(f".{path.name}.tmp")
        temp.write_text(content, encoding="utf-8")
        temp.replace(path)

    def _write_record(
        self, path: Path, metadata: dict[str, Any], body: str = ""
    ) -> None:
        self._atomic_write(path, _render(metadata, body))

    def _read_record(
        self, ctx: TenantContext, path: Path
    ) -> tuple[dict[str, Any], str]:
        metadata, body = _parse(path)
        self._assert_tenant(ctx, metadata)
        return metadata, body

    def _maybe_fail(self, stage: str) -> None:
        if self.failure_stage == stage:
            self.failure_stage = None
            raise ConsolidationFailure(f"injected local persistence failure at {stage}")

    @contextmanager
    def workspace_lock(self, ctx: TenantContext, workspace_id: str) -> Iterator[None]:
        _validate_id(workspace_id, "workspace_id")
        key = (ctx.tenant_id, workspace_id)
        with self._global_lock:
            lock = self._locks.setdefault(key, threading.RLock())
        with lock:
            yield

    # ── Raw events ────────────────────────────────────────────────────────

    def event_path(self, ctx: TenantContext, event_id: str) -> Path:
        return self._path(ctx, "events", f"{_validate_id(event_id, 'event_id')}.md")

    def read_event(self, ctx: TenantContext, event_id: str) -> RawEvent | None:
        path = self.event_path(ctx, event_id)
        if not path.exists():
            return None
        metadata, body = self._read_record(ctx, path)
        return RawEvent(**metadata, content=body)

    def save_event(self, ctx: TenantContext, event: RawEvent) -> None:
        self._assert_record_tenant(ctx, event.tenant_id)
        path = self.event_path(ctx, event.event_id)
        if path.exists():
            existing = self.read_event(ctx, event.event_id)
            if existing != event:
                raise ValueError("event_id already exists with different content")
            return
        metadata = event.model_dump(mode="json", exclude={"content"})
        self._write_record(path, metadata, event.content)

    def find_event_by_idempotency(
        self, ctx: TenantContext, key: str
    ) -> RawEvent | None:
        events_dir = self._tenant_dir(ctx) / "events"
        if not events_dir.exists():
            return None
        for path in sorted(events_dir.glob("*.md")):
            metadata, body = self._read_record(ctx, path)
            if metadata.get("idempotency_key") == key:
                return RawEvent(**metadata, content=body)
        return None

    def list_events_after(
        self,
        ctx: TenantContext,
        workspace_id: str,
        cursor: str | None,
    ) -> list[RawEvent]:
        _validate_id(workspace_id, "workspace_id")
        events_dir = self._tenant_dir(ctx) / "events"
        if not events_dir.exists():
            return []
        events: list[RawEvent] = []
        for path in events_dir.glob("*.md"):
            metadata, body = self._read_record(ctx, path)
            if metadata.get("workspace_id") == workspace_id:
                events.append(RawEvent(**metadata, content=body))
        events.sort(key=lambda item: (item.created_at, item.event_id))
        if cursor is None:
            return events
        positions = {event.event_id: index for index, event in enumerate(events)}
        if cursor not in positions:
            raise RecordNotFoundError("consolidation cursor is not in this workspace")
        return events[positions[cursor] + 1 :]

    # ── Working Memory ────────────────────────────────────────────────────

    def working_path(self, ctx: TenantContext, workspace_id: str) -> Path:
        return self._path(
            ctx, "workspaces", f"{_validate_id(workspace_id, 'workspace_id')}.md"
        )

    def load_working_memory(
        self, ctx: TenantContext, workspace_id: str
    ) -> WorkingMemory:
        path = self.working_path(ctx, workspace_id)
        if not path.exists():
            return WorkingMemory(tenant_id=ctx.tenant_id, workspace_id=workspace_id)
        metadata, body = self._read_record(ctx, path)
        window = tuple(json.loads(body) if body else [])
        return WorkingMemory(**metadata, conversation_window=window)

    def save_working_memory(self, ctx: TenantContext, working: WorkingMemory) -> None:
        self._assert_record_tenant(ctx, working.tenant_id)
        self._write_record(
            self.working_path(ctx, working.workspace_id),
            working.model_dump(mode="json", exclude={"conversation_window"}),
            json.dumps(working.conversation_window, ensure_ascii=False),
        )

    # ── Consolidation records ─────────────────────────────────────────────

    def evidence_path(self, ctx: TenantContext, evidence_id: str) -> Path:
        return self._path(
            ctx, "evidence", f"{_validate_id(evidence_id, 'evidence_id')}.md"
        )

    def save_evidence(
        self, ctx: TenantContext, evidence: Evidence, base: Path | None = None
    ) -> None:
        self._assert_record_tenant(ctx, evidence.tenant_id)
        path = (
            (base or self._tenant_dir(ctx)) / "evidence" / f"{evidence.evidence_id}.md"
        )
        self._write_record(
            path,
            evidence.model_dump(mode="json", exclude={"excerpt"}),
            evidence.excerpt,
        )

    def evidence_exists(self, ctx: TenantContext, evidence_id: str) -> bool:
        return self.evidence_path(ctx, evidence_id).exists()

    def checkpoint_path(self, ctx: TenantContext, checkpoint: TaskCheckpoint) -> Path:
        return self._path(
            ctx,
            "short_term",
            checkpoint.task_id,
            f"{checkpoint.checkpoint_id}.md",
        )

    def save_checkpoint(
        self, ctx: TenantContext, checkpoint: TaskCheckpoint, base: Path | None = None
    ) -> None:
        self._assert_record_tenant(ctx, checkpoint.tenant_id)
        root = base or self._tenant_dir(ctx)
        path = (
            root / "short_term" / checkpoint.task_id / f"{checkpoint.checkpoint_id}.md"
        )
        self._write_record(path, checkpoint.model_dump(mode="json"), checkpoint.summary)

    def _checkpoint_from_path(self, ctx: TenantContext, path: Path) -> TaskCheckpoint:
        metadata, body = self._read_record(ctx, path)
        metadata["summary"] = body
        return TaskCheckpoint(**metadata)

    def find_checkpoint_by_batch(
        self, ctx: TenantContext, batch_id: str
    ) -> TaskCheckpoint | None:
        short_dir = self._tenant_dir(ctx) / "short_term"
        if not short_dir.exists():
            return None
        for path in short_dir.glob("*/*.md"):
            metadata, _ = self._read_record(ctx, path)
            if metadata.get("consolidation_batch_id") == batch_id:
                return self._checkpoint_from_path(ctx, path)
        return None

    def latest_checkpoint(
        self, ctx: TenantContext, task_id: str
    ) -> TaskCheckpoint | None:
        task_dir = self._path(ctx, "short_term", task_id)
        if not task_dir.exists():
            return None
        checkpoints = [
            self._checkpoint_from_path(ctx, p) for p in task_dir.glob("*.md")
        ]
        return max(checkpoints, key=lambda item: item.checkpoint_no, default=None)

    def next_checkpoint_no(self, ctx: TenantContext, task_id: str) -> int:
        latest = self.latest_checkpoint(ctx, task_id)
        return (latest.checkpoint_no + 1) if latest else 1

    def candidate_path(self, ctx: TenantContext, candidate_id: str) -> Path:
        return self._path(
            ctx, "candidates", f"{_validate_id(candidate_id, 'candidate_id')}.md"
        )

    def save_candidate(
        self, ctx: TenantContext, candidate: LongTermCandidate, base: Path | None = None
    ) -> None:
        self._assert_record_tenant(ctx, candidate.tenant_id)
        root = base or self._tenant_dir(ctx)
        path = root / "candidates" / f"{candidate.candidate_id}.md"
        self._write_record(
            path,
            candidate.model_dump(mode="json", exclude={"content"}),
            candidate.content,
        )

    def _candidate_from_path(self, ctx: TenantContext, path: Path) -> LongTermCandidate:
        metadata, body = self._read_record(ctx, path)
        metadata["content"] = body
        return LongTermCandidate(**metadata)

    def list_candidates(
        self, ctx: TenantContext, status: CandidateStatus | None = None
    ) -> list[LongTermCandidate]:
        directory = self._tenant_dir(ctx) / "candidates"
        if not directory.exists():
            return []
        result = [
            self._candidate_from_path(ctx, path) for path in directory.glob("*.md")
        ]
        if status is not None:
            result = [item for item in result if item.governance_status == status]
        return sorted(result, key=lambda item: item.created_at)

    def find_active_memory_by_key(
        self,
        ctx: TenantContext,
        workspace_id: str,
        normalized_key: str,
    ) -> LongTermMemory | None:
        return next(
            (
                memory
                for memory in self.list_active_memories(ctx, workspace_id)
                if memory.normalized_key == normalized_key
            ),
            None,
        )

    def mark_candidate(
        self,
        ctx: TenantContext,
        candidate: LongTermCandidate,
        status: CandidateStatus,
        memory_id: str | None = None,
    ) -> LongTermCandidate:
        updated = candidate.model_copy(
            update={"governance_status": status, "governed_memory_id": memory_id}
        )
        self.save_candidate(ctx, updated)
        return updated

    # ── Long-Term Memory ──────────────────────────────────────────────────

    def memory_path(self, ctx: TenantContext, memory_id: str) -> Path:
        return self._path(
            ctx, "long_term", f"{_validate_id(memory_id, 'memory_id')}.md"
        )

    def save_memory(self, ctx: TenantContext, memory: LongTermMemory) -> None:
        self._assert_record_tenant(ctx, memory.tenant_id)
        self._write_record(
            self.memory_path(ctx, memory.memory_id),
            memory.model_dump(mode="json"),
            memory.content,
        )

    def _memory_from_path(self, ctx: TenantContext, path: Path) -> LongTermMemory:
        metadata, body = self._read_record(ctx, path)
        metadata["content"] = body
        return LongTermMemory(**metadata)

    def get_memory(self, ctx: TenantContext, memory_id: str) -> LongTermMemory | None:
        path = self.memory_path(ctx, memory_id)
        return self._memory_from_path(ctx, path) if path.exists() else None

    def list_active_memories(
        self, ctx: TenantContext, workspace_id: str | None = None
    ) -> list[LongTermMemory]:
        directory = self._tenant_dir(ctx) / "long_term"
        if not directory.exists():
            return []
        result = []
        for path in directory.glob("*.md"):
            memory = self._memory_from_path(ctx, path)
            if memory.status == MemoryStatus.ACTIVE and (
                workspace_id is None or memory.workspace_id in (None, workspace_id)
            ):
                result.append(memory)
        return sorted(result, key=lambda item: item.updated_at, reverse=True)

    def update_memory(self, ctx: TenantContext, memory: LongTermMemory) -> None:
        self.save_memory(ctx, memory)

    def tombstone_memory(self, ctx: TenantContext, memory_id: str) -> bool:
        memory = self.get_memory(ctx, memory_id)
        if memory is None:
            return False
        if memory.status == MemoryStatus.TOMBSTONED:
            return True
        tombstone = memory.model_copy(
            update={
                "status": MemoryStatus.TOMBSTONED,
                "content": "",
                "tombstoned_at": utc_now(),
                "updated_at": utc_now(),
            }
        )
        self.save_memory(ctx, tombstone)
        return True

    def purge_memory(self, ctx: TenantContext, memory_id: str) -> bool:
        path = self.memory_path(ctx, memory_id)
        if not path.exists():
            return False
        memory = self.get_memory(ctx, memory_id)
        if memory is None or memory.status != MemoryStatus.TOMBSTONED:
            return False
        path.unlink()
        return True

    def update_usage(self, ctx: TenantContext, memory_id: str, *, used: bool) -> None:
        memory = self.get_memory(ctx, memory_id)
        if memory is None:
            return
        update = {"recalled_count": memory.recalled_count + 1, "updated_at": utc_now()}
        if used:
            update["used_count"] = memory.used_count + 1
        self.save_memory(ctx, memory.model_copy(update=update))

    # ── Jobs and audit ────────────────────────────────────────────────────

    def job_path(self, ctx: TenantContext, status: JobStatus, job_id: str) -> Path:
        return self._path(
            ctx, "jobs", status.value, f"{_validate_id(job_id, 'job_id')}.md"
        )

    def save_job(self, ctx: TenantContext, job: Job) -> None:
        self._assert_record_tenant(ctx, job.tenant_id)
        self._write_record(
            self.job_path(ctx, job.status, job.job_id), job.model_dump(mode="json"), ""
        )

    def list_jobs(self, ctx: TenantContext, status: JobStatus) -> list[Job]:
        directory = self._tenant_dir(ctx) / "jobs" / status.value
        if not directory.exists():
            return []
        jobs: list[Job] = []
        for path in directory.glob("*.md"):
            metadata, _ = self._read_record(ctx, path)
            jobs.append(Job(**metadata))
        return sorted(jobs, key=lambda item: item.created_at)

    def claim_job(self, ctx: TenantContext, job_id: str) -> Job | None:
        pending = self.job_path(ctx, JobStatus.PENDING, job_id)
        if not pending.exists():
            return None
        metadata, _ = self._read_record(ctx, pending)
        job = Job(**metadata).model_copy(
            update={
                "status": JobStatus.RUNNING,
                "attempts": Job(**metadata).attempts + 1,
                "updated_at": utc_now(),
            }
        )
        running = self.job_path(ctx, JobStatus.RUNNING, job_id)
        running.parent.mkdir(parents=True, exist_ok=True)
        pending.replace(running)
        self._write_record(running, job.model_dump(mode="json"), "")
        return job

    def complete_job(self, ctx: TenantContext, job: Job) -> None:
        running = self.job_path(ctx, JobStatus.RUNNING, job.job_id)
        completed = job.model_copy(
            update={"status": JobStatus.COMPLETED, "updated_at": utc_now()}
        )
        if running.exists():
            target = self.job_path(ctx, JobStatus.COMPLETED, job.job_id)
            target.parent.mkdir(parents=True, exist_ok=True)
            running.replace(target)
        self.save_job(ctx, completed)

    def fail_job(self, ctx: TenantContext, job: Job, error: str) -> None:
        running = self.job_path(ctx, JobStatus.RUNNING, job.job_id)
        failed = job.model_copy(
            update={
                "status": JobStatus.FAILED,
                "last_error": error[:500],
                "updated_at": utc_now(),
            }
        )
        if running.exists():
            target = self.job_path(ctx, JobStatus.FAILED, job.job_id)
            target.parent.mkdir(parents=True, exist_ok=True)
            running.replace(target)
        self.save_job(ctx, failed)

    def requeue_failed(self, ctx: TenantContext, job_id: str) -> Job | None:
        failed_path = self.job_path(ctx, JobStatus.FAILED, job_id)
        if not failed_path.exists():
            return None
        metadata, _ = self._read_record(ctx, failed_path)
        job = Job(**metadata).model_copy(
            update={
                "status": JobStatus.PENDING,
                "last_error": None,
                "updated_at": utc_now(),
            }
        )
        failed_path.unlink()
        self.save_job(ctx, job)
        return job

    def audit(
        self,
        ctx: TenantContext,
        operation: str,
        result: str,
        target_ids: tuple[str, ...],
        reason: str = "",
    ) -> Path:
        audit_id = (
            f"audit_{len(list((self._tenant_dir(ctx) / 'audit').glob('*.md'))) + 1:06d}"
        )
        path = self._path(ctx, "audit", f"{audit_id}.md")
        metadata = {
            "audit_id": audit_id,
            "tenant_id": ctx.tenant_id,
            "principal_id": ctx.principal_id,
            "trace_id": ctx.trace_id,
            "operation": operation,
            "result": result,
            "target_ids": target_ids,
            "reason": reason,
            "created_at": utc_now(),
        }
        self._write_record(path, metadata, "")
        return path

    # ── Consolidate Once atomic batch ─────────────────────────────────────

    def batch_marker(self, ctx: TenantContext, batch_id: str) -> Path:
        return self._path(ctx, "batches", f"{_validate_id(batch_id, 'batch_id')}.md")

    def batch_committed(self, ctx: TenantContext, batch_id: str) -> bool:
        return self.batch_marker(ctx, batch_id).exists()

    def apply_consolidation(
        self,
        ctx: TenantContext,
        workspace_id: str,
        batch_id: str,
        evidence: tuple[Evidence, ...],
        checkpoint: TaskCheckpoint | None,
        candidates: tuple[LongTermCandidate, ...],
        cursor_before: str | None,
        cursor_after: str,
    ) -> None:
        """Stage all sibling outputs and advance the cursor last.

        A failure before finalization leaves only hidden staging files. A
        cursor failure can leave stable-ID outputs visible, but retry overwrites
        the same files and never creates duplicate records.
        """
        with self.workspace_lock(ctx, workspace_id):
            working = self.load_working_memory(ctx, workspace_id)
            if working.consolidated_until_event_id != cursor_before:
                raise ConsolidationFailure("working-memory cursor changed concurrently")
            if self.batch_committed(ctx, batch_id):
                return

            staging = self._tenant_dir(ctx) / ".staging" / batch_id
            if staging.exists():
                shutil.rmtree(staging)
            staging.mkdir(parents=True, exist_ok=True)
            try:
                for item in evidence:
                    self.save_evidence(ctx, item, staging)
                self._maybe_fail("evidence")
                if checkpoint is not None:
                    self.save_checkpoint(ctx, checkpoint, staging)
                self._maybe_fail("checkpoint")
                for item in candidates:
                    self.save_candidate(ctx, item, staging)
                self._maybe_fail("candidate")

                staged_records = list(staging.rglob("*.md"))
                for staged in staged_records:
                    relative = staged.relative_to(staging)
                    target = self._tenant_dir(ctx) / relative
                    target.parent.mkdir(parents=True, exist_ok=True)
                    staged.replace(target)

                self._maybe_fail("cursor")
                updated = working.model_copy(
                    update={"consolidated_until_event_id": cursor_after}
                )
                self.save_working_memory(ctx, updated)
                self._write_record(
                    self.batch_marker(ctx, batch_id),
                    {
                        "batch_id": batch_id,
                        "tenant_id": ctx.tenant_id,
                        "workspace_id": workspace_id,
                        "cursor_before": cursor_before,
                        "cursor_after": cursor_after,
                        "created_at": utc_now(),
                    },
                    "",
                )
            finally:
                if staging.exists():
                    shutil.rmtree(staging)

    def stats(self, ctx: TenantContext) -> dict[str, int]:
        tenant = self._tenant_dir(ctx)

        def count(name: str) -> int:
            directory = tenant / name
            return len(list(directory.glob("*.md"))) if directory.exists() else 0

        return {
            "events": count("events"),
            "evidence": count("evidence"),
            "candidates": count("candidates"),
            "active_long_term": len(self.list_active_memories(ctx)),
            "jobs_pending": len(self.list_jobs(ctx, JobStatus.PENDING)),
        }
