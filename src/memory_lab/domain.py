"""Immutable domain objects and strict request/result schemas."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def stable_id(prefix: str, *parts: str) -> str:
    payload = "\x1f".join(parts).encode("utf-8")
    return f"{prefix}_{hashlib.sha256(payload).hexdigest()[:16]}"


def new_id(prefix: str, *parts: str) -> str:
    return stable_id(prefix, *parts, utc_now())


class MemoryType(StrEnum):
    FACT = "FACT"
    PREFERENCE = "PREFERENCE"
    CONSTRAINT = "CONSTRAINT"
    DECISION = "DECISION"
    PROGRESS = "PROGRESS"


class MemoryStatus(StrEnum):
    ACTIVE = "active"
    SUPERSEDED = "superseded"
    ARCHIVED = "archived"
    PENDING_DELETE = "pending_delete"
    TOMBSTONED = "tombstoned"


class CandidateStatus(StrEnum):
    PENDING = "pending"
    GOVERNED = "governed"
    DEFERRED = "deferred"
    IGNORED = "ignored"


class ConsolidationTrigger(StrEnum):
    MESSAGE_COUNT = "message_count"
    IDLE_TIMEOUT = "idle_timeout"
    EXPLICIT = "explicit"
    MANUAL = "manual"


class ReadMode(StrEnum):
    CONTEXT = "context"
    WORKSPACE = "workspace"
    RESUME = "resume"
    SEARCH = "search"


class GCMode(StrEnum):
    EVALUATE = "evaluate"
    EXECUTE = "execute"


class GCAction(StrEnum):
    KEEP = "KEEP"
    DOWNRANK = "DOWNRANK"
    ARCHIVE = "ARCHIVE"
    DELETE = "DELETE"


class JobType(StrEnum):
    CONSOLIDATE = "consolidate"
    GOVERN_CANDIDATES = "govern_candidates"
    GC = "gc"


class JobStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


_StrictModel = ConfigDict(extra="forbid")
_ImmutableModel = ConfigDict(extra="forbid", frozen=True)


class TenantContext(BaseModel):
    """服务端创建的、不可覆盖的租户上下文。"""

    model_config = _ImmutableModel

    tenant_id: str
    principal_id: str
    auth_source: str
    trace_id: str

    @field_validator("tenant_id", "principal_id", "auth_source", "trace_id")
    @classmethod
    def require_non_empty(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("TenantContext fields cannot be empty")
        return value


class RawEvent(BaseModel):
    model_config = _ImmutableModel

    event_id: str
    tenant_id: str
    workspace_id: str
    session_id: str | None = None
    task_id: str | None = None
    role: str
    content: str
    event_type: str = "chat_message"
    idempotency_key: str | None = None
    created_at: str = Field(default_factory=utc_now)


class WorkingMemory(BaseModel):
    model_config = _ImmutableModel

    tenant_id: str
    workspace_id: str
    conversation_window: tuple[dict[str, Any], ...] = ()
    active_task_id: str | None = None
    message_count: int = 0
    consolidated_until_event_id: str | None = None
    last_activity_at: str = Field(default_factory=utc_now)


class Evidence(BaseModel):
    model_config = _ImmutableModel

    evidence_id: str
    tenant_id: str
    consolidation_batch_id: str
    source_event_ids: tuple[str, ...]
    excerpt: str


class TaskCheckpoint(BaseModel):
    model_config = _ImmutableModel

    checkpoint_id: str
    tenant_id: str
    task_id: str
    task_memory_id: str
    checkpoint_no: int
    consolidation_batch_id: str
    source_event_ids: tuple[str, ...]
    summary: str
    created_at: str = Field(default_factory=utc_now)


class LongTermCandidate(BaseModel):
    model_config = _ImmutableModel

    candidate_id: str
    tenant_id: str
    workspace_id: str
    memory_type: MemoryType
    content: str
    normalized_key: str
    confidence: float = 0.7
    importance: float = 0.5
    explicitness: float = 0.5
    source_event_ids: tuple[str, ...]
    evidence_ids: tuple[str, ...]
    consolidation_batch_id: str
    governance_status: CandidateStatus = CandidateStatus.PENDING
    governed_memory_id: str | None = None
    created_at: str = Field(default_factory=utc_now)

    @field_validator("confidence", "importance", "explicitness")
    @classmethod
    def score_range(cls, value: float) -> float:
        if not 0 <= value <= 1:
            raise ValueError("quality scores must be between 0 and 1")
        return value


class LongTermMemory(BaseModel):
    model_config = _ImmutableModel

    memory_id: str
    tenant_id: str
    workspace_id: str | None
    memory_type: MemoryType
    content: str
    normalized_key: str
    status: MemoryStatus = MemoryStatus.ACTIVE
    version: int = 1
    confidence: float = 0.7
    importance: float = 0.5
    explicitness: float = 0.5
    source_event_ids: tuple[str, ...] = ()
    evidence_ids: tuple[str, ...] = ()
    retrieval_weight: float = 1.0
    recalled_count: int = 0
    used_count: int = 0
    created_at: str = Field(default_factory=utc_now)
    updated_at: str = Field(default_factory=utc_now)
    tombstoned_at: str | None = None

    @field_validator("confidence", "importance", "explicitness", "retrieval_weight")
    @classmethod
    def score_range(cls, value: float) -> float:
        if not 0 <= value <= 1:
            raise ValueError("quality scores must be between 0 and 1")
        return value


class EventWriteRequest(BaseModel):
    model_config = _StrictModel

    type: Literal["event"] = "event"
    workspace_id: str
    content: str
    role: str = "user"
    session_id: str | None = None
    task_id: str | None = None
    event_id: str | None = None
    idempotency_key: str | None = None
    force_consolidate: bool = False


class ConsolidateWriteRequest(BaseModel):
    model_config = _StrictModel

    type: Literal["consolidate"] = "consolidate"
    workspace_id: str
    trigger: ConsolidationTrigger = ConsolidationTrigger.MANUAL


WriteRequest = EventWriteRequest | ConsolidateWriteRequest


class ReadRequest(BaseModel):
    model_config = _StrictModel

    mode: ReadMode = ReadMode.CONTEXT
    workspace_id: str | None = None
    task_id: str | None = None
    query: str | None = None
    memory_types: tuple[MemoryType, ...] = ()
    top_k: int = Field(default=10, ge=1, le=100)
    token_budget: int = Field(default=2000, ge=1, le=100_000)


class GCRequest(BaseModel):
    model_config = _StrictModel

    mode: GCMode = GCMode.EVALUATE
    workspace_id: str | None = None
    max_age_seconds: int | None = Field(default=None, ge=0)
    min_confidence: float | None = Field(default=None, ge=0, le=1)
    memory_ids: tuple[str, ...] = ()
    defer: bool = False


class Job(BaseModel):
    model_config = _ImmutableModel

    job_id: str
    tenant_id: str
    job_type: JobType
    workspace_id: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    status: JobStatus = JobStatus.PENDING
    attempts: int = 0
    last_error: str | None = None
    created_at: str = Field(default_factory=utc_now)
    updated_at: str = Field(default_factory=utc_now)


class MemoryContextItem(BaseModel):
    model_config = _StrictModel

    memory_id: str
    memory_type: MemoryType
    content: str
    confidence: float
    scope: str | None
    version: int
    matched_reason: str
    evidence_ids: tuple[str, ...]


class TokenUsage(BaseModel):
    model_config = _StrictModel

    estimated_tokens: int = 0
    budget: int
    truncated: bool = False


class ContextPackage(BaseModel):
    model_config = _StrictModel

    tenant_id: str
    principal_id: str
    workspace_id: str | None
    working_memory: WorkingMemory | None = None
    task_checkpoint: TaskCheckpoint | None = None
    facts: tuple[MemoryContextItem, ...] = ()
    preferences: tuple[MemoryContextItem, ...] = ()
    constraints: tuple[MemoryContextItem, ...] = ()
    decisions: tuple[MemoryContextItem, ...] = ()
    progress: tuple[MemoryContextItem, ...] = ()
    excluded_memory_ids: tuple[str, ...] = ()
    token_usage: TokenUsage


class WriteResult(BaseModel):
    model_config = _StrictModel

    event_id: str | None = None
    status: Literal["created", "duplicate", "scheduled", "consolidated"]
    workspace_id: str
    scheduled_job_id: str | None = None
    consolidation: ConsolidationOutput | None = None


class ConsolidationOutput(BaseModel):
    model_config = _StrictModel

    batch_id: str
    evidence: tuple[Evidence, ...] = ()
    task_checkpoint: TaskCheckpoint | None = None
    long_term_candidates: tuple[LongTermCandidate, ...] = ()
    cursor_before: str | None = None
    cursor_after: str | None = None
    idempotent: bool = False


class ReadResult(BaseModel):
    model_config = _StrictModel

    mode: ReadMode
    context_package: ContextPackage


class GCEntry(BaseModel):
    model_config = _StrictModel

    memory_id: str
    action: GCAction
    reason: str


class GCResult(BaseModel):
    model_config = _StrictModel

    mode: GCMode
    evaluated_count: int
    actions: tuple[GCEntry, ...] = ()
    scheduled_job_id: str | None = None


class ConsolidationFailure(RuntimeError):
    """Raised by the local store when a fault-injection stage fails."""


def context_item(memory: LongTermMemory, reason: str) -> MemoryContextItem:
    return MemoryContextItem(
        memory_id=memory.memory_id,
        memory_type=memory.memory_type,
        content=memory.content,
        confidence=memory.confidence,
        scope=memory.workspace_id,
        version=memory.version,
        matched_reason=reason,
        evidence_ids=memory.evidence_ids,
    )
