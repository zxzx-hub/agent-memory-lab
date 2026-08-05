"""Backward-compatible imports for the split application services.

New code should import from ``memory_lab.services``.  This module remains so
existing demos and callers do not break during the refactor.
"""

from memory_lab.services.candidate_governance import CandidateGovernanceService
from memory_lab.services.consolidate_once import (
    ConsolidateOnceService,
    ConsolidationPolicy,
    DeterministicConsolidator,
)
from memory_lab.services.gc_service import GCService
from memory_lab.services.memory_service import MemoryService
from memory_lab.services.read_service import ReadService

__all__ = [
    "CandidateGovernanceService",
    "ConsolidateOnceService",
    "ConsolidationPolicy",
    "DeterministicConsolidator",
    "GCService",
    "MemoryService",
    "ReadService",
]
