"""Boundary protocols used by the orchestration shell."""

import datetime
import typing

from investigation_orchestrator import models


class InvestigationRepository(typing.Protocol):
    """Owns leases and durable Investigation lifecycle records."""

    async def acquire_lease(
        self,
        investigation_id: str,
        lease: models.Lease,
        now: datetime.datetime,
    ) -> bool:
        """Conditionally acquires a short lease for an Investigation."""
        ...

    async def release_lease(self, investigation_id: str, owner: str) -> None:
        """Releases a lease still owned by the caller."""
        ...

    async def load(
        self, investigation_id: str
    ) -> models.InvestigationSnapshot | None:
        """Loads state, ordered events, linked alerts, and context."""
        ...

    async def persist_intent(self, intent: models.Intent) -> bool:
        """Atomically persists a transition and action intent once."""
        ...

    async def persist_enrichment_result(
        self,
        investigation_id: str,
        idempotency_key: str,
        result: models.EnrichmentResult,
    ) -> None:
        """Persists the result of an enrichment action."""
        ...

    async def persist_diagnosis_result(
        self,
        investigation_id: str,
        idempotency_key: str,
        result: models.DiagnosisReport,
    ) -> None:
        """Persists diagnosis output and consumed budget idempotently."""
        ...


class KgAgentClient(typing.Protocol):
    """Enriches all Alert Records linked to one Investigation."""

    async def enrich_investigation(
        self, request: models.EnrichmentRequest
    ) -> models.EnrichmentResult:
        """Returns typed enrichment availability."""
        ...


class ResolutionCacheClient(typing.Protocol):
    """Looks up projected resolutions and revalidates authoritative data."""

    async def lookup_level_one(
        self, failure_fingerprint: str
    ) -> models.ResolutionCandidate | None:
        """Returns the exact projected candidate for a fingerprint."""
        ...

    async def revalidate(
        self, resolution_id: str
    ) -> models.ResolutionCandidate | None:
        """Loads a candidate from authoritative storage."""
        ...

    async def lookup_structural_hints(
        self, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        """Returns Level 2 structural hints."""
        ...

    async def lookup_semantic_hints(
        self, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        """Returns Level 3 semantic hints."""
        ...


class DiagnosisAgentClient(typing.Protocol):
    """Produces bounded diagnosis reports from persisted evidence."""

    async def diagnose(
        self, request: models.DiagnosisRequest
    ) -> models.DiagnosisReport:
        """Returns a typed diagnosis or explicit unavailability."""
        ...


class EventPublisher(typing.Protocol):
    """Publishes external lifecycle events."""

    async def publish(self, event: models.OrchestratorEvent) -> None:
        """Publishes one event idempotently."""
        ...


class TaskScheduler(typing.Protocol):
    """Schedules durable Investigation continuations."""

    async def schedule(self, task: models.ScheduledTask) -> None:
        """Schedules one continuation by stable idempotency key."""
        ...
