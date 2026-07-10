"""Hermetic boundary adapters used when ``ENV=local``."""

import dataclasses
import datetime

from investigation_orchestrator import models


class InMemoryResolutionCacheClient:
    """Returns configured cache candidates without external services."""

    def __init__(
        self,
        level_one: models.ResolutionCandidate | None = None,
        authoritative: dict[str, models.ResolutionCandidate] | None = None,
        structural: tuple[models.ResolutionCandidate, ...] = (),
        semantic: tuple[models.ResolutionCandidate, ...] = (),
    ) -> None:
        self._level_one = level_one
        self._authoritative = authoritative or {}
        self._structural = structural
        self._semantic = semantic
        self.level_one_queries: list[str] = []
        self.revalidation_requests: list[str] = []

    async def lookup_level_one(
        self, failure_fingerprint: str
    ) -> models.ResolutionCandidate | None:
        """Records and serves one exact-index query."""
        self.level_one_queries.append(failure_fingerprint)
        return self._level_one

    async def revalidate(
        self, resolution_id: str
    ) -> models.ResolutionCandidate | None:
        """Records and serves one authoritative lookup."""
        self.revalidation_requests.append(resolution_id)
        return self._authoritative.get(resolution_id)

    async def lookup_structural_hints(
        self, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        """Returns configured Level 2 hints."""
        del request  # The local adapter has no structural index.
        return self._structural

    async def lookup_semantic_hints(
        self, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        """Returns configured Level 3 hints."""
        del request  # The local adapter has no vector index.
        return self._semantic


class InMemoryInvestigationRepository:
    """Stores Investigation lifecycle data in process for local execution."""

    def __init__(self, operations: list[str] | None = None) -> None:
        self._snapshots: dict[str, models.InvestigationSnapshot] = {}
        self._leases: dict[str, models.Lease] = {}
        self._operations = operations if operations is not None else []
        self.lease_acquisitions: list[str] = []

    def add_investigation(
        self,
        state: models.InvestigationState,
        alerts: list[models.AlertRecord],
        context: models.AdvanceContext | None = None,
    ) -> None:
        """Seeds an Investigation and its linked Alert Records."""
        self._snapshots[state.investigation_id] = models.InvestigationSnapshot(
            state=state,
            ordered_events=(),
            alerts=tuple(alerts),
            context=context or models.AdvanceContext(),
        )

    async def acquire_lease(
        self,
        investigation_id: str,
        lease: models.Lease,
        now: datetime.datetime,
    ) -> bool:
        """Conditionally acquires an absent or expired lease."""
        if investigation_id not in self._snapshots:
            return False
        current = self._leases.get(investigation_id)
        if current is not None and current.expires_at > now:
            return False
        self._leases[investigation_id] = lease
        self.lease_acquisitions.append(investigation_id)
        return True

    async def release_lease(self, investigation_id: str, owner: str) -> None:
        """Releases a lease only when its owner matches."""
        current = self._leases.get(investigation_id)
        if current is not None and current.owner == owner:
            del self._leases[investigation_id]

    async def load(
        self, investigation_id: str
    ) -> models.InvestigationSnapshot | None:
        """Returns the current durable snapshot."""
        return self._snapshots.get(investigation_id)

    async def persist_intent(self, intent: models.Intent) -> bool:
        """Persists a transition and action intent once per key."""
        snapshot = self._snapshots[intent.investigation_id]
        if any(
            event.idempotency_key == intent.idempotency_key
            for event in snapshot.ordered_events
        ):
            return False
        self._operations.append(f"persist:{intent.idempotency_key}")
        event = models.InvestigationEvent(
            event_type=f"{intent.action.value}_INTENT",
            idempotency_key=intent.idempotency_key,
        )
        state_changes: dict[str, object] = {"status": intent.next_status}
        if intent.next_operating_mode is not None:
            state_changes["operating_mode"] = intent.next_operating_mode
        if intent.action == models.Action.DIAGNOSE:
            state_changes["diagnosis_iterations"] = (
                snapshot.state.diagnosis_iterations + 1
            )
        if intent.action == models.Action.DISPATCH_REMEDIATION:
            state_changes["remediation_attempts"] = (
                snapshot.state.remediation_attempts + 1
            )
        self._snapshots[intent.investigation_id] = models.InvestigationSnapshot(
            state=dataclasses.replace(snapshot.state, **state_changes),
            ordered_events=(*snapshot.ordered_events, event),
            alerts=snapshot.alerts,
            context=snapshot.context,
        )
        return True

    async def persist_enrichment_result(
        self,
        investigation_id: str,
        idempotency_key: str,
        result: models.EnrichmentResult,
    ) -> None:
        """Persists a typed enrichment result once."""
        snapshot = self._snapshots[investigation_id]
        completed = models.InvestigationEvent(
            event_type="ENRICHMENT_COMPLETED",
            idempotency_key=idempotency_key,
        )
        events = snapshot.ordered_events
        if not any(
            event.event_type == completed.event_type for event in events
        ):
            events = (*events, completed)
        self._snapshots[investigation_id] = models.InvestigationSnapshot(
            state=snapshot.state,
            ordered_events=events,
            alerts=snapshot.alerts,
            context=dataclasses.replace(snapshot.context, enrichment=result),
        )

    async def persist_diagnosis_result(
        self,
        investigation_id: str,
        idempotency_key: str,
        result: models.DiagnosisReport,
    ) -> None:
        """Persists a typed diagnosis result and its consumed tokens."""
        snapshot = self._snapshots[investigation_id]
        completed = models.InvestigationEvent(
            event_type="DIAGNOSIS_COMPLETED",
            idempotency_key=f"{idempotency_key}:result",
        )
        events = snapshot.ordered_events
        already_persisted = any(
            event.idempotency_key == completed.idempotency_key
            for event in events
        )
        if already_persisted:
            return
        events = (*events, completed)
        self._snapshots[investigation_id] = models.InvestigationSnapshot(
            state=dataclasses.replace(
                snapshot.state,
                token_budget_used=(
                    snapshot.state.token_budget_used + result.token_budget_used
                ),
            ),
            ordered_events=events,
            alerts=snapshot.alerts,
            context=dataclasses.replace(snapshot.context, diagnosis=result),
        )


class InMemoryKgAgentClient:
    """Returns configured enrichment results without network contact."""

    def __init__(self, operations: list[str] | None = None) -> None:
        self._operations = operations if operations is not None else []
        self.requests: list[models.EnrichmentRequest] = []
        self.result = models.EnrichmentResult(available=True)

    async def enrich_investigation(
        self, request: models.EnrichmentRequest
    ) -> models.EnrichmentResult:
        """Records the request and returns the configured result."""
        self._operations.append("kg:enrich")
        self.requests.append(request)
        return self.result


class InMemoryDiagnosisAgentClient:
    """Returns configured diagnosis reports without network contact."""

    def __init__(self) -> None:
        self.requests: list[models.DiagnosisRequest] = []
        self.result = models.DiagnosisReport(
            available=False,
            confidence=0.0,
            action=None,
        )

    async def diagnose(
        self, request: models.DiagnosisRequest
    ) -> models.DiagnosisReport:
        """Records the complete evidence request and returns a typed result."""
        self.requests.append(request)
        return self.result


class InMemoryEventPublisher:
    """Collects lifecycle events without external contact."""

    def __init__(self, operations: list[str] | None = None) -> None:
        self._operations = operations if operations is not None else []
        self.events: dict[str, models.OrchestratorEvent] = {}

    async def publish(self, event: models.OrchestratorEvent) -> None:
        """Stores an event once by its stable idempotency key."""
        self._operations.append(f"publish:{event.idempotency_key}")
        self.events[event.idempotency_key] = event


class InMemoryTaskScheduler:
    """Collects continuation tasks without Cloud Tasks contact."""

    def __init__(self) -> None:
        self.tasks: dict[str, models.ScheduledTask] = {}

    async def schedule(self, task: models.ScheduledTask) -> None:
        """Stores a continuation once by its stable idempotency key."""
        self.tasks[task.idempotency_key] = task
