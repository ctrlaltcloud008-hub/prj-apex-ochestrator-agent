"""Asynchronous, idempotent completion handoffs for Investigations."""

import asyncio
import dataclasses
import json
import typing


@dataclasses.dataclass(frozen=True)
class RemediationAttemptOutcome:
    """A completed Remediation Attempt and its measured outcome.

    Mirrors the Feedback Pipeline's ``RemediationAttemptOutcome`` message
    fields (design 15). The pipeline treats the persisted attempt row as
    authoritative, so the optional fields are informational.
    """

    attempt_id: str
    outcome: str
    resolution_id: str | None = None
    resolution_source: str = "llm"
    applied_at: str | None = None
    evaluated_at: str | None = None
    recovery_evidence: dict[str, object] | None = None


@dataclasses.dataclass(frozen=True)
class CompletionRequest:
    """Durable facts required to close a resolved Investigation."""

    investigation_id: str
    outcome: str
    attempts: tuple[RemediationAttemptOutcome, ...] = ()
    novel_pattern_proposal: str | None = None


@dataclasses.dataclass(frozen=True)
class CompletionEvent:
    """A feedback event with a stable publication identity."""

    investigation_id: str
    event_type: str
    idempotency_key: str
    payload: str


@dataclasses.dataclass(frozen=True)
class CompletionResult:
    """Observable result of one re-entrant completion pass."""

    closed: bool
    failed_handoffs: tuple[str, ...] = ()
    projection_failed: bool = False


class CompletionPublisher(typing.Protocol):
    """Durably publishes idempotent completion feedback."""

    async def publish(self, event: CompletionEvent) -> None:
        """Publishes an event once by its idempotency key."""
        ...


class ClosureRepository(typing.Protocol):
    """Owns the durable transition from resolved to closed."""

    async def close(self, investigation_id: str, idempotency_key: str) -> None:
        """Closes a resolved Investigation idempotently."""
        ...


class CompletionProjection(typing.Protocol):
    """Updates a non-authoritative completion projection."""

    async def project(self, request: CompletionRequest) -> None:
        """Projects completed Investigation facts for faster lookup."""
        ...


def _attempt_outcome_payload(
    investigation_id: str, attempt: RemediationAttemptOutcome
) -> str:
    """Serializes the Feedback Pipeline's RemediationAttemptOutcome message."""
    return json.dumps(
        {
            "attempt_id": attempt.attempt_id,
            "investigation_id": investigation_id,
            "resolution_id": attempt.resolution_id,
            "outcome": attempt.outcome,
            "resolution_source": attempt.resolution_source,
            "applied_at": attempt.applied_at,
            "evaluated_at": attempt.evaluated_at,
            "recovery_evidence": attempt.recovery_evidence or {},
        },
        separators=(",", ":"),
    )


async def complete(
    request: CompletionRequest,
    publisher: CompletionPublisher,
    repository: ClosureRepository,
    projection: CompletionProjection | None = None,
) -> CompletionResult:
    """Publishes required durable feedback before closing an Investigation."""
    investigation_id = request.investigation_id
    events = [
        CompletionEvent(
            investigation_id=investigation_id,
            event_type="INVESTIGATION_OUTCOME",
            idempotency_key=f"{investigation_id}:outcome",
            payload=request.outcome,
        )
    ]
    for attempt in request.attempts:
        events.append(
            CompletionEvent(
                investigation_id=investigation_id,
                event_type="REMEDIATION_ATTEMPT_OUTCOME",
                idempotency_key=(
                    f"{investigation_id}:attempt:{attempt.attempt_id}:outcome"
                ),
                payload=_attempt_outcome_payload(investigation_id, attempt),
            )
        )
    if request.novel_pattern_proposal is not None:
        events.append(
            CompletionEvent(
                investigation_id=investigation_id,
                event_type="NOVEL_PATTERN_PROPOSAL",
                idempotency_key=f"{investigation_id}:novel-pattern",
                payload=request.novel_pattern_proposal,
            )
        )
    publications = await asyncio.gather(
        *(publisher.publish(event) for event in events),
        return_exceptions=True,
    )
    failed_handoffs = tuple(
        event.idempotency_key
        for event, publication in zip(events, publications, strict=True)
        if isinstance(publication, BaseException)
    )
    if failed_handoffs:
        return CompletionResult(
            closed=False,
            failed_handoffs=failed_handoffs,
        )
    projection_failed = False
    if projection is not None:
        try:
            await projection.project(request)
        except Exception:  # Projection is explicitly non-authoritative.
            projection_failed = True
    await repository.close(
        investigation_id,
        idempotency_key=f"{investigation_id}:close",
    )
    return CompletionResult(
        closed=True,
        projection_failed=projection_failed,
    )
