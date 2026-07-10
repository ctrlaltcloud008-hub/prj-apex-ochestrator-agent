"""Behavior tests for durable completion handoffs."""

import asyncio

from investigation_orchestrator import completion


class RecordingPublisher:
    """Records durable publications by idempotency key."""

    def __init__(self, operations: list[str]) -> None:
        self._operations = operations
        self.events: dict[str, completion.CompletionEvent] = {}

    async def publish(self, event: completion.CompletionEvent) -> None:
        """Durably records one event."""
        self._operations.append(f"publish:{event.idempotency_key}")
        self.events[event.idempotency_key] = event


class RecordingClosureRepository:
    """Records durable Investigation closure."""

    def __init__(self, operations: list[str]) -> None:
        self._operations = operations

    async def close(self, investigation_id: str, idempotency_key: str) -> None:
        """Records a closure transition."""
        self._operations.append(f"close:{idempotency_key}")


class SelectivelyFailingPublisher(RecordingPublisher):
    """Fails selected publications while recording successful handoffs."""

    def __init__(self, operations: list[str], failed_key: str) -> None:
        super().__init__(operations)
        self._failed_key = failed_key

    async def publish(self, event: completion.CompletionEvent) -> None:
        """Raises for the configured handoff."""
        if event.idempotency_key == self._failed_key:
            raise RuntimeError("feedback unavailable")
        await super().publish(event)


class FailingProjection:
    """Represents a non-authoritative cache projection outage."""

    async def project(self, request: completion.CompletionRequest) -> None:
        """Always fails projection."""
        del request
        raise RuntimeError("cache unavailable")


def test_resolved_investigation_publishes_outcome_before_closing() -> None:
    operations: list[str] = []
    publisher = RecordingPublisher(operations)
    repository = RecordingClosureRepository(operations)
    request = completion.CompletionRequest(
        investigation_id="investigation-42",
        outcome="RECOVERED",
    )

    result = asyncio.run(completion.complete(request, publisher, repository))

    assert result == completion.CompletionResult(closed=True)
    assert operations == [
        "publish:investigation-42:outcome",
        "close:investigation-42:close",
    ]


def test_completion_publishes_completed_attempts_and_novel_pattern() -> None:
    operations: list[str] = []
    publisher = RecordingPublisher(operations)
    repository = RecordingClosureRepository(operations)
    request = completion.CompletionRequest(
        investigation_id="investigation-42",
        outcome="RECOVERED",
        attempts=(
            completion.RemediationAttemptOutcome("attempt-1", "FAILURE"),
            completion.RemediationAttemptOutcome("attempt-2", "SUCCESS"),
        ),
        novel_pattern_proposal="database-connection-pool-exhaustion",
    )

    result = asyncio.run(completion.complete(request, publisher, repository))

    assert result.closed
    assert [event.event_type for event in publisher.events.values()] == [
        "INVESTIGATION_OUTCOME",
        "REMEDIATION_ATTEMPT_OUTCOME",
        "REMEDIATION_ATTEMPT_OUTCOME",
        "NOVEL_PATTERN_PROPOSAL",
    ]
    assert operations[-1] == "close:investigation-42:close"


def test_feedback_failure_keeps_investigation_resolved_for_retry() -> None:
    operations: list[str] = []
    failed_key = "investigation-42:attempt:attempt-1:outcome"
    publisher = SelectivelyFailingPublisher(operations, failed_key)
    repository = RecordingClosureRepository(operations)
    request = completion.CompletionRequest(
        investigation_id="investigation-42",
        outcome="RECOVERED",
        attempts=(
            completion.RemediationAttemptOutcome("attempt-1", "SUCCESS"),
        ),
    )

    result = asyncio.run(completion.complete(request, publisher, repository))

    assert result == completion.CompletionResult(
        closed=False,
        failed_handoffs=(failed_key,),
    )
    assert not any(operation.startswith("close:") for operation in operations)


def test_retried_completion_uses_the_same_publication_identities() -> None:
    operations: list[str] = []
    publisher = RecordingPublisher(operations)
    repository = RecordingClosureRepository(operations)
    request = completion.CompletionRequest(
        investigation_id="investigation-42",
        outcome="RECOVERED",
        attempts=(
            completion.RemediationAttemptOutcome("attempt-1", "SUCCESS"),
        ),
        novel_pattern_proposal="new-pattern",
    )

    asyncio.run(completion.complete(request, publisher, repository))
    first_publication_ids = tuple(publisher.events)
    asyncio.run(completion.complete(request, publisher, repository))

    assert tuple(publisher.events) == first_publication_ids
    assert len(publisher.events) == 3


def test_cache_projection_failure_does_not_prevent_closure() -> None:
    operations: list[str] = []
    publisher = RecordingPublisher(operations)
    repository = RecordingClosureRepository(operations)
    request = completion.CompletionRequest(
        investigation_id="investigation-42",
        outcome="RECOVERED",
    )

    result = asyncio.run(
        completion.complete(
            request,
            publisher,
            repository,
            projection=FailingProjection(),
        )
    )

    assert result == completion.CompletionResult(
        closed=True,
        projection_failed=True,
    )
    assert operations[-1] == "close:investigation-42:close"


def test_attempt_outcome_payload_matches_feedback_pipeline_contract() -> None:
    """The wire payload is the Feedback Pipeline's RemediationAttemptOutcome."""
    import json

    operations: list[str] = []
    publisher = RecordingPublisher(operations)
    repository = RecordingClosureRepository(operations)
    request = completion.CompletionRequest(
        investigation_id="investigation-42",
        outcome="RECOVERED",
        attempts=(
            completion.RemediationAttemptOutcome(
                "attempt-1",
                "SUCCESS",
                resolution_id="res-1",
                resolution_source="cache_l1",
            ),
        ),
    )

    asyncio.run(completion.complete(request, publisher, repository))

    attempt_events = [
        event
        for event in publisher.events.values()
        if event.event_type == "REMEDIATION_ATTEMPT_OUTCOME"
    ]
    payload = json.loads(attempt_events[0].payload)
    # Exactly the key set the Feedback Pipeline's message model accepts.
    assert set(payload) == {
        "attempt_id",
        "investigation_id",
        "resolution_id",
        "outcome",
        "resolution_source",
        "applied_at",
        "evaluated_at",
        "recovery_evidence",
    }
    assert payload["attempt_id"] == "attempt-1"
    assert payload["investigation_id"] == "investigation-42"
    assert payload["outcome"] == "SUCCESS"
    assert payload["resolution_source"] == "cache_l1"
