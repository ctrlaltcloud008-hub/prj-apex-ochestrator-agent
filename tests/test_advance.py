"""Behavior tests for advancing an Investigation lifecycle."""

from investigation_orchestrator import advance, models


def test_open_investigation_requests_enrichment() -> None:
    state = models.InvestigationState(
        investigation_id="investigation-42",
        status=models.InvestigationStatus.OPEN,
    )

    intent = advance.advance(
        state=state,
        ordered_events=(),
        context=models.AdvanceContext(),
    )

    assert intent == models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.ENRICHING,
        action=models.Action.ENRICH_INVESTIGATION,
        idempotency_key="investigation-42:enrich",
    )


def test_enriched_investigation_escalates_in_minimal_mode() -> None:
    state = models.InvestigationState(
        investigation_id="investigation-42",
        status=models.InvestigationStatus.ENRICHING,
    )
    events = (
        models.InvestigationEvent(
            event_type="ENRICHMENT_COMPLETED",
            idempotency_key="investigation-42:enrich",
        ),
    )

    intent = advance.advance(
        state=state,
        ordered_events=events,
        context=models.AdvanceContext(
            enrichment=models.EnrichmentResult(available=True),
        ),
    )

    assert intent == models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.ESCALATED,
        next_operating_mode=models.OperatingMode.MINIMAL,
        action=models.Action.ESCALATE,
        idempotency_key="investigation-42:escalate",
    )


def test_unavailable_enrichment_escalates_without_kg() -> None:
    state = models.InvestigationState(
        investigation_id="investigation-42",
        status=models.InvestigationStatus.ENRICHING,
    )
    events = (
        models.InvestigationEvent(
            event_type="ENRICHMENT_COMPLETED",
            idempotency_key="investigation-42:enrich",
        ),
    )

    intent = advance.advance(
        state=state,
        ordered_events=events,
        context=models.AdvanceContext(
            enrichment=models.EnrichmentResult(available=False),
        ),
    )

    assert intent == models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.ESCALATED,
        next_operating_mode=models.OperatingMode.DEGRADED_NO_KG,
        action=models.Action.ESCALATE,
        idempotency_key="investigation-42:escalate",
    )


def test_enriching_investigation_resumes_persisted_enrichment_intent() -> None:
    state = models.InvestigationState(
        investigation_id="investigation-42",
        status=models.InvestigationStatus.ENRICHING,
    )
    events = (
        models.InvestigationEvent(
            event_type="ENRICH_INVESTIGATION_INTENT",
            idempotency_key="investigation-42:enrich",
        ),
    )

    intent = advance.advance(
        state=state,
        ordered_events=events,
        context=models.AdvanceContext(),
    )

    assert intent == models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.ENRICHING,
        action=models.Action.ENRICH_INVESTIGATION,
        idempotency_key="investigation-42:enrich",
    )
