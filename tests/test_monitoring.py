"""Behavior tests for remediation outcome monitoring."""

import datetime

from fastapi import testclient

from investigation_orchestrator import __main__ as main_module
from investigation_orchestrator import advance, memory, models


def test_monitoring_schedules_a_two_minute_continuation() -> None:
    """Waiting for recovery never holds an HTTP request open."""
    now = datetime.datetime(2026, 7, 4, 10, 0, tzinfo=datetime.UTC)

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.MONITORING_OUTCOME,
            remediation_attempts=1,
        ),
        ordered_events=(),
        context=models.AdvanceContext(
            outcome=models.OutcomeObservation(
                observed_at=now,
                deadline=now + datetime.timedelta(minutes=20),
                incidents_closed=False,
                recovery_signal_healthy_since=None,
            )
        ),
    )

    assert intent.next_status == models.InvestigationStatus.MONITORING_OUTCOME
    assert intent.action == models.Action.SCHEDULE_OUTCOME_CHECK
    assert intent.schedule_at == now + datetime.timedelta(minutes=2)


def test_stable_recovery_resolves_the_investigation() -> None:
    """Both incident closure and a full stabilization window are required."""
    now = datetime.datetime(2026, 7, 4, 10, 20, tzinfo=datetime.UTC)

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.MONITORING_OUTCOME,
            remediation_attempts=1,
        ),
        ordered_events=(),
        context=models.AdvanceContext(
            outcome=models.OutcomeObservation(
                observed_at=now,
                deadline=now + datetime.timedelta(minutes=5),
                incidents_closed=True,
                recovery_signal_healthy_since=(
                    now - datetime.timedelta(minutes=15)
                ),
            )
        ),
    )

    assert intent.next_status == models.InvestigationStatus.RESOLVED
    assert intent.action == models.Action.RECORD_ATTEMPT_SUCCESS
    assert intent.attempt_id == "investigation-42:attempt:1"


def test_expired_recovery_deadline_records_failure_before_retry() -> None:
    """An unsuccessful applied action becomes negative diagnosis context."""
    now = datetime.datetime(2026, 7, 4, 10, 20, tzinfo=datetime.UTC)

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.MONITORING_OUTCOME,
            remediation_attempts=1,
        ),
        ordered_events=(),
        context=models.AdvanceContext(
            outcome=models.OutcomeObservation(
                observed_at=now,
                deadline=now,
                incidents_closed=False,
                recovery_signal_healthy_since=None,
            )
        ),
    )

    assert intent.next_status == models.InvestigationStatus.FIX_FAILED
    assert intent.action == models.Action.RECORD_ATTEMPT_FAILURE
    assert intent.attempt_id == "investigation-42:attempt:1"
    assert intent.negative_context == (
        "remediation attempt 1 did not recover before its deadline",
    )


def test_third_failed_attempt_escalates_instead_of_looping() -> None:
    """The remediation-attempt limit ends autonomous recovery safely."""
    now = datetime.datetime(2026, 7, 4, 10, 20, tzinfo=datetime.UTC)

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.MONITORING_OUTCOME,
            remediation_attempts=3,
        ),
        ordered_events=(),
        context=models.AdvanceContext(
            outcome=models.OutcomeObservation(
                observed_at=now,
                deadline=now,
                incidents_closed=False,
                recovery_signal_healthy_since=None,
            )
        ),
    )

    assert intent.next_status == models.InvestigationStatus.ESCALATED
    assert intent.next_status != getattr(
        models.InvestigationStatus, "FAILED", object()
    )
    assert intent.action == models.Action.RECORD_ATTEMPT_FAILURE


def test_failed_fix_reenters_diagnosis_with_negative_context() -> None:
    """A subsequent diagnosis is told which applied fix failed."""
    failure = "restart_service did not restore checkout"

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.FIX_FAILED,
            remediation_attempts=1,
        ),
        ordered_events=(),
        context=models.AdvanceContext(negative_context=(failure,)),
    )

    assert intent.next_status == models.InvestigationStatus.INVESTIGATING
    assert intent.action == models.Action.INVESTIGATE
    assert intent.negative_context == (failure,)


def test_outcome_check_handler_schedules_the_next_check() -> None:
    """The task handler exits after enqueueing a durable continuation."""
    now = datetime.datetime.now(datetime.UTC)
    repository = memory.InMemoryInvestigationRepository()
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.MONITORING_OUTCOME,
            remediation_attempts=1,
        ),
        alerts=[],
        context=models.AdvanceContext(
            outcome=models.OutcomeObservation(
                observed_at=now,
                deadline=now + datetime.timedelta(minutes=20),
                incidents_closed=False,
                recovery_signal_healthy_since=None,
            )
        ),
    )
    scheduler = memory.InMemoryTaskScheduler()
    main_module.app.dependency_overrides[main_module.get_repository] = lambda: (
        repository
    )
    main_module.app.dependency_overrides[main_module.get_scheduler] = lambda: (
        scheduler
    )
    client = testclient.TestClient(main_module.app)

    response = client.post(
        "/v1/investigate",
        json={
            "task_type": "outcome_check",
            "investigation_id": "investigation-42",
            "priority": "critical",
        },
    )

    main_module.app.dependency_overrides.clear()
    assert response.status_code == 200
    scheduled = next(iter(scheduler.tasks.values()))
    assert scheduled.task_type == "outcome_check"
    assert scheduled.schedule_at == now + datetime.timedelta(minutes=2)
