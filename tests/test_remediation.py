"""Behavior tests for remediation dispatch decisions."""

import asyncio

from fastapi import testclient

from investigation_orchestrator import __main__ as main_module
from investigation_orchestrator import advance, memory, models, remediation


def test_remediating_creates_stable_dispatch_identity() -> None:
    """A safe supported action becomes one durable remediation attempt."""
    action = models.RemediationAction(
        action_type="restart_service",
        parameters={"service": "checkout"},
        intrinsically_safe=True,
        supported=True,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.REMEDIATING,
            remediation_attempts=0,
        ),
        ordered_events=(),
        context=models.AdvanceContext(remediation_action=action),
    )

    assert intent.next_status == models.InvestigationStatus.MONITORING_OUTCOME
    assert intent.action == models.Action.DISPATCH_REMEDIATION
    assert intent.attempt_id == "investigation-42:attempt:1"
    assert intent.command_id == "investigation-42:command:1"
    assert intent.remediation_action == action


def test_unsafe_or_unsupported_remediation_escalates() -> None:
    """Dispatch repeats the action gates as defense in depth."""
    action = models.RemediationAction(
        action_type="shell_command",
        parameters={"command": "arbitrary"},
        intrinsically_safe=False,
        supported=False,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.REMEDIATING,
        ),
        ordered_events=(),
        context=models.AdvanceContext(remediation_action=action),
    )

    assert intent.next_status == models.InvestigationStatus.ESCALATED
    assert intent.action == models.Action.ESCALATE
    assert intent.command_id is None


def test_cached_resolution_enters_the_same_remediation_path() -> None:
    """Cache and diagnosis converge before command dispatch."""
    action = models.RemediationAction(
        action_type="restart_service",
        parameters={"service": "checkout"},
        intrinsically_safe=True,
        supported=True,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.APPLYING_CACHED_RESOLUTION,
        ),
        ordered_events=(),
        context=models.AdvanceContext(remediation_action=action),
    )

    assert intent.next_status == models.InvestigationStatus.REMEDIATING
    assert intent.action == models.Action.PREPARE_REMEDIATION
    assert intent.remediation_action == action


def test_attempt_and_command_intent_are_durable_before_dispatch() -> None:
    """The external command cannot precede its durable records."""
    operations: list[str] = []
    recorder = remediation.InMemoryAttemptRecorder(operations)
    remediator = remediation.InMemoryRemediator(operations)
    intent = models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.MONITORING_OUTCOME,
        action=models.Action.DISPATCH_REMEDIATION,
        idempotency_key="investigation-42:dispatch:1",
        remediation_action=models.RemediationAction(
            action_type="restart_service",
            parameters={"service": "checkout"},
            intrinsically_safe=True,
            supported=True,
        ),
        attempt_id="investigation-42:attempt:1",
        command_id="investigation-42:command:1",
    )

    result = asyncio.run(
        remediation.dispatch(
            intent,
            recorder=recorder,
            remediator=remediator,
            sign=lambda command_id: f"signed:{command_id}",
        )
    )

    assert result.dispatched is True
    assert operations == ["persist:investigation-42:command:1", "dispatch"]
    assert remediator.commands[0].signature == (
        "signed:investigation-42:command:1"
    )


def test_redelivered_remediation_reuses_command_without_double_apply() -> None:
    """A stable command identity makes task redelivery harmless."""
    recorder = remediation.InMemoryAttemptRecorder()
    remediator = remediation.InMemoryRemediator()
    intent = models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.MONITORING_OUTCOME,
        action=models.Action.DISPATCH_REMEDIATION,
        idempotency_key="investigation-42:dispatch:1",
        remediation_action=models.RemediationAction(
            action_type="restart_service",
            parameters={"service": "checkout"},
            intrinsically_safe=True,
            supported=True,
        ),
        attempt_id="investigation-42:attempt:1",
        command_id="investigation-42:command:1",
    )

    first = asyncio.run(
        remediation.dispatch(
            intent,
            recorder=recorder,
            remediator=remediator,
            sign=lambda command_id: f"signed:{command_id}",
        )
    )
    redelivery = asyncio.run(
        remediation.dispatch(
            intent,
            recorder=recorder,
            remediator=remediator,
            sign=lambda command_id: f"signed:{command_id}",
        )
    )

    assert first.dispatched is True
    assert redelivery.dispatched is True
    assert len(remediator.commands) == 1


def test_unavailable_remediator_routes_to_escalation() -> None:
    """An unavailable execution capability never holds an action open."""
    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.REMEDIATING,
        ),
        ordered_events=(),
        context=models.AdvanceContext(
            remediation_action=models.RemediationAction(
                action_type="restart_service",
                parameters={"service": "checkout"},
                intrinsically_safe=True,
                supported=True,
            ),
            remediator_available=False,
        ),
    )

    assert intent.next_status == models.InvestigationStatus.ESCALATED
    assert intent.action == models.Action.ESCALATE


def test_resume_dispatches_a_command_whose_intent_was_already_durable() -> None:
    """A crash after persistence cannot strand an unapplied command."""
    recorder = remediation.InMemoryAttemptRecorder()
    remediator = remediation.InMemoryRemediator()
    intent = models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.MONITORING_OUTCOME,
        action=models.Action.DISPATCH_REMEDIATION,
        idempotency_key="investigation-42:dispatch:1",
        remediation_action=models.RemediationAction(
            action_type="restart_service",
            parameters={"service": "checkout"},
            intrinsically_safe=True,
            supported=True,
        ),
        attempt_id="investigation-42:attempt:1",
        command_id="investigation-42:command:1",
    )
    attempt = remediation.RemediationAttempt(
        attempt_id="investigation-42:attempt:1",
        investigation_id="investigation-42",
        action=intent.remediation_action,
    )
    command = remediation.RemediationCommand(
        command_id="investigation-42:command:1",
        attempt_id=attempt.attempt_id,
        investigation_id="investigation-42",
        action=attempt.action,
        signature="signed:investigation-42:command:1",
    )
    asyncio.run(recorder.record(attempt, command))

    result = asyncio.run(
        remediation.dispatch(
            intent,
            recorder=recorder,
            remediator=remediator,
            sign=lambda command_id: f"signed:{command_id}",
        )
    )

    assert result.dispatched is True
    assert len(remediator.commands) == 1


def test_handler_dispatches_a_signed_command_and_starts_monitoring() -> None:
    """The HTTP shell executes a durable remediation intent."""
    action = models.RemediationAction(
        action_type="restart_service",
        parameters={"service": "checkout"},
        intrinsically_safe=True,
        supported=True,
    )
    repository = memory.InMemoryInvestigationRepository()
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.REMEDIATING,
        ),
        alerts=[],
        context=models.AdvanceContext(remediation_action=action),
    )
    remediator = remediation.InMemoryRemediator()
    main_module.app.dependency_overrides[main_module.get_repository] = lambda: (
        repository
    )
    main_module.app.dependency_overrides[main_module.get_remediator] = lambda: (
        remediator
    )
    client = testclient.TestClient(main_module.app)

    response = client.post(
        "/v1/investigate",
        json={
            "task_type": "investigate",
            "investigation_id": "investigation-42",
            "priority": "critical",
        },
    )

    main_module.app.dependency_overrides.clear()
    assert response.status_code == 200
    assert response.json() == {"status": "MONITORING_OUTCOME"}
    assert len(remediator.commands) == 1
    assert remediator.commands[0].signature
