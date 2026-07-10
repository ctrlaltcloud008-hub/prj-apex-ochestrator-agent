"""Behavior tests for dependency resilience and operating modes."""

import asyncio

import pytest

from investigation_orchestrator import models, resilience


async def _time_out() -> None:
    """Waits long enough for the caller's explicit timeout to expire."""
    await asyncio.sleep(1)


async def _reject_request() -> None:
    """Simulates a dependency rejecting a non-retryable request."""
    raise ValueError("invalid command")


async def _lose_connection() -> None:
    """Simulates a transient transport failure."""
    raise ConnectionError("service unavailable")


class SuccessfulDependency:
    """Records whether an external operation was invoked."""

    def __init__(self) -> None:
        self.called = False

    async def call(self) -> str:
        """Returns a successful response and records the call."""
        self.called = True
        return "ok"


class FakeClock:
    """Provides deterministic monotonic time for circuit recovery."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        """Returns the current test time."""
        return self.now


def test_dependency_timeout_is_classified_as_retryable() -> None:
    """A slow dependency cannot hold an orchestration task open."""
    manager = resilience.ResilienceManager(
        failure_threshold=2,
        recovery_timeout=30,
    )

    with pytest.raises(resilience.ExternalCallError) as caught:
        asyncio.run(
            manager.call(
                resilience.Dependency.KG,
                _time_out,
                timeout=0.001,
            )
        )

    assert caught.value.failure == resilience.CallFailure(
        dependency=resilience.Dependency.KG,
        classification=resilience.FailureClassification.RETRYABLE,
        reason="timeout",
    )


def test_dependency_rejection_is_classified_as_terminal() -> None:
    """An invalid dependency request is not presented as retryable."""
    manager = resilience.ResilienceManager(
        failure_threshold=2,
        recovery_timeout=30,
    )

    with pytest.raises(resilience.ExternalCallError) as caught:
        asyncio.run(
            manager.call(
                resilience.Dependency.REMEDIATOR,
                _reject_request,
                timeout=0.1,
            )
        )

    assert caught.value.failure == resilience.CallFailure(
        dependency=resilience.Dependency.REMEDIATOR,
        classification=resilience.FailureClassification.TERMINAL,
        reason="ValueError",
    )
    assert (
        manager.circuit_state(resilience.Dependency.REMEDIATOR)
        == resilience.CircuitState.CLOSED
    )


def test_transport_error_is_classified_as_retryable() -> None:
    """A transient transport failure can be retried by the handler."""
    manager = resilience.ResilienceManager(
        failure_threshold=2,
        recovery_timeout=30,
    )

    with pytest.raises(resilience.ExternalCallError) as caught:
        asyncio.run(
            manager.call(
                resilience.Dependency.CACHE,
                _lose_connection,
                timeout=0.1,
            )
        )

    assert caught.value.failure.classification == (
        resilience.FailureClassification.RETRYABLE
    )


def test_observed_diagnosis_failures_change_mode_and_record_event() -> None:
    """The Diagnosis circuit changes mode after observed call failures."""
    manager = resilience.ResilienceManager(
        failure_threshold=2,
        recovery_timeout=30,
    )

    for _ in range(2):
        with pytest.raises(resilience.ExternalCallError):
            asyncio.run(
                manager.call(
                    resilience.Dependency.DIAGNOSIS,
                    _lose_connection,
                    timeout=0.1,
                )
            )

    assert manager.operating_mode == models.OperatingMode.DEGRADED_NO_LLM
    assert manager.mode_events == (
        resilience.ModeChangedEvent(
            previous=models.OperatingMode.FULL,
            current=models.OperatingMode.DEGRADED_NO_LLM,
            observed_dependency=resilience.Dependency.DIAGNOSIS,
        ),
    )


def test_no_llm_mode_allows_only_exact_proven_remediation() -> None:
    """Diagnosis loss cannot invent diagnoses or apply an unproven fix."""
    manager = resilience.ResilienceManager(
        failure_threshold=1,
        recovery_timeout=30,
    )
    with pytest.raises(resilience.ExternalCallError):
        asyncio.run(
            manager.call(
                resilience.Dependency.DIAGNOSIS,
                _lose_connection,
                timeout=0.1,
            )
        )

    assert not manager.execution_policy.allow_diagnosis
    assert not manager.remediation_allowed(exact_proven_independent=False)
    assert manager.remediation_allowed(exact_proven_independent=True)


def test_minimal_mode_preserves_evidence_and_only_escalates() -> None:
    """Loss of KG and Diagnosis disables autonomous workflow actions."""
    manager = resilience.ResilienceManager(
        failure_threshold=1,
        recovery_timeout=30,
    )
    for dependency in (
        resilience.Dependency.KG,
        resilience.Dependency.DIAGNOSIS,
    ):
        with pytest.raises(resilience.ExternalCallError):
            asyncio.run(
                manager.call(
                    dependency,
                    _lose_connection,
                    timeout=0.1,
                )
            )

    assert manager.operating_mode == models.OperatingMode.MINIMAL
    assert manager.execution_policy == resilience.ExecutionPolicy(
        preserve_evidence=True,
        escalate=True,
        allow_diagnosis=False,
        allow_remediation=False,
    )


def test_open_circuit_rejects_call_without_invoking_dependency() -> None:
    """A tripped circuit fails fast until its recovery window."""
    manager = resilience.ResilienceManager(
        failure_threshold=2,
        recovery_timeout=30,
    )
    for _ in range(2):
        with pytest.raises(resilience.ExternalCallError):
            asyncio.run(
                manager.call(
                    resilience.Dependency.KG,
                    _lose_connection,
                    timeout=0.1,
                )
            )
    dependency = SuccessfulDependency()

    with pytest.raises(resilience.ExternalCallError) as caught:
        asyncio.run(
            manager.call(
                resilience.Dependency.KG,
                dependency.call,
                timeout=0.1,
            )
        )

    assert not dependency.called
    assert caught.value.failure == resilience.CallFailure(
        dependency=resilience.Dependency.KG,
        classification=resilience.FailureClassification.RETRYABLE,
        reason="circuit_open",
    )


def test_successful_probe_resets_circuit_and_restores_mode() -> None:
    """A real successful call after the recovery window closes the circuit."""
    clock = FakeClock()
    manager = resilience.ResilienceManager(
        failure_threshold=1,
        recovery_timeout=30,
        clock=clock,
    )
    with pytest.raises(resilience.ExternalCallError):
        asyncio.run(
            manager.call(
                resilience.Dependency.KG,
                _lose_connection,
                timeout=0.1,
            )
        )
    clock.now = 30

    result = asyncio.run(
        manager.call(
            resilience.Dependency.KG,
            SuccessfulDependency().call,
            timeout=0.1,
        )
    )

    assert result == "ok"
    assert manager.operating_mode == models.OperatingMode.FULL
    assert manager.mode_events[-1] == resilience.ModeChangedEvent(
        previous=models.OperatingMode.DEGRADED_NO_KG,
        current=models.OperatingMode.FULL,
        observed_dependency=resilience.Dependency.KG,
    )
