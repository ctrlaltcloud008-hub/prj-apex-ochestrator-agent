"""Observed-call resilience for external orchestration dependencies."""

import asyncio
import dataclasses
import enum
import time
import typing

from investigation_orchestrator import models


class Dependency(enum.StrEnum):
    """An external dependency invoked by the Orchestrator."""

    KG = "KG"
    CACHE = "CACHE"
    DIAGNOSIS = "DIAGNOSIS"
    REMEDIATOR = "REMEDIATOR"
    SCHEDULER = "SCHEDULER"


class FailureClassification(enum.StrEnum):
    """Whether an external-call failure is safe to retry."""

    RETRYABLE = "RETRYABLE"
    TERMINAL = "TERMINAL"


class CircuitState(enum.StrEnum):
    """A dependency circuit's observable state."""

    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclasses.dataclass(frozen=True)
class CallFailure:
    """A classified external-call failure."""

    dependency: Dependency
    classification: FailureClassification
    reason: str


@dataclasses.dataclass(frozen=True)
class ModeChangedEvent:
    """Records one observed operating-mode transition."""

    previous: models.OperatingMode
    current: models.OperatingMode
    observed_dependency: Dependency
    event_type: str = "OPERATING_MODE_CHANGED"


@dataclasses.dataclass(frozen=True)
class ExecutionPolicy:
    """Actions permitted by the current operating mode."""

    preserve_evidence: bool
    escalate: bool
    allow_diagnosis: bool
    allow_remediation: bool


type Clock = typing.Callable[[], float]


class CircuitBreaker:
    """Trips a dependency circuit after consecutive retryable failures."""

    def __init__(
        self,
        failure_threshold: int,
        recovery_timeout: float,
        clock: Clock = time.monotonic,
    ) -> None:
        """Initializes a closed circuit with the supplied threshold."""
        self._failure_threshold = failure_threshold
        self._recovery_timeout = recovery_timeout
        self._clock = clock
        self._failure_count = 0
        self._state = CircuitState.CLOSED
        self._opened_at: float | None = None

    @property
    def state(self) -> CircuitState:
        """Returns the circuit's current state."""
        return self._state

    def record_failure(self) -> None:
        """Counts one retryable failure and trips at the threshold."""
        self._failure_count += 1
        if self._failure_count >= self._failure_threshold:
            self._state = CircuitState.OPEN
            self._opened_at = self._clock()

    def allow_call(self) -> bool:
        """Allows normal calls or one probe after the recovery timeout."""
        if self._state == CircuitState.CLOSED:
            return True
        if self._state == CircuitState.HALF_OPEN:
            return False
        if (
            self._opened_at is not None
            and self._clock() - self._opened_at >= self._recovery_timeout
        ):
            self._state = CircuitState.HALF_OPEN
            return True
        return False

    def record_success(self) -> None:
        """Closes the circuit after a successful dependency call."""
        self._failure_count = 0
        self._state = CircuitState.CLOSED
        self._opened_at = None


class ExternalCallError(Exception):
    """Exposes a stable failure classification to orchestration handlers."""

    def __init__(self, failure: CallFailure) -> None:
        """Initializes the error from a classified failure."""
        super().__init__(
            f"{failure.dependency.value} call failed: {failure.reason}"
        )
        self.failure = failure


type AsyncOperation[ResultT] = typing.Callable[[], typing.Awaitable[ResultT]]


class ResilienceManager:
    """Runs dependency calls with explicit resilience policy."""

    def __init__(
        self,
        *,
        failure_threshold: int,
        recovery_timeout: float,
        clock: Clock = time.monotonic,
    ) -> None:
        """Configures circuit thresholds for subsequent observed calls."""
        self._circuits = {
            dependency: CircuitBreaker(
                failure_threshold,
                recovery_timeout,
                clock,
            )
            for dependency in Dependency
        }
        self._operating_mode = models.OperatingMode.FULL
        self._mode_events: list[ModeChangedEvent] = []

    @property
    def operating_mode(self) -> models.OperatingMode:
        """Returns the mode derived from observed dependency calls."""
        return self._operating_mode

    @property
    def mode_events(self) -> tuple[ModeChangedEvent, ...]:
        """Returns mode changes in observation order."""
        return tuple(self._mode_events)

    def circuit_state(self, dependency: Dependency) -> CircuitState:
        """Returns the observed circuit state for one dependency."""
        return self._circuits[dependency].state

    @property
    def execution_policy(self) -> ExecutionPolicy:
        """Returns autonomous actions permitted in the current mode."""
        if self._operating_mode == models.OperatingMode.MINIMAL:
            return ExecutionPolicy(
                preserve_evidence=True,
                escalate=True,
                allow_diagnosis=False,
                allow_remediation=False,
            )
        if self._operating_mode == models.OperatingMode.DEGRADED_NO_LLM:
            return ExecutionPolicy(
                preserve_evidence=True,
                escalate=True,
                allow_diagnosis=False,
                allow_remediation=False,
            )
        return ExecutionPolicy(
            preserve_evidence=True,
            escalate=False,
            allow_diagnosis=True,
            allow_remediation=True,
        )

    def remediation_allowed(self, *, exact_proven_independent: bool) -> bool:
        """Returns whether the mode permits the proposed remediation."""
        if self._operating_mode == models.OperatingMode.DEGRADED_NO_LLM:
            return exact_proven_independent
        return self.execution_policy.allow_remediation

    async def call[ResultT](
        self,
        dependency: Dependency,
        operation: AsyncOperation[ResultT],
        *,
        timeout: float,
    ) -> ResultT:
        """Runs one external call within its required timeout."""
        circuit = self._circuits[dependency]
        if not circuit.allow_call():
            raise ExternalCallError(
                CallFailure(
                    dependency=dependency,
                    classification=FailureClassification.RETRYABLE,
                    reason="circuit_open",
                )
            )
        try:
            result = await asyncio.wait_for(operation(), timeout=timeout)
            circuit.record_success()
            self._refresh_operating_mode(dependency)
            return result
        except TimeoutError as error:
            self._record_retryable_failure(dependency)
            raise ExternalCallError(
                CallFailure(
                    dependency=dependency,
                    classification=FailureClassification.RETRYABLE,
                    reason="timeout",
                )
            ) from error
        except ConnectionError as error:
            self._record_retryable_failure(dependency)
            raise ExternalCallError(
                CallFailure(
                    dependency=dependency,
                    classification=FailureClassification.RETRYABLE,
                    reason=type(error).__name__,
                )
            ) from error
        except Exception as error:
            raise ExternalCallError(
                CallFailure(
                    dependency=dependency,
                    classification=FailureClassification.TERMINAL,
                    reason=type(error).__name__,
                )
            ) from error

    def _record_retryable_failure(self, dependency: Dependency) -> None:
        """Updates a circuit and derives any resulting mode transition."""
        self._circuits[dependency].record_failure()
        self._refresh_operating_mode(dependency)

    def _refresh_operating_mode(self, dependency: Dependency) -> None:
        """Derives and records mode after an observed circuit change."""
        diagnosis_open = (
            self._circuits[Dependency.DIAGNOSIS].state != CircuitState.CLOSED
        )
        kg_open = self._circuits[Dependency.KG].state != CircuitState.CLOSED
        if diagnosis_open and kg_open:
            next_mode = models.OperatingMode.MINIMAL
        elif diagnosis_open:
            next_mode = models.OperatingMode.DEGRADED_NO_LLM
        elif kg_open:
            next_mode = models.OperatingMode.DEGRADED_NO_KG
        else:
            next_mode = models.OperatingMode.FULL
        if next_mode == self._operating_mode:
            return
        self._mode_events.append(
            ModeChangedEvent(
                previous=self._operating_mode,
                current=next_mode,
                observed_dependency=dependency,
            )
        )
        self._operating_mode = next_mode
