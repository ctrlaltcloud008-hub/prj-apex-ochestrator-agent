"""Persist-before-dispatch remediation boundary."""

import dataclasses
import typing

from investigation_orchestrator import models


@dataclasses.dataclass(frozen=True)
class RemediationAttempt:
    """One durable application of a proposed resolution."""

    attempt_id: str
    investigation_id: str
    action: models.RemediationAction


@dataclasses.dataclass(frozen=True)
class RemediationCommand:
    """A signed idempotent command sent to the Remediator."""

    command_id: str
    attempt_id: str
    investigation_id: str
    action: models.RemediationAction
    signature: str


@dataclasses.dataclass(frozen=True)
class DispatchResult:
    """Observable result of attempting command dispatch."""

    dispatched: bool
    available: bool


class AttemptRecorder(typing.Protocol):
    """Durably records an attempt and command intent atomically."""

    async def record(
        self,
        attempt: RemediationAttempt,
        command: RemediationCommand,
    ) -> bool:
        """Returns whether the stable command was newly recorded."""
        ...


class Remediator(typing.Protocol):
    """Executes allowlisted commands without sharing operational IAM."""

    async def dispatch(self, command: RemediationCommand) -> bool:
        """Returns whether the Remediator capability was available."""
        ...


async def dispatch(
    intent: models.Intent,
    *,
    recorder: AttemptRecorder,
    remediator: Remediator,
    sign: typing.Callable[[str], str],
) -> DispatchResult:
    """Records and dispatches one remediation command idempotently."""
    if (
        intent.remediation_action is None
        or intent.attempt_id is None
        or intent.command_id is None
    ):
        raise ValueError("Dispatch intent is missing remediation details")
    attempt = RemediationAttempt(
        attempt_id=intent.attempt_id,
        investigation_id=intent.investigation_id,
        action=intent.remediation_action,
    )
    command = RemediationCommand(
        command_id=intent.command_id,
        attempt_id=intent.attempt_id,
        investigation_id=intent.investigation_id,
        action=intent.remediation_action,
        signature=sign(intent.command_id),
    )
    await recorder.record(attempt, command)
    available = await remediator.dispatch(command)
    return DispatchResult(dispatched=available, available=available)


class InMemoryAttemptRecorder:
    """Hermetic idempotent attempt recorder."""

    def __init__(self, operations: list[str] | None = None) -> None:
        self._operations = operations if operations is not None else []
        self.attempts: dict[str, RemediationAttempt] = {}
        self.commands: dict[str, RemediationCommand] = {}

    async def record(
        self,
        attempt: RemediationAttempt,
        command: RemediationCommand,
    ) -> bool:
        """Records each command identity once."""
        if command.command_id in self.commands:
            return False
        self._operations.append(f"persist:{command.command_id}")
        self.attempts[attempt.attempt_id] = attempt
        self.commands[command.command_id] = command
        return True


class InMemoryRemediator:
    """Hermetic Remediator boundary fake."""

    def __init__(
        self,
        operations: list[str] | None = None,
        *,
        available: bool = True,
    ) -> None:
        self._operations = operations if operations is not None else []
        self.available = available
        self.commands: list[RemediationCommand] = []
        self._command_ids: set[str] = set()

    async def dispatch(self, command: RemediationCommand) -> bool:
        """Records a command when the fake capability is available."""
        if not self.available:
            return False
        if command.command_id in self._command_ids:
            return True
        self._operations.append("dispatch")
        self._command_ids.add(command.command_id)
        self.commands.append(command)
        return True
