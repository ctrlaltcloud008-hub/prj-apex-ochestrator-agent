"""Cloud Task HTTP shell for Investigation orchestration."""

import datetime
import hashlib
import hmac
import os
import typing
import uuid

import fastapi
import pydantic

from investigation_orchestrator import (
    advance,
    gcp,
    memory,
    models,
    ports,
    remediation,
)


class InvestigationTask(pydantic.BaseModel):
    """Stable identity and priority supplied by the severity queue."""

    task_type: typing.Literal["investigate", "outcome_check"]
    investigation_id: str
    priority: str


_LOCAL_REPOSITORY = memory.InMemoryInvestigationRepository()
_LOCAL_KG_CLIENT = memory.InMemoryKgAgentClient()
_LOCAL_DIAGNOSIS_CLIENT = memory.InMemoryDiagnosisAgentClient()
_LOCAL_PUBLISHER = memory.InMemoryEventPublisher()
_LOCAL_SCHEDULER = memory.InMemoryTaskScheduler()
_LOCAL_REMEDIATOR = remediation.InMemoryRemediator()


def _is_local() -> bool:
    """Returns whether hermetic adapters should be used."""
    return os.environ.get("ENV", "local") == "local"


def _required_environment(name: str) -> str:
    """Returns a required production configuration value."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def get_repository() -> ports.InvestigationRepository:
    """Returns the configured Investigation repository."""
    if _is_local():
        return _LOCAL_REPOSITORY
    return gcp.SpannerInvestigationRepository(
        project_id=_required_environment("GCP_PROJECT_ID"),
        instance_id=_required_environment("SPANNER_INSTANCE_ID"),
        database_id=_required_environment("SPANNER_DATABASE_ID"),
    )


def get_kg_client() -> ports.KgAgentClient:
    """Returns the configured KG Agent client."""
    if _is_local():
        return _LOCAL_KG_CLIENT
    return gcp.KgAgentHttpClient(base_url=_required_environment("KG_AGENT_URL"))


def get_publisher() -> ports.EventPublisher:
    """Returns the configured lifecycle event publisher."""
    if _is_local():
        return _LOCAL_PUBLISHER
    return gcp.PubSubEventPublisher(
        project_id=_required_environment("GCP_PROJECT_ID"),
        topic_id=_required_environment("ORCHESTRATOR_TOPIC_ID"),
    )


def get_scheduler() -> ports.TaskScheduler:
    """Returns the configured continuation scheduler."""
    if _is_local():
        return _LOCAL_SCHEDULER
    return gcp.CloudTasksScheduler(
        project_id=_required_environment("GCP_PROJECT_ID"),
        location=_required_environment("GCP_LOCATION"),
        queue=_required_environment("ORCHESTRATOR_QUEUE"),
        orchestrator_url=_required_environment("ORCHESTRATOR_URL"),
        audience=_required_environment("ORCHESTRATOR_AUDIENCE"),
        service_account_email=_required_environment(
            "TASKS_SERVICE_ACCOUNT_EMAIL"
        ),
    )


def get_diagnosis_client() -> ports.DiagnosisAgentClient:
    """Returns the configured Diagnosis Agent client."""
    if _is_local():
        return _LOCAL_DIAGNOSIS_CLIENT
    return gcp.DiagnosisAgentHttpClient(
        base_url=_required_environment("DIAGNOSIS_AGENT_URL")
    )


def get_remediator() -> remediation.Remediator:
    """Returns the configured command-only Remediator client."""
    if _is_local():
        return _LOCAL_REMEDIATOR
    return gcp.RemediatorHttpClient(
        base_url=_required_environment("REMEDIATOR_URL")
    )


def _sign_command(command_id: str) -> str:
    """Signs a stable command identity with the configured shared secret."""
    key = (
        "local-test-key"
        if _is_local()
        else _required_environment("COMMAND_SIGNING_KEY")
    )
    return hmac.new(
        key.encode(), command_id.encode(), hashlib.sha256
    ).hexdigest()


app = fastapi.FastAPI()


@app.post("/v1/investigate")
async def investigate(
    task: InvestigationTask,
    repository: typing.Annotated[
        ports.InvestigationRepository, fastapi.Depends(get_repository)
    ],
    kg_client: typing.Annotated[
        ports.KgAgentClient, fastapi.Depends(get_kg_client)
    ],
    diagnosis_client: typing.Annotated[
        ports.DiagnosisAgentClient,
        fastapi.Depends(get_diagnosis_client),
    ],
    publisher: typing.Annotated[
        ports.EventPublisher, fastapi.Depends(get_publisher)
    ],
    scheduler: typing.Annotated[
        ports.TaskScheduler, fastapi.Depends(get_scheduler)
    ],
    remediator_client: typing.Annotated[
        remediation.Remediator, fastapi.Depends(get_remediator)
    ],
) -> dict[str, str]:
    """Advances one Investigation to its next durable waiting point."""
    now = datetime.datetime.now(datetime.UTC)
    lease = models.Lease(
        owner=str(uuid.uuid4()),
        expires_at=now + datetime.timedelta(seconds=30),
    )
    if not await repository.acquire_lease(task.investigation_id, lease, now):
        raise fastapi.HTTPException(status_code=409, detail="Lease unavailable")
    try:
        snapshot = await repository.load(task.investigation_id)
        if snapshot is None:
            raise fastapi.HTTPException(status_code=404, detail="Not found")
        if snapshot.state.status == models.InvestigationStatus.ESCALATED:
            return {"status": snapshot.state.status.value}

        action_intent = advance.advance(
            state=snapshot.state,
            ordered_events=snapshot.ordered_events,
            context=snapshot.context,
        )
        await repository.persist_intent(action_intent)
        if action_intent.action == models.Action.ENRICH_INVESTIGATION:
            request = models.EnrichmentRequest(
                investigation_id=task.investigation_id,
                affected_services=tuple(
                    dict.fromkeys(
                        alert.service_name for alert in snapshot.alerts
                    )
                ),
                alerts=snapshot.alerts,
            )
            result = await kg_client.enrich_investigation(request)
            await repository.persist_enrichment_result(
                investigation_id=task.investigation_id,
                idempotency_key=action_intent.idempotency_key,
                result=result,
            )
        elif action_intent.action == models.Action.DIAGNOSE:
            report = await advance.diagnose(
                snapshot,
                token_budget=action_intent.token_budget or 0,
                client=diagnosis_client,
            )
            await repository.persist_diagnosis_result(
                investigation_id=task.investigation_id,
                idempotency_key=action_intent.idempotency_key,
                result=report,
            )
        elif action_intent.action == models.Action.SCHEDULE_OUTCOME_CHECK:
            await scheduler.schedule(
                models.ScheduledTask(
                    investigation_id=task.investigation_id,
                    task_type="outcome_check",
                    priority=task.priority,
                    idempotency_key=action_intent.idempotency_key,
                    schedule_at=action_intent.schedule_at,
                )
            )
            return {"status": action_intent.next_status.value}
        elif action_intent.action == models.Action.DISPATCH_REMEDIATION:
            if (
                action_intent.remediation_action is None
                or action_intent.attempt_id is None
                or action_intent.command_id is None
            ):
                raise RuntimeError("Incomplete remediation dispatch intent")
            available = await remediator_client.dispatch(
                remediation.RemediationCommand(
                    command_id=action_intent.command_id,
                    attempt_id=action_intent.attempt_id,
                    investigation_id=task.investigation_id,
                    action=action_intent.remediation_action,
                    signature=_sign_command(action_intent.command_id),
                )
            )
            if available:
                return {"status": action_intent.next_status.value}
            escalation = models.Intent(
                investigation_id=task.investigation_id,
                next_status=models.InvestigationStatus.ESCALATED,
                action=models.Action.ESCALATE,
                idempotency_key=(
                    f"{task.investigation_id}:escalate:remediator"
                ),
            )
            await repository.persist_intent(escalation)
            await publisher.publish(
                models.OrchestratorEvent(
                    investigation_id=task.investigation_id,
                    event_type="INVESTIGATION_ESCALATED",
                    idempotency_key=escalation.idempotency_key,
                )
            )
            return {"status": escalation.next_status.value}

        snapshot = await repository.load(task.investigation_id)
        if snapshot is None:
            raise fastapi.HTTPException(status_code=404, detail="Not found")
        next_intent = advance.advance(
            state=snapshot.state,
            ordered_events=snapshot.ordered_events,
            context=snapshot.context,
        )
        if await repository.persist_intent(next_intent):
            event_type = f"INVESTIGATION_{next_intent.next_status.value}"
            await publisher.publish(
                models.OrchestratorEvent(
                    investigation_id=task.investigation_id,
                    event_type=event_type,
                    idempotency_key=next_intent.idempotency_key,
                )
            )
        return {"status": next_intent.next_status.value}
    finally:
        await repository.release_lease(task.investigation_id, lease.owner)
