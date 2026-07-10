"""Contract tests for production GCP adapters using fake SDK clients."""

import asyncio
import datetime
import json

import pytest
from google.api_core import exceptions as google_exceptions

from investigation_orchestrator import models, remediation
from investigation_orchestrator.gcp import (
    CloudTasksScheduler,
    DiagnosisAgentHttpClient,
    KgAgentHttpClient,
    PendingOutboxEvent,
    PubSubEventPublisher,
    RemediatorHttpClient,
    ResolutionCacheHttpClient,
    SpannerInvestigationRepository,
    SpannerOutboxRelay,
)


class FakeSpannerTransaction:
    """Captures transactional statements."""

    def __init__(self, update_counts: list[int] | None = None) -> None:
        self._update_counts = iter(update_counts or [])
        self.inserts: list[dict[str, object]] = []
        self.updates: list[dict[str, object]] = []

    def insert(
        self,
        table: str,
        columns: tuple[str, ...],
        values: list[tuple],
    ) -> None:
        self.inserts.append(
            {"table": table, "columns": columns, "values": values}
        )

    def execute_update(
        self,
        sql: str,
        params: dict[str, object],
        param_types: dict[str, object],
    ) -> int:
        self.updates.append(
            {"sql": sql, "params": params, "param_types": param_types}
        )
        return next(self._update_counts)


class FakeSpannerDatabase:
    """Runs transactions synchronously like the Spanner client."""

    def __init__(self, transaction: FakeSpannerTransaction) -> None:
        self.transaction = transaction

    def run_in_transaction(self, callback):
        return callback(self.transaction)


class FakeSpannerSnapshot:
    """Returns one configured result per repository read."""

    def __init__(self, results: list[list[tuple]]) -> None:
        self._results = iter(results)
        self.queries: list[tuple[str, dict[str, object]]] = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        del exc_type, exc_value, traceback

    def execute_sql(self, sql: str, *, params: dict, param_types: dict):
        del param_types
        self.queries.append((sql, params))
        return next(self._results)


class ReadableFakeSpannerDatabase(FakeSpannerDatabase):
    """Exposes a snapshot in addition to write transactions."""

    def __init__(self, snapshot: FakeSpannerSnapshot) -> None:
        super().__init__(FakeSpannerTransaction())
        self._snapshot = snapshot

    def snapshot(self, *, multi_use: bool = False) -> FakeSpannerSnapshot:
        del multi_use
        return self._snapshot


def test_spanner_lease_is_a_conditional_transaction() -> None:
    transaction = FakeSpannerTransaction(update_counts=[1])
    repository = SpannerInvestigationRepository.from_database(
        FakeSpannerDatabase(transaction)
    )
    now = datetime.datetime(2026, 7, 4, tzinfo=datetime.UTC)

    acquired = asyncio.run(
        repository.acquire_lease(
            "investigation-42",
            models.Lease(
                owner="worker-a",
                expires_at=now + datetime.timedelta(seconds=30),
            ),
            now,
        )
    )

    assert acquired is True
    assert len(transaction.updates) == 1
    update = transaction.updates[0]
    assert (
        "lease_expires_at IS NULL OR lease_expires_at <= @now" in update["sql"]
    )
    assert update["params"] == {
        "investigation_id": "investigation-42",
        "owner": "worker-a",
        "expires_at": now + datetime.timedelta(seconds=30),
        "now": now,
    }


def test_spanner_persists_transition_event_and_outbox_atomically() -> None:
    transaction = FakeSpannerTransaction(update_counts=[1])
    repository = SpannerInvestigationRepository.from_database(
        FakeSpannerDatabase(transaction)
    )
    intent = models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.ENRICHING,
        action=models.Action.ENRICH_INVESTIGATION,
        idempotency_key="investigation-42:enrich",
    )

    inserted = asyncio.run(repository.persist_intent(intent))

    assert inserted is True
    assert {item["table"] for item in transaction.inserts} == {
        "investigation_events",
        "orchestrator_outbox_events",
    }
    assert "status = @status" in transaction.updates[0]["sql"]


def test_spanner_diagnosis_intent_does_not_charge_allocated_budget() -> None:
    """Only tokens reported as consumed count against the budget."""
    transaction = FakeSpannerTransaction(update_counts=[1])
    repository = SpannerInvestigationRepository.from_database(
        FakeSpannerDatabase(transaction)
    )
    intent = models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.DIAGNOSED,
        action=models.Action.DIAGNOSE,
        idempotency_key="investigation-42:diagnose:1",
        token_budget=50_000,
    )

    assert asyncio.run(repository.persist_intent(intent)) is True

    update = transaction.updates[0]
    assert "token_budget_used" not in update["sql"]
    assert "token_budget" not in update["params"]


def test_spanner_persists_remediation_attempt_with_transition() -> None:
    transaction = FakeSpannerTransaction(update_counts=[1])
    repository = SpannerInvestigationRepository.from_database(
        FakeSpannerDatabase(transaction)
    )
    action = models.RemediationAction(
        action_type="rollback",
        parameters={"service": "checkout"},
        intrinsically_safe=True,
        supported=True,
    )
    intent = models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.MONITORING_OUTCOME,
        action=models.Action.DISPATCH_REMEDIATION,
        idempotency_key="investigation-42:attempt:1",
        remediation_action=action,
        attempt_id="attempt-1",
        command_id="command-1",
    )

    assert asyncio.run(repository.persist_intent(intent)) is True

    attempt = next(
        item
        for item in transaction.inserts
        if item["table"] == "remediation_attempts"
    )
    assert attempt["values"][0][0:2] == (
        "attempt-1",
        "investigation-42",
    )
    command_ids_index = attempt["columns"].index("command_ids")
    assert attempt["values"][0][command_ids_index] == ["command-1"]


def test_spanner_persists_attempt_outcome_with_transition() -> None:
    """Measured attempt feedback is atomic with its lifecycle transition."""
    transaction = FakeSpannerTransaction(update_counts=[1, 1])
    repository = SpannerInvestigationRepository.from_database(
        FakeSpannerDatabase(transaction)
    )
    intent = models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.RESOLVED,
        action=models.Action.RECORD_ATTEMPT_SUCCESS,
        idempotency_key="investigation-42:attempt:1:success",
        attempt_id="investigation-42:attempt:1",
    )

    assert asyncio.run(repository.persist_intent(intent)) is True

    outcome_update = transaction.updates[1]
    assert "UPDATE remediation_attempts" in outcome_update["sql"]
    assert outcome_update["params"]["outcome"] == "SUCCESS"
    assert outcome_update["params"]["attempt_id"] == (
        "investigation-42:attempt:1"
    )


def test_spanner_loads_state_ordered_events_and_linked_alerts() -> None:
    snapshot = FakeSpannerSnapshot(
        [
            [("INVESTIGATING", "DEGRADED_NO_KG", 1200, 2, 1)],
            [("ENRICHMENT_COMPLETED", "event-1")],
            [
                (
                    "alert-1",
                    "checkout",
                    "errors",
                    "error-rate",
                    "500",
                    "cloud_run_revision",
                )
            ],
        ]
    )
    repository = SpannerInvestigationRepository.from_database(
        ReadableFakeSpannerDatabase(snapshot)
    )

    loaded = asyncio.run(repository.load("investigation-42"))

    assert loaded is not None
    assert loaded.state == models.InvestigationState(
        investigation_id="investigation-42",
        status=models.InvestigationStatus.INVESTIGATING,
        operating_mode=models.OperatingMode.DEGRADED_NO_KG,
        token_budget_used=1200,
        diagnosis_iterations=2,
        remediation_attempts=1,
    )
    assert loaded.ordered_events == (
        models.InvestigationEvent("ENRICHMENT_COMPLETED", "event-1"),
    )
    assert loaded.alerts[0].alert_record_id == "alert-1"
    assert loaded.context.enrichment == models.EnrichmentResult(available=True)
    assert "ORDER BY occurred_at" in snapshot.queries[1][0]


def test_spanner_persists_enrichment_result_idempotently() -> None:
    transaction = FakeSpannerTransaction(update_counts=[1])
    repository = SpannerInvestigationRepository.from_database(
        FakeSpannerDatabase(transaction)
    )

    asyncio.run(
        repository.persist_enrichment_result(
            "investigation-42",
            "investigation-42:enrich:complete",
            models.EnrichmentResult(available=False),
        )
    )

    assert len(transaction.updates) == 1
    update = transaction.updates[0]
    assert "ENRICHMENT_UNAVAILABLE" in update["params"].values()
    assert "NOT EXISTS" in update["sql"]


def test_spanner_persists_diagnosis_and_token_charge_atomically() -> None:
    transaction = FakeSpannerTransaction(update_counts=[1])
    repository = SpannerInvestigationRepository.from_database(
        FakeSpannerDatabase(transaction)
    )
    report = models.DiagnosisReport(
        available=True,
        confidence=0.92,
        action=models.RemediationAction(
            action_type="rollback",
            parameters={"service": "checkout"},
            intrinsically_safe=True,
            supported=True,
        ),
        token_budget_used=800,
    )

    asyncio.run(
        repository.persist_diagnosis_result(
            "investigation-42",
            "investigation-42:diagnosis:complete:1",
            report,
        )
    )

    update = transaction.updates[0]
    assert "diagnosis_report = @diagnosis_report" in update["sql"]
    assert "token_budget_used + @token_budget_used" in update["sql"]
    assert update["params"]["token_budget_used"] == 800
    event = next(
        item
        for item in transaction.inserts
        if item["table"] == "investigation_events"
    )
    assert "DIAGNOSIS_COMPLETED" in event["values"][0]


def test_spanner_closes_only_a_resolved_investigation_once() -> None:
    transaction = FakeSpannerTransaction(update_counts=[1])
    repository = SpannerInvestigationRepository.from_database(
        FakeSpannerDatabase(transaction)
    )

    asyncio.run(repository.close("investigation-42", "investigation-42:close"))

    update = transaction.updates[0]
    assert "status = 'RESOLVED'" in update["sql"]
    assert "status = 'CLOSED'" in update["sql"]
    assert "closed_at = PENDING_COMMIT_TIMESTAMP()" in update["sql"]
    assert "NOT EXISTS" in update["sql"]
    event = next(
        item
        for item in transaction.inserts
        if item["table"] == "investigation_events"
    )
    assert "INVESTIGATION_CLOSED" in event["values"][0]


class FakeCloudTasksClient:
    """Captures task creation calls and exposes path helpers."""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.requests: list[dict[str, object]] = []

    def queue_path(self, project: str, location: str, queue: str) -> str:
        return f"projects/{project}/locations/{location}/queues/{queue}"

    def task_path(
        self,
        project: str,
        location: str,
        queue: str,
        task: str,
    ) -> str:
        return f"{self.queue_path(project, location, queue)}/tasks/{task}"

    async def create_task(self, request: dict, timeout: float) -> None:
        self.requests.append(request)
        if self.error is not None:
            raise self.error


def test_cloud_task_name_is_deterministic_for_redelivery() -> None:
    fake = FakeCloudTasksClient()
    scheduler = CloudTasksScheduler.from_client(
        fake,
        project_id="project",
        location="asia-south1",
        queue="orchestrator",
        orchestrator_url="https://orchestrator.example/v1/investigate",
        audience="https://orchestrator.example",
        service_account_email="tasks@example.iam.gserviceaccount.com",
    )
    task = models.ScheduledTask(
        investigation_id="investigation-42",
        task_type="outcome_check",
        priority="P1",
        idempotency_key="investigation-42:outcome:1",
    )

    asyncio.run(scheduler.schedule(task))

    cloud_task = fake.requests[0]["task"]
    expected_name = "outcome-check-investigation-42-outcome-1"
    assert cloud_task["name"].endswith(f"/tasks/{expected_name}")
    assert json.loads(cloud_task["http_request"]["body"]) == {
        "task_type": "outcome_check",
        "investigation_id": "investigation-42",
        "priority": "P1",
        "idempotency_key": "investigation-42:outcome:1",
    }


def test_cloud_task_already_created_is_successful_redelivery() -> None:
    fake = FakeCloudTasksClient(error=google_exceptions.AlreadyExists("exists"))
    scheduler = CloudTasksScheduler.from_client(
        fake,
        project_id="project",
        location="asia-south1",
        queue="orchestrator",
        orchestrator_url="https://orchestrator.example/v1/investigate",
        audience="https://orchestrator.example",
        service_account_email="tasks@example.iam.gserviceaccount.com",
    )
    task = models.ScheduledTask(
        investigation_id="investigation-42",
        task_type="continue_investigation",
        priority="P1",
        idempotency_key="investigation-42:continue:1",
    )

    asyncio.run(scheduler.schedule(task))

    assert len(fake.requests) == 1


class FakePublishFuture:
    """Records the timeout used to await publication."""

    def __init__(self) -> None:
        self.timeout = None

    def result(self, timeout: float) -> None:
        self.timeout = timeout


class FakePublisherClient:
    """Captures Pub/Sub publications."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.future = FakePublishFuture()

    def publish(self, *args, **kwargs) -> FakePublishFuture:
        self.calls.append((args, kwargs))
        return self.future


def test_pubsub_publisher_emits_json_with_idempotency_attributes() -> None:
    fake = FakePublisherClient()
    publisher = PubSubEventPublisher.from_client(
        fake, topic_path="projects/project/topics/orchestrator-events"
    )
    event = models.OrchestratorEvent(
        investigation_id="investigation-42",
        event_type="INVESTIGATION_ESCALATED",
        idempotency_key="investigation-42:escalate",
    )

    asyncio.run(publisher.publish(event))

    args, attributes = fake.calls[0]
    assert args[0] == "projects/project/topics/orchestrator-events"
    assert json.loads(args[1]) == {
        "investigation_id": "investigation-42",
        "event_type": "INVESTIGATION_ESCALATED",
        "idempotency_key": "investigation-42:escalate",
    }
    assert attributes == {
        "event_type": "INVESTIGATION_ESCALATED",
        "idempotency_key": "investigation-42:escalate",
    }


def test_spanner_reads_pending_outbox_and_marks_one_published() -> None:
    snapshot = FakeSpannerSnapshot(
        [
            [
                (
                    "outbox-1",
                    "INVESTIGATION_ESCALATED",
                    json.dumps({"investigation_id": "investigation-42"}),
                    "investigation-42:escalate",
                )
            ]
        ]
    )
    database = ReadableFakeSpannerDatabase(snapshot)
    database.transaction = FakeSpannerTransaction(update_counts=[1])
    repository = SpannerInvestigationRepository.from_database(database)

    pending = asyncio.run(repository.load_pending_outbox(limit=25))
    asyncio.run(repository.mark_outbox_published("outbox-1"))

    assert pending[0].event == models.OrchestratorEvent(
        investigation_id="investigation-42",
        event_type="INVESTIGATION_ESCALATED",
        idempotency_key="investigation-42:escalate",
    )
    assert "published_at IS NULL" in snapshot.queries[0][0]
    assert snapshot.queries[0][1]["limit"] == 25
    update = database.transaction.updates[0]
    assert update["params"]["outbox_id"] == "outbox-1"
    assert "published_at IS NULL" in update["sql"]


class FakeOutboxRepository:
    """Records publication acknowledgement ordering."""

    def __init__(self, pending) -> None:
        self.pending = pending
        self.operations: list[str] = []

    async def load_pending_outbox(self, *, limit: int):
        del limit
        return self.pending

    async def mark_outbox_published(self, outbox_id: str) -> None:
        self.operations.append(f"mark:{outbox_id}")


class RelayPublisher:
    """Records relay publication and can simulate a failed future."""

    def __init__(self, repository: FakeOutboxRepository, *, fail=False) -> None:
        self._repository = repository
        self._fail = fail

    async def publish(self, event: models.OrchestratorEvent) -> None:
        self._repository.operations.append(f"publish:{event.idempotency_key}")
        if self._fail:
            raise TimeoutError


def test_outbox_relay_marks_only_after_successful_publication() -> None:
    event = models.OrchestratorEvent(
        investigation_id="investigation-42",
        event_type="INVESTIGATION_ESCALATED",
        idempotency_key="investigation-42:escalate",
    )
    repository = FakeOutboxRepository([PendingOutboxEvent("outbox-1", event)])
    relay = SpannerOutboxRelay(repository, RelayPublisher(repository))

    published = asyncio.run(relay.relay_pending())

    assert published == 1
    assert repository.operations == [
        "publish:investigation-42:escalate",
        "mark:outbox-1",
    ]


def test_outbox_relay_leaves_failed_publication_pending() -> None:
    event = models.OrchestratorEvent(
        investigation_id="investigation-42",
        event_type="INVESTIGATION_ESCALATED",
        idempotency_key="investigation-42:escalate",
    )
    repository = FakeOutboxRepository([PendingOutboxEvent("outbox-1", event)])
    relay = SpannerOutboxRelay(
        repository, RelayPublisher(repository, fail=True)
    )

    with pytest.raises(TimeoutError):
        asyncio.run(relay.relay_pending())

    assert repository.operations == ["publish:investigation-42:escalate"]


class FakeHttpTransport:
    """Captures JSON requests at the KG Agent boundary."""

    def __init__(self, response: dict[str, object]) -> None:
        self.response = response
        self.calls: list[tuple[str, dict[str, object]]] = []

    async def post_json(
        self, url: str, payload: dict[str, object]
    ) -> dict[str, object]:
        self.calls.append((url, payload))
        return self.response


def test_kg_client_calls_whole_investigation_enrichment_boundary() -> None:
    transport = FakeHttpTransport(
        {"investigation_id": "investigation-42", "available": True}
    )
    client = KgAgentHttpClient(
        base_url="https://kg-agent.example", transport=transport
    )
    request = models.EnrichmentRequest(
        investigation_id="investigation-42",
        affected_services=("checkout",),
        alerts=(
            models.AlertRecord(
                alert_record_id="alert-1",
                service_name="checkout",
                alert_name="errors",
                condition_name="error-rate",
                error_code="500",
                resource_type="cloud_run_revision",
            ),
        ),
    )

    result = asyncio.run(client.enrich_investigation(request))

    assert result == models.EnrichmentResult(available=True)
    url, payload = transport.calls[0]
    assert url == "https://kg-agent.example/v1/enrich"
    assert payload["task_type"] == "enrich_investigation"
    assert payload["alerts"][0]["alert_record_id"] == "alert-1"


def test_cache_client_returns_typed_exact_candidate() -> None:
    transport = FakeHttpTransport(
        {
            "resolution_id": "resolution-1",
            "failure_fingerprint": "checkout:500",
            "intrinsically_safe": True,
            "success_rate": 0.99,
            "applied_count": 12,
            "status": "ACTIVE",
            "scope": "INDEPENDENT",
        }
    )
    client = ResolutionCacheHttpClient(
        base_url="https://cache.example", transport=transport
    )

    candidate = asyncio.run(client.lookup_level_one("checkout:500"))

    assert candidate == models.ResolutionCandidate(
        resolution_id="resolution-1",
        failure_fingerprint="checkout:500",
        intrinsically_safe=True,
        success_rate=0.99,
        applied_count=12,
    )
    assert transport.calls == [
        (
            "https://cache.example/v1/resolutions/exact",
            {"failure_fingerprint": "checkout:500"},
        )
    ]


class UnavailableHttpTransport:
    """Represents an unreachable neighbouring service."""

    async def post_json(self, url: str, payload: dict[str, object]):
        del url, payload
        raise TimeoutError


def test_cache_client_returns_none_when_service_is_unavailable() -> None:
    client = ResolutionCacheHttpClient(
        base_url="https://cache.example", transport=UnavailableHttpTransport()
    )

    assert asyncio.run(client.lookup_level_one("checkout:500")) is None


def test_diagnosis_client_returns_typed_report() -> None:
    transport = FakeHttpTransport(
        {
            "available": True,
            "confidence": 0.92,
            "token_budget_used": 800,
            "action": {
                "action_type": "rollback",
                "parameters": {"service": "checkout"},
                "intrinsically_safe": True,
                "supported": True,
            },
        }
    )
    client = DiagnosisAgentHttpClient(
        base_url="https://diagnosis.example", transport=transport
    )
    request = models.DiagnosisRequest(
        investigation_id="investigation-42",
        alerts=(),
        enrichment=models.EnrichmentResult(available=True),
        cache_hints=(),
        negative_context=("rollback-v1 failed",),
        operating_mode=models.OperatingMode.FULL,
        token_budget=50000,
    )

    report = asyncio.run(client.diagnose(request))

    assert report.available is True
    assert report.confidence == 0.92
    assert report.action is not None
    assert report.action.action_type == "rollback"
    assert transport.calls[0][0] == "https://diagnosis.example/v1/diagnose"


def test_diagnosis_client_reports_unavailable_without_fabrication() -> None:
    client = DiagnosisAgentHttpClient(
        base_url="https://diagnosis.example",
        transport=UnavailableHttpTransport(),
    )
    request = models.DiagnosisRequest(
        investigation_id="investigation-42",
        alerts=(),
        enrichment=None,
        cache_hints=(),
        negative_context=(),
        operating_mode=models.OperatingMode.FULL,
        token_budget=50000,
    )

    report = asyncio.run(client.diagnose(request))

    assert report == models.DiagnosisReport(
        available=False, confidence=0.0, action=None
    )


def test_remediator_client_dispatches_signed_idempotent_command() -> None:
    transport = FakeHttpTransport({"status": "SUCCEEDED"})
    client = RemediatorHttpClient(
        base_url="https://remediator.example", transport=transport
    )
    command = remediation.RemediationCommand(
        command_id="command-1",
        attempt_id="attempt-1",
        investigation_id="investigation-42",
        action=models.RemediationAction(
            action_type="restart_deployment",
            parameters={"service": "checkout"},
            intrinsically_safe=True,
            supported=True,
        ),
        signature="signed-command-1",
    )

    assert asyncio.run(client.dispatch(command)) is True
    url, payload = transport.calls[0]
    # The Remediator's CommandRequest contract: /commands, flat action+target.
    assert url == "https://remediator.example/commands"
    assert payload["command_id"] == "command-1"
    assert payload["attempt_id"] == "attempt-1"
    assert payload["action"] == "restart_deployment"
    assert payload["target"] == "checkout"
    assert payload["params"] == {"service": "checkout"}
    assert payload["signature"] == "signed-command-1"


def test_remediator_client_treats_rejection_as_not_dispatched() -> None:
    transport = FakeHttpTransport({"status": "REJECTED"})
    client = RemediatorHttpClient(
        base_url="https://remediator.example", transport=transport
    )
    command = remediation.RemediationCommand(
        command_id="command-1",
        attempt_id="attempt-1",
        investigation_id="investigation-42",
        action=models.RemediationAction(
            action_type="restart_deployment",
            parameters={"target": "deploy/checkout"},
            intrinsically_safe=True,
            supported=True,
        ),
        signature="signed-command-1",
    )

    assert asyncio.run(client.dispatch(command)) is False


def test_remediator_client_reports_unavailable() -> None:
    client = RemediatorHttpClient(
        base_url="https://remediator.example",
        transport=UnavailableHttpTransport(),
    )
    command = remediation.RemediationCommand(
        command_id="command-1",
        attempt_id="attempt-1",
        investigation_id="investigation-42",
        action=models.RemediationAction("rollback", {}, True, True),
        signature="signature",
    )

    assert asyncio.run(client.dispatch(command)) is False


def test_transport_attaches_service_account_id_token() -> None:
    """With an audience, requests carry a Google-signed ID token."""
    from unittest import mock

    from investigation_orchestrator import gcp as gcp_module
    from investigation_orchestrator.gcp import JsonHttpTransport

    transport = JsonHttpTransport(
        audience="https://kg-agent.example",
        token_provider=lambda audience: f"token-for-{audience}",
    )
    captured: dict[str, object] = {}

    class _Response:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b"{}"

    def fake_urlopen(request, timeout=None):
        captured["headers"] = dict(request.headers)
        return _Response()

    with mock.patch.object(
        gcp_module.urllib.request, "urlopen", fake_urlopen
    ):
        asyncio.run(
            transport.post_json("https://kg-agent.example/v1/enrich", {})
        )

    assert captured["headers"]["Authorization"] == (
        "Bearer token-for-https://kg-agent.example"
    )


def test_transport_without_audience_sends_no_token() -> None:
    from unittest import mock

    from investigation_orchestrator import gcp as gcp_module
    from investigation_orchestrator.gcp import JsonHttpTransport

    transport = JsonHttpTransport()
    captured: dict[str, object] = {}

    class _Response:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b"{}"

    def fake_urlopen(request, timeout=None):
        captured["headers"] = dict(request.headers)
        return _Response()

    with mock.patch.object(
        gcp_module.urllib.request, "urlopen", fake_urlopen
    ):
        asyncio.run(transport.post_json("https://x.example/v1", {}))

    assert "Authorization" not in captured["headers"]


def test_clients_default_transport_targets_their_base_url() -> None:
    client = KgAgentHttpClient(base_url="https://kg-agent.example/")
    assert client._transport._audience == "https://kg-agent.example"
