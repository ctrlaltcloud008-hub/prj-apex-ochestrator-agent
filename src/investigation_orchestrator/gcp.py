"""Production adapters for Investigation orchestration boundaries."""

import asyncio
import dataclasses
import datetime
import json
import re
import urllib.error
import urllib.request
import uuid

from google.api_core import exceptions as google_exceptions
from google.cloud import pubsub_v1, spanner_v1, tasks_v2

from investigation_orchestrator import models, remediation

_REQUEST_TIMEOUT = 5.0
_EVENT_NAMESPACE = uuid.UUID("fa770e12-318c-491e-8a85-917ec7eefdcf")
_OUTBOX_NAMESPACE = uuid.UUID("be8fc396-76fe-47f8-aa93-c0b30be8ed77")


@dataclasses.dataclass(frozen=True)
class PendingOutboxEvent:
    """A durable event waiting for successful publication."""

    outbox_id: str
    event: models.OrchestratorEvent


class SpannerInvestigationRepository:
    """Owns Investigation leases and lifecycle writes in Spanner."""

    def __init__(
        self, *, project_id: str, instance_id: str, database_id: str
    ) -> None:
        client = spanner_v1.Client(project=project_id)
        self._database = client.instance(instance_id).database(database_id)

    @classmethod
    def from_database(cls, database):
        """Builds an adapter around an injected database for contract tests."""
        repository = object.__new__(cls)
        repository._database = database
        return repository

    async def acquire_lease(
        self,
        investigation_id: str,
        lease: models.Lease,
        now: datetime.datetime,
    ) -> bool:
        """Conditionally acquires an absent or expired lease."""

        def acquire(transaction) -> bool:
            count = transaction.execute_update(
                """
                UPDATE investigations
                SET lease_owner = @owner,
                    lease_expires_at = @expires_at
                WHERE investigation_id = @investigation_id
                  AND (lease_expires_at IS NULL OR lease_expires_at <= @now)
                """,
                params={
                    "investigation_id": investigation_id,
                    "owner": lease.owner,
                    "expires_at": lease.expires_at,
                    "now": now,
                },
                param_types={
                    "investigation_id": spanner_v1.param_types.STRING,
                    "owner": spanner_v1.param_types.STRING,
                    "expires_at": spanner_v1.param_types.TIMESTAMP,
                    "now": spanner_v1.param_types.TIMESTAMP,
                },
            )
            return count == 1

        return await asyncio.to_thread(
            self._database.run_in_transaction, acquire
        )

    async def release_lease(self, investigation_id: str, owner: str) -> None:
        """Releases a lease only when it remains owned by the caller."""

        def release(transaction) -> None:
            transaction.execute_update(
                """
                UPDATE investigations
                SET lease_owner = NULL, lease_expires_at = NULL
                WHERE investigation_id = @investigation_id
                  AND lease_owner = @owner
                """,
                params={
                    "investigation_id": investigation_id,
                    "owner": owner,
                },
                param_types={
                    "investigation_id": spanner_v1.param_types.STRING,
                    "owner": spanner_v1.param_types.STRING,
                },
            )

        await asyncio.to_thread(self._database.run_in_transaction, release)

    async def load(
        self, investigation_id: str
    ) -> models.InvestigationSnapshot | None:
        """Loads state, ordered events, and all linked Alert Records."""

        def read() -> models.InvestigationSnapshot | None:
            params = {"investigation_id": investigation_id}
            param_types = {"investigation_id": spanner_v1.param_types.STRING}
            # multi_use: load() issues three reads on one consistent snapshot;
            # a single-use snapshot raises on the second read on real Spanner.
            with self._database.snapshot(multi_use=True) as snapshot:
                state_rows = list(
                    snapshot.execute_sql(
                        """
                        SELECT i.status, i.operating_mode,
                               i.token_budget_used,
                               (SELECT COUNT(*)
                                FROM investigation_events e
                                WHERE e.investigation_id = i.investigation_id
                                  AND e.event_type = 'DIAGNOSE_INTENT'),
                               (SELECT COUNT(*)
                                FROM remediation_attempts a
                                WHERE a.investigation_id = i.investigation_id)
                        FROM investigations i
                        WHERE i.investigation_id = @investigation_id
                        """,
                        params=params,
                        param_types=param_types,
                    )
                )
                if not state_rows:
                    return None
                event_rows = list(
                    snapshot.execute_sql(
                        """
                        SELECT event_type, idempotency_key
                        FROM investigation_events
                        WHERE investigation_id = @investigation_id
                        ORDER BY occurred_at, event_id
                        """,
                        params=params,
                        param_types=param_types,
                    )
                )
                alert_rows = list(
                    snapshot.execute_sql(
                        """
                        SELECT alert_record_id, service_name, alert_name,
                               condition_name, error_code, resource_type
                        FROM alert_records
                        WHERE investigation_id = @investigation_id
                        ORDER BY alert_record_id
                        """,
                        params=params,
                        param_types=param_types,
                    )
                )
            (
                status,
                operating_mode,
                token_budget_used,
                diagnosis_iterations,
                remediation_attempts,
            ) = state_rows[0]
            enrichment = None
            enrichment_events = {
                event_type
                for event_type, _ in event_rows
                if event_type
                in {"ENRICHMENT_COMPLETED", "ENRICHMENT_UNAVAILABLE"}
            }
            if "ENRICHMENT_COMPLETED" in enrichment_events:
                enrichment = models.EnrichmentResult(available=True)
            elif "ENRICHMENT_UNAVAILABLE" in enrichment_events:
                enrichment = models.EnrichmentResult(available=False)
            return models.InvestigationSnapshot(
                state=models.InvestigationState(
                    investigation_id=investigation_id,
                    status=models.InvestigationStatus(status),
                    operating_mode=models.OperatingMode(
                        operating_mode or models.OperatingMode.FULL
                    ),
                    token_budget_used=token_budget_used,
                    diagnosis_iterations=diagnosis_iterations,
                    remediation_attempts=remediation_attempts,
                ),
                ordered_events=tuple(
                    models.InvestigationEvent(event_type, idempotency_key)
                    for event_type, idempotency_key in event_rows
                ),
                alerts=tuple(
                    models.AlertRecord(*alert_row) for alert_row in alert_rows
                ),
                context=models.AdvanceContext(enrichment=enrichment),
            )

        return await asyncio.to_thread(read)

    async def persist_enrichment_result(
        self,
        investigation_id: str,
        idempotency_key: str,
        result: models.EnrichmentResult,
    ) -> None:
        """Persists one typed enrichment completion event idempotently."""
        event_type = (
            "ENRICHMENT_COMPLETED"
            if result.available
            else "ENRICHMENT_UNAVAILABLE"
        )
        event_id = str(uuid.uuid5(_EVENT_NAMESPACE, idempotency_key))

        def persist(transaction) -> None:
            transaction.execute_update(
                """
                INSERT INTO investigation_events (
                    event_id, investigation_id, event_type, idempotency_key
                )
                SELECT @event_id, @investigation_id,
                       @event_type, @idempotency_key
                WHERE NOT EXISTS (
                    SELECT 1 FROM investigation_events
                    WHERE idempotency_key = @idempotency_key
                )
                """,
                params={
                    "event_id": event_id,
                    "investigation_id": investigation_id,
                    "event_type": event_type,
                    "idempotency_key": idempotency_key,
                },
                param_types={
                    "event_id": spanner_v1.param_types.STRING,
                    "investigation_id": spanner_v1.param_types.STRING,
                    "event_type": spanner_v1.param_types.STRING,
                    "idempotency_key": spanner_v1.param_types.STRING,
                },
            )

        await asyncio.to_thread(self._database.run_in_transaction, persist)

    async def persist_diagnosis_result(
        self,
        investigation_id: str,
        idempotency_key: str,
        report: models.DiagnosisReport,
    ) -> None:
        """Atomically persists one diagnosis, token charge, and event."""
        event_id = str(uuid.uuid5(_EVENT_NAMESPACE, idempotency_key))

        def persist(transaction) -> None:
            count = transaction.execute_update(
                """
                UPDATE investigations
                SET diagnosis_report = @diagnosis_report,
                    token_budget_used = token_budget_used + @token_budget_used
                WHERE investigation_id = @investigation_id
                  AND NOT EXISTS (
                    SELECT 1 FROM investigation_events
                    WHERE idempotency_key = @idempotency_key
                  )
                """,
                params={
                    "investigation_id": investigation_id,
                    "diagnosis_report": dataclass_to_dict(report),
                    "token_budget_used": report.token_budget_used,
                    "idempotency_key": idempotency_key,
                },
                param_types={
                    "investigation_id": spanner_v1.param_types.STRING,
                    "diagnosis_report": spanner_v1.param_types.JSON,
                    "token_budget_used": spanner_v1.param_types.INT64,
                    "idempotency_key": spanner_v1.param_types.STRING,
                },
            )
            if count != 1:
                return
            transaction.insert(
                "investigation_events",
                (
                    "event_id",
                    "investigation_id",
                    "event_type",
                    "idempotency_key",
                    "occurred_at",
                ),
                [
                    (
                        event_id,
                        investigation_id,
                        "DIAGNOSIS_COMPLETED",
                        idempotency_key,
                        datetime.datetime.now(datetime.UTC),
                    )
                ],
            )

        await asyncio.to_thread(self._database.run_in_transaction, persist)

    async def close(self, investigation_id: str, idempotency_key: str) -> None:
        """Idempotently closes a resolved Investigation with an event."""
        event_id = str(uuid.uuid5(_EVENT_NAMESPACE, idempotency_key))

        def close_resolved(transaction) -> None:
            count = transaction.execute_update(
                """
                UPDATE investigations
                SET status = 'CLOSED',
                    closed_at = PENDING_COMMIT_TIMESTAMP()
                WHERE investigation_id = @investigation_id
                  AND status = 'RESOLVED'
                  AND NOT EXISTS (
                    SELECT 1 FROM investigation_events
                    WHERE idempotency_key = @idempotency_key
                  )
                """,
                params={
                    "investigation_id": investigation_id,
                    "idempotency_key": idempotency_key,
                },
                param_types={
                    "investigation_id": spanner_v1.param_types.STRING,
                    "idempotency_key": spanner_v1.param_types.STRING,
                },
            )
            if count != 1:
                return
            transaction.insert(
                "investigation_events",
                (
                    "event_id",
                    "investigation_id",
                    "event_type",
                    "idempotency_key",
                    "occurred_at",
                ),
                [
                    (
                        event_id,
                        investigation_id,
                        "INVESTIGATION_CLOSED",
                        idempotency_key,
                        datetime.datetime.now(datetime.UTC),
                    )
                ],
            )

        await asyncio.to_thread(
            self._database.run_in_transaction, close_resolved
        )

    async def load_pending_outbox(
        self, *, limit: int = 100
    ) -> tuple[PendingOutboxEvent, ...]:
        """Loads unpublished outbox rows in deterministic creation order."""

        def read() -> tuple[PendingOutboxEvent, ...]:
            with self._database.snapshot() as snapshot:
                rows = list(
                    snapshot.execute_sql(
                        """
                        SELECT outbox_id, event_type, payload, idempotency_key
                        FROM orchestrator_outbox_events
                        WHERE published_at IS NULL
                        ORDER BY created_at, outbox_id
                        LIMIT @limit
                        """,
                        params={"limit": limit},
                        param_types={"limit": spanner_v1.param_types.INT64},
                    )
                )
            pending = []
            for outbox_id, event_type, payload, idempotency_key in rows:
                payload_object = (
                    json.loads(payload) if isinstance(payload, str) else payload
                )
                pending.append(
                    PendingOutboxEvent(
                        outbox_id=outbox_id,
                        event=models.OrchestratorEvent(
                            investigation_id=str(
                                payload_object["investigation_id"]
                            ),
                            event_type=event_type,
                            idempotency_key=idempotency_key,
                        ),
                    )
                )
            return tuple(pending)

        return await asyncio.to_thread(read)

    async def mark_outbox_published(self, outbox_id: str) -> None:
        """Marks an outbox row only after its publication succeeds."""

        def mark(transaction) -> None:
            transaction.execute_update(
                """
                UPDATE orchestrator_outbox_events
                SET published_at = PENDING_COMMIT_TIMESTAMP()
                WHERE outbox_id = @outbox_id
                  AND published_at IS NULL
                """,
                params={"outbox_id": outbox_id},
                param_types={"outbox_id": spanner_v1.param_types.STRING},
            )

        await asyncio.to_thread(self._database.run_in_transaction, mark)

    async def persist_intent(self, intent: models.Intent) -> bool:
        """Records a transition, event, and publishable outbox atomically."""
        event_id = str(uuid.uuid5(_EVENT_NAMESPACE, intent.idempotency_key))
        outbox_id = str(uuid.uuid5(_OUTBOX_NAMESPACE, intent.idempotency_key))

        def persist(transaction) -> bool:
            count = transaction.execute_update(
                """
                UPDATE investigations
                SET status = @status,
                    operating_mode = COALESCE(
                        @operating_mode, operating_mode
                    ),
                    resolution_id = COALESCE(
                        @resolution_id, resolution_id
                    )
                WHERE investigation_id = @investigation_id
                  AND NOT EXISTS (
                    SELECT 1 FROM investigation_events
                    WHERE idempotency_key = @idempotency_key
                  )
                """,
                params={
                    "investigation_id": intent.investigation_id,
                    "status": intent.next_status.value,
                    "operating_mode": (
                        intent.next_operating_mode.value
                        if intent.next_operating_mode is not None
                        else None
                    ),
                    "resolution_id": intent.resolution_id,
                    "idempotency_key": intent.idempotency_key,
                },
                param_types={
                    "investigation_id": spanner_v1.param_types.STRING,
                    "status": spanner_v1.param_types.STRING,
                    "operating_mode": spanner_v1.param_types.STRING,
                    "resolution_id": spanner_v1.param_types.STRING,
                    "idempotency_key": spanner_v1.param_types.STRING,
                },
            )
            if count != 1:
                return False
            if intent.action == models.Action.DISPATCH_REMEDIATION:
                if (
                    intent.attempt_id is None
                    or intent.command_id is None
                    or intent.remediation_action is None
                ):
                    raise ValueError(
                        "attempt intent requires command and remediation action"
                    )
                transaction.insert(
                    "remediation_attempts",
                    (
                        "attempt_id",
                        "investigation_id",
                        "resolution_id",
                        "source",
                        "recommendation",
                        "command_ids",
                        "applied_at",
                    ),
                    [
                        (
                            intent.attempt_id,
                            intent.investigation_id,
                            intent.resolution_id,
                            "CACHE" if intent.resolution_id else "DIAGNOSIS",
                            json.dumps(
                                dataclass_to_dict(intent.remediation_action),
                                separators=(",", ":"),
                            ),
                            [intent.command_id],
                            spanner_v1.COMMIT_TIMESTAMP,
                        )
                    ],
                )
            elif intent.action in {
                models.Action.RECORD_ATTEMPT_SUCCESS,
                models.Action.RECORD_ATTEMPT_FAILURE,
            }:
                if intent.attempt_id is None:
                    raise ValueError("attempt outcome requires an attempt id")
                outcome = (
                    "SUCCESS"
                    if intent.action == models.Action.RECORD_ATTEMPT_SUCCESS
                    else "FAILURE"
                )
                transaction.execute_update(
                    """
                    UPDATE remediation_attempts
                    SET outcome = @outcome,
                        evaluated_at = PENDING_COMMIT_TIMESTAMP()
                    WHERE attempt_id = @attempt_id
                      AND outcome IS NULL
                    """,
                    params={
                        "attempt_id": intent.attempt_id,
                        "outcome": outcome,
                    },
                    param_types={
                        "attempt_id": spanner_v1.param_types.STRING,
                        "outcome": spanner_v1.param_types.STRING,
                    },
                )
            payload = json.dumps(
                {
                    "investigation_id": intent.investigation_id,
                    "event_type": f"{intent.action.value}_INTENT",
                    "idempotency_key": intent.idempotency_key,
                },
                separators=(",", ":"),
            )
            transaction.insert(
                "investigation_events",
                (
                    "event_id",
                    "investigation_id",
                    "event_type",
                    "idempotency_key",
                    "occurred_at",
                ),
                [
                    (
                        event_id,
                        intent.investigation_id,
                        f"{intent.action.value}_INTENT",
                        intent.idempotency_key,
                        datetime.datetime.now(datetime.UTC),
                    )
                ],
            )
            transaction.insert(
                "orchestrator_outbox_events",
                (
                    "outbox_id",
                    "event_type",
                    "payload",
                    "idempotency_key",
                    "created_at",
                ),
                [
                    (
                        outbox_id,
                        f"{intent.action.value}_INTENT",
                        payload,
                        intent.idempotency_key,
                        spanner_v1.COMMIT_TIMESTAMP,
                    )
                ],
            )
            return True

        return await asyncio.to_thread(
            self._database.run_in_transaction, persist
        )


class CloudTasksScheduler:
    """Schedules durable HTTP continuations with stable Cloud Task names."""

    def __init__(
        self,
        *,
        project_id: str,
        location: str,
        queue: str,
        orchestrator_url: str,
        audience: str,
        service_account_email: str,
    ) -> None:
        self._client = tasks_v2.CloudTasksAsyncClient()
        self._configure(
            project_id=project_id,
            location=location,
            queue=queue,
            orchestrator_url=orchestrator_url,
            audience=audience,
            service_account_email=service_account_email,
        )

    @classmethod
    def from_client(cls, client, **configuration):
        """Builds an adapter around an injected client for contract tests."""
        scheduler = object.__new__(cls)
        scheduler._client = client
        scheduler._configure(**configuration)
        return scheduler

    def _configure(self, **configuration) -> None:
        self._project_id = configuration["project_id"]
        self._location = configuration["location"]
        self._queue = configuration["queue"]
        self._orchestrator_url = configuration["orchestrator_url"]
        self._audience = configuration["audience"]
        self._service_account_email = configuration["service_account_email"]

    async def schedule(self, task: models.ScheduledTask) -> None:
        """Creates a task once; an existing deterministic name is success."""
        raw_task_name = (
            f"{task.task_type.replace('_', '-')}-{task.idempotency_key}"
        )
        task_name = re.sub(r"[^a-zA-Z0-9_-]", "-", raw_task_name)
        parent = self._client.queue_path(
            self._project_id, self._location, self._queue
        )
        name = self._client.task_path(
            self._project_id, self._location, self._queue, task_name
        )
        body = json.dumps(
            {
                "task_type": task.task_type,
                "investigation_id": task.investigation_id,
                "priority": task.priority,
                "idempotency_key": task.idempotency_key,
            },
            separators=(",", ":"),
        ).encode()
        request = {
            "parent": parent,
            "task": {
                "name": name,
                "http_request": {
                    "http_method": tasks_v2.HttpMethod.POST,
                    "url": self._orchestrator_url,
                    "headers": {"Content-Type": "application/json"},
                    "body": body,
                    "oidc_token": {
                        "service_account_email": self._service_account_email,
                        "audience": self._audience,
                    },
                },
            },
        }
        if task.schedule_at is not None:
            request["task"]["schedule_time"] = task.schedule_at.isoformat()
        try:
            await self._client.create_task(
                request=request, timeout=_REQUEST_TIMEOUT
            )
        except google_exceptions.AlreadyExists:
            return


class PubSubEventPublisher:
    """Publishes JSON lifecycle events to one configured Pub/Sub topic."""

    def __init__(self, *, project_id: str, topic_id: str) -> None:
        self._client = pubsub_v1.PublisherClient()
        self._topic_path = self._client.topic_path(project_id, topic_id)

    @classmethod
    def from_client(cls, client, *, topic_path: str):
        """Builds an adapter around an injected publisher for contract tests."""
        publisher = object.__new__(cls)
        publisher._client = client
        publisher._topic_path = topic_path
        return publisher

    async def publish(self, event: models.OrchestratorEvent) -> None:
        """Publishes one event with stable idempotency attributes."""
        payload = json.dumps(
            dataclass_to_dict(event), separators=(",", ":")
        ).encode()
        future = self._client.publish(
            self._topic_path,
            payload,
            event_type=event.event_type,
            idempotency_key=event.idempotency_key,
        )
        await asyncio.to_thread(future.result, timeout=_REQUEST_TIMEOUT)


class SpannerOutboxRelay:
    """Relays pending Spanner outbox events through an event publisher."""

    def __init__(self, repository, publisher) -> None:
        self._repository = repository
        self._publisher = publisher

    async def relay_pending(self, *, limit: int = 100) -> int:
        """Publishes and then acknowledges each pending event in order."""
        pending = await self._repository.load_pending_outbox(limit=limit)
        published = 0
        for item in pending:
            await self._publisher.publish(item.event)
            await self._repository.mark_outbox_published(item.outbox_id)
            published += 1
        return published


_ID_TOKEN_LIFETIME_SECONDS = 45 * 60
_id_token_cache: dict[str, tuple[str, float]] = {}


def _fetch_id_token(audience: str) -> str | None:
    """Fetches a Google-signed service-account ID token for ``audience``.

    Uses the ambient service identity (metadata server on Cloud Run, or
    application-default credentials elsewhere); Google mints and signs the
    token, so there is no auth server to run. Tokens are cached until close
    to expiry. Returns ``None`` when no identity is available (local dev),
    in which case the call proceeds unauthenticated and the receiving
    service's IAM layer decides.
    """
    import time

    cached = _id_token_cache.get(audience)
    if cached is not None and cached[1] > time.monotonic():
        return cached[0]
    try:
        import google.auth.transport.requests
        import google.oauth2.id_token

        token = google.oauth2.id_token.fetch_id_token(
            google.auth.transport.requests.Request(), audience
        )
    except Exception:
        return None
    _id_token_cache[audience] = (
        token,
        time.monotonic() + _ID_TOKEN_LIFETIME_SECONDS,
    )
    return token


class JsonHttpTransport:
    """Small asynchronous JSON-over-HTTP transport.

    When ``audience`` is set, each request carries a Google-signed
    service-account ID token so Cloud Run IAM (roles/run.invoker) admits the
    call. ``token_provider`` is injectable for tests.
    """

    def __init__(
        self,
        *,
        audience: str | None = None,
        token_provider=None,
    ) -> None:
        self._audience = audience
        self._token_provider = token_provider or _fetch_id_token

    async def post_json(
        self, url: str, payload: dict[str, object]
    ) -> dict[str, object]:
        """Posts JSON and returns a decoded object."""
        headers = {"Content-Type": "application/json"}
        if self._audience is not None:
            token = self._token_provider(self._audience)
            if token:
                headers["Authorization"] = f"Bearer {token}"

        def post() -> dict[str, object]:
            request = urllib.request.Request(
                url,
                data=json.dumps(payload).encode(),
                headers=headers,
                method="POST",
            )
            with urllib.request.urlopen(
                request, timeout=_REQUEST_TIMEOUT
            ) as response:
                return json.loads(response.read())

        return await asyncio.to_thread(post)


class KgAgentHttpClient:
    """Calls the KG Agent's whole-Investigation enrichment boundary."""

    def __init__(self, *, base_url: str, transport=None) -> None:
        self._base_url = base_url.rstrip("/")
        self._transport = transport or JsonHttpTransport(
            audience=self._base_url
        )

    async def enrich_investigation(
        self, request: models.EnrichmentRequest
    ) -> models.EnrichmentResult:
        """Returns unavailable when enrichment cannot be reached."""
        payload = dataclass_to_dict(request)
        payload["alerts"] = [
            dataclass_to_dict(alert) for alert in request.alerts
        ]
        try:
            response = await self._transport.post_json(
                f"{self._base_url}/v1/enrich", payload
            )
        except (OSError, TimeoutError, urllib.error.URLError):
            return models.EnrichmentResult(available=False)
        return models.EnrichmentResult(
            available=bool(response.get("available", False))
        )


class ResolutionCacheHttpClient:
    """Queries exact resolutions and attributed hints over HTTP."""

    def __init__(self, *, base_url: str, transport=None) -> None:
        self._base_url = base_url.rstrip("/")
        self._transport = transport or JsonHttpTransport(
            audience=self._base_url
        )

    async def lookup_level_one(
        self, failure_fingerprint: str
    ) -> models.ResolutionCandidate | None:
        """Returns an exact candidate, or no candidate when unavailable."""
        response = await self._post(
            "/v1/resolutions/exact",
            {"failure_fingerprint": failure_fingerprint},
        )
        return _candidate_from_json(response) if response else None

    async def revalidate(
        self, resolution_id: str
    ) -> models.ResolutionCandidate | None:
        """Revalidates a projected candidate against authoritative storage."""
        response = await self._post(
            "/v1/resolutions/revalidate", {"resolution_id": resolution_id}
        )
        return _candidate_from_json(response) if response else None

    async def lookup_structural_hints(
        self, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        """Returns structural hints, or an empty tuple when unavailable."""
        return await self._lookup_hints("/v1/resolutions/structural", request)

    async def lookup_semantic_hints(
        self, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        """Returns semantic hints, or an empty tuple when unavailable."""
        return await self._lookup_hints("/v1/resolutions/semantic", request)

    async def _lookup_hints(
        self, path: str, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        response = await self._post(path, dataclass_to_dict(request))
        if response is None:
            return ()
        candidates = response.get("candidates", [])
        return tuple(_candidate_from_json(item) for item in candidates)

    async def _post(
        self, path: str, payload: dict[str, object]
    ) -> dict[str, object] | None:
        try:
            return await self._transport.post_json(
                f"{self._base_url}{path}", payload
            )
        except (OSError, TimeoutError, urllib.error.URLError):
            return None


class DiagnosisAgentHttpClient:
    """Requests bounded diagnoses and preserves explicit unavailability."""

    def __init__(self, *, base_url: str, transport=None) -> None:
        self._base_url = base_url.rstrip("/")
        self._transport = transport or JsonHttpTransport(
            audience=self._base_url
        )

    async def diagnose(
        self, request: models.DiagnosisRequest
    ) -> models.DiagnosisReport:
        """Returns a typed report without fabricating unavailable diagnoses."""
        try:
            response = await self._transport.post_json(
                f"{self._base_url}/v1/diagnose", dataclass_to_dict(request)
            )
        except (OSError, TimeoutError, urllib.error.URLError):
            return _unavailable_diagnosis()
        if not response.get("available", False):
            return _unavailable_diagnosis()
        action_payload = response.get("action")
        action = None
        if isinstance(action_payload, dict):
            action = models.RemediationAction(
                action_type=str(action_payload["action_type"]),
                parameters={
                    str(key): str(value)
                    for key, value in action_payload.get(
                        "parameters", {}
                    ).items()
                },
                intrinsically_safe=bool(action_payload["intrinsically_safe"]),
                supported=bool(action_payload["supported"]),
            )
        return models.DiagnosisReport(
            available=True,
            confidence=float(response.get("confidence", 0.0)),
            action=action,
            token_budget_used=int(response.get("token_budget_used", 0)),
        )


class RemediatorHttpClient:
    """Dispatches signed idempotent commands to the Remediator service."""

    def __init__(self, *, base_url: str, transport=None) -> None:
        self._base_url = base_url.rstrip("/")
        self._transport = transport or JsonHttpTransport(
            audience=self._base_url
        )

    async def dispatch(self, command: remediation.RemediationCommand) -> bool:
        """Returns false when the Remediator cannot accept the command.

        The wire shape is the Remediator's ``CommandRequest`` (design 17):
        a flat action name, an explicit target, and typed params. The
        response is a ``CommandResult``; only a terminal SUCCEEDED or
        ALREADY_APPLIED status counts as dispatched.
        """
        parameters = dict(command.action.parameters)
        target = parameters.get("target") or parameters.get("service", "")
        payload: dict[str, object] = {
            "command_id": command.command_id,
            "investigation_id": command.investigation_id,
            "attempt_id": command.attempt_id,
            "action": command.action.action_type,
            "target": target,
            "params": parameters,
            "signature": command.signature,
        }
        try:
            response = await self._transport.post_json(
                f"{self._base_url}/commands", payload
            )
        except (OSError, TimeoutError, urllib.error.URLError):
            return False
        return response.get("status") in ("SUCCEEDED", "ALREADY_APPLIED")


def _unavailable_diagnosis() -> models.DiagnosisReport:
    """Returns the one canonical no-LLM result."""
    return models.DiagnosisReport(available=False, confidence=0.0, action=None)


def _candidate_from_json(
    payload: dict[str, object],
) -> models.ResolutionCandidate:
    """Builds a typed cache candidate from its wire representation."""
    return models.ResolutionCandidate(
        resolution_id=str(payload["resolution_id"]),
        failure_fingerprint=str(payload["failure_fingerprint"]),
        intrinsically_safe=bool(payload["intrinsically_safe"]),
        success_rate=float(payload["success_rate"]),
        applied_count=int(payload["applied_count"]),
        status=str(payload.get("status", "ACTIVE")),
        scope=str(payload.get("scope", "INDEPENDENT")),
    )


def dataclass_to_dict(value) -> dict[str, object]:
    """Converts a flat domain dataclass to a JSON-compatible dictionary."""
    return dataclasses.asdict(value)
