"""Behavior tests for the Investigation Cloud Task handler."""

import asyncio

from fastapi import testclient

from investigation_orchestrator import __main__ as main_module
from investigation_orchestrator import memory, models


def test_handler_enriches_with_all_repository_linked_alerts() -> None:
    repository = memory.InMemoryInvestigationRepository()
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.OPEN,
        ),
        alerts=[
            models.AlertRecord(
                alert_record_id="alert-a",
                service_name="service-a",
                alert_name="latency",
                condition_name="slow",
                error_code="DEADLINE_EXCEEDED",
                resource_type="cloud_run_revision",
            ),
            models.AlertRecord(
                alert_record_id="alert-b",
                service_name="service-b",
                alert_name="errors",
                condition_name="failing",
                error_code="INTERNAL",
                resource_type="cloud_run_revision",
            ),
        ],
    )
    kg_client = memory.InMemoryKgAgentClient()
    publisher = memory.InMemoryEventPublisher()
    main_module.app.dependency_overrides[main_module.get_repository] = lambda: (
        repository
    )
    main_module.app.dependency_overrides[main_module.get_kg_client] = lambda: (
        kg_client
    )
    main_module.app.dependency_overrides[main_module.get_publisher] = lambda: (
        publisher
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
    assert response.json() == {"status": "ESCALATED"}
    assert repository.lease_acquisitions == ["investigation-42"]
    assert len(kg_client.requests) == 1
    assert [
        alert.alert_record_id for alert in kg_client.requests[0].alerts
    ] == ["alert-a", "alert-b"]


def test_redelivered_task_does_not_repeat_external_actions() -> None:
    repository = memory.InMemoryInvestigationRepository()
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.OPEN,
        ),
        alerts=[
            models.AlertRecord(
                alert_record_id="alert-a",
                service_name="service-a",
                alert_name="latency",
                condition_name="slow",
                error_code="DEADLINE_EXCEEDED",
                resource_type="cloud_run_revision",
            ),
        ],
    )
    kg_client = memory.InMemoryKgAgentClient()
    publisher = memory.InMemoryEventPublisher()
    main_module.app.dependency_overrides[main_module.get_repository] = lambda: (
        repository
    )
    main_module.app.dependency_overrides[main_module.get_kg_client] = lambda: (
        kg_client
    )
    main_module.app.dependency_overrides[main_module.get_publisher] = lambda: (
        publisher
    )
    client = testclient.TestClient(main_module.app)
    payload = {
        "task_type": "investigate",
        "investigation_id": "investigation-42",
        "priority": "critical",
    }

    first_response = client.post("/v1/investigate", json=payload)
    second_response = client.post("/v1/investigate", json=payload)

    main_module.app.dependency_overrides.clear()
    assert first_response.status_code == 200
    assert second_response.status_code == 200
    assert second_response.json() == {"status": "ESCALATED"}
    assert len(kg_client.requests) == 1
    assert len(publisher.events) == 1


def test_handler_persists_each_intent_before_its_external_action() -> None:
    operations: list[str] = []
    repository = memory.InMemoryInvestigationRepository(operations)
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.OPEN,
        ),
        alerts=[
            models.AlertRecord(
                alert_record_id="alert-a",
                service_name="service-a",
                alert_name="latency",
                condition_name="slow",
                error_code="DEADLINE_EXCEEDED",
                resource_type="cloud_run_revision",
            ),
        ],
    )
    kg_client = memory.InMemoryKgAgentClient(operations)
    publisher = memory.InMemoryEventPublisher(operations)
    main_module.app.dependency_overrides[main_module.get_repository] = lambda: (
        repository
    )
    main_module.app.dependency_overrides[main_module.get_kg_client] = lambda: (
        kg_client
    )
    main_module.app.dependency_overrides[main_module.get_publisher] = lambda: (
        publisher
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
    assert operations.index("persist:investigation-42:enrich") < (
        operations.index("kg:enrich")
    )
    assert operations.index("persist:investigation-42:escalate") < (
        operations.index("publish:investigation-42:escalate")
    )


def test_handler_resumes_an_enrichment_with_a_persisted_intent() -> None:
    repository = memory.InMemoryInvestigationRepository()
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.OPEN,
        ),
        alerts=[
            models.AlertRecord(
                alert_record_id="alert-a",
                service_name="service-a",
                alert_name="latency",
                condition_name="slow",
                error_code="DEADLINE_EXCEEDED",
                resource_type="cloud_run_revision",
            ),
        ],
    )
    asyncio.run(
        repository.persist_intent(
            models.Intent(
                investigation_id="investigation-42",
                next_status=models.InvestigationStatus.ENRICHING,
                action=models.Action.ENRICH_INVESTIGATION,
                idempotency_key="investigation-42:enrich",
            )
        )
    )
    kg_client = memory.InMemoryKgAgentClient()
    publisher = memory.InMemoryEventPublisher()
    main_module.app.dependency_overrides[main_module.get_repository] = lambda: (
        repository
    )
    main_module.app.dependency_overrides[main_module.get_kg_client] = lambda: (
        kg_client
    )
    main_module.app.dependency_overrides[main_module.get_publisher] = lambda: (
        publisher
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
    assert response.json() == {"status": "ESCALATED"}
    assert len(kg_client.requests) == 1
    assert len(publisher.events) == 1


def test_handler_calls_diagnosis_and_routes_its_report() -> None:
    """The HTTP shell executes the bounded diagnosis intent end to end."""
    repository = memory.InMemoryInvestigationRepository()
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.INVESTIGATING,
        ),
        alerts=[],
        context=models.AdvanceContext(
            negative_context=("previous restart failed",)
        ),
    )
    diagnosis_client = memory.InMemoryDiagnosisAgentClient()
    diagnosis_client.result = models.DiagnosisReport(
        available=True,
        confidence=0.90,
        action=models.RemediationAction(
            action_type="restart_service",
            parameters={"service": "checkout"},
            intrinsically_safe=True,
            supported=True,
        ),
        token_budget_used=500,
    )
    main_module.app.dependency_overrides[main_module.get_repository] = lambda: (
        repository
    )
    main_module.app.dependency_overrides[main_module.get_diagnosis_client] = (
        lambda: diagnosis_client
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
    assert response.json() == {"status": "REMEDIATING"}
    assert diagnosis_client.requests[0].negative_context == (
        "previous restart failed",
    )
