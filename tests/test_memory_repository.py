"""Contract behavior for the local Investigation repository."""

import asyncio
import datetime

from investigation_orchestrator import memory, models


def test_active_lease_excludes_another_worker_until_expiry() -> None:
    repository = memory.InMemoryInvestigationRepository()
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.OPEN,
        ),
        alerts=[],
    )
    now = datetime.datetime(2026, 7, 4, tzinfo=datetime.UTC)

    first_acquired = asyncio.run(
        repository.acquire_lease(
            "investigation-42",
            models.Lease(
                owner="worker-a",
                expires_at=now + datetime.timedelta(seconds=30),
            ),
            now,
        )
    )
    second_acquired = asyncio.run(
        repository.acquire_lease(
            "investigation-42",
            models.Lease(
                owner="worker-b",
                expires_at=now + datetime.timedelta(seconds=30),
            ),
            now,
        )
    )
    acquired_after_expiry = asyncio.run(
        repository.acquire_lease(
            "investigation-42",
            models.Lease(
                owner="worker-b",
                expires_at=now + datetime.timedelta(seconds=61),
            ),
            now + datetime.timedelta(seconds=31),
        )
    )

    assert first_acquired is True
    assert second_acquired is False
    assert acquired_after_expiry is True


def test_redelivered_diagnosis_result_does_not_double_charge_tokens() -> None:
    """Actual token consumption is idempotent by diagnosis identity."""
    repository = memory.InMemoryInvestigationRepository()
    repository.add_investigation(
        models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.DIAGNOSED,
        ),
        alerts=[],
    )
    report = models.DiagnosisReport(
        available=True,
        confidence=0.9,
        action=None,
        token_budget_used=400,
    )

    for _ in range(2):
        asyncio.run(
            repository.persist_diagnosis_result(
                "investigation-42",
                "investigation-42:diagnose:1",
                report,
            )
        )

    snapshot = asyncio.run(repository.load("investigation-42"))
    assert snapshot is not None
    assert snapshot.state.token_budget_used == 400
