"""Behavior tests for diagnosis decisions."""

import asyncio

import pytest

from investigation_orchestrator import advance, models


class RecordingDiagnosisClient:
    """Captures the public Diagnosis Agent request."""

    def __init__(self) -> None:
        self.requests: list[models.DiagnosisRequest] = []

    async def diagnose(
        self, request: models.DiagnosisRequest
    ) -> models.DiagnosisReport:
        """Records one request and returns a typed report."""
        self.requests.append(request)
        return models.DiagnosisReport(
            available=True,
            confidence=0.9,
            action=None,
            token_budget_used=400,
        )


def test_investigating_requests_diagnosis_with_remaining_budget() -> None:
    """An Investigation awaiting reasoning requests a bounded diagnosis."""
    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.INVESTIGATING,
            token_budget_used=12_000,
            diagnosis_iterations=2,
        ),
        ordered_events=(),
        context=models.AdvanceContext(),
    )

    assert intent.next_status == models.InvestigationStatus.DIAGNOSED
    assert intent.action == models.Action.DIAGNOSE
    assert intent.token_budget == 38_000
    assert intent.idempotency_key == "investigation-42:diagnose:3"


def test_confident_safe_supported_diagnosis_routes_to_remediation() -> None:
    """A diagnosis can progress only when all automation gates pass."""
    report = models.DiagnosisReport(
        available=True,
        confidence=0.80,
        action=models.RemediationAction(
            action_type="restart_service",
            parameters={"service": "checkout"},
            intrinsically_safe=True,
            supported=True,
        ),
        token_budget_used=3_000,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.DIAGNOSED,
        ),
        ordered_events=(),
        context=models.AdvanceContext(diagnosis=report),
    )

    assert intent.next_status == models.InvestigationStatus.REMEDIATING
    assert intent.action == models.Action.PREPARE_REMEDIATION
    assert intent.remediation_action == report.action


@pytest.mark.parametrize(
    ("confidence", "intrinsically_safe", "supported"),
    [
        (0.79, True, True),
        (0.95, False, True),
        (0.95, True, False),
    ],
)
def test_diagnosis_that_fails_an_automation_gate_escalates(
    confidence: float,
    intrinsically_safe: bool,
    supported: bool,
) -> None:
    """Confidence, intrinsic safety, and support are mandatory gates."""
    report = models.DiagnosisReport(
        available=True,
        confidence=confidence,
        action=models.RemediationAction(
            action_type="restart_service",
            parameters={"service": "checkout"},
            intrinsically_safe=intrinsically_safe,
            supported=supported,
        ),
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.DIAGNOSED,
        ),
        ordered_events=(),
        context=models.AdvanceContext(diagnosis=report),
    )

    assert intent.next_status == models.InvestigationStatus.ESCALATED
    assert intent.action == models.Action.ESCALATE


@pytest.mark.parametrize(
    ("token_budget_used", "diagnosis_iterations"),
    [(50_000, 0), (0, 5)],
)
def test_diagnosis_budget_exhaustion_escalates_without_another_call(
    token_budget_used: int,
    diagnosis_iterations: int,
) -> None:
    """Token and iteration caps prevent an additional diagnosis call."""
    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.INVESTIGATING,
            token_budget_used=token_budget_used,
            diagnosis_iterations=diagnosis_iterations,
        ),
        ordered_events=(),
        context=models.AdvanceContext(),
    )

    assert intent.next_status == models.InvestigationStatus.ESCALATED
    assert intent.action == models.Action.ESCALATE


def test_unavailable_diagnosis_allows_an_exact_proven_independent_fix() -> None:
    """Loss of the LLM still permits an already proven exact resolution."""
    candidate = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-a",
        intrinsically_safe=True,
        success_rate=0.90,
        applied_count=4,
    )
    lookup = models.CacheLookupResult(
        request=models.CacheLookupRequest(
            investigation_id="investigation-42",
            failure_fingerprint="fingerprint-a",
            independent=True,
            alert_count=1,
        ),
        exact_candidate=candidate,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.DIAGNOSED,
        ),
        ordered_events=(),
        context=models.AdvanceContext(
            diagnosis=models.DiagnosisReport(
                available=False,
                confidence=0.0,
                action=None,
            ),
            cache_lookup=lookup,
        ),
    )

    assert intent.next_status == (
        models.InvestigationStatus.APPLYING_CACHED_RESOLUTION
    )
    assert intent.next_operating_mode == models.OperatingMode.DEGRADED_NO_LLM
    assert intent.resolution_id == "resolution-7"


def test_unavailable_diagnosis_escalates_without_fabricating_a_report() -> None:
    """Absent reasoning is represented as degradation, never invented output."""
    unavailable = models.DiagnosisReport(
        available=False,
        confidence=0.0,
        action=None,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.DIAGNOSED,
        ),
        ordered_events=(),
        context=models.AdvanceContext(diagnosis=unavailable),
    )

    assert intent.next_status == models.InvestigationStatus.ESCALATED
    assert intent.next_operating_mode == models.OperatingMode.DEGRADED_NO_LLM
    assert intent.remediation_action is None


def test_diagnosis_call_receives_all_persisted_evidence() -> None:
    """Diagnosis receives every persisted evidence source and limit."""
    alert = models.AlertRecord(
        alert_record_id="alert-1",
        service_name="checkout",
        alert_name="errors",
        condition_name="error-rate",
        error_code="500",
        resource_type="cloud_run_revision",
    )
    hint = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-a",
        intrinsically_safe=True,
        success_rate=0.4,
        applied_count=1,
    )
    snapshot = models.InvestigationSnapshot(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.INVESTIGATING,
            operating_mode=models.OperatingMode.DEGRADED_NO_KG,
        ),
        ordered_events=(),
        alerts=(alert,),
        context=models.AdvanceContext(
            enrichment=models.EnrichmentResult(available=False),
            cache_lookup=models.CacheLookupResult(
                request=models.CacheLookupRequest(
                    investigation_id="investigation-42",
                    failure_fingerprint="fingerprint-a",
                    independent=True,
                    alert_count=1,
                ),
                hints=(hint,),
                hints_loaded=True,
            ),
            negative_context=("restart failed",),
        ),
    )
    client = RecordingDiagnosisClient()

    report = asyncio.run(
        advance.diagnose(
            snapshot,
            token_budget=38_000,
            client=client,
        )
    )

    assert report.token_budget_used == 400
    assert client.requests[0] == models.DiagnosisRequest(
        investigation_id="investigation-42",
        alerts=(alert,),
        enrichment=models.EnrichmentResult(available=False),
        cache_hints=(hint,),
        negative_context=("restart failed",),
        operating_mode=models.OperatingMode.DEGRADED_NO_KG,
        token_budget=38_000,
    )


def test_diagnosed_state_resumes_a_persisted_unfinished_call() -> None:
    """A crash after intent persistence cannot strand diagnosis."""
    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.DIAGNOSED,
            diagnosis_iterations=1,
        ),
        ordered_events=(
            models.InvestigationEvent(
                event_type="DIAGNOSE_INTENT",
                idempotency_key="investigation-42:diagnose:1",
            ),
        ),
        context=models.AdvanceContext(),
    )

    assert intent.action == models.Action.DIAGNOSE
    assert intent.next_status == models.InvestigationStatus.DIAGNOSED
    assert intent.idempotency_key == "investigation-42:diagnose:1"
