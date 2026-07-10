"""Public domain types for Investigation orchestration."""

import dataclasses
import datetime
import enum
import typing


class InvestigationStatus(enum.StrEnum):
    """A durable stage in an Investigation lifecycle."""

    OPEN = "OPEN"
    ENRICHING = "ENRICHING"
    CACHE_LOOKUP = "CACHE_LOOKUP"
    APPLYING_CACHED_RESOLUTION = "APPLYING_CACHED_RESOLUTION"
    INVESTIGATING = "INVESTIGATING"
    DIAGNOSED = "DIAGNOSED"
    REMEDIATING = "REMEDIATING"
    MONITORING_OUTCOME = "MONITORING_OUTCOME"
    RESOLVED = "RESOLVED"
    CLOSED = "CLOSED"
    REOPENED = "REOPENED"
    FIX_FAILED = "FIX_FAILED"
    ESCALATED = "ESCALATED"
    FAILED = "FAILED"


class OperatingMode(enum.StrEnum):
    """Capabilities available independently of lifecycle status."""

    FULL = "FULL"
    DEGRADED_NO_LLM = "DEGRADED_NO_LLM"
    DEGRADED_NO_KG = "DEGRADED_NO_KG"
    MINIMAL = "MINIMAL"


class Action(enum.StrEnum):
    """An external action requested by the decision core."""

    ENRICH_INVESTIGATION = "ENRICH_INVESTIGATION"
    LOOKUP_CACHE = "LOOKUP_CACHE"
    APPLY_CACHED_RESOLUTION = "APPLY_CACHED_RESOLUTION"
    GATHER_CACHE_HINTS = "GATHER_CACHE_HINTS"
    INVESTIGATE = "INVESTIGATE"
    DIAGNOSE = "DIAGNOSE"
    PREPARE_REMEDIATION = "PREPARE_REMEDIATION"
    DISPATCH_REMEDIATION = "DISPATCH_REMEDIATION"
    SCHEDULE_OUTCOME_CHECK = "SCHEDULE_OUTCOME_CHECK"
    RECORD_ATTEMPT_SUCCESS = "RECORD_ATTEMPT_SUCCESS"
    RECORD_ATTEMPT_FAILURE = "RECORD_ATTEMPT_FAILURE"
    ESCALATE = "ESCALATE"


@dataclasses.dataclass(frozen=True)
class InvestigationState:
    """The persisted Investigation state used to make a decision."""

    investigation_id: str
    status: InvestigationStatus
    operating_mode: OperatingMode = OperatingMode.FULL
    token_budget_used: int = 0
    diagnosis_iterations: int = 0
    remediation_attempts: int = 0


@dataclasses.dataclass(frozen=True)
class Lease:
    """Short exclusive ownership of one Investigation."""

    owner: str
    expires_at: datetime.datetime


@dataclasses.dataclass(frozen=True)
class InvestigationEvent:
    """A durable event ordered before it reaches the decision core."""

    event_type: str
    idempotency_key: str


@dataclasses.dataclass(frozen=True)
class EnrichmentResult:
    """The typed result returned by the KG Agent boundary."""

    available: bool


@dataclasses.dataclass(frozen=True)
class AlertRecord:
    """Alert context durably linked to an Investigation."""

    alert_record_id: str
    service_name: str
    alert_name: str
    condition_name: str
    error_code: str
    resource_type: str


@dataclasses.dataclass(frozen=True)
class EnrichmentRequest:
    """A whole-Investigation request to the KG Agent."""

    investigation_id: str
    affected_services: tuple[str, ...]
    alerts: tuple[AlertRecord, ...]
    task_type: str = "enrich_investigation"


@dataclasses.dataclass(frozen=True)
class ResolutionCandidate:
    """A resolution-cache candidate relevant to an Investigation."""

    resolution_id: str
    failure_fingerprint: str
    intrinsically_safe: bool
    success_rate: float
    applied_count: int
    status: str = "ACTIVE"
    scope: str = "INDEPENDENT"


@dataclasses.dataclass(frozen=True)
class CacheLookupRequest:
    """Stable inputs used to query the resolution cache."""

    investigation_id: str
    failure_fingerprint: str
    independent: bool
    alert_count: int


@dataclasses.dataclass(frozen=True)
class CacheLookupResult:
    """Authoritatively validated exact candidate and attributed hints."""

    request: CacheLookupRequest
    exact_candidate: ResolutionCandidate | None = None
    hints: tuple[ResolutionCandidate, ...] = ()
    hints_loaded: bool = False


@dataclasses.dataclass(frozen=True)
class RemediationAction:
    """A bounded operational action proposed by diagnosis or cache."""

    action_type: str
    parameters: typing.Mapping[str, str]
    intrinsically_safe: bool
    supported: bool


@dataclasses.dataclass(frozen=True)
class DiagnosisReport:
    """Typed outcome returned by the Diagnosis Agent."""

    available: bool
    confidence: float
    action: RemediationAction | None
    token_budget_used: int = 0


@dataclasses.dataclass(frozen=True)
class DiagnosisRequest:
    """All evidence and limits supplied to the Diagnosis Agent."""

    investigation_id: str
    alerts: tuple[AlertRecord, ...]
    enrichment: EnrichmentResult | None
    cache_hints: tuple[ResolutionCandidate, ...]
    negative_context: tuple[str, ...]
    operating_mode: OperatingMode
    token_budget: int


@dataclasses.dataclass(frozen=True)
class OutcomeObservation:
    """Authoritative recovery evidence loaded for an outcome check."""

    observed_at: datetime.datetime
    deadline: datetime.datetime
    incidents_closed: bool
    recovery_signal_healthy_since: datetime.datetime | None
    stabilization_window: datetime.timedelta = datetime.timedelta(minutes=15)


@dataclasses.dataclass(frozen=True)
class AdvanceContext:
    """Inputs loaded for the current lifecycle decision."""

    enrichment: EnrichmentResult | None = None
    cache_available: bool = False
    cache_lookup: CacheLookupResult | None = None
    diagnosis: DiagnosisReport | None = None
    remediation_action: RemediationAction | None = None
    remediator_available: bool = True
    outcome: OutcomeObservation | None = None
    negative_context: tuple[str, ...] = ()


@dataclasses.dataclass(frozen=True)
class Intent:
    """The next transition and external action to persist atomically."""

    investigation_id: str
    next_status: InvestigationStatus
    action: Action
    idempotency_key: str
    next_operating_mode: OperatingMode | None = None
    resolution_id: str | None = None
    cache_hints: tuple[ResolutionCandidate, ...] = ()
    token_budget: int | None = None
    remediation_action: RemediationAction | None = None
    attempt_id: str | None = None
    command_id: str | None = None
    schedule_at: datetime.datetime | None = None
    negative_context: tuple[str, ...] = ()


@dataclasses.dataclass(frozen=True)
class InvestigationSnapshot:
    """All durable inputs loaded after acquiring an Investigation lease."""

    state: InvestigationState
    ordered_events: tuple[InvestigationEvent, ...]
    alerts: tuple[AlertRecord, ...]
    context: AdvanceContext


@dataclasses.dataclass(frozen=True)
class OrchestratorEvent:
    """An event emitted after its action intent is durable."""

    investigation_id: str
    event_type: str
    idempotency_key: str


@dataclasses.dataclass(frozen=True)
class ScheduledTask:
    """A durable continuation task requested by the Orchestrator."""

    investigation_id: str
    task_type: str
    priority: str
    idempotency_key: str
    schedule_at: datetime.datetime | None = None


type OrderedEvents = tuple[InvestigationEvent, ...]
