"""Pure decisions for advancing an Investigation lifecycle."""

import asyncio
import datetime

from investigation_orchestrator import models, ports

_DEFAULT_TOKEN_BUDGET = 50_000
_MAX_DIAGNOSIS_ITERATIONS = 5


async def lookup_exact_resolution(
    cache: ports.ResolutionCacheClient,
    request: models.CacheLookupRequest,
) -> models.ResolutionCandidate | None:
    """Returns an authoritatively revalidated exact candidate, when eligible."""
    if not request.independent or request.alert_count != 1:
        return None
    candidate = await cache.lookup_level_one(request.failure_fingerprint)
    if candidate is None:
        return None
    authoritative = await cache.revalidate(candidate.resolution_id)
    if (
        authoritative is None
        or authoritative.failure_fingerprint != request.failure_fingerprint
    ):
        return None
    return authoritative


async def lookup_cache_hints(
    cache: ports.ResolutionCacheClient,
    request: models.CacheLookupRequest,
) -> tuple[models.ResolutionCandidate, ...]:
    """Loads Level 2 and Level 3 hints concurrently."""
    structural, semantic = await asyncio.gather(
        cache.lookup_structural_hints(request),
        cache.lookup_semantic_hints(request),
    )
    return (*structural, *semantic)


async def diagnose(
    snapshot: models.InvestigationSnapshot,
    *,
    token_budget: int,
    client: ports.DiagnosisAgentClient,
) -> models.DiagnosisReport:
    """Requests diagnosis with every persisted evidence source."""
    cache_hints = ()
    if snapshot.context.cache_lookup is not None:
        cache_hints = snapshot.context.cache_lookup.hints
    request = models.DiagnosisRequest(
        investigation_id=snapshot.state.investigation_id,
        alerts=snapshot.alerts,
        enrichment=snapshot.context.enrichment,
        cache_hints=cache_hints,
        negative_context=snapshot.context.negative_context,
        operating_mode=snapshot.state.operating_mode,
        token_budget=token_budget,
    )
    return await client.diagnose(request)


def advance(
    state: models.InvestigationState,
    ordered_events: models.OrderedEvents,
    context: models.AdvanceContext,
) -> models.Intent:
    """Returns the next durable lifecycle intent.

    Args:
        state: The Investigation's persisted lifecycle state.
        ordered_events: Durable events in occurrence order.
        context: Inputs loaded for this decision.

    Returns:
        The next transition and external action intent.
    """
    if state.status == models.InvestigationStatus.INVESTIGATING:
        return _advance_investigating(state)
    if state.status == models.InvestigationStatus.FIX_FAILED:
        return _reenter_investigation(state, context)
    if state.status == models.InvestigationStatus.MONITORING_OUTCOME:
        return _advance_monitoring(state, context)
    if state.status == models.InvestigationStatus.REMEDIATING:
        return _advance_remediation(state, context)
    if state.status == models.InvestigationStatus.APPLYING_CACHED_RESOLUTION:
        return _prepare_cached_remediation(state, context)
    if state.status == models.InvestigationStatus.DIAGNOSED:
        return _route_diagnosis(state, ordered_events, context)
    if state.status == models.InvestigationStatus.OPEN:
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.ENRICHING,
            action=models.Action.ENRICH_INVESTIGATION,
            idempotency_key=f"{state.investigation_id}:enrich",
        )

    if state.status == models.InvestigationStatus.CACHE_LOOKUP:
        return _route_cache(state, context)
    if state.status == models.InvestigationStatus.ENRICHING:
        return _route_enrichment(state, ordered_events, context)
    raise ValueError(f"Unsupported Investigation status: {state.status}")


def _advance_investigating(
    state: models.InvestigationState,
) -> models.Intent:
    """Applies diagnosis budgets and requests the next bounded iteration."""
    exhausted = (
        state.token_budget_used >= _DEFAULT_TOKEN_BUDGET
        or state.diagnosis_iterations >= _MAX_DIAGNOSIS_ITERATIONS
    )
    if exhausted:
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.ESCALATED,
            action=models.Action.ESCALATE,
            idempotency_key=f"{state.investigation_id}:escalate:budget",
        )
    next_iteration = state.diagnosis_iterations + 1
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=models.InvestigationStatus.DIAGNOSED,
        action=models.Action.DIAGNOSE,
        idempotency_key=f"{state.investigation_id}:diagnose:{next_iteration}",
        token_budget=_DEFAULT_TOKEN_BUDGET - state.token_budget_used,
    )


def _reenter_investigation(
    state: models.InvestigationState,
    context: models.AdvanceContext,
) -> models.Intent:
    """Carries failed-remediation evidence into the next diagnosis."""
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=models.InvestigationStatus.INVESTIGATING,
        action=models.Action.INVESTIGATE,
        idempotency_key=(
            f"{state.investigation_id}:investigate:"
            f"{state.remediation_attempts + 1}"
        ),
        negative_context=context.negative_context,
    )


def _advance_monitoring(
    state: models.InvestigationState,
    context: models.AdvanceContext,
) -> models.Intent:
    """Resolves, fails, or reschedules one outcome observation."""
    outcome = context.outcome
    if outcome is None:
        raise ValueError("Monitoring requires an outcome observation")
    recovered = (
        outcome.incidents_closed
        and outcome.recovery_signal_healthy_since is not None
        and outcome.observed_at - outcome.recovery_signal_healthy_since
        >= outcome.stabilization_window
    )
    if recovered:
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.RESOLVED,
            action=models.Action.RECORD_ATTEMPT_SUCCESS,
            idempotency_key=(
                f"{state.investigation_id}:attempt:"
                f"{state.remediation_attempts}:success"
            ),
            attempt_id=(
                f"{state.investigation_id}:attempt:{state.remediation_attempts}"
            ),
        )
    if outcome.observed_at >= outcome.deadline:
        return _failed_attempt_intent(state)
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=models.InvestigationStatus.MONITORING_OUTCOME,
        action=models.Action.SCHEDULE_OUTCOME_CHECK,
        idempotency_key=(
            f"{state.investigation_id}:outcome:"
            f"{int(outcome.observed_at.timestamp())}"
        ),
        schedule_at=outcome.observed_at + datetime.timedelta(minutes=2),
    )


def _failed_attempt_intent(
    state: models.InvestigationState,
) -> models.Intent:
    """Records failure and either retries diagnosis or escalates."""
    next_status = (
        models.InvestigationStatus.ESCALATED
        if state.remediation_attempts >= 3
        else models.InvestigationStatus.FIX_FAILED
    )
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=next_status,
        action=models.Action.RECORD_ATTEMPT_FAILURE,
        idempotency_key=(
            f"{state.investigation_id}:attempt:"
            f"{state.remediation_attempts}:failure"
        ),
        attempt_id=(
            f"{state.investigation_id}:attempt:{state.remediation_attempts}"
        ),
        negative_context=(
            f"remediation attempt {state.remediation_attempts} did not "
            "recover before its deadline",
        ),
    )


def _advance_remediation(
    state: models.InvestigationState,
    context: models.AdvanceContext,
) -> models.Intent:
    """Creates stable dispatch identity after defense-in-depth gates."""
    action = context.remediation_action
    allowed = (
        action is not None
        and context.remediator_available
        and action.intrinsically_safe
        and action.supported
    )
    if not allowed:
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.ESCALATED,
            action=models.Action.ESCALATE,
            idempotency_key=f"{state.investigation_id}:escalate:remediation",
        )
    attempt_number = state.remediation_attempts + 1
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=models.InvestigationStatus.MONITORING_OUTCOME,
        action=models.Action.DISPATCH_REMEDIATION,
        idempotency_key=f"{state.investigation_id}:dispatch:{attempt_number}",
        remediation_action=action,
        attempt_id=f"{state.investigation_id}:attempt:{attempt_number}",
        command_id=f"{state.investigation_id}:command:{attempt_number}",
    )


def _prepare_cached_remediation(
    state: models.InvestigationState,
    context: models.AdvanceContext,
) -> models.Intent:
    """Converges a cached resolution on the normal remediation path."""
    if context.remediation_action is None:
        raise ValueError("Cached resolution is missing its action")
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=models.InvestigationStatus.REMEDIATING,
        action=models.Action.PREPARE_REMEDIATION,
        idempotency_key=f"{state.investigation_id}:remediate:cache",
        remediation_action=context.remediation_action,
    )


def _route_diagnosis(
    state: models.InvestigationState,
    ordered_events: models.OrderedEvents,
    context: models.AdvanceContext,
) -> models.Intent:
    """Applies confidence, safety, support, and degraded-mode gates."""
    report = context.diagnosis
    if report is None:
        diagnosis_intents = (
            event
            for event in reversed(ordered_events)
            if event.event_type == "DIAGNOSE_INTENT"
        )
        persisted = next(diagnosis_intents, None)
        if persisted is None:
            raise ValueError("Diagnosed state is missing its report")
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.DIAGNOSED,
            action=models.Action.DIAGNOSE,
            idempotency_key=persisted.idempotency_key,
            token_budget=_DEFAULT_TOKEN_BUDGET - state.token_budget_used,
        )
    action = report.action
    if (
        report.available
        and report.confidence >= 0.80
        and action is not None
        and action.intrinsically_safe
        and action.supported
    ):
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.REMEDIATING,
            action=models.Action.PREPARE_REMEDIATION,
            idempotency_key=f"{state.investigation_id}:remediate",
            remediation_action=action,
        )
    candidate = _proven_exact_candidate(context.cache_lookup)
    if not report.available and candidate is not None:
        return _cached_resolution_intent(
            state,
            candidate,
            operating_mode=models.OperatingMode.DEGRADED_NO_LLM,
        )
    operating_mode = (
        models.OperatingMode.DEGRADED_NO_LLM if not report.available else None
    )
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=models.InvestigationStatus.ESCALATED,
        action=models.Action.ESCALATE,
        idempotency_key=f"{state.investigation_id}:escalate",
        next_operating_mode=operating_mode,
    )


def _route_cache(
    state: models.InvestigationState,
    context: models.AdvanceContext,
) -> models.Intent:
    """Routes an exact proven fix or gathers diagnosis hints."""
    lookup = context.cache_lookup
    if lookup is None:
        raise ValueError("Cache lookup state is missing its result")
    candidate = _proven_exact_candidate(lookup)
    if candidate is not None:
        return _cached_resolution_intent(state, candidate)
    if lookup.hints_loaded:
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.INVESTIGATING,
            action=models.Action.INVESTIGATE,
            idempotency_key=f"{state.investigation_id}:investigate",
            cache_hints=lookup.hints,
        )
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=models.InvestigationStatus.CACHE_LOOKUP,
        action=models.Action.GATHER_CACHE_HINTS,
        idempotency_key=f"{state.investigation_id}:cache-hints",
    )


def _proven_exact_candidate(
    lookup: models.CacheLookupResult | None,
) -> models.ResolutionCandidate | None:
    """Returns a candidate only when every diagnosis-skip gate passes."""
    if lookup is None or lookup.exact_candidate is None:
        return None
    candidate = lookup.exact_candidate
    qualified = (
        lookup.request.independent
        and lookup.request.alert_count == 1
        and candidate.scope == "INDEPENDENT"
        and candidate.status == "ACTIVE"
        and candidate.failure_fingerprint == lookup.request.failure_fingerprint
        and candidate.intrinsically_safe
        and candidate.success_rate >= 0.85
        and candidate.applied_count >= 3
    )
    return candidate if qualified else None


def _cached_resolution_intent(
    state: models.InvestigationState,
    candidate: models.ResolutionCandidate,
    *,
    operating_mode: models.OperatingMode | None = None,
) -> models.Intent:
    """Builds the stable exact-resolution application intent."""
    return models.Intent(
        investigation_id=state.investigation_id,
        next_status=models.InvestigationStatus.APPLYING_CACHED_RESOLUTION,
        action=models.Action.APPLY_CACHED_RESOLUTION,
        idempotency_key=(
            f"{state.investigation_id}:apply-cache:{candidate.resolution_id}"
        ),
        next_operating_mode=operating_mode,
        resolution_id=candidate.resolution_id,
    )


def _route_enrichment(
    state: models.InvestigationState,
    ordered_events: models.OrderedEvents,
    context: models.AdvanceContext,
) -> models.Intent:
    """Resumes enrichment and routes according to available capabilities."""
    completed = any(
        event.event_type == "ENRICHMENT_COMPLETED" for event in ordered_events
    )
    if completed and context.enrichment is not None:
        if context.enrichment.available and context.cache_available:
            return models.Intent(
                investigation_id=state.investigation_id,
                next_status=models.InvestigationStatus.CACHE_LOOKUP,
                action=models.Action.LOOKUP_CACHE,
                idempotency_key=f"{state.investigation_id}:cache",
            )
        operating_mode = (
            models.OperatingMode.MINIMAL
            if context.enrichment.available
            else models.OperatingMode.DEGRADED_NO_KG
        )
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.ESCALATED,
            next_operating_mode=operating_mode,
            action=models.Action.ESCALATE,
            idempotency_key=f"{state.investigation_id}:escalate",
        )
    intent_persisted = any(
        event.event_type == "ENRICH_INVESTIGATION_INTENT"
        for event in ordered_events
    )
    if intent_persisted:
        return models.Intent(
            investigation_id=state.investigation_id,
            next_status=models.InvestigationStatus.ENRICHING,
            action=models.Action.ENRICH_INVESTIGATION,
            idempotency_key=f"{state.investigation_id}:enrich",
        )
    raise ValueError("Enriching state is missing durable intent or result")
