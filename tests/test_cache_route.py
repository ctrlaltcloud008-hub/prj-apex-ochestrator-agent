"""Behavior tests for resolution-cache routing."""

import asyncio
import dataclasses

from investigation_orchestrator import advance, memory, models


class CoordinatedHintCache(memory.InMemoryResolutionCacheClient):
    """Only completes each hint lookup after the other has started."""

    def __init__(
        self,
        structural: models.ResolutionCandidate,
        semantic: models.ResolutionCandidate,
    ) -> None:
        super().__init__()
        self._structural = structural
        self._semantic = semantic
        self.structural_started = asyncio.Event()
        self.semantic_started = asyncio.Event()

    async def lookup_structural_hints(
        self, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        del request  # The test coordinates concurrency only.
        self.structural_started.set()
        await self.semantic_started.wait()
        return (self._structural,)

    async def lookup_semantic_hints(
        self, request: models.CacheLookupRequest
    ) -> tuple[models.ResolutionCandidate, ...]:
        del request  # The test coordinates concurrency only.
        self.semantic_started.set()
        await self.structural_started.wait()
        return (self._semantic,)


def test_successful_enrichment_routes_to_cache_lookup_when_available() -> None:
    state = models.InvestigationState(
        investigation_id="investigation-42",
        status=models.InvestigationStatus.ENRICHING,
    )
    events = (
        models.InvestigationEvent(
            event_type="ENRICHMENT_COMPLETED",
            idempotency_key="investigation-42:enrich",
        ),
    )

    intent = advance.advance(
        state=state,
        ordered_events=events,
        context=models.AdvanceContext(
            enrichment=models.EnrichmentResult(available=True),
            cache_available=True,
        ),
    )

    assert intent == models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.CACHE_LOOKUP,
        action=models.Action.LOOKUP_CACHE,
        idempotency_key="investigation-42:cache",
    )


def test_exact_lookup_revalidates_single_alert_independent_candidate() -> None:
    candidate = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-1",
        intrinsically_safe=True,
        success_rate=0.9,
        applied_count=4,
    )
    cache = memory.InMemoryResolutionCacheClient(
        level_one=candidate,
        authoritative={candidate.resolution_id: candidate},
    )

    result = asyncio.run(
        advance.lookup_exact_resolution(
            cache,
            models.CacheLookupRequest(
                investigation_id="investigation-42",
                failure_fingerprint="fingerprint-1",
                independent=True,
                alert_count=1,
            ),
        )
    )

    assert result == candidate
    assert cache.level_one_queries == ["fingerprint-1"]
    assert cache.revalidation_requests == ["resolution-7"]


def test_exact_lookup_is_not_queried_for_correlated_investigation() -> None:
    cache = memory.InMemoryResolutionCacheClient()

    result = asyncio.run(
        advance.lookup_exact_resolution(
            cache,
            models.CacheLookupRequest(
                investigation_id="investigation-42",
                failure_fingerprint="fingerprint-1",
                independent=False,
                alert_count=2,
            ),
        )
    )

    assert result is None
    assert cache.level_one_queries == []
    assert cache.revalidation_requests == []


def test_exact_lookup_rejects_authoritative_fingerprint_mismatch() -> None:
    projected = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-1",
        intrinsically_safe=True,
        success_rate=0.9,
        applied_count=4,
    )
    changed = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-2",
        intrinsically_safe=True,
        success_rate=0.9,
        applied_count=4,
    )
    cache = memory.InMemoryResolutionCacheClient(
        level_one=projected,
        authoritative={changed.resolution_id: changed},
    )

    result = asyncio.run(
        advance.lookup_exact_resolution(
            cache,
            models.CacheLookupRequest(
                investigation_id="investigation-42",
                failure_fingerprint="fingerprint-1",
                independent=True,
                alert_count=1,
            ),
        )
    )

    assert result is None


def test_safe_proven_exact_resolution_skips_diagnosis() -> None:
    request = models.CacheLookupRequest(
        investigation_id="investigation-42",
        failure_fingerprint="fingerprint-1",
        independent=True,
        alert_count=1,
    )
    candidate = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-1",
        intrinsically_safe=True,
        success_rate=0.85,
        applied_count=3,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.CACHE_LOOKUP,
        ),
        ordered_events=(),
        context=models.AdvanceContext(
            cache_lookup=models.CacheLookupResult(
                request=request,
                exact_candidate=candidate,
            )
        ),
    )

    assert intent == models.Intent(
        investigation_id="investigation-42",
        next_status=(models.InvestigationStatus.APPLYING_CACHED_RESOLUTION),
        action=models.Action.APPLY_CACHED_RESOLUTION,
        idempotency_key="investigation-42:apply-cache:resolution-7",
        resolution_id="resolution-7",
    )


def test_below_skip_threshold_routes_resolution_as_diagnosis_hint() -> None:
    candidate = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-1",
        intrinsically_safe=True,
        success_rate=0.84,
        applied_count=3,
    )
    cache_result = models.CacheLookupResult(
        request=models.CacheLookupRequest(
            investigation_id="investigation-42",
            failure_fingerprint="fingerprint-1",
            independent=True,
            alert_count=1,
        ),
        exact_candidate=candidate,
        hints=(candidate,),
        hints_loaded=True,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.CACHE_LOOKUP,
        ),
        ordered_events=(),
        context=models.AdvanceContext(cache_lookup=cache_result),
    )

    assert intent == models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.INVESTIGATING,
        action=models.Action.INVESTIGATE,
        idempotency_key="investigation-42:investigate",
        cache_hints=(candidate,),
    )


def test_nonqualifying_exact_candidate_requests_broader_hints() -> None:
    candidate = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-1",
        intrinsically_safe=True,
        success_rate=0.84,
        applied_count=2,
    )
    result = models.CacheLookupResult(
        request=models.CacheLookupRequest(
            investigation_id="investigation-42",
            failure_fingerprint="fingerprint-1",
            independent=True,
            alert_count=1,
        ),
        exact_candidate=candidate,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.CACHE_LOOKUP,
        ),
        ordered_events=(),
        context=models.AdvanceContext(cache_lookup=result),
    )

    assert intent == models.Intent(
        investigation_id="investigation-42",
        next_status=models.InvestigationStatus.CACHE_LOOKUP,
        action=models.Action.GATHER_CACHE_HINTS,
        idempotency_key="investigation-42:cache-hints",
    )


def test_correlated_investigation_never_skips_diagnosis() -> None:
    candidate = models.ResolutionCandidate(
        resolution_id="resolution-7",
        failure_fingerprint="fingerprint-1",
        intrinsically_safe=True,
        success_rate=1.0,
        applied_count=20,
    )
    result = models.CacheLookupResult(
        request=models.CacheLookupRequest(
            investigation_id="investigation-42",
            failure_fingerprint="fingerprint-1",
            independent=False,
            alert_count=3,
        ),
        exact_candidate=candidate,
    )

    intent = advance.advance(
        state=models.InvestigationState(
            investigation_id="investigation-42",
            status=models.InvestigationStatus.CACHE_LOOKUP,
        ),
        ordered_events=(),
        context=models.AdvanceContext(cache_lookup=result),
    )

    assert intent.action == models.Action.GATHER_CACHE_HINTS
    assert intent.next_status == models.InvestigationStatus.CACHE_LOOKUP


def test_structural_and_semantic_hints_are_loaded_in_parallel() -> None:
    structural = models.ResolutionCandidate(
        resolution_id="structural",
        failure_fingerprint="other",
        intrinsically_safe=False,
        success_rate=0.7,
        applied_count=2,
    )
    semantic = dataclasses.replace(structural, resolution_id="semantic")
    cache = CoordinatedHintCache(structural, semantic)
    request = models.CacheLookupRequest(
        investigation_id="investigation-42",
        failure_fingerprint="fingerprint-1",
        independent=True,
        alert_count=1,
    )

    hints = asyncio.run(
        asyncio.wait_for(
            advance.lookup_cache_hints(cache, request), timeout=0.2
        )
    )

    assert hints == (structural, semantic)
