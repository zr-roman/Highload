from uuid import UUID

from redis.asyncio import Redis

from antifraud import telemetry
from antifraud.models import CheckRequest, CheckResponse, Decision
from antifraud.settings import Settings
from antifraud.velocity import count_payment, velocity_limit

RULES_VERSION = "rules-2"  # rules-1 allowed every payment; rules-2 adds the velocity rule


def decision_key(payment_id: UUID) -> str:
    return f"af:decision:{payment_id}"


async def check_payment(
    request: CheckRequest, redis: Redis, settings: Settings, *, transport: str = "unknown"
) -> CheckResponse:
    """The decision on a payment. Idempotent by payment_id: every check of the same payment gets the same answer."""
    key = decision_key(request.payment_id)

    # A repeat after a timeout gets the stored decision as is: the rules do not run again,
    # so a payment is never counted twice and never decided differently.
    with (
        telemetry.current.redis_operation("decision_get", transport),
        telemetry.current.tracer.start_as_current_span("redis.decision.get"),
    ):
        stored = await redis.get(key)
    if stored is not None:
        return record_decision(CheckResponse.model_validate_json(stored))

    decision = await evaluate_rules(request, redis, settings, transport=transport)

    # NX: only the first decision is stored. If a concurrent request for the same payment stored first,
    # its decision wins, and both callers get the same answer.
    with (
        telemetry.current.redis_operation("decision_set", transport),
        telemetry.current.tracer.start_as_current_span("redis.decision.set"),
    ):
        saved = await redis.set(key, decision.model_dump_json(by_alias=True), nx=True, ex=settings.decision_ttl_seconds)
    if saved:
        return record_decision(decision)

    with (
        telemetry.current.redis_operation("decision_get", transport),
        telemetry.current.tracer.start_as_current_span("redis.decision.get"),
    ):
        stored = await redis.get(key)
    # None only if the winner's key is already gone (expired or deleted); then there is nothing to agree with.
    return record_decision(CheckResponse.model_validate_json(stored) if stored is not None else decision)


def record_decision(decision: CheckResponse) -> CheckResponse:
    telemetry.current.decisions.add(1, {"decision": decision.decision.value})
    return decision


async def evaluate_rules(
    request: CheckRequest, redis: Redis, settings: Settings, *, transport: str = "unknown"
) -> CheckResponse:
    low, high = settings.deny_merchants
    if low > 0 and low <= request.merchant_id <= high:
        # Test-only range for smoke: the bank approves, so the saga has an authorization to void.
        return CheckResponse(
            payment_id=request.payment_id,
            decision=Decision.DENY,
            score=1.0,
            reasons=["test_merchant"],
            model_version=RULES_VERSION,
        )

    with (
        telemetry.current.redis_operation("velocity", transport),
        telemetry.current.tracer.start_as_current_span("redis.velocity"),
    ):
        number_in_window = await count_payment(request, redis, settings)

    # The rules are hard limits, so the score is 0 or 1; a model will give values in between.
    if number_in_window > velocity_limit(request, settings):
        return CheckResponse(
            payment_id=request.payment_id,
            decision=Decision.DENY,
            score=1.0,
            reasons=["velocity"],
            model_version=RULES_VERSION,
        )

    return CheckResponse(
        payment_id=request.payment_id,
        decision=Decision.ALLOW,
        score=0.0,
        reasons=[],
        model_version=RULES_VERSION,
    )
