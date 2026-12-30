import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Read once at startup from environment variables; a wrong value fails the start."""

    redis_url: str
    velocity_limit: int  # at most this many payments of one standard merchant...
    velocity_window_seconds: int  # ...within this window
    # How long a decision is kept for idempotent repeats. They come from the request and from recovery, normally within
    # minutes; a day of decisions would take 1.2 GB of Redis at 50 checks a second (docs/redis.md).
    decision_ttl_seconds: int
    redis_timeout_ms: int  # a Redis call slower than this counts as Redis being down
    # Checks one worker process works on at once; one more gets 503 at once, without Redis (admission.py). 0: no limit.
    max_in_flight: int = 8
    # How long a merchant's counter and the marks of its payments live. Recovery may bring a payment long after its
    # window, and without the counter the merchant would get the whole limit of that window again.
    velocity_ttl_seconds: int = 3600
    redis_sentinels: tuple[tuple[str, int], ...] = ()  # if set, Redis is found through these Sentinels, not redis_url
    redis_master: str = "mymaster"  # the name the Sentinels know the master by
    grpc_bind: str = ""  # Empty on HTTP-only stands. Use an explicit interface when exposing the second listener.
    # Inclusive range always denied for smoke; (0, 0) means none. Test-only, like BANK_DECLINE_MERCHANTS.
    deny_merchants: tuple[int, int] = (0, 0)

    def __post_init__(self) -> None:
        # 0 is allowed on purpose: every payment is denied, which is how the saga's compensation is tested.
        if self.velocity_limit < 0:
            raise ValueError(f"ANTIFRAUD_VELOCITY_LIMIT must be 0 or more, got {self.velocity_limit}")
        if self.velocity_window_seconds < 1:
            raise ValueError(f"ANTIFRAUD_VELOCITY_WINDOW_SECONDS must be 1 or more, got {self.velocity_window_seconds}")
        if self.velocity_ttl_seconds < 2 * self.velocity_window_seconds:
            raise ValueError(
                "ANTIFRAUD_VELOCITY_TTL_SECONDS must be at least two windows "
                f"({2 * self.velocity_window_seconds}), got {self.velocity_ttl_seconds}"
            )
        if self.decision_ttl_seconds < 1:
            raise ValueError(f"ANTIFRAUD_DECISION_TTL_SECONDS must be 1 or more, got {self.decision_ttl_seconds}")
        if self.redis_timeout_ms < 1:
            raise ValueError(f"ANTIFRAUD_REDIS_TIMEOUT_MS must be 1 or more, got {self.redis_timeout_ms}")
        if self.max_in_flight < 0:
            raise ValueError(f"ANTIFRAUD_MAX_IN_FLIGHT must be 0 or more, got {self.max_in_flight}")
        low, high = self.deny_merchants
        if low < 0 or high < 0 or (low == 0) != (high == 0) or high < low:
            raise ValueError(f"ANTIFRAUD_DENY_MERCHANTS must be empty or FROM-TO with 0 < FROM <= TO, got {low}-{high}")

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            grpc_bind=os.environ.get("ANTIFRAUD_GRPC_BIND", ""),
            redis_url=os.environ.get("ANTIFRAUD_REDIS_URL", "redis://127.0.0.1:6379/0"),
            redis_sentinels=parse_sentinels(os.environ.get("ANTIFRAUD_REDIS_SENTINELS", "")),
            redis_master=os.environ.get("ANTIFRAUD_REDIS_MASTER", "mymaster"),
            velocity_limit=int(os.environ.get("ANTIFRAUD_VELOCITY_LIMIT", "100")),
            velocity_window_seconds=int(os.environ.get("ANTIFRAUD_VELOCITY_WINDOW_SECONDS", "60")),
            velocity_ttl_seconds=int(os.environ.get("ANTIFRAUD_VELOCITY_TTL_SECONDS", "3600")),
            decision_ttl_seconds=int(os.environ.get("ANTIFRAUD_DECISION_TTL_SECONDS", "3600")),
            redis_timeout_ms=int(os.environ.get("ANTIFRAUD_REDIS_TIMEOUT_MS", "20")),
            max_in_flight=int(os.environ.get("ANTIFRAUD_MAX_IN_FLIGHT", "8")),
            deny_merchants=parse_merchant_range(os.environ.get("ANTIFRAUD_DENY_MERCHANTS", "")),
        )


def parse_merchant_range(value: str) -> tuple[int, int]:
    """Parse "FROM-TO" into an inclusive tuple; an empty value gives (0, 0), no merchant."""
    if not value:
        return (0, 0)
    from_raw, separator, to_raw = value.partition("-")
    if not separator or not from_raw.isdigit() or not to_raw.isdigit():
        raise ValueError(f"ANTIFRAUD_DENY_MERCHANTS must be FROM-TO with positive merchant ids, got {value!r}")
    low, high = int(from_raw), int(to_raw)
    if low <= 0 or high < low:
        raise ValueError(f"ANTIFRAUD_DENY_MERCHANTS must be FROM-TO with 0 < FROM <= TO, got {value!r}")
    return (low, high)


def parse_sentinels(value: str) -> tuple[tuple[str, int], ...]:
    """Parse "host:port,host:port" into ((host, port), ...); an empty value gives ()."""
    sentinels = []
    for item in filter(None, (part.strip() for part in value.split(","))):
        host, separator, port = item.rpartition(":")
        if not separator or not host or not port.isdigit():
            raise ValueError(f"ANTIFRAUD_REDIS_SENTINELS must be host:port,host:port, got {value!r}")
        sentinels.append((host, int(port)))
    return tuple(sentinels)
