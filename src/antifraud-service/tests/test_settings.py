import pytest

from antifraud.settings import Settings


def test_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "ANTIFRAUD_REDIS_URL",
        "ANTIFRAUD_VELOCITY_LIMIT",
        "ANTIFRAUD_VELOCITY_WINDOW_SECONDS",
        "ANTIFRAUD_VELOCITY_TTL_SECONDS",
        "ANTIFRAUD_DECISION_TTL_SECONDS",
        "ANTIFRAUD_REDIS_TIMEOUT_MS",
        "ANTIFRAUD_MAX_IN_FLIGHT",
        "ANTIFRAUD_DENY_MERCHANTS",
    ):
        monkeypatch.delenv(name, raising=False)

    settings = Settings.from_env()

    assert settings.velocity_limit == 100
    assert settings.velocity_window_seconds == 60
    assert settings.velocity_ttl_seconds == 3600
    assert settings.decision_ttl_seconds == 3600
    assert settings.redis_timeout_ms == 20
    assert settings.max_in_flight == 8
    assert settings.deny_merchants == (0, 0)


def test_zero_in_flight_limit_turns_it_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTIFRAUD_MAX_IN_FLIGHT", "0")

    assert Settings.from_env().max_in_flight == 0


def test_zero_limit_is_allowed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTIFRAUD_VELOCITY_LIMIT", "0")

    assert Settings.from_env().velocity_limit == 0


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("ANTIFRAUD_VELOCITY_LIMIT", "-1"),
        ("ANTIFRAUD_VELOCITY_WINDOW_SECONDS", "0"),
        ("ANTIFRAUD_VELOCITY_TTL_SECONDS", "119"),  # less than two windows of 60 seconds
        ("ANTIFRAUD_DECISION_TTL_SECONDS", "0"),
        ("ANTIFRAUD_REDIS_TIMEOUT_MS", "0"),
        ("ANTIFRAUD_MAX_IN_FLIGHT", "-1"),
        ("ANTIFRAUD_DENY_MERCHANTS", "980000000"),
        ("ANTIFRAUD_DENY_MERCHANTS", "980099999-980000000"),
        ("ANTIFRAUD_DENY_MERCHANTS", "0-5"),
        ("ANTIFRAUD_DENY_MERCHANTS", "a-b"),
    ],
)
def test_wrong_value_fails_the_start(monkeypatch: pytest.MonkeyPatch, name: str, value: str) -> None:
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match=name):
        Settings.from_env()


def test_deny_merchants(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTIFRAUD_DENY_MERCHANTS", "981000000-981099999")

    assert Settings.from_env().deny_merchants == (981000000, 981099999)


def test_sentinels(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANTIFRAUD_REDIS_SENTINELS", "redis-0.redis:26379, redis-1.redis:26379")

    settings = Settings.from_env()

    assert settings.redis_sentinels == (("redis-0.redis", 26379), ("redis-1.redis", 26379))
    assert settings.redis_master == "mymaster"


def test_no_sentinels_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ANTIFRAUD_REDIS_SENTINELS", raising=False)

    assert Settings.from_env().redis_sentinels == ()


@pytest.mark.parametrize("value", ["redis-0.redis", "redis-0.redis:port", ":26379"])
def test_bad_sentinels(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("ANTIFRAUD_REDIS_SENTINELS", value)

    with pytest.raises(ValueError, match="ANTIFRAUD_REDIS_SENTINELS"):
        Settings.from_env()
