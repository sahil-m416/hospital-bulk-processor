import pytest

from app.config import Settings

DEPLOYMENT_ENV = (
    "VERCEL",
    "ALLOW_BACKGROUND",
    "RUN_DEADLINE_SECONDS",
    "UPSTASH_REDIS_REST_URL",
    "UPSTASH_REDIS_REST_TOKEN",
    "KV_REST_API_URL",
    "KV_REST_API_TOKEN",
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in DEPLOYMENT_ENV:
        monkeypatch.delenv(name, raising=False)


def test_defaults_suit_a_long_running_process() -> None:
    settings = Settings.from_env()

    assert (settings.uses_redis, settings.background_enabled, settings.run_deadline_seconds) == (False, True, None)


def test_on_vercel_state_goes_to_redis_background_is_off_and_runs_have_a_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("VERCEL", "1")
    monkeypatch.setenv("KV_REST_API_URL", "https://example.upstash.io")
    monkeypatch.setenv("KV_REST_API_TOKEN", "s3cret-token")

    settings = Settings.from_env()

    assert settings.uses_redis
    assert settings.redis_rest_url == "https://example.upstash.io"
    assert (settings.background_enabled, settings.run_deadline_seconds) == (False, 270.0)
    assert "s3cret-token" not in repr(settings)  # the token must never reach a log line


def test_explicit_values_win_over_the_vercel_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("VERCEL", "1")
    monkeypatch.setenv("ALLOW_BACKGROUND", "true")
    monkeypatch.setenv("RUN_DEADLINE_SECONDS", "45")
    monkeypatch.setenv("UPSTASH_REDIS_REST_URL", "https://preferred.upstash.io")
    monkeypatch.setenv("KV_REST_API_URL", "https://ignored.upstash.io")

    settings = Settings.from_env()

    assert (settings.background_enabled, settings.run_deadline_seconds) == (True, 45.0)
    assert settings.redis_rest_url == "https://preferred.upstash.io"
    assert not settings.uses_redis  # a URL without a token is not enough
