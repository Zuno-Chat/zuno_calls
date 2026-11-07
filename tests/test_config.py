import pytest
from synapse.module_api.errors import ConfigError

from zuno_calls.config import DEFAULT_BASE_URL, parse_config, parse_duration

FULL = {
    "cloudflare": {
        "app_id": "app",
        "app_secret": "s3cret",
        "turn_key_id": "key",
        "turn_api_token": "t0ken",
    }
}


def test_minimal_inline_config_and_defaults():
    cfg = parse_config(FULL)
    cf = cfg.cloudflare
    assert cf is not None
    assert (cf.app_id, cf.app_secret, cf.turn_key_id, cf.turn_api_token) == (
        "app",
        "s3cret",
        "key",
        "t0ken",
    )
    assert cf.base_url == DEFAULT_BASE_URL
    assert cf.turn_credential_ttl == 7200.0
    assert cf.timeout == 10.0
    assert cf.turn_timeout == 5.0
    assert (cfg.rate_limit.per_second, cfg.rate_limit.burst) == (5.0, 10)
    assert cfg.max_call_participants == 6


def test_no_cloudflare_section_registers_nothing():
    cfg = parse_config({})
    assert cfg.cloudflare is None
    assert cfg.rate_limit.burst == 10
    assert parse_config(None).cloudflare is None


def test_secrets_from_files_drop_one_trailing_newline(tmp_path):
    (tmp_path / "secret").write_text("s3cret\n")
    (tmp_path / "token").write_text("t0ken\n\n")
    cfg = parse_config(
        {
            "cloudflare": {
                "app_id": "app",
                "app_secret_path": str(tmp_path / "secret"),
                "turn_key_id": "key",
                "turn_api_token_path": str(tmp_path / "token"),
            }
        }
    )
    assert cfg.cloudflare is not None
    assert cfg.cloudflare.app_secret == "s3cret"
    assert cfg.cloudflare.turn_api_token == "t0ken\n"


def test_secret_file_with_invalid_utf8(tmp_path):
    (tmp_path / "secret").write_bytes(b"\xff\xfe")
    with pytest.raises(ConfigError) as exc:
        parse_config(
            {
                "cloudflare": {
                    "app_id": "app",
                    "app_secret_path": str(tmp_path / "secret"),
                    "turn_key_id": "key",
                    "turn_api_token": "t0ken",
                }
            }
        )
    message = str(exc.value)
    assert "app_secret_path" in message


def test_secret_file_holding_only_a_newline_is_empty(tmp_path):
    # What `echo "$UNSET" > file` writes.
    (tmp_path / "secret").write_text("\n")
    secret_path = str(tmp_path / "secret")
    with pytest.raises(ConfigError, match="app_secret_path: .* is empty"):
        parse_config(
            {
                "cloudflare": {
                    **FULL["cloudflare"],
                    "app_secret": None,
                    "app_secret_path": secret_path,
                }
            }
        )


def test_overrides_are_parsed():
    cfg = parse_config(
        {
            **FULL,
            "cloudflare": {
                **FULL["cloudflare"],
                "base_url": "https://cf.test/",
                "turn_credential_ttl": "30m",
                "timeout": 3,
                "turn_timeout": "2500ms",
            },
            "rate_limit": {"per_second": 0.5, "burst": 2},
            "max_call_participants": 8,
        }
    )
    assert cfg.cloudflare is not None
    assert cfg.cloudflare.base_url == "https://cf.test"
    assert cfg.cloudflare.turn_credential_ttl == 1800.0
    assert cfg.cloudflare.timeout == 3.0
    assert cfg.cloudflare.turn_timeout == 2.5
    assert (cfg.rate_limit.per_second, cfg.rate_limit.burst) == (0.5, 2)
    assert cfg.max_call_participants == 8


@pytest.mark.parametrize("bad", [0, -1, "6", True, 6.0, None])
def test_max_call_participants_is_refused_with_every_other_problem(bad):
    with pytest.raises(ConfigError) as exc:
        parse_config({**FULL, "max_call_participants": bad, "rate_limit": {"burst": 0}})
    message = str(exc.value)
    assert "max_call_participants must be an integer of at least 1" in message
    assert "burst" in message


@pytest.mark.parametrize(
    "bad, fragments",
    [
        (
            {"cloudflare": {**FULL["cloudflare"], "app_secret_path": "/x"}},
            ["exactly one of app_secret"],
        ),
        (
            {"cloudflare": {k: v for k, v in FULL["cloudflare"].items() if k != "turn_api_token"}},
            ["turn_api_token"],
        ),
        (
            {
                "cloudflare": {
                    **FULL["cloudflare"],
                    "app_secret_path": "/nonexistent/x",
                    "app_secret": None,
                }
            },
            ["app_secret_path"],
        ),
        ({"cloudflare": {**FULL["cloudflare"], "app_id": ""}}, ["app_id"]),
        ({"cloudflare": {**FULL["cloudflare"], "timeout": "soon"}}, ["timeout"]),
        ({"cloudflare": {**FULL["cloudflare"], "turn_timeout": 0}}, ["turn_timeout"]),
        ({"cloudflare": {**FULL["cloudflare"], "turn_credential_ttl": 0}}, ["turn_credential_ttl"]),
        ({"cloudflare": {**FULL["cloudflare"], "base_url": "cf.test"}}, ["base_url"]),
        ({"cloudflare": {**FULL["cloudflare"], "base_url": "https://"}}, ["base_url"]),
        ({**FULL, "rate_limit": {"per_second": 0, "burst": 0}}, ["per_second", "burst"]),
        ({**FULL, "rate_limit": {"per_second": float("nan")}}, ["per_second"]),
        ({"cloudflare": {**FULL["cloudflare"], "timeout": float("nan")}}, ["timeout"]),
        ({**FULL, "bogus": 1, "rate_limit": {"nope": 1}}, ["'bogus'", "'nope'"]),
        ({"cloudflare": {**FULL["cloudflare"], "extra": 1}}, ["'extra'"]),
        ({"cloudflare": "nope"}, ["cloudflare must be a map"]),
    ],
)
def test_every_problem_is_reported(bad, fragments):
    with pytest.raises(ConfigError) as exc:
        parse_config(bad)
    message = str(exc.value)
    assert message.startswith("zuno_calls: ")
    for fragment in fragments:
        assert fragment in message


def test_non_map_config_is_rejected():
    with pytest.raises(ConfigError):
        parse_config([1])


@pytest.mark.parametrize(
    "value, seconds",
    [
        (5, 5.0),
        (2.5, 2.5),
        ("500ms", 0.5),
        ("10s", 10.0),
        ("2m", 120.0),
        ("2h", 7200.0),
        ("1d", 86400.0),
        (" 7 ", 7.0),
    ],
)
def test_parse_duration(value, seconds):
    assert parse_duration(value) == seconds


@pytest.mark.parametrize(
    "value", ["", "abc", "-1s", "1w", True, None, -1, float("nan"), float("inf")]
)
def test_parse_duration_rejects(value):
    with pytest.raises(ValueError):
        parse_duration(value)


LIVEKIT = {"livekit": {"url": "wss://lk.test", "api_key": "key", "api_secret": "s3cret"}}


def test_a_livekit_section_and_its_defaults():
    cfg = parse_config(LIVEKIT)
    lk = cfg.livekit
    assert lk is not None
    assert (lk.url, lk.api_key, lk.api_secret, lk.api_url) == (
        "wss://lk.test",
        "key",
        "s3cret",
        "https://lk.test",
    )
    assert (cfg.cloudflare, cfg.provider) == (None, "livekit")


def test_livekit_overrides_and_its_secret_from_a_file(tmp_path):
    (tmp_path / "secret").write_text("s3cret\n")
    cfg = parse_config(
        {
            "livekit": {
                "url": "wss://lk.test/rtc/",
                "api_key": "key",
                "api_secret_path": str(tmp_path / "secret"),
                "api_url": "http://livekit:7880/",
            }
        }
    )
    assert cfg.livekit is not None
    assert (cfg.livekit.url, cfg.livekit.api_secret, cfg.livekit.api_url) == (
        "wss://lk.test/rtc",
        "s3cret",
        "http://livekit:7880",
    )


def test_the_provider_is_the_only_section_configured():
    assert parse_config(FULL).provider == "cloudflare"
    assert parse_config(LIVEKIT).provider == "livekit"
    assert parse_config({}).provider is None
    assert parse_config({**FULL, "provider": "cloudflare"}).provider == "cloudflare"


@pytest.mark.parametrize("provider", ["cloudflare", "livekit"])
def test_with_both_sections_the_provider_setting_picks_one(provider):
    cfg = parse_config({**FULL, **LIVEKIT, "provider": provider})
    assert cfg.provider == provider
    assert cfg.cloudflare is not None and cfg.livekit is not None


@pytest.mark.parametrize(
    "bad, fragments",
    [
        ({**FULL, **LIVEKIT}, ["provider must name cloudflare or livekit"]),
        ({**FULL, "provider": "livekit"}, ["provider livekit has no livekit section"]),
        ({"provider": "cloudflare"}, ["provider cloudflare has no cloudflare section"]),
        ({**FULL, "provider": "jitsi"}, ["provider must be cloudflare or livekit"]),
        ({"livekit": {**LIVEKIT["livekit"], "url": "https://lk.test"}}, ["livekit: url"]),
        ({"livekit": {**LIVEKIT["livekit"], "url": "ws://lk.test"}}, ["livekit: url"]),
        ({"livekit": {**LIVEKIT["livekit"], "url": "wss://"}}, ["livekit: url"]),
        ({"livekit": {**LIVEKIT["livekit"], "api_url": "lk.test"}}, ["livekit: api_url"]),
        ({"livekit": {**LIVEKIT["livekit"], "api_key": ""}}, ["livekit: api_key"]),
        (
            {"livekit": {**LIVEKIT["livekit"], "api_secret_path": "/x"}},
            ["livekit: set exactly one of api_secret and api_secret_path"],
        ),
        ({"livekit": {**LIVEKIT["livekit"], "extra": 1}}, ["livekit: unknown key 'extra'"]),
        ({"livekit": "nope"}, ["livekit must be a map"]),
    ],
)
def test_every_livekit_and_provider_problem_is_reported(bad, fragments):
    with pytest.raises(ConfigError) as exc:
        parse_config(bad)
    message = str(exc.value)
    for fragment in fragments:
        assert fragment in message
