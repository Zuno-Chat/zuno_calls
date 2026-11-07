import json

import pytest
import pytest_twisted
from conftest import FakeModuleApi, as_api, authed

from zuno_calls import (
    CONFIG_PATH,
    LIVEKIT_TOKEN_PATH,
    REMOVE_PATH,
    SFU_PATH,
    TURN_PATH,
    ZunoCalls,
    discovery,
    removal,
)
from zuno_calls.backends.cloudflare import sfu, turn
from zuno_calls.backends.livekit import rooms, token
from zuno_calls.resource import ZunoResource

CLOUDFLARE = {
    "cloudflare": {"app_id": "a", "app_secret": "s", "turn_key_id": "k", "turn_api_token": "t"}
}
LIVEKIT = {"livekit": {"url": "wss://lk.test", "api_key": "k", "api_secret": "s"}}


def registered(config):
    api = FakeModuleApi()
    ZunoCalls(ZunoCalls.parse_config(config), as_api(api))
    return api, dict(api.registered)


def test_paths():
    assert CONFIG_PATH == "/_synapse/client/zuno/calls/config"
    assert SFU_PATH == "/_synapse/client/zuno/calls/cloudflare/sessions"
    assert TURN_PATH == "/_synapse/client/zuno/calls/cloudflare/turn/credentials"
    assert LIVEKIT_TOKEN_PATH == "/_synapse/client/zuno/calls/livekit/token"
    assert REMOVE_PATH == "/_synapse/client/zuno/calls/remove"
    paths = (CONFIG_PATH, SFU_PATH, TURN_PATH, LIVEKIT_TOKEN_PATH, REMOVE_PATH)
    # Leaves at disjoint prefixes.
    assert not any(a.startswith(b + "/") for a in paths for b in paths)


def test_cloudflare_registers_its_resources():
    api, by_path = registered(CLOUDFLARE)
    assert list(by_path) == [CONFIG_PATH, SFU_PATH, TURN_PATH, REMOVE_PATH]
    assert all(isinstance(r, ZunoResource) and r.isLeaf for r in by_path.values())
    config_res, sfu_res, turn_res, remove_res = by_path.values()
    # Synapse labels synapse_http_server_* by resource class name: one per route family.
    assert [type(r).__name__ for r in by_path.values()] == [
        "ConfigResource",
        "SFUResource",
        "TurnResource",
        "RemoveResource",
    ]
    assert config_res._routes == discovery.ROUTES and config_res._read_body is False
    assert sfu_res._routes == sfu.ROUTES
    assert turn_res._routes == turn.ROUTES and turn_res._read_body is False
    assert remove_res._routes == removal.ROUTES
    assert len({id(r._limiter) for r in by_path.values()}) == 1
    assert isinstance(sfu_res._handler, sfu.SFUHandler) and sfu_res._handler._cap._max == 6
    assert isinstance(remove_res._handler, removal.RemoveHandler)
    assert remove_res._handler._removals is sfu_res._handler._removals
    assert remove_res._handler._cut_offs == (sfu_res._handler.cut_off,)
    assert api.looping == [
        (sfu_res._handler.sweep, sfu.SWEEP_MS, "zuno_calls_sweep_cloudflare_sessions", True)
    ]


def test_livekit_registers_its_resources_and_none_of_cloudflares():
    api, by_path = registered({**LIVEKIT, "max_call_participants": 4})
    assert list(by_path) == [CONFIG_PATH, LIVEKIT_TOKEN_PATH, REMOVE_PATH]
    _, token_res, remove_res = by_path.values()
    assert type(token_res).__name__ == "LiveKitTokenResource"
    assert token_res._routes == token.ROUTES and token_res._read_body is False
    handler = token_res._handler
    assert isinstance(handler, token.TokenHandler) and handler._cap._max == 4
    assert remove_res._handler._removals is handler._removals
    (cut_off,) = remove_res._handler._cut_offs
    assert isinstance(cut_off.__self__, rooms.Rooms)
    assert api.looping == [
        (cut_off.__self__.sweep, rooms.SWEEP_MS, "zuno_calls_sweep_livekit_rooms", True)
    ]


def test_both_providers_share_one_cap_and_every_removal_reaches_both():
    _, by_path = registered({**CLOUDFLARE, **LIVEKIT, "provider": "livekit"})
    assert list(by_path) == [CONFIG_PATH, SFU_PATH, TURN_PATH, LIVEKIT_TOKEN_PATH, REMOVE_PATH]
    sfu_handler = by_path[SFU_PATH]._handler
    token_handler = by_path[LIVEKIT_TOKEN_PATH]._handler
    assert sfu_handler._cap is token_handler._cap
    assert sfu_handler._removals is token_handler._removals
    cut_offs = by_path[REMOVE_PATH]._handler._cut_offs
    assert cut_offs[0] == sfu_handler.cut_off
    assert isinstance(cut_offs[1].__self__, rooms.Rooms)


@pytest.mark.parametrize(
    "config, provider",
    [
        (CLOUDFLARE, "cloudflare"),
        (LIVEKIT, "livekit"),
        ({**CLOUDFLARE, **LIVEKIT, "provider": "cloudflare"}, "cloudflare"),
    ],
)
@pytest_twisted.ensureDeferred
async def test_config_names_the_provider(config, provider):
    _, by_path = registered(config)
    request = authed("GET", [], content_type=None)
    await by_path[CONFIG_PATH]._async_render(request)
    assert (request.code, request.response_headers["content-type"]) == (200, "application/json")
    assert json.loads(request.written) == {"provider": provider}


def test_without_a_provider_nothing_is_registered():
    api, by_path = registered({})
    assert (by_path, api.looping) == ({}, [])
