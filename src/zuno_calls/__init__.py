"""Synapse module: Zuno Chat's calls on Cloudflare Realtime or LiveKit, and call removal.

homeserver.yaml:

    modules:
      - module: zuno_calls.ZunoCalls
        config: {...}   # see docs/design.md
"""

from __future__ import annotations

from typing import Any

from synapse.module_api import ModuleApi

from . import discovery, removal
from .backends.cloudflare import sfu, turn
from .backends.livekit import rooms, token
from .backends.livekit.participants import Participants
from .cap import CallCap
from .config import CloudflareConfig, Config, LiveKitConfig, parse_config
from .ratelimit import RateLimiter
from .resource import ZunoResource
from .upstream import Upstream

# Leaves at disjoint prefixes: a leaf swallows every path below it, so none
# can sit under another. Removal is backend-neutral, so outside cloudflare/.
CONFIG_PATH = "/_synapse/client/zuno/calls/config"
SFU_PATH = "/_synapse/client/zuno/calls/cloudflare/sessions"
TURN_PATH = "/_synapse/client/zuno/calls/cloudflare/turn/credentials"
LIVEKIT_TOKEN_PATH = "/_synapse/client/zuno/calls/livekit/token"
REMOVE_PATH = "/_synapse/client/zuno/calls/remove"


# Synapse labels its per-request series (synapse_http_server_*) by resource
# class name, so each backend gets its own class and its own series.
class ConfigResource(ZunoResource):
    pass


class SFUResource(ZunoResource):
    pass


class TurnResource(ZunoResource):
    pass


class LiveKitTokenResource(ZunoResource):
    pass


class RemoveResource(ZunoResource):
    pass


class ZunoCalls:
    def __init__(self, config: Config, api: ModuleApi) -> None:
        if config.provider is None:
            return
        limiter = RateLimiter(config.rate_limit.per_second, config.rate_limit.burst)
        removals = removal.Removals(api)
        cap = CallCap(api, config.max_call_participants, removals)
        api.register_web_resource(
            CONFIG_PATH,
            ConfigResource(
                api,
                limiter,
                discovery.ConfigHandler(config.provider),
                routes=discovery.ROUTES,
                read_body=False,
            ),
        )
        cut_offs: list[removal.CutOff] = []
        if config.cloudflare is not None:
            cut_offs.append(_cloudflare(config.cloudflare, api, limiter, cap, removals))
        if config.livekit is not None:
            cut_offs.append(_livekit(config.livekit, api, limiter, cap, removals))
        api.register_web_resource(
            REMOVE_PATH,
            RemoveResource(
                api, limiter, removal.RemoveHandler(api, removals, cut_offs), routes=removal.ROUTES
            ),
        )

    @staticmethod
    def parse_config(config: dict[str, Any]) -> Config:
        return parse_config(config)


def _cloudflare(
    cfg: CloudflareConfig,
    api: ModuleApi,
    limiter: RateLimiter,
    cap: CallCap,
    removals: removal.Removals,
) -> removal.CutOff:
    upstream = Upstream(cfg.timeout)
    sfu_handler = sfu.SFUHandler(cfg, upstream, api, cap, removals)
    api.register_web_resource(SFU_PATH, SFUResource(api, limiter, sfu_handler, routes=sfu.ROUTES))
    api.looping_background_call(
        sfu_handler.sweep,
        sfu.SWEEP_MS,
        desc="zuno_calls_sweep_cloudflare_sessions",
        run_on_all_instances=True,
    )
    api.register_web_resource(
        TURN_PATH,
        TurnResource(
            api, limiter, turn.TurnHandler(cfg, upstream), routes=turn.ROUTES, read_body=False
        ),
    )
    return sfu_handler.cut_off


def _livekit(
    cfg: LiveKitConfig,
    api: ModuleApi,
    limiter: RateLimiter,
    cap: CallCap,
    removals: removal.Removals,
) -> removal.CutOff:
    participants = Participants(api)
    api.register_web_resource(
        LIVEKIT_TOKEN_PATH,
        LiveKitTokenResource(
            api,
            limiter,
            token.TokenHandler(cfg, cap, removals, participants),
            routes=token.ROUTES,
            read_body=False,
        ),
    )
    livekit_rooms = rooms.Rooms(cfg, Upstream(rooms.TIMEOUT), api, participants, removals)
    api.looping_background_call(
        livekit_rooms.sweep,
        rooms.SWEEP_MS,
        desc="zuno_calls_sweep_livekit_rooms",
        run_on_all_instances=True,
    )
    return livekit_rooms.cut_off
