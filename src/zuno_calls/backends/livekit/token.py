from __future__ import annotations

import time
from collections.abc import Callable

from synapse.module_api.errors import Codes, SynapseError

from ...cap import CallCap
from ...config import LiveKitConfig
from ...removal import Removals, refusal
from ...resource import Call, Reply, Route, json_bytes, parse_place
from .access import grant
from .participants import Participants

ROUTES: tuple[Route, ...] = (("POST", ()),)
ROUTE = "livekit/token"


class TokenHandler:
    def __init__(
        self,
        cfg: LiveKitConfig,
        cap: CallCap,
        removals: Removals,
        participants: Participants,
        *,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._cfg = cfg
        self._cap = cap
        self._removals = removals
        self._participants = participants
        self._wall_clock = wall_clock

    async def __call__(self, call: Call) -> Reply:
        if "room_id" not in call.query or "call_id" not in call.query:
            raise SynapseError(400, "room_id and call_id are required", Codes.MISSING_PARAM)
        place = parse_place(call.query)
        await self._cap.take(place, call.user_id, ROUTE)
        try:
            identity = await self._participants.record(place, call.user_id, call.device_id)
            if self._removals.has(place, call.user_id):
                raise refusal(ROUTE)
        except BaseException:
            self._cap.release(place, call.user_id)
            raise
        video = {
            "room": self._participants.room(place),
            "roomJoin": True,
            "canPublish": True,
            "canSubscribe": True,
            "canPublishData": True,
        }
        token = grant(self._cfg, self._wall_clock(), video, sub=identity)
        return Reply(200, "application/json", json_bytes({"url": self._cfg.url, "token": token}))
