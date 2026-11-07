from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Any

from synapse.module_api import ModuleApi, make_deferred_yieldable, run_in_background
from twisted.internet import defer

from ...cap import RESERVATION_SECONDS, memberships
from ...config import LiveKitConfig
from ...removal import CutOffFailed, Removals
from ...resource import Place, json_bytes, json_object
from ...upstream import SAFE_RETRY, Upstream, UpstreamResponse, UpstreamUnavailable
from .access import grant
from .participants import Minted, Participants

TIMEOUT = 5.0
SWEEP_MS = 30_000


class Rooms:
    def __init__(
        self,
        cfg: LiveKitConfig,
        upstream: Upstream,
        api: ModuleApi,
        participants: Participants,
        removals: Removals,
        *,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._cfg = cfg
        self._prefix = f"{cfg.api_url}/twirp/livekit.RoomService"
        self._upstream = upstream
        self._api = api
        self._participants = participants
        self._removals = removals
        self._wall_clock = wall_clock

    async def cut_off(self, place: Place, user_id: str) -> None:
        identities = await self._participants.identities(place, user_id)
        if not await self._remove(self._participants.room(place), identities):
            raise CutOffFailed()

    async def sweep(self) -> None:
        if not self._participants.loaded:
            return
        await self._removals.load()
        for room in await self._listed("ListRooms", {}, {"roomList": True}, "rooms"):
            name = room.get("name")
            if isinstance(name, str):
                await self._sweep_room(name)

    async def _sweep_room(self, room: str) -> None:
        call = await self._participants.in_room(room)
        if call is None:
            return
        place, minted = call
        admin = {"room": room, "roomAdmin": True}
        connected = await self._listed("ListParticipants", {"room": room}, admin, "participants")
        present = {p.get("identity") for p in connected}
        identities = [i for i in minted if i in present]
        if not identities:
            return
        state = await self._api.get_room_state(place[0], [("m.call.member", None)])
        announced = {
            state_key
            for (event_type, state_key), event in state.items()
            if event_type == "m.call.member" and memberships(event.content, place[1])
        }
        strays = [i for i in identities if self._stray(place, minted, i, announced)]
        await self._remove(room, strays)

    def _stray(self, place: Place, minted: Minted, identity: str, announced: set[str]) -> bool:
        user_id, minted_at = minted[identity]
        if self._removals.has(place, user_id):
            return True
        unannounced_ms = self._wall_clock() * 1000 - minted_at
        return user_id not in announced and unannounced_ms >= RESERVATION_SECONDS * 1000

    async def _remove(self, room: str, identities: list[str]) -> bool:
        removed = await make_deferred_yieldable(
            defer.gatherResults(
                [run_in_background(self._removed, room, i) for i in identities],
                consumeErrors=True,
            )
        )
        return all(removed)

    async def _removed(self, room: str, identity: str) -> bool:
        admin = {"room": room, "roomAdmin": True}
        response = await self._call(
            "RemoveParticipant", {"room": room, "identity": identity}, admin
        )
        if response is None:
            return False
        not_found = (json_object(response.body) or {}).get("code") == "not_found"
        return 200 <= response.status < 300 or (response.status == 404 and not_found)

    async def _listed(
        self, method: str, content: Mapping[str, Any], video: Mapping[str, Any], key: str
    ) -> list[dict[str, Any]]:
        response = await self._call(method, content, video)
        if response is None or not 200 <= response.status < 300:
            return []
        listed = (json_object(response.body) or {}).get(key, [])
        return (
            [item for item in listed if isinstance(item, dict)] if isinstance(listed, list) else []
        )

    async def _call(
        self, method: str, content: Mapping[str, Any], video: Mapping[str, Any]
    ) -> UpstreamResponse | None:
        token = grant(self._cfg, self._wall_clock(), video)
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        try:
            return await self._upstream.request(
                "POST",
                f"{self._prefix}/{method}",
                headers,
                json_bytes(content),
                api="livekit",
                retry=SAFE_RETRY,
            )
        except UpstreamUnavailable:
            return None
