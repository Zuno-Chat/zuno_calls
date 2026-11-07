from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import Any

from synapse.module_api import ModuleApi
from synapse.module_api.errors import Codes, SynapseError

from .metrics import CALL_FULL
from .removal import Removals
from .resource import Place

# A joiner's m.call.member lands only after it has joined the media server and
# published, so each join holds a place in the call this long.
RESERVATION_SECONDS = 60.0
# Below this many calls a purge is not worth the scan.
_PURGE_FLOOR = 64


def memberships(content: Mapping[str, Any], call_id: str) -> list[Mapping[str, Any]]:
    entries = content.get("memberships")
    # Synapse may hand content over frozen, lists as tuples.
    if not isinstance(entries, (list, tuple)):
        return []
    return [m for m in entries if isinstance(m, Mapping) and m.get("call_id") == call_id]


def _live(content: Mapping[str, Any], call_id: str, now_ms: float) -> bool:
    return any(
        isinstance(m.get("expires_ts"), int) and m["expires_ts"] > now_ms
        for m in memberships(content, call_id)
    )


class CallCap:
    def __init__(
        self,
        api: ModuleApi,
        max_participants: int,
        removals: Removals,
        *,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._api = api
        self._max = max_participants
        self._removals = removals
        self._clock = clock
        self._wall_clock = wall_clock
        self._reservations: dict[Place, dict[str, float]] = {}
        self._purge_at = _PURGE_FLOOR

    async def take(self, place: Place, user_id: str, route: str) -> None:
        room_id, call_id = place
        state = await self._api.get_room_state(
            room_id, [("m.room.member", user_id), ("m.call.member", None)]
        )
        member = state.get(("m.room.member", user_id))
        if member is None or member.content.get("membership") != "join":
            raise SynapseError(403, "You are not in this room", Codes.FORBIDDEN)
        now_ms = self._wall_clock() * 1000
        in_call = {
            state_key
            for (event_type, state_key), event in state.items()
            if event_type == "m.call.member" and _live(event.content, call_id, now_ms)
        }
        await self._removals.admit(place, user_id, bool(in_call), route)

        # No await from here to the reservation: Twisted runs nothing else in
        # between, so two joins racing for the last place cannot both pass.
        now = self._clock()
        held = {
            user: taken
            for user, taken in self._reservations.get(place, {}).items()
            if now - taken < RESERVATION_SECONDS
        }
        # The caller never counts against themselves, so a rejoin always passes.
        if len((in_call | held.keys()) - {user_id}) >= self._max:
            CALL_FULL.inc()
            raise SynapseError(
                403,
                "This call is full",
                "IM.ZUNO.CALL_FULL",
                additional_fields={"max_participants": self._max},
            )
        held[user_id] = now
        self._reservations[place] = held
        self._maybe_purge(now)

    def release(self, place: Place | None, user_id: str) -> None:
        if place is None or place not in self._reservations:
            return
        held = self._reservations[place]
        held.pop(user_id, None)
        if not held:
            del self._reservations[place]

    def _maybe_purge(self, now: float) -> None:
        # As RateLimiter: once the map has doubled, drop calls whose every
        # reservation has expired.
        if len(self._reservations) < self._purge_at:
            return
        for place in [
            p
            for p, held in self._reservations.items()
            if all(now - taken >= RESERVATION_SECONDS for taken in held.values())
        ]:
            del self._reservations[place]
        self._purge_at = max(_PURGE_FLOOR, 2 * len(self._reservations))
