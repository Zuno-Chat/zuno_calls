from __future__ import annotations

import hashlib
import hmac
import json
import secrets
import time
from collections.abc import Callable
from typing import Any

from synapse.module_api import ModuleApi

from ...resource import Place
from ...store import MAX_AGE_MS, first_read
from .access import b64url

_KEY_TABLE = """CREATE TABLE IF NOT EXISTS zuno_calls_livekit_pseudonym_key (
    id SMALLINT NOT NULL PRIMARY KEY,
    pseudonym_key TEXT NOT NULL
)"""
_TABLE = """CREATE TABLE IF NOT EXISTS zuno_calls_livekit_participants (
    room_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    room TEXT NOT NULL,
    identity TEXT NOT NULL,
    minted_at BIGINT NOT NULL,
    PRIMARY KEY (room_id, call_id, user_id, device_id)
)"""
_ROOM_INDEX = """CREATE INDEX IF NOT EXISTS zuno_calls_livekit_participants_room
    ON zuno_calls_livekit_participants (room)"""

Minted = dict[str, tuple[str, int]]


def _load(txn: Any, fresh_key: str, oldest: int) -> str:
    txn.execute(_KEY_TABLE)
    txn.execute(
        "INSERT INTO zuno_calls_livekit_pseudonym_key (id, pseudonym_key) VALUES (1, ?)"
        " ON CONFLICT DO NOTHING",
        (fresh_key,),
    )
    txn.execute("SELECT pseudonym_key FROM zuno_calls_livekit_pseudonym_key WHERE id = 1")
    row = txn.fetchone()
    if row is None:
        raise RuntimeError("zuno_calls_livekit_pseudonym_key has no key")
    txn.execute(_TABLE)
    txn.execute(_ROOM_INDEX)
    txn.execute("DELETE FROM zuno_calls_livekit_participants WHERE minted_at < ?", (oldest,))
    return str(row[0])


def _record(
    txn: Any, place: Place, user_id: str, device_id: str, room: str, identity: str, now: int
) -> None:
    txn.execute(
        "INSERT INTO zuno_calls_livekit_participants"
        " (room_id, call_id, user_id, device_id, room, identity, minted_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?)"
        " ON CONFLICT (room_id, call_id, user_id, device_id) DO UPDATE SET"
        " room = excluded.room, identity = excluded.identity, minted_at = excluded.minted_at",
        (*place, user_id, device_id, room, identity, now),
    )


def _identities(txn: Any, place: Place, user_id: str) -> list[str]:
    txn.execute(
        "SELECT identity FROM zuno_calls_livekit_participants"
        " WHERE room_id = ? AND call_id = ? AND user_id = ?",
        (*place, user_id),
    )
    return [str(row[0]) for row in txn.fetchall()]


def _in_room(txn: Any, room: str) -> list[tuple[str, str, str, str, int]]:
    txn.execute(
        "SELECT room_id, call_id, user_id, identity, minted_at"
        " FROM zuno_calls_livekit_participants WHERE room = ?",
        (room,),
    )
    return list(txn.fetchall())


class Participants:
    def __init__(self, api: ModuleApi, *, wall_clock: Callable[[], float] = time.time) -> None:
        self._api = api
        self._wall_clock = wall_clock
        self._key: bytes | None = None

    async def load(self) -> None:
        if self._key is not None:
            return
        oldest = int(self._wall_clock() * 1000) - MAX_AGE_MS
        key = await first_read(
            self._api, "zuno_calls_load_livekit_participants", _load, secrets.token_hex(32), oldest
        )
        self._key = key.encode("ascii")

    @property
    def loaded(self) -> bool:
        return self._key is not None

    def room(self, place: Place) -> str:
        return self._pseudonym("room", *place)

    async def record(self, place: Place, user_id: str, device_id: str | None) -> str:
        await self.load()
        device = device_id or ""
        identity = self._pseudonym("identity", *place, user_id, device)
        now = int(self._wall_clock() * 1000)
        await self._api.run_db_interaction(
            "zuno_calls_record_livekit_participant",
            _record,
            place,
            user_id,
            device,
            self.room(place),
            identity,
            now,
        )
        return identity

    async def identities(self, place: Place, user_id: str) -> list[str]:
        await self.load()
        return await self._api.run_db_interaction(
            "zuno_calls_livekit_identities", _identities, place, user_id
        )

    async def in_room(self, room: str) -> tuple[Place, Minted] | None:
        await self.load()
        rows = await self._api.run_db_interaction("zuno_calls_livekit_in_room", _in_room, room)
        if not rows:
            return None
        room_id, call_id = rows[0][0], rows[0][1]
        return (room_id, call_id), {identity: (user, at) for _, _, user, identity, at in rows}

    def _pseudonym(self, *parts: str) -> str:
        if self._key is None:
            raise RuntimeError("Participants.load() has not run")
        digest = hmac.new(self._key, json.dumps(parts).encode(), hashlib.sha256).digest()
        return b64url(digest[:16])
