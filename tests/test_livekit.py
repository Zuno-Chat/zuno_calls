import base64
import hashlib
import hmac
import json
import re
from dataclasses import dataclass
from typing import Any

import pytest
import pytest_twisted
from conftest import (
    FakeEvent,
    FakeModuleApi,
    FakeUpstream,
    as_api,
    as_upstream,
    expect_error,
    sample,
)
from synapse.module_api.errors import Codes, SynapseError
from twisted.internet.defer import Deferred, ensureDeferred

from zuno_calls.backends.cloudflare.sfu import SFUHandler
from zuno_calls.backends.livekit.participants import Participants
from zuno_calls.backends.livekit.rooms import Rooms
from zuno_calls.backends.livekit.token import ROUTES, TokenHandler
from zuno_calls.cap import CallCap
from zuno_calls.config import CloudflareConfig, LiveKitConfig
from zuno_calls.removal import Removals, RemoveHandler
from zuno_calls.resource import Call, match
from zuno_calls.upstream import UpstreamResponse, UpstreamUnavailable

CFG = LiveKitConfig(
    url="wss://lk.test", api_key="KEY", api_secret="SECRET", api_url="https://lk.test"
)
ALICE = "@alice:zuno.chat"
BOB = "@bob:zuno.chat"
CAROL = "@carol:zuno.chat"
MOD = "@mod:zuno.chat"
ROOM = "!room:zuno.chat"
CALL_ID = "c1"
PLACE = (ROOM, CALL_ID)
IN_CALL = {"room_id": ROOM, "call_id": CALL_ID}
NOW_MS = 1_800_000_000_000
LIVE = NOW_MS + 60_000
REMOVE_URL = "https://lk.test/twirp/livekit.RoomService/RemoveParticipant"
NOT_FOUND = (404, "application/json", b'{"code":"not_found","msg":"participant not found"}')


@dataclass
class LiveKit:
    api: FakeModuleApi
    upstream: FakeUpstream
    removals: Removals
    cap: CallCap
    participants: Participants
    token: TokenHandler
    rooms: Rooms

    def remover(self) -> RemoveHandler:
        return RemoveHandler(as_api(self.api), self.removals, [self.rooms.cut_off])


def make(api=None, cap=6, now_ms: float = NOW_MS) -> LiveKit:
    fake = api or FakeModuleApi()
    upstream = FakeUpstream()

    def wall_clock() -> float:
        return now_ms / 1000

    removals = Removals(as_api(fake), wall_clock=wall_clock)
    call_cap = CallCap(as_api(fake), cap, removals, clock=lambda: 0.0, wall_clock=wall_clock)
    participants = Participants(as_api(fake), wall_clock=wall_clock)
    token = TokenHandler(CFG, call_cap, removals, participants, wall_clock=wall_clock)
    rooms = Rooms(
        CFG, as_upstream(upstream), as_api(fake), participants, removals, wall_clock=wall_clock
    )
    return LiveKit(fake, upstream, removals, call_cap, participants, token, rooms)


def room(*members):
    api = FakeModuleApi()
    users = (ALICE, BOB, CAROL, MOD, *members)
    api.rooms[ROOM] = {("m.room.member", u): FakeEvent({"membership": "join"}) for u in users}
    api.rooms[ROOM][("m.room.create", "")] = FakeEvent({"creator": MOD}, sender=MOD)
    api.rooms[ROOM][("m.room.power_levels", "")] = FakeEvent({"users": {MOD: 50}})
    return api


def in_call(api, user):
    membership = {"call_id": CALL_ID, "device_id": "D", "expires_ts": LIVE}
    api.rooms[ROOM][("m.call.member", user)] = FakeEvent({"memberships": [membership]})


def mint(user=ALICE, device="DEV1", query=IN_CALL):
    return Call("POST", (), None, b"", user, device, query)


def removal(user=ALICE):
    body = json.dumps({"user_id": user}).encode()
    return Call("POST", (), "application/json", body, MOD, "D", IN_CALL)


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def claims(token: str, secret: str = "SECRET") -> dict[str, Any]:
    header, payload, signature = token.split(".")
    signed = hmac.new(secret.encode(), f"{header}.{payload}".encode(), hashlib.sha256).digest()
    assert _unb64(signature) == signed
    assert json.loads(_unb64(header)) == {"alg": "HS256", "typ": "JWT"}
    content: dict[str, Any] = json.loads(_unb64(payload))
    return content


async def identity_of(lk: LiveKit, user=ALICE, device="DEV1", query=IN_CALL) -> str:
    reply = await lk.token(mint(user, device, query))
    sub: str = claims(json.loads(reply.body)["token"])["sub"]
    return sub


def removals_sent(upstream: FakeUpstream) -> list[dict[str, Any]]:
    assert all(c["url"] == REMOVE_URL for c in upstream.calls)
    return [json.loads(c["body"]) for c in upstream.calls]


def test_the_route_is_a_post_with_no_path():
    assert ROUTES == (("POST", ()),)
    assert match(ROUTES, "POST", ())
    assert not match(ROUTES, "GET", ())


@pytest_twisted.ensureDeferred
async def test_a_member_gets_a_token_to_join_publish_and_subscribe():
    lk = make(room())
    reply = await lk.token(mint())
    assert (reply.status, reply.content_type) == (200, "application/json")
    answer = json.loads(reply.body)
    assert set(answer) == {"url", "token"} and answer["url"] == "wss://lk.test"
    granted = claims(answer["token"])
    assert set(granted) == {"iss", "sub", "exp", "video"}
    assert (granted["iss"], granted["exp"]) == ("KEY", NOW_MS // 1000 + 60)
    assert granted["video"] == {
        "room": lk.participants.room(PLACE),
        "roomJoin": True,
        "canPublish": True,
        "canSubscribe": True,
        "canPublishData": True,
    }
    assert lk.upstream.calls == []


@pytest.mark.parametrize("query", [{}, {"room_id": ROOM}, {"call_id": CALL_ID}])
@pytest_twisted.ensureDeferred
async def test_a_token_without_room_or_call_is_400(query):
    await expect_error(make(room()).token, mint(query=query), 400, Codes.MISSING_PARAM)


@pytest.mark.parametrize(
    "query", [{"room_id": "room:zuno.chat", "call_id": CALL_ID}, {"room_id": ROOM, "call_id": ""}]
)
@pytest_twisted.ensureDeferred
async def test_a_bad_room_or_call_id_is_400(query):
    await expect_error(make(room()).token, mint(query=query), 400, Codes.INVALID_PARAM)


@pytest_twisted.ensureDeferred
async def test_someone_not_in_the_room_is_403():
    lk = make(room())
    await expect_error(lk.token, mint("@eve:zuno.chat"), 403, Codes.FORBIDDEN)


@pytest_twisted.ensureDeferred
async def test_a_full_call_is_refused():
    api = room()
    in_call(api, BOB)
    lk = make(api, cap=1)
    before = sample("zuno_calls_call_full_total")
    with pytest.raises(SynapseError) as exc:
        await lk.token(mint())
    assert (exc.value.code, exc.value.errcode) == (403, "IM.ZUNO.CALL_FULL")
    assert exc.value.error_dict(None)["max_participants"] == 1
    assert sample("zuno_calls_call_full_total") - before == 1


@pytest_twisted.ensureDeferred
async def test_a_member_already_in_a_full_call_gets_a_token():
    api = room()
    in_call(api, ALICE)
    in_call(api, BOB)
    lk = make(api, cap=2)
    assert (await lk.token(mint())).status == 200


@pytest_twisted.ensureDeferred
async def test_the_same_device_asking_twice_is_counted_once():
    lk = make(room(), cap=2)
    first = await identity_of(lk)
    assert await identity_of(lk) == first
    assert (await lk.token(mint(BOB))).status == 200
    await expect_error(lk.token, mint(CAROL), 403, "IM.ZUNO.CALL_FULL")


@pytest_twisted.ensureDeferred
async def test_a_removed_member_is_refused():
    lk = make(room())
    await lk.removals.add(PLACE, ALICE, MOD)
    in_call(lk.api, BOB)
    before = sample("zuno_calls_removed_refusals_total", route="livekit/token", scope="request")
    await expect_error(lk.token, mint(), 403, "IM.ZUNO.CALL_REMOVED")
    after = sample("zuno_calls_removed_refusals_total", route="livekit/token", scope="request")
    assert after - before == 1
    assert await lk.participants.identities(PLACE, ALICE) == []


@pytest_twisted.ensureDeferred
async def test_a_removal_landing_during_the_mint_refuses_it_and_frees_the_place():
    class Gated(FakeModuleApi):
        gate: Deferred[None] = Deferred()

        async def run_db_interaction(self, desc, func, *args):
            if desc == "zuno_calls_record_livekit_participant":
                await self.gate
            return await super().run_db_interaction(desc, func, *args)

    api = Gated()
    api.rooms = room().rooms
    in_call(api, CAROL)
    lk = make(api, cap=2)
    minting = ensureDeferred(lk.token(mint()))
    await lk.removals.add(PLACE, ALICE, MOD)
    api.gate.callback(None)
    with pytest.raises(SynapseError) as exc:
        await minting
    assert (exc.value.code, exc.value.errcode) == (403, "IM.ZUNO.CALL_REMOVED")
    assert (await lk.token(mint(BOB))).status == 200


@pytest_twisted.ensureDeferred
async def test_two_devices_get_two_identities_each_stable_in_the_call():
    lk = make(room())
    one, two = await identity_of(lk, device="DEV1"), await identity_of(lk, device="DEV2")
    assert one != two
    assert await identity_of(lk, device="DEV1") == one
    assert sorted(await lk.participants.identities(PLACE, ALICE)) == sorted([one, two])


@pytest_twisted.ensureDeferred
async def test_room_and_identity_carry_no_matrix_id_and_differ_between_calls():
    lk = make(room())
    names = [
        await identity_of(lk),
        await identity_of(lk, query={"room_id": ROOM, "call_id": "c2"}),
        lk.participants.room(PLACE),
        lk.participants.room((ROOM, "c2")),
    ]
    assert len(set(names)) == 4
    assert all(re.fullmatch(r"[A-Za-z0-9_-]{22}", name) for name in names)


@pytest_twisted.ensureDeferred
async def test_names_survive_a_restart():
    api = room()
    lk = make(api)
    identity = await identity_of(lk)
    restarted = make(api)
    assert await identity_of(restarted) == identity
    assert restarted.participants.room(PLACE) == lk.participants.room(PLACE)
    assert await identity_of(make(room())) != identity


@pytest_twisted.ensureDeferred
async def test_a_record_past_the_maximum_age_goes_on_load():
    api = room()
    lk = make(api)
    await identity_of(lk)
    late = make(api, now_ms=NOW_MS + 7 * 86_400_000 + 1000)
    await late.participants.load()
    assert await late.participants.identities(PLACE, ALICE) == []


@pytest_twisted.ensureDeferred
async def test_cloudflare_and_livekit_joins_share_one_cap():
    api = room()
    lk = make(api, cap=1)
    cloudflare = CloudflareConfig(app_id="A", app_secret="S", turn_key_id="K", turn_api_token="T")
    upstream = FakeUpstream()
    sfu = SFUHandler(
        cloudflare,
        as_upstream(upstream),
        as_api(api),
        lk.cap,
        lk.removals,
        wall_clock=lambda: NOW_MS / 1000,
    )
    upstream.reply(201, "application/json", b'{"sessionId":"s1"}')
    await sfu(Call("POST", ("new",), "application/json", b"{}", ALICE, "DEV1", IN_CALL))
    await expect_error(lk.token, mint(BOB), 403, "IM.ZUNO.CALL_FULL")
    assert (await lk.token(mint(ALICE))).status == 200


@pytest_twisted.ensureDeferred
async def test_a_removal_removes_every_participant_of_the_person():
    lk = make(room())
    one, two = await identity_of(lk, device="DEV1"), await identity_of(lk, device="DEV2")
    await identity_of(lk, BOB)
    lk.upstream.reply(200, "application/json", b"{}")
    lk.upstream.reply(*NOT_FOUND)
    assert (await lk.remover()(removal())).status == 200
    livekit_room = lk.participants.room(PLACE)
    assert sorted(removals_sent(lk.upstream), key=lambda b: b["identity"]) == sorted(
        [{"room": livekit_room, "identity": one}, {"room": livekit_room, "identity": two}],
        key=lambda b: b["identity"],
    )
    sent = lk.upstream.calls[0]
    assert (sent["method"], sent["api"], sent["retry"].retries) == ("POST", "livekit", 2)
    assert sent["headers"]["Content-Type"] == "application/json"
    admin = claims(sent["headers"]["Authorization"].removeprefix("Bearer "))
    assert admin == {
        "iss": "KEY",
        "exp": NOW_MS // 1000 + 60,
        "video": {"room": livekit_room, "roomAdmin": True},
    }


@pytest_twisted.ensureDeferred
async def test_someone_who_never_joined_on_livekit_costs_no_request():
    lk = make(room())
    assert (await lk.remover()(removal())).status == 200
    assert lk.upstream.calls == []


@pytest.mark.parametrize(
    "failure",
    [
        UpstreamUnavailable("timeout"),
        (500, "application/json", b"{}"),
        (401, "application/json", b'{"code":"unauthenticated"}'),
        (404, "application/json", b'{"code":"bad_route"}'),
        (404, "text/html", b"<h1>Not Found</h1>"),
    ],
)
@pytest_twisted.ensureDeferred
async def test_a_removal_livekit_did_not_confirm_is_503_and_keeps_the_record(failure):
    lk = make(room())
    await identity_of(lk)
    if isinstance(failure, Exception):
        lk.upstream.replies.append(failure)
    else:
        lk.upstream.reply(*failure)
    await expect_error(lk.remover(), removal(), 503, Codes.UNKNOWN)
    assert lk.removals.has(PLACE, ALICE)
    lk.upstream.calls.clear()
    lk.upstream.reply(200, "application/json", b"{}")
    assert (await lk.remover()(removal())).status == 200
    assert len(lk.upstream.calls) == 1


LIST_ROOMS_URL = "https://lk.test/twirp/livekit.RoomService/ListRooms"
LIST_PARTICIPANTS_URL = "https://lk.test/twirp/livekit.RoomService/ListParticipants"


def connected(*identities):
    return (
        200,
        "application/json",
        json.dumps({"participants": [{"identity": i} for i in identities]}).encode(),
    )


def rooms_listed(*names):
    return (200, "application/json", json.dumps({"rooms": [{"name": n} for n in names]}).encode())


async def swept(api, now_ms, *replies):
    lk = make(api, now_ms=now_ms)
    await lk.participants.load()
    for reply in replies:
        lk.upstream.reply(*reply)
    await lk.rooms.sweep()
    return lk


@pytest_twisted.ensureDeferred
async def test_someone_who_never_announces_themselves_is_removed_after_the_reservation():
    api = room()
    lk = make(api)
    identity = await identity_of(lk)
    livekit_room = lk.participants.room(PLACE)
    early = await swept(api, NOW_MS + 59_999, rooms_listed(livekit_room), connected(identity))
    assert [c["url"] for c in early.upstream.calls] == [LIST_ROOMS_URL, LIST_PARTICIPANTS_URL]
    late = await swept(api, NOW_MS + 60_000, rooms_listed(livekit_room), connected(identity))
    assert [c["url"] for c in late.upstream.calls] == [
        LIST_ROOMS_URL,
        LIST_PARTICIPANTS_URL,
        REMOVE_URL,
    ]
    assert json.loads(late.upstream.calls[2]["body"]) == {
        "room": livekit_room,
        "identity": identity,
    }


@pytest_twisted.ensureDeferred
async def test_someone_announced_in_the_call_stays():
    api = room()
    lk = make(api)
    identity = await identity_of(lk)
    in_call(api, ALICE)
    lk = await swept(
        api, NOW_MS + 3_600_000, rooms_listed(lk.participants.room(PLACE)), connected(identity)
    )
    assert REMOVE_URL not in [c["url"] for c in lk.upstream.calls]


@pytest_twisted.ensureDeferred
async def test_a_removed_person_back_in_the_room_is_removed_again():
    api = room()
    lk = make(api)
    identity = await identity_of(lk)
    in_call(api, ALICE)
    await lk.removals.add(PLACE, ALICE, MOD)
    lk = await swept(api, NOW_MS, rooms_listed(lk.participants.room(PLACE)), connected(identity))
    assert [c["url"] for c in lk.upstream.calls][-1] == REMOVE_URL


@pytest_twisted.ensureDeferred
async def test_rooms_and_participants_the_module_never_minted_are_left_alone():
    api = room()
    lk = make(api)
    await identity_of(lk)
    livekit_room = lk.participants.room(PLACE)
    lk = await swept(
        api, NOW_MS + 3_600_000, rooms_listed("someone-elses", livekit_room), connected("stranger")
    )
    assert [c["url"] for c in lk.upstream.calls] == [LIST_ROOMS_URL, LIST_PARTICIPANTS_URL]
    assert json.loads(lk.upstream.calls[1]["body"]) == {"room": livekit_room}


@pytest_twisted.ensureDeferred
async def test_the_sweep_signs_its_listings_with_the_grants_livekit_requires():
    api = room()
    lk = make(api)
    identity = await identity_of(lk)
    livekit_room = lk.participants.room(PLACE)
    lk = await swept(api, NOW_MS, rooms_listed(livekit_room), connected(identity))
    tokens = [
        claims(c["headers"]["Authorization"].removeprefix("Bearer ")) for c in lk.upstream.calls
    ]
    assert [t["video"] for t in tokens] == [
        {"roomList": True},
        {"room": livekit_room, "roomAdmin": True},
    ]


@pytest.mark.parametrize(
    "replies",
    [
        [UpstreamUnavailable("connect")],
        [(500, "application/json", b"{}")],
        [(200, "application/json", b'{"rooms": "x"}')],
    ],
)
@pytest_twisted.ensureDeferred
async def test_a_listing_livekit_does_not_answer_ends_the_sweep_quietly(replies):
    api = room()
    await identity_of(make(api))
    lk = make(api)
    await lk.participants.load()
    lk.upstream.replies.extend(
        r if isinstance(r, Exception) else UpstreamResponse(*r) for r in replies
    )
    await lk.rooms.sweep()
    assert len(lk.upstream.calls) == 1


@pytest_twisted.ensureDeferred
async def test_the_sweep_acts_only_where_calls_are_served():
    api = room()
    await identity_of(make(api))
    idle = make(api)
    await idle.rooms.sweep()
    assert idle.upstream.calls == []
