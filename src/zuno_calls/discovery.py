from __future__ import annotations

from .resource import Call, Reply, Route, json_bytes

ROUTES: tuple[Route, ...] = (("GET", ()),)


class ConfigHandler:
    def __init__(self, provider: str) -> None:
        self._body = json_bytes({"provider": provider})

    async def __call__(self, call: Call) -> Reply:
        return Reply(200, "application/json", self._body)
