from __future__ import annotations

from collections.abc import Callable
from typing import Any

from synapse.module_api import ModuleApi

MAX_AGE_MS = 7 * 24 * 3600 * 1000


async def first_read[T](api: ModuleApi, desc: str, func: Callable[..., T], *args: Any) -> T:
    """A table's first read in this process, which also creates it."""
    try:
        return await api.run_db_interaction(desc, func, *args)
    except Exception:
        # The very first reads racing on Postgres: the loser's CREATE TABLE
        # fails once the winner's commits, and the table is there after.
        return await api.run_db_interaction(desc, func, *args)
