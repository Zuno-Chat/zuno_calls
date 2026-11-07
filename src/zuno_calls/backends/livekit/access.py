from __future__ import annotations

import base64
import hashlib
import hmac
from collections.abc import Mapping
from typing import Any

from ...config import LiveKitConfig
from ...resource import json_bytes

TOKEN_SECONDS = 60


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


_HEADER = b64url(json_bytes({"alg": "HS256", "typ": "JWT"}))


def grant(cfg: LiveKitConfig, now: float, video: Mapping[str, Any], **claims: str) -> str:
    payload = {"iss": cfg.api_key, **claims, "exp": int(now) + TOKEN_SECONDS, "video": video}
    signed = f"{_HEADER}.{b64url(json_bytes(payload))}"
    signature = hmac.new(cfg.api_secret.encode(), signed.encode("ascii"), hashlib.sha256).digest()
    return f"{signed}.{b64url(signature)}"
