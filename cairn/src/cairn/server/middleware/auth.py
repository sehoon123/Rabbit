from __future__ import annotations

import os

from fastapi import Header, HTTPException, Request


def require_auth(request: Request, x_cairn_internal_token: str | None = Header(default=None)) -> None:
    expected = os.environ.get("CAIRN_INTERNAL_TOKEN")
    if expected and x_cairn_internal_token != expected:
        raise HTTPException(401, "Authentication required")
    request.state.actor_id = "internal:dispatcher" if expected else "local:operator"
    request.state.auth_kind = "internal" if expected else "local"
