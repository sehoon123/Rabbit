from __future__ import annotations

import os
import secrets

from fastapi import Header, HTTPException, Request


def require_auth(request: Request, x_cairn_internal_token: str | None = Header(default=None)) -> None:
    expected = os.environ.get("CAIRN_INTERNAL_TOKEN")
    if expected and x_cairn_internal_token is not None and secrets.compare_digest(x_cairn_internal_token, expected):
        request.state.actor_id = "internal:dispatcher"
        request.state.auth_kind = "internal"
        return
    # Web UI session cookie (set by /api/auth/login)
    cookie = request.cookies.get("rabbit_session")
    if cookie:
        from cairn.server.routers.auth import current_user
        user = current_user(request)
        if user:
            request.state.actor_id = user["id"]
            request.state.auth_kind = "web"
            return
    if expected:
        raise HTTPException(401, "Authentication required")
    request.state.actor_id = "local:operator"
    request.state.auth_kind = "local"
