from __future__ import annotations

import hashlib
import re

_PI_TOOL_CALL_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


class PiSdkBridgeError(ValueError):
    pass


def rabbit_call_id(execution_id: str, pi_tool_call_id: str) -> str:
    if not isinstance(execution_id, str) or not execution_id.isascii() or not execution_id:
        raise PiSdkBridgeError("invalid_execution_id")
    if not isinstance(pi_tool_call_id, str) or _PI_TOOL_CALL_ID.fullmatch(pi_tool_call_id) is None:
        raise PiSdkBridgeError("invalid_pi_tool_call_id")
    digest = hashlib.sha256(execution_id.encode("ascii") + b"\0" + pi_tool_call_id.encode()).hexdigest()
    return f"pi1-{digest}"
