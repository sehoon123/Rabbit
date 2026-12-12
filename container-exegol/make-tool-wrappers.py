#!/usr/bin/env python3
"""Create /opt/rabbit/bin wrappers from Exegol's tools_aliases.txt.

Some Exegol tools are only reachable through shell aliases that are defined in
/opt/.exegol_aliases. The Rabbit dispatcher runs Pi through /bin/sh -lc, and
dash cannot parse every alias in that file. This script materializes the simple
aliases as executable wrappers, so `command -v <tool>` and direct execution
work from a non-interactive shell.

Complex aliases containing shell operators are skipped; those remain
documented in tools_aliases.txt for manual use.
"""
from __future__ import annotations

import ast
import os
import pathlib
import re
import shlex
import shutil

ALIASES = pathlib.Path("/opt/rabbit/tools_aliases.txt")
OUT = pathlib.Path("/opt/rabbit/bin")
DENY = {
    "pi", "node", "npm", "npx", "python", "python3", "sh", "bash", "env",
    "sudo", "curl", "wget", "git",
}
NAME_RE = re.compile(r"^[A-Za-z0-9._+-]+$")
ENV_ASSIGN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=.*$")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    created = 0
    for raw_line in ALIASES.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, _, raw_value = line.partition("=")
        name = name.strip()
        if not NAME_RE.match(name) or name in DENY:
            continue
        try:
            command = ast.literal_eval(raw_value.strip())
        except (ValueError, SyntaxError):
            continue
        if not isinstance(command, str) or not command.strip():
            continue
        # Keep only simple commands; wrappers cannot reproduce shell pipelines.
        if any(token in command for token in ("|", "&&", ";", ">", "<", "$(", "`")):
            continue
        try:
            argv = shlex.split(command)
        except ValueError:
            continue
        if not argv:
            continue
        env_assignments: list[str] = []
        idx = 0
        while idx < len(argv) and ENV_ASSIGN_RE.match(argv[idx]):
            env_assignments.append(argv[idx])
            idx += 1
        cmd_argv = argv[idx:]
        if not cmd_argv:
            continue
        first = cmd_argv[0]
        if not (os.path.isfile(first) and os.access(first, os.X_OK)) and shutil.which(first) is None:
            continue
        target = OUT / name
        if env_assignments:
            quoted_env = " ".join(shlex.quote(part) for part in env_assignments)
            quoted_cmd = " ".join(shlex.quote(part) for part in cmd_argv)
            body = f'#!/bin/sh\nexec env {quoted_env} {quoted_cmd} "$@"\n'
        else:
            quoted = " ".join(shlex.quote(part) for part in cmd_argv)
            body = f'#!/bin/sh\nexec {quoted} "$@"\n'
        target.write_text(body, encoding="utf-8")
        target.chmod(0o755)
        created += 1
    print(f"created {created} tool wrappers in {OUT}")


if __name__ == "__main__":
    main()
