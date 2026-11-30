from __future__ import annotations

import subprocess
import sys


_START_TOKEN = "rabbit-job-assigned"


def main() -> int:
    """Wait for Job assignment, then launch and wait for the real worker."""
    if len(sys.argv) < 2:
        return 125
    try:
        token = sys.stdin.readline(128).rstrip("\r\n")
    except (OSError, UnicodeError):
        return 125
    if token != _START_TOKEN:
        return 125
    try:
        process = subprocess.Popen(
            sys.argv[1:],
            stdin=subprocess.DEVNULL,
            stdout=None,
            stderr=None,
            close_fds=True,
        )
    except OSError:
        print("Rabbit worker bootstrap could not start the target process", file=sys.stderr)
        return 127
    while True:
        try:
            return process.wait()
        except KeyboardInterrupt:
            # CTRL_BREAK reaches both this wrapper and the target. Keep the wrapper
            # alive as the ownership anchor while the target uses the dispatcher's
            # grace period; Job termination performs the bounded escalation.
            continue


if __name__ == "__main__":
    raise SystemExit(main())
