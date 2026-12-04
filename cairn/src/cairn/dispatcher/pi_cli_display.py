"""Read-only dashboard metadata for host-configured Pi shell wrappers."""

from pathlib import Path
import re
import shlex

from cairn.dispatcher.config import parse_pi_cli_command_json
from cairn.dispatcher.runtime.fs import read_bounded_regular_file
from cairn.server.models import CandidateModelSource

_SHELLS = {"sh", "bash", "dash", "ksh", "zsh"}


def pi_cli_wrapper_display_model(command_json: str) -> str | None:
    """Recognize a literal --model on a simple Pi invocation; never run the wrapper."""
    try:
        prefix = parse_pi_cli_command_json(command_json)
        path = Path(prefix[-1])
        if not path.is_absolute():
            return None  # Never search PATH or a project workspace for display metadata.
        if len(prefix) == 2 and Path(prefix[0]).name not in _SHELLS:
            return None
        text = read_bounded_regular_file(path, minimum=1, maximum=16 * 1024).decode("utf-8")
        if len(prefix) == 1:
            if not text.startswith("#!"):
                return None
            interpreter = text.splitlines()[0][2:].split()
            if interpreter and Path(interpreter[0]).name == "env":
                interpreter = interpreter[1:]
            if not interpreter or Path(interpreter[0]).name not in _SHELLS:
                return None

        invocation = None
        for line in text.replace("\r\n", "\n").replace("\\\n", "").splitlines():
            lexer = shlex.shlex(line, posix=True, punctuation_chars=True)
            lexer.whitespace_split = True
            words = list(lexer)
            if not words:
                continue
            if invocation is not None or any(re.fullmatch(r"[;&|()<>]+", word) for word in words):
                return None  # Multiple or compound commands are not a static launch label.
            if words[0] in {"set", "export", ".", "source"} or re.match(r"[A-Za-z_]\w*=", words[0]):
                continue
            if words[0] == "exec":
                words = words[1:]
            if not words or Path(words[0]).name != "pi" or "`" in line:
                return None
            invocation = words[1:]

        model = None
        args = iter(invocation or ())
        for word in args:
            if word == "--":
                break
            if word == "--model" or word.startswith("--model="):
                if model is not None:
                    return None
                model = next(args, "") if word == "--model" else word.removeprefix("--model=")
        if model:
            # Reuse Rabbit's identifier/credential checks, not the driver's run provenance.
            return CandidateModelSource(driver="pi", configured_model_id=model).configured_model_id
    except (OSError, ValueError):
        pass  # Missing, unreadable, dynamic or malformed wrappers have no display label.
    return None
