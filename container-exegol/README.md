# Exegol-based Rabbit worker container

Build context for a Rabbit worker image based on [Exegol](https://docs.exegol.com/) (free tier) instead of the Kali-based `container/Dockerfile`.

## What is Exegol?

Exegol is a community-driven hacking environment with 100+ pre-installed, pre-configured security tools. It provides a much richer toolset than the Kali-based container, including:

- Full Active Directory attack suite (BloodHound-CE, impacket, netexec, Coercer, etc.)
- Web exploitation (Burp Suite, sqlmap, ffuf, nuclei, dalfox, etc.)
- Network attacks (Responder, mitm6, bettercap, etc.)
- Binary exploitation (Ghidra, radare2, pwntools, angr, etc.)
- Cloud security (awscli, azure-cli, pacu, prowler, etc.)
- Knowledge bases (PayloadsAllTheThings, HackTricks, seclists, rockyou, etc.)

## Build

```bash
docker pull nwodtuhs/exegol:free
docker build -t rabbit-worker-exegol:latest .
```

## Rabbit-integrated build (`Dockerfile.rabbit`)

Use this variant when Rabbit must inject the full tool index without changing
dispatcher sources. It starts from the tools-rich `hornet-exegol:latest` image
(which is not modified) and adds only Rabbit-owned layers:

```bash
# from the Rabbit repository root
docker build -f container-exegol/Dockerfile.rabbit -t rabbit-worker-exegol:latest .
```

It provides:

- Pi 0.84.4 under `/opt/node22`
- `/opt/rabbit/bin/pi` wrapper that adds `--append-system-prompt /opt/rabbit/APPEND_SYSTEM.md`
- `/etc/profile.d/00-rabbit-worker.sh` so `/bin/sh -lc` resolves `/opt/tools/bin`, `/root/.local/bin`, and `/opt/rabbit/bin`
- `/opt/rabbit/bin` wrappers materialized from simple Exegol aliases by `make-tool-wrappers.py`
- Pi timeout extension at `/opt/cairn/pi_tool_timeout.mjs`

Then point Rabbit at it:

```yaml
container:
  image: rabbit-worker-exegol:latest
```

## Configure Rabbit

Point `dispatch.yaml` at the exegol image:

```yaml
runtime:
  execution: container

container:
  image: "rabbit-worker-exegol:latest"
```

## What the layer adds on top of `nwodtuhs/exegegol:free`

- `ENTRYPOINT []` — resets Exegol's wrapper entrypoint so the dispatcher's `["sleep", "infinity"]` command works
- Side-by-side Node 22 at `/opt/node22` — Pi CLI requires Node 20+ (regex `/v` flag); exegol ships Node 18 for its own tools
- `@earendil-works/pi-coding-agent` installed with `--prefix /opt/node22`
- Tool PATH setup: `/opt/tools/bin`, `/opt/tools/john/run`, `/opt/tools/fzf/bin` are on PATH via `/etc/profile.d/00-rabbit-worker.sh`
- Task workspace at `/root/workspace` (git-initialized, `AGENTS.md`, `.agents/`)
- **Tool index injection**: `APPEND_SYSTEM.md` is baked into the image and copied to every worker's Pi agent dir, so the model sees the full tool list in its system prompt

## Tool index

The `APPEND_SYSTEM.md` file lists all available tools in the system prompt. To regenerate it from a newer exegol release, use the `tools_aliases.txt` file which maps tool names to their executable paths.

## Tool aliases

`tools_aliases.txt` maps tool names to their full invocation commands (e.g., `bloodhound` → specific jar + flags). The dispatcher's `/bin/sh -lc` resolves tools through the PATH set in `/etc/profile.d/00-rabbit-worker.sh`.
