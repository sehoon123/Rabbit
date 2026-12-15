from __future__ import annotations

from contextlib import asynccontextmanager
import hashlib
import json
import os
from pathlib import Path
import re

from fastapi import Depends, FastAPI
from fastapi.responses import HTMLResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles

from cairn import __version__
from cairn.server import db
from cairn.server.middleware.auth import require_auth
from cairn.server.routers import artifacts, auth, capabilities, facts, findings, goals, hints, projects, steps, web_api


@asynccontextmanager
async def lifespan(_app: FastAPI):
    # The CLI serve command configures the database path before starting
    # uvicorn. Do not override it here — doing so would silently switch the
    # server to the default Cairn database instead of the operator-specified
    # Rabbit database.
    yield


docs = os.environ.get("CAIRN_ENABLE_API_DOCS", "").lower() in {"1", "true", "yes"}
app = FastAPI(
    title="Cairn", version=__version__, lifespan=lifespan,
    docs_url="/docs" if docs else None, redoc_url=None,
    openapi_url="/openapi.json" if docs else None,
)
protected = [Depends(require_auth)]
app.include_router(auth.router)
app.include_router(web_api.router, dependencies=protected)
app.include_router(web_api.report_router, dependencies=protected)
for included in (
    projects.router, goals.router, steps.router, facts.router, findings.router, capabilities.router,
    hints.router, artifacts.router,
):
    app.include_router(included, dependencies=protected)


_HASHED_ASSET_PATTERN = re.compile(r"\.[a-f0-9]{8,}\.(?:js|css)$")


def _static_cache_control(path: str | Path) -> str:
    if _HASHED_ASSET_PATTERN.search(str(path)):
        return "public, max-age=31536000, immutable"
    return "no-cache"


def _read_frontend_build(directory: Path) -> tuple[Path, bytes] | None:
    try:
        root = directory.resolve()
        index_path = (root / "index.html").resolve()
        receipt_path = (root / ".ui-build.json").resolve()
        manifest_path = (root / ".vite/manifest.json").resolve()
        assets_dir = (root / "assets").resolve()
        if (
            index_path.parent != root or receipt_path.parent != root or assets_dir.parent != root
            or manifest_path.parent != root / ".vite"
        ):
            return None
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        if not isinstance(receipt, dict):
            return None
        index = index_path.read_bytes()
        files = receipt.get("assets")
        entry = receipt.get("entry")
        if (
            not isinstance(files, dict) or not isinstance(entry, str)
            or not entry.endswith(".js") or entry not in files
            or hashlib.sha256(index).hexdigest() != receipt.get("index_sha256")
        ):
            return None
        manifest_data = manifest_path.read_bytes()
        if hashlib.sha256(manifest_data).hexdigest() != receipt.get("manifest_sha256"):
            return None
        manifest = json.loads(manifest_data)
        main = manifest.get("index.html") if isinstance(manifest, dict) else None
        if not isinstance(main, dict) or not main.get("isEntry") or main.get("file") != entry:
            return None
        for chunk in manifest.values():
            if not isinstance(chunk, dict) or chunk.get("file") not in files:
                return None
            for key, inventory in (("css", files), ("assets", files), ("imports", manifest), ("dynamicImports", manifest)):
                refs = chunk.get(key, [])
                if not isinstance(refs, list) or any(not isinstance(name, str) or name not in inventory for name in refs):
                    return None
        for name, digest in files.items():
            if (
                not name.startswith("assets/") or "\\" in name or ":" in name
                or any(part in ("", ".", "..") for part in name.split("/"))
            ):
                return None
            asset = (root / name).resolve()
            if not asset.is_relative_to(assets_dir):
                return None
            if hashlib.sha256(asset.read_bytes()).hexdigest() != digest:
                return None
        return assets_dir, index
    except (OSError, ValueError, RuntimeError, TypeError):
        return None


class _CachedStaticFiles(StaticFiles):
    def file_response(self, *args, **kwargs):
        response = super().file_response(*args, **kwargs)
        path = kwargs.get("full_path", args[0] if args else "")
        response.headers["Cache-Control"] = _static_cache_control(path)
        return response


class _FixedStaticFiles(_CachedStaticFiles):
    def lookup_path(self, path: str):
        requested = Path(path)
        reserved = {"assets", "index.html", ".ui-build.json", ".vite"}
        if requested.anchor or ".." in requested.parts or (requested.parts and requested.parts[0].lower() in reserved):
            return "", None
        full_path, stat = super().lookup_path(path)
        if stat is not None:
            resolved = Path(full_path)
            directory = Path(self.directory).resolve()
            if not resolved.is_relative_to(directory):
                return "", None
            resolved_parts = resolved.relative_to(directory).parts
            if resolved_parts and resolved_parts[0].lower() in reserved:
                return "", None
        return full_path, stat


def _mount_frontend(app: FastAPI, packaged: Path, local: Path | None = None) -> None:
    build = (_read_frontend_build(local) if local is not None else None) or _read_frontend_build(packaged)

    @app.api_route("/", methods=["GET", "HEAD"], include_in_schema=False)
    @app.api_route("/static/index.html", methods=["GET", "HEAD"], include_in_schema=False)
    def index():
        headers = {"Cache-Control": "no-cache, no-store, must-revalidate"}
        if build is None:
            return PlainTextResponse(
                "Frontend build is missing or incomplete. Build the frontend before starting the server.",
                status_code=503,
                headers=headers,
            )
        return HTMLResponse(build[1], headers=headers)

    if build is not None:
        app.mount("/static/assets", _CachedStaticFiles(directory=build[0]), name="frontend-assets")
    if packaged.is_dir():
        app.mount("/static", _FixedStaticFiles(directory=packaged), name="static")


static = Path(__file__).resolve().parent / "static"
local_dist = static.parents[3] / "frontend" / "dist" if len(static.parents) > 3 else None
_mount_frontend(app, static, local_dist)
