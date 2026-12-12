from __future__ import annotations

from contextlib import asynccontextmanager
import os
from pathlib import Path
import re

from fastapi import Depends, FastAPI
from fastapi.responses import FileResponse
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


static = Path(__file__).parent / "static"
if static.exists():
    @app.get("/", include_in_schema=False)
    def index():
        return FileResponse(
            static / "index.html",
            headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
        )

    class CachedStaticFiles(StaticFiles):
        def file_response(self, *args, **kwargs):
            response = super().file_response(*args, **kwargs)
            path = kwargs.get("full_path", args[0] if args else "")
            response.headers["Cache-Control"] = _static_cache_control(path)
            return response

    app.mount("/static", CachedStaticFiles(directory=static), name="static")
