from __future__ import annotations

import asyncio
import errno
import io
import json
import os
import stat
import sys
import tarfile
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from cairn.dispatcher.runtime import session_export
from cairn.dispatcher.runtime.session_export import (
    LIVE_DIRNAME,
    LIVE_OLD_PREFIX,
    LIVE_STAGING_PREFIX,
    LiveSnapshotState,
    canonical_complete_state,
    complete_task_export,
    delete_pending,
    has_pending_or_dead_letter,
    list_records,
    read_pending,
    retry_pending_exports,
    snapshot_active_exports,
    sweep_live_snapshots,
    write_pending,
)
from cairn.server.routers import web_api

FIXTURE = Path(__file__).parent / "fixtures" / "worker_session.jsonl"


def _tar(entries: list[tuple[str, str, bytes, int]]) -> bytes:
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w") as archive:
        for name, kind, data, mtime in entries:
            info = tarfile.TarInfo(name)
            info.mtime = mtime
            if kind == "dir":
                info.type = tarfile.DIRTYPE
                info.mode = 0o755
                archive.addfile(info)
            else:
                info.type = tarfile.REGTYPE
                info.mode = 0o644
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
    return stream.getvalue()


class _FakeResponse:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class _FakeContainer:
    def __init__(self, container_id: str, archive: bytes | None = None, *, missing_source: bool = False):
        self.id = container_id
        self.archive = archive
        self.missing_source = missing_source
        self.response = _FakeResponse()
        self.fail_midstream = False

    def reload(self) -> None:
        return None

    def get_archive(self, path: str):
        if self.missing_source:
            from docker.errors import NotFound
            raise NotFound("missing source")
        response = self.response
        payload = (self.archive or b"") + (b"\x00" * 20000)
        fail_midstream = self.fail_midstream

        def gen(response=response):
            if fail_midstream:
                yield payload[:10]
                raise RuntimeError("stream failed")
            yield payload

        return gen(), {"name": path}


class _TrackingLock:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.depth = 0
        self.names: list[str] = []

    def __enter__(self):
        self._lock.acquire()
        self.depth += 1
        return self

    def __exit__(self, exc_type, exc, tb):
        self.depth -= 1
        self._lock.release()
        return False


class _LiveManager:
    supports_session_ledger = True

    def __init__(self, containers: dict[str, _FakeContainer] | None = None):
        self.containers = containers or {}
        self.lock = _TrackingLock()

    def container_name(self, project_id: str) -> str:
        return f"cairn-dispatch-{project_id}"

    def container_interlock(self, name: str):
        self.lock.names.append(name)
        return self.lock

    def get_container_by_id(self, container_id: str):
        return self.containers.get(container_id)


def _archive_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "archive"
    root.mkdir()
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", str(root))
    return root


def _seed_pending(root: Path, *, container_id: str = "cid-1", name: str = "cairn-dispatch-proj_x", state: str = "active") -> None:
    write_pending("proj_x", "exec-1", name, container_id, state=state, root=root)


def _make_canonical_complete(root: Path, project_id: str, execution_id: str) -> Path:
    target = root / project_id / execution_id
    target.mkdir(parents=True, exist_ok=True)
    (target / ".complete").write_text("complete\n", encoding="utf-8")
    return target


def _make_live(root: Path, project_id: str, execution_id: str, payload: bytes = b'{"type":"session","cwd":"/x"}\n') -> Path:
    target = root / LIVE_DIRNAME / project_id / execution_id
    target.mkdir(parents=True, exist_ok=True)
    (target / "live.jsonl").write_bytes(payload)
    return target


# ── Dispatcher snapshot/cleanup tests ─────────────────────────────────────


def test_live_snapshot_first_publish_and_exchange_rotation(tmp_path, monkeypatch) -> None:
    if not sys.platform.startswith("linux"):
        pytest.skip("RENAME_EXCHANGE refresh requires Linux")
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1),
        ("exec-1/first.jsonl", "file", b"first\n", 2),
    ]))
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    state = LiveSnapshotState()
    clock = [100.0]
    assert snapshot_active_exports(manager, root=root, state=state, min_interval=5, now_fn=lambda: clock[0]) == 1
    live_dir = root / LIVE_DIRNAME / "proj_x" / "exec-1"
    assert (live_dir / "first.jsonl").read_bytes() == b"first\n"
    assert read_pending("proj_x", "exec-1", root=root).get("state") == "active"
    assert container.response.closed is True

    container.archive = _tar([
        ("exec-1", "dir", b"", 1),
        ("exec-1/second.jsonl", "file", b"second\n", 3),
    ])
    clock[0] = 106.0
    assert snapshot_active_exports(manager, root=root, state=state, min_interval=5, now_fn=lambda: clock[0]) == 1
    assert not (live_dir / "first.jsonl").exists()
    assert (live_dir / "second.jsonl").read_bytes() == b"second\n"
    old_dirs = [p for p in root.iterdir() if p.name.startswith(LIVE_OLD_PREFIX)]
    assert old_dirs
    assert sweep_live_snapshots(manager, root=root, state=state, max_entries=10, max_seconds=2.0) >= 1
    assert not any(p.name.startswith(LIVE_OLD_PREFIX) for p in root.iterdir())
    assert live_dir.is_dir()


def test_live_snapshot_exchange_unavailable_keeps_old(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    manager = _LiveManager({"cid-1": _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1),
        ("exec-1/old.jsonl", "file", b"old\n", 2),
    ]))})
    _seed_pending(root)
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 1
    live_dir = root / LIVE_DIRNAME / "proj_x" / "exec-1"
    manager.containers["cid-1"].archive = _tar([
        ("exec-1", "dir", b"", 1),
        ("exec-1/new.jsonl", "file", b"new\n", 3),
    ])

    def unsupported(src, dst):
        raise OSError(errno.ENOSYS, "unsupported")

    monkeypatch.setattr(session_export, "_rename_exchange", unsupported)
    state = LiveSnapshotState()
    assert snapshot_active_exports(manager, root=root, state=state, now_fn=lambda: 100.0) == 1
    assert (live_dir / "old.jsonl").read_bytes() == b"old\n"
    assert not (live_dir / "new.jsonl").exists()
    assert state.failures.get(("proj_x", "exec-1"), 0) == 1


def test_live_snapshot_source_missing_and_failure_retain_old(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1),
        ("exec-1/live.jsonl", "file", b"good\n", 2),
    ]))
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    state = LiveSnapshotState()
    now = [100.0]
    assert snapshot_active_exports(manager, root=root, state=state, now_fn=lambda: now[0]) == 1
    live_dir = root / LIVE_DIRNAME / "proj_x" / "exec-1"
    assert (live_dir / "live.jsonl").read_bytes() == b"good\n"

    now[0] = 106.0
    container.missing_source = True
    assert snapshot_active_exports(manager, root=root, state=state, now_fn=lambda: now[0]) == 1
    assert (live_dir / "live.jsonl").read_bytes() == b"good\n"
    assert state.failures.get(("proj_x", "exec-1"), 0) == 0
    assert state.next_attempt[("proj_x", "exec-1")] == pytest.approx(108.0)

    now[0] = 120.0
    container.missing_source = False
    container.archive = b"not-a-tar"
    assert snapshot_active_exports(manager, root=root, state=state, now_fn=lambda: now[0]) == 1
    assert (live_dir / "live.jsonl").read_bytes() == b"good\n"
    assert state.failures.get(("proj_x", "exec-1")) == 1
    assert state.next_attempt[("proj_x", "exec-1")] == pytest.approx(130.0)
    assert container.response.closed is True


def test_live_snapshot_skips_mismatched_or_inactive_records(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    manager = _LiveManager({"cid-1": _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/a.jsonl", "file", b"a\n", 2),
    ]))})
    _seed_pending(root, container_id="other")
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 1
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()

    delete_pending("proj_x", "exec-1", root=root)
    _seed_pending(root, state="ready")
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 0
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()


def test_live_snapshot_not_published_after_completion_race(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/a.jsonl", "file", b"a\n", 2),
    ]))
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    original_extract = session_export._extract_archive_to_staging

    def extract_then_complete(cont, source_path, staging, execution_id, **kwargs):
        original_extract(cont, source_path, staging, execution_id, **kwargs)
        target = _make_canonical_complete(root, "proj_x", "exec-1")
        (target / "canonical.jsonl").write_bytes(b"done\n")
        delete_pending("proj_x", "exec-1", root=root)

    monkeypatch.setattr(session_export, "_extract_archive_to_staging", extract_then_complete)
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 1
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()
    assert canonical_complete_state("proj_x", "exec-1", root=root) == "complete"


def test_completion_detach_failure_then_sweep_recovers(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/a.jsonl", "file", b"a\n", 2),
    ]))
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    live_dir = _make_live(root, "proj_x", "exec-1")
    canonical = _make_canonical_complete(root, "proj_x", "exec-1")
    (canonical / "canonical.jsonl").write_bytes(b"done\n")

    original_detach = session_export._detach_live_if_canonical_complete
    calls = {"n": 0}

    def flaky_detach(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return None
        return original_detach(*args, **kwargs)

    monkeypatch.setattr(session_export, "_detach_live_if_canonical_complete", flaky_detach)
    rmtree_depths: list[int] = []
    original_rmtree = session_export.shutil.rmtree

    def tracking_rmtree(path, *args, **kwargs):
        rmtree_depths.append(manager.lock.depth)
        return original_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(session_export.shutil, "rmtree", tracking_rmtree)
    complete_task_export(
        manager, "proj_x", "exec-1", manager.container_name("proj_x"), "cid-1",
        termination_confirmed=True, root=root,
    )
    assert read_pending("proj_x", "exec-1", root=root) is None
    assert live_dir.exists()
    assert sweep_live_snapshots(manager, root=root, max_entries=10, max_seconds=2.0) >= 1
    assert not live_dir.exists()
    assert rmtree_depths and all(depth == 0 for depth in rmtree_depths)


def test_dead_letter_retains_live_until_canonical_complete(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    manager = _LiveManager({})
    _seed_pending(root)
    live_dir = _make_live(root, "proj_x", "exec-1")
    complete_task_export(
        manager, "proj_x", "exec-1", manager.container_name("proj_x"), "cid-1",
        termination_confirmed=True, root=root,
    )
    assert read_pending("proj_x", "exec-1", root=root) is None
    assert list_records("dead-letter", root=root)
    assert live_dir.exists()
    sweep_live_snapshots(manager, root=root, max_entries=10, max_seconds=2.0)
    assert live_dir.exists()
    canonical = _make_canonical_complete(root, "proj_x", "exec-1")
    (canonical / "canonical.jsonl").write_bytes(b"done\n")
    sweep_live_snapshots(manager, root=root, max_entries=10, max_seconds=2.0)
    assert not live_dir.exists()


def test_sweep_skips_malformed_ledger_and_cleans_disposable_dirs(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/a.jsonl", "file", b"a\n", 2),
    ]))
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 1
    live_dir = root / LIVE_DIRNAME / "proj_x" / "exec-1"
    _make_canonical_complete(root, "proj_x", "exec-1")
    pending_dir = root / ".control" / "pending"
    filename = next(pending_dir.iterdir())
    filename.write_text("{bad json", encoding="utf-8")
    assert sweep_live_snapshots(manager, root=root, max_entries=10, max_seconds=2.0) == 0
    assert live_dir.exists()

    filename.unlink()
    pending_dir.rmdir()
    old_dir = root / f"{LIVE_OLD_PREFIX}{'a' * 32}"
    old_dir.mkdir()
    fresh_stage = root / f"{LIVE_STAGING_PREFIX}{'b' * 32}"
    fresh_stage.mkdir()
    stale_stage = root / f"{LIVE_STAGING_PREFIX}{'c' * 32}"
    stale_stage.mkdir()
    old_time = time.time() - session_export.LIVE_STAGING_STALE_SECONDS - 10
    os.utime(stale_stage, (old_time, old_time))
    assert sweep_live_snapshots(manager, root=root, max_entries=10, max_seconds=2.0) >= 1
    assert not old_dir.exists()
    assert fresh_stage.exists()
    assert not stale_stage.exists()
    assert not live_dir.exists()


def test_snapshot_free_space_and_cancel_fail_closed(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/a.jsonl", "file", b"a\n", 2),
    ]))
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    monkeypatch.setattr(session_export.shutil, "disk_usage", lambda _p: SimpleNamespace(free=1))
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 1
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()
    monkeypatch.setattr(session_export.shutil, "disk_usage", lambda _p: (_ for _ in ()).throw(OSError("no stat")))
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 1
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()
    monkeypatch.setattr(session_export.shutil, "disk_usage", lambda _p: SimpleNamespace(free=10**12))
    cancel = threading.Event()
    cancel.set()
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState(), cancel_event=cancel) == 0
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()


def test_snapshot_deadline_aborts_before_publish(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/a.jsonl", "file", b"a\n", 2),
    ]))
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    monkeypatch.setattr(session_export, "LIVE_SNAPSHOT_DEADLINE_SECONDS", -1.0)
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 1
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()


def test_snapshot_requires_manager_capabilities_and_prunes_state(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    assert snapshot_active_exports(SimpleNamespace(), root=root) == 0
    manager = _LiveManager({"cid-1": _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/a.jsonl", "file", b"a\n", 2),
    ]))})
    state = LiveSnapshotState()
    state.next_attempt[("gone", "exec")] = 5.0
    state.failures[("gone", "exec")] = 2
    _seed_pending(root)
    assert snapshot_active_exports(manager, root=root, state=state) == 1
    assert ("gone", "exec") not in state.next_attempt
    assert ("gone", "exec") not in state.failures


# ── Server viewer tests ────────────────────────────────────────────────────


def _seed_exec(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *,
    project_id: str = "proj_live", execution_id: str = "exec-live",
    kind: str = "execute", status: str = "running", worker: str = "worker-live",
    step_id: str | None = "s001", finished_at: str | None = None,
) -> None:
    from cairn.server import db

    db_path = tmp_path / "cairn.db"
    if not db_path.exists():
        monkeypatch.setattr(db, "_db_path", None)
        db.migrate(db_path)
    else:
        monkeypatch.setattr(db, "_db_path", db_path)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO projects(id,title,status,created_at) VALUES(?,?,?,?)",
            (project_id, "Live Project", "active", "2026-12-10T11:59:00Z"),
        )
        conn.execute(
            "INSERT INTO executions(id,project_id,step_id,kind,status,worker,generation,created_at,started_at,finished_at,lease_expires_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                execution_id, project_id, step_id, kind, status, worker, 1,
                "2026-12-10T12:00:00Z", "2026-12-10T12:00:00Z", finished_at,
                "2026-12-10T12:10:00Z",
            ),
        )


def _write_jsonl(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")


def _drain(response) -> bytes:
    async def collect():
        chunks = []
        async for chunk in response.body_iterator:
            chunks.append(chunk)
        return b"".join(chunks)
    return asyncio.run(collect())


def test_live_fallback_serves_active_execution_structured_and_raw(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "cairn.db"
    from cairn.server import db
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    _seed_exec(tmp_path, monkeypatch)
    raw_bytes = FIXTURE.read_bytes()
    live_file = session_root / LIVE_DIRNAME / "proj_live" / "exec-live" / "live.jsonl"
    live_file.parent.mkdir(parents=True, exist_ok=True)
    live_file.write_bytes(raw_bytes)
    result = web_api.execution_session("proj_live", "exec-live", limit=500)
    assert result["has_session_file"] is True
    assert result["is_active"] is True
    assert result["session_file"] == "live.jsonl"
    assert result["events"]
    worker = web_api.worker_session("worker-live", project_id="proj_live", step_id="s001", kind="execute")
    assert worker["execution_id"] == "exec-live"
    assert worker["session_file"] == "live.jsonl"
    raw = web_api.execution_session_jsonl("proj_live", "exec-live")
    assert _drain(raw) == raw_bytes


def test_canonical_complete_without_jsonl_suppresses_live_and_legacy(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "cairn.db"
    from cairn.server import db
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    _seed_exec(tmp_path, monkeypatch, status="succeeded", worker="worker-iso", finished_at="2026-12-10T12:01:00Z")
    _make_canonical_complete(session_root, "proj_live", "exec-live")
    _make_live(session_root, "proj_live", "exec-live")
    legacy_src = FIXTURE.read_text(encoding="utf-8")
    legacy = session_root / "worker-iso" / "sessions" / "legacy.jsonl"
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_text(legacy_src, encoding="utf-8")
    result = web_api.execution_session("proj_live", "exec-live")
    assert result["has_session_file"] is False
    assert result["events"] == []
    with pytest.raises(Exception):
        web_api.execution_session_jsonl("proj_live", "exec-live")
    scoped = web_api.worker_session("worker-iso", project_id="proj_live", step_id="s001", kind="execute")
    assert scoped["has_session_file"] is False
    unscoped = web_api.worker_session("worker-iso")
    assert unscoped["execution_id"] == "exec-live"
    assert unscoped["has_session_file"] is False
    assert unscoped["events"] == []


def test_canonical_jsonl_wins_over_live_and_markerless_canonical_is_served(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "cairn.db"
    from cairn.server import db
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    _seed_exec(tmp_path, monkeypatch)
    canonical_file = session_root / "proj_live" / "exec-live" / "canonical.jsonl"
    _write_jsonl(canonical_file, [{"type": "session", "timestamp": "2026-12-10T12:00:00Z", "cwd": "/canonical"}])
    _make_live(session_root, "proj_live", "exec-live")  # markerless canonical JSONL, no .complete
    result = web_api.execution_session("proj_live", "exec-live")
    assert result["session_file"] == "canonical.jsonl"
    assert result["cwd"] == "/canonical"


def test_unsafe_canonical_marker_fails_closed_even_with_jsonl(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "cairn.db"
    from cairn.server import db
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    _seed_exec(tmp_path, monkeypatch)
    canonical = session_root / "proj_live" / "exec-live"
    _write_jsonl(canonical / "canonical.jsonl", [{"type": "session", "timestamp": "2026-12-10T12:00:00Z", "cwd": "/x"}])
    os.symlink(tmp_path / "outside", canonical / ".complete")
    _make_live(session_root, "proj_live", "exec-live")
    result = web_api.execution_session("proj_live", "exec-live")
    assert result["has_session_file"] is False
    assert result["events"] == []
    with pytest.raises(Exception):
        web_api.execution_session_jsonl("proj_live", "exec-live")


def test_live_symlinks_and_unsupported_nofollow_fail_closed(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "cairn.db"
    from cairn.server import db
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    _seed_exec(tmp_path, monkeypatch)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "live.jsonl").write_bytes(FIXTURE.read_bytes())
    session_root.mkdir(parents=True, exist_ok=True)
    os.symlink(outside, session_root / LIVE_DIRNAME)
    assert web_api.execution_session("proj_live", "exec-live")["has_session_file"] is False
    os.unlink(session_root / LIVE_DIRNAME)
    os.symlink(outside, session_root / LIVE_DIRNAME)
    with pytest.raises(Exception):
        web_api.execution_session_jsonl("proj_live", "exec-live")

    link = tmp_path / "link.jsonl"
    os.symlink(FIXTURE, link)
    with pytest.raises(web_api._SessionFileUnsafe):
        web_api._open_session_file_raw(link)
    monkeypatch.delattr(web_api.os, "O_NOFOLLOW", raising=False)
    good = tmp_path / "good.jsonl"
    good.write_bytes(FIXTURE.read_bytes())
    with pytest.raises(web_api._SessionFileUnsafe):
        web_api._open_session_file_raw(good)


def test_terminal_execution_retained_live_is_inactive(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "cairn.db"
    from cairn.server import db
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    _seed_exec(tmp_path, monkeypatch, status="failed", finished_at="2026-12-10T12:01:00Z")
    _make_live(session_root, "proj_live", "exec-live", FIXTURE.read_bytes())
    result = web_api.execution_session("proj_live", "exec-live")
    assert result["has_session_file"] is True
    assert result["is_active"] is False
    assert result["phase"] == "failed"
    assert result["events"]
    assert _drain(web_api.execution_session_jsonl("proj_live", "exec-live")) == FIXTURE.read_bytes()


def test_open_stream_retries_miss_and_not_unsafe_or_complete(monkeypatch, tmp_path) -> None:
    existing = tmp_path / "ok.jsonl"
    existing.write_bytes(b'{"type":"session","cwd":"/ok"}\n')
    calls = {"n": 0}
    missing = tmp_path / "gone.jsonl"

    def sequence(project_id, execution_id):
        calls["n"] += 1
        if calls["n"] == 1:
            return missing, "file"
        return existing, "file"

    monkeypatch.setattr(web_api, "_resolve_execution_session_file", sequence)
    path, stream = web_api._open_execution_session_stream("p", "e")
    assert path == existing and calls["n"] == 2
    with stream:
        assert stream.read().endswith(b"/ok\"}\n")

    calls["n"] = 0

    def second_miss_then_file(project_id, execution_id):
        calls["n"] += 1
        return (None, "miss") if calls["n"] == 1 else (existing, "file")

    monkeypatch.setattr(web_api, "_resolve_execution_session_file", second_miss_then_file)
    path2, stream2 = web_api._open_execution_session_stream("p", "e")
    assert path2 == existing and calls["n"] == 2
    stream2.close()

    for status in ("unsafe", "no_file"):
        seen = {"n": 0}

        def fixed(project_id, execution_id, _status=status, _seen=seen):
            _seen["n"] += 1
            return None, _status

        monkeypatch.setattr(web_api, "_resolve_execution_session_file", fixed)
        assert web_api._open_execution_session_stream("p", "e") == (None, None)
        assert seen["n"] == 1


def test_raw_stream_keeps_open_fd_after_live_replacement_and_deletion(tmp_path, monkeypatch) -> None:
    db_path = tmp_path / "cairn.db"
    from cairn.server import db
    db.migrate(db_path)
    monkeypatch.setattr(db, "_db_path", db_path)
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    _seed_exec(tmp_path, monkeypatch)
    live_file = session_root / LIVE_DIRNAME / "proj_live" / "exec-live" / "live.jsonl"
    live_file.parent.mkdir(parents=True, exist_ok=True)
    old_bytes = b'{"type":"session","cwd":"/old"}\n'
    live_file.write_bytes(old_bytes)
    response = web_api.execution_session_jsonl("proj_live", "exec-live")
    replacement = live_file.with_name("replacement.jsonl")
    replacement.write_bytes(b'{"type":"session","cwd":"/new"}\n')
    os.replace(replacement, live_file)
    live_file.unlink()
    assert _drain(response) == old_bytes


def test_db_lookup_failure_fails_closed_not_legacy(tmp_path, monkeypatch) -> None:
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    legacy = session_root / "worker-fail" / "sessions" / "legacy.jsonl"
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_bytes(FIXTURE.read_bytes())

    def fail_lookup(*args, **kwargs):
        raise RuntimeError("database boom")

    monkeypatch.setattr(web_api, "_lookup_latest_worker_execution", fail_lookup)
    result = web_api.worker_session("worker-fail")
    assert result["events"] == []
    assert result.get("has_session_file") is False
    assert result.get("is_active") is False
    assert "lookup" in result.get("error", "")


def test_live_paths_are_not_url_segments() -> None:
    assert not web_api._is_safe_session_segment(".live")
    assert web_api._resolve_session_dir(("proj_live", ".live")) is None
    assert canonical_complete_state(".live", "exec", root=Path("/tmp")) == "unsafe"


# ── Scheduler/state tests ────────────────────────────────────────────────


def test_live_snapshot_state_fairness_and_backoff(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    containers = {}
    records = []
    for idx in range(3):
        pid = f"p{idx}"
        eid = f"e{idx}"
        cid = f"cid{idx}"
        containers[cid] = _FakeContainer(cid, _tar([
            (eid, "dir", b"", 1), (f"{eid}/s.jsonl", "file", b"x\n", 2),
        ]))
        write_pending(pid, eid, f"cairn-dispatch-{pid}", cid, root=root)
        records.append((pid, eid))
    manager = _LiveManager(containers)
    state = LiveSnapshotState()
    clock = [100.0]
    assert snapshot_active_exports(
        manager, root=root, state=state, max_records=2, min_interval=5,
        now_fn=lambda: clock[0],
    ) == 2
    assert len(state.next_attempt) == 2
    clock[0] = 101.0
    assert snapshot_active_exports(
        manager, root=root, state=state, max_records=2, min_interval=5,
        now_fn=lambda: clock[0],
    ) == 1
    assert len(state.next_attempt) == 3

    # A failing execution applies exponential backoff and still prunes stale keys.
    root2 = tmp_path / "archive2"
    root2.mkdir()
    monkeypatch.setenv("CAIRN_PI_SESSION_ROOT", str(root2))
    bad = _FakeContainer("bad", b"broken")
    manager2 = _LiveManager({"bad": bad})
    write_pending("bp", "be", "cairn-dispatch-bp", "bad", root=root2)
    state2 = LiveSnapshotState()
    clock2 = [200.0]
    assert snapshot_active_exports(manager2, root=root2, state=state2, now_fn=lambda: clock2[0]) == 1
    assert state2.failures[("bp", "be")] == 1
    assert state2.next_attempt[("bp", "be")] == pytest.approx(210.0)
    delete_pending("bp", "be", root=root2)
    clock2[0] = 300.0
    assert snapshot_active_exports(manager2, root=root2, state=state2, now_fn=lambda: clock2[0]) == 0
    assert state2.failures == {}
    assert state2.next_attempt == {}


def test_snapshot_closes_response_on_midstream_failure(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/a.jsonl", "file", b"a\n", 2),
    ]))
    container.fail_midstream = True
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState()) == 1
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()
    assert container.response.closed is True


def test_sweep_cursor_processes_all_candidates_across_budgeted_passes(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    manager = _LiveManager({})
    for idx in range(2):
        _make_live(root, f"p{idx}", "e1")
        _make_canonical_complete(root, f"p{idx}", "e1")
    state = LiveSnapshotState()
    removed = 0
    for _ in range(4):
        removed += sweep_live_snapshots(
            manager, root=root, state=state, max_entries=1, max_seconds=5.0,
        )
        if not any((root / LIVE_DIRNAME).glob("*/e1")):
            break
    assert removed == 2
    assert not any((root / LIVE_DIRNAME).glob("*/e1"))


def test_live_snapshot_worker_process_guard_and_close_behavior(monkeypatch) -> None:
    from cairn.dispatcher.scheduler import loop as loop_mod

    monkeypatch.setattr(loop_mod, "_LIVE_SNAPSHOT_THREAD", None)
    started = threading.Event()
    release = threading.Event()

    def blocking_worker(loop, stop_event):
        started.set()
        release.wait(2)

    monkeypatch.setattr(loop_mod, "_live_snapshot_worker", blocking_worker)
    loop1 = loop_mod.DispatcherLoop.__new__(loop_mod.DispatcherLoop)
    loop1.config = SimpleNamespace(runtime=SimpleNamespace(execution="container"))
    loop1.manager = _LiveManager({})
    loop1._live_snapshot_stop = None
    loop1._live_snapshot_thread = None
    loop1._start_live_snapshot_worker()
    assert started.wait(1.0)
    try:
        loop2 = loop_mod.DispatcherLoop.__new__(loop_mod.DispatcherLoop)
        loop2.config = loop1.config
        loop2.manager = _LiveManager({})
        loop2._live_snapshot_stop = None
        loop2._live_snapshot_thread = None
        loop2._start_live_snapshot_worker()
        assert loop2._live_snapshot_thread is None
    finally:
        release.set()
        loop1._live_snapshot_thread.join(1.0)
        loop_mod._LIVE_SNAPSHOT_THREAD = None

    class _FakeThread:
        def is_alive(self):
            return True

        def join(self, timeout=None):
            self.timeout = timeout

    class _FakeExecutor:
        def shutdown(self, wait=True):
            self.wait = wait

    class _CloseManager(_LiveManager):
        def __init__(self):
            super().__init__({})
            self.closed = False

        def close(self):
            self.closed = True

    class _FakeClient:
        def close(self):
            self.closed = True

    fake_loop = loop_mod.DispatcherLoop.__new__(loop_mod.DispatcherLoop)
    fake_loop.manager = _CloseManager()
    fake_loop.client = _FakeClient()
    fake_loop.futures = {}
    fake_loop.executor = _FakeExecutor()
    fake_loop._live_snapshot_stop = threading.Event()
    fake_loop._live_snapshot_thread = _FakeThread()
    monkeypatch.setattr(loop_mod, "LIVE_SNAPSHOT_SHUTDOWN_GRACE_SECONDS", 0.01)
    fake_loop.close()
    assert fake_loop._live_snapshot_stop.is_set()
    assert fake_loop.manager.closed is False
    assert fake_loop.client.closed is True


def test_same_basename_swap_between_resolve_and_open_returns_coherent_new_generation(
    tmp_path, monkeypatch,
) -> None:
    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    live_dir = session_root / LIVE_DIRNAME / "proj_live" / "exec-live"
    live_dir.mkdir(parents=True)
    live_file = live_dir / "session.jsonl"
    live_file.write_bytes(b'{"type":"session","cwd":"/old"}\n')
    original_resolver = web_api._resolve_execution_session_file
    swapped = {"done": False}

    def swapping_resolver(project_id, execution_id):
        path, status = original_resolver(project_id, execution_id)
        if path is not None and not swapped["done"]:
            swapped["done"] = True
            replacement = live_dir / "replacement.jsonl"
            replacement.write_bytes(b'{"type":"session","cwd":"/new"}\n')
            os.replace(replacement, live_file)
        return path, status

    monkeypatch.setattr(web_api, "_resolve_execution_session_file", swapping_resolver)
    path, stream = web_api._open_execution_session_stream("proj_live", "exec-live")
    assert path == live_file
    with stream:
        assert b'"/new"' in stream.read()
    assert swapped["done"] is True


def test_real_live_snapshot_worker_publishes_and_clears_global_on_stop(
    tmp_path, monkeypatch,
) -> None:
    from cairn.dispatcher.scheduler import loop as loop_mod

    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", _tar([
        ("exec-1", "dir", b"", 1), ("exec-1/live.jsonl", "file", b"live\n", 2),
    ]))
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    monkeypatch.setattr(loop_mod, "_LIVE_SNAPSHOT_THREAD", None)
    monkeypatch.setattr(loop_mod, "LIVE_SNAPSHOT_POLL_SECONDS", 0.01)
    loop = loop_mod.DispatcherLoop.__new__(loop_mod.DispatcherLoop)
    loop.config = SimpleNamespace(runtime=SimpleNamespace(execution="container"))
    loop.manager = manager
    loop._live_snapshot_stop = None
    loop._live_snapshot_thread = None
    loop._start_live_snapshot_worker()
    try:
        deadline = time.monotonic() + 2.0
        target = root / LIVE_DIRNAME / "proj_x" / "exec-1" / "live.jsonl"
        while time.monotonic() < deadline and not target.exists():
            time.sleep(0.01)
        assert target.read_bytes() == b"live\n"
        assert loop._live_snapshot_thread is not None and loop._live_snapshot_thread.is_alive()
    finally:
        loop._live_snapshot_stop.set()
        loop._live_snapshot_thread.join(1.0)
    assert not loop._live_snapshot_thread.is_alive()
    assert loop_mod._LIVE_SNAPSHOT_THREAD is None


def test_staging_allocator_matches_sweeper_and_age_cleans(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    manager = _LiveManager({})
    staging = session_export._create_live_staging_dir(root)
    assert session_export._LIVE_STAGING_RE.fullmatch(staging.name)
    old_time = time.time() - session_export.LIVE_STAGING_STALE_SECONDS - 10
    os.utime(staging, (old_time, old_time))
    assert sweep_live_snapshots(manager, root=root, max_entries=2, max_seconds=2.0) >= 1
    assert not staging.exists()


def test_source_missing_avoids_live_old_churn(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    container = _FakeContainer("cid-1", missing_source=True)
    manager = _LiveManager({"cid-1": container})
    _seed_pending(root)
    assert snapshot_active_exports(manager, root=root, state=LiveSnapshotState(), now_fn=lambda: 100.0) == 1
    assert not (root / LIVE_DIRNAME / "proj_x" / "exec-1").exists()
    assert not any(p.name.startswith(LIVE_OLD_PREFIX) for p in root.iterdir())


def test_backoff_overflow_is_capped(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    manager = _LiveManager({"cid-1": _FakeContainer("cid-1", b"bad-tar")})
    _seed_pending(root)
    state = LiveSnapshotState()
    state.failures[("proj_x", "exec-1")] = 100000
    assert snapshot_active_exports(manager, root=root, state=state, now_fn=lambda: 100.0) == 1
    assert state.failures[("proj_x", "exec-1")] == 1000
    assert state.next_attempt[("proj_x", "exec-1")] == pytest.approx(160.0)


def test_sweep_discovery_budget_is_resumable(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    manager = _LiveManager({})
    old_dirs = []
    for idx in range(5):
        path = root / f"{LIVE_OLD_PREFIX}{idx:032x}"
        path.mkdir()
        old_dirs.append(path)
    state = LiveSnapshotState()
    removed_first = sweep_live_snapshots(manager, root=root, state=state, max_entries=2, max_seconds=5.0)
    assert removed_first == 1
    assert sum(1 for p in old_dirs if p.exists()) == 4
    for _ in range(6):
        sweep_live_snapshots(manager, root=root, state=state, max_entries=2, max_seconds=5.0)
    assert not any(p.exists() for p in old_dirs)


def test_parse_preserves_unicode_line_separator(tmp_path) -> None:
    session_file = tmp_path / "session.jsonl"
    records = [
        {"type": "session", "timestamp": "2026-12-10T12:00:00Z", "cwd": "/x"},
        {
            "type": "message",
            "timestamp": "2026-12-10T12:00:01Z",
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": "line1\u2028line2"}],
            },
        },
    ]
    session_file.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in records) + "\n",
        encoding="utf-8",
    )
    result = web_api._parse_pi_session_file(session_file, worker_name="worker-u")
    assert "warning" not in result
    event = next(e for e in result["events"] if e["kind"] == "assistant_text")
    assert "line1\u2028line2" in event["text"]


def test_strict_latest_session_missing_is_miss_not_unsafe(tmp_path) -> None:
    missing = tmp_path / "missing"
    with pytest.raises(web_api._SessionFileMiss):
        web_api._latest_session_file(missing, missing, strict=True)


def test_db_not_configured_fails_closed_not_legacy(tmp_path, monkeypatch) -> None:
    from cairn.server import db

    session_root = tmp_path / "sessions"
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", session_root)
    legacy = session_root / "worker-unconfigured" / "sessions" / "legacy.jsonl"
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_bytes(FIXTURE.read_bytes())
    monkeypatch.setattr(db, "_db_path", None)
    result = web_api.worker_session("worker-unconfigured")
    assert result["events"] == []
    assert result.get("has_session_file") is False
    assert "lookup" in result.get("error", "")


def test_sweep_max_entries_one_alternates_live_and_disposable(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    manager = _LiveManager({})
    old_dir = root / f"{LIVE_OLD_PREFIX}{'d' * 32}"
    old_dir.mkdir()
    live_dir = _make_live(root, "proj_alt", "exec_alt")
    _make_canonical_complete(root, "proj_alt", "exec_alt")
    state = LiveSnapshotState()
    calls = 0
    while (old_dir.exists() or live_dir.exists()) and calls < 8:
        calls += 1
        removed = sweep_live_snapshots(
            manager, root=root, state=state, max_entries=1, max_seconds=5.0,
        )
        assert removed <= 1
    assert not old_dir.exists()
    assert not live_dir.exists()
    assert calls <= 4


def test_sweep_generators_bound_scanning_per_next(tmp_path, monkeypatch) -> None:
    root = _archive_root(tmp_path, monkeypatch)
    for idx in range(100):
        (root / f"project_{idx:03d}").mkdir()
    real_scandir = session_export.os.scandir
    scanned = {"n": 0}

    class _CountingScandir:
        def __init__(self, iterator):
            self._iterator = iterator

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            self._iterator.close()
            return False

        def __iter__(self):
            return self

        def __next__(self):
            scanned["n"] += 1
            return next(self._iterator)

    def counting_scandir(path):
        return _CountingScandir(real_scandir(path))

    monkeypatch.setattr(session_export.os, "scandir", counting_scandir)
    disposable_iter = session_export._iter_disposable_sweep_items(root)
    next(disposable_iter)
    assert scanned["n"] <= 32
    disposable_iter.close()
    scanned["n"] = 0

    live_root = root / LIVE_DIRNAME
    live_root.mkdir()
    for idx in range(100):
        (live_root / f"proj_{idx:03d}").mkdir()
    live_iter = session_export._iter_live_sweep_items(live_root)
    next(live_iter)
    assert scanned["n"] <= 3
    live_iter.close()
