"""Read-only, project-scoped retained payload accounting for the review brake."""

from collections import OrderedDict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from threading import Lock
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

from cairn.server.commands import strict_json_loads

STORAGE_POLICY_ENV = "CAIRN_RETAINED_STORAGE_POLICY"
STORAGE_MEASUREMENT_SEAM = "rabbit:retained-payload-bytes:v1"
_MAX_BYTES = 2**53 - 1  # Exact JSON integers in reports and the immutable basis.
_JOURNAL_NAME = re.compile(r"(?:[0-9a-f]{64}|archived-[0-9a-f]{32})\.json")
_NOTE_NAME = re.compile(r"s[a-z0-9_-]{1,63}\.md")
_LOOKUP_NAME = re.compile(r"decision-test-history(?:-(?:index-)?[0-9]{4,})?\.json")
_STAGING_PREFIXES = ("decide-", "execute-", "execute_", "graph-", "rabbit-decision-package-")
_JOURNAL_READ_LIMIT = 32 * 1024 * 1024
_JSON_SPACE = re.compile(r"[ \r\n\t]*")
_JSON_COLON = re.compile(r"[ \r\n\t]*:[ \r\n\t]*")
_JSON_COMMA = re.compile(r"[ \r\n\t]*,[ \r\n\t]*")
_POLICY_READ_LIMIT = 1024 * 1024
_OBSERVATION_LIMIT = 256

_Bytes = Annotated[int, Field(ge=1, le=_MAX_BYTES)]
_ProjectInstance = Annotated[str, Field(min_length=1, max_length=64)]


class StorageMeasurementError(ValueError):
    """The configured storage policy or trusted measurement could not be read."""


def _absolute_path(value: str) -> str:
    if not Path(value).is_absolute() or "\x00" in value or os.path.normpath(value) != value:
        raise ValueError("storage sources require normalized absolute paths")
    return value


_AbsolutePath = Annotated[str, AfterValidator(_absolute_path)]


def _require_disjoint_roots(paths: list[str]) -> None:
    roots = [Path(path) for path in paths]
    if any(left.is_relative_to(right) for i, left in enumerate(roots) for j, right in enumerate(roots) if i != j):
        raise ValueError("storage source roots must not overlap")


class ProjectStorageSources(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    project_created_at: _ProjectInstance
    evidence_notes_dir: _AbsolutePath | None = None
    staging_roots: list[_AbsolutePath] | None = None

    @model_validator(mode="after")
    def validate_roots(self) -> "ProjectStorageSources":
        _require_disjoint_roots(self.staging_roots or [])
        return self


class RetainedStoragePolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    warning_bytes: _Bytes
    limit_bytes: _Bytes
    decision_journal_roots: list[_AbsolutePath] | None = None
    execute_journal_roots: list[_AbsolutePath] | None = None
    projects: dict[str, ProjectStorageSources] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_limits(self) -> "RetainedStoragePolicy":
        if self.warning_bytes >= self.limit_bytes:
            raise ValueError("storage warning must precede the hard limit")
        _require_disjoint_roots((self.decision_journal_roots or []) + (self.execute_journal_roots or []))
        return self


class StorageHoldBasis(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    basis_version: Literal[1] = 1
    component: Literal["retained_total"] = "retained_total"
    measurement_seam: Literal["rabbit:retained-payload-bytes:v1"] = STORAGE_MEASUREMENT_SEAM
    observed_bytes: _Bytes
    limit_bytes: _Bytes
    is_lower_bound: bool
    measured_at: Annotated[str, Field(min_length=20, max_length=20)]
    project_created_at: _ProjectInstance

    @model_validator(mode="after")
    def validate_limit(self) -> "StorageHoldBasis":
        if self.observed_bytes < self.limit_bytes:
            raise ValueError("storage hold basis is below the hard limit")
        return self


@lru_cache(maxsize=1)
def _load_policy(path: str) -> RetainedStoragePolicy:
    try:
        with Path(_absolute_path(path)).open("rb") as stream:
            raw = stream.read(_POLICY_READ_LIMIT + 1)
        if len(raw) > _POLICY_READ_LIMIT:
            raise ValueError("storage policy is too large")
        return RetainedStoragePolicy.model_validate(strict_json_loads(raw.decode("utf-8")))
    except (OSError, ValueError, RecursionError) as exc:
        raise StorageMeasurementError("invalid retained-storage policy") from exc


def storage_policy() -> RetainedStoragePolicy | None:
    path = os.environ.get(STORAGE_POLICY_ENV)
    return None if path is None else _load_policy(path)


@dataclass(frozen=True)
class ComponentBytes:
    known_bytes: int = 0
    complete: bool = True

    def __add__(self, other: "ComponentBytes") -> "ComponentBytes":
        return ComponentBytes(self.known_bytes + other.known_bytes, self.complete and other.complete)

    def report(self) -> dict:
        return {"bytes": self.known_bytes if self.complete else None, "known_bytes": self.known_bytes}


_UNKNOWN = ComponentBytes(complete=False)


@contextmanager
def _open_directory(path: str, *, parent: int | None = None) -> Iterator[int]:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def _read_journal(directory: int, name: str) -> tuple[bytes, tuple[int, int]]:
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or not 2 <= before.st_size <= _JOURNAL_READ_LIMIT:
            raise ValueError("not a bounded regular journal")
        raw = stream.read(_JOURNAL_READ_LIMIT + 1)
        after = os.fstat(fd)
        if len(raw) != before.st_size or (after.st_size, after.st_mtime_ns, after.st_ctime_ns) != (
            before.st_size, before.st_mtime_ns, before.st_ctime_ns,
        ):
            raise ValueError("journal changed during measurement")
        return raw, (before.st_dev, before.st_ino)


def _graph_journal_bytes(text: str) -> int:
    """Measure the exact encoded graph_yaml value, excluding its JSON quotes."""
    # Strict JSON was already decoded; need only locate the top-level token's span.
    decode = json.JSONDecoder().raw_decode
    position = _JSON_SPACE.match(text, _JSON_SPACE.match(text).end() + 1).end()
    while True:
        key, end = decode(text, position)
        position = _JSON_COLON.match(text, end).end()
        _, end = decode(text, position)
        if key == "graph_yaml":
            return len(text[position + 1:end - 1].encode("utf-8"))
        position = _JSON_COMMA.match(text, end).end()


_FILE_SOURCE_ERRORS = (OSError, ValueError, RecursionError, TypeError, AttributeError, NotImplementedError)


def _journal_bytes(
    roots: list[str] | None, project_id: str, project_created_at: str, *, execute: bool,
) -> tuple[ComponentBytes, ComponentBytes]:
    if roots is None:
        return _UNKNOWN, _UNKNOWN if execute else ComponentBytes()
    journals = graphs = ComponentBytes()
    unknown_graphs = _UNKNOWN if execute else ComponentBytes()
    seen: set[tuple[int, int]] = set()
    for root in roots:
        try:
            with _open_directory(root) as directory, os.scandir(directory) as entries:
                for entry in entries:
                    if not _JOURNAL_NAME.fullmatch(entry.name):
                        continue
                    try:
                        raw, identity = _read_journal(directory, entry.name)
                        if identity in seen:
                            continue
                        seen.add(identity)
                        text = raw.decode("utf-8")
                        record = strict_json_loads(text)
                        if not isinstance(record, dict) or not isinstance(record.get("project_id"), str):
                            raise ValueError("unattributable journal")
                        if record["project_id"] != project_id:
                            continue
                        instance = record.get("instance" if execute else "project_instance")
                        if not isinstance(instance, list) or len(instance) != (2 if execute else 1) or not all(
                            isinstance(part, str) and part for part in instance
                        ):
                            raise ValueError("unattributable journal instance")
                        if instance[0] != project_created_at:
                            continue
                        graph_bytes = 0
                        if execute and "graph_yaml" in record:
                            if not isinstance(record["graph_yaml"], str):
                                raise ValueError("unmeasurable journal graph")
                            graph_bytes = _graph_journal_bytes(text)
                        journals += ComponentBytes(len(raw) - graph_bytes)
                        graphs += ComponentBytes(graph_bytes)
                    except _FILE_SOURCE_ERRORS:
                        journals += _UNKNOWN
                        graphs += unknown_graphs
        except _FILE_SOURCE_ERRORS:
            journals += _UNKNOWN
            graphs += unknown_graphs
    return journals, graphs


def _file_bytes(entry: os.DirEntry) -> ComponentBytes:
    try:
        info = entry.stat(follow_symlinks=False)
        if stat.S_ISREG(info.st_mode):
            return ComponentBytes(info.st_size)
    except OSError:
        pass
    return _UNKNOWN


def _note_bytes(path: str | None) -> ComponentBytes:
    if path is None:
        return _UNKNOWN
    total = ComponentBytes()
    try:
        with _open_directory(path) as directory, os.scandir(directory) as entries:
            for entry in entries:
                if _NOTE_NAME.fullmatch(entry.name):
                    total += _file_bytes(entry)
    except _FILE_SOURCE_ERRORS:
        total += _UNKNOWN
    return total


def _staged_bytes(
    path: str, *, parent: int | None = None,
) -> tuple[ComponentBytes, ComponentBytes]:
    graphs = lookups = ComponentBytes()
    try:
        with _open_directory(path, parent=parent) as directory, os.scandir(directory) as entries:
            for entry in entries:
                if entry.name == "graph.yaml":
                    graphs += _file_bytes(entry)
                elif _LOOKUP_NAME.fullmatch(entry.name):
                    lookups += _file_bytes(entry)
                elif parent is None and entry.name.startswith(_STAGING_PREFIXES):
                    graph_bytes, lookup_bytes = _staged_bytes(entry.name, parent=directory)
                    graphs += graph_bytes
                    lookups += lookup_bytes
    except _FILE_SOURCE_ERRORS:
        graphs += _UNKNOWN
        lookups += _UNKNOWN
    return graphs, lookups


@dataclass(frozen=True)
class StorageObservation:
    policy: RetainedStoragePolicy
    project_created_at: str
    measured_at: str
    components: dict[str, ComponentBytes]

    @property
    def total(self) -> ComponentBytes:
        return sum(self.components.values(), ComponentBytes())

    def hold_basis(self) -> StorageHoldBasis | None:
        total = self.total
        if total.known_bytes < self.policy.limit_bytes:
            return None
        return StorageHoldBasis(
            project_created_at=self.project_created_at, measured_at=self.measured_at,
            observed_bytes=total.known_bytes, limit_bytes=self.policy.limit_bytes, is_lower_bound=not total.complete,
        )

    def report(self) -> dict:
        total = self.total

        def reached(limit: int) -> bool | None:
            return True if total.known_bytes >= limit else False if total.complete else None

        return {
            "measured_at": self.measured_at,
            "project_created_at": self.project_created_at,
            "total_bytes": total.known_bytes if total.complete else None,
            "known_bytes": total.known_bytes,
            "components": {name: value.report() for name, value in self.components.items()},
            "warning_reached": reached(self.policy.warning_bytes),
            "hard_limit_reached": reached(self.policy.limit_bytes),
        }


def measure_retained_storage(
    conn: sqlite3.Connection, project_id: str, policy: RetainedStoragePolicy, *, clock: Callable[[], str],
) -> StorageObservation:
    """Read payload lengths, not database pages, and never open evidence files for writing."""
    if not conn.in_transaction:
        raise StorageMeasurementError("storage measurement requires a caller-owned transaction")
    row = conn.execute(
        "SELECT created_at, (SELECT COALESCE(SUM(length(CAST(input_snapshot_json AS BLOB))), 0) "
        " FROM executions WHERE project_id = p.id AND kind = 'decide' AND input_snapshot_json IS NOT NULL), "
        " (SELECT COALESCE(SUM(length(content)), 0) FROM artifacts WHERE project_id = p.id) "
        "FROM projects p WHERE p.id = ?", (project_id,),
    ).fetchone()
    if row is None:
        raise StorageMeasurementError("no project instance in measurement transaction")
    created, snapshots, artifacts = row
    if type(created) is not str or not 1 <= len(created.encode("utf-8")) <= 64 or "\x00" in created:
        raise StorageMeasurementError("invalid storage measurement project instance")
    decisions, _ = _journal_bytes(policy.decision_journal_roots, project_id, created, execute=False)
    steps, embedded_graphs = _journal_bytes(policy.execute_journal_roots, project_id, created, execute=True)
    sources = policy.projects.get(project_id)
    if sources is None or sources.project_created_at != created:
        sources = None
    staging = None if sources is None else sources.staging_roots
    graphs = lookups = _UNKNOWN if staging is None else ComponentBytes()
    for root in staging or []:
        graph_bytes, lookup_bytes = _staged_bytes(root)
        graphs += graph_bytes
        lookups += lookup_bytes
    components = {
        "sqlite_decision_snapshots": ComponentBytes(snapshots),
        "dispatcher_journals": decisions + steps,
        "execute_graph_exports": embedded_graphs + graphs,
        "step_evidence_notes": _note_bytes(None if sources is None else sources.evidence_notes_dir),
        "sqlite_artifacts": ComponentBytes(artifacts),
        "staged_test_history_lookups": lookups,
    }
    observation = StorageObservation(policy, created, clock(), components)
    if not 0 <= observation.total.known_bytes <= _MAX_BYTES:
        raise StorageMeasurementError("retained byte count cannot be represented")
    return observation


_observations: OrderedDict[tuple[str, str], StorageObservation] = OrderedDict()
_observations_lock = Lock()


def remember_storage_observation(project_id: str, observation: StorageObservation) -> None:
    key = (project_id, observation.project_created_at)
    with _observations_lock:
        _observations[key] = observation
        _observations.move_to_end(key)
        if len(_observations) > _OBSERVATION_LIMIT:
            _observations.popitem(last=False)


def retained_storage_report(project_id: str, project_created_at: str) -> dict:
    """Return the latest observation, without a disk scan or any hold write by the report."""
    try:
        policy = storage_policy()
    except StorageMeasurementError:
        return {"status": "unavailable", "measurement": None}
    if policy is None:
        return {"status": "unconfigured", "measurement": None}
    with _observations_lock:
        observation = _observations.get((project_id, project_created_at))
    measured = observation is not None and observation.policy is policy
    return {
        "status": "measured" if measured else "unmeasured",
        "measurement_seam": STORAGE_MEASUREMENT_SEAM,
        "warning_bytes": policy.warning_bytes,
        "limit_bytes": policy.limit_bytes,
        "measurement": observation.report() if measured else None,
    }
