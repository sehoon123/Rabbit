"""Offline exact-evidence objective evaluation boundary.

The model-visible run owns only a secret-free manifest and structural trace.  A
separate process reads a fixed private evidence layout and is the sole verdict
authority; Rabbit completion and descriptive prose are deliberately ignored.
"""

from __future__ import annotations

import argparse
import errno
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import stat
import subprocess
import sys
from typing import Annotated, Any, Callable, Literal, NoReturn, Sequence

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
import rfc8785

from cairn.server.models import ProjectDetail

_IJSON_MAX = 2**53 - 1
_MAX_PUBLIC_BYTES = 1024 * 1024
_MAX_BUNDLE_BYTES = 64 * 1024
_MAX_EVIDENCE_BYTES = 8 * 1024 * 1024
_MAX_DEPTH = 64
_UUID_PATTERN = r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
_DIGEST_PATTERN = r"^sha256:[0-9a-f]{64}$"
_SAFE_ID_PATTERN = r"^[A-Za-z0-9_.:-]{1,256}$"

Digest = Annotated[str, Field(pattern=_DIGEST_PATTERN)]
SafeId = Annotated[str, Field(pattern=_SAFE_ID_PATTERN)]
UuidString = Annotated[str, Field(pattern=_UUID_PATTERN)]


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, allow_inf_nan=False)


class RunBudgets(_StrictModel):
    wall_ms: int = Field(ge=1, le=3_600_000)
    max_input_tokens: int = Field(ge=1, le=_IJSON_MAX)
    max_output_tokens: int = Field(ge=1, le=_IJSON_MAX)
    max_tool_calls: int = Field(ge=0, le=_IJSON_MAX)
    max_tool_bytes: int = Field(ge=0, le=_MAX_EVIDENCE_BYTES)
    max_cost_microusd: int = Field(ge=0, le=_IJSON_MAX)
    max_concurrency: int = Field(ge=1, le=_IJSON_MAX)


class ObjectiveRunManifest(_StrictModel):
    schema_version: Literal["rabbit-objective-manifest/v1"]
    run_id: Annotated[str, Field(pattern=r"^run-[0-9a-f]{32}$")]
    source_revision: Annotated[str, Field(pattern=r"^[0-9a-f]{40}$")]
    source_tree_clean: Literal[True]
    workload_id: Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")]
    workload_sha256: Digest
    provider: Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")]
    model: Annotated[str, Field(min_length=1, max_length=256, pattern=r"^[A-Za-z0-9_.:/-]+$")]
    integration: Literal["offline_scripted", "pi_sdk"]
    prompt_sha256: Digest
    prompt_bundle_sha256: Digest
    tool_registry_sha256: Digest
    session_bundle_sha256: Digest
    redaction_policy_sha256: Digest
    evaluator_contract: Literal["exact-evidence-v1"]
    budgets: RunBudgets

    @model_validator(mode="after")
    def exact_session_bundle(self) -> "ObjectiveRunManifest":
        if self.session_bundle_sha256 != session_bundle_sha256(
            provider=self.provider,
            model=self.model,
            integration=self.integration,
            prompt_sha256=self.prompt_sha256,
            prompt_bundle_sha256=self.prompt_bundle_sha256,
            tool_registry_sha256=self.tool_registry_sha256,
            redaction_policy_sha256=self.redaction_policy_sha256,
            budgets=self.budgets,
        ):
            raise ValueError("session bundle digest does not match the resolved manifest fields")
        return self


class UsageRecord(_StrictModel):
    provider_input_tokens: int | None = Field(default=None, ge=0, le=_IJSON_MAX)
    provider_cache_input_tokens: int | None = Field(default=None, ge=0, le=_IJSON_MAX)
    provider_output_tokens: int | None = Field(default=None, ge=0, le=_IJSON_MAX)
    provider_cost_microusd: int | None = Field(default=None, ge=0, le=_IJSON_MAX)
    tool_call_count: int | None = Field(default=None, ge=0, le=_IJSON_MAX)
    tool_failure_count: int | None = Field(default=None, ge=0, le=_IJSON_MAX)
    tool_timeout_count: int | None = Field(default=None, ge=0, le=_IJSON_MAX)
    tool_bytes: int | None = Field(default=None, ge=0, le=_IJSON_MAX)
    observed_max_concurrency: int | None = Field(default=None, ge=1, le=_IJSON_MAX)


class EvidenceLink(_StrictModel):
    project_id: SafeId
    step_id: SafeId
    execution_id: UuidString
    artifact_id: Annotated[str, Field(pattern=r"^art_[0-9a-f]{32}$")]
    artifact_byte_length: int = Field(ge=0, le=_MAX_EVIDENCE_BYTES)
    artifact_sha256: Digest
    fact_id: Annotated[str, Field(pattern=r"^f[0-9]{3,19}$")]
    outcome_fact_id: Annotated[str, Field(pattern=r"^f[0-9]{3,19}$")]
    finish_project_epoch: int = Field(ge=0, le=_IJSON_MAX)
    finish_knowledge_revision: int = Field(ge=0, le=_IJSON_MAX)
    finish_planning_revision: int = Field(ge=0, le=_IJSON_MAX)
    finish_event_seq: int = Field(ge=1, le=_IJSON_MAX)
    next_decision_execution_id: UuidString
    next_decision_project_epoch: int = Field(ge=0, le=_IJSON_MAX)
    next_decision_generation: int = Field(ge=1, le=_IJSON_MAX)
    next_decision_knowledge_revision: int = Field(ge=0, le=_IJSON_MAX)
    next_decision_planning_revision: int = Field(ge=0, le=_IJSON_MAX)
    next_decision_event_seq: int = Field(ge=1, le=_IJSON_MAX)
    next_snapshot_sha256: Digest


class ManagedCallRecord(_StrictModel):
    ordinal: int = Field(ge=1, le=256)
    call_id: Annotated[str, Field(pattern=r"^pi1-[0-9a-f]{64}$")]
    tool_name: Literal["publish_observation", "finish_step", "read_artifact"]
    status: Literal["success", "refusal", "failure", "timeout", "uncertain"]
    charged_bytes: int = Field(ge=0, le=_MAX_EVIDENCE_BYTES)
    artifact_id: Annotated[str | None, Field(default=None, pattern=r"^art_[0-9a-f]{32}$")]
    fact_id: Annotated[str | None, Field(default=None, pattern=r"^f[0-9]{3,19}$")]
    step_id: SafeId | None = None
    outcome_fact_id: Annotated[str | None, Field(default=None, pattern=r"^f[0-9]{3,19}$")]

    @model_validator(mode="after")
    def only_relevant_references(self) -> "ManagedCallRecord":
        if self.tool_name == "publish_observation":
            if self.status == "success" and (self.artifact_id is None or self.fact_id is None):
                raise ValueError("successful publish must link one Artifact and Fact")
            if self.step_id is not None or self.outcome_fact_id is not None:
                raise ValueError("publish record contains an unrelated reference")
        elif self.tool_name == "finish_step":
            if self.status == "success" and (self.step_id is None or self.outcome_fact_id is None):
                raise ValueError("successful finish must link one Step and outcome Fact")
            if self.artifact_id is not None or self.fact_id is not None:
                raise ValueError("finish record contains an unrelated reference")
            if self.charged_bytes != 0:
                raise ValueError("finish records charge zero bytes")
        elif any(value is not None for value in (self.fact_id, self.step_id, self.outcome_fact_id)):
            raise ValueError("read record contains an unrelated reference")
        elif self.status == "success" and self.artifact_id is None:
            raise ValueError("successful read must identify its Artifact")
        return self


class RedactedObjectiveTrace(_StrictModel):
    schema_version: Literal["rabbit-objective-trace/v1"]
    run_id: Annotated[str, Field(pattern=r"^run-[0-9a-f]{32}$")]
    manifest_sha256: Digest
    elapsed_ms: int = Field(ge=0, le=_IJSON_MAX)
    timed_out: bool
    usage: UsageRecord
    linkage: EvidenceLink
    managed_calls: tuple[ManagedCallRecord, ...] = Field(min_length=2, max_length=256)

    @model_validator(mode="after")
    def ordered_calls_and_usage(self) -> "RedactedObjectiveTrace":
        ordinals = [record.ordinal for record in self.managed_calls]
        call_ids = [record.call_id for record in self.managed_calls]
        charged_bytes = sum(record.charged_bytes for record in self.managed_calls)
        if ordinals != list(range(1, len(self.managed_calls) + 1)):
            raise ValueError("managed call ordinals must be exactly 1..N")
        if len(call_ids) != len(set(call_ids)):
            raise ValueError("managed call IDs must be unique")
        if self.usage.tool_call_count is not None and self.usage.tool_call_count != len(self.managed_calls):
            raise ValueError("tool_call_count must bind the recorded managed calls")
        if self.usage.tool_bytes is not None and self.usage.tool_bytes != charged_bytes:
            raise ValueError("tool_bytes must bind the charged managed-call bytes")
        return self


class EvidenceFile(_StrictModel):
    role: Literal["actual_artifact", "expected_oracle", "decision_snapshot"]
    filename: Literal["actual.bin", "expected.bin", "snapshot.json"]
    byte_length: int = Field(ge=0, le=_MAX_EVIDENCE_BYTES)
    sha256: Digest


class PrivateEvidenceBundleIndex(_StrictModel):
    schema_version: Literal["rabbit-private-evidence/v1"]
    run_id: Annotated[str, Field(pattern=r"^run-[0-9a-f]{32}$")]
    manifest_sha256: Digest
    trace_sha256: Digest
    files: tuple[EvidenceFile, EvidenceFile, EvidenceFile]

    @model_validator(mode="after")
    def fixed_files(self) -> "PrivateEvidenceBundleIndex":
        expected = {
            "actual_artifact": "actual.bin",
            "expected_oracle": "expected.bin",
            "decision_snapshot": "snapshot.json",
        }
        observed = {item.role: item.filename for item in self.files}
        if observed != expected or len({item.filename for item in self.files}) != 3:
            raise ValueError("private evidence index must contain each fixed file exactly once")
        return self


ReasonCode = Literal[
    "evidence_match",
    "evidence_mismatch",
    "wall_budget_exceeded",
    "input_token_budget_exceeded",
    "output_token_budget_exceeded",
    "tool_byte_budget_exceeded",
    "tool_call_budget_exceeded",
    "cost_budget_exceeded",
    "concurrency_budget_exceeded",
    "input_digest_mismatch",
    "structural_linkage_invalid",
    "evidence_integrity_invalid",
]


class ObjectiveEvaluationResult(_StrictModel):
    schema_version: Literal["rabbit-objective-result/v1"]
    run_id: Annotated[str, Field(pattern=r"^run-[0-9a-f]{32}$")]
    evaluator_contract: Literal["exact-evidence-v1"]
    manifest_sha256: Digest
    trace_sha256: Digest
    evidence_bundle_sha256: Digest
    verdict: Literal["accepted", "rejected", "censored", "invalid"]
    solved: bool
    reason_code: ReasonCode
    linkage_verified: bool
    timed_out: bool
    elapsed_ms: int = Field(ge=0, le=_IJSON_MAX)
    usage: UsageRecord
    budget_observation_complete: bool

    @model_validator(mode="after")
    def verdict_invariants(self) -> "ObjectiveEvaluationResult":
        if self.solved != (self.verdict == "accepted"):
            raise ValueError("solved is true exactly for accepted results")
        if self.verdict == "accepted" and (
            self.reason_code != "evidence_match" or not self.linkage_verified or self.timed_out
        ):
            raise ValueError("accepted result is inconsistent")
        if self.verdict == "rejected" and (
            self.reason_code != "evidence_mismatch" or not self.linkage_verified or self.timed_out
        ):
            raise ValueError("rejected result is inconsistent")
        if self.verdict == "censored" and self.reason_code not in {
            "wall_budget_exceeded", "input_token_budget_exceeded",
            "output_token_budget_exceeded", "tool_byte_budget_exceeded",
            "tool_call_budget_exceeded", "cost_budget_exceeded",
            "concurrency_budget_exceeded",
        }:
            raise ValueError("censored result requires a budget reason")
        if self.verdict == "invalid" and self.reason_code not in {
            "input_digest_mismatch", "structural_linkage_invalid", "evidence_integrity_invalid",
        }:
            raise ValueError("invalid result requires an integrity reason")
        if self.budget_observation_complete != _budget_observation_complete(self.usage):
            raise ValueError("budget observation completeness is inconsistent")
        if self.reason_code == "wall_budget_exceeded" and not self.timed_out:
            raise ValueError("wall budget censoring must be marked timed out")
        return self


def _sha256(raw: bytes) -> str:
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def canonical_bytes(model: BaseModel) -> bytes:
    return rfc8785.dumps(model.model_dump(mode="json", by_alias=True))


def session_bundle_sha256(
    *,
    provider: str,
    model: str,
    integration: str,
    prompt_sha256: str,
    prompt_bundle_sha256: str,
    tool_registry_sha256: str,
    redaction_policy_sha256: str,
    budgets: RunBudgets,
) -> str:
    raw = rfc8785.dumps({
        "provider": provider,
        "model": model,
        "integration": integration,
        "prompt_sha256": prompt_sha256,
        "prompt_bundle_sha256": prompt_bundle_sha256,
        "tool_registry_sha256": tool_registry_sha256,
        "redaction_policy_sha256": redaction_policy_sha256,
        "budgets": budgets.model_dump(mode="json", by_alias=True),
    })
    return _sha256(raw)


def derive_source_state(source_root: Path) -> tuple[str, bool]:
    root = source_root.resolve(strict=True)
    if root != source_root or not root.is_dir():
        raise ValueError("trusted source root must be a canonical absolute directory")
    try:
        top = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--show-toplevel"],
            check=True, capture_output=True, text=True,
        ).stdout.strip()
        revision = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "HEAD"],
            check=True, capture_output=True, text=True,
        ).stdout.strip()
        status = subprocess.run(
            ["git", "-C", str(root), "status", "--porcelain=v1", "--untracked-files=all"],
            check=True, capture_output=True, text=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError) as exc:
        raise ValueError("trusted source state is unavailable") from exc
    if Path(top).resolve(strict=True) != root or len(revision) != 40:
        raise ValueError("trusted source root is not the Git worktree root")
    return revision, not bool(status)


def _budget_observation_complete(usage: UsageRecord) -> bool:
    return all(value is not None for value in (
        usage.provider_input_tokens,
        usage.provider_cache_input_tokens,
        usage.provider_output_tokens,
        usage.provider_cost_microusd,
        usage.observed_max_concurrency,
    ))


def _json_failure(message: str) -> NoReturn:
    raise ValueError(message)


def _reject_float(_value: str) -> NoReturn:
    _json_failure("JSON floating-point values are forbidden")


def _parse_int(value: str) -> int:
    parsed = int(value)
    if parsed < -_IJSON_MAX or parsed > _IJSON_MAX:
        _json_failure("JSON integer is outside the I-JSON safe range")
    return parsed


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            _json_failure("duplicate JSON object member")
        result[key] = value
    return result


def _check_depth(value: object, depth: int = 0) -> None:
    if depth > _MAX_DEPTH:
        _json_failure("JSON nesting is too deep")
    if isinstance(value, dict):
        for child in value.values():
            _check_depth(child, depth + 1)
    elif isinstance(value, list):
        for child in value:
            _check_depth(child, depth + 1)


def strict_json_object(raw: bytes, *, maximum_bytes: int) -> dict[str, object]:
    if len(raw) > maximum_bytes:
        raise ValueError("JSON input is oversized")
    try:
        text = raw.decode("utf-8", errors="strict")
        parsed = json.loads(
            text,
            object_pairs_hook=_unique_object,
            parse_int=_parse_int,
            parse_float=_reject_float,
            parse_constant=_reject_float,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
        raise ValueError("JSON input is invalid") from exc
    if not isinstance(parsed, dict):
        raise ValueError("JSON input must be an object")
    _check_depth(parsed)
    try:
        canonical = rfc8785.dumps(parsed)
    except (rfc8785.CanonicalizationError, UnicodeEncodeError) as exc:
        raise ValueError("JSON input is outside the canonical I-JSON subset") from exc
    if not hmac.compare_digest(canonical, raw):
        raise ValueError("JSON input is not canonical")
    return parsed


def _scan_forbidden(content: bytes, forbidden_literals: Sequence[bytes]) -> None:
    for literal in forbidden_literals:
        if literal and literal in content:
            raise ValueError("public content contains a forbidden literal")


def _fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _require_canonical_absolute(path: Path, *, must_exist: bool) -> Path:
    if not path.is_absolute() or path != path.resolve(strict=must_exist):
        raise ValueError("path must be canonical and absolute")
    return path


def _require_private_directory(info: os.stat_result, mode: int) -> None:
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) != mode
    ):
        raise ValueError("directory owner or mode is unsafe")


def atomic_create_new(
    path: Path,
    content: bytes,
    *,
    mode: int = 0o600,
    forbidden_literals: Sequence[bytes] = (),
) -> None:
    _scan_forbidden(content, forbidden_literals)
    parent = path.parent
    if not parent.is_dir():
        raise ValueError("destination parent must already be a directory")
    temporary = parent / f".{path.name}.{secrets.token_hex(16)}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(temporary, flags, mode)
    try:
        written = 0
        while written < len(content):
            count = os.write(fd, content[written:])
            if count <= 0:
                raise OSError("short atomic write")
            written += count
        os.fchmod(fd, mode)
        os.fsync(fd)
        os.link(temporary, path, follow_symlinks=False)
        _fsync_directory(parent)
    finally:
        os.close(fd)
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        else:
            _fsync_directory(parent)


def write_manifest(
    run_dir: Path,
    manifest: ObjectiveRunManifest,
    *,
    source_root: Path,
    forbidden_literals: Sequence[bytes],
) -> str:
    _require_canonical_absolute(run_dir, must_exist=False)
    revision, clean = derive_source_state(source_root)
    if manifest.source_revision != revision or manifest.source_tree_clean is not clean or not clean:
        raise ValueError("manifest source state does not match the trusted worktree")
    run_dir.mkdir(mode=0o700, parents=False, exist_ok=False)
    _fsync_directory(run_dir.parent)
    raw = canonical_bytes(manifest)
    atomic_create_new(run_dir / "manifest.json", raw, mode=0o400, forbidden_literals=forbidden_literals)
    return _sha256(raw)


def write_trace(
    run_dir: Path,
    trace: RedactedObjectiveTrace,
    *,
    forbidden_literals: Sequence[bytes],
) -> str:
    raw = canonical_bytes(trace)
    atomic_create_new(run_dir / "trace.json", raw, mode=0o400, forbidden_literals=forbidden_literals)
    return _sha256(raw)


def _read_fd_once(fd: int, maximum_bytes: int) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = os.read(fd, min(64 * 1024, maximum_bytes + 1 - total))
        if not chunk:
            return b"".join(chunks)
        chunks.append(chunk)
        total += len(chunk)
        if total > maximum_bytes:
            raise ValueError("input file is oversized")


def _open_directory_at(
    parent_fd: int | None, name: str | Path, *, mode: int,
) -> int:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(name, flags, dir_fd=parent_fd)
    try:
        _require_private_directory(os.fstat(fd), mode)
    except Exception:
        os.close(fd)
        raise
    return fd


def _read_regular_at(
    directory_fd: int, name: str, maximum_bytes: int, *, mode: int = 0o400,
) -> bytes:
    if "/" in name or name in {".", ".."}:
        raise ValueError("input filename is unsafe")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    fd = os.open(name, flags, dir_fd=directory_fd)
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != mode
        ):
            raise ValueError("input file owner, mode, type, or link count is unsafe")
        if info.st_size > maximum_bytes:
            raise ValueError("input file is oversized")
        raw = _read_fd_once(fd, maximum_bytes)
        if len(raw) != info.st_size:
            raise ValueError("input file changed while being read")
        return raw
    finally:
        os.close(fd)


def write_private_evidence(
    run_dir: Path,
    *,
    actual: bytes,
    expected: bytes,
    snapshot: bytes,
    manifest_sha256: str,
    trace_sha256: str,
) -> str:
    if any(len(value) > _MAX_EVIDENCE_BYTES for value in (actual, expected, snapshot)):
        raise ValueError("private evidence is oversized")
    _require_canonical_absolute(run_dir, must_exist=True)
    evidence = run_dir / "evidence"
    evidence.mkdir(mode=0o700, exist_ok=False)
    _fsync_directory(run_dir)
    for filename, content in (
        ("actual.bin", actual), ("expected.bin", expected), ("snapshot.json", snapshot),
    ):
        atomic_create_new(evidence / filename, content, mode=0o400)
    return finalize_evidence_bundle(
        run_dir, manifest_sha256=manifest_sha256, trace_sha256=trace_sha256,
    )


def finalize_evidence_bundle(
    run_dir: Path,
    *,
    manifest_sha256: str,
    trace_sha256: str,
) -> str:
    _require_canonical_absolute(run_dir, must_exist=True)
    root_fd = _open_directory_at(None, run_dir, mode=0o700)
    evidence_fd = -1
    try:
        manifest_raw = _read_regular_at(root_fd, "manifest.json", _MAX_PUBLIC_BYTES)
        trace_raw = _read_regular_at(root_fd, "trace.json", _MAX_PUBLIC_BYTES)
        if _sha256(manifest_raw) != manifest_sha256 or _sha256(trace_raw) != trace_sha256:
            raise ValueError("public digest changed before evidence finalization")
        strict_json_object(manifest_raw, maximum_bytes=_MAX_PUBLIC_BYTES)
        manifest = ObjectiveRunManifest.model_validate_json(manifest_raw, strict=True)
        evidence_fd = _open_directory_at(root_fd, "evidence", mode=0o700)
        if set(os.listdir(evidence_fd)) != {"actual.bin", "expected.bin", "snapshot.json"}:
            raise ValueError("private evidence directory has unexpected entries")
        records: list[EvidenceFile] = []
        for role, filename in (
            ("actual_artifact", "actual.bin"),
            ("expected_oracle", "expected.bin"),
            ("decision_snapshot", "snapshot.json"),
        ):
            raw = _read_regular_at(evidence_fd, filename, _MAX_EVIDENCE_BYTES)
            records.append(EvidenceFile(
                role=role, filename=filename, byte_length=len(raw), sha256=_sha256(raw),
            ))
        bundle = PrivateEvidenceBundleIndex(
            schema_version="rabbit-private-evidence/v1",
            run_id=manifest.run_id,
            manifest_sha256=manifest_sha256,
            trace_sha256=trace_sha256,
            files=tuple(records),
        )
        raw = canonical_bytes(bundle)
        atomic_create_new(run_dir / "evidence" / "bundle.json", raw, mode=0o400)
        os.chmod(run_dir / "evidence", 0o500)
        os.fsync(evidence_fd)
        os.fsync(root_fd)
        return _sha256(raw)
    finally:
        if evidence_fd >= 0:
            os.close(evidence_fd)
        os.close(root_fd)


def _load_layout(run_dir: Path) -> tuple[bytes, bytes, bytes, bytes, bytes, bytes]:
    _require_canonical_absolute(run_dir, must_exist=True)
    root_fd = _open_directory_at(None, run_dir, mode=0o700)
    evidence_fd = -1
    try:
        root_entries = set(os.listdir(root_fd))
        if not {"manifest.json", "trace.json", "evidence"}.issubset(root_entries) or (
            root_entries - {"manifest.json", "trace.json", "evidence", "result.json"}
        ):
            raise ValueError("run directory has unexpected entries")
        manifest = _read_regular_at(root_fd, "manifest.json", _MAX_PUBLIC_BYTES)
        trace = _read_regular_at(root_fd, "trace.json", _MAX_PUBLIC_BYTES)
        evidence_fd = _open_directory_at(root_fd, "evidence", mode=0o500)
        if set(os.listdir(evidence_fd)) != {
            "actual.bin", "expected.bin", "snapshot.json", "bundle.json",
        }:
            raise ValueError("private evidence directory has unexpected entries")
        bundle = _read_regular_at(evidence_fd, "bundle.json", _MAX_BUNDLE_BYTES)
        actual = _read_regular_at(evidence_fd, "actual.bin", _MAX_EVIDENCE_BYTES)
        expected = _read_regular_at(evidence_fd, "expected.bin", _MAX_EVIDENCE_BYTES)
        snapshot = _read_regular_at(evidence_fd, "snapshot.json", _MAX_EVIDENCE_BYTES)
        return manifest, trace, bundle, actual, expected, snapshot
    finally:
        if evidence_fd >= 0:
            os.close(evidence_fd)
        os.close(root_fd)


def _result(
    manifest: ObjectiveRunManifest,
    trace: RedactedObjectiveTrace,
    *,
    manifest_digest: str,
    trace_digest: str,
    bundle_digest: str,
    verdict: Literal["accepted", "rejected", "censored", "invalid"],
    reason: ReasonCode,
    linkage_verified: bool,
) -> ObjectiveEvaluationResult:
    return ObjectiveEvaluationResult(
        schema_version="rabbit-objective-result/v1",
        run_id=manifest.run_id,
        evaluator_contract="exact-evidence-v1",
        manifest_sha256=manifest_digest,
        trace_sha256=trace_digest,
        evidence_bundle_sha256=bundle_digest,
        verdict=verdict,
        solved=verdict == "accepted",
        reason_code=reason,
        linkage_verified=linkage_verified,
        timed_out=trace.timed_out or trace.elapsed_ms >= manifest.budgets.wall_ms,
        elapsed_ms=trace.elapsed_ms,
        usage=trace.usage,
        budget_observation_complete=_budget_observation_complete(trace.usage),
    )


def _managed_linkage_valid(trace: RedactedObjectiveTrace) -> bool:
    link = trace.linkage
    publishes = [
        item for item in trace.managed_calls
        if item.tool_name == "publish_observation" and item.status == "success"
    ]
    finishes = [
        item for item in trace.managed_calls
        if item.tool_name == "finish_step" and item.status == "success"
    ]
    matching_publishes = [
        item for item in publishes
        if item.artifact_id == link.artifact_id and item.fact_id == link.fact_id
        and item.charged_bytes == link.artifact_byte_length
    ]
    matching_finishes = [
        item for item in finishes
        if item.step_id == link.step_id and item.outcome_fact_id == link.outcome_fact_id
    ]
    selected_reads = [
        item for item in trace.managed_calls
        if item.tool_name == "read_artifact"
        and item.status == "success"
        and item.artifact_id == link.artifact_id
    ]
    return (
        len(publishes) == len(matching_publishes) == 1
        and len(finishes) == len(matching_finishes) == 1
        and all(item.charged_bytes == link.artifact_byte_length for item in selected_reads)
        and matching_publishes[0].ordinal < matching_finishes[0].ordinal
        and matching_finishes[0] is trace.managed_calls[-1]
        and not any(
            item.status == "uncertain" and item.tool_name in {"publish_observation", "finish_step"}
            for item in trace.managed_calls
        )
    )


def _snapshot_linkage_valid(
    snapshot_raw: bytes,
    trace: RedactedObjectiveTrace,
    actual: bytes,
) -> bool:
    try:
        strict_json_object(snapshot_raw, maximum_bytes=_MAX_EVIDENCE_BYTES)
        snapshot = ProjectDetail.model_validate_json(snapshot_raw, strict=True)
        if rfc8785.dumps(snapshot.model_dump(mode="json", by_alias=True)) != snapshot_raw:
            return False
    except (ValueError, TypeError, rfc8785.CanonicalizationError):
        return False
    link = trace.linkage
    if (
        snapshot.project.id != link.project_id
        or snapshot.project.project_epoch != link.next_decision_project_epoch
        or link.finish_project_epoch != link.next_decision_project_epoch
        or link.finish_knowledge_revision != link.next_decision_knowledge_revision
        or link.finish_planning_revision != link.next_decision_planning_revision
        or link.finish_event_seq + 1 != link.next_decision_event_seq
        or _sha256(snapshot_raw) != link.next_snapshot_sha256
        or len(actual) != link.artifact_byte_length
        or _sha256(actual) != link.artifact_sha256
        or link.fact_id != link.outcome_fact_id
    ):
        return False
    facts = [fact for fact in snapshot.facts if fact.id == link.fact_id]
    steps = [step for step in snapshot.steps if step.id == link.step_id]
    if len(facts) != 1 or len(steps) != 1:
        return False
    fact, step = facts[0], steps[0]
    return (
        fact.producer_step_id == link.step_id
        and fact.producer_execution_id == link.execution_id
        and fact.artifact_ids == [link.artifact_id]
        and step.to == link.fact_id
        and step.concluded_at is not None
        and step.abandoned is False
        and _managed_linkage_valid(trace)
    )


def _budget_reason(manifest: ObjectiveRunManifest, trace: RedactedObjectiveTrace) -> ReasonCode | None:
    budget, usage = manifest.budgets, trace.usage
    if trace.timed_out or trace.elapsed_ms >= budget.wall_ms:
        return "wall_budget_exceeded"
    known_input = [
        value for value in (usage.provider_input_tokens, usage.provider_cache_input_tokens)
        if value is not None
    ]
    derived_tool_bytes = sum(record.charged_bytes for record in trace.managed_calls)
    checks: tuple[tuple[int | None, int, ReasonCode], ...] = (
        (sum(known_input) if known_input else None, budget.max_input_tokens, "input_token_budget_exceeded"),
        (usage.provider_output_tokens, budget.max_output_tokens, "output_token_budget_exceeded"),
        (derived_tool_bytes, budget.max_tool_bytes, "tool_byte_budget_exceeded"),
        (len(trace.managed_calls), budget.max_tool_calls, "tool_call_budget_exceeded"),
        (usage.provider_cost_microusd, budget.max_cost_microusd, "cost_budget_exceeded"),
        (usage.observed_max_concurrency, budget.max_concurrency, "concurrency_budget_exceeded"),
    )
    for observed, limit, reason in checks:
        if observed is not None and observed > limit:
            return reason
    return None


def evaluate_run(run_dir: Path) -> ObjectiveEvaluationResult:
    manifest_raw, trace_raw, bundle_raw, actual, expected, snapshot = _load_layout(run_dir)
    strict_json_object(manifest_raw, maximum_bytes=_MAX_PUBLIC_BYTES)
    manifest = ObjectiveRunManifest.model_validate_json(manifest_raw, strict=True)
    manifest_digest = _sha256(manifest_raw)
    bundle_digest = _sha256(bundle_raw)

    # Once identity is established, malformed/tampered inputs become a deterministic invalid result.
    try:
        strict_json_object(trace_raw, maximum_bytes=_MAX_PUBLIC_BYTES)
        trace = RedactedObjectiveTrace.model_validate_json(trace_raw, strict=True)
    except (ValueError, TypeError):
        fallback = RedactedObjectiveTrace(
            schema_version="rabbit-objective-trace/v1",
            run_id=manifest.run_id,
            manifest_sha256=manifest_digest,
            elapsed_ms=0,
            timed_out=False,
            usage=UsageRecord(),
            linkage=EvidenceLink(
                project_id="invalid", step_id="invalid",
                execution_id="00000000-0000-4000-8000-000000000000",
                artifact_id="art_" + "0" * 32, artifact_byte_length=0,
                artifact_sha256="sha256:" + "0" * 64,
                fact_id="f000", outcome_fact_id="f000",
                finish_project_epoch=0, finish_knowledge_revision=0,
                finish_planning_revision=0, finish_event_seq=1,
                next_decision_execution_id="00000000-0000-4000-8000-000000000000",
                next_decision_project_epoch=0, next_decision_generation=1,
                next_decision_knowledge_revision=0, next_decision_planning_revision=0,
                next_decision_event_seq=1, next_snapshot_sha256="sha256:" + "0" * 64,
            ),
            managed_calls=(
                ManagedCallRecord(
                    ordinal=1, call_id="pi1-" + "0" * 64,
                    tool_name="publish_observation", status="refusal", charged_bytes=0,
                ),
                ManagedCallRecord(
                    ordinal=2, call_id="pi1-" + "1" * 64,
                    tool_name="finish_step", status="refusal", charged_bytes=0,
                ),
            ),
        )
        return _result(
            manifest, fallback, manifest_digest=manifest_digest,
            trace_digest=_sha256(trace_raw), bundle_digest=bundle_digest,
            verdict="invalid", reason="input_digest_mismatch", linkage_verified=False,
        )
    trace_digest = _sha256(trace_raw)
    try:
        strict_json_object(bundle_raw, maximum_bytes=_MAX_BUNDLE_BYTES)
        bundle = PrivateEvidenceBundleIndex.model_validate_json(bundle_raw, strict=True)
    except (ValueError, TypeError):
        return _result(
            manifest, trace, manifest_digest=manifest_digest, trace_digest=trace_digest,
            bundle_digest=bundle_digest, verdict="invalid",
            reason="evidence_integrity_invalid", linkage_verified=False,
        )
    if (
        trace.run_id != manifest.run_id
        or trace.manifest_sha256 != manifest_digest
        or bundle.run_id != manifest.run_id
        or bundle.manifest_sha256 != manifest_digest
        or bundle.trace_sha256 != trace_digest
    ):
        return _result(
            manifest, trace, manifest_digest=manifest_digest, trace_digest=trace_digest,
            bundle_digest=bundle_digest, verdict="invalid",
            reason="input_digest_mismatch", linkage_verified=False,
        )
    values = {"actual.bin": actual, "expected.bin": expected, "snapshot.json": snapshot}
    for record in bundle.files:
        raw = values[record.filename]
        if len(raw) != record.byte_length or _sha256(raw) != record.sha256:
            return _result(
                manifest, trace, manifest_digest=manifest_digest, trace_digest=trace_digest,
                bundle_digest=bundle_digest, verdict="invalid",
                reason="evidence_integrity_invalid", linkage_verified=False,
            )
    if not _snapshot_linkage_valid(snapshot, trace, actual):
        return _result(
            manifest, trace, manifest_digest=manifest_digest, trace_digest=trace_digest,
            bundle_digest=bundle_digest, verdict="invalid",
            reason="structural_linkage_invalid", linkage_verified=False,
        )
    budget_reason = _budget_reason(manifest, trace)
    if budget_reason is not None:
        return _result(
            manifest, trace, manifest_digest=manifest_digest, trace_digest=trace_digest,
            bundle_digest=bundle_digest, verdict="censored", reason=budget_reason,
            linkage_verified=True,
        )
    matches = len(actual) == len(expected) and hmac.compare_digest(
        hashlib.sha256(actual).digest(), hashlib.sha256(expected).digest()
    )
    return _result(
        manifest, trace, manifest_digest=manifest_digest, trace_digest=trace_digest,
        bundle_digest=bundle_digest, verdict="accepted" if matches else "rejected",
        reason="evidence_match" if matches else "evidence_mismatch",
        linkage_verified=True,
    )


def _parse_result(raw: bytes) -> ObjectiveEvaluationResult:
    strict_json_object(raw, maximum_bytes=_MAX_PUBLIC_BYTES)
    return ObjectiveEvaluationResult.model_validate_json(raw, strict=True)


def _open_result_directory(path: Path) -> int:
    _require_canonical_absolute(path, must_exist=False)
    try:
        path.mkdir(mode=0o700, parents=False, exist_ok=False)
    except FileExistsError:
        pass
    else:
        _fsync_directory(path.parent)
    return _open_directory_at(None, path, mode=0o700)


def _same_inode(left: os.stat_result, right: os.stat_result) -> bool:
    return (left.st_dev, left.st_ino) == (right.st_dev, right.st_ino)


def run_evaluator_subprocess(
    run_dir: Path,
    result_path: Path,
    *,
    expected_manifest_sha256: str,
    expected_trace_sha256: str,
    expected_evidence_bundle_sha256: str,
    timeout_seconds: float = 30.0,
    forbidden_literals: Sequence[bytes] = (),
    before_publish: Callable[[ObjectiveEvaluationResult], None] | None = None,
) -> ObjectiveEvaluationResult:
    _require_canonical_absolute(run_dir, must_exist=True)
    _require_canonical_absolute(result_path, must_exist=False)
    if result_path.name != "result.json":
        raise ValueError("result path must use the fixed filename")
    if (
        run_dir == result_path.parent
        or run_dir in result_path.parent.parents
        or result_path.parent in run_dir.parents
    ):
        raise ValueError("run and result roots must be disjoint")
    result_fd = _open_result_directory(result_path.parent)
    staging_name = f".result.{secrets.token_hex(16)}.stage"
    stage_fd = -1
    promoted = False
    try:
        run_resolved = run_dir.resolve(strict=True)
        result_resolved = result_path.parent.resolve(strict=True)
        if (
            run_resolved == result_resolved
            or run_resolved in result_resolved.parents
            or result_resolved in run_resolved.parents
            or _same_inode(os.stat(run_resolved), os.fstat(result_fd))
        ):
            raise ValueError("run and result roots must be physically disjoint")
        try:
            os.stat(result_path.name, dir_fd=result_fd, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise FileExistsError(errno.EEXIST, "result already exists", result_path)
        manifest_raw, trace_raw, bundle_raw, _actual, _expected, _snapshot = _load_layout(run_dir)
        manifest_digest, trace_digest, bundle_digest = map(
            _sha256, (manifest_raw, trace_raw, bundle_raw)
        )
        if (
            manifest_digest != expected_manifest_sha256
            or trace_digest != expected_trace_sha256
            or bundle_digest != expected_evidence_bundle_sha256
        ):
            raise ValueError("evaluator inputs changed after the caller retained their digests")
        strict_json_object(manifest_raw, maximum_bytes=_MAX_PUBLIC_BYTES)
        manifest = ObjectiveRunManifest.model_validate_json(manifest_raw, strict=True)
        flags = os.O_RDWR | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        stage_fd = os.open(staging_name, flags, 0o600, dir_fd=result_fd)
        initial_stage = os.fstat(stage_fd)
        command = [
            sys.executable, "-I", "-m", "cairn.objective_evaluator", "evaluate",
            "--run-dir", str(run_dir), "--result-fd", str(stage_fd),
        ]
        try:
            completed = subprocess.run(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env={"LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "PYTHONHASHSEED": "0"},
                close_fds=True,
                pass_fds=(stage_fd,),
                timeout=timeout_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise TimeoutError("objective evaluator timed out") from exc
        if completed.returncode != 0:
            raise RuntimeError(f"objective evaluator exited {completed.returncode}")
        current_stage = os.fstat(stage_fd)
        if (
            not _same_inode(initial_stage, current_stage)
            or not stat.S_ISREG(current_stage.st_mode)
            or current_stage.st_uid != os.getuid()
            or stat.S_IMODE(current_stage.st_mode) != 0o600
            or current_stage.st_nlink != 1
        ):
            raise ValueError("result staging inode changed")
        os.lseek(stage_fd, 0, os.SEEK_SET)
        raw = _read_fd_once(stage_fd, _MAX_PUBLIC_BYTES)
        result = _parse_result(raw)
        if any(literal and literal in raw for literal in forbidden_literals):
            raise ValueError("objective evaluator result contains forbidden bytes")
        if (
            result.run_id != manifest.run_id
            or result.manifest_sha256 != manifest_digest
            or result.trace_sha256 != trace_digest
            or result.evidence_bundle_sha256 != bundle_digest
        ):
            raise ValueError("objective evaluator result does not bind the expected inputs")
        if not _same_inode(os.stat(result_resolved), os.fstat(result_fd)):
            raise ValueError("result directory path changed during evaluation")
        if before_publish is not None:
            before_publish(result)
        if not _same_inode(os.stat(result_resolved), os.fstat(result_fd)):
            raise ValueError("result directory path changed before promotion")
        os.fsync(stage_fd)
        held_stage = os.fstat(stage_fd)
        named_stage = os.stat(staging_name, dir_fd=result_fd, follow_symlinks=False)
        if (
            not _same_inode(initial_stage, held_stage)
            or not _same_inode(named_stage, held_stage)
            or held_stage.st_nlink != 1
        ):
            raise ValueError("result staging name changed before promotion")
        try:
            os.link(
                staging_name, result_path.name,
                src_dir_fd=result_fd, dst_dir_fd=result_fd, follow_symlinks=False,
            )
            promoted = True
            held_stage = os.fstat(stage_fd)
            linked_stage = os.stat(staging_name, dir_fd=result_fd, follow_symlinks=False)
            linked_final = os.stat(result_path.name, dir_fd=result_fd, follow_symlinks=False)
            if (
                not _same_inode(initial_stage, held_stage)
                or not _same_inode(linked_stage, held_stage)
                or not _same_inode(linked_final, held_stage)
                or held_stage.st_nlink != 2
                or linked_stage.st_nlink != 2
                or linked_final.st_nlink != 2
            ):
                raise ValueError("result promotion did not preserve the held staging inode")
            os.fsync(result_fd)
            os.unlink(staging_name, dir_fd=result_fd)
            held_stage = os.fstat(stage_fd)
            final = os.stat(result_path.name, dir_fd=result_fd, follow_symlinks=False)
            if (
                not _same_inode(initial_stage, held_stage)
                or not _same_inode(final, held_stage)
                or held_stage.st_nlink != 1
                or final.st_nlink != 1
            ):
                raise ValueError("result final inode changed during promotion")
            os.fsync(result_fd)
        except Exception:
            if promoted:
                try:
                    os.unlink(result_path.name, dir_fd=result_fd)
                    os.fsync(result_fd)
                except OSError:
                    pass
                promoted = False
            raise
        return result
    finally:
        if stage_fd >= 0:
            os.close(stage_fd)
        try:
            os.unlink(staging_name, dir_fd=result_fd)
        except FileNotFoundError:
            pass
        else:
            os.fsync(result_fd)
        os.close(result_fd)


def _write_result_fd(fd: int, result: ObjectiveEvaluationResult) -> None:
    raw = canonical_bytes(result)
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != 0:
        raise ValueError("result descriptor is unsafe")
    written = 0
    while written < len(raw):
        count = os.write(fd, raw[written:])
        if count <= 0:
            raise OSError("short result write")
        written += count
    os.fsync(fd)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m cairn.objective_evaluator", add_help=False)
    parser.add_argument("command", choices=("evaluate",))
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--result-fd", required=True, type=int)
    try:
        arguments = parser.parse_args(argv)
    except SystemExit:
        return 64
    try:
        run_dir = Path(arguments.run_dir)
        if not run_dir.is_absolute() or arguments.result_fd < 3:
            return 64
        result = evaluate_run(run_dir)
    except (OSError, ValueError, TypeError):
        return 65
    except Exception:
        return 70
    try:
        _write_result_fd(arguments.result_fd, result)
    except Exception:
        return 70
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
