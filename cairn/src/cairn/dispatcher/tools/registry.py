from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
import json
from types import MappingProxyType
from typing import Literal

from cairn.dispatcher.tools.domain import (
    CaptureLocalObservationDraft,
    FinishStepDraft,
    ObservationDraft,
    PublishArtifactObservationDraft,
    ReadArtifactDraft,
    ToolArguments,
)

SideEffect = Literal[
    "read_only", "workspace_write", "external_idempotent",
    "external_non_idempotent", "destructive",
]
ReplayPolicy = Literal["safe", "same_invocation_key", "never_auto"]


def _freeze(value: object) -> object:
    if isinstance(value, Mapping):
        return MappingProxyType({str(key): _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


def _plain(value: object) -> object:
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_plain(item) for item in value]
    return value


@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    version: str
    capability: str
    description: str
    side_effect: SideEffect
    replay: ReplayPolicy
    timeout_seconds: int
    max_output_bytes: int
    input_schema: Mapping[str, object]
    argument_type: type[ToolArguments]

    def __post_init__(self) -> None:
        object.__setattr__(self, "input_schema", _freeze(self.input_schema))

    def validate(self, arguments: object) -> ToolArguments:
        if type(arguments) is not self.argument_type:
            raise ValueError(f"{self.name} arguments have the wrong type")
        return arguments

    def canonical_record(self) -> dict[str, object]:
        return {
            "name": self.name,
            "version": self.version,
            "capability": self.capability,
            "description": self.description,
            "side_effect": self.side_effect,
            "replay": self.replay,
            "timeout_seconds": self.timeout_seconds,
            "max_output_bytes": self.max_output_bytes,
            "input_schema": _plain(self.input_schema),
            "argument_type": f"{self.argument_type.__module__}.{self.argument_type.__qualname__}",
        }


class ToolRegistry:
    def __init__(self, specs: tuple[ToolSpec, ...]) -> None:
        if not specs or len({spec.name for spec in specs}) != len(specs):
            raise ValueError("Tool names must be non-empty and unique")
        self._specs = tuple(sorted(specs, key=lambda spec: spec.name))
        self._by_name = MappingProxyType({spec.name: spec for spec in self._specs})

    @property
    def specs(self) -> tuple[ToolSpec, ...]:
        return self._specs

    def get(self, name: str) -> ToolSpec | None:
        return self._by_name.get(name)

    def schemas(self) -> tuple[dict[str, object], ...]:
        return tuple(
            {
                "name": spec.name,
                "description": spec.description,
                "input_schema": _plain(spec.input_schema),
            }
            for spec in self._specs
        )

    @property
    def sha256(self) -> str:
        encoded = json.dumps(
            [spec.canonical_record() for spec in self._specs],
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


_ARTIFACT_SCHEMA: dict[str, object] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["content", "kind", "media_type", "redaction"],
    "properties": {
        "content": {"type": "string", "contentEncoding": "base64", "description": "host-owned evidence bytes"},
        "kind": {"enum": ["tool_output", "http_request", "http_response", "screenshot", "diagnostic"]},
        "media_type": {"type": "string", "minLength": 3, "maxLength": 255},
        "redaction": {"enum": ["none", "credentials_removed"]},
    },
}

DEFAULT_TOOL_REGISTRY = ToolRegistry(
    (
        ToolSpec(
            name="capture_local_observation",
            version="1",
            capability="controller_host_observation",
            description="Capture one preloaded host observation resource by opaque ID.",
            side_effect="external_idempotent",
            replay="same_invocation_key",
            timeout_seconds=30,
            max_output_bytes=128 * 1024,
            input_schema={
                "type": "object",
                "additionalProperties": False,
                "required": ["resource_id"],
                "properties": {
                    "resource_id": {"type": "string", "minLength": 1, "maxLength": 128},
                },
            },
            argument_type=CaptureLocalObservationDraft,
        ),
        ToolSpec(
            name="publish_observation",
            version="1",
            capability="controller_evidence",
            description="Register host-owned evidence and publish one execution-owned Fact.",
            side_effect="external_idempotent",
            replay="same_invocation_key",
            timeout_seconds=30,
            max_output_bytes=16 * 1024,
            input_schema={
                "type": "object",
                "additionalProperties": False,
                "required": ["description", "artifact"],
                "properties": {
                    "description": {"type": "string", "minLength": 1, "maxLength": 16 * 1024},
                    "kind": {"enum": ["observation", "inference", "negative_result", "execution_error"]},
                    "source_fact_ids": {
                        "type": "array", "maxItems": 64, "uniqueItems": True,
                        "items": {"type": "string", "minLength": 1, "maxLength": 256},
                    },
                    "artifact": _ARTIFACT_SCHEMA,
                },
            },
            argument_type=ObservationDraft,
        ),
        ToolSpec(
            name="publish_artifact_observation",
            version="1",
            capability="controller_evidence",
            description="Publish one execution-owned Fact referencing an existing execution-owned Artifact.",
            side_effect="external_idempotent",
            replay="same_invocation_key",
            timeout_seconds=30,
            max_output_bytes=16 * 1024,
            input_schema={
                "type": "object",
                "additionalProperties": False,
                "required": ["artifact_id", "description"],
                "properties": {
                    "artifact_id": {"type": "string", "pattern": "^art_[0-9a-f]{32}$"},
                    "description": {"type": "string", "minLength": 1, "maxLength": 16 * 1024},
                    "kind": {"enum": ["observation", "inference", "negative_result", "execution_error"]},
                    "source_fact_ids": {
                        "type": "array", "maxItems": 64, "uniqueItems": True,
                        "items": {"type": "string", "minLength": 1, "maxLength": 256},
                    },
                },
            },
            argument_type=PublishArtifactObservationDraft,
        ),
        ToolSpec(
            name="finish_step",
            version="1",
            capability="controller_finish",
            description="Finish this execution by referencing one Fact it produced.",
            side_effect="external_idempotent",
            replay="same_invocation_key",
            timeout_seconds=30,
            max_output_bytes=16 * 1024,
            input_schema={
                "type": "object",
                "additionalProperties": False,
                "required": ["outcome_fact_id"],
                "properties": {
                    "outcome_fact_id": {"type": "string", "minLength": 1, "maxLength": 256},
                },
            },
            argument_type=FinishStepDraft,
        ),
        ToolSpec(
            name="read_artifact",
            version="1",
            capability="controller_evidence_read",
            description="Read one verified Artifact in full when it fits the execution result budget.",
            side_effect="read_only",
            replay="safe",
            timeout_seconds=30,
            max_output_bytes=8 * 1024 * 1024,
            input_schema={
                "type": "object",
                "additionalProperties": False,
                "required": ["artifact_id"],
                "properties": {
                    "artifact_id": {"type": "string", "pattern": "^art_[0-9a-f]{32}$"},
                },
            },
            argument_type=ReadArtifactDraft,
        ),
    )
)


def render_tool_schemas(registry: ToolRegistry = DEFAULT_TOOL_REGISTRY) -> tuple[dict[str, object], ...]:
    """Return transport-neutral copies suitable for a future session adapter."""

    return registry.schemas()


def render_tool_prompt_summary(registry: ToolRegistry = DEFAULT_TOOL_REGISTRY) -> str:
    lines = [f"Managed tools (registry {registry.sha256}):"]
    lines.extend(f"- {spec.name}: {spec.description}" for spec in registry.specs)
    return "\n".join(lines)
