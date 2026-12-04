"""Typed reserved fields in the otherwise open Finding.data object."""

from __future__ import annotations

import json
from typing import Annotated, Any, TypedDict, TypeVar

from fastapi import HTTPException
from pydantic import AfterValidator, TypeAdapter, ValidationError


def _utf8_text(value: str) -> str:
    value.encode("utf-8")
    return value


_Text = Annotated[str, AfterValidator(_utf8_text)]
_TextList = list[_Text]
_TextRecords = list[dict[_Text, _Text]]


class FindingEvidenceFields(TypedDict, total=False):
    evidence: _TextList
    location: _Text
    proof: _Text
    impact: _Text
    remediation: _TextList


class FindingIdentityFields(TypedDict, total=False):
    endpoint: _Text
    vulnerability_class: _Text
    input_point: _Text | None
    permission_condition: _Text | None
    affected_location: _Text | None


class FindingReportEnrichment(TypedDict, total=False):
    title: _Text
    description: _Text
    location: _Text
    proof: _Text
    impact: _Text
    remediation: _TextList


class _ReservedFindingFields(FindingEvidenceFields, FindingIdentityFields, total=False):
    proof_packets: _TextRecords
    url: _Text
    report_enrichment: FindingReportEnrichment


_RESERVED_FIELDS = TypeAdapter(_ReservedFindingFields)
_EVIDENCE_FIELDS = TypeAdapter(FindingEvidenceFields)
_IDENTITY_FIELDS = TypeAdapter(FindingIdentityFields)
_ENRICHMENT_FIELDS = TypeAdapter(FindingReportEnrichment)
_TEXT_LIST = TypeAdapter(_TextList)
_TEXT_RECORDS = TypeAdapter(_TextRecords)
_T = TypeVar("_T")
REPORT_ENRICHMENT_FINGERPRINT = "_evidence_fingerprint"


def writable_finding_data(data: dict[str, Any]) -> dict[str, Any]:
    """Strip only the server-managed enrichment stamp, leaving the submitted data intact."""
    enrichment = data.get("report_enrichment")
    if not isinstance(enrichment, dict) or REPORT_ENRICHMENT_FINGERPRINT not in enrichment:
        return data
    writable_enrichment = enrichment.copy()
    del writable_enrichment[REPORT_ENRICHMENT_FINGERPRINT]
    return {**data, "report_enrichment": writable_enrichment}


def validate_new_finding_data(data: dict[str, Any]) -> None:
    """Check new writes without coercing or rewriting the original JSON."""
    try:
        _RESERVED_FIELDS.validate_python(data, strict=True)
    except ValidationError as exc:
        error = exc.errors(include_input=False, include_context=False, include_url=False)[0]
        field = error["loc"][0]
        raise HTTPException(422, f"Invalid Finding data.{field}: {error['msg']}") from exc


def decode_finding_json(raw: str | bytes | None) -> Any:
    try:
        return json.loads(raw) if raw else None
    except (TypeError, ValueError, RecursionError):
        return None


def decode_finding_data(raw: str | bytes | None) -> dict[str, Any]:
    data = decode_finding_json(raw)
    return data if isinstance(data, dict) else {}


def _read_fields(adapter: TypeAdapter[_T], data: dict[str, Any]) -> tuple[_T, bool]:
    try:
        return adapter.validate_python(data, strict=True), False
    except ValidationError as exc:
        invalid = {
            error["loc"][0] for error in exc.errors(
                include_input=False, include_context=False, include_url=False,
            )
        }
    # Drop a malformed field as a unit; never present a partially valid list as complete.
    remaining = {key: value for key, value in data.items() if key not in invalid}
    return adapter.validate_python(remaining, strict=True), True


def read_finding_evidence_fields(data: dict[str, Any]) -> tuple[FindingEvidenceFields, bool]:
    return _read_fields(_EVIDENCE_FIELDS, data)


def read_finding_identity_fields(data: dict[str, Any]) -> FindingIdentityFields | None:
    try:
        return _IDENTITY_FIELDS.validate_python(data, strict=True)
    except ValidationError:
        # A bad discriminator must not be treated as absent for cohort linking.
        return None


def read_finding_report_enrichment(raw: str | bytes | None) -> FindingReportEnrichment:
    enrichment = decode_finding_data(raw).get("report_enrichment")
    if not isinstance(enrichment, dict):
        return {}
    return _read_fields(_ENRICHMENT_FIELDS, enrichment)[0]


def _read_list(adapter: TypeAdapter[list[_T]], value: Any) -> list[_T]:
    try:
        return adapter.validate_python(value, strict=True)
    except ValidationError:
        return []


def projected_text_list(value: Any) -> list[str]:
    return _read_list(_TEXT_LIST, value)


def projected_text_records(value: Any) -> list[dict[str, str]]:
    return _read_list(_TEXT_RECORDS, value)
