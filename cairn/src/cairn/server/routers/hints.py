import json
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Request, Response
import rfc8785

from cairn.server.commands import (
    IdempotencyConflict,
    canonical_request_hash,
    load_receipt,
    record_receipt,
)
from cairn.server.db import get_conn
from cairn.server.models import CreateHintRequest, Hint
from cairn.server.services import check_project_hint_writable, next_hint_id, utcnow

router = APIRouter(tags=["hints"])


@router.post(
    "/projects/{project_id}/hints",
    response_model=Hint,
    status_code=201,
)
def create_hint(
    project_id: str,
    body: CreateHintRequest,
    request: Request,
    response: Response,
    submission_key: Annotated[
        str, Header(alias="Idempotency-Key", min_length=1, max_length=128)
    ],
):
    actor_id = getattr(request.state, "actor_id", None)
    if not actor_id:
        raise HTTPException(401, "Authenticated actor required")
    path = f"/projects/{project_id}/hints"
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=body.model_dump(mode="json"),
            identity=None,
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    replayed = False
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        check_project_hint_writable(conn, project_id)
        try:
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(
                409,
                {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
            ) from exc

        if receipt is not None:
            result = Hint.model_validate(receipt.response_body)
            metadata = receipt.response_meta
            replayed = True
        else:
            counters = conn.execute(
                "SELECT typeof(knowledge_revision), knowledge_revision, "
                "typeof(planning_revision), planning_revision, "
                "typeof(event_seq), event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
            if (
                counters is None
                or counters[0] != "integer"
                or counters[2] != "integer"
                or counters[4] != "integer"
                or not 0 <= counters[1] < 2**53 - 1
                or not 0 <= counters[3] <= 2**53 - 1
                or not 0 <= counters[5] < 2**53 - 1
            ):
                raise HTTPException(
                    409,
                    {"code": "PROJECT_REVISION_LIMIT", "message": "Project counters cannot be advanced safely"},
                )
            now = utcnow()
            hint_id = next_hint_id(conn, project_id)
            conn.execute(
                "INSERT INTO hints (id, project_id, content, creator, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (hint_id, project_id, body.content, body.creator, now),
            )
            conn.execute(
                "UPDATE projects SET knowledge_revision = knowledge_revision + 1, "
                "event_seq = event_seq + 1 WHERE id = ?",
                (project_id,),
            )
            revisions = conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
            conn.execute(
                "INSERT INTO events "
                "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
                "VALUES (?, ?, 'hint.created', NULL, ?, ?, ?)",
                (
                    project_id,
                    revisions["event_seq"],
                    actor_id,
                    now,
                    json.dumps({"hint_id": hint_id}, separators=(",", ":")),
                ),
            )
            result = Hint(
                id=hint_id,
                content=body.content,
                creator=body.creator,
                created_at=now,
            )
            metadata = {
                "knowledge_revision": revisions["knowledge_revision"],
                "planning_revision": revisions["planning_revision"],
                "event_seq": revisions["event_seq"],
            }
            record_receipt(
                conn,
                scope_key=f"project:{project_id}",
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                method="POST",
                path=path,
                execution_id=None,
                status_code=201,
                response_body=result.model_dump(mode="json"),
                response_meta=metadata,
                created_at=now,
            )

        if any(
            type(metadata.get(name)) is not int
            or not 0 <= metadata[name] <= 2**53 - 1
            for name in ("knowledge_revision", "planning_revision", "event_seq")
        ):
            raise HTTPException(
                409,
                {"code": "PROJECT_REVISION_LIMIT", "message": "Hint receipt counters are outside the protocol boundary"},
            )

    response.headers["X-Rabbit-Knowledge-Revision"] = str(metadata["knowledge_revision"])
    response.headers["X-Rabbit-Planning-Revision"] = str(metadata["planning_revision"])
    response.headers["X-Rabbit-Event-Seq"] = str(metadata["event_seq"])
    response.headers["X-Rabbit-Receipt-Replayed"] = str(replayed).lower()
    return result
