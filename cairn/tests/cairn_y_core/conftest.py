from __future__ import annotations

from dataclasses import dataclass, field
import sqlite3

from cairn.dispatcher.config import DispatchConfig
from cairn.dispatcher.protocol.client import ApiResult, DecisionIdentity, ExecuteIdentity
from cairn.dispatcher.workers.base import DriverResult
from cairn.dispatcher.workers.health import HealthResult
from cairn.server import db
from cairn.server.models import (
    Fact, Goal, Hint, Step, ProjectDetail, ProjectMeta,
)


TEST_INTERNAL_TOKEN = "cairn-y-core-test-token"


def configure_authenticated_test_client(monkeypatch) -> dict[str, str]:
    """Enable Rabbit's machine-auth path for copied Cairn-Y API tests.

    Rabbit intentionally protects the product API.  The Cairn-Y core suite is
    exercising FGS behaviour rather than browser login, so it authenticates as
    an in-process dispatcher instead of weakening the application middleware.
    """
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", TEST_INTERNAL_TOKEN)
    return {"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN}


def rewind_v23_test_step_failure_outcome(conn: sqlite3.Connection) -> None:
    for column in ("failure_count", "failure_reason", "outcome"):
        conn.execute(f"ALTER TABLE steps DROP COLUMN {column}")
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V23_SCHEMA_VERSION,))


def rewind_v22_test_automatic_step_retry(conn: sqlite3.Connection) -> None:
    rewind_v23_test_step_failure_outcome(conn)
    # V22 has no schema objects; test rewinds use databases without eligible
    # quarantines, so removing its exact history row restores a V21 prefix.
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V22_SCHEMA_VERSION,))


def rewind_v21_test_project_review_closed_retraction(conn: sqlite3.Connection) -> None:
    rewind_v22_test_automatic_step_retry(conn)
    conn.execute("DROP TRIGGER project_review_update_guard")
    conn.execute(db.V19_MIGRATION_STATEMENTS[-1])
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V21_SCHEMA_VERSION,))


def rewind_v19_test_project_review_storage_high_water(conn: sqlite3.Connection) -> None:
    rewind_v21_test_project_review_closed_retraction(conn)
    conn.execute("DROP TABLE project_review_clock")
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V20_SCHEMA_VERSION,))
    conn.execute("DROP TRIGGER project_review_update_guard")
    conn.execute(db.V18_MIGRATION_STATEMENTS[-1])
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V19_SCHEMA_VERSION,))


def rewind_v18_test_project_review_context_capacity(conn: sqlite3.Connection) -> None:
    rewind_v19_test_project_review_storage_high_water(conn)
    conn.execute("DROP TRIGGER project_review_update_guard")
    conn.execute(db.V17_MIGRATION_STATEMENTS[-1])
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V18_SCHEMA_VERSION,))


def rewind_v17_test_project_review_operator_commands(conn: sqlite3.Connection) -> None:
    rewind_v18_test_project_review_context_capacity(conn)
    conn.execute("DROP TRIGGER project_review_update_guard")
    conn.execute(db.V15_MIGRATION_STATEMENTS[-1])
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V17_SCHEMA_VERSION,))


def rewind_v16_test_project_review_membership(conn: sqlite3.Connection) -> None:
    rewind_v17_test_project_review_operator_commands(conn)
    conn.execute("DROP INDEX project_review_unresolved_roots")
    conn.execute("DROP TABLE project_review_membership")
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V16_SCHEMA_VERSION,))


def rewind_v14_test_project_review_schema(conn: sqlite3.Connection) -> None:
    rewind_v16_test_project_review_membership(conn)
    for table in ("project_review_holds", "project_review_records", "project_review"):
        conn.execute(f"DROP TABLE {table}")
    # Both versions of the overlay are gone; no V15 history may survive this rewind.
    conn.execute("DELETE FROM schema_migrations WHERE version IN (?, ?)", (db.V14_SCHEMA_VERSION, db.V15_SCHEMA_VERSION))


def rewind_v13_test_step_schema(conn: sqlite3.Connection) -> None:
    rewind_v14_test_project_review_schema(conn)
    for column in ("test_condition_fact_ids", "test_method", "test_question", "test_key"):
        conn.execute(f"ALTER TABLE steps DROP COLUMN {column}")
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V13_SCHEMA_VERSION,))


def rewind_v12_test_fact_schema(conn: sqlite3.Connection) -> None:
    rewind_v13_test_step_schema(conn)
    for column in ("test_condition_fact_ids", "test_method", "test_question", "test_key", "test_result"):
        conn.execute(f"ALTER TABLE facts DROP COLUMN {column}")
    conn.execute("DELETE FROM schema_migrations WHERE version = ?", (db.V12_SCHEMA_VERSION,))


def confirm_test_execution_cleanup(
    client, project_id, claim, *, automatic: bool = False,
) -> None:
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    if not automatic:
        # Compatibility tests for the retained manual APIs need historical
        # cleanup authority without exercising V22's event-driven transition.
        with db.get_conn() as conn:
            updated = conn.execute(
                "UPDATE executions SET cleanup_confirmed=1 "
                "WHERE execution_id=? AND project_id=? AND cleanup_confirmed=0",
                (execution_id, project_id),
            )
        assert updated.rowcount in {0, 1}
        with db.get_conn() as conn:
            assert conn.execute(
                "SELECT cleanup_confirmed FROM executions "
                "WHERE execution_id=? AND project_id=?",
                (execution_id, project_id),
            ).fetchone()[0] == 1
        return
    result = client.post(
        f"/projects/{project_id}/executions/{execution_id}/events",
        headers={
            "Idempotency-Key": f"test-cleanup-{execution_id}",
            "X-Rabbit-Execution-Id": execution_id,
            "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        },
        json={"runtime_seq": 1, "type": "cleanup_confirmed", "payload": {
            "supervisor_id": "windows-job-object-v1",
            "processes_remaining": 0,
            "reaped": True,
            "pipes_drained": True,
            "note": "test: owned process group is empty",
        }},
    )
    assert result.status_code == 200, result.text
    assert result.json()["cleanup_confirmed"] is True


def make_config() -> DispatchConfig:
    return DispatchConfig.model_validate(
        {
            "server": "http://127.0.0.1:8000",
            "runtime": {
                "interval": 60,
                "max_workers": 2,
                "max_running_projects": 1,
                "max_project_workers": 2,
                "healthcheck_timeout": 5,
                "prompt_group": "default",
            },
            "tasks": {
                "decide": {"timeout": 10, "max_steps": 3},
                "execute": {"timeout": 10, "conclude_timeout": 5},
            },
            "container": {
                "image": "test-image",
                "network_mode": "host",
                "completed_action": "stop",
            },
            "workers": [
                {
                    "name": "test-worker",
                    "type": "mock",
                    "task_types": ["decide", "execute"],
                    "max_running": 1,
                    "priority": 0,
                }
            ],
        }
    )


def make_project(*, steps: list[Step] | None = None) -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id="proj_001",
            title="test",
            status="active",
            bootstrap_enabled=True,
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=[
            Fact(id="origin", description="start"),
            Fact(id="f001", description="known fact"),
        ],
        steps=steps or [],
        goals=[
            Goal(id="g001", description="finish", status="active",
                 priority=0, created_at="2026-01-01T00:00:00Z"),
        ],
        findings=[],
        hints=[
            Hint(
                id="h001",
                content="use the clue",
                creator="human",
                created_at="2026-01-01T00:00:01Z",
            )
        ],
    )


def make_decision_identity() -> DecisionIdentity:
    return DecisionIdentity(
        execution_id="00000000-0000-4000-8000-000000000002",
        project_epoch=0,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
        knowledge_revision=0,
        planning_revision=0,
        event_seq=1,
        snapshot_sha256="0" * 64,
    )


def make_execute_identity(*, project_epoch: int = 0) -> ExecuteIdentity:
    return ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=project_epoch,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )


def make_step(step_id: str = "s001") -> Step:
    return Step(
        id=step_id,
        from_=["f001"],
        description="investigate",
        creator="decider",
        worker="test-worker",
        priority=0,
        created_at="2026-01-01T00:00:02Z",
    )


# Backward compat
make_intent = make_step


class FakeLease:
    def __init__(self) -> None:
        self.failure = None
        self.started = False
        self.stopped = False

    def start(self) -> None:
        self.started = True

    def stop(self) -> None:
        self.stopped = True

    def admit(self) -> bool:
        return self.failure is None

    def attach_process(self, _process) -> None:
        return None


@dataclass
class FakeContainerManager:
    writes: list[tuple[str, str, str]] = field(default_factory=list)

    def ensure_running(self, project_id: str) -> str:
        return f"container-{project_id}"

    def write_text_file(self, container_name: str, path: str, content: str) -> None:
        self.writes.append((container_name, path, content))


@dataclass
class FakeClient:
    project: ProjectDetail
    concluded: list[tuple[str, str, str, str]] = field(default_factory=list)
    completed: list[tuple[str, list[str], str, str]] = field(default_factory=list)
    created_steps: list[tuple[str, list[str], str, str]] = field(default_factory=list)
    created_intents: list[tuple[str, list[str], str, str]] = field(default_factory=list)
    released: list[tuple[str, str, str]] = field(default_factory=list)
    released_decides: list[tuple[str, str]] = field(default_factory=list)
    released_reasons: list[tuple[str, str]] = field(default_factory=list)
    runtime_events: list[tuple[str, ExecuteIdentity, int, str, dict, str]] = field(
        default_factory=list
    )
    applied_plans: list[tuple[str, DecisionIdentity, object, str]] = field(default_factory=list)
    released_decisions: list[tuple[str, str, DecisionIdentity, str]] = field(default_factory=list)

    def get_project(self, _project_id: str) -> ProjectDetail:
        return self.project

    def get_project_without_evidence(self, _project_id: str) -> ProjectDetail:
        return self.project.model_copy(update={"evidence": None})

    def conclude_step(
        self, project_id: str, step_id: str, worker: str, description: str,
        _identity: ExecuteIdentity, _idempotency_key: str, finding=None,
    ) -> ApiResult:
        self.concluded.append((project_id, step_id, worker, description))
        return ApiResult(
            200,
            {
                "fact": {"id": "f002", "description": description},
                "step": self.project.steps[0].model_dump(mode="json", by_alias=True),
                "finding": finding,
            },
        )

    conclude = conclude_step

    def record_runtime_event(
        self,
        project_id: str,
        identity: ExecuteIdentity,
        runtime_seq: int,
        type: str,
        payload: dict,
        idempotency_key: str,
    ) -> ApiResult:
        self.runtime_events.append(
            (project_id, identity, runtime_seq, type, payload, idempotency_key)
        )
        return ApiResult(
            200,
            {
                "execution_id": identity.execution_id,
                "runtime_seq": runtime_seq,
                "type": type,
                "event_seq": runtime_seq,
                "cleanup_confirmed": False,
            },
        )

    def complete(self, project_id: str, from_ids: list[str], description: str, worker: str) -> ApiResult:
        self.completed.append((project_id, from_ids, description, worker))
        return ApiResult(200, {})

    def create_step(self, project_id: str, from_ids: list[str], description: str, creator: str,
                    goal_id=None, priority=0) -> ApiResult:
        self.created_steps.append((project_id, from_ids, description, creator))
        return ApiResult(201, {})

    create_intent = create_step

    def release_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        _identity: ExecuteIdentity,
        _idempotency_key: str,
    ) -> ApiResult:
        self.released.append((project_id, step_id, worker))
        return ApiResult(200, {})

    release = release_step

    def release_decide(self, project_id: str, worker: str) -> ApiResult:
        self.released_decides.append((project_id, worker))
        return ApiResult(200, {})

    def release_decision(
        self, project_id: str, worker: str, identity: DecisionIdentity,
        idempotency_key: str,
    ) -> ApiResult:
        self.released_decisions.append((project_id, worker, identity, idempotency_key))
        return ApiResult(200, self.project.project.model_dump(mode="json"))

    def heartbeat_decision(
        self, _project_id: str, _worker: str, identity: DecisionIdentity,
        idempotency_key: str | None = None,
    ) -> ApiResult:
        return ApiResult(200, self.project.project.model_dump(mode="json"), headers={
            **identity.request_headers(),
            "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": str(identity.knowledge_revision),
            "X-Rabbit-Planning-Revision": str(identity.planning_revision),
            "X-Rabbit-Event-Seq": str(identity.event_seq),
            "X-Rabbit-Snapshot-SHA256": identity.snapshot_sha256,
            "X-Rabbit-Receipt-Replayed": "false",
        })

    def apply_plan(
        self, project_id: str, identity: DecisionIdentity, delta, idempotency_key: str,
    ) -> ApiResult:
        self.applied_plans.append((project_id, identity, delta, idempotency_key))
        return ApiResult(200, {"execution_id": identity.execution_id})

    release_reason = release_decide

    def claim_step(
        self, _project_id: str, _step_id: str, _worker: str, _idempotency_key: str, *,
        expected_project_epoch: int | None = None,
    ) -> ApiResult:
        identity = make_execute_identity(project_epoch=expected_project_epoch or 0)
        return ApiResult(200, {}, headers=identity.request_headers() | {
            "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
        })

    def step_heartbeat(
        self, project_id: str, step_id: str, worker: str, identity: ExecuteIdentity,
    ) -> ApiResult:
        step = next((step for step in self.project.steps if step.id == step_id), None)
        if self.project.project.id != project_id or step is None:
            return ApiResult(404)
        body = step.model_dump(mode="json", by_alias=True)
        body.update(worker=worker, last_heartbeat_at=step.created_at)
        return ApiResult(200, body, headers={
            **identity.request_headers(), "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
            "X-Rabbit-Knowledge-Revision": "0", "X-Rabbit-Planning-Revision": "0",
            "X-Rabbit-Event-Seq": "1", "X-Rabbit-Receipt-Replayed": "false",
        })

    heartbeat = step_heartbeat

    def decide_heartbeat(self, _project_id: str, _worker: str) -> ApiResult:
        return ApiResult(200, {})

    reason_heartbeat = decide_heartbeat

    def claim_decide(self, _project_id: str, _worker: str, _trigger: str) -> ApiResult:
        return ApiResult(200, {})

    claim_reason = claim_decide

    def complete_goal(self, _project_id: str, _goal_id: str, _from_ids: list[str],
                      _description: str, _worker: str) -> ApiResult:
        return ApiResult(200, {})

    def update_step(self, _project_id: str, _step_id: str, priority=None, goal_id=None, abandoned=None) -> ApiResult:
        return ApiResult(200, {})

    def create_goal(self, _project_id: str, _description: str, _creator: str,
                    parent_goal_id=None, priority=0) -> ApiResult:
        return ApiResult(201, {})

    def update_goal(self, _project_id: str, _goal_id: str, priority=None) -> ApiResult:
        return ApiResult(200, {})

    def delete_goal(self, _project_id: str, _goal_id: str) -> ApiResult:
        return ApiResult(204, {})


class FakeDriver:
    type_name = "mock"

    def __init__(self) -> None:
        self.execute_prompts: list[str] = []
        self.conclude_prompts: list[str] = []
        self.health = HealthResult(ok=True, status=200, detail="")

    def supports_conclude(self) -> bool:
        return True

    def prepare_session(self) -> str:
        return "session-001"

    def candidate_model_id(self, _worker) -> None:
        return None

    def check_health(self, _worker, *, timeout: float) -> HealthResult:
        return self.health

    def build_execute(self, _worker, prompt: str, session: str | None) -> DriverResult:
        self.execute_prompts.append(prompt)
        return DriverResult(["execute"], session=session)

    def build_decide(self, _worker, prompt: str, session: str | None) -> DriverResult:
        self.execute_prompts.append(prompt)
        return DriverResult(["decide"], session=session)

    def build_conclude(self, _worker, prompt: str, _session: str) -> list[str]:
        self.conclude_prompts.append(prompt)
        return ["conclude"]

    def extract_session(self, session: str | None, _stdout: str, _stderr: str) -> str | None:
        return session

    def extract_response_text(self, stdout: str, _stderr: str) -> str:
        return stdout
