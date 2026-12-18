# Project session isolation — deployment and operator runbook

## What changed
- Worker containers are created with **no mounts of any kind** (no bind mounts, volume mounts, or tmpfs).
- In container mode, Pi writes each execution's sessions to
  `/cairn/local-sessions/<project_id>/<execution_id>/` inside the worker container.
- The dispatcher exports each execution's sessions after its writers are done and before
  the claim is released, into the existing archive volume layout
  `<CAIRN_PI_SESSION_ROOT>/<project_id>/<execution_id>/` (`/cairn/sessions` in compose).
- The server keeps its read-only archive mount and viewer compatibility (including legacy sessions).

## Preflight / migration
1. Confirm the deployed dispatch config uses `runtime.execution: container`.
   (Local mode is outside this isolation change.)
2. Keep the `rabbit-pentest-sessions` volume mounted **rw only in the dispatcher** and
   **ro only in the server**. Do not take it offline or delete it during migration; legacy
   sessions must remain viewable.
3. Stop the dispatcher:
   `docker compose stop pentest-dispatcher`
4. Remove legacy worker containers so no shared-mounted worker can be reused. Before removal,
   check the pending/dead-letter ledger for references; if any record exists, quarantine/defer
   that container instead of removing it:
   - bash: `docker ps -a --filter "name=rabbit-pentest-dispatch-" --format "{{.Names}}" | xargs -r docker rm -f`
   - PowerShell: `docker ps -a --filter "name=rabbit-pentest-dispatch-" --format "{{.Names}}" | ForEach-Object { docker rm -f $_ }`
   (Startup healthcheck containers have no sessions mount and may also be removed optionally.)
5. Deploy the updated image/compose and `docker compose up -d`.
6. Verify a newly created worker:
   - `docker inspect <worker> --format '{{json .Mounts}}'` → `[]`
   - `docker inspect <worker> --format '{{json .HostConfig.Tmpfs}}'` → `null` or `{}`
   - no `CAIRN_PI_SESSION_ROOT` / `CAIRN_PI_SESSION_VOLUME` in worker env (a
     `CAIRN_PI_SESSION_MODE=container` marker is expected)
   - the dispatcher still has its rw mount and the server its ro mount.
7. Run a task and verify:
   - `<CAIRN_PI_SESSION_ROOT>/<project_id>/<execution_id>/.complete` and JSONL exist
   - the viewer renders the new execution session
   - legacy sessions remain readable
   - no worker mounts the old sessions volume or any tmpfs.

## Credentials
Treat credentials/secrets in the old `rabbit-pentest-sessions` volume (proj_017–proj_028) as
exposed and rotate them at the source. No in-place redaction is performed here.

## Rollback
Never restore the shared sessions volume mount or worker tmpfs mounts. A plain code revert is
only safe with the dispatcher stopped; keep it stopped until a mount-disabled build is deployed.
Container-local session sources are retained until container removal and can be copied out with
`docker cp` before removing a worker if needed.

## Pending / dead-letter ledger
The dispatcher keeps hidden control state under `<CAIRN_PI_SESSION_ROOT>/.control/`:

- `pending/<sha256>.json` (record contains project_id/execution_id) — created with `state=active` **before**
  launching the Pi writer; transitions to `ready` on a retryable export failure, or is deleted on
  a successful publish. Only `state=ready` records are auto-retried. Missing containers move
  records to `dead-letter/`. Cleanup/removal refuses any container referenced by a pending or
  dead-letter record.
- `dead-letter/<sha256>.json` — permanent failures needing operator action.

If a task crashes and leaves an `active` record, do **not** blindly mark it ready. The owning
task/helper could still restart or write to the container. Operator recovery requires both:
1. Stop the dispatcher (or otherwise guarantee no task/finalize/salvage can run or restart the
   recorded container); and
2. Bounded inspect confirming the **recorded immutable container ID** is stopped/exited.
If the recorded container is still present but its writer termination was unconfirmed, stop it first
(`docker stop <recorded container id>`) and confirm it exited; never stop by name. Only after both
conditions hold may the operator transition the record under the container interlock (for example
with `recover_active_pending(..., dispatcher_quiesced=True)`) to `ready` or `dead-letter`. A merely stopped container is not sufficient. If the container was replaced
or the ID cannot be confirmed, recovery is refused; resolve manually and archive the source
with `docker cp` before removing the container.

## Retry / cleanup behavior
- Task-finally export failures leave the source in the container and mark the record `ready`
  when writer termination was confirmed; if termination was unconfirmed, the record stays
  `active` and export is skipped.
- The scheduler retries `ready` records each cycle before cleanup. Cleanup stops/removes a
  container only when no pending/dead-letter record references its project/name/ID.
- Permanent failures (invalid tar, target collision/conflict, missing container) move to
  `dead-letter`; resolve by archiving the container-local source via `docker cp`, verifying the
  canonical archive entry, and then updating/removing the ledger record after operator review.

Execution IDs are freshly minted per claim and never reused; an empty `.complete` export from a
pre-writer failure therefore cannot suppress a later real export for the same execution ID.

## Live session viewer (container mode)

Workers remain mount-free; live viewer data is a dispatcher-maintained disposable snapshot under
the existing archive volume:

- `/cairn/sessions/.live/<project_id>/<execution_id>/` — snapshots of active writers while they run.
- `.live-staging-*` and `.live-old-*` — hidden sibling directories directly under the archive root
  used for atomic staging/detachment; they are never valid project/execution segments
  (`is_safe_session_segment` rejects leading dots) and are never served.

Behavior:
- One daemon snapshot worker runs in the dispatcher container process (not the scheduler thread).
  It reads active pending-ledger records, resolves the container strictly by recorded immutable
  container id, extracts the container-local session directory with the existing strict tar
  validation/caps, and publishes atomically: first publish via no-replace rename; refresh only via
  Linux `renameat2(RENAME_EXCHANGE)`. If exchange is unavailable, refresh is skipped and the old
  valid snapshot remains (no two-rename fallback).
- Snapshot thread/work is bounded per pass (default 2 records/pass, poll ~2s, per-execution minimum
  refresh 5s, failures backoff 10→60s, missing source retries each poll). Snapshot worker starts
  only when container mode + `supports_session_ledger` + manager supports container-name/interlock
  resolution. A process-wide guard prevents a second snapshot worker across dispatcher loop
  instances.
- Interlock key is always derived as `manager.container_name(project_id)` before any ledger read;
  ledger records are re-read/validated under that lock (publication requires matching active record
  and container id; sweep requires canonical `.complete` independently and fails closed on malformed
  or mismatched records). Recursive deletion never runs in task/completion/publication paths; the
  background sweeper detaches under lock and removes detached directories outside the lock with a
  cooperative per-pass entry/time budget. `.live` targets are detached/swept only when canonical
  `.complete` is valid; pending absence alone never authorizes deletion. Dead-letter/retryable live
  snapshots are preserved while canonical complete is absent for operator recovery (manual cleanup
  of old dead-letter live snapshots is an operator action).
- Server viewer precedence (all viewer routes + raw download): canonical safety check fail-closed
  (`unsafe` -> no file, no live/legacy); usable regular canonical JSONL wins (markerless legacy
  canonical JSONL remains authoritative for pre-isolation archives); valid canonical `.complete`
  without usable JSONL is authoritative no-file (suppresses live/legacy); only otherwise falls back
  to fixed `.live/<project>/<execution>`; legacy `worker/sessions` is used only when no DB execution
  row resolves (DB lookup errors fail closed, not legacy). Resolved executions never fall through to
  legacy. File opens use `O_NOFOLLOW` + fstat regular-file verification; if `O_NOFOLLOW` is missing
  or rejected at runtime, viewer fails closed (Linux server deployment required). Resolution retries
  at most twice on confirmed miss/ENOENT races; canonical precedence is evaluated at observation
  time (an already-open live stream/FD may finish coherent old-generation data).
- Raw JSONL download during execution is a finite point-in-time snapshot from the opened fd, not an
  indefinitely growing tail. Structured UI polling refreshes via the snapshot worker.
- If an execution becomes terminal while an export is still pending, the viewer shows retained live
  events with `is_active=false` and stops polling; after a later canonical export completes, a manual
  refresh/reopen of the viewer is required to fetch canonical. Do not fake `is_active=true`.
- Free-space admission for live snapshots is best-effort (`2 * MAX_EXPORT_BYTES` reserve); probe
  failure/ENOSPC/timeouts skip the snapshot and keep the previous snapshot/canonical archive. Live
  snapshots are disposable and never block canonical export.

Operational limits / tuning:
- A single blocked Docker `get_archive`/socket read or slow-trickle stream can stall the snapshot
  worker and sweeper for an indeterminate duration; the 60s HTTP client timeout is an inactivity
  timeout and the byte caps bound bytes, not elapsed wall-clock time. Task/admission/scheduler paths
  do not wait synchronously for snapshot pulls or recursive deletion, but shared Docker daemon,
  archive filesystem, and `container_interlock` contention can still delay other work.
- On dispatcher shutdown, the worker is signaled and joined for 5s grace; if it is still blocked,
  the dispatcher skips `manager.close()` (never closes the Docker client under an active request)
  and the daemon exits with the process. Do not start a second worker while an old one is alive.
- `CAIRN_PI_SESSION_ROOT` must match between dispatcher and server (compose already sets both);
  `.live` lives on the existing read-only server mount without adding any mount to worker containers.
- If canonical export later succeeds, the server reads canonical by precedence; sweep removes
  leftover live snapshots when canonical `.complete` is valid. Stale `.live-old-*` directories are
  cleaned by the sweeper; stale `.live-staging-*` older than 1 hour are age-cleaned.
