# Local cleanup recovery on macOS

macOS local execution defaults to `local.cleanup_resolution: dispatcher_reap` so terminal CLI executions can become retry-eligible without operator intervention. Use this mode only on a dedicated local deployment whose historical executions were owned by its local dispatcher; set `cleanup_resolution: none` explicitly to opt out. Container, Linux subreaper, and Windows Job Object execution keep their existing cleanup rules. Deploy the server and dispatcher together; the dispatcher needs the server's read-only cleanup-candidate endpoint.

The dispatcher holds its instance lock when launching or sweeping. The CLI worker process stamps `dispatcher-local-reap-v1` after a direct wait. This proof records the direct child exit, **not** that its descendants are gone. In this proof `processes_remaining: 0` is scoped to the direct child or children. The sweep also recognizes a completed CLI `/conclude` or successful Decision, a recorded terminal event with an observed exit code, or explicitly recorded local reap evidence in a journal. The SDK sidecar is not forward-stamped. SDK `/finish` can commit before its sidecar exits, so SDK success alone is not a reap; the sweep requires durable exit evidence. An ambiguous cancellation or a synthetic terminal event with no exit code does not establish a reap on its own.

For remaining cleanup blockers after the sweep, review `/projects/<project-id>/lifecycle`. An operator can record a **separate** process-absence attestation for one terminal execution in a stopped or completed project. Run on the dispatcher host as the same user, with the dispatcher stopped, the actual config (including an absolute `local.workspace_root`), the original `CAIRN_RUNTIME_ROOT`, and the matching server database. The command acquires the existing dispatcher instance lock; it refuses if it finds any matching live process or cannot inspect the relevant process table. It records the scan time, method, count, and digests, not worker arguments. This is not a reboot attestation and does not prove that unidentifiable descendants are absent.

```sh
cairn recover-local-cleanup attest \
  --config /path/to/dispatch.local.yaml --db-path /path/to/cairn.db \
  --expected-project-id <project-id> --execution-id <execution-id> \
  --operator-id <operator-id> --idempotency-key <unique-key> \
  --note 'Reviewed the historical execution and local runtime' \
  --confirm-process-absence
```

The attestation does not set `cleanup_confirmed` or authorize automatic retry. Review any remaining retry or other lifecycle blockers before resuming.
