# Rabbit V14 release record corrections

These corrections supplement the final-gate record. The published commit history and frozen migrations are unchanged.

## Migration source IDs

Three commit bodies misstate the source ID. The migration literals are authoritative; the errors are in commit prose only.

| Package and commit | ID in commit prose | Shipped source ID |
| --- | --- | --- |
| P8 `9a9afb6` (V17) | `rabbit:project-review-transitions:v17` | [`rabbit:project-review-operator-commands:v17`](../cairn/src/cairn/server/db.py#L1060) |
| P9 `360c482` (V18) | `rabbit:project-review-capacity:v18` | [`rabbit:project-review-context-capacity:v18`](../cairn/src/cairn/server/db.py#L1110) |
| P11 `4b17b16` (V19) | `rabbit:project-review-storage:v19` | [`rabbit:project-review-storage-high-water:v19`](../cairn/src/cairn/server/db.py#L1125) |

## P16b evaluation denominator

Commit `3e0def7` describes 120 unchanged repeats. In the deterministic mock evaluation, each arm had **120 comparable proposals, of which 60 were unchanged**. Selected-v4 admitted all 60 unchanged proposals; selected-v5 admitted none. Using all comparable proposals as the denominator, the admission rates for unchanged repeats were 60/120 and 0/120, respectively. See the [evaluation table](v16-shadow-evaluation.md#metric-table--deterministic-mock-not-model-driven) and the [metric calculation](../cairn/tests/cairn_y_core/shadow_evaluation_metrics.py#L68-L91).

## P14b backend gate

The P14b row should show **4,020 collected / 3,995 passed / 25 skipped** for its validation candidate (tree `e3797d44`, tested on `dd500d2`). The orchestrator's committed-candidate verification note in the V14 release and gate evidence (P14b row, commit `6999694`) records **3,995 passed / 25 skipped**. These are observed results, not estimates; 3,995 is the passed count, not the collected count. The later combined-tree re-gate is a separate result.

## Release asset repair

The final-gate review's release asset finding recorded that the release HTML referenced JavaScript and CSS that were absent from the deployment. A successful request for the HTML alone did not verify those assets. After the review, the matching assets were deployed operationally and both assets referenced by the HTML were verified from the release origin, as recorded in the post-review fix brief. This was a deployment repair, not a change to the frozen commits.

Commit `fbc68f3` says every resource fetched at 200. In the
[recorded new-release browser probe](v14-release-acceptance-evidence.md#cold-cache-browser-mount-observed-and-recorded),
the assets returned 200 and the unauthenticated `/api/auth/me` request correctly
returned 401. That mount did not verify functional equivalence of the old UI
rebuild to its unavailable historical bundle.
