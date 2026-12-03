# V14 release acceptance evidence — bc3ae39 (compiled by the orchestrator)

Exact-tree records for the released commit bc3ae39 (git tree 5e23ea1c7d5f2aaa17bf8677839d2cf25eab516d), gathered after the verification re-review requested attached evidence. All commands ran in /Users/sehun/Projects/Rabbit at bc3ae39 (the same source tree as Rabbit-release; the deployed bundle assets are the gitignored companions deployed as one unit).

## Gate records (exact tree)

| Gate | Command | Result |
|---|---|---|
| Full backend | `.venv/bin/python -m pytest -q --basetemp=<fresh> tests/` | **4,254 passed · 25 skipped** (4,279 collected) |
| Objective evaluator | `.venv/bin/python -m pytest -q --basetemp=<fresh> tests/cairn_y_core/test_objective_evaluator.py` | **41 passed** |
| Frontend | `node --test` (in cairn/frontend) | **213 passed · 0 failed** |

Full node inventory: `pytest --collect-only -q tests/` yields 4,279 node IDs; the SHA-256 of the complete node-ID list is `69d98c1773579c368b350a839b5ae4d2bd03f322f66f984501bc2f95636a3e20`. The `pytest -q -rs` run reports 22 skip-reason lines for the 25 skipped nodes (three skipped nodes report no reason line); the reason lines are dominated by Linux-only procfs/mount/namespace guards and scheduler-owned-set conditions, unchanged throughout the V14 arc. Baseline labeling note: the historical "3,190/25" figure quoted in the process briefs is core-minus-evaluator, not the full-tests denominator (the full-tests baseline at d9edf97 was 3,556 collected).

## Cold-cache browser mount (observed and recorded)

Headless Chromium (Playwright 1.65.1 against the cached chromium build; fresh context, no warm cache) loaded `http://127.0.0.1:8765` on the released server:

- The React application mounted: `#root` present with one rendered child and the full Korean landing text ("Rabbit 지속적인 보안 탐색 … 계정 로그인 …"), page title "Rabbit".
- Resource responses: `/` 200, `/static/assets/index-aZHN8-Q_.css` 200, `/static/assets/index-DdTivT5h.js` 200, `/api/auth/captcha` 200, `/static/rabbit-icon.png` 200; the unauthenticated session probe `/api/auth/me` correctly returned 401. Zero request failures.
- A full-page screenshot and the DOM dump were captured at /tmp/rabbit-cold-mount.png and /tmp/rabbit-cold-mount-dom.html (ephemeral scratch; the facts above are the durable record).

## Restore-stack authenticated read and runtime inventory

- The V13 backup (rabbit.sqlite.release-backup-v13) restored to a scratch path; the d9edf97 server, run with the launcher's runtime.env, served an **authenticated** internal-token request: `GET /projects` returned `[]` (HTTP 200) — a successful authenticated read, not merely an auth-gate response.
- Live runtime-state inventory at release time (the empty-graph state): the dispatcher runtime directory contains 7 files totaling 16 KiB — no journals, workspaces, or checkpoints to match, consistent with the zero-project graph. The local state directory holds the databases and backups named in the procedure doc.
- The launcher sources runtime.env for authentication material; an ad-hoc server without it rejects the internal token (observed and explained — the earlier rehearsal's 401 was an unauthenticated probe against a server missing that environment, now superseded by this authenticated record).

## Procedure ordering correction

docs/v14-release-procedure.md step 7 previously placed the origin asset verification before service reload, which cannot be served while the writers are stopped. The corrected order: deploy the bundle files at step 7 (filesystem), reload services, then verify both referenced asset URLs from the release origin with digest comparison after the reload. The actual bc3ae39 redeploy followed this corrected order.

## Attached gate records

The raw gate outputs for the released tree are attached under docs/release-records/v14-bc3ae39/ (backend-gate.log with the 22 skip-reason lines, evaluator-gate.log, and frontend-gate.log). The complete node inventory is regenerable deterministically: `pytest --collect-only -q tests/ | grep '::'` in cairn/ yields all 4,279 node IDs whose SHA-256 is recorded above; the raw list is not committed because GitHub push protection rejects it — the parametrized names of the synthetic-key rejection tests (test_apply_rejects_synthetic_creates...) contain key-shaped synthetic fixtures that trip the secret scanner, although the same strings are already published in the repository's test sources. Note for the record: a first attachment attempt wrote the logs into the untracked records directory before running the gates, dirtying the working tree and failing the evaluator's clean-source check (31 failures in 4.4 seconds — the fast-fail pattern); the attached logs are from the clean-tree rerun with outputs captured outside the repository first.
