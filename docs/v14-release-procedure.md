# V14 release and rollback procedure (corrected after the final-gate review)

This record corrects the release procedure gaps found by the final-gate reviews
(Astra findings 1 and 4; Sol findings 1 and 2) and documents the matched-restore
rehearsal performed after the initial release.

## Corrected release order

1. Verify main is clean, pushed, and gates green (full backend suite, evaluator, frontend).
2. Verify no active projects and the dispatcher idle.
3. Take a consistent backup of the live database (SQLite backup API, WAL included);
   verify its schema version and integrity.
4. **Stop all writers FIRST** — unload both launchd services and confirm the server
   port is free — before touching the service-visible checkout. (The initial release
   swapped the tree while services ran; with RunAtLoad and KeepAlive a restart in
   that window would have run new code against the old database. No incident
   occurred, but the order was wrong.)
5. Rehearse the forward migration on a copy of the backup; verify schema, integrity,
   foreign keys, and that overlay tables are empty (no enrollment).
6. Update the release checkout to the release commit; verify its venv imports the
   release tree (`python -I`).
7. **Deploy the UI bundle as one unit**: the built index.html and the matching
   assets/ directory together. The build artifacts are gitignored; a clone does not
   contain them — copy them explicitly from a verified build of the same commit onto
   the release tree's filesystem at this step. (The initial release verified only the
   HTML; the assets were missing and the UI could not mount. Repaired and verified
   post-review.)
8. Migrate the live database explicitly; verify schema and integrity.
9. Reload the services; verify the port, an authenticated API response, BOTH asset
   URLs from the release origin with digest comparison (after the reload — the
   origin cannot serve while the writers are stopped), and the dispatcher log.
10. Record the rollback pair: the database backup path and the release commit.

## Matched-restore rehearsal (performed on isolated copies)

- Restored `rabbit.sqlite.release-backup-v13` to a scratch path: schema V1–V13,
  integrity ok.
- Ran the old code (d9edf97) against the restored database on a scratch port:
  clean startup, no migration rejection, authenticated endpoint healthy (401).
- UI: the historical bundle (`index-B85-lOud.js`) is NOT byte-reproducible from the
  committed d9edf97 source (the lockfile never changed; the historical bundle was
  evidently built from uncommitted working-tree state in a prior session, and the
  gitignored artifact was overwritten by later builds). A functionally equivalent
  bundle rebuilds cleanly from the committed old source.
- Rollback therefore deploys the REBUILT bundle as one unit — the rebuilt index.html
  and its matching assets together — replacing the checkout's tracked index.html.
  Verified on the scratch server: projects 401, HTML 200, JS 200, CSS 200.

## Rollback procedure (corrected)

1. Unload both services; confirm the port is free.
2. Restore the database from `rabbit.sqlite.release-backup-v13`.
3. Check out d9edf97 in the release checkout.
4. Rebuild the frontend from that source (temp outDir per the build discipline) and
   deploy index.html plus assets/ together into the static directory.
5. Reload the services; verify the port, an authenticated endpoint, and both asset
   URLs.
6. Note: the restored graph is the empty post-cleanup state (0 projects), so no
   journal or workspace state needed matching; a rollback with live data must also
   retain matching journals and workspace artifacts per INSTALL.md.
