"""Phase 0b measurement: per-decide yield, pre vs post supply-gate (cutover 2026-12-16T23:32:21Z).

NOTE window fix: steps created by a decide are committed BEFORE the execution's
finished_at (release happens after commit), so the attribution window is
[started_at, finished_at + 180s]. The original window (created_at > finished_at)
missed productive decides' steps and overstated zero-yield ~7x.
"""
import sqlite3
from datetime import datetime, timedelta

CUTOVER = "2026-12-16T23:32:21Z"
conn = sqlite3.connect("datas/cairn/cairn.db")
conn.row_factory = sqlite3.Row


def yields(pid, since=None, until=None):
    q = "SELECT id, started_at, finished_at FROM executions WHERE project_id=? AND kind='decide' AND finished_at IS NOT NULL"
    args = [pid]
    if since:
        q += " AND started_at >= ?"
        args.append(since)
    if until:
        q += " AND started_at < ?"
        args.append(until)
    out = []
    for r in conn.execute(q, args):
        s, f = r["started_at"], r["finished_at"]
        window_end = (datetime.fromisoformat(f.replace("Z", "+00:00")) + timedelta(seconds=180)).strftime("%Y-%m-%dT%H:%M:%SZ")
        n = conn.execute(
            "SELECT count(*) FROM steps WHERE project_id=? AND created_at >= ? AND created_at <= ?",
            (pid, s, window_end),
        ).fetchone()[0]
        out.append(n)
    return out


for pid in ("proj_019", "proj_020"):
    pre = yields(pid, until=CUTOVER)
    post = yields(pid, since=CUTOVER)
    if pre:
        z = sum(1 for n in pre if n == 0)
        print(f"{pid} PRE-GATE : {z}/{len(pre)} zero-yield = {z/len(pre)*100:.0f}%")
    if post:
        z = sum(1 for n in post if n == 0)
        print(f"{pid} POST-GATE: {z}/{len(post)} zero-yield = {z/len(post)*100:.0f}% (n={len(post)}), yields={post}")
