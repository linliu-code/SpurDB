# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Revert an agent's commits to an Iceberg table, and nothing else.

Run with spark-submit against the catalog the agent wrote through, taking the table, Spark
application ids and snapshot ids from SpurDB's agent_write_reverts view:

    spark-submit revert_agent_writes.py --table lake.db.orders \
        --app-ids local-1797932791044 --snapshots 625239410398296433,... [--apply]

The agent's commits are the snapshots Iceberg stamped with one of its applications' ids;
a reported snapshot id only cross-checks them, because OpenLineage can report a later
commit's id. Without --apply it prints the plan. It refuses, changing nothing, unless the
agent's commits are exactly the newest on main: anything committed after the agent's first
write would be lost. The rollback is a compare-and-swap on the metadata it checked, so a
commit that lands in between fails the revert instead of being discarded.
See docs/storage-and-data-models.md#agent-write-lineage.
"""

import argparse
import json
import sys


class Refused(Exception):
    pass


def plan(snapshots, current, app_ids, reported=(), since=0):
    """(restore_to, reverted newest first) or Refused.

    snapshots: {id: (parent_id, app_id, operation, timestamp_ms)}; current: main's snapshot.
    since: the agent's first event, in ms; earlier commits are never its own.
    """
    def mine(sid):
        return snapshots[sid][1] in app_ids and snapshots[sid][3] >= since

    if current is None:
        raise Refused("the table has no snapshot")
    reverted, sid = [], current
    while sid in snapshots and mine(sid):
        reverted.append(sid)
        sid = snapshots[sid][0]
    if not reverted:
        raise Refused(
            f"the newest commit {current} ({snapshots[current][2]}) is not the agent's; "
            "someone wrote after it, or there is nothing to revert"
        )
    if sid is None:
        raise Refused(
            f"the agent's first commit {reverted[-1]} has no parent (it created or replaced the "
            "table); restore it by hand from the table's history"
        )
    if sid not in snapshots:
        raise Refused(f"snapshot {sid} has expired; the table cannot be restored to it")
    foreign, older = [], sid
    while older is not None and older in snapshots:
        if mine(older):
            raise Refused(
                f"the agent also committed {older}, before {foreign or [sid]} by someone else; "
                "reverting would discard those"
            )
        foreign.append(older)
        older = snapshots[older][0]
    # Off main's history means already reverted; on it but kept means the events disagree.
    stray = sorted((set(reported) & set(foreign)) - set(reverted))
    if stray:
        raise Refused(f"reported snapshots {stray} are not the agent's newest commits")
    return sid, reverted


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--table", required=True, help="catalog.db.table")
    p.add_argument("--app-ids", required=True, help="comma-separated Spark application ids")
    p.add_argument("--snapshots", default="", help="comma-separated reported snapshot ids")
    p.add_argument("--since", default="", help="the agent's first commit time (ISO 8601)")
    p.add_argument("--apply", action="store_true")
    a = p.parse_args()
    app_ids = {s.strip() for s in a.app_ids.split(",") if s.strip()}
    reported = {int(s) for s in a.snapshots.split(",") if s.strip()}
    since = 0
    if a.since:
        from datetime import datetime

        since = int(datetime.fromisoformat(a.since.replace("Z", "+00:00")).timestamp() * 1000)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    jvm = spark._jvm
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, a.table)
    ops = table.operations()
    base = ops.refresh()
    snapshots = {
        s.snapshotId(): (s.parentId(), s.summary().get("spark.app.id"), s.operation(), s.timestampMillis())
        for s in base.snapshots()
    }
    current = base.currentSnapshot().snapshotId() if base.currentSnapshot() else None
    out = {"table": a.table, "current": current}
    try:
        restore_to, reverted = plan(snapshots, current, app_ids, reported, since)
    except Refused as e:
        print(json.dumps({**out, "status": "refused", "reason": str(e)}))
        return 2
    out.update(
        restore_to=restore_to,
        reverted=[{"snapshot": s, "operation": snapshots[s][2], "app": snapshots[s][1]} for s in reverted],
    )
    if not a.apply:
        print(json.dumps({**out, "status": "planned"}))
        return 0
    updated = (
        jvm.org.apache.iceberg.TableMetadata.buildFrom(base)
        .setBranchSnapshot(restore_to, "main")
        .build()
    )
    try:
        ops.commit(base, updated)
    except Exception as e:
        # CommitFailedException means the table moved and nothing changed; anything else,
        # such as CommitStateUnknownException, may have landed.
        refused = e.__class__.__name__ == "Py4JJavaError" and "CommitFailedException" in str(e)
        status = "refused" if refused else "unknown"
        print(json.dumps({**out, "status": status, "reason": f"commit failed; check main's snapshot: {e}"}))
        return 2
    print(json.dumps({**out, "status": "reverted"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
