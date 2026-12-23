# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Runs revert_agent_writes.main() with a foreign commit landing after it read the table and
# before its compare-and-swap, by wrapping plan(), which runs between the two.
import os
import sys

# REVERT_DIR runs another copy of the script, e.g. a deliberately broken one to see M fail.
sys.path.insert(0, os.environ.get("REVERT_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import revert_agent_writes as r  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

real_plan = r.plan


def plan_then_commit(*a, **k):
    out = real_plan(*a, **k)
    SparkSession.builder.getOrCreate().sql("INSERT INTO lake.db.orders VALUES (777, 7.0)")
    return out


r.plan = plan_then_commit
sys.exit(r.main())
