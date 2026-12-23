<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Agent-write lineage end to end

A manual test of `spurdb run`, `POST /api/v1/lineage`, the `agent_writes` and
`agent_write_reverts` views and `revert_agent_writes.py` against a real Spark. CI does not run
it: it needs a local Spark and downloads the Iceberg and OpenLineage jars.

```
SPARK_HOME=~/spark-3.4.1-bin-hadoop3 bash scripts/spark/e2e/run.sh
SPARK_HOME=~/spark-3.4.1-bin-hadoop3 bash scripts/spark/e2e/run.sh --real-trace
```

Exits 0 only when every scenario passes; data and logs stay in the printed temp directory.

| Scenario | Input | Pass means |
|---|---|---|
| A | the agent makes four commits back to back (insert, append, delete, update) | the revert restores exactly the rows from before the agent |
| B | someone else commits after the agent | `refused`, table unchanged |
| C | agent, someone else, agent | `refused`, table unchanged |
| M | a commit lands after the script reads the table and before its swap | `refused` with `CommitFailedException`; that commit is kept |
| D (`--real-trace`) | a headless Claude Code session runs the agent job through `spurdb run` | every `agent_writes` row carries that session's id |

Tested with Spark 3.4.1, Java 17, Python 3.10, Iceberg 1.11.0 and openlineage-spark 1.56.0.

| Variable | Default | Purpose |
|---|---|---|
| `SPARK_HOME` | required | a Spark 3.4 install |
| `JAVA_HOME`, `PYSPARK_PYTHON` | your environment | a JDK and a Python that Spark 3.4 supports |
| `ICEBERG_VERSION`, `OPENLINEAGE_VERSION` | `1.11.0`, `1.56.0` | jar versions |
| `E2E_PORT` | `14318` | writer port; the query and dashboard ports follow it |
| `E2E_READ_FEATURES` | `duckdb-bundled` | DuckDB build feature, for example `read,duckdb-engine` with the prebuilt libraries |
| `E2E_LIB_DIR` | unset | directory of a dynamic `libduckdb`, if your build links one; the script exports it as `DYLD_LIBRARY_PATH` and `LD_LIBRARY_PATH` |
| `E2E_UNSET_BASE_URL` | unset | set when running D from inside another Claude Code session whose `ANTHROPIC_BASE_URL` the nested session cannot use |

`agent_writes.reported_snapshot_id` is what OpenLineage reported, and with commits this close
together one row can carry the next commit's snapshot (see
`docs/storage-and-data-models.md`). The revert finds the agent's commits by `spark.app.id`, so A
passes either way.
