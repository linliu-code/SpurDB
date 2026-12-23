# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Spark jobs for the agent-write e2e: baseline, agent, foreign, rows.
import json
import sys

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName(f"e2e_{sys.argv[1]}").getOrCreate()
T = "lake.db.orders"
cmd = sys.argv[1]
if cmd == "baseline":
    spark.sql(f"DROP TABLE IF EXISTS {T}")
    spark.sql(f"CREATE TABLE {T} (id INT, amt DOUBLE) USING iceberg TBLPROPERTIES ('format-version'='2')")
    spark.sql(f"INSERT INTO {T} VALUES (1, 10.0), (2, 20.0), (3, 30.0)")
elif cmd == "agent":
    # Four commits back to back, so OpenLineage's datasetVersion race can fire.
    spark.sql(f"INSERT INTO {T} VALUES (4, 40.0)")
    spark.createDataFrame([(5, 50.0)], "id INT, amt DOUBLE").writeTo(T).append()
    spark.sql(f"DELETE FROM {T} WHERE id = 1")
    spark.sql(f"UPDATE {T} SET amt = 99.0 WHERE id = 2")
elif cmd == "foreign":
    spark.sql(f"INSERT INTO {T} VALUES (100, 1.0)")
elif cmd == "rows":
    rows = sorted(tuple(r) for r in spark.table(T).collect())
    print("ROWS " + json.dumps({"rows": rows}))
