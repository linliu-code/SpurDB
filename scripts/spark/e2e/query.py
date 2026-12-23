# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# One SQL query over Flight SQL, one JSON object per row.
import json
import sys

import adbc_driver_flightsql.dbapi as f

with f.connect(sys.argv[1]) as c, c.cursor() as cur:
    cur.execute(sys.argv[2])
    cols = [d[0] for d in cur.description]
    for r in cur.fetchall():
        print(json.dumps(dict(zip(cols, r)), default=str))
