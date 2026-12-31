<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Storage and data models

SpurDB stores every span as one row in a single trace table. By default it is an Iceberg table under the storage path, partitioned by the UTC day each span started. The query service exposes it as `traces`, and as `traces_latest` with one row per span. This page covers where the table is stored, the terminology for the traces AI agents emit, the table's columns, the query schema and the type mapping.

- [Data storage](#data-storage)
- [Terminology](#terminology)
- [Trace Table Schema](#trace-table-schema)
- [Query Schema](#query-schema)
- [Types Mapping](#types-mapping)

## Data storage

### Location

`spurdb start-server --storage-path <path>` names where tables are stored: a local directory or an object-store URL such as `s3://my-bucket/spurdb` or `gs://my-bucket/spurdb`. Under it, a table lives at `<database>/traces/<table>`, by default `default_db/traces/traces_table`. `SPURDB_DATABASE_NAME` and `SPURDB_TRACE_TABLE_NAME` rename the two. The SQL endpoint always exposes the table as `traces`.

By default the table is an Iceberg table: the namespace is the database name, the table name is `traces_table`, and its `data/` and `metadata/` folders sit in the table directory. SpurDB keeps its own files in a `.spurdb/` folder beside them; recovery markers are in `.spurdb/markers/`.

### Partitioning

Both formats partition by the **UTC calendar day of each span's `start_time`**, the span's start time supplied by the client. Iceberg applies `day(start_time)` through the partition field `start_time_day`, producing paths such as `data/start_time_day=2026-11-17/`. The Parquet format uses `date=2026-11-17/` for the same UTC date.

SpurDB converts the client's Unix nanoseconds to a timestamp in microseconds. Bare-Parquet tables store it as a naive UTC `timestamp`; Iceberg tables store it as `timestamptz`, so filters such as `start_time > now() - INTERVAL '1 hour'` compare UTC instants and prune Iceberg data files before they are read. Only the partition path renders its UTC date as `YYYY-MM-DD`. `written_at` records when SpurDB processed the write request and does not determine the partition.

For example, a span starting at `2026-02-10T23:30:00-08:00` has UTC start time `2026-02-11T07:30:00Z` and belongs to the `2026-02-11` partition, even if SpurDB receives it the next day:

- Parquet: `<storage-path>/default_db/traces/traces_table/date=2026-02-11/<file>.parquet`.
- Iceberg: `day(start_time)` produces the `start_time_day=2026-02-11` partition. By default, files are written under `<table-location>/data/start_time_day=2026-02-11/`.

### Credentials

Storage credentials come from the provider's standard SDK environment variables or workload identity, such as an IAM role on AWS. For example, on S3:

```bash
export AWS_REGION=us-west-2
spurdb start-server --storage-path s3://my-bucket/spurdb
```

### Iceberg catalog

Iceberg also needs a **catalog** to locate the table and its current metadata. SpurDB defaults to a SQL catalog backed by a local SQLite file. For a local storage path the catalog is `<storage-path>/catalog.db`. For object storage, the catalog file is `./spurdb-catalog.db` in the server's working directory; keep it on persistent storage and make it available to both the writer and query service. `SPURDB_ICEBERG_CATALOG_URI` changes the SQLite file location.

Both the writer and query service support external catalogs. Set `SPURDB_ICEBERG_CATALOG=glue` for AWS Glue, or `SPURDB_ICEBERG_CATALOG=rest` and `SPURDB_ICEBERG_CATALOG_URI` for a REST catalog. For split deployments, configure both processes with the same catalog, storage path, database and table. A table created through the local SQLite catalog is not automatically registered in Glue or another catalog. See [configurations.md](configurations.md) for the full catalog settings.

### Plain Parquet format

To write plain Parquet files instead of an Iceberg table, set `SPURDB_TABLE_FORMAT=parquet`. Use the same storage path and format for the writer and query service. The writer and the query service both support a local path, Amazon S3 and Google Cloud Storage in either format. See [storage path](configurations.md#storage-path).

With `SPURDB_TRACE_ID_BLOOM_FILTER=on`, new data files carry a Parquet bloom filter on `trace_id`, in both formats. It is off by default because the filter adds bytes and encode time to every file. Trace IDs are effectively random, so a file's `min`/`max` statistics cannot skip it for an equality lookup; the bloom filter lets a reader skip row groups that cannot contain the requested trace. The filter is written per row group and adds a small footer cost, not an extra file.

## Terminology

A **trace** captures one complete execution, such as an agent handling a user request. A **span** captures one operation within that execution, such as an LLM call, retrieval, or tool call. One trace can contain many spans:

```text
Trace: "What's the weather in Berlin and New York?"
└─ Agent execution                         ← root span
   ├─ LLM call: decide which tools to use   ← child span
   ├─ Weather tool: Berlin                  ← child span
   ├─ Weather tool: New York                ← child span
   └─ LLM call: generate final answer       ← child span
```

This is one trace containing five spans. Each span has its own start and end times and can carry inputs, outputs, status, model information, token usage, and other attributes. Spans can overlap when an agent runs operations in parallel. An LLM call containing many conversation messages is still one span: spans represent operations, not individual messages.

An **observation** is the dashboard's term for an individual span. The **Traces** page groups spans into complete executions; the **Observations** page lists individual spans across traces. Observations are not a separate level in the data model.

A span can be both a child and a parent. In this second trace, the context retrieval span is a child of the agent span and the parent of two operations:

```text
Trace: "Summarize this support ticket"
└─ Agent execution                         ← root span
   ├─ Retrieve context                     ← child span; parent of the next two spans
   │  ├─ Search related tickets            ← child span of Retrieve context
   │  └─ Fetch ticket details              ← child span of Retrieve context
   └─ LLM call: summarize                  ← child span of Agent execution
```

Each span has a `type` describing the operation it records:

| Type | Operation |
|---|---|
| `SPAN` | A generic operation; the default when no more specific type is identified |
| `AGENT` | An agent execution |
| `GENERATION` | An LLM call |
| `TOOL` | A tool call |
| `CHAIN` | A sequence or workflow of operations |
| `RETRIEVER` | A retrieval operation |
| `EMBEDDING` | An embedding operation |
| `GUARDRAIL` | An input or output check against constraints |
| `EVALUATOR` | An evaluation of an output or behavior |
| `EVENT` | A recorded event |

## Trace Table Schema

In SpurDB, **each row in the `traces` table represents a span**. The combination of `trace_id` and `span_id` identifies a span.

SpurDB maintains schema versions for the trace table. The current build supports only `V1`, selected by `SPURDB_TRACE_TABLE_SCHEMA_VERSION` (default: `V1`). V1 has a flat set of 43 top-level columns; their names, types and descriptions appear below in the writer's physical order for Parquet and newly created Iceberg tables. All columns are nullable.

| Column | Subfield | Type | Description |
|---|---|---|---|
| `trace_id` | — | string | A nonzero 16-byte ID. OTLP/protobuf bytes become lowercase hexadecimal; OTLP/JSON IDs must be valid hexadecimal and are lowercased |
| `span_id` | — | string | A nonzero 8-byte OTLP span ID, normalized like `trace_id` |
| `parent_span_id` | — | string | OTLP parent span ID, normalized like `trace_id`; parentless spans get `t-<trace_id>`. The server does not emit a separate row for that synthetic parent |
| `start_time` | — | timestamp | Client span start time in Unix nanoseconds, converted to UTC microseconds; determines the daily partition. Omitted or null OTLP/JSON times default to 0 (Unix epoch); malformed or out-of-range supplied times reject the request |
| `end_time` | — | timestamp | Span end, set only when the supplied end time is positive |
| `written_at` | — | timestamp | When SpurDB processed the write request, not when its storage commit completed. One value per request. The version column for dedup |
| `event_bytes` | — | int64 | Decompressed request-body bytes divided by the decoded span count, rounded down; an approximate share per span |
| `completion_start_time` | — | timestamp | Client-reported first-output-token time from `trace.observation.completion_start_time`: numeric nanoseconds (integer strings accepted) or an RFC 3339 string |
| `cost_details` | — | json | `provided_cost_details` with its supplied `total`, or `input + output` when all keys are `input`/`output` (a missing side counts as zero). Otherwise this column is unset |
| `environment` | — | string | Checks `trace.environment`, `deployment.environment.name`, then `deployment.environment`; for each key, checks span then resource attributes. Defaults to `default` |
| `is_app_root` | — | bool | `true` when the span had no parent |
| `observation_level` | — | string | `trace.observation.level`, upper-cased; else `ERROR` when the OTLP status code is error; else `DEFAULT` |
| `model_parameters` | — | string | JSON text from explicit parameters or SDK mappings, including Genkit config, `llm.invocation_parameters`, `model_config`, and `gen_ai.request.*`. Object values that are neither numbers nor strings are JSON-encoded as strings; Vercel merges explicit fields over SDK defaults |
| `name` | — | string | OTLP span name |
| `prompt_name` | — | string | `trace.observation.prompt.name`, else `trace.prompt.name` |
| `prompt_version` | — | int64 | `trace.observation.prompt.version`, else `trace.prompt.version` |
| `provided_cost_details` | — | json | Numeric fields from the `trace.observation.cost_details` JSON object; non-numeric values are dropped and negative numbers are retained |
| `provided_model_name` | — | string | `trace.observation.model.name`, `gen_ai.response.model`, `ai.model.id`, `gen_ai.request.model`, `llm.response.model`, `llm.model_name` or `model` |
| `provided_usage_details` | — | json | Non-negative numeric fields from the `trace.observation.usage_details` JSON object, retaining its keys and truncating to int64; otherwise normalized `gen_ai.usage.<k>` attributes: `prompt_tokens` becomes `input`, `completion_tokens` becomes `output`, and any other `<k>_tokens` becomes `<k>`. When several attributes normalize to one key, the first valid value of `<k>`, then `prompt_tokens` or `completion_tokens`, then `<k>_tokens` is stored. A valid explicit object suppresses fallback, even when empty |
| `release` | — | string | `trace.release` |
| `scope_name` | — | string | OTLP instrumentation scope name |
| `scope_version` | — | string | OTLP instrumentation scope version |
| `service_name` | — | string | *resource* `service.name` |
| `service_version` | — | string | *resource* `service.version` |
| `session_id` | — | string | `session.id`, else `trace.session.id`, else `gen_ai.conversation.id` |
| `status_message` | — | string | `trace.observation.status_message`, else the OTLP status message |
| `tags` | — | list&lt;string&gt; | `trace.tags` array; elements are converted to strings and retain their original order |
| `telemetry_sdk_language` | — | string | *resource* `telemetry.sdk.language` |
| `telemetry_sdk_name` | — | string | *resource* `telemetry.sdk.name` |
| `telemetry_sdk_version` | — | string | *resource* `telemetry.sdk.version` |
| `trace_name` | — | string | `trace.name` |
| `type` | — | string | Span category from a recognized `trace.observation.type` value (case-insensitive), then supported SDK inference, then specific model attributes; otherwise `SPAN`. An unsupported explicit type falls through to inference. |
| `usage_details` | — | json | `provided_usage_details` plus `total` when absent, summed across all buckets with int64 saturation |
| `user_id` | — | string | `user.id`, else `trace.user.id` |
| `version` | — | string | `trace.version`, else *resource* `service.version` |
| `input` | — | string | Explicit `trace.observation.input`, SDK-specific prompt mapping, then `gen_ai.user.message` / `gen_ai.system.message` span events; strings are stored verbatim, other values as JSON text (OTLP bytes become hex text). An explicit input overrides SDK input independently of output. |
| `output` | — | string | Explicit `trace.observation.output`, SDK-specific completion mapping, then `gen_ai.assistant.message` / `gen_ai.choice` span events; encoded like `input` |
| `metadata` | — | Map&lt;String, String&gt; | `trace.observation.metadata.<path>` attributes keyed by path (`user.plan`); scalar values become text, structured values become JSON text, and bytes become hex. Keys are sorted; absent metadata is null |
| `attributes` | — | Map&lt;String, String&gt; | Custom and standard span attributes outside the flattened payload, scalar alias, and explicit metadata mappings (for example, `http.response.status_code`, `gen_ai.tool.call.id`, `error.type`). Encoded like `metadata`. Null when no such attributes remain |
| `resource_attributes` | — | Map&lt;String, String&gt; | Every *resource* attribute (`host.name`, `cloud.region`, `service.namespace`, …), encoded like `metadata` |
| `scope_attributes` | — | Map&lt;String, String&gt; | Every instrumentation-scope attribute, encoded like `metadata` |
| `events` | — | string | Span events as a JSON array in wire order: `{"time", "name", "attributes"}`, plus `dropped_attributes_count` when nonzero. `time` is RFC 3339 UTC with nanoseconds; attribute values keep their JSON types and keys are sorted. `exception` events keep `exception.type`, `exception.message` and `exception.stacktrace`. Null when the span has no events |
| `provider_name` | — | string | `gen_ai.provider.name`, else `gen_ai.system`, else `ai.model.provider` |

### Trace Table Attributes

The wire request uses OpenTelemetry's trace schema; this table is SpurDB's storage schema. Resource and instrumentation-scope attributes retain their own maps, and every span event is stored in `events`. Explicit `trace.observation.metadata.*` span keys go into `metadata` with the prefix removed. For new writes, `attributes` excludes all recognized payload keys, including a secondary input/output key when an explicit value wins. Direct aliases for environment, user, session, model, provider and prompt columns are likewise excluded even when a higher-priority alias wins. Keys used only to classify a span, such as `gen_ai.tool.call.id`, remain available. Older rows retain their original maps. Links, span kind, `traceState`, flags, the OTLP status code (other than `ERROR` in `observation_level`), dropped counts and schema URLs are not stored.

JSON `bytesValue` attributes are decoded from base64 into bytes, matching protobuf. Both encodings store byte-valued input/output as hexadecimal text. Nested byte attributes are decoded the same way. Malformed known fields or invalid trace/span IDs reject the entire request before any rows are written.

SpurDB maps SDK attributes such as `gen_ai.input.messages` and `gen_ai.output.messages` into the trace table's `input` and `output` columns. Each explicit `trace.observation.input` or `trace.observation.output` takes precedence for its own column. For example, explicit input and an SDK output populate both columns. When both an explicit and a secondary input are sent, only the explicit input is stored; the secondary input is omitted from `attributes` even if its value differs. When no attribute fills a side, OTLP span events fill it: `gen_ai.user.message` and `gen_ai.system.message` become `input`, and `gen_ai.assistant.message` and `gen_ai.choice` become `output`, each as a JSON object with `event.name` and its attributes. `input` is always an array, in event order; a single output event is stored as an object and several are stored as an array.

### Deduplication

`trace_id` and `span_id` together identify a span. Within each flush, `written_at` breaks ties between versions of that key: the row with the greatest value wins. Equal values keep the first row seen. Retries in later flushes remain separate stored rows; query `traces_latest` for one row per span (see [Query Schema](#query-schema)).

## Eval Tables

Eval records are judgments about traces, such as scores from an evaluator, a person or the application. They are stored in their own Iceberg tables in the same catalog and namespace as the trace table, never as spans. With a storage path, they live at `<database>/evals/<table>`, for example `default_db/evals/scores`. The writer creates them at start. If it cannot, for example because a table's columns, types, nullability or `spurdb.eval-table-version` differ from the build, it logs a warning, keeps writing traces, and answers `503` on that table's routes; the other eval tables stay writable. Plain Parquet mode has no eval tables.

The query service reads the eval tables next to `traces`, loading them as one set at each refresh. With a storage path it allows `<database>/evals/`, so a table the writer creates later is read after the next refresh, without a restart. Without a storage path the catalog chooses locations, so only the eval tables that exist when the query service starts are readable; one created later fails the queries that read it until the query service restarts. A table whose version or columns differ from the build also fails the queries that read it, and trace queries are unaffected. Eval tables are queried through the resolved relations in [Query Schema](#query-schema), never as stored rows.

Every eval table sets `commit.retry.num-retries=0`, so a commit that conflicts with another writer returns to SpurDB instead of being retried by the Iceberg library. Each eval write commits to one table in one Iceberg commit, and an edit that must not lose a concurrent change re-checks its precondition after a conflict.

### Scores

`scores` keeps one row per score write; nothing is rewritten. The writer serves `POST /api/v1/scores`, `PATCH /api/v1/scores/{score_id}` (with `if_revision`; the body replaces the score's content) and `DELETE /api/v1/scores/{score_id}`, and answers `501` in Parquet mode. Each row has `op` `CREATE`, `UPDATE` or `DELETE`, and a `score_id` resolves at read to one current score: the `UPDATE` with the highest `revision`, otherwise the `CREATE` with the smallest `written_at` (ties broken by `content_hash`). A score with any `DELETE` row is deleted. `written_at` never orders updates. A `DELETE` row is written without reading the score, so it carries only `score_id`, `op`, `revision` (0), `content_hash` and `written_at`; every other column is null.

| Column | Type | Description |
|---|---|---|
| `score_id` | string | Client-supplied or server-generated id |
| `name` | string | Metric name |
| `value_type` | string | `NUMERIC`, `BOOLEAN` or `CATEGORICAL` |
| `numeric_value` | double | Set when `value_type` is `NUMERIC`; finite |
| `boolean_value` | boolean | Set when `value_type` is `BOOLEAN` |
| `categorical_value` | string | Set when `value_type` is `CATEGORICAL` |
| `explanation` | string | Optional free text |
| `metadata` | string | Optional canonical JSON: sorted keys, no insignificant whitespace |
| `subject_type` | string | `TRACE`, `SPAN`, `EXPERIMENT_RESULT` or `EXPERIMENT_RUN` |
| `subject_id` | string | The trace, span, `result_id` or `run_id`; not checked against `traces` or `experiments` |
| `trace_id` | string | Required when `subject_type` is `SPAN`; optional for the experiment subjects |
| `source` | string | `APPLICATION`, `HUMAN` or `EVALUATOR` |
| `evaluator_name` | string | Optional |
| `evaluator_version` | string | Optional |
| `op` | string | `CREATE`, `UPDATE` or `DELETE`, set by the server |
| `revision` | long | `1` on a `CREATE`; an `UPDATE` carries the revision it replaced plus one |
| `content_hash` | string | Hash of the score's content, written by the server |
| `written_at` | timestamptz | Server time of the write; informational |

### Datasets

A dataset is a curated set of items, each an `input` with an optional `expected_output`, published as immutable versions. Three tables hold it, and none is ever rewritten: `datasets` keeps one row per dataset revision, `dataset_items` one row per item revision, and `dataset_versions` one header row plus one member row per item for each published version, all written in one commit. A version names the exact item revisions it contains, so editing or deleting an item later never changes a published version. Query them through the dataset relations in [Query Schema](#query-schema).

The writer serves these routes, and answers `501` in Parquet mode:

| Route | Does |
|---|---|
| `POST /api/v1/datasets` | Creates a dataset. `name` is unique among datasets that are not archived. Retrying with the same content returns the same dataset |
| `PATCH /api/v1/datasets/{dataset_id}` | Replaces the content and `status` (`active` or `archived`), with `if_revision` |
| `POST /api/v1/datasets/{dataset_id}/items` | Adds up to 1000 items, all or none. Without `item_id`, the id is a hash of the dataset and the input, so identical inputs are one item. An item already added with the same content is a retry and is not written again |
| `PATCH /api/v1/datasets/{dataset_id}/items/{item_id}` | Replaces the item's content and `status` (`active` or `archived`), with `if_revision` |
| `DELETE /api/v1/datasets/{dataset_id}/items/{item_id}?if_revision=N` | Writes a `deleted` revision that keeps the item's content. A deleted item cannot be edited or added again |
| `POST /api/v1/datasets/{dataset_id}/versions` | Publishes the current revision of every `active` item as the next version. If those equal the latest version's members, it returns that version with `"created": false` |

`spurdb dataset add-span <dataset_id> <trace_id>:<span_id>` adds a stored span as an item: it reads the span from `traces_latest` and posts its `input`, its `output` as `expected_output`, and `source_trace_id`, `source_span_id` and `source_written_at` (the span row's `written_at`). The span columns are text and cannot tell a string from a JSON value, so a JSON object or array is stored as that JSON and any other text, `4` or `null` included, as a JSON string. Two spans with the same input derive the same `item_id`; pass `--item-id` to add the second as another item. If the writer answers `503`, the command retries once. A span that does not exist, or has no input, adds nothing and the command exits non-zero. The content is copied, so a published version still reads back after the span leaves `traces`.

A stale `if_revision` gets `409` with `current_revision`, unless the request repeats the edit that made the current revision, which succeeds without writing. Writes to an archived dataset get `409`. That check is not part of the item or version commit, so one write already past it when the archive commits can still land. An omitted `expected_output` or `metadata` is stored as null, while JSON `null` is stored as the text `null`.

`datasets`:

| Column | Type | Description |
|---|---|---|
| `dataset_id` | string | Client-supplied or server-generated id |
| `name` | string | Unique among datasets that are not archived |
| `description` | string | Optional |
| `metadata`, `input_schema`, `expected_output_schema` | string | Optional canonical JSON; the schemas are stored, not enforced |
| `status` | string | `active` or `archived` |
| `revision` | long | `1` at creation, plus one per edit |
| `written_at` | timestamptz | Server time of the write |

`dataset_items`:

| Column | Type | Description |
|---|---|---|
| `dataset_id`, `item_id` | string | The item's key |
| `revision` | long | `1` when added, plus one per edit or delete |
| `revision_id` | string | Hash of the key, revision and content; a version member names it |
| `input` | string | Canonical JSON |
| `expected_output`, `metadata` | string | Optional canonical JSON |
| `status` | string | `active`, `archived` or `deleted` |
| `source_trace_id`, `source_span_id` | string | Optional: the span the item was copied from; not checked against `traces` |
| `source_written_at` | timestamptz | Optional: which stored version of that span was copied |
| `written_at` | timestamptz | Server time of the write |

`dataset_versions`:

| Column | Type | Description |
|---|---|---|
| `dataset_id` | string | |
| `version` | long | `1`, `2`, `3` … per dataset |
| `row_kind` | string | `header` or `member` |
| `item_id`, `item_revision`, `item_revision_id` | string, long, string | Member rows: the exact item revision in the version |
| `description` | string | Header row: optional notes |
| `source` | string | Header row: optional canonical JSON, such as `{table, snapshot_id, query}`; stored, not verified |
| `written_at` | timestamptz | Server time of the publish |

### Experiments

An experiment run executes one configuration (a model, prompt or agent version) over one published dataset version and records a result per item. Runs and results are rows of one table, `experiments`, told apart by `row_kind`, so a result write and a run's finalize commit against the same snapshot: a result never lands after the run is `COMPLETED`, and `COMPLETED` never lands over a result it did not see. Nothing is rewritten; each change is a new row with the next `revision`. Query them through the experiment relations in [Query Schema](#query-schema). [`examples/experiment_run.sh`](../examples/experiment_run.sh) compares two configurations end to end with `curl` and `jq`, and a test runs it.

The writer serves these routes, and answers `501` in Parquet mode:

| Route | Does |
|---|---|
| `POST /api/v1/experiments/runs` | Creates a run on an `active` dataset's published `dataset_version`, with `name`, optional `configuration`, `description`, `metadata`, and `status` `PENDING` (default) or `RUNNING`. Retrying with the same `run_id` and content returns the same run; without `run_id` the server mints one, so a retry creates a second run |
| `PATCH /api/v1/experiments/runs/{run_id}` | Replaces `name`, `description`, `metadata`, `status`, `error`, `started_at` and `finished_at`, with `if_revision`; an omitted field is cleared. `dataset_id`, `dataset_version` and `configuration` never change: repeat or omit them |
| `POST /api/v1/experiments/runs/{run_id}/results` | Writes 1 to 1000 results, all or none, and returns each one's `result_id`, `item_id`, `attempt` and `revision` |

A result is keyed by (`run_id`, `item_id`, `attempt`) and has `status` `RUNNING`, `SUCCEEDED`, `FAILED` or `SKIPPED`, with optional `actual_output`, `error`, `metadata`, `trace_id`, `span_id`, `started_at` and `finished_at`; `SKIPPED` needs `skip_reason`, and `span_id` needs `trace_id`. The item must be a member of the run's version; `item_revision` and `item_revision_id` are taken from the version and, if sent, must match. A final result (`SUCCEEDED`, `FAILED`, `SKIPPED`) never changes: run the item again as `attempt + 1`. A `RUNNING` result takes an update with `if_revision`. Repeating a result with the same content succeeds without writing, even after the run is finalized, so a client that lost an ack can retry. `result_id` defaults to a hash of the key. A client `result_id` must name no other result in the table, because scores name it, and may not be 64 lowercase hex characters, the form of a derived id.

A run moves `PENDING` → `RUNNING` → `COMPLETED`, and `PENDING` or `RUNNING` → `FAILED` or `CANCELLED`; any other change, and any PATCH of a finished run other than a retry of the one that finished it, returns `409`. Moving to `COMPLETED` checks each member's highest attempt: if one has no result or is still `RUNNING`, nothing is written and the reply is `409` with `{"error": "run has unfinished examples", "missing": [...], "unfinished": [...], "missing_count": n, "unfinished_count": m}`, each list capped at 1000 ids. A finished run accepts no new results; `FAILED` and `CANCELLED` runs keep their partial results. Scores attach to a result or a run with `subject_type` `EXPERIMENT_RESULT` or `EXPERIMENT_RUN` at any time, without changing either.

Each eval write is one Iceberg commit, and a commit costs more as the table's commit count grows, so send results in batches rather than one per request. Spans written by the system under test may carry `trace.observation.metadata.dataset.id`, `.version_id`, `.item.id`, `.item.revision_id`, `.run_id`, `.result_id` and `.attempt` as attributes. They are not checked; `experiments` is the record of which item a run executed.

`experiments`:

| Column | Type | Description |
|---|---|---|
| `row_kind` | string | `run` or `result` |
| `run_id` | string | The run; a result row's owner |
| `result_id` | string | Result rows: the result's id |
| `revision` | long | `1`, plus one per change of the run or the result |
| `content_hash` | string | Hash of the row's content, used to recognise a retry |
| `written_at` | timestamptz | Server time of the write; never decides which row is current |
| `name`, `description` | string | Run rows |
| `dataset_id`, `dataset_version` | string, long | Run rows: the pinned version |
| `configuration` | string | Run rows: optional canonical JSON |
| `item_id`, `item_revision`, `item_revision_id` | string, long, string | Result rows: the exact item revision executed |
| `attempt` | long | Result rows: `1`, `2`, … per item |
| `status` | string | The run's or the result's status |
| `actual_output`, `error`, `metadata` | string | Optional canonical JSON; a run row may carry `error` and `metadata` |
| `skip_reason` | string | Result rows: why a `SKIPPED` item was not run |
| `trace_id`, `span_id` | string | Result rows: optional; not checked against `traces` |
| `started_at`, `finished_at` | timestamptz | Optional |

### Reading eval records over HTTP

The query service serves reads on the UI listener (`SPURDB_DASHBOARD_HOST`, `8080` by default); writes stay on the writer (`4318`). Each GET runs a query over the relation in [Query Schema](#query-schema) that it names, so the API and SQL return the same rows:

| Route | Relation | Page key | Filters |
|---|---|---|---|
| `GET /api/v1/datasets` | `datasets` | `dataset_id` | `status` |
| `GET /api/v1/datasets/{dataset_id}` | `datasets` | | |
| `GET /api/v1/datasets/{dataset_id}/items` | `dataset_items` | `item_id` | `status` |
| `GET /api/v1/datasets/{dataset_id}/items/{item_id}` | `dataset_items` | | |
| `GET /api/v1/datasets/{dataset_id}/versions` | `dataset_versions` | `version` | |
| `GET /api/v1/datasets/{dataset_id}/versions/{version}/items` | `dataset_version_items` | `item_id` | |
| `GET /api/v1/scores` | `scores` | `score_id` | `subject_type`, `subject_id`, `trace_id`, `name`, `value_type`, `source`, `evaluator_name`, `evaluator_version`, `created_from`, `created_to` |
| `GET /api/v1/scores/{score_id}` | `scores` | | |
| `GET /api/v1/experiments/runs` | `experiment_runs`, each row with its `counts` | `run_id` | `dataset_id`, `dataset_version`, `status`, `created_from`, `created_to` |
| `GET /api/v1/experiments/runs/{run_id}` | `experiment_runs`, with `experiment_run_counts` under `counts` | | |
| `GET /api/v1/experiments/runs/{run_id}/results` | `experiment_results` | `result_id` | `status`, `item_id` |
| `GET /api/v1/experiments/runs/{run_id}/results/{result_id}` | `experiment_results` | | |

A list returns `{"rows": [...], "next_cursor": "..."}`, at most `limit` rows (1 to 50, default 50) in page-key order. Pass `next_cursor` back as `cursor` for the next page; it is `null` on the last page. The cursor holds the last page key, so items added or deleted between pages never shift another item across a page boundary. `created_from` and `created_to` are RFC 3339 times, compared to `created_at` as `[from, to)`. A single-record GET, or a list under a dataset, version or run that does not exist, returns `404`; a deleted item or score is not found. An unknown query parameter returns `400`.

Three GETs aggregate instead of listing rows. They share one selection, the one `experiment_run_counts` uses: each member's highest attempt (never a lower attempt that scored better), the current scores on that result, and one value per example and score group. A score group is a score `name`, `value_type`, `source`, `evaluator_name` and `evaluator_version`; its `group_id` is what the parameters below name.

| Route | Returns | Parameters |
|---|---|---|
| `GET /api/v1/experiments/runs/{run_id}/summary` | `counts`, per-group aggregates with `scored`, `missing` and `conflicting`, and latency and cost `metrics` | `multi` |
| `GET /api/v1/experiments/compare` | each run's summary and, per candidate, paired deltas over examples resolved in both runs, with `n_paired` | `baseline`, `candidate` (repeatable), `multi`, `direction` |
| `GET /api/v1/experiments/compare/examples` | one row per example of the baseline's dataset version, with each run's selected result and group values; a baseline alone lists its own examples | as compare, plus `limit`, `cursor`; with one candidate, `status_change`, `improved`, `regressed`, `missing`, `changed_output`; and `baseline_status`/`candidate_status` (`SUCCEEDED`, `FAILED`, `SKIPPED`, `RUNNING`, `MISSING`) and `baseline_min`/`baseline_max`/`candidate_min`/`candidate_max` (`<group_id>:<bound>`, inclusive, on a NUMERIC group's policy-resolved value; a missing or conflicting value is never in range), whose `baseline_` forms also work on a baseline alone |

- `multi=<group_id>:<policy>` decides an example with more than one judgment in a group. The default, `exclude`, leaves it out and counts it as `conflicting`; numeric groups also take `mean`, `median`, `min` and `max`, boolean groups `any` and `all`. Values are never averaged without it.
- `direction=<group_id>:higher|lower` turns deltas into `improved`, `regressed` and `unchanged` counts; without one they stay `null`.
- Runs on different dataset versions are not compared: compare answers `422` naming each run's version.
- `metrics` holds `task_duration` (`finished_at - started_at`), `application_latency`, `evaluator_duration`, `application_cost` and `evaluator_cost`, each with its source and the number of values it covers; a value that cannot be computed is `null`, never `0`. Application latency is the result's `span_id`, or its trace's extent without one. A score whose `trace_id` differs from its result's is read as the evaluator's trace, which is where evaluator duration and cost come from. Cost is provided cost plus model prices, as on `/api/dashboard`. Trace values read spans from one day before the run's earliest result or score time to one day after its latest; a trace with no span in that window is read in full, but one with spans on both sides keeps only those inside.

Columns stored as JSON text (`metadata`, `input`, `expected_output`, `input_schema`, `expected_output_schema`, a version's `source`, and `configuration`, `actual_output` and `error`) are returned as JSON. A stored null leaves the key out, so an omitted `expected_output` has no key while JSON `null` is `"expected_output": null`. Values are never truncated, up to the writer's 8 MiB request limit. In Parquet mode every eval GET answers `501`, as the writer does.

```bash
curl -s -X POST localhost:4318/api/v1/datasets -H 'content-type: application/json' \
  -d '{"dataset_id": "qa", "name": "qa"}'
curl -s -X POST localhost:4318/api/v1/datasets/qa/items -H 'content-type: application/json' \
  -d '{"items": [{"item_id": "q1", "input": {"question": "2+2"}, "expected_output": "4"}]}'
curl -s -X POST localhost:4318/api/v1/datasets/qa/versions
sleep 2  # reads see writes after the next catalog refresh
curl -s 'localhost:8080/api/v1/datasets/qa/versions/1/items?limit=10'
```

## Query Schema

These relations are queryable:

- `traces`: every stored row. A span written more than once (an exporter retry, or the same export sent again) appears once per write.
- `traces_latest`: one row per span, the one with the newest `written_at`. The dashboard reads this relation. Spans are grouped by `trace_id`, `span_id` and `start_time`, so time filters still prune partitions; writes of one span with different start times count as different spans.
- `scores`: one row per current score, resolved as [Scores](#scores) describes; deleted scores are left out. It has the stored content columns plus `revision` (the `if_revision` for the next update), `created_at` (the `written_at` of the winning `CREATE`) and `updated_at` (the `written_at` of the row that holds the current value). Both are writer clock readings, so with writers on skewed clocks `updated_at` can be earlier than `created_at`. Join it to spans on `trace_id`, and on `subject_id` = `span_id` for `SPAN` scores.
- `datasets`: one row per dataset, its latest revision, with `created_at` (revision 1's `written_at`) and `updated_at`. Archived datasets are included, with their `status`.
- `dataset_items`: one row per item, its latest revision, leaving out deleted items. It has `created_at` and `updated_at` like `datasets`.
- `dataset_item_revisions`: every stored item revision, including deletes.
- `dataset_versions`: one row per published version: `dataset_id`, `version`, `description`, `source`, `item_count` and `created_at`.
- `dataset_version_items`: one row per item in a version, with the content of the exact revision it pins: `dataset_id`, `version`, `item_id`, `item_revision`, `item_revision_id`, `input`, `expected_output`, `metadata` and the `source_*` columns. The query service loads `dataset_versions` before `dataset_items` at each refresh, so a version it can see always reads back whole.
- `experiment_runs`: one row per run, its latest revision, with `created_at` and `updated_at` like `datasets`.
- `experiment_results`: one row per result, its latest revision, with `created_at`, `updated_at`, and the `input` and `expected_output` of the exact item revision the run executed, never the item's current value. Join it to spans on `trace_id` and `span_id`; a span written after its result joins once the span is visible. `experiments` is loaded before the dataset tables, so a result it can see always finds its item revision.
- `experiment_run_counts`: one row per run with `members` (the items in its version), `succeeded`, `failed`, `skipped`, `running` and `missing`, judging each item by its highest attempt only. A lower attempt never counts, whatever its status.

Without the Iceberg table format, a query that reads an eval relation fails.

The query service exposes the 43 stored V1 columns plus these four nullable `double` (`Float64` / SQL `DOUBLE`) columns. They are computed on read, not stored in Parquet or Iceberg.

| Column | Type | Description |
|---|---|---|
| `usage_input` | double | First numeric `input`, `prompt_tokens` or `input_tokens` in `provided_usage_details` |
| `usage_output` | double | First numeric `output`, `completion_tokens` or `output_tokens` in `provided_usage_details` |
| `usage_total` | double | Numeric `total` in `provided_usage_details`, otherwise the sum of its numeric fields |
| `cost_total` | double | Numeric `total` in `provided_cost_details`, otherwise the sum of its numeric fields; no model-price lookup |

Missing, empty, non-object or malformed JSON gives null totals.

Map columns are read with subscripts, for example `attributes['http.response.status_code']`, which return the value or null. `map_keys`, `map_values` and `cardinality` are also available; `element_at` and `map_extract` return the value wrapped in a one-element list. `events` and the `*_details` columns are JSON text, read with `json_extract`, `json_extract_string` and `json_array_length`.

Queries are a single `SELECT`, or a plain `EXPLAIN` of one, over the relations above. A plan does not say which table a scan reads, so in a query that reads an eval relation every scan is shown as `SCAN`. A query may call only these functions; any other is rejected with `function not allowed`:

| Kind | Functions |
|---|---|
| Aggregate | `count`, `sum`, `avg`, `min`, `max`, `percentile_cont` |
| Window | `row_number`, `rank`, `dense_rank`, `lag`, `lead`, `first_value`, `last_value` |
| Conditional | `coalesce`, `nullif`, `greatest`, `least` |
| String | `lower`, `upper`, `length`, `char_length`, `substring`, `trim`, `ltrim`, `rtrim`, `replace`, `concat` |
| Numeric | `abs`, `round`, `floor`, `ceil`, `ceiling` |
| Time | `date_trunc`, `now`, `current_date`, `current_timestamp`, `to_timestamp`, `epoch_ms` |
| Map | `element_at`, `map_extract`, `map_keys`, `map_values`, `cardinality` |
| JSON | `json_extract`, `json_extract_string`, `json_array_length` |

**NOTE:** The dashboard may estimate missing costs from model prices and token usage. Those estimates and the query-only columns are not written back into V1 data files.

## Types Mapping

SpurDB uses Arrow types in memory and Parquet types in storage; the table below maps each trace field type to its Arrow/Parquet and Iceberg representation.

| Type here | Arrow / Parquet | Iceberg |
|---|---|---|
| string | `Utf8` | `string` |
| int64 | `Int64` | `long` |
| bool | `Boolean` | `boolean` |
| timestamp | Parquet: `Timestamp(Microsecond, None)`; Iceberg: `Timestamp(Microsecond, Some("+00:00"))` | Parquet: `timestamp`; Iceberg: `timestamptz` |
| list&lt;string&gt; | `List<Utf8>` | `list<string>` |
| Map&lt;String, String&gt; | `Map<Utf8, Utf8>` | `map<string, string>` |
| json | `Utf8` holding a JSON object (`{"input":12,"total":12}`) | `string` |

Timestamps are truncated from the span's nanoseconds to microseconds.
