<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# SpurDB: agent context

Rules for anyone changing this repository, human or agent. `CLAUDE.md`
imports this file; edit the rules here.

SpurDB is a Rust service with an OTLP/HTTP write endpoint that stores spans
in a queryable table.

## Git rules

Never force push: not to `main`, not to a feature branch, not with
`--force-with-lease`, not to clean up a branch. If history needs reconciling,
rebase locally and push forward, or open a new branch. A force push can destroy
work that another person or agent has already pulled.

Never rewrite published history. Do not amend, squash or rebase a commit that
has been pushed; fix forward with a new commit.

Use one branch per change, with a short descriptive name (e.g.
`parquet-writer`), and open a PR into `main`. Do not commit directly to `main`.

## What this is

An OTLP/HTTP endpoint routes spans to dedicated workers, which convert and
encode files through a table writer, then persist them through a storage writer. The output columns are documented in `docs/storage-and-data-models.md`.
`spurdb start-server` runs writes and SQL reads over Flight SQL with a trace explorer.
It defaults to both services; `--services writer` and `--services query_service` split them.
The query service always includes the trace explorer.

The pipeline:

```
OTLP export → endpoint → Workers → TableWriter → StorageWriter
                                    ack: once files are durable and handed off
```

## Terminology

Say "write", never "ingest": the write endpoint, the write path, a write
request, `written_at`. CI fails on `ingest` in any tracked file, in any case,
including comments, docs and identifiers (`scripts/check-terminology.sh`).
Lockfiles are exempt.

## License headers

Every file you create starts with the license header, in the file's comment
syntax and with the current year:

```
// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0
```

CI fails on a tracked file without it (`scripts/check-license-headers.sh`,
which lists the few exempt file types). Code or text copied from elsewhere
keeps its original copyright and license notice instead of this header; say
where it came from in the PR. The check cannot tell a pasted third-party file
from ours, and its exempt types (JSON, PNG, brand SVGs) are not checked at all.

## Rust conventions

- Everything is Rust. `cargo fmt`, `cargo clippy -- -D warnings` and
  `cargo test` gate CI; run them before pushing.
- Enable the pre-commit hook once per clone:
  `git config core.hooksPath .githooks`. It runs CI's gates, with
  `SINK_FEATURES` read from `ci.yml`, so lint failures show up locally.
- The toolchain is pinned in `rust-toolchain.toml`. CI uses
  `dtolnay/rust-toolchain@stable`, which floats, and an older local toolchain
  runs a clippy with fewer lints that passes code CI rejects. Bump the pin in a
  dedicated commit that shows the new lints.
- Prefer a runnable check over a claim. Non-trivial logic leaves a test behind.
- Keep comments to as few lines as possible; prefer none. A comment records
  why (a measurement, a trade-off, a bug it prevents), never what the code
  already says. Use one line where one will do. Put long rationale in the
  commit message or in `docs/` and link to it. This applies to doc comments
  too: a `///` longer than a couple of lines belongs in `docs/`.
- `arrow` + `parquet` for the sink, `prost` for OTLP protobuf.
- The default features (`duckdb-bundled`, `dashboard`) are what `cargo install`
  ships, and they compile DuckDB from source. Every cargo command in CI, the hook
  and scripts passes `--no-default-features` and names its features, so CI keeps
  linking the prebuilt DuckDB; a CI step fails on a command that omits it.
- Only `spurdb::server` is public. Other modules are `pub(crate)` unless the
  `test-util` feature, which only integration tests enable, is on. Put code that only
  tests need behind `#[cfg(any(test, feature = "test-util"))]`; the production
  clippy step fails on anything else the server never reaches. See
  `docs/crate-layout.md`.

## Design invariants

Tests enforce these. Changing one is a design change, not a refactor.

- No authentication and no tenancy. Every listener is open: an `Authorization`
  header is ignored, and all traces live in one table that any caller can read.
  Rows carry no project column.
- No catalog enrichment on write. Model-catalog ids, prompt ids and
  pricing-catalog cost are not computed on the write path, which keeps the ack
  path cheap; a downstream job can derive them. Provided `usage_details` are
  stored with a summed total; provided `cost_details` get a total only when one
  is given or can be derived from input/output. Tests assert that the catalog
  columns are absent.
- Client IDs are stored verbatim. The only server-minted ID is the
  `t-<trace_id>` root wrapper for parentless spans.
- Conversion is deterministic. Identical spans must produce byte-identical
  rows, or replay stops being idempotent. This is why metadata map keys are
  sorted.
- One record key per table. Every trace row is keyed `trace_id:span_id`,
  in one `traces` table containing all span columns. Eval records (scores,
  datasets and experiments) live in their own tables, each with one key per
  row kind; see `docs/storage-and-data-models.md#eval-tables`.
- Newest version wins, for traces (scores resolve by row kind and revision,
  never by clock; see `docs/storage-and-data-models.md#scores`). Precombine
  keeps the row with the greatest `written_at`, never the first or last one
  seen. Every dedup path
  (columnar `claim_key_parts` in production, and the test-only record
  precombine that tests compare it against) must agree. A test
  that cannot tell "kept the newest" from "kept the first" does not cover this;
  byte-identical fixtures hide the difference, so mutate the retry.
- An ack means durable (at-least-once). Every write request waits for the flush
  containing its records. For Iceberg, ack-on-write waits for the data file and
  recovery marker; snapshot publication may follow in the background.
- A completion may resolve only on the outcome of the worker flush that owns
  its records. A request succeeds only after all its worker groups succeed.
  Never infer success from a counter moving or another flush landing: a false
  negative costs a duplicate, but a false positive loses data.
- Flush bookkeeping is cancellation-safe. Request routing runs in an owned
  task; dedicated workers own accepted records through conversion and encoding.
  Upload tasks own encoded files; cloud storage holds a permit only while an
  upload is active. An owned completion task awaits
  every upload, releases byte reservations and reports each flush's result.
  Dropping an HTTP handler must not cancel these operations or strand records.

### Before you move code that an invariant lives in

Several durability bugs found in review were not new logic. Each was a fix or
optimization that moved code an invariant depended on, in a commit with a
different stated purpose:

- a performance change moved the await boundary and left the bookkeeping
  outside the spawned task, undoing an earlier cancellation-safety fix;
- a flush split reintroduced a retained-batch bug whose fix, with a comment
  naming it, was in the file being mirrored;
- a ring-eviction fix handled the stalled case and left a future generation
  reading as success.

When a diff moves a spawn boundary, a lock scope, a buffer take or a dedup
path, re-derive the invariant from the code instead of trusting the comment.
In each of these bugs the comment still claimed the property the code no
longer guaranteed. A comment shows intent, not current behaviour. If a diff
makes a nearby comment false, treat that as a warning sign.

A regression test must be able to fail. Before trusting one, break the code on
purpose and watch it go red. The columnar equivalence test once passed against
a reversed precombine because its fixture could not distinguish the two
outcomes.

## CI

- `.github/workflows/ci.yml`: fmt, clippy, test, and the terminology check.
- Pin external actions to full commit SHAs.
