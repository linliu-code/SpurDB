<!--
Copyright 2026 Onehouse, Inc.
SPDX-License-Identifier: Apache-2.0
-->

# Vendored iceberg-catalog-glue 0.11.0

Copied from the crates.io release `iceberg-catalog-glue` 0.11.0 (apache/iceberg-rust), under the
Apache License 2.0; `LICENSE` and `NOTICE` are the crate's own. The upstream README is
`README.upstream.md`.

One change: `src/schema.rs` maps `Timestamptz` to Glue `timestamp` and `TimestamptzNs` to
`timestamp_ns` instead of failing, backported from apache/iceberg-rust#3488 (commit 0c6e6b64a8).
SpurDB's time columns are `timestamptz`, so 0.11.0 cannot create or commit a table through Glue.

Remove this directory and the `[patch.crates-io]` entry in `Cargo.toml` once a release that
contains #3488 is used.

`[patch.crates-io]` applies only to builds from this repository (`cargo install --path .`, the release
binaries, the wheel and the images). The crate published to crates.io does not carry the patch, so
`cargo install spurdb` still builds the unpatched 0.11.0 until the upstream release is used.
