// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The library behind the `spurdb` binary; not a supported API. Only [`server`] is public.
//! `test-util` exposes the other modules to integration tests (`docs/crate-layout.md`).

// Without the server nothing roots the internal modules, so dead code is only meaningful with it.
#![cfg_attr(
    not(all(feature = "duckdb-engine", feature = "dashboard")),
    allow(dead_code, unused_imports)
)]

#[cfg(all(feature = "duckdb-engine", feature = "dashboard"))]
pub mod server;

#[cfg(feature = "test-util")]
pub mod common;
#[cfg(not(feature = "test-util"))]
pub(crate) mod common;

#[cfg(all(feature = "dashboard", feature = "test-util"))]
pub mod dashboard;
#[cfg(all(feature = "dashboard", not(feature = "test-util")))]
pub(crate) mod dashboard;

#[cfg(all(feature = "read", feature = "test-util"))]
pub mod pricing;
#[cfg(all(feature = "read", not(feature = "test-util")))]
pub(crate) mod pricing;

#[cfg(all(feature = "read", feature = "test-util"))]
pub mod query_service;
#[cfg(all(feature = "read", not(feature = "test-util")))]
pub(crate) mod query_service;

#[cfg(feature = "test-util")]
pub mod writer;
#[cfg(not(feature = "test-util"))]
pub(crate) mod writer;

#[cfg(all(test, feature = "duckdb-engine"))]
#[path = "tests/query_snapshot.rs"]
mod query_snapshot_tests;
