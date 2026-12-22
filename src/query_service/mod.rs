// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! SQL read path. See docs/configurations.md#query-service.

#[cfg(feature = "duckdb-engine")]
pub mod duckdb_engine;
pub mod engine;
pub mod execution_limits;
pub mod flight_sql_service;
pub mod metrics;
pub mod sql_policy;
mod views;

pub use engine::{BatchStream, QueryEngine, QueryResult, ReadError};
