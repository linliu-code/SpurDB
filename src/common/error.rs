// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    /// A data or schema problem; retrying will not help.
    #[error("encode failed: {0}")]
    Encode(String),
    #[error("flush failed: {0}")]
    Flush(String),
    #[error("storage: {0}")]
    Storage(String),
    #[error("overloaded: {buffered} bytes buffered, limit {limit}")]
    Overloaded { buffered: usize, limit: usize },
    #[error("refusing writes: {failures} consecutive Iceberg commits failed; retry after {retry_after_secs}s")]
    Unpublished {
        failures: u32,
        retry_after_secs: u64,
    },
}
