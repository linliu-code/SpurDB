// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Peak heap of expiry cleanup as the snapshot count grows. Its own binary so the
//! counting allocator sees no other test. Without `jemalloc`, which owns the global allocator.

#![cfg(not(feature = "jemalloc"))]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use spurdb::common::catalog::{ensure_namespace, memory_catalog};
use spurdb::writer::convert::convert;
use spurdb::writer::otlp::Span;
use support::{flush_and_publish, TestIcebergWriter};

mod support;

struct Peak;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Peak {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            let now = LIVE.fetch_add(l.size(), Ordering::Relaxed) + l.size();
            PEAK.fetch_max(now, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Peak = Peak;

const NS: &str = "spurdb";
const TABLE: &str = "traces";

/// Heap growth above the starting level while expiry keeps all but one of `n` snapshots.
async fn cleanup_peak(n: usize) -> usize {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("iceberg-cleanup-mem-{n}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("temp dir");
    let catalog = memory_catalog(&format!("file://{}", dir.display()))
        .await
        .expect("catalog");
    ensure_namespace(catalog.as_ref(), NS).await.expect("ns");
    let mut sink = TestIcebergWriter::new(
        Arc::clone(&catalog),
        NS,
        TABLE,
        spurdb::common::schema::SchemaVersion::V1,
        std::time::Duration::ZERO,
    )
    .await
    .expect("sink");
    for i in 0..n {
        let span = Span {
            trace_id: "t1".into(),
            span_id: format!("s{i}"),
            name: "call".into(),
            start_time_unix_nano: 1_770_757_802_596_000_000,
            end_time_unix_nano: 1_770_757_803_596_000_000,
            ..Default::default()
        };
        sink.append(&[convert(&span, 1_000).record])
            .expect("append");
        flush_and_publish(&mut sink).await.expect("flush");
    }
    drop(sink);
    let ident = iceberg::TableIdent::new(iceberg::NamespaceIdent::new(NS.into()), TABLE.into());

    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    let expired = spurdb::writer::iceberg::expire::expire_once_retaining(
        catalog.as_ref(),
        &ident,
        std::time::Duration::ZERO,
        n - 1,
    )
    .await
    .expect("expire");
    assert_eq!(expired, 1);
    let peak = PEAK.load(Ordering::Relaxed).saturating_sub(base);
    let _ = std::fs::remove_dir_all(&dir);
    peak
}

// With fast_append, snapshot i's list names i manifests, so holding every kept list
// at once grows with n^2 (9x for 3x the snapshots); folding them one at a time grows ~n.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cleanup_memory_grows_linearly_with_kept_snapshots() {
    let small = cleanup_peak(60).await;
    let large = cleanup_peak(180).await;
    let ratio = large as f64 / small as f64;
    eprintln!("cleanup peak: n=60 {small} B, n=180 {large} B, ratio {ratio:.2}");
    assert!(
        ratio < 3.0,
        "peak grew {ratio:.2}x for 3x the snapshots ({small} -> {large} bytes)"
    );
}
