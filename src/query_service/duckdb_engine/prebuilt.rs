// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Registers the extensions a prebuilt static DuckDB ships as separate archives.
//! The bundled build registers the same set from C++; build.rs enables this module.

use std::ffi::c_void;

type Describe = unsafe extern "C" fn(*mut c_void) -> i32;

unsafe extern "C" {
    fn duckdb_register_static_extension(describe: Describe) -> i32;
    fn duckdb_extension_core_functions_describe(descriptor: *mut c_void) -> i32;
    fn duckdb_extension_parquet_describe(descriptor: *mut c_void) -> i32;
    fn duckdb_extension_json_describe(descriptor: *mut c_void) -> i32;
    fn duckdb_extension_icu_describe(descriptor: *mut c_void) -> i32;
    fn duckdb_extension_loadable_extensions_describe(descriptor: *mut c_void) -> i32;
    fn duckdb_extension_httplib_describe(descriptor: *mut c_void) -> i32;
}

// Before main, so no connection, test or engine can open DuckDB first.
#[ctor::ctor(unsafe)]
fn register() {
    for describe in [
        duckdb_extension_core_functions_describe as Describe,
        duckdb_extension_parquet_describe,
        duckdb_extension_json_describe,
        duckdb_extension_icu_describe,
        duckdb_extension_loadable_extensions_describe,
        duckdb_extension_httplib_describe,
    ] {
        // SAFETY: each describe function comes from the matching DuckDB archive.
        let status = unsafe { duckdb_register_static_extension(describe) };
        assert_eq!(
            status, 0,
            "registering a static DuckDB extension failed: {status}"
        );
    }
}
