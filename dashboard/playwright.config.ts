// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { defineConfig } from "@playwright/test";

const addr = process.env.SPURDB_E2E_ADDR ?? "127.0.0.1:4173";
const expAddr = process.env.SPURDB_E2E_EXP_ADDR ?? "127.0.0.1:4174";

export default defineConfig({
  testDir: "e2e",
  timeout: 60_000,
  retries: 0,
  reporter: "list",
  use: { baseURL: `http://${addr}`, trace: "retain-on-failure" },
  projects: [{ name: "chromium", use: { browserName: "chromium" } }],
  webServer: [{
    // tests/dashboard.rs: both servers over the explorer fixture; CI compiles it first, so this only links and runs.
    command: "cargo test --no-default-features --features dashboard,duckdb-engine --test dashboard -- --ignored --exact serve_for_e2e --nocapture",
    cwd: "..",
    url: `http://${addr}/traces`,
    timeout: Number(process.env.SPURDB_E2E_BOOT_MS ?? 900_000),
    reuseExistingServer: !process.env.CI,
    env: { SPURDB_E2E_ADDR: addr },
    stdout: "pipe",
  }, {
    // e2e/experiments.spec.ts: spurdb start-server, seeded through the writer's eval and OTLP APIs.
    command: "bash e2e/experiments-stack.sh",
    // The default SIGKILL skips the script's trap, which removes its storage.
    gracefulShutdown: { signal: "SIGTERM", timeout: 10_000 },
    wait: { stdout: /spurdb-experiments e2e: .* seeded/ },
    timeout: Number(process.env.SPURDB_E2E_BOOT_MS ?? 900_000),
    reuseExistingServer: false,
    env: { SPURDB_E2E_EXP_ADDR: expAddr },
    stdout: "pipe",
  }],
});
