// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { expect, test, type Locator, type Page } from "@playwright/test";

// e2e/experiments-stack.sh: start-server seeded by e2e/seed-experiments.sh.
test.use({ baseURL: `http://${process.env.SPURDB_E2E_EXP_ADDR ?? "127.0.0.1:4174"}` });

const row = (table: Locator, text: string) => table.locator("tr", { has: table.page().getByText(text, { exact: true }) });

function apiErrors(page: Page) {
  const failed: string[] = [];
  page.on("response", (r) => {
    if (r.url().includes("/api/") && r.status() >= 400) failed.push(`${r.status()} ${r.url()}`);
  });
  return failed;
}

test("browse runs, open one, and drill into a retried result and its trace", async ({ page }) => {
  const failed = apiErrors(page);
  await page.goto("/experiments");
  const list = page.getByRole("table").first();
  await expect(row(list, "baseline")).toContainText("COMPLETED");
  await expect(row(list, "candidate")).toContainText("RUNNING");
  await expect(row(list, "other")).toContainText("qa v2");

  await list.getByRole("cell", { name: "baseline", exact: true }).click();
  await expect(page).toHaveURL(/\/experiments\/baseline$/);
  const groups = page.getByRole("table", { name: "score groups" });
  await expect(row(groups, "accuracy")).toContainText("mean 0.700");
  await expect(row(groups, "accuracy")).toContainText("median 0.900");
  await expect(row(groups, "tone").getByLabel("conflicting")).toHaveText("1");

  const results = page.getByRole("table", { name: "results" });
  for (const s of ["SUCCEEDED", "FAILED", "SKIPPED"]) {
    await expect(results.locator(`[data-status="${s}"]`).first()).toBeVisible();
  }
  const q1 = row(results, "q1");
  await expect(q1).toContainText("attempt 2 of 2");
  await q1.getByRole("button", { name: "show attempts" }).click();
  await expect(results.getByLabel("attempt 1")).toContainText("FAILED");

  await results.getByText("q1", { exact: true }).click();
  const drawer = page.getByRole("dialog", { name: "result q1" });
  await expect(drawer.getByLabel("expected output")).toContainText("Paris");
  await expect(drawer.getByRole("list", { name: "attempts" })).toContainText("attempt 1 FAILED");
  const scores = drawer.getByRole("list", { name: "scores" });
  await expect(scores).toContainText("formal");
  await expect(scores).toContainText("casual");
  await drawer.getByRole("button", { name: "open trace" }).click();
  await expect(page.getByRole("treeitem", { name: /llm/ })).toBeVisible();
  expect(failed).toEqual([]);
});

test("compare two runs, show every status, and drill from a regression to its example", async ({ page }) => {
  const failed = apiErrors(page);
  await page.goto("/experiments");
  await page.getByLabel("select baseline").check();
  await page.getByLabel("select candidate").check();
  await page.getByRole("button", { name: "compare selected" }).click();
  await expect(page).toHaveURL(/baseline=baseline&candidate=candidate/);

  const paired = page.getByRole("table", { name: "paired deltas" });
  await expect(row(paired, "accuracy").getByLabel("paired")).toHaveText("2");
  await expect(page.getByRole("table", { name: "per-run aggregates" })).toBeVisible();

  const examples = page.getByRole("table", { name: "examples" });
  await expect(row(examples, "q5").locator('[data-status="MISSING"]')).toBeVisible();
  await expect(row(examples, "q4").locator('[data-status="RUNNING"]')).toBeVisible();
  await expect(row(examples, "q2").locator('[data-status="FAILED"]')).toBeVisible();

  await page.getByLabel("direction accuracy").selectOption("higher");
  await expect(row(paired, "accuracy")).toContainText("regressed 1");
  const acc = await page.getByLabel("regressed in").locator("option", { hasText: "accuracy" }).getAttribute("value");
  await page.getByLabel("regressed in").selectOption(acc!);
  await expect(examples.locator("tbody tr")).toHaveCount(1);
  await row(examples, "q1").getByRole("button", { name: "candidate result" }).click();
  const drawer = page.getByRole("dialog", { name: "result q1" });
  await expect(drawer.getByText("close but verbose")).toBeVisible();
  await drawer.getByRole("button", { name: "open trace" }).click();
  await expect(page.getByRole("treeitem", { name: /task/ }).first()).toBeVisible();
  expect(failed).toEqual([]);
});

test("explains a dataset version mismatch instead of comparing", async ({ page }) => {
  await page.goto("/experiments/compare?baseline=baseline&candidate=other");
  const alert = page.getByRole("alert");
  await expect(alert).toContainText("same dataset version");
  await expect(alert).toContainText("other: qa v2");
});
