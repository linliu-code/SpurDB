// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { fireEvent, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { mockFetch, type Call } from "../test/fetch";
import * as fx from "../test/experiments";
import { detail, node } from "../test/fixtures";
import { renderAt, where } from "../test/render";

afterEach(() => {
  vi.unstubAllGlobals();
  localStorage.clear();
});

const ACC = fx.baseSummary.groups[0]!.group_id;
const TONE = fx.baseSummary.groups[2]!.group_id;
const EXACT = fx.baseSummary.groups[1]!.group_id;

function api(over: (c: Call) => { status?: number; body?: unknown } | undefined = () => undefined) {
  return mockFetch((c) => {
    const o = over(c);
    if (o) return o;
    const p = c.url.pathname;
    const q = c.url.searchParams;
    if (p === "/api/v1/experiments/runs") return { body: fx.runs };
    if (p === "/api/v1/experiments/runs/baseline") return { body: fx.run };
    if (p === "/api/v1/experiments/runs/baseline/summary") return { body: fx.baseSummary };
    const res = p.match(/^\/api\/v1\/experiments\/runs\/(baseline|candidate)\/results$/);
    if (res) {
      const all = res[1] === "baseline" ? fx.baseResults : fx.candResults;
      const item = q.get("item_id");
      return { body: { rows: all.rows.filter((r) => !item || r.item_id === item), next_cursor: null } };
    }
    if (p === "/api/v1/scores") {
      return { body: { rows: fx.scores.rows.filter((s) => s.subject_id === q.get("subject_id")), next_cursor: null } };
    }
    if (p === "/api/v1/experiments/compare") {
      if (q.getAll("candidate").includes("other")) return { status: 422, body: fx.incompatible };
      return { body: q.get("direction") ? fx.compareHigher : fx.compare };
    }
    if (p === "/api/v1/experiments/compare/examples") {
      if (!q.get("candidate")) return { body: fx.baseExamples };
      if (q.get("status_change") === "succeeded_to_failed") return { body: fx.examplesS2F };
      if (q.get("regressed")) return { body: { rows: [fx.examples.rows[0]], next_cursor: null } };
      return { body: fx.examples };
    }
    const t = p.match(/^\/api\/traces\/(.+)$/);
    if (t) return { body: detail(t[1]!, [node(`${t[1]}-root`, 0, 1000)]) };
    return undefined;
  });
}

const calls = (cs: Call[], path: string) => cs.filter((c) => c.url.pathname === path);

describe("experiment list", () => {
  it("lists runs with their pinned version, status and execution counts", async () => {
    api();
    renderAt("/experiments");
    const row = (await screen.findByText("baseline")).closest("tr")!;
    expect(within(row).getByText("qa v1")).toBeInTheDocument();
    expect(within(row).getByText("COMPLETED")).toBeInTheDocument();
    expect(within(row).getByLabelText("succeeded")).toHaveTextContent("3");
    expect(within(row).getByLabelText("failed")).toHaveTextContent("1");
    expect(within(row).getByLabelText("skipped")).toHaveTextContent("1");
    expect(within(row).getByLabelText("missing")).toHaveTextContent("0");
  });

  it("sends its filters to the server and keeps them in the URL", async () => {
    const cs = api();
    renderAt("/experiments");
    await screen.findByText("baseline");
    fireEvent.change(screen.getByLabelText("dataset"), { target: { value: "qa" } });
    fireEvent.change(screen.getByLabelText("version"), { target: { value: "1" } });
    fireEvent.click(screen.getByRole("button", { name: "apply" }));
    await vi.waitFor(() => {
      const last = calls(cs, "/api/v1/experiments/runs").at(-1)!;
      expect(last.url.searchParams.get("dataset_id")).toBe("qa");
      expect(last.url.searchParams.get("dataset_version")).toBe("1");
    });
    expect(where()).toContain("dataset_id=qa");
  });

  it("pages with the server cursor", async () => {
    const cs = api((c) =>
      c.url.pathname === "/api/v1/experiments/runs" && !c.url.searchParams.get("cursor")
        ? { body: { rows: [fx.runs.rows[0]], next_cursor: "c1" } }
        : undefined,
    );
    renderAt("/experiments");
    await screen.findByText(fx.runs.rows[0]!.name);
    fireEvent.click(screen.getByRole("button", { name: "load more" }));
    await vi.waitFor(() =>
      expect(calls(cs, "/api/v1/experiments/runs").at(-1)!.url.searchParams.get("cursor")).toBe("c1"),
    );
  });

  it("opens a run, and compares the selected runs with the first as baseline", async () => {
    api();
    renderAt("/experiments");
    await screen.findByText("baseline");
    fireEvent.click(screen.getByLabelText("select baseline"));
    fireEvent.click(screen.getByLabelText("select candidate"));
    fireEvent.click(screen.getByRole("button", { name: "compare selected" }));
    expect(where()).toBe("/experiments/compare?baseline=baseline&candidate=candidate");
  });
});

describe("run detail", () => {
  it("shows coverage and labels every metric with its source, leaving missing values unavailable", async () => {
    api();
    renderAt("/experiments/baseline");
    const metrics = await screen.findByRole("table", { name: "latency and cost" });
    const app = within(metrics).getByText("application latency").closest("tr")!;
    expect(app).toHaveTextContent("1.80s");
    expect(app).toHaveTextContent("n=1");
    expect(app).toHaveTextContent("traces_latest: the result's span");
    const evalCost = within(metrics).getByText("evaluator cost").closest("tr")!;
    expect(evalCost).toHaveTextContent("unavailable");
    expect(evalCost).not.toHaveTextContent("$0");
  });

  it("aggregates each score group apart, with scored, missing and conflicting counts", async () => {
    api();
    renderAt("/experiments/baseline");
    const groups = await screen.findByRole("table", { name: "score groups" });
    const acc = within(groups).getByText("accuracy").closest("tr")!;
    expect(acc).toHaveTextContent("mean 0.700");
    expect(acc).toHaveTextContent("median 0.900");
    expect(within(acc).getByLabelText("scored")).toHaveTextContent("3");
    expect(within(acc).getByLabelText("missing")).toHaveTextContent("2");
    const exact = within(groups).getByText("exact").closest("tr")!;
    expect(exact).toHaveTextContent("true 50.0%");
    const tone = within(groups).getByText("tone").closest("tr")!;
    expect(within(tone).getByLabelText("conflicting")).toHaveTextContent("1");
    expect(tone).toHaveTextContent("HUMAN");
  });

  it("lists one row per example at its highest attempt, with earlier attempts on demand", async () => {
    api();
    renderAt("/experiments/baseline");
    const results = await screen.findByRole("table", { name: "results" });
    const q1 = within(results).getByText("q1").closest("tr")!;
    expect(q1).toHaveTextContent("attempt 2 of 2");
    expect(within(q1).getByText("SUCCEEDED")).toHaveAttribute("data-status", "SUCCEEDED");
    expect(within(results).getAllByText("q1")).toHaveLength(1);
    for (const s of ["FAILED", "SKIPPED"]) {
      expect(within(results).getByText(s)).toHaveAttribute("data-status", s);
    }
    fireEvent.click(within(q1).getByRole("button", { name: "show attempts" }));
    const earlier = await within(results).findByLabelText("attempt 1");
    expect(earlier).toHaveTextContent("FAILED");
  });

  it("drills into a result: item revision, output, attempts, every score, and its trace", async () => {
    const cs = api();
    renderAt("/experiments/baseline");
    const results = await screen.findByRole("table", { name: "results" });
    fireEvent.click(within(results).getByText("q1"));
    const drawer = await screen.findByRole("dialog", { name: "result q1" });
    expect(within(drawer).getByLabelText("input")).toHaveTextContent("capital of France");
    expect(within(drawer).getByLabelText("expected output")).toHaveTextContent("Paris");
    expect(within(drawer).getByLabelText("actual output")).toHaveTextContent("Paris");
    expect(within(drawer).getByText(/revision 1/)).toBeInTheDocument();
    const scores = await within(drawer).findByRole("list", { name: "scores" });
    expect(within(scores).getByText(/formal/)).toBeInTheDocument();
    expect(within(scores).getByText(/casual/)).toBeInTheDocument();
    expect(within(drawer).getByRole("list", { name: "attempts" })).toHaveTextContent("attempt 1 FAILED");
    fireEvent.click(within(drawer).getByRole("button", { name: "open trace" }));
    await vi.waitFor(() => expect(calls(cs, `/api/traces/${fx.baseResults.rows[0]!.trace_id}`)).toHaveLength(1));
    expect(where()).toContain(`trace=${fx.baseResults.rows[0]!.trace_id}`);
  });
});

describe("compare", () => {
  const url = "/experiments/compare?baseline=baseline&candidate=candidate";

  it("labels per-run aggregates and paired deltas apart, with the paired count", async () => {
    api();
    renderAt(url);
    const perRun = await screen.findByRole("table", { name: "per-run aggregates" });
    expect(within(perRun).getAllByText("accuracy")).not.toHaveLength(0);
    const paired = screen.getByRole("table", { name: "paired deltas" });
    const acc = within(paired).getByText("accuracy").closest("tr")!;
    expect(acc).toHaveTextContent("+0.250");
    expect(within(acc).getByLabelText("paired")).toHaveTextContent("2");
    expect(acc).not.toHaveTextContent("improved");
  });

  it("sends the chosen direction and policy, and labels improved and regressed only with a direction", async () => {
    const cs = api();
    renderAt(url);
    await screen.findByRole("table", { name: "paired deltas" });
    fireEvent.change(screen.getByLabelText("direction accuracy"), { target: { value: "higher" } });
    await vi.waitFor(() =>
      expect(calls(cs, "/api/v1/experiments/compare").at(-1)!.url.searchParams.get("direction")).toBe(`${ACC}:higher`),
    );
    const paired = await screen.findByRole("table", { name: "paired deltas" });
    await vi.waitFor(() => expect(within(paired).getByText("accuracy").closest("tr")!).toHaveTextContent("improved 1"));
    expect(where()).toContain("direction=");
    fireEvent.change(screen.getByLabelText("policy accuracy"), { target: { value: "mean" } });
    await vi.waitFor(() =>
      expect(calls(cs, "/api/v1/experiments/compare").at(-1)!.url.searchParams.get("multi")).toBe(`${ACC}:mean`),
    );
    expect(screen.getByLabelText("policy tone")).toBeDisabled();
    expect(TONE).toBeTruthy();
  });

  it("explains a version mismatch instead of comparing", async () => {
    api();
    renderAt("/experiments/compare?baseline=baseline&candidate=other");
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("same dataset version");
    expect(alert).toHaveTextContent("baseline: qa v1");
    expect(alert).toHaveTextContent("other: qa v2");
  });

  it("aligns examples by item, shows every status distinctly, and filters on the server", async () => {
    const cs = api();
    renderAt(url);
    const ex = await screen.findByRole("table", { name: "examples" });
    const q5 = within(ex).getByText("q5").closest("tr")!;
    expect(within(q5).getByText("MISSING")).toHaveAttribute("data-status", "MISSING");
    expect(within(within(ex).getByText("q4").closest("tr")!).getByText("RUNNING")).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText("status change"), { target: { value: "succeeded_to_failed" } });
    await vi.waitFor(() => expect(within(screen.getByRole("table", { name: "examples" })).queryByText("q5")).toBeNull());
    expect(within(screen.getByRole("table", { name: "examples" })).getByText("q2")).toBeInTheDocument();
    expect(calls(cs, "/api/v1/experiments/compare/examples").at(-1)!.url.searchParams.get("status_change")).toBe(
      "succeeded_to_failed",
    );
    fireEvent.change(screen.getByLabelText("status change"), { target: { value: "" } });
    fireEvent.change(screen.getByLabelText("regressed in"), { target: { value: ACC } });
    await vi.waitFor(() =>
      expect(calls(cs, "/api/v1/experiments/compare/examples").at(-1)!.url.searchParams.get("regressed")).toBe(ACC),
    );
  });

  it("filters examples by each run's status and by a numeric group's value range", async () => {
    const cs = api();
    renderAt(url);
    await screen.findByRole("table", { name: "examples" });
    const last = () => calls(cs, "/api/v1/experiments/compare/examples").at(-1)!.url.searchParams;
    fireEvent.change(screen.getByLabelText("baseline status"), { target: { value: "FAILED" } });
    fireEvent.change(screen.getByLabelText("candidate status"), { target: { value: "MISSING" } });
    await vi.waitFor(() => expect(last().get("candidate_status")).toBe("MISSING"));
    expect(last().get("baseline_status")).toBe("FAILED");
    expect(screen.getAllByRole("option", { name: "MISSING (no result)" })).toHaveLength(2);

    const exact = screen.getByLabelText("value range group");
    expect(within(exact).queryByRole("option", { name: new RegExp(fx.baseSummary.groups[1]!.name) })).toBeNull();
    fireEvent.change(exact, { target: { value: ACC } });
    fireEvent.change(screen.getByLabelText("value range min"), { target: { value: "0.5" } });
    fireEvent.change(screen.getByLabelText("value range max"), { target: { value: "0.9" } });
    expect(last().get("candidate_min")).toBeNull();
    const maxInput = screen.getByLabelText("value range max");
    fireEvent.blur(screen.getByLabelText("value range min"));
    await vi.waitFor(() => expect(last().get("candidate_max")).toBe(`${ACC}:0.9`));
    expect(screen.getByLabelText("value range max"), "applying a bound keeps the inputs, and focus").toBe(maxInput);
    expect(last().get("candidate_min")).toBe(`${ACC}:0.5`);
    fireEvent.change(screen.getByLabelText("value range run"), { target: { value: "baseline" } });
    await vi.waitFor(() => expect(last().get("baseline_min")).toBe(`${ACC}:0.5`));
    expect(last().get("candidate_min")).toBeNull();
    expect(last().get("baseline_max")).toBe(`${ACC}:0.9`);
  });

  it("drills down from a regressed example to the candidate's result", async () => {
    api();
    renderAt(url);
    const ex = await screen.findByRole("table", { name: "examples" });
    fireEvent.click(within(within(ex).getByText("q1").closest("tr")!).getByRole("button", { name: "candidate result" }));
    const drawer = await screen.findByRole("dialog", { name: "result q1" });
    expect(within(drawer).getByText("close but verbose")).toBeInTheDocument();
  });
});

describe("review fixes", () => {
  const url = "/experiments/compare?baseline=baseline&candidate=candidate";
  const paged = (c: Call) =>
    c.url.pathname === "/api/v1/experiments/compare/examples" && !c.url.searchParams.get("cursor") && !c.url.searchParams.get("status_change")
      ? { body: { ...fx.examples, next_cursor: "page2" } }
      : c.url.searchParams.get("cursor")
        ? { body: { rows: [{ ...fx.examples.rows[0]!, item_id: "zz-stale" }], next_cursor: null } }
        : undefined;
  function gateCursor() {
    let open!: () => void;
    const gate = new Promise<void>((r) => (open = r));
    const inner = globalThis.fetch;
    vi.stubGlobal("fetch", async (i: RequestInfo | URL, init?: RequestInit) => {
      if (String(i).includes("cursor=")) await gate;
      return inner(i, init);
    });
    return open;
  }

  it("lets a boolean group choose which value is better, defaulting to true", async () => {
    const cs = api();
    renderAt(url);
    await screen.findByRole("table", { name: "paired deltas" });
    const pick = screen.getByLabelText("direction exact") as HTMLSelectElement;
    expect(pick.selectedOptions[0]!.textContent).toBe("true is better");
    fireEvent.change(pick, { target: { value: "lower" } });
    await vi.waitFor(() =>
      expect(calls(cs, "/api/v1/experiments/compare").at(-1)!.url.searchParams.get("direction")).toBe(`${EXACT}:lower`),
    );
  });

  it("drops a load-more page that arrives after the filter changed", async () => {
    api(paged);
    const open = gateCursor();
    renderAt(url);
    await screen.findByRole("table", { name: "examples" });
    fireEvent.click(screen.getByRole("button", { name: "load more" }));
    fireEvent.change(screen.getByLabelText("status change"), { target: { value: "succeeded_to_failed" } });
    await vi.waitFor(() => expect(within(screen.getByRole("table", { name: "examples" })).queryByText("q5")).toBeNull());
    open();
    await new Promise((r) => setTimeout(r, 20));
    expect(within(screen.getByRole("table", { name: "examples" })).queryByText("zz-stale")).toBeNull();
  });

  it("shows a failed load-more page as an error", async () => {
    api((c) => (c.url.searchParams.get("cursor") ? { status: 500, body: { error: "boom" } } : paged(c)));
    renderAt(url);
    await screen.findByRole("table", { name: "examples" });
    fireEvent.click(screen.getByRole("button", { name: "load more" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("boom");
  });

  it("sends example filters only with one candidate", async () => {
    const cs = api();
    renderAt("/experiments/compare?baseline=baseline&candidate=candidate&candidate=c2&status_change=succeeded_to_failed");
    await screen.findByRole("table", { name: "examples" });
    expect(calls(cs, "/api/v1/experiments/compare/examples").at(-1)!.url.searchParams.get("status_change")).toBeNull();
  });
});
