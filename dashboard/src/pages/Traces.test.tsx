// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { fireEvent, render, screen, within } from "@testing-library/react";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App } from "../App";
import { mockFetch, type Call } from "../test/fetch";
import { detail, node, traceRow } from "../test/fixtures";

afterEach(() => vi.unstubAllGlobals());

const RANGE = { from: "2026-09-01T00:00:00.000000Z", to: "2026-09-02T00:00:00.000000Z" };
const T1_START = "2026-09-01T23:59:00.000Z";

function Where() {
  const l = useLocation();
  return <output data-testid="where">{l.pathname + l.search}</output>;
}

function renderAt(path: string) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <App />
      <Routes>
        <Route path="*" element={<Where />} />
      </Routes>
    </MemoryRouter>,
  );
}

function api(over: (c: Call) => { status?: number; body?: unknown } | undefined = () => undefined) {
  return mockFetch((c) => {
    const o = over(c);
    if (o) return o;
    const p = c.url.pathname;
    if (p === "/api/traces") {
      return {
        body: {
          range: RANGE,
          rows: [
            traceRow("t1", { cost_total: null, cost_estimated: false, start_time: T1_START }),
            traceRow("t2", { start_time: "2026-09-01T11:00:00.000Z" }),
            traceRow("t3", { start_time: "2026-09-01T10:00:00.000Z" }),
          ],
          next_cursor: null,
        },
      };
    }
    const m = p.match(/^\/api\/traces\/(.+)$/);
    if (m) return { body: detail(m[1]!, [node(`${m[1]}-root`, 0, 1000)]) };
    if (p.startsWith("/api/spans/")) {
      return { body: { input: null, output: null, input_truncated: false, output_truncated: false, metadata: {}, attributes: {} } };
    }
    return undefined;
  });
}

const where = () => screen.getByTestId("where").textContent!;

describe("Traces", () => {
  it("renders rows, with a dash for unknown cost and est. for computed", async () => {
    api();
    renderAt("/traces");
    const row = (await screen.findByText("trace t1")).closest("tr")!;
    expect(within(row).getByText("—")).toBeInTheDocument();
    const row2 = screen.getByText("trace t2").closest("tr")!;
    expect(within(row2).getByText("$0.0123 est.")).toBeInTheDocument();
    expect(within(row2).getByText("alice")).toBeInTheDocument();
    expect(within(row2).getByText("prod")).toBeInTheDocument();
  });

  it("shows each trace's service, and how many others a mixed trace has", async () => {
    mockFetch((c) =>
      c.url.pathname === "/api/traces"
        ? {
            body: {
              range: RANGE,
              rows: [traceRow("ta"), traceRow("tm", { service: "web-app", service_count: 2 }), traceRow("tn", { service: null, service_count: 0, user_id: "u" })],
              next_cursor: null,
            },
          }
        : undefined,
    );
    renderAt("/traces");
    expect(within((await screen.findByText("trace ta")).closest("tr")!).getByText("claude-code")).toBeInTheDocument();
    expect(screen.getByRole("columnheader", { name: "Service" })).toBeInTheDocument();
    expect(within(screen.getByText("trace tm").closest("tr")!).getByText("web-app +1")).toBeInTheDocument();
    expect(within(screen.getByText("trace tn").closest("tr")!).getAllByText("—").length).toBeGreaterThan(0);
  });

  it("shows a partly priced trace's cost as a lower bound", async () => {
    mockFetch((c) =>
      c.url.pathname === "/api/traces"
        ? { body: { range: RANGE, rows: [traceRow("tp", { cost_total: 0.5, cost_estimated: true, cost_partial: true })], next_cursor: null } }
        : undefined,
    );
    renderAt("/traces");
    const row = (await screen.findByText("trace tp")).closest("tr")!;
    expect(within(row).getByText("≥ $0.500 est.")).toBeInTheDocument();
  });

  it("shows a partly priced trace's drawer cost as a lower bound", async () => {
    api((c) => {
      const d = c.url.pathname === "/api/traces/t2" ? detail("t2", [node("t2-root", 0, 1000)]) : undefined;
      if (!d) return undefined;
      Object.assign(d.trace, { cost: 0.5, cost_estimated: true, cost_partial: true });
      return { body: d };
    });
    renderAt("/traces?peek=t2");
    expect(await screen.findByText("≥ $0.500 est.")).toBeInTheDocument();
  });

  it("sends URL filters and shows the resolved range", async () => {
    const calls = api();
    renderAt("/traces?name=chat&has_error=true&user_id=alice&service=claude-code");
    await screen.findByText("trace t1");
    const q = calls.find((c) => c.url.pathname === "/api/traces")!.url.searchParams;
    expect(q.get("service")).toBe("claude-code");
    expect(q.get("name")).toBe("chat");
    expect(q.get("has_error")).toBe("true");
    expect(q.get("user_id")).toBe("alice");
    expect(screen.getByTestId("resolved-range").textContent).toContain(
      new Date(RANGE.from).toLocaleString(),
    );
  });

  it("?peek opens the drawer bounded by the trace's own start (R16)", async () => {
    const calls = api();
    renderAt("/traces?peek=t2");
    const drawer = await screen.findByRole("dialog");
    expect(await within(drawer).findByRole("treeitem", { name: /^t2-root/ })).toBeInTheDocument();
    const want = { from: "2026-09-01T10:55:00.000Z", to: "2026-09-02T11:00:00.000Z" };
    const d = calls.find((c) => c.url.pathname === "/api/traces/t2")!;
    expect(Object.fromEntries(d.url.searchParams)).toEqual(want);
    const s = calls.find((c) => c.url.pathname.startsWith("/api/spans/t2/"))!;
    expect(Object.fromEntries(s.url.searchParams)).toEqual(want);
  });

  it("a ?peek not among the loaded rows gets [list.from, min(now, list.to + 24h)] (R19)", async () => {
    const calls = api();
    renderAt("/traces?peek=elsewhere");
    await screen.findByRole("dialog", { name: "trace elsewhere" });
    const d = calls.find((c) => c.url.pathname === "/api/traces/elsewhere")!;
    expect(Object.fromEntries(d.url.searchParams)).toEqual({ from: RANGE.from, to: "2026-09-03T00:00:00.000Z" });
  });

  it("a child starting after the list's `to` still shows (R16)", async () => {
    const CHILD = Date.parse("2026-09-02T00:30:00.000Z");
    api(({ url }) => {
      if (url.pathname !== "/api/traces/t1") return undefined;
      const to = Date.parse(url.searchParams.get("to") ?? "");
      const kids = to >= CHILD ? [node("late-child", CHILD - Date.parse("2026-09-29T10:00:00Z"), null)] : [];
      return { body: detail("t1", [node("t1-root", 0, 1000, { children: kids })]) };
    });
    renderAt("/traces?peek=t1");
    const drawer = await screen.findByRole("dialog");
    expect(await within(drawer).findByRole("treeitem", { name: /^late-child/ })).toBeInTheDocument();
  });

  it("clicking a row sets peek; the drawer header steps rows; Escape closes", async () => {
    api();
    renderAt("/traces");
    fireEvent.click(await screen.findByText("trace t1"));
    expect(where()).toContain("peek=t1");
    await screen.findByRole("dialog");
    const header = () => screen.getByTestId("drawer-header");
    fireEvent.keyDown(header(), { key: "ArrowDown" });
    expect(where()).toContain("peek=t2");
    fireEvent.keyDown(header(), { key: "ArrowDown" });
    fireEvent.keyDown(header(), { key: "ArrowDown" });
    expect(where()).toContain("peek=t3");
    fireEvent.keyDown(header(), { key: "ArrowUp" });
    expect(where()).toContain("peek=t2");
    fireEvent.keyDown(header(), { key: "Escape" });
    expect(where()).not.toContain("peek");
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("arrows outside the table and header neither step nor block scrolling", async () => {
    api();
    renderAt("/traces?peek=t1");
    const drawer = await screen.findByRole("dialog");
    await within(drawer).findByRole("treeitem", { name: /^t1-root/ });
    expect(fireEvent.keyDown(document.body, { key: "ArrowDown" })).toBe(true);
    expect(fireEvent.keyDown(window, { key: "ArrowDown" })).toBe(true);
    // The tree's own arrows stay in the tree.
    fireEvent.keyDown(within(drawer).getByRole("treeitem", { name: /^t1-root/ }), { key: "ArrowDown" });
    expect(where()).toContain("peek=t1");
  });

  it("Enter on a focused row opens it; focus moves into the tree, is trapped, and returns on close", async () => {
    api();
    renderAt("/traces");
    const row = (await screen.findByText("trace t2")).closest("tr")!;
    expect(row).toHaveAttribute("tabindex", "0");
    row.focus();
    fireEvent.keyDown(row, { key: "Enter" });
    expect(where()).toContain("peek=t2");
    const drawer = await screen.findByRole("dialog");
    expect(drawer).toHaveAttribute("aria-modal", "true");
    const item = await within(drawer).findByRole("treeitem", { name: /^t2-root/ });
    await vi.waitFor(() => expect(document.activeElement).toBe(item));

    const close = within(drawer).getByRole("button", { name: "close" });
    // Tab from the last stop wraps to the first, and Shift+Tab from the first wraps to the last.
    item.focus();
    fireEvent.keyDown(item, { key: "Tab" });
    expect(document.activeElement).toBe(screen.getByTestId("drawer-header"));
    fireEvent.keyDown(document.activeElement!, { key: "Tab", shiftKey: true });
    expect(document.activeElement).toBe(item);
    expect(drawer.contains(close)).toBe(true);

    fireEvent.keyDown(item, { key: "Escape" });
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(document.activeElement).toBe(screen.getByText("trace t2").closest("tr"));
  });

  it("ArrowDown on a focused row moves focus to the next row", async () => {
    api();
    renderAt("/traces");
    const r1 = (await screen.findByText("trace t1")).closest("tr")!;
    r1.focus();
    expect(fireEvent.keyDown(r1, { key: "ArrowDown" })).toBe(false);
    expect(document.activeElement).toBe(screen.getByText("trace t2").closest("tr"));
  });

  it("stepping the drawer keeps the list's place: no refetch", async () => {
    const calls = api();
    renderAt("/traces?peek=t1");
    await screen.findByRole("dialog");
    fireEvent.keyDown(screen.getByTestId("drawer-header"), { key: "ArrowDown" });
    await screen.findByRole("dialog", { name: "trace t2" });
    expect(calls.filter((c) => c.url.pathname === "/api/traces")).toHaveLength(1);
  });

  it("a truncated tree says only the first 5,000 spans are shown", async () => {
    api(({ url }) =>
      url.pathname === "/api/traces/t1" ? { body: detail("t1", [node("r", 0, 1)], true) } : undefined,
    );
    renderAt("/traces?peek=t1");
    const drawer = await screen.findByRole("dialog");
    expect(await within(drawer).findByText(/first 5,000 spans/)).toBeInTheDocument();
  });

  it("loads the next page with the cursor unchanged and appends", async () => {
    let n = 0;
    const calls = api(({ url }) => {
      if (url.pathname !== "/api/traces") return undefined;
      n += 1;
      return n === 1
        ? { body: { range: RANGE, rows: [traceRow("p1")], next_cursor: "CUR+/=" } }
        : { body: { range: RANGE, rows: [traceRow("p2")], next_cursor: null } };
    });
    renderAt("/traces");
    await screen.findByText("trace p1");
    fireEvent.click(screen.getByRole("button", { name: "load more" }));
    await screen.findByText("trace p2");
    expect(screen.getByText("trace p1")).toBeInTheDocument();
    const second = calls.filter((c) => c.url.pathname === "/api/traces")[1]!;
    expect(second.url.searchParams.get("cursor")).toBe("CUR+/=");
    expect(screen.queryByRole("button", { name: "load more" })).toBeNull();
  });

  it("shows the server's error text", async () => {
    api(({ url }) =>
      url.pathname === "/api/traces" ? { status: 504, body: { error: "query timed out; narrow the time range" } } : undefined,
    );
    renderAt("/traces");
    expect(await screen.findByRole("alert")).toHaveTextContent("query timed out; narrow the time range");
  });
});
