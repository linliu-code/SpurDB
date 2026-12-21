// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { fireEvent, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { mockFetch, type Call } from "../test/fetch";
import { sessionRow, traceRow, userRow } from "../test/fixtures";
import { renderAt, where } from "../test/render";

afterEach(() => vi.unstubAllGlobals());

const RANGE = { from: "2026-09-01T00:00:00.000000Z", to: "2026-09-02T00:00:00.000000Z" };

function api(over: (c: Call) => { status?: number; body?: unknown } | undefined = () => undefined) {
  return mockFetch((c) => {
    const o = over(c);
    if (o) return o;
    const page = (rows: unknown[]) => ({ body: { range: RANGE, rows, next_cursor: null } });
    switch (c.url.pathname) {
      case "/api/sessions":
        return page([sessionRow("sess-a", { cost_total: 0.5, cost_estimated: true }), sessionRow("sess-b")]);
      case "/api/users":
        return page([userRow("alice", { sessions: 3 }), userRow("bob")]);
      case "/api/traces":
        return page([traceRow("t1")]);
    }
    return undefined;
  });
}

const params = (calls: Call[], path: string) => Object.fromEntries(calls.find((c) => c.url.pathname === path)!.url.searchParams);

describe("Sessions", () => {
  it("sends session-contains and user from the URL", async () => {
    const calls = api();
    renderAt("/sessions?q=sess&user_id=alice");
    await screen.findByText("sess-a");
    expect(params(calls, "/api/sessions")).toEqual({ q: "sess", user_id: "alice" });
  });

  it("sends service from the URL and shows each session's service", async () => {
    const calls = api((c) =>
      c.url.pathname === "/api/sessions"
        ? { body: { range: RANGE, rows: [sessionRow("sess-m", { service: "web-app", service_count: 2 })], next_cursor: null } }
        : undefined,
    );
    renderAt("/sessions?service=web-app");
    const row = (await screen.findByText("sess-m")).closest("tr")!;
    expect(within(row).getByText("web-app +1")).toBeInTheDocument();
    expect(screen.getByRole("columnheader", { name: "Service" })).toBeInTheDocument();
    expect(params(calls, "/api/sessions")).toEqual({ service: "web-app" });
  });

  it("the filter form adds session contains", async () => {
    api();
    renderAt("/sessions");
    await screen.findByText("sess-a");
    fireEvent.change(screen.getByLabelText("value"), { target: { value: "abc" } });
    fireEvent.submit(screen.getByRole("form", { name: "add filter" }));
    expect(where()).toBe("/sessions?q=abc");
  });

  it("a row opens Traces filtered to it, over the same range", async () => {
    const calls = api();
    renderAt("/sessions");
    const row = (await screen.findByText("sess-a")).closest("tr")!;
    expect(within(row).getByText("$0.500 est.")).toBeInTheDocument();
    expect(within(screen.getByText("sess-b").closest("tr")!).getByText("—")).toBeInTheDocument();
    row.focus();
    fireEvent.keyDown(row, { key: "Enter" });
    await screen.findByText("trace t1");
    expect(where()).toBe(`/traces?session_id=sess-a&from=${encodeURIComponent(RANGE.from)}&to=${encodeURIComponent(RANGE.to)}`);
    expect(params(calls, "/api/traces")).toEqual({ session_id: "sess-a", ...RANGE });
  });

  it("a partly priced session shows a lower bound", async () => {
    api((c) =>
      c.url.pathname === "/api/sessions"
        ? { body: { range: RANGE, rows: [sessionRow("sess-p", { cost_total: 0.5, cost_estimated: true, cost_partial: true })], next_cursor: null } }
        : undefined,
    );
    renderAt("/sessions");
    const row = (await screen.findByText("sess-p")).closest("tr")!;
    expect(within(row).getByText("≥ $0.500 est.")).toBeInTheDocument();
  });

  it("shows the server's error text", async () => {
    api(({ url }) => (url.pathname === "/api/sessions" ? { status: 504, body: { error: "query timed out; narrow the time range" } } : undefined));
    renderAt("/sessions");
    expect(await screen.findByRole("alert")).toHaveTextContent("query timed out; narrow the time range");
  });
});

describe("Users", () => {
  it("sends user-contains from the URL and shows session counts", async () => {
    const calls = api();
    renderAt("/users?q=ali");
    const row = (await screen.findByText("alice")).closest("tr")!;
    expect(within(row).getByText("3")).toBeInTheDocument();
    expect(params(calls, "/api/users")).toEqual({ q: "ali" });
  });

  it("a row opens Traces filtered to that user", async () => {
    api();
    renderAt("/users");
    fireEvent.click(await screen.findByText("bob"));
    await screen.findByText("trace t1");
    expect(where()).toContain("/traces?user_id=bob&from=");
  });

  it("shows the server's error text", async () => {
    api(({ url }) => (url.pathname === "/api/users" ? { status: 503, body: { error: "the read server is busy; retry shortly" } } : undefined));
    renderAt("/users");
    expect(await screen.findByRole("alert")).toHaveTextContent("the read server is busy; retry shortly");
  });
});
