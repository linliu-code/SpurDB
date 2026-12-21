// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import type { Node, ObservationRow, SessionRow, TraceDetail, TraceRow, UserRow } from "../api";

const BASE = Date.parse("2026-09-29T10:00:00Z");
export const at = (ms: number) => new Date(BASE + ms).toISOString();

export function node(id: string, startMs: number, endMs: number | null, over: Partial<Node> = {}): Node {
  return {
    span_id: id,
    parent_span_id: null,
    name: id,
    type: "SPAN",
    level: "DEFAULT",
    start: at(startMs),
    end: endMs === null ? null : at(endMs),
    model: null,
    usage_input: null,
    usage_output: null,
    usage_total: null,
    cost: null,
    cost_estimated: false,
    orphan: false,
    children: [],
    ...over,
  };
}

export function traceRow(id: string, over: Partial<TraceRow> = {}): TraceRow {
  return {
    trace_id: id,
    start_time: at(0),
    name: `trace ${id}`,
    user_id: "alice",
    session_id: "s-1",
    service: "claude-code",
    service_count: 1,
    tags: ["prod"],
    spans: 3,
    duration_ms: 1500,
    level: "DEFAULT",
    usage_total: 42,
    cost_total: 0.0123,
    cost_estimated: true,
    cost_partial: false,
    ...over,
  };
}

export function detail(id: string, spans: Node[], truncated = false): TraceDetail {
  return {
    trace: {
      trace_id: id,
      name: `trace ${id}`,
      start: at(0),
      duration_ms: 1500,
      spans: spans.length,
      user_id: "alice",
      session_id: "s-1",
      usage_total: 42,
      cost: null,
      cost_estimated: false,
      cost_partial: false,
    },
    spans,
    truncated,
  };
}

export function obsRow(trace: string, span: string, over: Partial<ObservationRow> = {}): ObservationRow {
  return {
    trace_id: trace,
    span_id: span,
    start_time: at(0),
    end_time: at(1000),
    type: "GENERATION",
    name: `obs ${span}`,
    model: "gpt-4o",
    level: "DEFAULT",
    latency_ms: 1000,
    usage_input: 10,
    usage_output: 5,
    usage_total: 15,
    cost_total: 0.002,
    cost_estimated: true,
    ...over,
  };
}

const group = { traces: 2, service: "claude-code", service_count: 1, first_seen: at(0), last_seen: at(60_000), duration_ms: 60_000, usage_total: 30, cost_total: null, cost_estimated: false, cost_partial: false };

export function sessionRow(id: string, over: Partial<SessionRow> = {}): SessionRow {
  return { session_id: id, ...group, ...over };
}

export function userRow(id: string, over: Partial<UserRow> = {}): UserRow {
  return { user_id: id, sessions: 1, ...group, ...over };
}
