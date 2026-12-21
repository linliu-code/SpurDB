// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

// The only fetch layer. Shapes mirror src/dashboard/{api,tree}.rs.

export interface Range {
  from: string;
  to: string;
}

export interface Page<T> {
  range: Range;
  rows: T[];
  next_cursor: string | null;
}

export type Level = "DEBUG" | "DEFAULT" | "WARNING" | "ERROR";

export interface TraceRow {
  trace_id: string;
  start_time: string;
  name: string | null;
  user_id: string | null;
  session_id: string | null;
  service: string | null;
  service_count: number;
  tags: string[] | null;
  spans: number;
  duration_ms: number | null;
  level: Level;
  usage_total: number | null;
  cost_total: number | null;
  cost_estimated: boolean;
  cost_partial: boolean;
}

export interface TraceHeader {
  trace_id: string;
  name: string | null;
  start: string;
  duration_ms: number | null;
  spans: number;
  user_id: string | null;
  session_id: string | null;
  usage_total: number | null;
  cost: number | null;
  cost_estimated: boolean;
  cost_partial: boolean;
}

export interface Node {
  span_id: string;
  parent_span_id: string | null;
  name: string;
  type: string | null;
  level: string | null;
  start: string;
  end: string | null;
  model: string | null;
  usage_input: number | null;
  usage_output: number | null;
  usage_total: number | null;
  cost: number | null;
  cost_estimated: boolean;
  orphan: boolean;
  children: Node[];
}

export interface TraceDetail {
  trace: TraceHeader;
  spans: Node[];
  truncated: boolean;
}

/** An OTLP span event; attribute values keep their JSON types. */
export interface SpanEvent {
  time: string;
  name: string;
  attributes: Record<string, unknown>;
  dropped_attributes_count?: number;
}

/**
 * `attributes` holds the non-null descriptive columns, plus `<col>_truncated: true` flags.
 * `span_attributes`, `resource_attributes`, `scope_attributes` and `events` expose the stored OTLP fields.
 */
export interface SpanPayload {
  input: string | null;
  output: string | null;
  input_truncated: boolean;
  output_truncated: boolean;
  metadata: Record<string, string | null>;
  attributes: Record<string, unknown>;
  span_attributes?: Record<string, string | null>;
  resource_attributes?: Record<string, string | null>;
  scope_attributes?: Record<string, string | null>;
  events?: SpanEvent[];
}

export interface TraceQuery {
  from?: string;
  to?: string;
  name?: string;
  user_id?: string;
  session_id?: string;
  service?: string;
  tag?: string;
  has_error?: boolean;
  cursor?: string;
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

async function request(path: string): Promise<Response> {
  const r = await fetch(path);
  if (r.ok) return r;
  let message = `HTTP ${r.status}`;
  try {
    const body: unknown = await r.json();
    if (body && typeof body === "object" && typeof (body as { error?: unknown }).error === "string") {
      message = (body as { error: string }).error;
    }
  } catch {
    // Not JSON: keep the status text.
  }
  throw new ApiError(r.status, message);
}

async function getJson<T>(path: string, params: Record<string, string | boolean | undefined> = {}): Promise<T> {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== "" && v !== false) q.set(k, String(v));
  }
  const s = q.toString();
  return (await request(s ? `${path}?${s}` : path)).json() as Promise<T>;
}

export async function listTraces(q: TraceQuery): Promise<Page<TraceRow>> {
  return getJson("/api/traces", { ...q });
}

/** Without a range the server searches only the last 31 days. */
export async function getTrace(id: string, range: Range): Promise<TraceDetail> {
  return getJson(`/api/traces/${encodeURIComponent(id)}`, { ...range });
}

export async function getSpan(traceId: string, spanId: string, range: Range): Promise<SpanPayload> {
  return getJson(`/api/spans/${encodeURIComponent(traceId)}/${encodeURIComponent(spanId)}`, { ...range });
}

export interface ObservationRow {
  trace_id: string;
  span_id: string;
  start_time: string;
  end_time: string | null;
  type: string | null;
  name: string | null;
  model: string | null;
  level: string | null;
  latency_ms: number | null;
  usage_input: number | null;
  usage_output: number | null;
  usage_total: number | null;
  cost_total: number | null;
  cost_estimated: boolean;
}

export interface ObservationQuery {
  from?: string;
  to?: string;
  type?: string;
  name?: string;
  model?: string;
  level?: string;
  cursor?: string;
}

interface GroupRow {
  traces: number;
  service: string | null;
  service_count: number;
  first_seen: string;
  last_seen: string;
  duration_ms: number | null;
  usage_total: number | null;
  cost_total: number | null;
  cost_estimated: boolean;
  cost_partial: boolean;
}

export interface SessionRow extends GroupRow {
  session_id: string;
}

export interface UserRow extends GroupRow {
  user_id: string;
  sessions: number;
}

/** `q` is "session contains" on Sessions and "user contains" on Users. */
export interface GroupQuery {
  from?: string;
  to?: string;
  q?: string;
  user_id?: string;
  service?: string;
  cursor?: string;
}

/** Each dashboard item is independent: a failed query shows only its own error. */
export type Item<T> = { data: T; error?: undefined } | { error: string; data?: undefined };

export interface Cost {
  cost_total: number | null;
  cost_estimated: boolean;
  cost_partial: boolean;
}

export interface Dashboard {
  range: Range;
  tiles: {
    traces: Item<number>;
    observations: Item<number>;
    p95_trace_duration_ms: Item<number | null>;
    trace_error_pct: Item<number>;
    cost: Item<Cost>;
  };
  charts: {
    traces_per_hour: Item<{ hour: string; traces: number }[]>;
    top_names: Item<{ name: string | null; n: number; p50_ms: number | null }[]>;
    latency_by_model: Item<{ model: string | null; n: number; p50_ms: number | null; p95_ms: number | null; p99_ms: number | null }[]>;
    errors_per_hour: Item<{ hour: string; errors: number; warnings: number }[]>;
    cost_by_model: Item<({ model: string } & Cost)[]>;
  };
}

export async function listObservations(q: ObservationQuery): Promise<Page<ObservationRow>> {
  return getJson("/api/observations", { ...q });
}

export async function listSessions(q: GroupQuery): Promise<Page<SessionRow>> {
  return getJson("/api/sessions", { ...q });
}

export async function listUsers(q: GroupQuery): Promise<Page<UserRow>> {
  return getJson("/api/users", { ...q });
}

export async function getDashboard(r: Partial<Range>): Promise<Dashboard> {
  return getJson("/api/dashboard", { ...r });
}
