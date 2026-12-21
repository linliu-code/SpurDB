// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { listTraces, type TraceRow } from "../api";
import type { Column } from "../components/DataTable";
import type { FilterDef } from "../components/FilterChips";
import { ListView } from "../components/ListView";
import { cx } from "../components/cx";
import { usePeek } from "../components/usePeek";
import { formatCost, formatDuration, formatNumber, formatService } from "../format";
import { formatLocal } from "../time";
import { useList, type Fetch } from "../useList";
import s from "./Pages.module.css";

const FILTERS: FilterDef[] = [
  { key: "name", label: "name contains", kind: "text" },
  { key: "user_id", label: "user", kind: "text" },
  { key: "session_id", label: "session", kind: "text" },
  { key: "service", label: "service", kind: "text" },
  { key: "tag", label: "tag", kind: "text" },
  { key: "has_error", label: "has error", kind: "flag" },
];
const QUERY_KEYS = ["from", "to", ...FILTERS.map((f) => f.key)];

const COLUMNS: Column<TraceRow>[] = [
  { key: "start", header: "Start", render: (r) => formatLocal(r.start_time) },
  { key: "name", header: "Name", render: (r) => r.name ?? "—" },
  { key: "service", header: "Service", render: (r) => formatService(r.service, r.service_count) },
  { key: "user", header: "User", render: (r) => r.user_id ?? "—" },
  { key: "session", header: "Session", render: (r) => r.session_id ?? "—" },
  { key: "duration", header: "Duration", align: "right", render: (r) => formatDuration(r.duration_ms) },
  { key: "spans", header: "Spans", align: "right", render: (r) => r.spans },
  {
    key: "tags",
    header: "Tags",
    render: (r) =>
      r.tags?.map((t) => (
        <span key={t} className={s.tag}>
          {t}
        </span>
      )),
  },
  { key: "level", header: "Level", render: (r) => <span className={cx(s.level, s[r.level])}>{r.level}</span> },
  { key: "usage", header: "Usage", align: "right", render: (r) => formatNumber(r.usage_total) },
  { key: "cost", header: "Cost", align: "right", render: (r) => formatCost(r.cost_total, r.cost_estimated, r.cost_partial) },
];

const fetchTraces: Fetch<TraceRow> = (q, cursor) =>
  listTraces({
    from: q.from,
    to: q.to,
    name: q.name,
    user_id: q.user_id,
    session_id: q.session_id,
    service: q.service,
    tag: q.tag,
    has_error: q.has_error === "true",
    cursor,
  });

const traceId = (r: TraceRow) => r.trace_id;
const startTime = (r: TraceRow) => r.start_time;

export function Traces() {
  const { params, list, error, loadMore, loadingMore, update } = useList(QUERY_KEYS, fetchTraces);
  const peek = params.get("peek");
  const { open, drawer, tableRef } = usePeek({
    rows: list?.rows,
    listRange: list?.range,
    peek,
    rowKey: traceId,
    traceOf: traceId,
    startOf: startTime,
    update,
  });
  return (
    <ListView
      title="Traces"
      filters={FILTERS}
      params={params}
      update={update}
      list={list}
      error={error}
      loadMore={loadMore}
      loadingMore={loadingMore}
      columns={COLUMNS}
      rowKey={traceId}
      onRowClick={open}
      selectedKey={peek}
      tableRef={tableRef}
    >
      {drawer}
    </ListView>
  );
}
