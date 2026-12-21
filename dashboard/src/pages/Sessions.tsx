// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { listSessions, type SessionRow } from "../api";
import type { Column } from "../components/DataTable";
import type { FilterDef } from "../components/FilterChips";
import { ListView } from "../components/ListView";
import { formatService } from "../format";
import { useList, type Fetch } from "../useList";
import { groupColumns, useDrillDown } from "./groups";

const FILTERS: FilterDef[] = [
  { key: "q", label: "session contains", kind: "text" },
  { key: "user_id", label: "user", kind: "text" },
  { key: "service", label: "service", kind: "text" },
];
const QUERY_KEYS = ["from", "to", ...FILTERS.map((f) => f.key)];

const COLUMNS: Column<SessionRow>[] = groupColumns<SessionRow>(
  { key: "session", header: "Session", render: (r) => r.session_id },
  { key: "service", header: "Service", render: (r) => formatService(r.service, r.service_count) },
);

const fetchSessions: Fetch<SessionRow> = (q, cursor) => listSessions({ from: q.from, to: q.to, q: q.q, user_id: q.user_id, service: q.service, cursor });
const rowKey = (r: SessionRow) => r.session_id;

export function Sessions() {
  const l = useList(QUERY_KEYS, fetchSessions);
  const open = useDrillDown(l.list?.range, "session_id", rowKey);
  return <ListView title="Sessions" filters={FILTERS} columns={COLUMNS} rowKey={rowKey} onRowClick={open} {...l} />;
}
