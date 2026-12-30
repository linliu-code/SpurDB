// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useEffect, useRef, useState } from "react";
import type { Counts, Group, Metric, ResultStatus, Score } from "../api";
import { formatCost, formatDuration } from "../format";
import s from "./Experiments.module.css";

/** Fetches on every change of `key`; a stale response never overwrites a newer one. */
export function useLoad<T>(key: string, load: () => Promise<T>) {
  const [state, setState] = useState<{ data: T | null; error: string | null; body?: unknown }>({ data: null, error: null });
  const generation = useRef(0);
  useEffect(() => {
    const g = ++generation.current;
    setState((st) => ({ data: st.data, error: null }));
    load().then(
      (data) => g === generation.current && setState({ data, error: null }),
      (e: Error & { body?: unknown }) => g === generation.current && setState({ data: null, error: e.message, body: e.body }),
    );
    // `key` names everything `load` reads.
  }, [key]);
  return state;
}

/** Pages after the first, kept only while `key` (everything the pages read) is unchanged. */
export function useMore<R>(key: string) {
  const [state, setState] = useState<{ key: string; rows: R[]; next: string | null } | null>(null);
  const [error, setError] = useState<{ key: string; message: string } | null>(null);
  const live = useRef(key);
  live.current = key;
  const busy = useRef(false);
  const extra = state?.key === key ? state : null;
  const more = async (load: () => Promise<{ rows: R[]; next_cursor: string | null }>) => {
    if (busy.current) return;
    busy.current = true;
    const k = key;
    try {
      const p = await load();
      if (live.current !== k) return;
      setError(null);
      setState((st) => ({ key: k, rows: [...(st?.key === k ? st.rows : []), ...p.rows], next: p.next_cursor }));
    } catch (e) {
      if (live.current === k) setError({ key: k, message: (e as Error).message });
    } finally {
      busy.current = false;
    }
  };
  return { extra, error: error?.key === key ? error.message : null, more };
}

export function StatusBadge({ status }: { status: ResultStatus | string }) {
  return (
    <span className={`${s.badge} ${s[status] ?? ""}`} data-status={status}>
      {status}
    </span>
  );
}

const COUNTS: (keyof Counts)[] = ["members", "succeeded", "failed", "skipped", "running", "missing"];

export function CountCells({ counts }: { counts?: Counts }) {
  return (
    <>
      {COUNTS.map((k) => (
        <td key={k} aria-label={k} className={s.num}>
          {counts ? counts[k] : "—"}
        </td>
      ))}
    </>
  );
}
export const COUNT_HEADERS = COUNTS;

export const num = (v: number | null | undefined) => (v === null || v === undefined ? "—" : v.toFixed(3));
const pct = (v: number) => `${(v * 100).toFixed(1)}%`;

export function evaluator(g: { evaluator_name: string | null; evaluator_version: string | null }) {
  if (!g.evaluator_name) return "—";
  return g.evaluator_version ? `${g.evaluator_name} v${g.evaluator_version}` : g.evaluator_name;
}

/** The aggregate of one group in one run; empty when nothing was scored. */
export function groupValue(g: Group): string {
  if (g.value_type === "NUMERIC") return g.scored ? `mean ${num(g.mean)} · median ${num(g.median)}` : "—";
  if (g.value_type === "BOOLEAN") return g.scored && g.true_rate != null ? `true ${pct(g.true_rate)}` : "—";
  const labels = g.labels ?? [];
  return labels.length ? labels.map((l) => `${l.label} ${l.count} (${pct(l.proportion)})`).join(", ") : "—";
}

export function scoreValue(sc: Score): string {
  if (sc.value_type === "NUMERIC") return String(sc.numeric_value);
  if (sc.value_type === "BOOLEAN") return String(sc.boolean_value);
  return sc.categorical_value ?? "—";
}

const METRIC_ORDER = ["task_duration", "application_latency", "evaluator_duration", "application_cost", "evaluator_cost"];

function metricValue(name: string, m: Metric): string {
  if (m.n === 0) return "unavailable";
  if (name.endsWith("_cost")) return m.total == null ? "unavailable" : formatCost(m.total, !!m.estimated, !!m.partial);
  if (m.mean == null) return "unavailable";
  return `mean ${formatDuration(m.mean)} · median ${formatDuration(m.median ?? null)}`;
}

export function MetricsTable({ metrics, label = "latency and cost" }: { metrics: Record<string, Metric>; label?: string }) {
  return (
    <table className={s.table} aria-label={label}>
      <thead>
        <tr>
          <th>Metric</th>
          <th>Value</th>
          <th>Coverage</th>
          <th>Source</th>
        </tr>
      </thead>
      <tbody>
        {METRIC_ORDER.filter((k) => metrics[k]).map((k) => (
          <tr key={k}>
            <td>{k.replace("_", " ")}</td>
            <td>{metricValue(k, metrics[k]!)}</td>
            <td>n={metrics[k]!.n}</td>
            <td className={s.muted}>{metrics[k]!.source}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export function GroupsTable({ groups }: { groups: Group[] }) {
  if (!groups.length) return <div className={s.muted}>No scores on the selected attempts.</div>;
  return (
    <table className={s.table} aria-label="score groups">
      <thead>
        <tr>
          <th>Score</th>
          <th>Type</th>
          <th>Source</th>
          <th>Evaluator</th>
          <th>Policy</th>
          <th className={s.num}>Scored</th>
          <th className={s.num}>Missing</th>
          <th className={s.num}>Conflicting</th>
          <th>Aggregate</th>
        </tr>
      </thead>
      <tbody>
        {groups.map((g) => (
          <tr key={g.group_id}>
            <td>{g.name}</td>
            <td>{g.value_type}</td>
            <td>{g.source ?? "—"}</td>
            <td>{evaluator(g)}</td>
            <td>{g.policy}</td>
            <td aria-label="scored" className={s.num}>
              {g.scored}
            </td>
            <td aria-label="missing" className={s.num}>
              {g.missing}
            </td>
            <td aria-label="conflicting" className={s.num}>
              {g.conflicting}
            </td>
            <td>{groupValue(g)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/** Policies a group's value type allows (design §16); CATEGORICAL has only `exclude`. */
export function policies(vt: Group["value_type"]): string[] {
  if (vt === "NUMERIC") return ["exclude", "mean", "median", "min", "max"];
  if (vt === "BOOLEAN") return ["exclude", "any", "all"];
  return ["exclude"];
}

/** `<group_id>:<value>` entries from repeated URL params, as a map. */
export function keyed(values: string[]): Map<string, string> {
  return new Map(
    values.flatMap((v) => {
      const i = v.lastIndexOf(":");
      return i > 0 ? [[v.slice(0, i), v.slice(i + 1)] as [string, string]] : [];
    }),
  );
}
