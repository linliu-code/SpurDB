// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { listRuns, type RunRow } from "../api";
import { COUNT_HEADERS, CountCells, StatusBadge, useLoad } from "../components/experiments";
import e from "../components/Experiments.module.css";
import { formatLocal } from "../time";
import s from "./Pages.module.css";

const FILTERS = [
  { key: "dataset_id", label: "dataset" },
  { key: "dataset_version", label: "version" },
  { key: "status", label: "status" },
] as const;

/** Runs, newest first, with execution counts; pick runs on one version to compare them. */
export function Experiments() {
  const [params, setParams] = useSearchParams();
  const navigate = useNavigate();
  const query = Object.fromEntries(FILTERS.map((f) => [f.key, params.get(f.key) ?? undefined]));
  const [draft, setDraft] = useState<Record<string, string>>(() =>
    Object.fromEntries(FILTERS.map((f) => [f.key, params.get(f.key) ?? ""])),
  );
  const [extra, setExtra] = useState<{ rows: RunRow[]; next: string | null } | null>(null);
  const [selected, setSelected] = useState<string[]>([]);
  const key = JSON.stringify(query);
  const first = useLoad(key, () => {
    setExtra(null);
    return listRuns(query);
  });
  const rows = [...(first.data?.rows ?? []), ...(extra?.rows ?? [])];
  const next = extra ? extra.next : (first.data?.next_cursor ?? null);

  const apply = () =>
    setParams(() => {
      const p = new URLSearchParams();
      for (const [k, v] of Object.entries(draft)) if (v.trim()) p.set(k, v.trim());
      return p;
    });
  const more = async () => {
    if (!next) return;
    const p = await listRuns({ ...query, cursor: next });
    setExtra({ rows: [...(extra?.rows ?? []), ...p.rows], next: p.next_cursor });
  };
  const toggle = (id: string) => setSelected((sel) => (sel.includes(id) ? sel.filter((x) => x !== id) : [...sel, id]));
  const picked = rows.filter((r) => selected.includes(r.run_id));
  const sameVersion =
    picked.length >= 2 &&
    picked.length <= 6 &&
    picked.every((r) => r.dataset_id === picked[0]!.dataset_id && r.dataset_version === picked[0]!.dataset_version);
  const compare = () => {
    const [base, ...cands] = selected;
    const p = new URLSearchParams({ baseline: base! });
    cands.forEach((c) => p.append("candidate", c));
    navigate(`/experiments/compare?${p}`);
  };

  return (
    <div className={s.page}>
      <div className={s.toolbar}>
        <h1 className={s.title}>Experiments</h1>
        <form
          className={e.controls}
          onSubmit={(ev) => {
            ev.preventDefault();
            apply();
          }}
        >
          {FILTERS.map((f) => (
            <label key={f.key}>
              {f.label}
              <input
                aria-label={f.label}
                value={draft[f.key] ?? ""}
                onChange={(ev) => setDraft((d) => ({ ...d, [f.key]: ev.target.value }))}
                size={10}
              />
            </label>
          ))}
          <button type="submit">apply</button>
          <button type="button" onClick={compare} disabled={!sameVersion} title="the first selected run is the baseline">
            compare selected
          </button>
        </form>
      </div>
      {first.error && (
        <div role="alert" className={s.error}>
          {first.error}
        </div>
      )}
      {!first.data && !first.error && <div className={s.muted}>loading…</div>}
      {first.data && (
        <table className={e.table} aria-label="runs">
          <thead>
            <tr>
              <th />
              <th>Run</th>
              <th>Dataset</th>
              <th>Status</th>
              <th>Created</th>
              {COUNT_HEADERS.map((h) => (
                <th key={h} className={e.num}>
                  {h}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.run_id} className={e.clickable} onClick={() => navigate(`/experiments/${encodeURIComponent(r.run_id)}`)}>
                <td onClick={(ev) => ev.stopPropagation()}>
                  <input
                    type="checkbox"
                    aria-label={`select ${r.run_id}`}
                    checked={selected.includes(r.run_id)}
                    onChange={() => toggle(r.run_id)}
                  />
                </td>
                <td>{r.name}</td>
                <td>
                  {r.dataset_id} v{r.dataset_version}
                </td>
                <td>
                  <StatusBadge status={r.status} />
                </td>
                <td>{formatLocal(r.created_at)}</td>
                <CountCells counts={r.counts} />
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {first.data && !rows.length && <div className={s.muted}>No runs match.</div>}
      {next && (
        <button type="button" className={s.more} onClick={more}>
          load more
        </button>
      )}
    </div>
  );
}
