// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { Fragment, useState } from "react";
import { useParams, useSearchParams } from "react-router-dom";
import { compareExamples, getRun, listResults, runSummary, type ExampleRow, type ResultRow } from "../api";
import { COUNT_HEADERS, CountCells, GroupsTable, MetricsTable, StatusBadge, scoreValue, useLoad } from "../components/experiments";
import e from "../components/Experiments.module.css";
import { ResultDrawer } from "../components/ResultDrawer";
import { useTraceParam } from "./experimentTrace";
import s from "./Pages.module.css";

function Attempts({ runId, itemId, selected }: { runId: string; itemId: string; selected: number }) {
  const r = useLoad(`${runId}\u0000${itemId}`, () => listResults(runId, itemId));
  if (r.error) {
    return (
      <tr className={e.sub}>
        <td colSpan={5} role="alert">
          {r.error}
        </td>
      </tr>
    );
  }
  const earlier = (r.data?.rows ?? []).filter((x: ResultRow) => x.attempt !== selected).sort((a, b) => b.attempt - a.attempt);
  return (
    <>
      {earlier.map((x) => (
        <tr key={x.result_id} className={e.sub} aria-label={`attempt ${x.attempt}`}>
          <td />
          <td>
            <StatusBadge status={x.status} />
          </td>
          <td>attempt {x.attempt} (not aggregated)</td>
          <td colSpan={2}>{x.skip_reason ?? (x.error ? JSON.stringify(x.error) : "")}</td>
        </tr>
      ))}
    </>
  );
}

/** A run: configuration, coverage, aggregates, metrics, and each member at its selected attempt. */
export function ExperimentRun() {
  const { runId = "" } = useParams();
  const [params, setParams] = useSearchParams();
  const run = useLoad(runId, () => getRun(runId));
  const summary = useLoad(runId, () => runSummary(runId));
  const [extra, setExtra] = useState<{ rows: ExampleRow[]; next: string | null } | null>(null);
  const first = useLoad(runId, () => {
    setExtra(null);
    return compareExamples(runId, []);
  });
  const [open, setOpen] = useState<Set<string>>(new Set());
  const trace = useTraceParam();
  const peek = params.get("peek");
  const rows = [...(first.data?.rows ?? []), ...(extra?.rows ?? [])];
  const next = extra ? extra.next : (first.data?.next_cursor ?? null);
  const more = async () => {
    if (!next) return;
    const p = await compareExamples(runId, [], { cursor: next });
    setExtra({ rows: [...(extra?.rows ?? []), ...p.rows], next: p.next_cursor });
  };
  const setPeek = (v: string | null) =>
    setParams((p) => {
      const n = new URLSearchParams(p);
      if (v) n.set("peek", v);
      else n.delete("peek");
      return n;
    });
  const toggle = (item: string) =>
    setOpen((o) => {
      const n = new Set(o);
      if (n.has(item)) n.delete(item);
      else n.add(item);
      return n;
    });
  const r = run.data;

  return (
    <div className={s.page}>
      <div className={s.toolbar}>
        <h1 className={s.title}>{r?.name ?? runId}</h1>
        {r && (
          <div className={e.controls}>
            <span>
              {r.dataset_id} v{r.dataset_version}
            </span>
            <StatusBadge status={r.status} />
          </div>
        )}
      </div>
      {(run.error || summary.error || first.error) && (
        <div role="alert" className={s.error}>
          {run.error ?? summary.error ?? first.error}
        </div>
      )}
      {r && (
        <>
          <div className={e.section}>Configuration</div>
          <pre className={e.pre}>{JSON.stringify(r.configuration, null, 2)}</pre>
        </>
      )}
      {!summary.data && !summary.error && <div className={s.muted}>loading summary…</div>}
      {summary.data && (
        <>
          <div className={e.section}>Coverage</div>
          <table className={e.table} aria-label="coverage">
            <thead>
              <tr>
                {COUNT_HEADERS.map((h) => (
                  <th key={h} className={e.num}>
                    {h}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              <tr>
                <CountCells counts={summary.data.counts} />
              </tr>
            </tbody>
          </table>
          <div className={e.section}>Scores (policy {summary.data.groups[0]?.policy ?? "exclude"}; a missing score is not 0)</div>
          <GroupsTable groups={summary.data.groups} />
          {summary.data.run_scores.length > 0 && (
            <ul className={e.scores} aria-label="run scores">
              {summary.data.run_scores.map((sc) => (
                <li key={sc.score_id}>
                  {sc.name} {scoreValue(sc)}
                </li>
              ))}
            </ul>
          )}
          <div className={e.section}>Latency and cost</div>
          <MetricsTable metrics={summary.data.metrics} />
        </>
      )}
      <div className={e.section}>Results</div>
      {!first.data && !first.error && <div className={s.muted}>loading…</div>}
      {first.data && (
        <table className={e.table} aria-label="results">
          <thead>
            <tr>
              <th>Item</th>
              <th>Status</th>
              <th>Attempt</th>
              <th>Output</th>
              <th>Scores</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => {
              const x = row.runs[runId]!;
              return (
                <Fragment key={row.item_id}>
                  <tr className={e.clickable} onClick={() => x.status !== "MISSING" && setPeek(row.item_id)}>
                    <td>{row.item_id}</td>
                    <td>
                      <StatusBadge status={x.status} />
                    </td>
                    <td>
                      {x.attempt ? `attempt ${x.attempt} of ${x.attempts}` : "—"}
                      {(x.attempts ?? 0) > 1 && (
                        <button
                          type="button"
                          onClick={(ev) => {
                            ev.stopPropagation();
                            toggle(row.item_id);
                          }}
                        >
                          {open.has(row.item_id) ? "hide attempts" : "show attempts"}
                        </button>
                      )}
                    </td>
                    <td>{x.actual_output === undefined || x.actual_output === null ? "—" : JSON.stringify(x.actual_output)}</td>
                    <td>{x.scores.map((sc) => `${sc.name} ${scoreValue(sc)}`).join(", ") || "—"}</td>
                  </tr>
                  {open.has(row.item_id) && x.attempt && <Attempts runId={runId} itemId={row.item_id} selected={x.attempt} />}
                </Fragment>
              );
            })}
          </tbody>
        </table>
      )}
      {next && (
        <button type="button" className={s.more} onClick={more}>
          load more
        </button>
      )}
      {peek && (
        <ResultDrawer
          runId={runId}
          itemId={peek}
          resultId={rows.find((x) => x.item_id === peek)?.runs[runId]?.result_id}
          onClose={() => setPeek(null)}
          onOpenTrace={trace.open}
        />
      )}
      {trace.drawer}
    </div>
  );
}
