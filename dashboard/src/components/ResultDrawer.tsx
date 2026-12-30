// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useState } from "react";
import { listResults, resultScores, type ResultRow } from "../api";
import { formatLocal } from "../time";
import d from "./Drawer.module.css";
import s from "./Experiments.module.css";
import { evaluator, scoreValue, StatusBadge, useLoad } from "./experiments";

interface Props {
  runId: string;
  itemId: string;
  /** The selected attempt; the highest attempt when absent. */
  resultId?: string;
  onClose: () => void;
  onOpenTrace: (traceId: string, at: string) => void;
}

function Value({ label, value }: { label: string; value: unknown }) {
  const text = typeof value === "string";
  const [asJson, setAsJson] = useState(!text);
  const shown = value === undefined || value === null ? "—" : asJson ? JSON.stringify(value, null, 2) : String(value);
  return (
    <>
      <div className={s.controls}>
        <span className={s.section}>{label}</span>
        {value !== undefined && value !== null && (
          <>
            <button type="button" aria-pressed={asJson} onClick={() => setAsJson(true)}>
              JSON
            </button>
            <button type="button" aria-pressed={!asJson} onClick={() => setAsJson(false)}>
              text
            </button>
          </>
        )}
      </div>
      <pre className={s.pre} aria-label={label}>
        {shown}
      </pre>
    </>
  );
}

/** One example's result in one run: item revision, output, attempts, scores, and its trace. */
export function ResultDrawer({ runId, itemId, resultId, onClose, onOpenTrace }: Props) {
  const attempts = useLoad(`${runId}\u0000${itemId}`, () => listResults(runId, itemId));
  const rows = [...(attempts.data?.rows ?? [])].sort((a, b) => b.attempt - a.attempt);
  const r: ResultRow | undefined = rows.find((x) => x.result_id === resultId) ?? rows[0];
  const scores = useLoad(r?.result_id ?? "", () => (r ? resultScores(r.result_id) : Promise.resolve({ rows: [], next_cursor: null })));

  return (
    <>
      <div className={d.backdrop} onClick={onClose} />
      <aside role="dialog" aria-modal="true" aria-label={`result ${itemId}`} className={d.drawer}>
        <header className={d.head}>
          <h2 className={d.title}>
            {itemId} · {runId}
          </h2>
          {r && (
            <div className={d.meta}>
              <StatusBadge status={r.status} />
              <span>
                attempt {r.attempt} of {rows.length}
              </span>
              <span>
                item revision {r.item_revision} ({r.item_revision_id.slice(0, 12)})
              </span>
              <span>{formatLocal(r.created_at)}</span>
            </div>
          )}
          <button className={d.close} onClick={onClose} aria-label="close">
            esc
          </button>
        </header>
        {attempts.error && (
          <div role="alert" className={d.error}>
            {attempts.error}
          </div>
        )}
        {r && (
          <div style={{ padding: "8px 16px", overflow: "auto" }}>
            <Value label="input" value={r.input} />
            <Value label="expected output" value={r.expected_output} />
            <Value label="actual output" value={r.actual_output} />
            {r.error !== undefined && r.error !== null && <Value label="error" value={r.error} />}
            {r.skip_reason && <div>skipped: {r.skip_reason}</div>}
            {r.trace_id && (
              <button type="button" onClick={() => onOpenTrace(r.trace_id!, r.started_at ?? r.created_at)}>
                open trace
              </button>
            )}
            <div className={s.section}>Attempts</div>
            <ul className={s.scores} aria-label="attempts">
              {rows.map((a) => (
                <li key={a.result_id}>
                  attempt {a.attempt} {a.status}
                  {a.result_id === r.result_id ? " (selected)" : ""}
                </li>
              ))}
            </ul>
            <div className={s.section}>Scores</div>
            {scores.error && <div role="alert">{scores.error}</div>}
            {scores.data && !scores.data.rows.length && <div className={s.muted}>No scores on this attempt.</div>}
            {scores.data && scores.data.rows.length > 0 && (
              <ul className={s.scores} aria-label="scores">
                {scores.data.rows.map((sc) => (
                  <li key={sc.score_id}>
                    <strong>{sc.name}</strong> {scoreValue(sc)} · {sc.source ?? "—"} · {evaluator(sc)}
                    {sc.explanation && <div className={s.muted}>{sc.explanation}</div>}
                    {sc.trace_id && sc.trace_id !== r.trace_id && (
                      <button type="button" onClick={() => onOpenTrace(sc.trace_id!, r.created_at)}>
                        evaluator trace
                      </button>
                    )}
                  </li>
                ))}
              </ul>
            )}
          </div>
        )}
      </aside>
    </>
  );
}
