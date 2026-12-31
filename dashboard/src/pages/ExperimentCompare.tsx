// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useEffect, useState, type KeyboardEvent } from "react";
import { useSearchParams } from "react-router-dom";
import { compareExamples, compareRuns, type ExampleRow, type Group, type PairedGroup } from "../api";
import { evaluator, groupValue, keyed, MetricsTable, policies, scoreValue, StatusBadge, useLoad, useMore } from "../components/experiments";
import e from "../components/Experiments.module.css";
import { ResultDrawer } from "../components/ResultDrawer";
import { useTraceParam } from "./experimentTrace";
import s from "./Pages.module.css";

const GROUP_FILTERS = ["improved", "regressed", "missing"] as const;
const SIDES = ["baseline", "candidate"] as const;
const RANGE_PARAMS = SIDES.flatMap((side) => [`${side}_min`, `${side}_max`]);
const RESULT_STATUSES = ["SUCCEEDED", "FAILED", "SKIPPED", "RUNNING"] as const;
const DIRECTION_KEY = "spurdb.experiments.direction.";

const signed = (v: number | null) => (v === null ? "—" : `${v >= 0 ? "+" : ""}${v.toFixed(3)}`);

function outcome(p: PairedGroup): string {
  if (p.improved !== null) return `improved ${p.improved} · regressed ${p.regressed} · unchanged ${p.unchanged}`;
  if (p.changed != null) return `changed ${p.changed}`;
  return p.value_type === "NUMERIC" ? "no direction set" : "—";
}

interface Mismatch {
  runs?: { run_id: string; dataset_id: string; dataset_version: number }[];
}

/** One baseline against 1–5 candidates on one dataset version. */
export function ExperimentCompare() {
  const [params, setParams] = useSearchParams();
  const baseline = params.get("baseline") ?? "";
  const candidates = params.getAll("candidate");
  const multi = params.getAll("multi");
  const direction = params.getAll("direction");
  const rules = { multi, direction };
  const oneCandidate = candidates.length === 1;
  const filters = {
    status_change: params.get("status_change") ?? undefined,
    changed_output: params.get("changed_output") === "true",
    ...Object.fromEntries(GROUP_FILTERS.map((f) => [f, params.get(f) ?? undefined])),
    ...Object.fromEntries(
      [...SIDES.map((side) => `${side}_status`), ...RANGE_PARAMS].map((f) => [f, params.get(f) ?? undefined]),
    ),
  };
  const runsKey = JSON.stringify([baseline, candidates, multi, direction]);
  const cmp = useLoad(runsKey, () => compareRuns(baseline, candidates, rules));
  // The server refuses example filters with more than one candidate, and their controls are disabled then.
  const sent = oneCandidate ? filters : {};
  const exKey = JSON.stringify([runsKey, sent]);
  const ex = useLoad(exKey, () => compareExamples(baseline, candidates, { ...rules, ...sent }));
  const pages = useMore<ExampleRow>(exKey);
  const extra = pages.extra;
  const [peek, setPeek] = useState<{ run: string; item: string; result?: string } | null>(null);
  const trace = useTraceParam();

  const update = (changes: Record<string, string | string[] | null>) =>
    setParams((p) => {
      const n = new URLSearchParams(p);
      for (const [k, v] of Object.entries(changes)) {
        n.delete(k);
        if (Array.isArray(v)) v.forEach((x) => n.append(k, x));
        else if (v !== null && v !== "") n.set(k, v);
      }
      return n;
    });
  const setKeyed = (param: "multi" | "direction", values: string[], group: string, value: string) => {
    const m = keyed(values);
    if (value) m.set(group, value);
    else m.delete(group);
    update({ [param]: [...m].map(([g, v]) => `${g}:${v}`) });
  };
  const dirs = keyed(direction);
  const pols = keyed(multi);

  // A direction chosen once is remembered for that group (design §16).
  const groups: Group[] = cmp.data?.runs[0]?.groups ?? [];
  useEffect(() => {
    if (!groups.length || direction.length) return;
    const stored = groups.flatMap((g) => {
      const d = g.value_type !== "CATEGORICAL" ? localStorage.getItem(DIRECTION_KEY + g.group_id) : null;
      return d ? [`${g.group_id}:${d}`] : [];
    });
    if (stored.length) update({ direction: stored });
    // Only when the groups first arrive.
  }, [groups.map((g) => g.group_id).join()]);
  const chooseDirection = (g: Group, v: string) => {
    if (v) localStorage.setItem(DIRECTION_KEY + g.group_id, v);
    else localStorage.removeItem(DIRECTION_KEY + g.group_id);
    setKeyed("direction", direction, g.group_id, v);
  };

  const allGroups = new Map<string, Group>();
  for (const r of cmp.data?.runs ?? []) for (const g of r.groups) if (!allGroups.has(g.group_id)) allGroups.set(g.group_id, g);
  const names = [...allGroups.values()].map((g) => g.name);
  const label = (g: { name: string } & Parameters<typeof evaluator>[0]) =>
    names.filter((n) => n === g.name).length > 1 ? `${g.name} (${evaluator(g)})` : g.name;
  const mismatch = (cmp.body as Mismatch | undefined)?.runs;
  const runIds = [baseline, ...candidates];
  const rows = [...(ex.data?.rows ?? []), ...(extra?.rows ?? [])];
  const next = extra ? extra.next : (ex.data?.next_cursor ?? null);
  const more = () => next && pages.more(() => compareExamples(baseline, candidates, { ...rules, ...sent, cursor: next }));

  return (
    <div className={s.page}>
      <div className={s.toolbar}>
        <h1 className={s.title}>Compare</h1>
        <span>
          baseline {baseline} · candidates {candidates.join(", ") || "none"}
          {cmp.data && ` · ${cmp.data.dataset_id} v${cmp.data.dataset_version}`}
        </span>
      </div>
      {cmp.error && (
        <div role="alert" className={s.error}>
          {cmp.error}
          {mismatch && (
            <ul>
              {mismatch.map((r) => (
                <li key={r.run_id}>
                  {r.run_id}: {r.dataset_id} v{r.dataset_version}
                </li>
              ))}
            </ul>
          )}
        </div>
      )}
      {cmp.data && (
        <>
          <div className={e.section}>Per-run aggregates (each run on its own selected attempts)</div>
          <table className={e.table} aria-label="per-run aggregates">
            <thead>
              <tr>
                <th>Score</th>
                <th>Type</th>
                <th>Source</th>
                <th>Policy</th>
                <th>Direction</th>
                {cmp.data.runs.map((r) => (
                  <th key={r.run_id}>
                    {r.run_id} ({r.role})
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {[...allGroups.values()].map((g) => (
                <tr key={g.group_id}>
                  <td>{g.name}</td>
                  <td>{g.value_type}</td>
                  <td>
                    {g.source ?? "—"} · {evaluator(g)}
                  </td>
                  <td>
                    <select
                      aria-label={`policy ${label(g)}`}
                      value={pols.get(g.group_id) ?? "exclude"}
                      disabled={policies(g.value_type).length < 2}
                      onChange={(ev) =>
                        setKeyed("multi", multi, g.group_id, ev.target.value === "exclude" ? "" : ev.target.value)
                      }
                    >
                      {policies(g.value_type).map((p) => (
                        <option key={p} value={p}>
                          {p}
                        </option>
                      ))}
                    </select>
                  </td>
                  <td>
                    {g.value_type === "BOOLEAN" && (
                      <select
                        aria-label={`direction ${label(g)}`}
                        value={dirs.get(g.group_id) === "lower" ? "lower" : ""}
                        onChange={(ev) => chooseDirection(g, ev.target.value)}
                      >
                        <option value="">true is better</option>
                        <option value="lower">false is better</option>
                      </select>
                    )}
                    {g.value_type === "NUMERIC" && (
                      <select
                        aria-label={`direction ${label(g)}`}
                        value={dirs.get(g.group_id) ?? ""}
                        onChange={(ev) => chooseDirection(g, ev.target.value)}
                      >
                        <option value="">neutral</option>
                        <option value="higher">higher is better</option>
                        <option value="lower">lower is better</option>
                      </select>
                    )}
                  </td>
                  {cmp.data!.runs.map((r) => {
                    const rg = r.groups.find((x) => x.group_id === g.group_id);
                    return (
                      <td key={r.run_id}>
                        {rg ? groupValue(rg) : "—"}
                        <div className={e.muted}>
                          {rg ? `scored ${rg.scored} · missing ${rg.missing} · conflicting ${rg.conflicting}` : "not scored"}
                        </div>
                      </td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </table>
          <div className={e.section}>Paired deltas (candidate − baseline, only examples scored in both)</div>
          <table className={e.table} aria-label="paired deltas">
            <thead>
              <tr>
                <th>Candidate</th>
                <th>Score</th>
                <th>Policy</th>
                <th className={e.num}>Paired</th>
                <th className={e.num}>Δ mean</th>
                <th className={e.num}>Δ median</th>
                <th>Outcome</th>
              </tr>
            </thead>
            <tbody>
              {cmp.data.paired.flatMap((c) =>
                c.groups.map((p) => (
                  <tr key={`${c.candidate}-${p.group_id}`}>
                    <td>{c.candidate}</td>
                    <td>{label(p)}</td>
                    <td>{p.policy}</td>
                    <td aria-label="paired" className={e.num}>
                      {p.n_paired}
                    </td>
                    <td className={e.num}>{signed(p.delta_mean)}</td>
                    <td className={e.num}>{signed(p.delta_median)}</td>
                    <td>{outcome(p)}</td>
                  </tr>
                )),
              )}
            </tbody>
          </table>
          <div className={e.section}>Latency and cost</div>
          {cmp.data.runs.map((r) => (
            <div key={r.run_id}>
              <div className={e.muted}>{r.run_id}</div>
              <MetricsTable metrics={r.metrics} label={`latency and cost ${r.run_id}`} />
            </div>
          ))}
        </>
      )}
      <div className={e.section}>Examples</div>
      <div className={e.controls}>
        <label>
          status change
          <select
            aria-label="status change"
            disabled={!oneCandidate}
            value={filters.status_change ?? ""}
            onChange={(ev) => update({ status_change: ev.target.value })}
          >
            <option value="">any</option>
            <option value="failed_to_succeeded">baseline failed, candidate succeeded</option>
            <option value="succeeded_to_failed">baseline succeeded, candidate failed</option>
          </select>
        </label>
        <label>
          <input
            type="checkbox"
            aria-label="changed output"
            disabled={!oneCandidate}
            checked={filters.changed_output}
            onChange={(ev) => update({ changed_output: ev.target.checked ? "true" : null })}
          />
          changed output
        </label>
        {SIDES.map((side) => (
          <label key={side}>
            {side} status
            <select
              aria-label={`${side} status`}
              disabled={!oneCandidate}
              value={params.get(`${side}_status`) ?? ""}
              onChange={(ev) => update({ [`${side}_status`]: ev.target.value })}
            >
              <option value="">any</option>
              {RESULT_STATUSES.map((st) => (
                <option key={st} value={st}>
                  {st}
                </option>
              ))}
              <option value="MISSING">MISSING (no result)</option>
            </select>
          </label>
        ))}
        <RangeFilter
          params={params}
          groups={[...allGroups.values()].filter((g) => g.value_type === "NUMERIC")}
          disabled={!oneCandidate}
          label={label}
          update={update}
        />
        {GROUP_FILTERS.map((f) => (
          <label key={f}>
            {f} in
            <select
              aria-label={`${f} in`}
              disabled={!oneCandidate}
              value={params.get(f) ?? ""}
              onChange={(ev) => update(Object.fromEntries(GROUP_FILTERS.map((x) => [x, x === f ? ev.target.value : null])))}
            >
              <option value="">—</option>
              {[...allGroups.values()]
                .filter((g) => f === "missing" || g.value_type !== "CATEGORICAL")
                .map((g) => (
                  <option key={g.group_id} value={g.group_id}>
                    {label(g)}
                  </option>
                ))}
            </select>
          </label>
        ))}
      </div>
      {ex.error && !cmp.error && (
        <div role="alert" className={s.error}>
          {ex.error}
        </div>
      )}
      {ex.data && (
        <table className={e.table} aria-label="examples">
          <thead>
            <tr>
              <th>Item</th>
              {runIds.map((id) => (
                <th key={id}>{id}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.item_id}>
                <td>{row.item_id}</td>
                {runIds.map((id) => {
                  const x = row.runs[id];
                  if (!x) return <td key={id}>—</td>;
                  return (
                    <td key={id}>
                      <StatusBadge status={x.status} />{" "}
                      {x.attempts && x.attempts > 1 ? <span className={e.muted}>attempt {x.attempt} of {x.attempts}</span> : null}
                      <div>{x.scores.map((sc) => `${sc.name} ${scoreValue(sc)}`).join(", ")}</div>
                      {x.result_id && (
                        <button type="button" onClick={() => setPeek({ run: id, item: row.item_id, result: x.result_id })}>
                          {id} result
                        </button>
                      )}
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {ex.data && !rows.length && <div className={s.muted}>No examples match.</div>}
      {pages.error && (
        <div role="alert" className={s.error}>
          {pages.error}
        </div>
      )}
      {next && (
        <button type="button" className={s.more} onClick={more}>
          load more
        </button>
      )}
      {peek && (
        <ResultDrawer
          runId={peek.run}
          itemId={peek.item}
          resultId={peek.result}
          onClose={() => setPeek(null)}
          onOpenTrace={trace.open}
        />
      )}
      {trace.drawer}
    </div>
  );
}

/** One value range at a time; the bounds apply on blur or Enter, so typing does not refetch. */
function RangeFilter(props: {
  params: URLSearchParams;
  groups: Group[];
  disabled: boolean;
  label: (g: Group) => string;
  update: (changes: Record<string, string | null>) => void;
}) {
  const { params } = props;
  const initialSide = SIDES.find((sd) => params.has(`${sd}_min`) || params.has(`${sd}_max`)) ?? "candidate";
  const split = (v: string | null): [string, string] => {
    const i = v?.lastIndexOf(":") ?? -1;
    return i < 0 ? ["", ""] : [v!.slice(0, i), v!.slice(i + 1)];
  };
  const [gMin, vMin] = split(params.get(`${initialSide}_min`));
  const [gMax, vMax] = split(params.get(`${initialSide}_max`));
  const [side, setSide] = useState<string>(initialSide);
  const [group, setGroup] = useState(gMin || gMax);
  const [min, setMin] = useState(vMin);
  const [max, setMax] = useState(vMax);
  // Follow the URL when it changes (back, a link), without remounting: that would drop focus.
  const fromUrl = RANGE_PARAMS.map((p) => params.get(p)).join("|");
  useEffect(() => {
    setSide(initialSide);
    setGroup(gMin || gMax);
    setMin(vMin);
    setMax(vMax);
  }, [fromUrl]);
  const commit = (next: { side?: string; group?: string } = {}) => {
    const sd = next.side ?? side;
    const g = next.group ?? group;
    const changes: Record<string, string | null> = Object.fromEntries(RANGE_PARAMS.map((p) => [p, null]));
    if (g && min.trim()) changes[`${sd}_min`] = `${g}:${min.trim()}`;
    if (g && max.trim()) changes[`${sd}_max`] = `${g}:${max.trim()}`;
    props.update(changes);
  };
  const onKey = (ev: KeyboardEvent) => ev.key === "Enter" && commit();
  return (
    <label>
      value range
      <select
        aria-label="value range run"
        disabled={props.disabled}
        value={side}
        onChange={(ev) => {
          setSide(ev.target.value);
          commit({ side: ev.target.value });
        }}
      >
        {SIDES.map((sd) => (
          <option key={sd} value={sd}>
            {sd}
          </option>
        ))}
      </select>
      <select
        aria-label="value range group"
        disabled={props.disabled}
        value={group}
        onChange={(ev) => {
          setGroup(ev.target.value);
          commit({ group: ev.target.value });
        }}
      >
        <option value="">—</option>
        {props.groups.map((g) => (
          <option key={g.group_id} value={g.group_id}>
            {props.label(g)}
          </option>
        ))}
      </select>
      <input
        type="number"
        aria-label="value range min"
        placeholder="min"
        disabled={props.disabled}
        value={min}
        onChange={(ev) => setMin(ev.target.value)}
        onBlur={() => commit()}
        onKeyDown={onKey}
      />
      <input
        type="number"
        aria-label="value range max"
        placeholder="max"
        disabled={props.disabled}
        value={max}
        onChange={(ev) => setMax(ev.target.value)}
        onBlur={() => commit()}
        onKeyDown={onKey}
      />
    </label>
  );
}
