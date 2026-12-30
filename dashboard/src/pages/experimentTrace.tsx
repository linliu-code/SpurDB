// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { useSearchParams } from "react-router-dom";
import { TraceDrawer } from "../components/TraceDrawer";
import { detailRange } from "../time";

/** A trace opened from an experiment page, kept in the URL as `trace` and `trace_at`. */
export function useTraceParam() {
  const [params, setParams] = useSearchParams();
  const id = params.get("trace");
  const at = params.get("trace_at");
  const set = (v: { trace: string; trace_at: string } | null) =>
    setParams((p) => {
      const n = new URLSearchParams(p);
      if (v) {
        n.set("trace", v.trace);
        n.set("trace_at", v.trace_at);
      } else {
        n.delete("trace");
        n.delete("trace_at");
      }
      return n;
    });
  return {
    open: (trace: string, traceAt: string) => set({ trace, trace_at: traceAt }),
    drawer: id ? (
      <TraceDrawer traceId={id} range={detailRange(at ?? new Date().toISOString())} onClose={() => set(null)} onStep={() => {}} />
    ) : null,
  };
}
