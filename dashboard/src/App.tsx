// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { lazy, Suspense } from "react";
import { Navigate, Route, Routes } from "react-router-dom";
import { Layout } from "./components/Layout";
import { ExperimentCompare } from "./pages/ExperimentCompare";
import { ExperimentRun } from "./pages/ExperimentRun";
import { Experiments } from "./pages/Experiments";
import { Observations } from "./pages/Observations";
import { Sessions } from "./pages/Sessions";
import { Traces } from "./pages/Traces";
import { Users } from "./pages/Users";

// Recharts is most of the bundle; only the dashboard needs it.
const Dashboard = lazy(() => import("./pages/Dashboard").then((m) => ({ default: m.Dashboard })));

export function App() {
  return (
    <Routes>
      <Route element={<Layout />}>
        <Route path="/traces" element={<Traces />} />
        <Route path="/observations" element={<Observations />} />
        <Route path="/sessions" element={<Sessions />} />
        <Route path="/users" element={<Users />} />
        <Route path="/experiments" element={<Experiments />} />
        <Route path="/experiments/compare" element={<ExperimentCompare />} />
        <Route path="/experiments/:runId" element={<ExperimentRun />} />
        <Route
          path="/dashboard"
          element={
            <Suspense fallback={<div>loading…</div>}>
              <Dashboard />
            </Suspense>
          }
        />
      </Route>
      <Route path="*" element={<Navigate to="/traces" replace />} />
    </Routes>
  );
}
