// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { NavLink, Outlet } from "react-router-dom";
import { Logo } from "./Logo";
import s from "./Layout.module.css";

export function Layout() {
  return (
    <div className={s.shell}>
      <header className={s.top}>
        <span className={s.brand}>
          <Logo height={28} />
        </span>
        <nav className={s.nav} aria-label="main">
          <NavLink to="/traces">Traces</NavLink>
          <NavLink to="/observations">Observations</NavLink>
          <NavLink to="/sessions">Sessions</NavLink>
          <NavLink to="/users">Users</NavLink>
          <NavLink to="/experiments">Experiments</NavLink>
          <NavLink to="/dashboard">Dashboard</NavLink>
        </nav>
      </header>
      <main className={s.main}>
        <Outlet />
      </main>
    </div>
  );
}
