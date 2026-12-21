// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { describe, expect, it } from "vitest";
import { formatCost, formatDuration, formatService } from "./format";

describe("formatCost", () => {
  it("null is a dash, never zero", () => {
    expect(formatCost(null, false)).toBe("—");
    expect(formatCost(null, true)).toBe("—");
    expect(formatCost(0, false)).toBe("$0.00");
  });
  it("marks estimates", () => {
    expect(formatCost(1.5, true)).toBe("$1.50 est.");
    expect(formatCost(1.5, false)).toBe("$1.50");
    expect(formatCost(0.000123, false)).toBe("$0.000123");
  });
  it("a partial cost is a lower bound", () => {
    expect(formatCost(0.3, false, true)).toBe("≥ $0.300");
    expect(formatCost(2, true, true)).toBe("≥ $2.00 est.");
    expect(formatCost(null, false, true)).toBe("—");
  });
});

describe("formatService", () => {
  it("shows one service and how many others", () => {
    expect(formatService(null, 0)).toBe("—");
    expect(formatService("claude-code", 1)).toBe("claude-code");
    expect(formatService("web-app", 3)).toBe("web-app +2");
  });
});

describe("formatDuration", () => {
  it("scales units", () => {
    expect(formatDuration(null)).toBe("—");
    expect(formatDuration(850)).toBe("850ms");
    expect(formatDuration(1500)).toBe("1.50s");
    expect(formatDuration(125_000)).toBe("2m 5s");
  });
});
