import type { DesktopQuicTelemetrySample } from "@t3tools/contracts/quicTransport";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import {
  formatTickOffset,
  GRAPH_HOVER_HIDE_DELAY_MS,
  GraphHoverGroup,
  PAD_LEFT,
  PLOT_W,
  predictStaysInside,
  timeDomain,
  timeTickOffsets,
  xForTime,
} from "./quicTelemetryGraph";

const rect = { left: 0, right: 200, top: 0, bottom: 100 };

function sample(tsMs: number): DesktopQuicTelemetrySample {
  return { tsMs } as DesktopQuicTelemetrySample;
}

describe("graph time axis", () => {
  it("labels an underfilled window with the span it covers", () => {
    // 100 s of data in the 5 min graph: ticks every 30 s back to -90s, not -5m..now.
    expect(timeTickOffsets(100_000)).toEqual([0, 30_000, 60_000, 90_000]);
    expect(timeTickOffsets(300_000).slice(1).map(formatTickOffset)).toEqual([
      "-1m",
      "-2m",
      "-3m",
      "-4m",
      "-5m",
    ]);
    expect(timeTickOffsets(3_600_000).slice(1).map(formatTickOffset)).toEqual([
      "-15m",
      "-30m",
      "-45m",
      "-60m",
    ]);
    expect(formatTickOffset(90_000)).toBe("-1m30s");
    expect(timeTickOffsets(0)).toEqual([0]);
  });

  it("places samples by time and clips to the window", () => {
    const samples = [sample(0), sample(400_000), sample(500_000), sample(700_000)];
    const domain = timeDomain(samples, 300_000);
    expect(domain).toEqual({ startMs: 400_000, endMs: 700_000 });
    if (domain === null) return;
    expect(xForTime(domain, 700_000)).toBe(PAD_LEFT + PLOT_W);
    expect(xForTime(domain, 550_000)).toBe(PAD_LEFT + PLOT_W / 2);
    expect(timeDomain([], 300_000)).toBeNull();
  });
});

describe("hover prediction", () => {
  it("treats a resting or freshly entered pointer as staying inside", () => {
    expect(predictStaysInside([{ x: 190, y: 50, t: 0 }], rect)).toBe(true);
    expect(
      predictStaysInside(
        [
          { x: 100, y: 50, t: 0 },
          { x: 100, y: 50, t: 16 },
        ],
        rect,
      ),
    ).toBe(true);
  });

  it("predicts a fast sweep towards the edge as leaving", () => {
    // 1 px/ms to the right: 170 + 100 = 270, outside the 200 px box.
    const trail = [
      { x: 154, y: 50, t: 0 },
      { x: 170, y: 50, t: 16 },
    ];
    expect(predictStaysInside(trail, rect)).toBe(false);
  });

  it("predicts a slow drift as staying inside", () => {
    const trail = [
      { x: 100, y: 50, t: 0 },
      { x: 102, y: 50, t: 16 },
    ];
    expect(predictStaysInside(trail, rect)).toBe(true);
  });
});

describe("GraphHoverGroup", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("keeps a readout for the hide delay, then hides it", () => {
    const group = new GraphHoverGroup();
    const owner = Symbol("a");
    const hide = vi.fn();
    group.startLinger(owner, hide);
    vi.advanceTimersByTime(GRAPH_HOVER_HIDE_DELAY_MS - 1);
    expect(hide).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1);
    expect(hide).toHaveBeenCalledTimes(1);
    expect(group.takeOver(Symbol("b"))).toBe(false);
  });

  it("hands a lingering readout to a sibling graph immediately", () => {
    const group = new GraphHoverGroup();
    const a = Symbol("a");
    const hideA = vi.fn();
    group.startLinger(a, hideA);
    expect(group.takeOver(Symbol("b"))).toBe(true);
    expect(hideA).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(GRAPH_HOVER_HIDE_DELAY_MS * 2);
    expect(hideA).toHaveBeenCalledTimes(1);
  });

  it("keeps the readout when the pointer comes back to the same graph", () => {
    const group = new GraphHoverGroup();
    const a = Symbol("a");
    const hideA = vi.fn();
    group.startLinger(a, hideA);
    expect(group.takeOver(a)).toBe(true);
    vi.advanceTimersByTime(GRAPH_HOVER_HIDE_DELAY_MS * 2);
    expect(hideA).not.toHaveBeenCalled();
  });
});
