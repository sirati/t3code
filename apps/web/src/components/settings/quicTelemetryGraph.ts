import type { DesktopQuicTelemetrySample } from "@t3tools/contracts";

/** Screen-space box of a graph, as returned by `getBoundingClientRect()`. */
interface GraphRect {
  readonly left: number;
  readonly right: number;
  readonly top: number;
  readonly bottom: number;
}

// Graph x positions come from sample time, so an underfilled window is labelled with the span it
// really covers instead of stretching a few samples across the full window's tick labels.

export const GRAPH_WIDTH = 460;
export const GRAPH_HEIGHT = 112;
export const PAD_LEFT = 34;
export const PAD_RIGHT = 10;
export const PAD_TOP = 10;
export const PAD_BOTTOM = 18;
export const PLOT_W = GRAPH_WIDTH - PAD_LEFT - PAD_RIGHT;
export const PLOT_H = GRAPH_HEIGHT - PAD_TOP - PAD_BOTTOM;

/** The fast graph keeps 150 samples at a 2 s cadence. */
export const FAST_WINDOW_MS = 300_000;
export const FAST_SAMPLE_INTERVAL_MS = 2_000;
export const SLOW_WINDOW_MS = 3_600_000;
/** One 1 h bucket rolls up 15 fast samples; its timestamp is the last of them. */
export const SLOW_BUCKET_SPAN_MS = 28_000;

interface TimeDomain {
  readonly startMs: number;
  readonly endMs: number;
}

export function timeDomain(
  samples: readonly DesktopQuicTelemetrySample[],
  windowMs: number,
): TimeDomain | null {
  const first = samples[0];
  const last = samples.at(-1);
  if (first === undefined || last === undefined) return null;
  return { startMs: Math.max(first.tsMs, last.tsMs - windowMs), endMs: last.tsMs };
}

export function xForTime(domain: TimeDomain, tsMs: number): number {
  const span = domain.endMs - domain.startMs;
  if (span <= 0) return PAD_LEFT + PLOT_W;
  const ratio = Math.max(0, Math.min(1, (tsMs - domain.startMs) / span));
  return PAD_LEFT + ratio * PLOT_W;
}

function yForValue(value: number, maxVal: number): number {
  const scaleMax = Math.max(maxVal, 1e-6);
  const clamped = Math.max(0, Math.min(value, scaleMax));
  return PAD_TOP + PLOT_H - (clamped / scaleMax) * PLOT_H;
}

export function buildPolyline(
  samples: readonly DesktopQuicTelemetrySample[],
  values: readonly number[],
  maxVal: number,
  domain: TimeDomain,
): string {
  return samples
    .map((s, i) => {
      const x = xForTime(domain, s.tsMs);
      const y = yForValue(values[i] ?? 0, maxVal);
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(" ");
}

export function buildAreaPolygon(
  samples: readonly DesktopQuicTelemetrySample[],
  values: readonly number[],
  maxVal: number,
  domain: TimeDomain,
): string {
  const first = samples[0];
  const last = samples.at(-1);
  if (samples.length < 2 || first === undefined || last === undefined) return "";
  const line = buildPolyline(samples, values, maxVal, domain);
  const baseY = (GRAPH_HEIGHT - PAD_BOTTOM).toFixed(1);
  const leftX = xForTime(domain, first.tsMs).toFixed(1);
  const rightX = xForTime(domain, last.tsMs).toFixed(1);
  return `${leftX},${baseY} ${line} ${rightX},${baseY}`;
}

const TICK_STEPS_MS = [
  5_000, 10_000, 15_000, 30_000, 60_000, 120_000, 300_000, 600_000, 900_000, 1_800_000,
] as const;

/** Tick offsets before "now", at a round step that gives at most 5 intervals over `spanMs`. */
export function timeTickOffsets(spanMs: number): readonly number[] {
  if (spanMs < 1_000) return [0];
  const step = TICK_STEPS_MS.find((s) => spanMs / s <= 5) ?? 1_800_000;
  const offsets: number[] = [];
  for (let k = 0; k * step <= spanMs + 500; k++) offsets.push(k * step);
  return offsets;
}

export function formatTickOffset(offsetMs: number): string {
  const totalSec = Math.round(offsetMs / 1000);
  if (totalSec < 60) return `-${totalSec}s`;
  const min = Math.floor(totalSec / 60);
  const sec = totalSec % 60;
  return sec === 0 ? `-${min}m` : `-${min}m${sec}s`;
}

export function nearestSampleIndex(
  samples: readonly DesktopQuicTelemetrySample[],
  domain: TimeDomain,
  tsMs: number,
): number {
  let best = 0;
  let bestDist = Number.POSITIVE_INFINITY;
  samples.forEach((s, i) => {
    if (s.tsMs < domain.startMs) return;
    const dist = Math.abs(s.tsMs - tsMs);
    if (dist < bestDist) {
      bestDist = dist;
      best = i;
    }
  });
  return best;
}

export const classRate = (s: DesktopQuicTelemetrySample, idx: number): number =>
  s.classBytesPerSec?.[idx] ?? 0;

/** Dwell before the readout appears while the pointer is predicted to stay on the graph. */
export const GRAPH_HOVER_FAST_DELAY_MS = 150;
/** How far ahead the pointer position is extrapolated from its current velocity. */
const GRAPH_HOVER_PREDICT_MS = 100;
/** Dwell for a pointer that is about to leave: it must come to rest this long first. */
export const GRAPH_HOVER_REST_DELAY_MS = 500;
/** A shown readout stays this long after the pointer leaves, so the row does not shrink at once. */
export const GRAPH_HOVER_HIDE_DELAY_MS = 150;
/** Pointer samples older than this are ignored for the velocity estimate. */
export const GRAPH_VELOCITY_WINDOW_MS = 80;

interface HoverLinger {
  readonly owner: symbol;
  readonly hide: () => void;
  readonly timer: ReturnType<typeof setTimeout>;
}

/**
 * Shared by graphs that sit in one row and grow together when a readout opens. When the pointer
 * leaves a graph that shows its readout, the readout lingers briefly; entering a sibling graph in
 * that time moves the readout there at once instead of waiting for a new dwell.
 */
export class GraphHoverGroup {
  private linger: HoverLinger | null = null;

  startLinger(owner: symbol, hide: () => void): void {
    this.cancelLinger();
    const timer = setTimeout(() => {
      if (this.linger?.owner === owner) this.linger = null;
      hide();
    }, GRAPH_HOVER_HIDE_DELAY_MS);
    this.linger = { owner, hide, timer };
  }

  /** Claims a lingering readout for `owner`; returns whether one was showing in the group. */
  takeOver(owner: symbol): boolean {
    const linger = this.linger;
    if (linger === null) return false;
    clearTimeout(linger.timer);
    this.linger = null;
    if (linger.owner !== owner) linger.hide();
    return true;
  }

  release(owner: symbol): void {
    if (this.linger?.owner === owner) this.cancelLinger();
  }

  private cancelLinger(): void {
    if (this.linger !== null) {
      clearTimeout(this.linger.timer);
      this.linger = null;
    }
  }
}

export interface PointerSample {
  readonly x: number;
  readonly y: number;
  readonly t: number;
}

export function predictStaysInside(trail: readonly PointerSample[], rect: GraphRect): boolean {
  const last = trail.at(-1);
  if (last === undefined) return true;
  const first = trail.find((p) => last.t - p.t <= GRAPH_VELOCITY_WINDOW_MS) ?? last;
  const dt = last.t - first.t;
  // A single sample (pointer just entered) has no measurable velocity yet: treat it as resting.
  const vx = dt > 0 ? (last.x - first.x) / dt : 0;
  const vy = dt > 0 ? (last.y - first.y) / dt : 0;
  const px = last.x + vx * GRAPH_HOVER_PREDICT_MS;
  const py = last.y + vy * GRAPH_HOVER_PREDICT_MS;
  return px >= rect.left && px <= rect.right && py >= rect.top && py <= rect.bottom;
}
