import {
  WEBTRANSPORT_ALPN,
  type DesktopQuicTelemetrySample,
  type DesktopQuicTunnelStatus,
} from "@t3tools/contracts/quicTransport";

const LEGACY_ALPN = "t3-quic/1" as const;

// Wire class order of `classBytesPerSec` (see DesktopQuicTelemetrySample).
export const CLASS_IDX_CONTROL = 0;
export const CLASS_IDX_TERMINAL = 1;
export const CLASS_IDX_REALTIME_AUDIO = 2;
export const CLASS_IDX_REALTIME_MEDIA = 3;
export const CLASS_IDX_PREVIEW_TUNNEL = 4;
export const CLASS_IDX_BULK_SNAPSHOT = 5;
export const CLASS_IDX_BULK_FILE = 6;

/** The fast graph keeps 150 samples at a 2 s cadence. */
export const FAST_WINDOW_MS = 300_000;
export const FAST_SAMPLE_INTERVAL_MS = 2_000;
export const SLOW_WINDOW_MS = 3_600_000;
/** One 1 h bucket rolls up 15 fast samples; its timestamp is the last of them. */
export const SLOW_BUCKET_SPAN_MS = 28_000;

export type QuicHealthTone = "healthy" | "guarded" | "degraded" | "offline" | "bypassed";

export type QuicOverallHealth =
  | { readonly kind: "https-fallback"; readonly tone: "degraded" }
  | { readonly kind: "reconnecting"; readonly tone: "offline" }
  | { readonly kind: "lossy"; readonly tone: "degraded"; readonly lossPct: number }
  | {
      readonly kind: "protected";
      readonly tone: "guarded";
      readonly factor: number;
      readonly lossPct: number;
    }
  | { readonly kind: "healthy"; readonly tone: "healthy"; readonly lossPct: number };

export interface ChartViewport {
  readonly width: number;
  readonly height: number;
  readonly padLeft: number;
  readonly padRight: number;
  readonly padTop: number;
  readonly padBottom: number;
}

export interface TimeDomain {
  readonly startMs: number;
  readonly endMs: number;
}

export function isLegacyQuicSession(tunnel: DesktopQuicTunnelStatus | null): boolean {
  return tunnel?.negotiatedAlpn === LEGACY_ALPN;
}

export function isWebTransportQuicSession(tunnel: DesktopQuicTunnelStatus | null): boolean {
  return tunnel?.negotiatedAlpn === WEBTRANSPORT_ALPN;
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
}

export function formatRate(bytesPerSec: number): string {
  return `${formatBytes(Math.round(bytesPerSec))}/s`;
}

/** Compact byte-rate label for the narrow y axis ("850B", "12K", "3.4M"). */
export function formatRateAxis(bytesPerSec: number): string {
  if (bytesPerSec < 1024) return `${Math.round(bytesPerSec)}B`;
  if (bytesPerSec < 1024 * 1024) {
    const k = bytesPerSec / 1024;
    return `${k < 10 ? k.toFixed(1) : k.toFixed(0)}K`;
  }
  return `${(bytesPerSec / (1024 * 1024)).toFixed(1)}M`;
}

export function classRate(sample: DesktopQuicTelemetrySample, idx: number): number {
  return sample.classBytesPerSec?.[idx] ?? 0;
}

export function computeBulkFileTransferCount(tunnel: DesktopQuicTunnelStatus): number {
  const directFiles = tunnel.directFileTransfers ?? 0;
  const bulkSent = tunnel.bulkTransfersSent ?? 0;
  const bulkRecv = tunnel.bulkTransfersReceived ?? 0;
  const bulkP0 = tunnel.bulkPriority0Transfers ?? 0;
  return tunnel.bulkFileTransfers ?? Math.max(directFiles, bulkSent + bulkRecv - bulkP0);
}

export function matchTunnelsForEnvironment(
  tunnels: readonly DesktopQuicTunnelStatus[],
  input: {
    readonly preparedHttpBaseUrl?: string | null;
    readonly routeHttpBaseUrls: ReadonlyArray<string>;
  },
): readonly DesktopQuicTunnelStatus[] {
  const normalizedPrepared = input.preparedHttpBaseUrl?.replace(/\/+$/, "").toLowerCase();
  const hosts = new Set<string>();
  for (const raw of input.routeHttpBaseUrls) {
    const host = URL.parse(raw)?.hostname.trim().toLowerCase();
    if (host) hosts.add(host);
  }
  return tunnels.filter((tunnel) => {
    if (
      normalizedPrepared &&
      tunnel.localHttpBaseUrl.replace(/\/+$/, "").toLowerCase() === normalizedPrepared
    ) {
      return true;
    }
    return hosts.has(tunnel.remoteHost.trim().toLowerCase());
  });
}

// Health is judged on loss and redundancy, never RTT (long stable paths are healthy).
export function classifyTunnelHealth(tunnel: DesktopQuicTunnelStatus): QuicOverallHealth {
  if (!tunnel.connected) {
    return tunnel.directFallbackAvailable === true
      ? { kind: "https-fallback", tone: "degraded" }
      : { kind: "reconnecting", tone: "offline" };
  }
  const lossPct = Math.max(tunnel.rawLossRate, tunnel.quicLossRate) * 100;
  if (lossPct >= 15) {
    return { kind: "lossy", tone: "degraded", lossPct };
  }
  if (lossPct >= 2 || tunnel.redundancyFactor > 1) {
    return { kind: "protected", tone: "guarded", factor: tunnel.redundancyFactor, lossPct };
  }
  return { kind: "healthy", tone: "healthy", lossPct };
}

export function timeDomain(
  samples: readonly DesktopQuicTelemetrySample[],
  windowMs: number,
  minSpanMs?: number,
): TimeDomain | null {
  const first = samples[0];
  const last = samples.at(-1);
  if (first === undefined || last === undefined) return null;
  if (minSpanMs !== undefined) {
    const spanMs = Math.max(minSpanMs, Math.min(windowMs, last.tsMs - first.tsMs));
    return { startMs: last.tsMs - spanMs, endMs: last.tsMs };
  }
  return { startMs: Math.max(first.tsMs, last.tsMs - windowMs), endMs: last.tsMs };
}

export function xForTime(domain: TimeDomain, tsMs: number, viewport: ChartViewport): number {
  const plotW = viewport.width - viewport.padLeft - viewport.padRight;
  const span = domain.endMs - domain.startMs;
  if (span <= 0) return viewport.padLeft + plotW;
  const ratio = Math.max(0, Math.min(1, (tsMs - domain.startMs) / span));
  return viewport.padLeft + ratio * plotW;
}

function yForValue(value: number, maxVal: number, viewport: ChartViewport): number {
  const plotH = viewport.height - viewport.padTop - viewport.padBottom;
  const scaleMax = Math.max(maxVal, 1e-6);
  const clamped = Math.max(0, Math.min(value, scaleMax));
  return viewport.padTop + plotH - (clamped / scaleMax) * plotH;
}

export function buildPolyline(
  samples: readonly DesktopQuicTelemetrySample[],
  values: readonly number[],
  maxVal: number,
  domain: TimeDomain,
  viewport: ChartViewport,
): string {
  return samples
    .map((s, i) => {
      const x = xForTime(domain, s.tsMs, viewport);
      const y = yForValue(values[i] ?? 0, maxVal, viewport);
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(" ");
}

export function buildAreaPolygon(
  samples: readonly DesktopQuicTelemetrySample[],
  values: readonly number[],
  maxVal: number,
  domain: TimeDomain,
  viewport: ChartViewport,
): string {
  const first = samples[0];
  const last = samples.at(-1);
  if (samples.length < 2 || first === undefined || last === undefined) return "";
  const line = buildPolyline(samples, values, maxVal, domain, viewport);
  const baseY = (viewport.height - viewport.padBottom).toFixed(1);
  const leftX = xForTime(domain, first.tsMs, viewport).toFixed(1);
  const rightX = xForTime(domain, last.tsMs, viewport).toFixed(1);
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

export function extractTelemetrySeries(samples: readonly DesktopQuicTelemetrySample[]) {
  const rttValues = samples.map((s) => s.rttMs);
  const lossValues = samples.map((s) => s.lossPct);
  const dupValues = samples.map((s) => s.redundancyFactor);
  const downValues = samples.map((s) => s.downBytesPerSec ?? 0);
  const upValues = samples.map((s) => s.upBytesPerSec ?? 0);
  const interactiveRates = samples.map(
    (s) =>
      classRate(s, CLASS_IDX_CONTROL) +
      classRate(s, CLASS_IDX_TERMINAL) +
      classRate(s, CLASS_IDX_REALTIME_AUDIO),
  );
  const previewRates = samples.map((s) => classRate(s, CLASS_IDX_PREVIEW_TUNNEL));
  const bulkRates = samples.map(
    (s) => classRate(s, CLASS_IDX_BULK_SNAPSHOT) + classRate(s, CLASS_IDX_BULK_FILE),
  );
  const videoRates = samples.map((s) => classRate(s, CLASS_IDX_REALTIME_MEDIA));

  const maxRtt = Math.max(50, ...rttValues) * 1.15;
  const maxLoss = Math.max(10, ...lossValues) * 1.15;
  const maxThroughput = Math.max(1024, ...downValues, ...upValues) * 1.15;
  const maxActivity =
    Math.max(512, ...interactiveRates, ...previewRates, ...bulkRates, ...videoRates) * 1.15;

  return {
    rttValues,
    lossValues,
    dupValues,
    downValues,
    upValues,
    interactiveRates,
    previewRates,
    bulkRates,
    videoRates,
    maxRtt,
    maxLoss,
    maxThroughput,
    maxActivity,
  };
}
