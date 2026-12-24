import {
  QUIC_RPC_LANE_PRIORITIES,
  QUIC_RPC_LANES,
  type DesktopQuicTelemetrySample,
  type DesktopQuicTunnelStatus,
  type QuicRedundancyMode,
  type QuicRpcLane,
  type QuicTransportClass,
} from "@t3tools/contracts";
import { T, useGT } from "gt-react";
import { useEffect, useRef, useState } from "react";

import { Button } from "../ui/button";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Switch } from "../ui/switch";
import {
  buildAreaPolygon,
  buildPolyline,
  classRate,
  FAST_SAMPLE_INTERVAL_MS,
  FAST_WINDOW_MS,
  formatTickOffset,
  GRAPH_HEIGHT,
  GRAPH_HOVER_FAST_DELAY_MS,
  GRAPH_HOVER_REST_DELAY_MS,
  GRAPH_VELOCITY_WINDOW_MS,
  GRAPH_WIDTH,
  GraphHoverGroup,
  nearestSampleIndex,
  PAD_BOTTOM,
  PAD_LEFT,
  PAD_RIGHT,
  PAD_TOP,
  PLOT_H,
  PLOT_W,
  type PointerSample,
  predictStaysInside,
  SLOW_BUCKET_SPAN_MS,
  SLOW_WINDOW_MS,
  timeDomain,
  timeTickOffsets,
  xForTime,
} from "./quicTelemetryGraph";

type TelemetryChartMode = "health" | "throughput" | "activity";

type TypeHealthTone = "healthy" | "guarded" | "degraded" | "offline" | "bypassed";

type GtFn = ReturnType<typeof useGT>;

interface TrafficClassRow {
  readonly id: QuicTransportClass;
  readonly name: string;
  readonly delivery: string;
  readonly healthLabel: string;
  readonly healthTone: TypeHealthTone;
  readonly detail: string;
  readonly enabled: boolean;
}

const LEGACY_ALPN = "t3-quic/1";

// Wire class order of `classBytesPerSec` (see DesktopQuicTelemetrySample).
const CLASS_IDX_CONTROL = 0;
const CLASS_IDX_TERMINAL = 1;
const CLASS_IDX_REALTIME_AUDIO = 2;
const CLASS_IDX_REALTIME_MEDIA = 3;
const CLASS_IDX_PREVIEW_TUNNEL = 4;
const CLASS_IDX_BULK_SNAPSHOT = 5;
const CLASS_IDX_BULK_FILE = 6;

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
}

function formatRate(bytesPerSec: number): string {
  return `${formatBytes(Math.round(bytesPerSec))}/s`;
}

/** Compact byte-rate label for the narrow y axis ("850B", "12K", "3.4M"). */
function formatRateAxis(bytesPerSec: number): string {
  if (bytesPerSec < 1024) return `${Math.round(bytesPerSec)}B`;
  if (bytesPerSec < 1024 * 1024) {
    const k = bytesPerSec / 1024;
    return `${k < 10 ? k.toFixed(1) : k.toFixed(0)}K`;
  }
  return `${(bytesPerSec / (1024 * 1024)).toFixed(1)}M`;
}

function formatClock(tsMs: number): string {
  if (!Number.isFinite(tsMs) || tsMs <= 0) return "--:--";
  const d = new Date(tsMs);
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function toneClasses(tone: TypeHealthTone): string {
  switch (tone) {
    case "healthy":
      return "border-success/30 bg-success/10 text-success";
    case "guarded":
      return "border-warning/30 bg-warning/10 text-warning";
    case "degraded":
      return "border-warning/45 bg-warning-surface text-warning-foreground";
    case "offline":
      return "border-error/35 bg-error-surface text-error-foreground";
    case "bypassed":
      return "border-border bg-muted/40 text-muted-foreground";
  }
}

function isLegacySession(tunnel: DesktopQuicTunnelStatus | null): boolean {
  return tunnel?.negotiatedAlpn === LEGACY_ALPN;
}

// Health is judged on loss and on how much redundancy the link currently needs. RTT is not a
// health signal: it is set by distance (Germany to Taiwan is ~320 ms on a perfect path), so a
// long but stable path is healthy.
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

export function computeOverallHealth(
  tunnel: DesktopQuicTunnelStatus,
  gt: GtFn,
): {
  readonly label: string;
  readonly tone: TypeHealthTone;
} {
  if (!tunnel.connected) {
    return tunnel.directFallbackAvailable === true
      ? { label: gt`QUIC down · HTTPS fallback`, tone: "degraded" }
      : { label: gt`Reconnecting`, tone: "offline" };
  }
  const lossPct = Math.max(tunnel.rawLossRate, tunnel.quicLossRate) * 100;
  if (lossPct >= 15) {
    return { label: gt`Lossy`, tone: "degraded" };
  }
  if (lossPct >= 2 || tunnel.redundancyFactor > 1) {
    return {
      label: gt`Protected ${{ factor: tunnel.redundancyFactor }}x`,
      tone: "guarded",
    };
  }
  return { label: gt`Healthy`, tone: "healthy" };
}

function buildTrafficClassRows(
  tunnel: DesktopQuicTunnelStatus | null,
  disabledSet: ReadonlySet<QuicTransportClass>,
  gt: GtFn,
): readonly TrafficClassRow[] {
  const connected = tunnel?.connected ?? false;
  // While QUIC is down the tunnel splices loopback traffic onto the direct HTTPS origin path.
  const onDirectFallback = tunnel !== null && !connected && tunnel.directFallbackAvailable === true;
  // A t3-quic/1 server (older bridge build) has no per-type routing, datagrams or bulk sidecar:
  // every loopback connection is spliced raw onto one QUIC stream and counted as control.
  const legacy = connected && isLegacySession(tunnel);
  const disconnectedHealth = (): { label: string; tone: TypeHealthTone } =>
    onDirectFallback
      ? { label: gt`HTTPS fallback`, tone: "degraded" }
      : { label: gt`Offline`, tone: "offline" };
  const lossPct = tunnel ? Math.max(tunnel.rawLossRate, tunnel.quicLossRate) * 100 : 0;
  const rttMs = tunnel?.rttMs ?? 0;
  const dup = tunnel?.redundancyFactor ?? 1;
  const bulkReady = tunnel?.bulkReady === true;
  const bulkDepth = tunnel?.bulkPipelineDepth ?? 0;
  const bulkSent = tunnel?.bulkTransfersSent ?? 0;
  const bulkRecv = tunnel?.bulkTransfersReceived ?? 0;
  const bulkP0 = tunnel?.bulkPriority0Transfers ?? 0;
  const bulkBatches = tunnel?.bulkBatchTransfers ?? 0;
  const directFiles = tunnel?.directFileTransfers ?? 0;
  const bulkFileTransfers =
    tunnel?.bulkFileTransfers ?? Math.max(directFiles, bulkSent + bulkRecv - bulkP0);
  const mdsParities = tunnel?.bulkMdsParitiesSent ?? 0;
  const videoDelivered = tunnel?.videoFramesDelivered ?? 0;
  const videoDropped = tunnel?.videoFramesDropped ?? 0;
  const videoFec = tunnel?.videoFecRecovered ?? 0;
  const videoTotal = videoDelivered + videoDropped;
  const videoDropPct = videoTotal > 0 ? (videoDropped / videoTotal) * 100 : 0;
  const bytes = (value: number | undefined) => formatBytes(value ?? 0);

  const interactiveHealth = (): { label: string; tone: TypeHealthTone } => {
    if (!tunnel) return { label: gt`Idle`, tone: "bypassed" };
    if (!connected) return disconnectedHealth();
    if (lossPct >= 15) return { label: gt`Lossy`, tone: "degraded" };
    if (dup > 1 || lossPct >= 2) return { label: gt`Dup ${{ factor: dup }}x`, tone: "guarded" };
    return { label: gt`Healthy`, tone: "healthy" };
  };

  const legacyRoutedHealth = (): { label: string; tone: TypeHealthTone } => {
    const base = interactiveHealth();
    return base.tone === "healthy" ? { label: gt`Raw stream`, tone: "guarded" } : base;
  };

  const videoHealth = (): { label: string; tone: TypeHealthTone } => {
    if (!tunnel) return { label: gt`Idle`, tone: "bypassed" };
    if (!connected) return disconnectedHealth();
    if (legacy) return { label: gt`No datagrams`, tone: "guarded" };
    if (videoTotal > 0 && videoDropPct >= 15) return { label: gt`Dropping`, tone: "degraded" };
    if (videoFec > 0 || (videoTotal > 0 && videoDropPct >= 3)) {
      return { label: gt`FEC Active`, tone: "guarded" };
    }
    return { label: gt`Datagram Ready`, tone: "healthy" };
  };

  const bulkHealth = (): { label: string; tone: TypeHealthTone } => {
    if (!tunnel) return { label: gt`Idle`, tone: "bypassed" };
    if (!connected) return disconnectedHealth();
    if (legacy) return { label: gt`No sidecar`, tone: "guarded" };
    if (!bulkReady) return { label: gt`Sidecar reconnecting`, tone: "guarded" };
    if (lossPct >= 20) return { label: gt`Heavy FEC`, tone: "degraded" };
    if (mdsParities > 0 || lossPct >= 3) return { label: gt`MDS FEC Active`, tone: "guarded" };
    return { label: gt`${{ lanes: bulkDepth }} Lanes Ready`, tone: "healthy" };
  };

  const ctrlH = interactiveHealth();
  const routedH = legacy ? legacyRoutedHealth() : ctrlH;
  const vidH = videoHealth();
  const blkH = bulkHealth();
  const legacyDelivery = gt`t3-quic/1 raw stream · server has no per-type routing`;
  const bulkFallbackDelivery = legacy
    ? legacyDelivery
    : gt`HTTP over QUIC stream (bulk sidecar reconnecting)`;

  const applyDisabled = (row: Omit<TrafficClassRow, "enabled">): TrafficClassRow => {
    const enabled = !disabledSet.has(row.id);
    if (enabled) {
      return onDirectFallback
        ? { ...row, enabled: true, delivery: gt`QUIC reconnecting · direct HTTPS/TCP meanwhile` }
        : { ...row, enabled: true };
    }
    return {
      ...row,
      enabled: false,
      delivery: gt`QUIC off · direct HTTPS/TCP`,
      healthLabel: gt`Bypassed`,
      healthTone: "bypassed",
    };
  };

  const rawRows: ReadonlyArray<Omit<TrafficClassRow, "enabled">> = [
    {
      id: "control",
      name: gt`Control`,
      delivery: legacy
        ? gt`t3-quic/1 raw stream · adaptive ${{ factor: dup }}x dup`
        : gt`t3-quic/2 stream P100 · adaptive ${{ factor: dup }}x dup`,
      healthLabel: ctrlH.label,
      healthTone: ctrlH.tone,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsControl ?? 0 }} streams · ${{ size: bytes(tunnel.bytesControl) }} · ${{ rtt: rttMs.toFixed(0) }} ms RTT`
        : gt`RPC & orchestration`,
    },
    {
      id: "terminal",
      name: gt`Terminal`,
      delivery: legacy ? legacyDelivery : gt`Dedicated /api/terminals/ws P85 · isolated from /ws`,
      healthLabel: routedH.label,
      healthTone: routedH.tone,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsTerminal ?? 0 }} sessions · ${{ size: bytes(tunnel.bytesTerminal) }}`
        : gt`Interactive PTY sockets`,
    },
    {
      id: "realtime-audio",
      name: gt`Realtime Audio`,
      delivery: legacy ? legacyDelivery : gt`QUIC stream P80 · adaptive ${{ factor: dup }}x dup`,
      healthLabel: routedH.label,
      healthTone: routedH.tone,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsRealtimeAudio ?? 0 }} streams · ${{ size: bytes(tunnel.bytesRealtimeAudio) }}`
        : gt`Live voice streams`,
    },
    {
      id: "realtime-media",
      name: gt`Realtime Video`,
      delivery: legacy
        ? legacyDelivery
        : gt`Unreliable QUIC DATAGRAMs · 25% XOR FEC · stale-frame drop`,
      healthLabel: vidH.label,
      healthTone: vidH.tone,
      detail: tunnel
        ? videoTotal > 0
          ? gt`${{ delivered: videoDelivered }} ok · ${{ fec: videoFec }} FEC · ${{ dropped: videoDropped }} drop (${{ pct: videoDropPct.toFixed(1) }}%)`
          : gt`${{ count: tunnel.streamsRealtimeMedia ?? 0 }} streams · ${{ size: bytes(tunnel.bytesRealtimeMedia) }}`
        : gt`Live preview video frames`,
    },
    {
      id: "preview-tunnel",
      name: gt`Preview Tunnel`,
      delivery: legacy ? legacyDelivery : gt`QUIC stream P25 · ordered local dev TCP`,
      healthLabel: routedH.label,
      healthTone: routedH.tone,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsPreviewTunnel ?? 0 }} tunnels · ${{ size: bytes(tunnel.bytesPreviewTunnel) }}`
        : gt`Forwarded dev ports`,
    },
    {
      id: "bulk-snapshot",
      name: gt`Bulk Snapshot`,
      delivery:
        !tunnel || (bulkReady && !legacy)
          ? gt`t3-quic-bulk/1 P0 express · Zstd · GF(2^8) MDS FEC`
          : bulkFallbackDelivery,
      healthLabel: blkH.label,
      healthTone: blkH.tone,
      detail: tunnel
        ? gt`${{ p0: bulkP0 }} P0 express · ${{ batches: bulkBatches }} DAG batches · ${{ size: bytes(tunnel.bytesBulkSnapshot) }}`
        : gt`Diffs, scrollback & git state`,
    },
    {
      id: "bulk-file",
      name: gt`Bulk File`,
      delivery:
        !tunnel || (bulkReady && !legacy)
          ? gt`t3-quic-bulk/1 P1/P2 · direct-to-disk · MIME Zstd/raw`
          : bulkFallbackDelivery,
      healthLabel: blkH.label,
      healthTone: blkH.tone,
      detail: tunnel
        ? gt`${{ total: bulkFileTransfers }} objects (${{ direct: directFiles }} direct) · ${{ size: formatBytes(tunnel.bytesBulkFile ?? 0) }}`
        : gt`Attachments, files & updates`,
    },
  ];

  return rawRows.map(applyDisabled);
}

interface TelemetryGraphProps {
  readonly title: string;
  readonly spanLabel: string;
  readonly samples: readonly DesktopQuicTelemetrySample[];
  readonly windowMs: number;
  readonly mode: TelemetryChartMode;
  readonly hoverGroup: GraphHoverGroup;
}

function TelemetryGraph({
  title,
  spanLabel,
  samples,
  windowMs,
  mode,
  hoverGroup,
}: TelemetryGraphProps) {
  const gt = useGT();
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const [owner] = useState(() => Symbol("telemetry-graph"));
  const hoverTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const hoverTimerKindRef = useRef<"fast" | "rest" | null>(null);
  const fastSinceRef = useRef<number | null>(null);
  const pendingHoverIdxRef = useRef<number | null>(null);
  const hoverArmedRef = useRef(false);
  const trailRef = useRef<PointerSample[]>([]);

  const clearHoverTimer = () => {
    if (hoverTimerRef.current !== null) {
      clearTimeout(hoverTimerRef.current);
      hoverTimerRef.current = null;
    }
    hoverTimerKindRef.current = null;
  };

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- cancels pending hover timers and this graph's lingering readout on unmount
  useEffect(
    () => () => {
      if (hoverTimerRef.current !== null) clearTimeout(hoverTimerRef.current);
      hoverGroup.release(owner);
    },
    [hoverGroup, owner],
  );

  const arm = () => {
    clearHoverTimer();
    fastSinceRef.current = null;
    hoverArmedRef.current = true;
    setHoverIdx(pendingHoverIdxRef.current);
  };

  const scheduleArm = (kind: "fast" | "rest", delayMs: number) => {
    clearHoverTimer();
    hoverTimerKindRef.current = kind;
    hoverTimerRef.current = setTimeout(
      () => {
        hoverTimerRef.current = null;
        hoverTimerKindRef.current = null;
        arm();
      },
      Math.max(0, delayMs),
    );
  };

  const handleHoverMove = (
    idx: number,
    clientX: number,
    clientY: number,
    now: number,
    rect: DOMRect,
  ) => {
    pendingHoverIdxRef.current = idx;
    if (hoverArmedRef.current) {
      setHoverIdx(idx);
      return;
    }
    // A sibling graph in this row is still showing its readout: take it over without a dwell.
    if (hoverGroup.takeOver(owner)) {
      arm();
      return;
    }
    const trail = trailRef.current;
    trail.push({ x: clientX, y: clientY, t: now });
    while (trail.length > 1 && now - (trail[0]?.t ?? now) > GRAPH_VELOCITY_WINDOW_MS) trail.shift();

    if (predictStaysInside(trail, rect)) {
      // Pointer is slow or heading inward: show after a short dwell counted from when that
      // became true. Keep an already scheduled fast timer instead of restarting it per move.
      if (fastSinceRef.current === null) fastSinceRef.current = now;
      if (hoverTimerKindRef.current !== "fast") {
        scheduleArm("fast", fastSinceRef.current + GRAPH_HOVER_FAST_DELAY_MS - now);
      }
      return;
    }
    // Pointer is sweeping out of the graph: only show once it comes to rest.
    fastSinceRef.current = null;
    scheduleArm("rest", GRAPH_HOVER_REST_DELAY_MS);
  };

  const handleHoverLeave = () => {
    clearHoverTimer();
    fastSinceRef.current = null;
    trailRef.current = [];
    pendingHoverIdxRef.current = null;
    if (hoverArmedRef.current) {
      hoverArmedRef.current = false;
      hoverGroup.startLinger(owner, () => setHoverIdx(null));
      return;
    }
    setHoverIdx(null);
  };

  const domain = timeDomain(samples, windowMs);
  const visible = domain === null ? [] : samples.filter((s) => s.tsMs >= domain.startMs);

  const rttValues = visible.map((s) => s.rttMs);
  const lossValues = visible.map((s) => s.lossPct);
  const dupValues = visible.map((s) => s.redundancyFactor);
  const downValues = visible.map((s) => s.downBytesPerSec ?? 0);
  const upValues = visible.map((s) => s.upBytesPerSec ?? 0);
  const interactiveRates = visible.map(
    (s) =>
      classRate(s, CLASS_IDX_CONTROL) +
      classRate(s, CLASS_IDX_TERMINAL) +
      classRate(s, CLASS_IDX_REALTIME_AUDIO),
  );
  const previewRates = visible.map((s) => classRate(s, CLASS_IDX_PREVIEW_TUNNEL));
  const bulkRates = visible.map(
    (s) => classRate(s, CLASS_IDX_BULK_SNAPSHOT) + classRate(s, CLASS_IDX_BULK_FILE),
  );
  const videoRates = visible.map((s) => classRate(s, CLASS_IDX_REALTIME_MEDIA));

  const maxRtt = Math.max(50, ...rttValues) * 1.15;
  const maxLoss = Math.max(10, ...lossValues) * 1.15;
  const maxThroughput = Math.max(1024, ...downValues, ...upValues) * 1.15;
  const maxActivity =
    Math.max(512, ...interactiveRates, ...previewRates, ...bulkRates, ...videoRates) * 1.15;

  const primaryLabel =
    mode === "health"
      ? `${maxRtt.toFixed(0)}ms`
      : formatRateAxis(mode === "throughput" ? maxThroughput : maxActivity);

  const hovered =
    hoverIdx !== null && hoverIdx >= 0 && hoverIdx < visible.length ? visible[hoverIdx] : undefined;
  const spanMs = domain === null ? 0 : domain.endMs - domain.startMs;
  const tickOffsets = timeTickOffsets(spanMs);

  const line = (values: readonly number[], maxVal: number) =>
    domain === null ? "" : buildPolyline(visible, values, maxVal, domain);
  const area = (values: readonly number[], maxVal: number) =>
    domain === null ? "" : buildAreaPolygon(visible, values, maxVal, domain);

  return (
    <div className="rounded-md border border-border/50 bg-background/60 p-2.5">
      <div className="mb-1.5 flex flex-wrap items-center justify-between gap-2 text-2xs">
        <div className="flex items-center gap-1.5 font-medium text-foreground">
          <span>{title}</span>
          <span className="font-normal text-muted-foreground">{spanLabel}</span>
        </div>
        <div className="flex flex-wrap items-center gap-2.5 text-muted-foreground">
          {mode === "health" ? (
            <>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-info" />
                <T>RTT</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-error" />
                <T>Loss %</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-warning" />
                <T>Dup</T>
              </span>
            </>
          ) : mode === "throughput" ? (
            <>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-success" />
                <T>Down B/s</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-info" />
                <T>Up B/s</T>
              </span>
            </>
          ) : (
            <>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-info" />
                <T>Interactive</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-warning" />
                <T>Preview</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-success" />
                <T>Bulk</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-guest" />
                <T>Video</T>
              </span>
            </>
          )}
        </div>
      </div>

      <svg
        viewBox={`0 0 ${GRAPH_WIDTH} ${GRAPH_HEIGHT}`}
        className="h-28 w-full select-none overflow-visible"
        onMouseLeave={handleHoverLeave}
        onMouseMove={(event) => {
          if (domain === null || visible.length === 0) return;
          const rect = event.currentTarget.getBoundingClientRect();
          const relX = ((event.clientX - rect.left) / Math.max(1, rect.width)) * GRAPH_WIDTH;
          const ratio = Math.max(0, Math.min(1, (relX - PAD_LEFT) / Math.max(1, PLOT_W)));
          const tsMs = domain.startMs + ratio * (domain.endMs - domain.startMs);
          handleHoverMove(
            nearestSampleIndex(visible, domain, tsMs),
            event.clientX,
            event.clientY,
            event.timeStamp,
            rect,
          );
        }}
      >
        {[0, 0.5, 1].map((frac) => {
          const y = PAD_TOP + (1 - frac) * PLOT_H;
          return (
            <line
              key={frac}
              x1={PAD_LEFT}
              x2={GRAPH_WIDTH - PAD_RIGHT}
              y1={y}
              y2={y}
              stroke="currentColor"
              strokeOpacity={0.12}
              strokeDasharray={frac === 0 ? undefined : "2 3"}
            />
          );
        })}

        <text
          x={PAD_LEFT - 4}
          y={PAD_TOP + 4}
          textAnchor="end"
          fontSize="8.5"
          fill="currentColor"
          opacity={0.55}
        >
          {primaryLabel}
        </text>
        <text
          x={PAD_LEFT - 4}
          y={GRAPH_HEIGHT - PAD_BOTTOM + 3}
          textAnchor="end"
          fontSize="8.5"
          fill="currentColor"
          opacity={0.55}
        >
          0
        </text>

        {domain === null ? (
          <text
            x={GRAPH_WIDTH / 2}
            y={GRAPH_HEIGHT / 2}
            textAnchor="middle"
            fontSize="10"
            fill="currentColor"
            opacity={0.45}
          >
            {gt`Collecting samples...`}
          </text>
        ) : mode === "health" ? (
          <>
            <polygon
              className="text-info"
              points={area(rttValues, maxRtt)}
              fill="currentColor"
              fillOpacity={0.14}
            />
            <polyline
              className="text-info"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.6"
              points={line(rttValues, maxRtt)}
            />
            <polyline
              className="text-error"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={line(lossValues, maxLoss)}
            />
            <polyline
              className="text-warning"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.2"
              strokeDasharray="3 2"
              points={line(dupValues, 3.2)}
            />
          </>
        ) : mode === "throughput" ? (
          <>
            <polygon
              className="text-success"
              points={area(downValues, maxThroughput)}
              fill="currentColor"
              fillOpacity={0.15}
            />
            <polyline
              className="text-success"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.6"
              points={line(downValues, maxThroughput)}
            />
            <polyline
              className="text-info"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={line(upValues, maxThroughput)}
            />
          </>
        ) : (
          <>
            <polyline
              className="text-info"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={line(interactiveRates, maxActivity)}
            />
            <polyline
              className="text-warning"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={line(previewRates, maxActivity)}
            />
            <polyline
              className="text-success"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={line(bulkRates, maxActivity)}
            />
            <polyline
              className="text-guest"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={line(videoRates, maxActivity)}
            />
          </>
        )}

        {hovered !== undefined && domain !== null ? (
          <line
            x1={xForTime(domain, hovered.tsMs)}
            x2={xForTime(domain, hovered.tsMs)}
            y1={PAD_TOP}
            y2={GRAPH_HEIGHT - PAD_BOTTOM}
            stroke="currentColor"
            strokeOpacity={0.35}
            strokeWidth="1"
          />
        ) : null}

        {domain !== null
          ? tickOffsets.map((offsetMs) => {
              const x = xForTime(domain, domain.endMs - offsetMs);
              const anchor = offsetMs === 0 ? "end" : x - PAD_LEFT < 14 ? "start" : "middle";
              return (
                <g key={offsetMs}>
                  {offsetMs === 0 ? null : (
                    <line
                      x1={x}
                      x2={x}
                      y1={PAD_TOP}
                      y2={GRAPH_HEIGHT - PAD_BOTTOM}
                      stroke="currentColor"
                      strokeOpacity={0.07}
                    />
                  )}
                  <text
                    x={x}
                    y={GRAPH_HEIGHT - 3}
                    textAnchor={anchor}
                    fontSize="8.5"
                    fill="currentColor"
                    opacity={0.55}
                  >
                    {offsetMs === 0 ? gt`now` : formatTickOffset(offsetMs)}
                  </text>
                </g>
              );
            })
          : null}
      </svg>

      {hovered ? (
        <div className="mt-1 flex flex-wrap items-center justify-between gap-2 border-t border-border/40 pt-1 font-mono text-2xs text-muted-foreground">
          <span>{formatClock(hovered.tsMs)}</span>
          <span>
            {mode === "health"
              ? gt`RTT ${{ rtt: hovered.rttMs.toFixed(1) }}ms · loss ${{
                  loss: hovered.lossPct.toFixed(1),
                }}% · ${{ factor: hovered.redundancyFactor }}x dup`
              : mode === "throughput"
                ? gt`down ${{ down: formatRate(hovered.downBytesPerSec ?? 0) }} · up ${{
                    up: formatRate(hovered.upBytesPerSec ?? 0),
                  }} · video ${{ fps: hovered.videoFps.toFixed(1) }} fps`
                : gt`interactive ${{
                    interactive: formatRate(
                      classRate(hovered, CLASS_IDX_CONTROL) +
                        classRate(hovered, CLASS_IDX_TERMINAL) +
                        classRate(hovered, CLASS_IDX_REALTIME_AUDIO),
                    ),
                  }} · preview ${{
                    preview: formatRate(classRate(hovered, CLASS_IDX_PREVIEW_TUNNEL)),
                  }} · bulk ${{
                    bulk: formatRate(
                      classRate(hovered, CLASS_IDX_BULK_SNAPSHOT) +
                        classRate(hovered, CLASS_IDX_BULK_FILE),
                    ),
                  }} · video ${{
                    video: formatRate(classRate(hovered, CLASS_IDX_REALTIME_MEDIA)),
                  }}`}
          </span>
        </div>
      ) : null}
    </div>
  );
}

function rpcLaneDisplayName(lane: QuicRpcLane, gt: GtFn): string {
  switch (lane) {
    case "rpc-actions":
      return gt`Actions`;
    case "rpc-config":
      return gt`Config`;
    case "rpc-shell":
      return gt`Shell`;
    case "rpc-thread":
      return gt`Threads`;
    case "rpc-terminal":
      return gt`Terminal`;
    case "rpc-reads":
      return gt`Reads`;
    case "rpc-telemetry":
      return gt`Telemetry`;
  }
}

function RpcLanesStrip({ tunnel }: { readonly tunnel: DesktopQuicTunnelStatus }) {
  const gt = useGT();
  const streams = tunnel.rpcLaneStreams;
  const bytes = tunnel.rpcLaneBytes;
  const active = tunnel.rpcLaneActiveStreams;
  if (!streams && !bytes) return null;
  const totalStreams = (streams ?? []).reduce((sum, count) => sum + count, 0);
  if (totalStreams === 0 && isLegacySession(tunnel)) return null;

  return (
    <div className="space-y-1.5 rounded-md border border-border/50 bg-background/50 p-2.5">
      <div className="flex flex-wrap items-center justify-between gap-2 text-2xs">
        <span className="font-medium text-foreground">{gt`Logical QUIC RPC streams`}</span>
        <span className="font-mono text-muted-foreground">
          {gt`${{ count: totalStreams }} streams across ${{ lanes: QUIC_RPC_LANES.length }} isolated lanes`}
        </span>
      </div>
      <div className="grid grid-cols-2 gap-1.5 sm:grid-cols-4 lg:grid-cols-7">
        {QUIC_RPC_LANES.map((lane, idx) => {
          const count = streams?.[idx] ?? 0;
          const activeCount = active?.[idx] ?? 0;
          const laneBytes = bytes?.[idx] ?? 0;
          const priority = QUIC_RPC_LANE_PRIORITIES[lane];
          return (
            <div
              key={lane}
              className="rounded border border-border/40 bg-muted/20 px-2 py-1.5 text-2xs"
            >
              <div className="flex items-center justify-between gap-1">
                <span className="font-medium text-foreground">{rpcLaneDisplayName(lane, gt)}</span>
                <span className="font-mono text-muted-foreground">{`P${priority}`}</span>
              </div>
              <div className="mt-0.5 font-mono text-muted-foreground">
                {activeCount > 0
                  ? gt`${{ active: activeCount }} active · ${{ total: count }}`
                  : gt`${{ count }} streams`}
              </div>
              <div className="font-mono text-muted-foreground">{formatBytes(laneBytes)}</div>
            </div>
          );
        })}
      </div>
    </div>
  );
}

function TrafficClassTable({
  rows,
  onToggleClass,
}: {
  readonly rows: readonly TrafficClassRow[];
  readonly onToggleClass: (transportClass: QuicTransportClass, enabled: boolean) => void;
}) {
  const gt = useGT();
  return (
    <div className="overflow-x-auto rounded-md border border-border/50 bg-background/50">
      <table className="w-full border-collapse text-left text-2xs">
        <thead>
          <tr className="border-b border-border/50 text-muted-foreground">
            <th className="px-2.5 py-1.5 font-medium">{gt`Traffic type`}</th>
            <th className="px-2.5 py-1.5 font-medium">{gt`QUIC`}</th>
            <th className="px-2.5 py-1.5 font-medium">{gt`Transport`}</th>
            <th className="px-2.5 py-1.5 font-medium">{gt`Health`}</th>
            <th className="px-2.5 py-1.5 text-right font-medium">{gt`Live detail`}</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-border/40">
          {rows.map((row) => (
            <tr key={row.id} className={row.enabled ? undefined : "opacity-75"}>
              <td className="whitespace-nowrap px-2.5 py-1.5 font-medium text-foreground">
                {row.name}
              </td>
              <td className="whitespace-nowrap px-2.5 py-1.5">
                <Switch
                  checked={row.enabled}
                  onCheckedChange={(checked) => onToggleClass(row.id, Boolean(checked))}
                  aria-label={gt`Use QUIC for ${{ category: row.name }}`}
                />
              </td>
              <td className="px-2.5 py-1.5 font-mono text-muted-foreground">{row.delivery}</td>
              <td className="whitespace-nowrap px-2.5 py-1.5">
                <span
                  className={`inline-flex rounded-full border px-1.5 py-0.5 font-medium ${toneClasses(row.healthTone)}`}
                >
                  {row.healthLabel}
                </span>
              </td>
              <td className="whitespace-nowrap px-2.5 py-1.5 text-right font-mono text-muted-foreground">
                {row.detail}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

interface TunnelTelemetryCardProps {
  readonly tunnel: DesktopQuicTunnelStatus;
  readonly chartMode: TelemetryChartMode;
  readonly disabledSet: ReadonlySet<QuicTransportClass>;
  readonly onToggleClass: (transportClass: QuicTransportClass, enabled: boolean) => void;
}

function TunnelTelemetryCard({
  tunnel,
  chartMode,
  disabledSet,
  onToggleClass,
}: TunnelTelemetryCardProps) {
  const gt = useGT();
  const [hoverGroup] = useState(() => new GraphHoverGroup());
  const overall = computeOverallHealth(tunnel, gt);
  const lossPct = Math.max(tunnel.rawLossRate, tunnel.quicLossRate) * 100;
  const rows = buildTrafficClassRows(tunnel, disabledSet, gt);
  const samples1h = tunnel.history1h ?? [];
  const samples5m = tunnel.history5m ?? [];
  const legacy = tunnel.connected && isLegacySession(tunnel);
  const alpnLabel = tunnel.negotiatedAlpn ?? "t3-quic/2";

  // Until the tunnel has more history than the fast graph can hold, the 1 h graph would only
  // repeat the same span at a coarser resolution, so only the fast graph is shown.
  const newestMs = Math.max(samples5m.at(-1)?.tsMs ?? 0, samples1h.at(-1)?.tsMs ?? 0);
  const oldestMs = Math.min(
    samples5m[0]?.tsMs ?? Number.POSITIVE_INFINITY,
    (samples1h[0]?.tsMs ?? Number.POSITIVE_INFINITY) - SLOW_BUCKET_SPAN_MS,
  );
  const historySpanMs = Number.isFinite(oldestMs) ? newestMs - oldestMs : 0;
  const showSlowGraph = historySpanMs >= FAST_WINDOW_MS - FAST_SAMPLE_INTERVAL_MS;

  return (
    <div className="space-y-2.5 rounded-lg border border-border/60 bg-muted/20 p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2 font-mono text-2xs">
          <span className="font-medium text-foreground">
            {`${tunnel.remoteHost}:${tunnel.quicPort}`}
          </span>
          <span
            className={`rounded-full border px-2 py-0.5 font-sans text-2xs font-medium ${toneClasses(overall.tone)}`}
          >
            {overall.label}
          </span>
          <span className="text-muted-foreground">
            {tunnel.bulkReady && !legacy
              ? gt`${{ alpn: alpnLabel }} + bulk (${{ lanes: tunnel.bulkPipelineDepth ?? 0 }} lanes)`
              : alpnLabel}
          </span>
        </div>
        <div className="font-mono text-2xs text-muted-foreground">
          {gt`${{ factor: tunnel.redundancyFactor }}x | RTT ${{
            rtt: tunnel.rttMs.toFixed(1),
          }} ms | loss ${{ loss: lossPct.toFixed(1) }}% | dup ${{
            sent: tunnel.duplicatesSent,
          }}/${{ dropped: tunnel.duplicatesDroppedRx }} | mig ${{
            migrations: tunnel.migrations,
          }} | ↓${{ down: formatBytes(tunnel.bytesDown ?? 0) }} ↑${{
            up: formatBytes(tunnel.bytesUp ?? 0),
          }}`}
          {(tunnel.zeroRttAttempts ?? 0) > 0
            ? ` | ${gt`0-RTT ${{ accepted: tunnel.zeroRttAccepted ?? 0 }}/${{
                attempts: tunnel.zeroRttAttempts ?? 0,
              }}${
                (tunnel.zeroRttPrefetchHits ?? 0) > 0
                  ? ` (${tunnel.zeroRttPrefetchHits} prefetch)`
                  : ""
              }`}`
            : null}
        </div>
      </div>

      {!tunnel.connected ? (
        <div className="rounded-md border border-warning/30 bg-warning/5 px-2.5 py-1.5 font-mono text-2xs text-muted-foreground">
          {tunnel.directFallbackAvailable === true
            ? gt`QUIC session down; ${{ count: tunnel.directFallbackConnections ?? 0 }} connections served over direct HTTPS while it retries.`
            : gt`QUIC session down and no direct HTTPS fallback is configured; retrying.`}
          {tunnel.lastReconnectError
            ? gt` Last dial error: ${{ error: tunnel.lastReconnectError }}`
            : null}
        </div>
      ) : legacy ? (
        <div className="rounded-md border border-warning/30 bg-warning/5 px-2.5 py-1.5 font-mono text-2xs text-muted-foreground">
          {gt`The server only speaks t3-quic/1 (older bridge build): all traffic shares raw QUIC streams without per-type routing, datagram video or the bulk sidecar. Update the server to get t3-quic/2.`}
        </div>
      ) : null}

      <div className={`grid grid-cols-1 gap-2.5 ${showSlowGraph ? "xl:grid-cols-2" : ""}`}>
        {showSlowGraph ? (
          <TelemetryGraph
            title={gt`Last 1 hour`}
            spanLabel={gt`30s buckets (${{ count: samples1h.length }})`}
            samples={samples1h}
            windowMs={SLOW_WINDOW_MS}
            mode={chartMode}
            hoverGroup={hoverGroup}
          />
        ) : null}
        <TelemetryGraph
          title={gt`Last 5 minutes`}
          spanLabel={gt`2s live (${{ count: samples5m.length }})`}
          samples={samples5m}
          windowMs={FAST_WINDOW_MS}
          mode={chartMode}
          hoverGroup={hoverGroup}
        />
      </div>

      <TrafficClassTable rows={rows} onToggleClass={onToggleClass} />
      <RpcLanesStrip tunnel={tunnel} />
    </div>
  );
}

export function QuicConnectionTelemetry({
  tunnels,
  disabledClasses,
  onToggleClass,
  redundancyMode,
  onChangeRedundancyMode,
  onMigratePath,
  emptyLabel,
}: {
  readonly tunnels: readonly DesktopQuicTunnelStatus[];
  readonly disabledClasses: ReadonlyArray<QuicTransportClass>;
  readonly onToggleClass: (transportClass: QuicTransportClass, enabled: boolean) => void;
  readonly redundancyMode?: QuicRedundancyMode;
  readonly onChangeRedundancyMode?: (mode: QuicRedundancyMode) => void;
  readonly onMigratePath?: () => void;
  readonly emptyLabel?: string;
}) {
  const gt = useGT();
  const [chartMode, setChartMode] = useState<TelemetryChartMode>("health");
  const disabledSet = new Set<QuicTransportClass>(disabledClasses);
  const redundancyLabels: Record<QuicRedundancyMode, string> = {
    auto: gt`Adaptive (1x-3x)`,
    "1": gt`Fixed 1x`,
    "2": gt`Fixed 2x`,
    "3": gt`Fixed 3x`,
    off: gt`Off (plain QUIC)`,
  };

  const controlsBar =
    onChangeRedundancyMode || onMigratePath ? (
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-2xs text-muted-foreground">
          <T>Packet duplication mode</T>
        </span>
        <div className="flex items-center gap-2">
          {onChangeRedundancyMode && redundancyMode !== undefined ? (
            <Select
              value={redundancyMode}
              onValueChange={(nextValue) => {
                if (
                  nextValue === "auto" ||
                  nextValue === "1" ||
                  nextValue === "2" ||
                  nextValue === "3" ||
                  nextValue === "off"
                ) {
                  onChangeRedundancyMode(nextValue);
                }
              }}
            >
              <SelectTrigger size="sm" className="w-44" aria-label={gt`Packet duplication mode`}>
                <SelectValue>
                  {(value: string | null) =>
                    value && value in redundancyLabels
                      ? redundancyLabels[value as QuicRedundancyMode]
                      : redundancyLabels.auto
                  }
                </SelectValue>
              </SelectTrigger>
              <SelectPopup align="end" alignItemWithTrigger={false}>
                {(Object.keys(redundancyLabels) as QuicRedundancyMode[]).map((mode) => (
                  <SelectItem key={mode} hideIndicator value={mode}>
                    {redundancyLabels[mode]}
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
          ) : null}
          {onMigratePath ? (
            <Button size="sm" variant="outline" onClick={onMigratePath}>
              <T>Migrate path</T>
            </Button>
          ) : null}
        </div>
      </div>
    ) : null;

  if (tunnels.length === 0) {
    const idleRows = buildTrafficClassRows(null, disabledSet, gt);
    return (
      <div className="space-y-2.5 text-xs">
        {controlsBar}
        <div className="text-2xs font-medium text-muted-foreground">
          {emptyLabel ?? gt`Per-category QUIC routing (no active remote QUIC tunnel yet)`}
        </div>
        <TrafficClassTable rows={idleRows} onToggleClass={onToggleClass} />
      </div>
    );
  }

  return (
    <div className="space-y-3 text-xs">
      {controlsBar}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-2xs font-medium text-muted-foreground">
          {gt`Connection telemetry & per-type transport health`}
        </span>
        <div className="inline-flex rounded-md border border-border/60 bg-muted/30 p-0.5 text-2xs">
          {(
            [
              ["health", gt`Health`],
              ["throughput", gt`Throughput`],
              ["activity", gt`By type`],
            ] as const
          ).map(([modeKey, label]) => (
            <button
              key={modeKey}
              type="button"
              onClick={() => setChartMode(modeKey)}
              className={`rounded px-2 py-0.5 transition-colors ${
                chartMode === modeKey
                  ? "bg-background font-medium text-foreground shadow-xs"
                  : "text-muted-foreground hover:text-foreground"
              }`}
            >
              {label}
            </button>
          ))}
        </div>
      </div>

      {tunnels.map((tunnel) => (
        <TunnelTelemetryCard
          key={tunnel.key}
          tunnel={tunnel}
          chartMode={chartMode}
          disabledSet={disabledSet}
          onToggleClass={onToggleClass}
        />
      ))}
    </div>
  );
}
