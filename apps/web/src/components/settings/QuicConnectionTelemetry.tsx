import type {
  DesktopQuicTelemetrySample,
  DesktopQuicTunnelStatus,
  QuicTransportClass,
} from "@t3tools/contracts";
import { T, useGT } from "gt-react";
import { useEffect, useRef, useState } from "react";

import { Switch } from "../ui/switch";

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

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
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

function computeOverallHealth(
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
  if (lossPct >= 15 || tunnel.rttMs >= 300) {
    return { label: gt`Lossy`, tone: "degraded" };
  }
  if (lossPct >= 2 || tunnel.redundancyFactor > 1 || tunnel.rttMs >= 140) {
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
  const bulkBytes = (tunnel?.bulkBytesSent ?? 0) + (tunnel?.bulkBytesReceived ?? 0);
  const bulkP0 = tunnel?.bulkPriority0Transfers ?? 0;
  const bulkBatches = tunnel?.bulkBatchTransfers ?? 0;
  const directFiles = tunnel?.directFileTransfers ?? 0;
  const mdsParities = tunnel?.bulkMdsParitiesSent ?? 0;
  const videoDelivered = tunnel?.videoFramesDelivered ?? 0;
  const videoDropped = tunnel?.videoFramesDropped ?? 0;
  const videoFec = tunnel?.videoFecRecovered ?? 0;
  const videoTotal = videoDelivered + videoDropped;
  const videoDropPct = videoTotal > 0 ? (videoDropped / videoTotal) * 100 : 0;

  const interactiveHealth = (): { label: string; tone: TypeHealthTone } => {
    if (!tunnel) return { label: gt`Idle`, tone: "bypassed" };
    if (!connected) return disconnectedHealth();
    if (lossPct >= 15 || rttMs >= 280) return { label: gt`Degraded`, tone: "degraded" };
    if (dup > 1 || lossPct >= 2) return { label: gt`Dup ${{ factor: dup }}x`, tone: "guarded" };
    return { label: gt`Healthy`, tone: "healthy" };
  };

  const videoHealth = (): { label: string; tone: TypeHealthTone } => {
    if (!tunnel) return { label: gt`Idle`, tone: "bypassed" };
    if (!connected) return disconnectedHealth();
    if (videoTotal > 0 && videoDropPct >= 15) return { label: gt`Dropping`, tone: "degraded" };
    if (videoFec > 0 || (videoTotal > 0 && videoDropPct >= 3)) {
      return { label: gt`FEC Active`, tone: "guarded" };
    }
    return { label: gt`Datagram Ready`, tone: "healthy" };
  };

  const bulkHealth = (): { label: string; tone: TypeHealthTone } => {
    if (!tunnel) return { label: gt`Idle`, tone: "bypassed" };
    if (!connected) return disconnectedHealth();
    if (!bulkReady) return { label: gt`Stream Fallback`, tone: "guarded" };
    if (lossPct >= 20) return { label: gt`Heavy FEC`, tone: "degraded" };
    if (mdsParities > 0 || lossPct >= 3) return { label: gt`MDS FEC Active`, tone: "guarded" };
    return { label: gt`${{ lanes: bulkDepth }} Lanes Ready`, tone: "healthy" };
  };

  const ctrlH = interactiveHealth();
  const vidH = videoHealth();
  const blkH = bulkHealth();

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
      delivery: gt`t3-quic/2 stream P100 · adaptive ${{ factor: dup }}x dup`,
      healthLabel: ctrlH.label,
      healthTone: ctrlH.tone,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsControl ?? 0 }} streams · ${{ rtt: rttMs.toFixed(0) }} ms RTT`
        : gt`RPC & orchestration`,
    },
    {
      id: "terminal",
      name: gt`Terminal`,
      delivery: gt`Dedicated /api/terminals/ws P85 · isolated from /ws`,
      healthLabel: ctrlH.label,
      healthTone: ctrlH.tone,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsTerminal ?? 0 }} sessions · zero /ws HoL`
        : gt`Interactive PTY sockets`,
    },
    {
      id: "realtime-audio",
      name: gt`Realtime Audio`,
      delivery: gt`QUIC stream P80 · adaptive ${{ factor: dup }}x dup`,
      healthLabel: ctrlH.label,
      healthTone: ctrlH.tone,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsRealtimeAudio ?? 0 }} streams`
        : gt`Live voice streams`,
    },
    {
      id: "realtime-media",
      name: gt`Realtime Video`,
      delivery: gt`Unreliable QUIC DATAGRAMs · 25% XOR FEC · stale-frame drop`,
      healthLabel: vidH.label,
      healthTone: vidH.tone,
      detail: tunnel
        ? videoTotal > 0
          ? gt`${{ delivered: videoDelivered }} ok · ${{ fec: videoFec }} FEC · ${{ dropped: videoDropped }} drop (${{ pct: videoDropPct.toFixed(1) }}%)`
          : gt`${{ count: tunnel.streamsRealtimeMedia ?? 0 }} streams · 0-RTT FEC ready`
        : gt`Live preview video frames`,
    },
    {
      id: "preview-tunnel",
      name: gt`Preview Tunnel`,
      delivery: gt`QUIC stream P25 · ordered local dev TCP`,
      healthLabel: ctrlH.label,
      healthTone: ctrlH.tone,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsPreviewTunnel ?? 0 }} tunnels`
        : gt`Forwarded dev ports`,
    },
    {
      id: "bulk-snapshot",
      name: gt`Bulk Snapshot`,
      delivery:
        !tunnel || bulkReady
          ? gt`t3-quic-bulk/1 P0 express · Zstd · GF(2^8) MDS FEC`
          : gt`HTTP stream fallback (bulk sidecar reconnecting)`,
      healthLabel: blkH.label,
      healthTone: blkH.tone,
      detail: tunnel
        ? gt`${{ p0: bulkP0 }} P0 express · ${{ batches: bulkBatches }} DAG batches · ${{ mbps: (tunnel.bulkGoodputMbps ?? 0).toFixed(1) }} Mbps`
        : gt`Diffs, scrollback & git state`,
    },
    {
      id: "bulk-file",
      name: gt`Bulk File`,
      delivery:
        !tunnel || bulkReady
          ? gt`t3-quic-bulk/1 P1/P2 · direct-to-disk · MIME Zstd/raw`
          : gt`HTTP stream fallback (bulk sidecar reconnecting)`,
      healthLabel: blkH.label,
      healthTone: blkH.tone,
      detail: tunnel
        ? gt`${{ total: bulkSent + bulkRecv }} objects (${{ direct: directFiles }} direct) · ${{ size: formatBytes(bulkBytes) }}`
        : gt`Attachments, files & updates`,
    },
  ];

  return rawRows.map(applyDisabled);
}

function buildPolyline(
  values: readonly number[],
  maxVal: number,
  width: number,
  height: number,
  padLeft: number,
  padRight: number,
  padTop: number,
  padBottom: number,
): string {
  if (values.length === 0) return "";
  const plotW = Math.max(1, width - padLeft - padRight);
  const plotH = Math.max(1, height - padTop - padBottom);
  const denom = Math.max(1, values.length - 1);
  const scaleMax = Math.max(maxVal, 1e-6);
  return values
    .map((v, i) => {
      const x = values.length === 1 ? padLeft + plotW : padLeft + (i / denom) * plotW;
      const clamped = Math.max(0, Math.min(v, scaleMax));
      const y = padTop + plotH - (clamped / scaleMax) * plotH;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(" ");
}

function buildAreaPolygon(
  values: readonly number[],
  maxVal: number,
  width: number,
  height: number,
  padLeft: number,
  padRight: number,
  padTop: number,
  padBottom: number,
): string {
  if (values.length < 2) return "";
  const line = buildPolyline(values, maxVal, width, height, padLeft, padRight, padTop, padBottom);
  const baseY = (height - padBottom).toFixed(1);
  const rightX = (width - padRight).toFixed(1);
  const leftX = padLeft.toFixed(1);
  return `${leftX},${baseY} ${line} ${rightX},${baseY}`;
}

interface TelemetryGraphProps {
  readonly title: string;
  readonly spanLabel: string;
  readonly xTicks: readonly string[];
  readonly samples: readonly DesktopQuicTelemetrySample[];
  readonly mode: TelemetryChartMode;
}

// Pointer must rest on a graph this long before the crosshair and readout appear,
// so sweeping the cursor across the Labs panel does not flash readouts.
const GRAPH_HOVER_DELAY_MS = 500;

function TelemetryGraph({ title, spanLabel, xTicks, samples, mode }: TelemetryGraphProps) {
  const gt = useGT();
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const hoverTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const pendingHoverIdxRef = useRef<number | null>(null);
  const hoverArmedRef = useRef(false);

  const clearHoverTimer = () => {
    if (hoverTimerRef.current !== null) {
      clearTimeout(hoverTimerRef.current);
      hoverTimerRef.current = null;
    }
  };

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- cancels the pending hover-delay timer on unmount
  useEffect(
    () => () => {
      if (hoverTimerRef.current !== null) clearTimeout(hoverTimerRef.current);
    },
    [],
  );

  const handleHoverMove = (idx: number) => {
    pendingHoverIdxRef.current = idx;
    if (hoverArmedRef.current) {
      setHoverIdx(idx);
      return;
    }
    // Restart the dwell timer on every move until the pointer has rested for the full delay.
    clearHoverTimer();
    hoverTimerRef.current = setTimeout(() => {
      hoverTimerRef.current = null;
      hoverArmedRef.current = true;
      setHoverIdx(pendingHoverIdxRef.current);
    }, GRAPH_HOVER_DELAY_MS);
  };

  const handleHoverLeave = () => {
    clearHoverTimer();
    hoverArmedRef.current = false;
    pendingHoverIdxRef.current = null;
    setHoverIdx(null);
  };
  const width = 460;
  const height = 112;
  const padLeft = 34;
  const padRight = 10;
  const padTop = 10;
  const padBottom = 18;

  const rttValues = samples.map((s) => s.rttMs);
  const lossValues = samples.map((s) => s.lossPct);
  const dupValues = samples.map((s) => s.redundancyFactor);
  const goodputValues = samples.map((s) => s.bulkGoodputMbps);
  const fpsValues = samples.map((s) => s.videoFps);
  const interactiveActivity = samples.map(
    (s) => s.deltaControl + s.deltaTerminal + s.deltaRealtimeAudio,
  );
  const bulkActivity = samples.map((s) => s.deltaBulkTransfers);
  const videoActivity = samples.map((s) => s.deltaVideoDelivered + s.deltaVideoDropped);

  const maxRtt = Math.max(50, ...rttValues) * 1.15;
  const maxLoss = Math.max(10, ...lossValues) * 1.15;
  const maxGoodput = Math.max(5, ...goodputValues) * 1.15;
  const maxFps = Math.max(15, ...fpsValues) * 1.15;
  const maxActivity = Math.max(4, ...interactiveActivity, ...bulkActivity, ...videoActivity) * 1.15;

  const primaryLabel =
    mode === "health"
      ? `${maxRtt.toFixed(0)}ms`
      : mode === "throughput"
        ? `${maxGoodput.toFixed(0)}M`
        : `${Math.ceil(maxActivity)}`;

  const hovered =
    hoverIdx !== null && hoverIdx >= 0 && hoverIdx < samples.length ? samples[hoverIdx] : undefined;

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
                <T>Bulk Mbps</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-guest" />
                <T>Video FPS</T>
              </span>
            </>
          ) : (
            <>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-info" />
                <T>Interactive</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-success" />
                <T>Bulk</T>
              </span>
              <span className="inline-flex items-center gap-1">
                <span className="inline-block size-2 rounded-full bg-guest" />
                <T>Video frames</T>
              </span>
            </>
          )}
        </div>
      </div>

      <svg
        viewBox={`0 0 ${width} ${height}`}
        className="h-28 w-full select-none overflow-visible"
        onMouseLeave={handleHoverLeave}
        onMouseMove={(event) => {
          if (samples.length === 0) return;
          const rect = event.currentTarget.getBoundingClientRect();
          const relX = ((event.clientX - rect.left) / Math.max(1, rect.width)) * width;
          const plotW = width - padLeft - padRight;
          const ratio = Math.max(0, Math.min(1, (relX - padLeft) / Math.max(1, plotW)));
          handleHoverMove(Math.round(ratio * (samples.length - 1)));
        }}
      >
        {[0, 0.5, 1].map((frac) => {
          const y = padTop + (1 - frac) * (height - padTop - padBottom);
          return (
            <line
              key={frac}
              x1={padLeft}
              x2={width - padRight}
              y1={y}
              y2={y}
              stroke="currentColor"
              strokeOpacity={0.12}
              strokeDasharray={frac === 0 ? undefined : "2 3"}
            />
          );
        })}

        <text
          x={padLeft - 4}
          y={padTop + 4}
          textAnchor="end"
          fontSize="8.5"
          fill="currentColor"
          opacity={0.55}
        >
          {primaryLabel}
        </text>
        <text
          x={padLeft - 4}
          y={height - padBottom + 3}
          textAnchor="end"
          fontSize="8.5"
          fill="currentColor"
          opacity={0.55}
        >
          0
        </text>

        {samples.length === 0 ? (
          <text
            x={width / 2}
            y={height / 2}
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
              points={buildAreaPolygon(
                rttValues,
                maxRtt,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
              fill="currentColor"
              fillOpacity={0.14}
            />
            <polyline
              className="text-info"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.6"
              points={buildPolyline(
                rttValues,
                maxRtt,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
            />
            <polyline
              className="text-error"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={buildPolyline(
                lossValues,
                maxLoss,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
            />
            <polyline
              className="text-warning"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.2"
              strokeDasharray="3 2"
              points={buildPolyline(
                dupValues,
                3.2,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
            />
          </>
        ) : mode === "throughput" ? (
          <>
            <polygon
              className="text-success"
              points={buildAreaPolygon(
                goodputValues,
                maxGoodput,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
              fill="currentColor"
              fillOpacity={0.15}
            />
            <polyline
              className="text-success"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.6"
              points={buildPolyline(
                goodputValues,
                maxGoodput,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
            />
            <polyline
              className="text-guest"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={buildPolyline(
                fpsValues,
                maxFps,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
            />
          </>
        ) : (
          <>
            <polyline
              className="text-info"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={buildPolyline(
                interactiveActivity,
                maxActivity,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
            />
            <polyline
              className="text-success"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={buildPolyline(
                bulkActivity,
                maxActivity,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
            />
            <polyline
              className="text-guest"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              points={buildPolyline(
                videoActivity,
                maxActivity,
                width,
                height,
                padLeft,
                padRight,
                padTop,
                padBottom,
              )}
            />
          </>
        )}

        {hoverIdx !== null && samples.length > 0 ? (
          <line
            x1={
              samples.length === 1
                ? width - padRight
                : padLeft +
                  (hoverIdx / Math.max(1, samples.length - 1)) * (width - padLeft - padRight)
            }
            x2={
              samples.length === 1
                ? width - padRight
                : padLeft +
                  (hoverIdx / Math.max(1, samples.length - 1)) * (width - padLeft - padRight)
            }
            y1={padTop}
            y2={height - padBottom}
            stroke="currentColor"
            strokeOpacity={0.35}
            strokeWidth="1"
          />
        ) : null}

        {xTicks.map((tick, idx) => {
          const x = padLeft + (idx / Math.max(1, xTicks.length - 1)) * (width - padLeft - padRight);
          return (
            <text
              key={tick}
              x={x}
              y={height - 3}
              textAnchor={idx === 0 ? "start" : idx === xTicks.length - 1 ? "end" : "middle"}
              fontSize="8.5"
              fill="currentColor"
              opacity={0.55}
            >
              {tick}
            </text>
          );
        })}
      </svg>

      {hovered ? (
        <div className="mt-1 flex flex-wrap items-center justify-between gap-2 border-t border-border/40 pt-1 font-mono text-2xs text-muted-foreground">
          <span>{formatClock(hovered.tsMs)}</span>
          <span>
            {gt`RTT ${{ rtt: hovered.rttMs.toFixed(1) }}ms · loss ${{
              loss: hovered.lossPct.toFixed(1),
            }}% · ${{ factor: hovered.redundancyFactor }}x · bulk ${{
              mbps: hovered.bulkGoodputMbps.toFixed(1),
            }} Mbps · video ${{ fps: hovered.videoFps.toFixed(1) }} fps`}
          </span>
        </div>
      ) : null}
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

export function QuicConnectionTelemetry({
  tunnels,
  disabledClasses,
  onToggleClass,
}: {
  readonly tunnels: readonly DesktopQuicTunnelStatus[];
  readonly disabledClasses: ReadonlyArray<QuicTransportClass>;
  readonly onToggleClass: (transportClass: QuicTransportClass, enabled: boolean) => void;
}) {
  const gt = useGT();
  const [chartMode, setChartMode] = useState<TelemetryChartMode>("health");
  const disabledSet = new Set<QuicTransportClass>(disabledClasses);

  if (tunnels.length === 0) {
    const idleRows = buildTrafficClassRows(null, disabledSet, gt);
    return (
      <div className="space-y-2 text-xs">
        <div className="text-2xs font-medium text-muted-foreground">
          {gt`Per-category QUIC routing (no active remote QUIC tunnel yet)`}
        </div>
        <TrafficClassTable rows={idleRows} onToggleClass={onToggleClass} />
      </div>
    );
  }

  return (
    <div className="space-y-3 text-xs">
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

      {tunnels.map((tunnel) => {
        const overall = computeOverallHealth(tunnel, gt);
        const lossPct = Math.max(tunnel.rawLossRate, tunnel.quicLossRate) * 100;
        const rows = buildTrafficClassRows(tunnel, disabledSet, gt);
        const samples1h = tunnel.history1h ?? [];
        const samples5m = tunnel.history5m ?? [];

        return (
          <div
            key={tunnel.key}
            className="space-y-2.5 rounded-lg border border-border/60 bg-muted/20 p-3"
          >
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
                  {tunnel.bulkReady
                    ? gt`t3-quic/2 + bulk (${{ lanes: tunnel.bulkPipelineDepth ?? 0 }} lanes)`
                    : gt`t3-quic/2`}
                </span>
              </div>
              <div className="font-mono text-2xs text-muted-foreground">
                {gt`${{ factor: tunnel.redundancyFactor }}x | RTT ${{
                  rtt: tunnel.rttMs.toFixed(1),
                }} ms | loss ${{ loss: lossPct.toFixed(1) }}% | dup ${{
                  sent: tunnel.duplicatesSent,
                }}/${{ dropped: tunnel.duplicatesDroppedRx }} | mig ${{
                  migrations: tunnel.migrations,
                }}`}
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
            ) : null}

            <div className="grid grid-cols-1 gap-2.5 xl:grid-cols-2">
              <TelemetryGraph
                title={gt`Last 1 hour`}
                spanLabel={gt`30s buckets (${{ count: samples1h.length }})`}
                xTicks={[gt`-60m`, gt`-45m`, gt`-30m`, gt`-15m`, gt`now`]}
                samples={samples1h}
                mode={chartMode}
              />
              <TelemetryGraph
                title={gt`Last 5 minutes`}
                spanLabel={gt`2s live (${{ count: samples5m.length }})`}
                xTicks={[gt`-5m`, gt`-4m`, gt`-3m`, gt`-2m`, gt`-1m`, gt`now`]}
                samples={samples5m}
                mode={chartMode}
              />
            </div>

            <TrafficClassTable rows={rows} onToggleClass={onToggleClass} />
          </div>
        );
      })}
    </div>
  );
}
