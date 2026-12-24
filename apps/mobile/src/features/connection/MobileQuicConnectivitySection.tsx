import { connectionRoutes } from "@t3tools/client-runtime/connection";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import {
  QUIC_RPC_LANE_PRIORITIES,
  QUIC_RPC_LANES,
  type DesktopQuicTelemetrySample,
  type DesktopQuicTunnelStatus,
  type EnvironmentId,
  type QuicRedundancyMode,
  type QuicRpcLane,
  type QuicTransportClass,
} from "@t3tools/contracts";
import { useAtomValue } from "@effect/atom-react";
import * as Option from "effect/Option";
import { AsyncResult } from "effect/reactivity";
import { T, useGT } from "gt-react-native";
import { useEffect, useState } from "react";
import { Pressable, StyleSheet, View } from "react-native";
import Svg, { Line, Polygon, Polyline, Text as SvgText } from "react-native-svg";
import { useResolveClassNames } from "uniwind";

import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { ThemedSwitch } from "../../components/ui/ThemedSwitch";
import { environmentCatalog } from "../../connection/catalog";
import { cn } from "../../lib/cn";
import {
  getMobileQuicTunnelStatuses,
  isMobileQuicAvailable,
  migrateMobileQuicTunnels,
  setMobileQuicDisabledClasses,
  setMobileQuicRedundancyMode,
} from "../../native/quicTunnel";
import { mobilePreferencesAtom, saveMobilePreferences } from "../../state/preferences";
import { environmentSession } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { SettingsSection } from "../settings/components/SettingsSection";
import { SettingsSwitchRow } from "../settings/components/SettingsSwitchRow";

type ChartMode = "health" | "throughput" | "activity";
type HealthTone = "healthy" | "guarded" | "degraded" | "offline" | "bypassed";

const LEGACY_ALPN = "t3-quic/1";
const CLASS_IDX_CONTROL = 0;
const CLASS_IDX_TERMINAL = 1;
const CLASS_IDX_REALTIME_AUDIO = 2;
const CLASS_IDX_BULK_SNAPSHOT = 5;
const CLASS_IDX_BULK_FILE = 6;

const GRAPH_W = 320;
const GRAPH_H = 112;
const PAD_L = 32;
const PAD_R = 8;
const PAD_T = 10;
const PAD_B = 18;
const PLOT_W = GRAPH_W - PAD_L - PAD_R;
const PLOT_H = GRAPH_H - PAD_T - PAD_B;
const FAST_WINDOW_MS = 5 * 60_000;

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MiB`;
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
}

function formatRateAxis(bytesPerSec: number): string {
  if (bytesPerSec < 1024) return `${Math.round(bytesPerSec)}B`;
  if (bytesPerSec < 1024 * 1024) {
    const k = bytesPerSec / 1024;
    return `${k < 10 ? k.toFixed(1) : k.toFixed(0)}K`;
  }
  return `${(bytesPerSec / (1024 * 1024)).toFixed(1)}M`;
}

function classRate(sample: DesktopQuicTelemetrySample, idx: number): number {
  return sample.classBytesPerSec?.[idx] ?? 0;
}

const colorOf = (
  style: ReturnType<typeof useResolveClassNames>,
  key: "color" | "backgroundColor",
) => String((StyleSheet.flatten(style) as Record<string, unknown>)[key] ?? "#888888");

function useChartColors() {
  return {
    primary: colorOf(useResolveClassNames("text-primary"), "color"),
    warning: colorOf(useResolveClassNames("text-warning-foreground"), "color"),
    danger: colorOf(useResolveClassNames("text-danger-foreground"), "color"),
    success: colorOf(useResolveClassNames("text-adaptive-emerald-700-300"), "color"),
    muted: colorOf(useResolveClassNames("text-foreground-muted"), "color"),
    border: colorOf(useResolveClassNames("bg-border"), "backgroundColor"),
  };
}

export function matchMobileTunnelsForEnvironment(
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

export function useMobileQuicTunnels(pollMs = 2_000): readonly DesktopQuicTunnelStatus[] {
  const [tunnels, setTunnels] = useState<readonly DesktopQuicTunnelStatus[]>([]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Polls native Rust QUIC tunnel statuses on an interval while mounted.
  useEffect(() => {
    if (!isMobileQuicAvailable()) return;
    let active = true;
    const poll = () => {
      void getMobileQuicTunnelStatuses().then((statuses) => {
        if (active) setTunnels(statuses);
      });
    };
    poll();
    const timer = setInterval(poll, pollMs);
    return () => {
      active = false;
      clearInterval(timer);
    };
  }, [pollMs]);
  return tunnels;
}

export function summarizeMobileQuicTunnel(
  tunnel: DesktopQuicTunnelStatus,
  gt: ReturnType<typeof useGT>,
): { readonly label: string; readonly tone: HealthTone } {
  if (!tunnel.connected) {
    return tunnel.directFallbackAvailable
      ? { label: gt`QUIC down · HTTPS`, tone: "degraded" }
      : { label: gt`QUIC reconnecting`, tone: "offline" };
  }
  const lossPct = Math.max(tunnel.rawLossRate, tunnel.quicLossRate) * 100;
  const bulkPart =
    tunnel.bulkReady && tunnel.negotiatedAlpn !== LEGACY_ALPN
      ? gt`${{ lanes: tunnel.bulkPipelineDepth ?? 0 }} bulk lanes`
      : null;
  const rtt = `${tunnel.rttMs.toFixed(0)} ms`;
  if (lossPct >= 15) {
    return {
      label: bulkPart
        ? gt`QUIC lossy · ${{ bulk: bulkPart }} · ${{ rtt }}`
        : gt`QUIC lossy · ${{ rtt }}`,
      tone: "degraded",
    };
  }
  if (tunnel.redundancyFactor > 1 || lossPct >= 2) {
    return {
      label: bulkPart
        ? gt`QUIC ${{ factor: tunnel.redundancyFactor }}x · ${{ bulk: bulkPart }} · ${{ rtt }}`
        : gt`QUIC ${{ factor: tunnel.redundancyFactor }}x · ${{ rtt }}`,
      tone: "guarded",
    };
  }
  return {
    label: bulkPart ? gt`QUIC · ${{ bulk: bulkPart }} · ${{ rtt }}` : gt`QUIC · ${{ rtt }}`,
    tone: "healthy",
  };
}

function toneTextClass(tone: HealthTone): string {
  switch (tone) {
    case "healthy":
      return "text-adaptive-emerald-700-300";
    case "guarded":
    case "degraded":
      return "text-warning-foreground";
    case "offline":
      return "text-danger-foreground";
    case "bypassed":
      return "text-foreground-muted";
  }
}

function MobileTelemetryGraph({
  samples,
  mode,
}: {
  readonly samples: readonly DesktopQuicTelemetrySample[];
  readonly mode: ChartMode;
}) {
  const gt = useGT();
  const colors = useChartColors();
  const latestTs = samples.at(-1)?.tsMs ?? 0;
  const oldestTs = samples[0]?.tsMs ?? 0;
  const spanMs = Math.max(10_000, Math.min(FAST_WINDOW_MS, latestTs - oldestTs));
  const startMs = latestTs > 0 ? latestTs - spanMs : 0;
  const visible = samples.filter((s) => s.tsMs >= startMs);

  const xOf = (tsMs: number) =>
    latestTs <= startMs
      ? PAD_L + PLOT_W
      : PAD_L + ((tsMs - startMs) / (latestTs - startMs)) * PLOT_W;

  const yOf = (val: number, max: number) => {
    const clamped = Math.max(0, Math.min(val, max));
    return PAD_T + PLOT_H - (clamped / max) * PLOT_H;
  };

  const toPoints = (values: readonly number[], max: number) =>
    visible
      .map((s, idx) => `${xOf(s.tsMs).toFixed(1)},${yOf(values[idx] ?? 0, max).toFixed(1)}`)
      .join(" ");

  const toArea = (values: readonly number[], max: number) => {
    if (visible.length < 2) return "";
    const pts = toPoints(values, max);
    const firstX = xOf(visible[0]!.tsMs).toFixed(1);
    const lastX = xOf(visible.at(-1)!.tsMs).toFixed(1);
    const baseY = (PAD_T + PLOT_H).toFixed(1);
    return `${firstX},${baseY} ${pts} ${lastX},${baseY}`;
  };

  const rttValues = visible.map((s) => s.rttMs);
  const lossValues = visible.map((s) => s.lossPct);
  const downValues = visible.map((s) => s.downBytesPerSec ?? 0);
  const upValues = visible.map((s) => s.upBytesPerSec ?? 0);
  const interactiveRates = visible.map(
    (s) =>
      classRate(s, CLASS_IDX_CONTROL) +
      classRate(s, CLASS_IDX_TERMINAL) +
      classRate(s, CLASS_IDX_REALTIME_AUDIO),
  );
  const bulkRates = visible.map(
    (s) => classRate(s, CLASS_IDX_BULK_SNAPSHOT) + classRate(s, CLASS_IDX_BULK_FILE),
  );

  const maxRtt = Math.max(50, ...rttValues) * 1.15;
  const maxRate = Math.max(1024, ...downValues, ...upValues) * 1.15;
  const maxActivity = Math.max(1024, ...interactiveRates, ...bulkRates) * 1.15;

  const yTopLabel =
    mode === "health"
      ? `${Math.round(maxRtt)}ms`
      : mode === "throughput"
        ? formatRateAxis(maxRate)
        : formatRateAxis(maxActivity);
  const yMidLabel =
    mode === "health"
      ? `${Math.round(maxRtt / 2)}ms`
      : mode === "throughput"
        ? formatRateAxis(maxRate / 2)
        : formatRateAxis(maxActivity / 2);

  const spanSec = Math.round(spanMs / 1000);
  const startLabel = spanSec >= 60 ? `-${Math.round(spanSec / 60)}m` : `-${spanSec}s`;

  if (visible.length < 2) {
    return (
      <View className="items-center justify-center rounded-xl border border-border px-3 py-6">
        <Text className="text-xs text-foreground-muted">
          <T>Collecting live samples…</T>
        </Text>
      </View>
    );
  }

  return (
    <View className="rounded-xl border border-border bg-background/50 p-2">
      <Svg width="100%" height={GRAPH_H} viewBox={`0 0 ${GRAPH_W} ${GRAPH_H}`}>
        <Line
          x1={PAD_L}
          x2={GRAPH_W - PAD_R}
          y1={PAD_T}
          y2={PAD_T}
          stroke={colors.border}
          strokeOpacity={0.5}
          strokeWidth={1}
        />
        <Line
          x1={PAD_L}
          x2={GRAPH_W - PAD_R}
          y1={PAD_T + PLOT_H / 2}
          y2={PAD_T + PLOT_H / 2}
          stroke={colors.border}
          strokeOpacity={0.35}
          strokeWidth={1}
        />
        <Line
          x1={PAD_L}
          x2={GRAPH_W - PAD_R}
          y1={PAD_T + PLOT_H}
          y2={PAD_T + PLOT_H}
          stroke={colors.border}
          strokeOpacity={0.6}
          strokeWidth={1}
        />

        <SvgText x={PAD_L - 4} y={PAD_T + 3} fontSize={8.5} fill={colors.muted} textAnchor="end">
          {yTopLabel}
        </SvgText>
        <SvgText
          x={PAD_L - 4}
          y={PAD_T + PLOT_H / 2 + 3}
          fontSize={8.5}
          fill={colors.muted}
          textAnchor="end"
        >
          {yMidLabel}
        </SvgText>
        <SvgText x={PAD_L} y={GRAPH_H - 3} fontSize={8.5} fill={colors.muted} textAnchor="start">
          {startLabel}
        </SvgText>
        <SvgText
          x={GRAPH_W - PAD_R}
          y={GRAPH_H - 3}
          fontSize={8.5}
          fill={colors.muted}
          textAnchor="end"
        >
          {gt`now`}
        </SvgText>

        {mode === "health" ? (
          <>
            <Polygon points={toArea(rttValues, maxRtt)} fill={colors.primary} fillOpacity={0.14} />
            <Polyline
              points={toPoints(rttValues, maxRtt)}
              fill="none"
              stroke={colors.primary}
              strokeWidth={1.6}
            />
            <Polyline
              points={toPoints(lossValues, 100)}
              fill="none"
              stroke={colors.danger}
              strokeWidth={1.3}
            />
          </>
        ) : mode === "throughput" ? (
          <>
            <Polygon
              points={toArea(downValues, maxRate)}
              fill={colors.success}
              fillOpacity={0.14}
            />
            <Polyline
              points={toPoints(downValues, maxRate)}
              fill="none"
              stroke={colors.success}
              strokeWidth={1.6}
            />
            <Polyline
              points={toPoints(upValues, maxRate)}
              fill="none"
              stroke={colors.primary}
              strokeWidth={1.3}
            />
          </>
        ) : (
          <>
            <Polyline
              points={toPoints(interactiveRates, maxActivity)}
              fill="none"
              stroke={colors.primary}
              strokeWidth={1.5}
            />
            <Polyline
              points={toPoints(bulkRates, maxActivity)}
              fill="none"
              stroke={colors.success}
              strokeWidth={1.5}
            />
          </>
        )}
      </Svg>
      <View className="mt-1 flex-row flex-wrap items-center justify-between gap-2 px-1">
        <Text className="text-xs text-foreground-muted">
          {mode === "health"
            ? gt`RTT (blue) · Loss % (red)`
            : mode === "throughput"
              ? gt`Down (green) · Up (blue)`
              : gt`Interactive (blue) · Bulk (green)`}
        </Text>
        <Text className="text-xs text-foreground-muted">
          {gt`${{ count: visible.length }} samples`}
        </Text>
      </View>
    </View>
  );
}

const REDUNDANCY_MODES: ReadonlyArray<QuicRedundancyMode> = ["auto", "1", "2", "3", "off"];

function mobileRpcLaneLabel(lane: QuicRpcLane, gt: ReturnType<typeof useGT>): string {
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

export function MobileQuicConnectivitySection({
  environmentId,
}: {
  readonly environmentId: EnvironmentId;
}) {
  const gt = useGT();
  const entry = useAtomValue(environmentCatalog.catalogValueAtom).entries.get(environmentId);
  const prepared = useAtomValue(environmentSession.preparedConnectionValueAtom(environmentId));
  const preferences = useAtomValue(mobilePreferencesAtom);
  const savePreferences = useAtomCommand(saveMobilePreferences);
  const allTunnels = useMobileQuicTunnels(2_000);
  const [chartMode, setChartMode] = useState<ChartMode>("health");

  if (!isMobileQuicAvailable() || entry === undefined) return null;

  const remoteUrls = connectionRoutes(entry).flatMap((route) => {
    if (Option.isSome(route.profile) && route.profile.value._tag === "BearerConnectionProfile") {
      const url = route.profile.value.httpBaseUrl;
      const host = URL.parse(url)?.hostname ?? "";
      if (host && !isLocalLoopbackHost(host)) return [url];
    }
    return [];
  });
  if (remoteUrls.length === 0) return null;

  const prefs = AsyncResult.isSuccess(preferences) ? preferences.value : {};
  const quicEnabled = prefs.quicTransportEnabled !== false;
  const redundancyMode: QuicRedundancyMode = prefs.quicTransportRedundancy ?? "auto";
  const disabledClasses = prefs.quicTransportDisabledClasses ?? [];
  const disabledSet = new Set<QuicTransportClass>(disabledClasses);

  const matched = matchMobileTunnelsForEnvironment(allTunnels, {
    preparedHttpBaseUrl: Option.getOrUndefined(prepared)?.httpBaseUrl ?? null,
    routeHttpBaseUrls: remoteUrls,
  });
  const tunnel = matched[0] ?? null;
  const summary = tunnel ? summarizeMobileQuicTunnel(tunnel, gt) : null;
  const legacy = tunnel?.connected === true && tunnel.negotiatedAlpn === LEGACY_ALPN;
  const lossPct = tunnel ? Math.max(tunnel.rawLossRate, tunnel.quicLossRate) * 100 : 0;

  const toggleClass = (cls: QuicTransportClass, enabled: boolean) => {
    const next = enabled
      ? disabledClasses.filter((item) => item !== cls)
      : disabledClasses.includes(cls)
        ? disabledClasses
        : [...disabledClasses, cls];
    void savePreferences({ quicTransportDisabledClasses: next });
    setMobileQuicDisabledClasses(next);
  };

  const setMode = (mode: QuicRedundancyMode) => {
    void savePreferences({ quicTransportRedundancy: mode });
    setMobileQuicRedundancyMode(mode);
  };

  const redundancyLabel = (mode: QuicRedundancyMode): string => {
    switch (mode) {
      case "auto":
        return gt`Auto`;
      case "1":
        return "1x";
      case "2":
        return "2x";
      case "3":
        return "3x";
      case "off":
        return gt`Off`;
    }
  };

  const trafficRows: ReadonlyArray<{
    readonly id: QuicTransportClass;
    readonly title: string;
    readonly detail: string;
  }> = [
    {
      id: "control",
      title: gt`Control`,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsControl ?? 0 }} streams · ${{ size: formatBytes(tunnel.bytesControl ?? 0) }}`
        : gt`RPC & orchestration`,
    },
    {
      id: "terminal",
      title: gt`Terminal`,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsTerminal ?? 0 }} sessions · ${{ size: formatBytes(tunnel.bytesTerminal ?? 0) }}`
        : gt`Interactive PTY sockets`,
    },
    {
      id: "realtime-audio",
      title: gt`Realtime Audio`,
      detail: tunnel
        ? gt`${{ count: tunnel.streamsRealtimeAudio ?? 0 }} streams · ${{ size: formatBytes(tunnel.bytesRealtimeAudio ?? 0) }}`
        : gt`Voice streams`,
    },
    {
      id: "bulk-snapshot",
      title: gt`Bulk Snapshot`,
      detail: tunnel
        ? gt`${{ p0: tunnel.bulkPriority0Transfers ?? 0 }} P0 · ${{ batches: tunnel.bulkBatchTransfers ?? 0 }} batches · ${{ size: formatBytes(tunnel.bytesBulkSnapshot ?? 0) }}`
        : gt`Snapshots & diffs`,
    },
    {
      id: "bulk-file",
      title: gt`Bulk File`,
      detail: tunnel
        ? gt`${{
            total:
              tunnel.bulkFileTransfers ??
              Math.max(
                tunnel.directFileTransfers ?? 0,
                (tunnel.bulkTransfersSent ?? 0) +
                  (tunnel.bulkTransfersReceived ?? 0) -
                  (tunnel.bulkPriority0Transfers ?? 0),
              ),
          }} objects (${{ direct: tunnel.directFileTransfers ?? 0 }} direct) · ${{ size: formatBytes(tunnel.bytesBulkFile ?? 0) }}`
        : gt`Attachments & updates`,
    },
  ];

  return (
    <SettingsSection title={gt`QUIC & Bulk Connectivity`}>
      <SettingsSwitchRow
        icon="bolt.horizontal.circle"
        label={gt`QUIC + quinn-bulk transport`}
        subtitle={
          summary
            ? summary.label
            : quicEnabled
              ? gt`Standby until QUIC connects (HTTPS/TCP active)`
              : gt`Switched off on this device`
        }
        value={quicEnabled}
        onValueChange={(value) => {
          void savePreferences({ quicTransportEnabled: value });
        }}
      />

      {quicEnabled ? (
        <View className="gap-3 px-4 py-3.5">
          {tunnel ? (
            <>
              <View className="flex-row flex-wrap items-center justify-between gap-2">
                <Text className="text-xs font-t3-medium text-foreground">
                  {`${tunnel.remoteHost}:${tunnel.quicPort}`}
                </Text>
                <Text
                  className={cn("text-xs font-t3-bold", toneTextClass(summary?.tone ?? "bypassed"))}
                >
                  {summary?.label}
                </Text>
              </View>

              <View className="gap-1 rounded-xl border border-border bg-background/50 px-3 py-2.5">
                <Text className="text-xs text-foreground">
                  {tunnel.bulkReady && !legacy
                    ? gt`Protocol: ${{ alpn: tunnel.negotiatedAlpn ?? "t3-quic/2" }} + quinn-bulk (${{ lanes: tunnel.bulkPipelineDepth ?? 0 }} lanes)`
                    : gt`Protocol: ${{ alpn: tunnel.negotiatedAlpn ?? "t3-quic/2" }} (bulk sidecar reconnecting)`}
                </Text>
                <Text className="text-xs text-foreground-muted">
                  {gt`RTT ${{ rtt: tunnel.rttMs.toFixed(1) }} ms · Loss ${{ loss: lossPct.toFixed(1) }}% · Dup ${{ factor: tunnel.redundancyFactor }}x (${{ sent: tunnel.duplicatesSent }}/${{ dropped: tunnel.duplicatesDroppedRx }}) · Migrations ${{ migrations: tunnel.migrations }}`}
                </Text>
                <Text className="text-xs text-foreground-muted">
                  {gt`Down ${{ down: formatBytes(tunnel.bytesDown ?? 0) }} · Up ${{ up: formatBytes(tunnel.bytesUp ?? 0) }} · 0-RTT ${{ accepted: tunnel.zeroRttAccepted ?? 0 }}/${{ attempts: tunnel.zeroRttAttempts ?? 0 }}${(tunnel.zeroRttPrefetchHits ?? 0) > 0 ? ` (${tunnel.zeroRttPrefetchHits} prefetch)` : ""}`}
                </Text>
                {!tunnel.connected && tunnel.lastReconnectError ? (
                  <Text className="text-xs text-warning-foreground">
                    {gt`Last dial error: ${{ error: tunnel.lastReconnectError }}`}
                  </Text>
                ) : null}
              </View>

              <View className="flex-row gap-1.5">
                {(
                  [
                    ["health", gt`Health`],
                    ["throughput", gt`Throughput`],
                    ["activity", gt`By type`],
                  ] as const
                ).map(([key, label]) => (
                  <Pressable
                    key={key}
                    onPress={() => setChartMode(key)}
                    className={cn(
                      "flex-1 items-center rounded-lg border px-2 py-1.5",
                      chartMode === key
                        ? "border-primary bg-primary/15"
                        : "border-border bg-background/40",
                    )}
                  >
                    <Text
                      className={cn(
                        "text-xs font-t3-medium",
                        chartMode === key ? "text-primary" : "text-foreground-muted",
                      )}
                    >
                      {label}
                    </Text>
                  </Pressable>
                ))}
              </View>

              <MobileTelemetryGraph samples={tunnel.history5m ?? []} mode={chartMode} />

              {tunnel.rpcLaneStreams !== undefined && !legacy ? (
                <View className="gap-1.5 rounded-xl border border-border bg-background/50 px-3 py-2.5">
                  <Text className="text-xs font-t3-medium text-foreground">
                    <T>Logical QUIC RPC streams</T>
                  </Text>
                  <View className="flex-row flex-wrap gap-1.5">
                    {QUIC_RPC_LANES.map((lane, idx) => {
                      const count = tunnel.rpcLaneStreams?.[idx] ?? 0;
                      const activeCount = tunnel.rpcLaneActiveStreams?.[idx] ?? 0;
                      const laneBytes = tunnel.rpcLaneBytes?.[idx] ?? 0;
                      const priority = QUIC_RPC_LANE_PRIORITIES[lane];
                      return (
                        <View
                          key={lane}
                          className="min-w-[30%] flex-1 rounded-lg border border-border/60 bg-background/60 px-2 py-1.5"
                        >
                          <Text className="text-xs font-t3-medium text-foreground">
                            {`${mobileRpcLaneLabel(lane, gt)} P${priority}`}
                          </Text>
                          <Text className="text-xs text-foreground-muted">
                            {activeCount > 0
                              ? gt`${{ active: activeCount }}/${{ total: count }} · ${{ size: formatBytes(laneBytes) }}`
                              : gt`${{ count }} · ${{ size: formatBytes(laneBytes) }}`}
                          </Text>
                        </View>
                      );
                    })}
                  </View>
                </View>
              ) : null}
            </>
          ) : (
            <Text className="text-xs text-foreground-muted">
              <T>
                No active QUIC tunnel for this endpoint yet. Reconnect or open a session to dial
                QUIC and quinn-bulk automatically.
              </T>
            </Text>
          )}

          <View className="gap-2">
            <Text className="text-xs font-t3-medium text-foreground-muted">
              <T>Packet duplication mode</T>
            </Text>
            <View className="flex-row gap-1.5">
              {REDUNDANCY_MODES.map((mode) => (
                <Pressable
                  key={mode}
                  onPress={() => setMode(mode)}
                  className={cn(
                    "flex-1 items-center rounded-lg border px-2 py-1.5",
                    redundancyMode === mode
                      ? "border-primary bg-primary/15"
                      : "border-border bg-background/40",
                  )}
                >
                  <Text
                    className={cn(
                      "text-xs font-t3-medium",
                      redundancyMode === mode ? "text-primary" : "text-foreground-muted",
                    )}
                  >
                    {redundancyLabel(mode)}
                  </Text>
                </Pressable>
              ))}
            </View>
          </View>

          <View className="gap-2 pt-1">
            <Text className="text-xs font-t3-medium text-foreground-muted">
              <T>Traffic classes</T>
            </Text>
            {trafficRows.map((row) => {
              const enabled = !disabledSet.has(row.id);
              return (
                <View
                  key={row.id}
                  className="flex-row items-center justify-between gap-3 rounded-lg border border-border/70 px-3 py-2"
                >
                  <View className="min-w-0 flex-1 gap-0.5">
                    <Text className="text-sm font-t3-medium text-foreground">{row.title}</Text>
                    <Text className="text-xs text-foreground-muted" numberOfLines={1}>
                      {enabled ? row.detail : gt`Bypassed · direct HTTPS/TCP`}
                    </Text>
                  </View>
                  <ThemedSwitch
                    accessibilityLabel={gt`Use QUIC for ${{ category: row.title }}`}
                    value={enabled}
                    onValueChange={(next) => toggleClass(row.id, next)}
                  />
                </View>
              );
            })}
          </View>

          <Button
            tone="secondary"
            label={gt`Migrate QUIC path`}
            onPress={() => migrateMobileQuicTunnels()}
          />
        </View>
      ) : null}
    </SettingsSection>
  );
}
