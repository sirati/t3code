import type { ConnectionRoute } from "@t3tools/client-runtime/connection";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type {
  DesktopQuicTunnelStatus,
  QuicRedundancyMode,
  QuicTransportClass,
} from "@t3tools/contracts/quicTransport";
import { Link } from "@tanstack/react-router";
import * as Option from "effect/Option";
import { T, useGT } from "gt-react";
import { ChevronRightIcon } from "lucide-react";
import { useEffect, useState } from "react";

import { isLoopbackHostname } from "~/environments/primary/target";
import { persistClientSettingsUpdate, useClientSettings } from "~/hooks/useSettings";
import { cn } from "../../lib/utils";
import { Button } from "../ui/button";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Switch } from "../ui/switch";
import {
  computeOverallHealth,
  matchTunnelsForEnvironment,
  QuicConnectionTelemetry,
} from "./QuicConnectionTelemetry";
import { SettingsRow } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";
import { useScopedSettings, useUpdateScopedSettings } from "./useScopedSettings";

export interface EndpointQuicConnectivityState {
  readonly supported: boolean;
  readonly open: boolean;
  readonly toggleOpen: () => void;
  readonly tunnels: readonly DesktopQuicTunnelStatus[];
  readonly primaryTunnel: DesktopQuicTunnelStatus | null;
}

export function useEndpointQuicConnectivity(input: {
  readonly routes: ReadonlyArray<ConnectionRoute>;
  readonly preparedHttpBaseUrl: string | null;
}): EndpointQuicConnectivityState {
  const [open, setOpen] = useState(false);
  const [quicTunnels, setQuicTunnels] = useState<readonly DesktopQuicTunnelStatus[]>([]);
  const quicBridge = window.desktopBridge?.quic;

  const remoteRouteHttpBaseUrls = input.routes.flatMap((route) => {
    if (Option.isSome(route.profile) && route.profile.value._tag === "BearerConnectionProfile") {
      const url = route.profile.value.httpBaseUrl;
      const host = URL.parse(url)?.hostname;
      if (host && !isLoopbackHostname(host)) {
        return [url];
      }
    }
    return [];
  });
  const supported = quicBridge !== undefined && remoteRouteHttpBaseUrls.length > 0;

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Polls live QUIC/quinn-bulk telemetry for this endpoint row.
  useEffect(() => {
    if (!quicBridge || !supported) return;
    let active = true;
    const poll = () => {
      void quicBridge.getTunnelStatuses({ includeHistory: open }).then(
        (statuses) => {
          if (active) setQuicTunnels(statuses);
        },
        () => {},
      );
    };
    poll();
    const timer = window.setInterval(poll, open ? 2_000 : 4_000);
    return () => {
      active = false;
      window.clearInterval(timer);
    };
  }, [quicBridge, supported, open]);

  const tunnels = matchTunnelsForEnvironment(quicTunnels, {
    preparedHttpBaseUrl: input.preparedHttpBaseUrl,
    routeHttpBaseUrls: remoteRouteHttpBaseUrls,
  });

  return {
    supported,
    open,
    toggleOpen: () => setOpen((current) => !current),
    tunnels,
    primaryTunnel: tunnels[0] ?? null,
  };
}

export function EndpointQuicConnectivityToggle({
  environmentId,
  connectivity,
}: {
  readonly environmentId: EnvironmentId;
  readonly connectivity: EndpointQuicConnectivityState;
}) {
  const gt = useGT();
  if (!connectivity.supported) return null;
  const primaryTunnel = connectivity.primaryTunnel;
  const primaryTunnelHealth = primaryTunnel ? computeOverallHealth(primaryTunnel, gt) : null;

  return (
    <>
      <span aria-hidden className="shrink-0">
        ·
      </span>
      <button
        type="button"
        aria-expanded={connectivity.open}
        aria-controls={`remote-connectivity-${environmentId}`}
        onClick={connectivity.toggleOpen}
        className="inline-flex shrink-0 items-center gap-1 rounded-sm text-muted-foreground outline-none hover:text-foreground focus-visible:ring-1 focus-visible:ring-inset focus-visible:ring-ring"
      >
        <T>Connectivity</T>
        {primaryTunnel && primaryTunnelHealth ? (
          <span
            className={cn(
              "rounded-full border px-1.5 py-0 font-mono text-3xs leading-4",
              primaryTunnelHealth.tone === "healthy"
                ? "border-success/30 bg-success/10 text-success"
                : primaryTunnelHealth.tone === "guarded"
                  ? "border-warning/30 bg-warning/10 text-warning"
                  : primaryTunnelHealth.tone === "degraded"
                    ? "border-warning/45 bg-warning-surface text-warning-foreground"
                    : "border-error/35 bg-error-surface text-error-foreground",
            )}
          >
            {primaryTunnel.connected
              ? primaryTunnel.bulkReady
                ? gt`QUIC · ${{ lanes: primaryTunnel.bulkPipelineDepth ?? 0 }}L`
                : gt`QUIC`
              : primaryTunnel.directFallbackAvailable
                ? gt`HTTPS`
                : primaryTunnelHealth.label}
          </span>
        ) : null}
        <ChevronRightIcon
          aria-hidden
          className={cn(
            "size-3 shrink-0 transition-transform duration-150 motion-reduce:transition-none",
            connectivity.open && "rotate-90",
          )}
        />
      </button>
    </>
  );
}

export function EndpointQuicConnectivityPanel({
  environmentId,
  connectivity,
}: {
  readonly environmentId: EnvironmentId;
  readonly connectivity: EndpointQuicConnectivityState;
}) {
  const gt = useGT();
  const quicBridge = window.desktopBridge?.quic;
  const quicTransportEnabled = useClientSettings((settings) => settings.quicTransportEnabled);
  const quicTransportRedundancy = useClientSettings((settings) => settings.quicTransportRedundancy);
  const quicTransportDisabledClasses = useClientSettings(
    (settings) => settings.quicTransportDisabledClasses,
  );

  if (!connectivity.supported || !connectivity.open) return null;

  const handleToggleQuicClass = (transportClass: QuicTransportClass, nextEnabled: boolean) => {
    const next = nextEnabled
      ? quicTransportDisabledClasses.filter((cls) => cls !== transportClass)
      : quicTransportDisabledClasses.includes(transportClass)
        ? quicTransportDisabledClasses
        : [...quicTransportDisabledClasses, transportClass];
    void persistClientSettingsUpdate((current) => ({
      ...current,
      quicTransportDisabledClasses: next,
    })).catch(() => {});
    void quicBridge?.setDisabledClasses?.(next).catch(() => {});
  };

  const handleChangeQuicRedundancy = (mode: QuicRedundancyMode) => {
    void persistClientSettingsUpdate((current) => ({
      ...current,
      quicTransportRedundancy: mode,
    })).catch(() => {});
    void quicBridge?.setRedundancyMode(mode).catch(() => {});
  };

  return (
    <div
      id={`remote-connectivity-${environmentId}`}
      className="mt-2 space-y-2.5 border-t border-border/50 pt-2.5"
    >
      {!quicTransportEnabled ? (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border/60 bg-muted/20 px-3 py-2 text-xs text-muted-foreground">
          <span>
            <T>
              QUIC transport is switched off on this device. This endpoint is using direct
              HTTPS/TCP.
            </T>
          </span>
          <Button
            size="sm"
            variant="outline"
            onClick={() => {
              void persistClientSettingsUpdate((current) => ({
                ...current,
                quicTransportEnabled: true,
              })).catch(() => {});
            }}
          >
            <T>Enable QUIC</T>
          </Button>
        </div>
      ) : (
        <QuicConnectionTelemetry
          tunnels={connectivity.tunnels}
          disabledClasses={quicTransportDisabledClasses}
          onToggleClass={handleToggleQuicClass}
          redundancyMode={quicTransportRedundancy}
          onChangeRedundancyMode={handleChangeQuicRedundancy}
          onMigratePath={() => {
            void quicBridge?.migrateTunnels().catch(() => {});
          }}
          emptyLabel={gt`No active QUIC tunnel for this endpoint yet (using HTTPS/TCP until a QUIC session connects).`}
        />
      )}
    </div>
  );
}

export function QuicTransportRow() {
  const searchableSetting = useSearchableSetting();
  const settings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  const gt = useGT();
  const quicBridge = window.desktopBridge?.quic;

  const redundancyLabels: Record<QuicRedundancyMode, string> = {
    auto: gt`Adaptive (1x-3x)`,
    "1": gt`Fixed 1x`,
    "2": gt`Fixed 2x`,
    "3": gt`Fixed 3x`,
    off: gt`Off (plain QUIC)`,
  };

  return (
    <SettingsRow
      {...searchableSetting("quic-flaky-transport")}
      devicePreference
      description={gt`Route remote environments over a native Rust QUIC tunnel with semantic traffic classes: prioritized interactive streams, dedicated terminal sockets, unreliable QUIC datagram preview video with XOR FEC, and parallel quinn-bulk transfers.`}
      control={
        <Switch
          checked={settings.quicTransportEnabled}
          onCheckedChange={(checked) => updateSettings({ quicTransportEnabled: Boolean(checked) })}
          aria-label={gt`QUIC flaky-link transport`}
        />
      }
    >
      {settings.quicTransportEnabled ? (
        <div className="mt-2 mb-2 space-y-2.5 border-l-2 border-border/60 ps-3">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="text-xs text-muted-foreground">
              <T>Default packet duplication mode</T>
            </div>
            <Select
              value={settings.quicTransportRedundancy}
              onValueChange={(nextValue) => {
                if (
                  nextValue === "auto" ||
                  nextValue === "1" ||
                  nextValue === "2" ||
                  nextValue === "3" ||
                  nextValue === "off"
                ) {
                  updateSettings({ quicTransportRedundancy: nextValue });
                  void quicBridge?.setRedundancyMode(nextValue).catch(() => {});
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
          </div>
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
            <span>
              <T>
                Live QUIC, quinn-bulk, 0-RTT reconnect telemetry, and per-type controls are shown
                per endpoint under Environments.
              </T>
            </span>
            <Button render={<Link to="/settings/connections" />} size="sm" variant="outline">
              <T>Open Environments</T>
            </Button>
          </div>
        </div>
      ) : null}
    </SettingsRow>
  );
}
