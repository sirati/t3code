// oxlint-disable effecttsgo/node-builtin-import -- Spawns and manages the native Rust QUIC bridge client subprocesses.
// oxlint-disable effecttsgo/global-timers -- Handshake readiness waits on a bounded timeout and clears it on every path.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import type {
  DesktopQuicTunnelEnsureInput,
  DesktopQuicTunnelEnsureResult,
  DesktopQuicTunnelStatus,
  QuicRedundancyMode,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ElectronPowerMonitor from "../electron/ElectronPowerMonitor.ts";

const QUIC_BRIDGE_PATH_ENV = "T3CODE_QUIC_BRIDGE_PATH";
const HANDSHAKE_TIMEOUT_MS = 3_500;
const FAILED_PROBE_COOLDOWN_MS = 15_000;

export class DesktopQuicTunnel extends Context.Service<
  DesktopQuicTunnel,
  {
    readonly ensureTunnel: (
      input: DesktopQuicTunnelEnsureInput,
    ) => Effect.Effect<DesktopQuicTunnelEnsureResult | null>;
    readonly getTunnelStatuses: Effect.Effect<readonly DesktopQuicTunnelStatus[]>;
    readonly migrateTunnels: Effect.Effect<void>;
    readonly setRedundancyMode: (mode: QuicRedundancyMode) => Effect.Effect<void>;
    readonly closeAllTunnels: Effect.Effect<void>;
  }
>()("@t3tools/desktop/quic/DesktopQuicTunnel") {}

interface ClientReadyMessage {
  readonly type: "clientReady";
  readonly listenAddr: string;
  readonly port: number;
  readonly remoteAddr: string;
  readonly rttMs: number;
  readonly redundancyFactor: number;
}

interface MetricsMessage {
  readonly type: "metrics";
  readonly connected: boolean;
  readonly rttMs: number;
  readonly rawLossRate: number;
  readonly quicLossRate: number;
  readonly redundancyFactor: number;
  readonly packetsSent: number;
  readonly duplicatesSent: number;
  readonly duplicatesDroppedRx: number;
  readonly reconnects: number;
  readonly migrations: number;
}

interface ActiveTunnel {
  readonly key: string;
  readonly child: NodeChildProcess.ChildProcess;
  readonly result: DesktopQuicTunnelEnsureResult;
  status: DesktopQuicTunnelStatus;
}

function binaryName(platform: NodeJS.Platform): string {
  return platform === "win32" ? "t3-quic-bridge.exe" : "t3-quic-bridge";
}

function isExecutableFile(candidate: string, platform: NodeJS.Platform): boolean {
  try {
    const stat = NodeFS.statSync(candidate);
    if (!stat.isFile()) return false;
    if (platform === "win32") return true;
    NodeFS.accessSync(candidate, NodeFS.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

function resolveDesktopQuicBridgePath(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
): string | undefined {
  const fromEnv = env[QUIC_BRIDGE_PATH_ENV]?.trim();
  if (fromEnv && isExecutableFile(fromEnv, platform)) {
    return fromEnv;
  }
  const exe = binaryName(platform);
  const candidates = [
    NodePath.resolve(import.meta.dirname, "../../../../native/quic-bridge/target/release", exe),
    NodePath.resolve(import.meta.dirname, "../../../../native/quic-bridge/target/debug", exe),
    NodePath.resolve(import.meta.dirname, "../../../native/quic-bridge/target/release", exe),
    NodePath.resolve(import.meta.dirname, "../../../native/quic-bridge/target/debug", exe),
  ];
  for (const candidate of candidates) {
    if (isExecutableFile(candidate, platform)) return candidate;
  }
  const pathEnv = env.PATH ?? "";
  for (const entry of pathEnv.split(NodePath.delimiter)) {
    if (!entry) continue;
    const candidate = NodePath.join(entry, exe);
    if (isExecutableFile(candidate, platform)) return candidate;
  }
  return undefined;
}

function formatRemoteTarget(host: string, port: number): string {
  return host.includes(":") && !host.startsWith("[") ? `[${host}]:${port}` : `${host}:${port}`;
}

function tunnelKey(input: DesktopQuicTunnelEnsureInput): string {
  return `${input.remoteHost.toLowerCase()}:${input.quicPort}:${input.fingerprintSha256.toLowerCase()}`;
}

function sendControlCommand(child: NodeChildProcess.ChildProcess, payload: unknown): void {
  try {
    if (child.stdin && !child.stdin.destroyed && child.exitCode === null) {
      child.stdin.write(`${JSON.stringify(payload)}\n`);
    }
  } catch {
    // Ignore broken pipes on shutting-down tunnels.
  }
}

function stopChild(child: NodeChildProcess.ChildProcess): void {
  try {
    child.stdin?.end();
  } catch {
    // Ignore already closed stdin.
  }
  if (child.exitCode === null && !child.killed) {
    child.kill("SIGTERM");
  }
}

const make = Effect.gen(function* () {
  const env = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const clock = yield* Clock.Clock;
  const powerMonitor = yield* ElectronPowerMonitor.ElectronPowerMonitor;

  const activeTunnels = new Map<string, ActiveTunnel>();
  const pendingTunnels = new Map<string, Promise<DesktopQuicTunnelEnsureResult | null>>();
  const failedCooldownUntil = new Map<string, number>();
  let currentMode: QuicRedundancyMode = "auto";

  const closeAll = () => {
    for (const tunnel of activeTunnels.values()) {
      stopChild(tunnel.child);
    }
    activeTunnels.clear();
  };

  yield* Effect.addFinalizer(() => Effect.sync(closeAll));

  const migrateAll = () => {
    for (const tunnel of activeTunnels.values()) {
      sendControlCommand(tunnel.child, { type: "migrate" });
    }
  };

  yield* powerMonitor.onSimpleEvent("resume", () => {
    failedCooldownUntil.clear();
    migrateAll();
  });

  const spawnTunnel = (
    input: DesktopQuicTunnelEnsureInput,
    key: string,
  ): Promise<DesktopQuicTunnelEnsureResult | null> => {
    const binaryPath = resolveDesktopQuicBridgePath(env, platform);
    if (!binaryPath) {
      return Promise.resolve(null);
    }

    const mode = input.redundancyMode ?? currentMode;
    const args = [
      "client",
      "--remote",
      formatRemoteTarget(input.remoteHost, input.quicPort),
      "--fingerprint",
      input.fingerprintSha256,
      "--listen",
      "127.0.0.1:0",
      "--connect-timeout-ms",
      String(HANDSHAKE_TIMEOUT_MS - 500),
      "--redundancy",
      mode,
      ...(input.alpn ? ["--alpn", input.alpn] : []),
    ];

    return new Promise((resolve) => {
      let settled = false;
      let stdoutBuffer = "";
      let active: ActiveTunnel | undefined;

      const child = NodeChildProcess.spawn(binaryPath, args, {
        stdio: ["pipe", "pipe", "pipe"],
        windowsHide: true,
      });

      const finish = (value: DesktopQuicTunnelEnsureResult | null) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (value === null) {
          failedCooldownUntil.set(key, clock.currentTimeMillisUnsafe() + FAILED_PROBE_COOLDOWN_MS);
          stopChild(child);
        }
        resolve(value);
      };

      const timer = setTimeout(() => finish(null), HANDSHAKE_TIMEOUT_MS);

      const handleLine = (line: string) => {
        if (!line) return;
        let parsed: Partial<ClientReadyMessage | MetricsMessage>;
        try {
          parsed = JSON.parse(line) as Partial<ClientReadyMessage | MetricsMessage>;
        } catch {
          return;
        }
        if (
          parsed.type === "clientReady" &&
          typeof parsed.port === "number" &&
          typeof parsed.remoteAddr === "string"
        ) {
          const localHttpBaseUrl = `http://127.0.0.1:${parsed.port}`;
          const localWsBaseUrl = `ws://127.0.0.1:${parsed.port}`;
          const result: DesktopQuicTunnelEnsureResult = {
            localHttpBaseUrl,
            localWsBaseUrl,
            remoteAddr: parsed.remoteAddr,
            rttMs: typeof parsed.rttMs === "number" ? parsed.rttMs : 0,
            redundancyFactor:
              typeof parsed.redundancyFactor === "number" ? parsed.redundancyFactor : 1,
          };
          const status: DesktopQuicTunnelStatus = {
            key,
            remoteHost: input.remoteHost,
            quicPort: input.quicPort,
            localHttpBaseUrl,
            remoteAddr: result.remoteAddr,
            connected: true,
            rttMs: result.rttMs,
            rawLossRate: 0,
            quicLossRate: 0,
            redundancyFactor: result.redundancyFactor,
            packetsSent: 0,
            duplicatesSent: 0,
            duplicatesDroppedRx: 0,
            reconnects: 0,
            migrations: 0,
          };
          active = { key, child, result, status };
          activeTunnels.set(key, active);
          failedCooldownUntil.delete(key);
          finish(result);
          return;
        }
        if (parsed.type === "metrics" && active !== undefined) {
          active.status = {
            ...active.status,
            connected: Boolean(parsed.connected),
            rttMs: typeof parsed.rttMs === "number" ? parsed.rttMs : active.status.rttMs,
            rawLossRate:
              typeof parsed.rawLossRate === "number"
                ? parsed.rawLossRate
                : active.status.rawLossRate,
            quicLossRate:
              typeof parsed.quicLossRate === "number"
                ? parsed.quicLossRate
                : active.status.quicLossRate,
            redundancyFactor:
              typeof parsed.redundancyFactor === "number"
                ? parsed.redundancyFactor
                : active.status.redundancyFactor,
            packetsSent:
              typeof parsed.packetsSent === "number"
                ? parsed.packetsSent
                : active.status.packetsSent,
            duplicatesSent:
              typeof parsed.duplicatesSent === "number"
                ? parsed.duplicatesSent
                : active.status.duplicatesSent,
            duplicatesDroppedRx:
              typeof parsed.duplicatesDroppedRx === "number"
                ? parsed.duplicatesDroppedRx
                : active.status.duplicatesDroppedRx,
            reconnects:
              typeof parsed.reconnects === "number" ? parsed.reconnects : active.status.reconnects,
            migrations:
              typeof parsed.migrations === "number" ? parsed.migrations : active.status.migrations,
          };
        }
      };

      child.stdout?.setEncoding("utf8");
      child.stdout?.on("data", (chunk: string) => {
        stdoutBuffer += chunk;
        let idx = stdoutBuffer.indexOf("\n");
        while (idx !== -1) {
          handleLine(stdoutBuffer.slice(0, idx).trim());
          stdoutBuffer = stdoutBuffer.slice(idx + 1);
          idx = stdoutBuffer.indexOf("\n");
        }
      });

      child.on("error", () => {
        if (activeTunnels.get(key)?.child === child) {
          activeTunnels.delete(key);
        }
        finish(null);
      });

      child.on("exit", () => {
        if (activeTunnels.get(key)?.child === child) {
          activeTunnels.delete(key);
        }
        finish(null);
      });
    });
  };

  return DesktopQuicTunnel.of({
    ensureTunnel: Effect.fn("DesktopQuicTunnel.ensureTunnel")(function* (input) {
      const key = tunnelKey(input);
      const existing = activeTunnels.get(key);
      if (existing !== undefined && existing.child.exitCode === null) {
        return existing.result;
      }
      const nowMs = yield* Clock.currentTimeMillis;
      const cooldownUntil = failedCooldownUntil.get(key);
      if (cooldownUntil !== undefined && nowMs < cooldownUntil) {
        return null;
      }
      const inflight = pendingTunnels.get(key);
      if (inflight !== undefined) {
        return yield* Effect.promise(() => inflight);
      }
      const promise = spawnTunnel(input, key).finally(() => {
        if (pendingTunnels.get(key) === promise) {
          pendingTunnels.delete(key);
        }
      });
      pendingTunnels.set(key, promise);
      return yield* Effect.promise(() => promise);
    }),
    getTunnelStatuses: Effect.sync(() =>
      Array.from(activeTunnels.values()).map((entry) => entry.status),
    ),
    migrateTunnels: Effect.sync(() => {
      failedCooldownUntil.clear();
      migrateAll();
    }),
    setRedundancyMode: Effect.fn("DesktopQuicTunnel.setRedundancyMode")(function* (mode) {
      yield* Effect.sync(() => {
        currentMode = mode;
        for (const tunnel of activeTunnels.values()) {
          sendControlCommand(tunnel.child, { type: "setRedundancy", mode });
        }
      });
    }),
    closeAllTunnels: Effect.sync(closeAll),
  });
});

export const layer = Layer.effect(DesktopQuicTunnel, make);
