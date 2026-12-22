// oxlint-disable effecttsgo/node-builtin-import -- Spawns and manages the standalone Rust QUIC server daemon (like t3-session-keeper).
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import type { QuicTransportCapability } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { isSharedAddressSpaceHost, isTailnetHost } from "@t3tools/shared/hostClassification";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";

import { isRemoteReachableHost, loopbackBindAddress } from "../auth/utils.ts";
import { pendingUpdateHandoffExists } from "../cloud/updateHandoff.ts";
import * as ServerConfig from "../config.ts";

const QUIC_BRIDGE_PATH_ENV = "T3CODE_QUIC_BRIDGE_PATH";
const QUIC_DISABLED_ENV = "T3CODE_QUIC_DISABLED";
const QUIC_PORT_ENV = "T3CODE_QUIC_PORT";
const QUIC_HOST_ENV = "T3CODE_QUIC_HOST";
const QUIC_REDUNDANCY_ENV = "T3CODE_QUIC_REDUNDANCY";
const KEEP_SESSIONS_ENV = "T3CODE_KEEP_SESSIONS";

export class QuicBridgeServer extends Context.Service<
  QuicBridgeServer,
  {
    readonly getAdvertisedTransport: Effect.Effect<QuicTransportCapability | undefined>;
  }
>()("t3/quic/QuicBridgeServer") {}

interface ServerReadyMessage {
  readonly type: "serverReady";
  readonly listenAddr: string;
  readonly port: number;
  readonly fingerprintSha256: string;
  readonly alpn: string;
  readonly adaptiveRedundancy: boolean;
  readonly bulkSidecar?: boolean;
  readonly bulkPipelineDepth?: number;
  readonly reattached?: boolean;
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

function resolveQuicBridgeBinaryPath(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
): string | undefined {
  const fromEnv = env[QUIC_BRIDGE_PATH_ENV]?.trim();
  if (fromEnv && isExecutableFile(fromEnv, platform)) {
    return fromEnv;
  }
  const exe = binaryName(platform);
  const repoRootCandidates = [
    NodePath.resolve(import.meta.dirname, "../../../../native/quic-bridge/target/release", exe),
    NodePath.resolve(import.meta.dirname, "../../../../native/quic-bridge/target/debug", exe),
    NodePath.resolve(import.meta.dirname, "../../../native/quic-bridge/target/release", exe),
    NodePath.resolve(import.meta.dirname, "../../../native/quic-bridge/target/debug", exe),
  ];
  for (const candidate of repoRootCandidates) {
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

/**
 * Find the host's Tailscale interface IPv4 address (or Tailscale IPv6 fallback) so
 * `--tailscale-serve` binds QUIC UDP strictly to the tailnet instead of `0.0.0.0`.
 */
function resolveTailscaleBindHost(): string | undefined {
  const interfaces = NodeOS.networkInterfaces();
  let ipv6Fallback: string | undefined;
  for (const [name, entries = []] of Object.entries(interfaces)) {
    const isTsIface =
      /^tailscale/i.test(name) ||
      entries.some((entry) => entry.family === "IPv6" && isTailnetHost(entry.address));
    if (!isTsIface) continue;
    for (const entry of entries) {
      if (entry.internal) continue;
      if (
        entry.family === "IPv4" &&
        NodeNet.isIPv4(entry.address) &&
        isSharedAddressSpaceHost(entry.address)
      ) {
        return entry.address;
      }
      if (entry.family === "IPv6" && isTailnetHost(entry.address) && ipv6Fallback === undefined) {
        ipv6Fallback = entry.address;
      }
    }
  }
  return ipv6Fallback;
}

function parseQuicPort(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw.trim(), 10);
  if (!Number.isInteger(parsed) || parsed < 1 || parsed > 65535) {
    return fallback;
  }
  return parsed;
}

function parseServerReadyLine(line: string): ServerReadyMessage | undefined {
  try {
    const parsed = JSON.parse(line) as Partial<ServerReadyMessage>;
    if (
      parsed.type === "serverReady" &&
      typeof parsed.port === "number" &&
      typeof parsed.fingerprintSha256 === "string" &&
      parsed.fingerprintSha256.length === 64 &&
      typeof parsed.alpn === "string" &&
      typeof parsed.adaptiveRedundancy === "boolean"
    ) {
      return parsed as ServerReadyMessage;
    }
  } catch {
    // Ignore non-JSON lines.
  }
  return undefined;
}

function formatListenAddr(host: string, port: number): string {
  return host.includes(":") && !host.startsWith("[") ? `[${host}]:${port}` : `${host}:${port}`;
}

function sendControlLine(proc: NodeChildProcess.ChildProcess, payload: unknown): void {
  try {
    if (proc.stdin && !proc.stdin.destroyed && proc.exitCode === null) {
      proc.stdin.write(`${JSON.stringify(payload)}\n`);
    }
  } catch {
    // Ignore already-closed stdin.
  }
}

function detachForHandover(proc: NodeChildProcess.ChildProcess): void {
  sendControlLine(proc, { type: "detach" });
  try {
    proc.stdin?.end();
  } catch {
    // Ignore already-closed stdin.
  }
  proc.unref();
}

function stopChildProcess(proc: NodeChildProcess.ChildProcess): void {
  sendControlLine(proc, { type: "shutdown" });
  try {
    proc.stdin?.end();
  } catch {
    // Ignore already-closed pipe.
  }
  if (proc.exitCode === null && !proc.killed) {
    proc.kill("SIGTERM");
  }
}

// `t3code.service` can start before `tailscaled` has assigned the tailnet address (seen on boot).
// Keep polling instead of serving TCP-only for the whole server lifetime.
const TAILSCALE_BIND_POLL_INTERVAL = "2 seconds";

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const env = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const path = yield* Path.Path;
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  const advertisedRef = yield* Ref.make<QuicTransportCapability | undefined>(undefined);
  const service = QuicBridgeServer.of({
    getAdvertisedTransport: Ref.get(advertisedRef),
  });

  if (env[QUIC_DISABLED_ENV] === "1") {
    return service;
  }

  const explicitHost = env[QUIC_HOST_ENV]?.trim();
  const explicitPort = env[QUIC_PORT_ENV]?.trim();

  // Never bind 0.0.0.0 when running behind --tailscale-serve; bind strictly to the Tailscale IP.
  const staticListenHost =
    explicitHost || (isRemoteReachableHost(config.host) && config.host ? config.host : undefined);
  const waitsForTailscale = staticListenHost === undefined && config.tailscaleServeEnabled;
  if (staticListenHost === undefined && !waitsForTailscale) {
    return service;
  }

  const binaryPath = resolveQuicBridgeBinaryPath(env, platform);
  if (!binaryPath) {
    yield* Effect.logDebug("QUIC bridge binary not found; serving HTTP/WS over TCP only.");
    return service;
  }

  const quicPort = parseQuicPort(explicitPort, config.port);
  const upstreamHost = loopbackBindAddress(config.host) ?? "127.0.0.1";
  const certDir = path.join(config.stateDir, "quic");
  const controlSocket = path.join(certDir, "control.sock");
  const redundancyMode = env[QUIC_REDUNDANCY_ENV]?.trim() || "auto";
  const keepAliveAcrossRestarts = env[KEEP_SESSIONS_ENV] === "1";

  const startBridge = Effect.fn("QuicBridgeServer.startBridge")(function* (listenHost: string) {
    const childArgs = [
      "server",
      "--listen",
      formatListenAddr(listenHost, quicPort),
      "--upstream",
      formatListenAddr(upstreamHost, config.port),
      "--cert-dir",
      certDir,
      ...(platform === "win32" ? [] : ["--control-socket", controlSocket]),
      "--redundancy",
      redundancyMode,
    ];

    const child = yield* Effect.acquireRelease(
      Effect.sync(() =>
        NodeChildProcess.spawn(binaryPath, childArgs, {
          stdio: ["pipe", "pipe", "pipe"],
          detached: platform !== "win32",
          windowsHide: true,
        }),
      ),
      (proc) =>
        Effect.gen(function* () {
          const updating = yield* pendingUpdateHandoffExists.pipe(
            Effect.orElseSucceed(() => false),
          );
          if (platform !== "win32" && (updating || keepAliveAcrossRestarts)) {
            // Handover mode: keep UDP socket & active QUIC connections alive for the successor T3 server.
            yield* Effect.sync(() => detachForHandover(proc));
            return;
          }
          yield* Effect.sync(() => stopChildProcess(proc));
        }),
    );

    const readyOption = yield* Effect.callback<ServerReadyMessage | undefined>((resume) => {
      let settled = false;
      let stdoutBuffer = "";
      const finish = (value: ServerReadyMessage | undefined) => {
        if (settled) return;
        settled = true;
        resume(Effect.succeed(value));
      };

      const onData = (chunk: string) => {
        stdoutBuffer += chunk;
        let newlineIdx = stdoutBuffer.indexOf("\n");
        while (newlineIdx !== -1) {
          const line = stdoutBuffer.slice(0, newlineIdx).trim();
          stdoutBuffer = stdoutBuffer.slice(newlineIdx + 1);
          const parsed = parseServerReadyLine(line);
          if (parsed !== undefined) {
            finish(parsed);
            return;
          }
          newlineIdx = stdoutBuffer.indexOf("\n");
        }
      };
      const onStop = () => finish(undefined);

      child.stdout?.setEncoding("utf8");
      child.stdout?.on("data", onData);
      child.on("error", onStop);
      child.on("exit", onStop);

      return Effect.sync(() => {
        child.stdout?.off("data", onData);
        child.off("error", onStop);
        child.off("exit", onStop);
      });
    }).pipe(Effect.timeoutOption("5 seconds"));

    const ready = Option.getOrUndefined(readyOption);
    if (ready === undefined) {
      yield* Effect.logWarning(
        "QUIC flaky-link bridge did not become ready; falling back to TCP only.",
      );
      yield* Effect.sync(() => stopChildProcess(child));
      return;
    }

    yield* Ref.set(advertisedRef, {
      port: ready.port,
      fingerprintSha256: ready.fingerprintSha256,
      alpn: ready.alpn,
      adaptiveRedundancy: ready.adaptiveRedundancy,
      ...(typeof ready.bulkSidecar === "boolean" ? { bulkSidecar: ready.bulkSidecar } : {}),
      ...(typeof ready.bulkPipelineDepth === "number" && Number.isInteger(ready.bulkPipelineDepth)
        ? { bulkPipelineDepth: ready.bulkPipelineDepth }
        : {}),
    });
    child.on("exit", () => {
      runFork(Ref.set(advertisedRef, undefined));
    });
    yield* Effect.logInfo(
      ready.reattached
        ? "Reattached to surviving QUIC flaky-link bridge after handover"
        : "QUIC flaky-link bridge listening",
      {
        listenAddr: ready.listenAddr,
        port: ready.port,
        alpn: ready.alpn,
        adaptiveRedundancy: ready.adaptiveRedundancy,
      },
    );
  });

  if (staticListenHost !== undefined) {
    yield* startBridge(staticListenHost);
    return service;
  }

  const bootTailscaleHost = resolveTailscaleBindHost();
  if (bootTailscaleHost !== undefined) {
    yield* startBridge(bootTailscaleHost);
    return service;
  }

  yield* Effect.logInfo(
    "Tailscale address not assigned yet; QUIC bridge starts once the tailnet interface is up.",
  );
  const waitForTailscaleHost: Effect.Effect<string> = Effect.suspend(() => {
    const host = resolveTailscaleBindHost();
    return host !== undefined
      ? Effect.succeed(host)
      : Effect.sleep(TAILSCALE_BIND_POLL_INTERVAL).pipe(Effect.andThen(waitForTailscaleHost));
  });
  yield* waitForTailscaleHost.pipe(Effect.flatMap(startBridge), Effect.forkScoped);

  return service;
});

export const layer = Layer.effect(QuicBridgeServer, make);
