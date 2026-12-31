// oxlint-disable effecttsgo/node-builtin-import -- Spawns and manages the standalone Rust QUIC server daemon (like t3-session-keeper).
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import type { QuicTransportCapability } from "@t3tools/contracts/environment";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { isSharedAddressSpaceHost, isTailnetHost } from "@t3tools/shared/hostClassification";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import type * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import { isRemoteReachableHost, loopbackBindAddress } from "../auth/utils.ts";
import { pendingUpdateHandoffExists } from "../cloud/updateHandoff.ts";
import * as ServerConfig from "../config.ts";

const QUIC_BRIDGE_PATH_ENV = "T3CODE_QUIC_BRIDGE_PATH";
const QUIC_DISABLED_ENV = "T3CODE_QUIC_DISABLED";
const QUIC_PORT_ENV = "T3CODE_QUIC_PORT";
const QUIC_HOST_ENV = "T3CODE_QUIC_HOST";
const QUIC_REDUNDANCY_ENV = "T3CODE_QUIC_REDUNDANCY";
const KEEP_SESSIONS_ENV = "T3CODE_KEEP_SESSIONS";
export const QUIC_SERVER_PROFILE_TOKEN_ENV = "T3CODE_QUIC_SERVER_PROFILE_TOKEN";

export class QuicBridgeServer extends Context.Service<
  QuicBridgeServer,
  {
    readonly getAdvertisedTransport: Effect.Effect<QuicTransportCapability | undefined>;
    readonly advertisedTransportChanges: Stream.Stream<QuicTransportCapability | undefined>;
    readonly serverProfileToken: string;
  }
>()("t3/quic/QuicBridgeServer") {}

interface ServerReadyMessage {
  readonly type: "serverReady";
  readonly listenAddr: string;
  readonly port: number;
  readonly fingerprintSha256: string;
  readonly webTransportFingerprintSha256?: string;
  readonly alpn: string;
  readonly adaptiveRedundancy: boolean;
  readonly bulkSidecar?: boolean;
  readonly bulkPipelineDepth?: number;
  readonly quicRpcStreams?: boolean;
  readonly quicChannelPool?: boolean;
  readonly binaryHash?: string;
  readonly pid?: number;
  readonly protocolVersion?: number;
  readonly reattached?: boolean;
  readonly replaced?: boolean;
}

interface WebTransportCertRotatedMessage {
  readonly type: "webTransportCertRotated";
  readonly webTransportFingerprintSha256: string;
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

function resolveExecutableOnPath(
  executableName: string,
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
): string | undefined {
  const pathEnv = env.PATH ?? "";
  for (const entry of pathEnv.split(NodePath.delimiter)) {
    if (!entry) continue;
    const candidate = NodePath.join(entry, executableName);
    if (isExecutableFile(candidate, platform)) return candidate;
  }
  return undefined;
}

/**
 * Resolves `systemd-run` on Linux when a user systemd session (`XDG_RUNTIME_DIR`) is present.
 * Running `t3-quic-bridge` in its own transient scope under `app.slice` places it outside
 * `t3code.service`'s cgroup (so `KillMode=mixed` does not `SIGKILL` it on restart) and outside
 * `app-t3code.slice` (so agent CPU throttling and leftover-agent cleanup do not affect it).
 */
export function resolveSystemdRunPath(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
): string | undefined {
  if (platform !== "linux") return undefined;
  if (!env.XDG_RUNTIME_DIR?.trim()) return undefined;
  return resolveExecutableOnPath("systemd-run", env, platform);
}

export interface BridgeSpawnSpec {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly scoped: boolean;
}

export function buildBridgeSpawnSpec(input: {
  readonly binaryPath: string;
  readonly childArgs: ReadonlyArray<string>;
  readonly env: NodeJS.ProcessEnv;
  readonly platform: NodeJS.Platform;
  readonly useSystemdScope?: boolean;
  readonly unitSuffix?: string;
}): BridgeSpawnSpec {
  const systemdRun =
    input.useSystemdScope === false ? undefined : resolveSystemdRunPath(input.env, input.platform);
  if (systemdRun !== undefined) {
    const suffix = input.unitSuffix ?? NodeCrypto.randomUUID().slice(0, 8);
    return {
      command: systemdRun,
      args: [
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        `--unit=t3code-quic-bridge-${suffix}.scope`,
        "--slice=app.slice",
        "--property=TimeoutStopSec=10s",
        "--",
        input.binaryPath,
        ...input.childArgs,
      ],
      scoped: true,
    };
  }
  return {
    command: input.binaryPath,
    args: input.childArgs,
    scoped: false,
  };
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
  return resolveExecutableOnPath(exe, env, platform);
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

function parseWebTransportCertRotatedLine(
  line: string,
): WebTransportCertRotatedMessage | undefined {
  try {
    const parsed = JSON.parse(line) as Partial<WebTransportCertRotatedMessage>;
    if (
      parsed.type === "webTransportCertRotated" &&
      typeof parsed.webTransportFingerprintSha256 === "string" &&
      parsed.webTransportFingerprintSha256.length === 64
    ) {
      return parsed as WebTransportCertRotatedMessage;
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

const DETACH_CONTROL_LINE = '{"type":"detach"}\n';

function detachForHandover(proc: NodeChildProcess.ChildProcess): Effect.Effect<void> {
  return Effect.callback<void>((resume) => {
    try {
      if (proc.stdin && !proc.stdin.destroyed && proc.exitCode === null) {
        proc.stdin.write(DETACH_CONTROL_LINE);
        proc.stdin.end(() => resume(Effect.void));
        return;
      }
    } catch {
      // Ignore already-closed stdin.
    }
    resume(Effect.void);
  }).pipe(
    Effect.timeoutOption("200 millis"),
    Effect.ensuring(Effect.sync(() => proc.unref())),
    Effect.asVoid,
  );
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
  const advertisedRef = yield* SubscriptionRef.make<QuicTransportCapability | undefined>(undefined);
  const serverProfileToken = NodeCrypto.randomBytes(32).toString("hex");
  const service = QuicBridgeServer.of({
    getAdvertisedTransport: SubscriptionRef.get(advertisedRef),
    advertisedTransportChanges: SubscriptionRef.changes(advertisedRef),
    serverProfileToken,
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

    let activeChild: NodeChildProcess.ChildProcess | undefined;
    let detachActiveStdout: (() => void) | undefined;
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        const proc = activeChild;
        const detachStdout = detachActiveStdout;
        activeChild = undefined;
        detachActiveStdout = undefined;
        detachStdout?.();
        if (proc === undefined) return;
        const updating = yield* pendingUpdateHandoffExists.pipe(Effect.orElseSucceed(() => false));
        if (platform !== "win32" && (updating || keepAliveAcrossRestarts)) {
          // Handover mode: keep UDP socket & active QUIC connections alive for the successor T3 server.
          yield* detachForHandover(proc);
          return;
        }
        yield* Effect.sync(() => stopChildProcess(proc));
      }),
    );

    const trySpawn = Effect.fn("QuicBridgeServer.trySpawn")(function* (useSystemdScope: boolean) {
      const spec = buildBridgeSpawnSpec({
        binaryPath,
        childArgs,
        env,
        platform,
        useSystemdScope,
      });
      let stdoutBuffer = "";
      let readyMessage: ServerReadyMessage | undefined;
      let latestWtFingerprint: string | undefined;
      let notifyReady: ((ready: ServerReadyMessage) => void) | undefined;

      const onStdoutData = (chunk: string) => {
        stdoutBuffer += chunk;
        let newlineIdx = stdoutBuffer.indexOf("\n");
        while (newlineIdx !== -1) {
          const line = stdoutBuffer.slice(0, newlineIdx).trim();
          stdoutBuffer = stdoutBuffer.slice(newlineIdx + 1);
          if (readyMessage === undefined) {
            const parsed = parseServerReadyLine(line);
            if (parsed !== undefined) {
              readyMessage = parsed;
              if (
                latestWtFingerprint === undefined &&
                typeof parsed.webTransportFingerprintSha256 === "string" &&
                parsed.webTransportFingerprintSha256.length === 64
              ) {
                latestWtFingerprint = parsed.webTransportFingerprintSha256;
              }
              notifyReady?.(parsed);
              newlineIdx = stdoutBuffer.indexOf("\n");
              continue;
            }
          }
          const rotated = parseWebTransportCertRotatedLine(line);
          if (rotated !== undefined) {
            latestWtFingerprint = rotated.webTransportFingerprintSha256;
            runFork(
              SubscriptionRef.update(advertisedRef, (current) =>
                current === undefined || latestWtFingerprint === undefined
                  ? current
                  : {
                      ...current,
                      webTransportFingerprintSha256: latestWtFingerprint,
                    },
              ),
            );
          }
          newlineIdx = stdoutBuffer.indexOf("\n");
        }
      };

      const proc = yield* Effect.sync(() => {
        const spawned = NodeChildProcess.spawn(spec.command, spec.args, {
          stdio: ["pipe", "pipe", "pipe"],
          detached: platform !== "win32",
          windowsHide: true,
          env: {
            ...process.env,
            [QUIC_SERVER_PROFILE_TOKEN_ENV]: serverProfileToken,
          },
        });
        spawned.stdout?.setEncoding("utf8");
        spawned.stdout?.on("data", onStdoutData);
        let stderrBuffer = "";
        spawned.stderr?.setEncoding("utf8");
        spawned.stderr?.on("data", (chunk: string) => {
          stderrBuffer += chunk;
          let newlineIdx = stderrBuffer.indexOf("\n");
          while (newlineIdx !== -1) {
            const line = stderrBuffer.slice(0, newlineIdx).trim();
            stderrBuffer = stderrBuffer.slice(newlineIdx + 1);
            if (line.length > 0) {
              const isWarning = line.includes("error:") || line.includes("Refusing to");
              runFork(
                isWarning
                  ? Effect.logWarning("QUIC bridge", { message: line })
                  : Effect.logInfo("QUIC bridge", { message: line }),
              );
            }
            newlineIdx = stderrBuffer.indexOf("\n");
          }
        });
        activeChild = spawned;
        detachActiveStdout = () => spawned.stdout?.off("data", onStdoutData);
        return spawned;
      });

      const ready = Option.getOrUndefined(
        yield* Effect.callback<ServerReadyMessage | undefined>((resume) => {
          if (readyMessage !== undefined) {
            resume(Effect.succeed(readyMessage));
            return Effect.void;
          }
          let settled = false;
          const finish = (value: ServerReadyMessage | undefined) => {
            if (settled) return;
            settled = true;
            notifyReady = undefined;
            resume(Effect.succeed(value));
          };
          const onStop = () => finish(undefined);
          notifyReady = finish;
          proc.on("error", onStop);
          proc.on("exit", onStop);
          return Effect.sync(() => {
            notifyReady = undefined;
            proc.off("error", onStop);
            proc.off("exit", onStop);
          });
        }).pipe(Effect.timeoutOption("10 seconds")),
      );

      if (ready !== undefined) {
        return {
          child: proc,
          ready,
          scoped: spec.scoped,
          getLatestWtFingerprint: () => latestWtFingerprint,
          detachStdout: () => proc.stdout?.off("data", onStdoutData),
        };
      }
      proc.stdout?.off("data", onStdoutData);
      if (activeChild === proc) {
        activeChild = undefined;
        detachActiveStdout = undefined;
      }
      yield* Effect.sync(() => stopChildProcess(proc));
      return {
        child: undefined,
        ready: undefined,
        scoped: spec.scoped,
        getLatestWtFingerprint: () => undefined,
        detachStdout: () => {},
      };
    });

    let started = yield* trySpawn(true);
    if (started.ready === undefined && started.scoped) {
      yield* Effect.logDebug(
        "systemd-run scope unavailable for QUIC bridge; retrying with direct spawn.",
      );
      started = yield* trySpawn(false);
    }

    if (started.ready === undefined || started.child === undefined) {
      yield* Effect.logWarning(
        "QUIC flaky-link bridge did not become ready; falling back to TCP only.",
      );
      return;
    }

    const { child, ready, scoped, getLatestWtFingerprint, detachStdout } = started;
    const initialWtFingerprint = getLatestWtFingerprint();

    yield* SubscriptionRef.set(advertisedRef, {
      port: ready.port,
      fingerprintSha256: ready.fingerprintSha256,
      ...(initialWtFingerprint !== undefined
        ? { webTransportFingerprintSha256: initialWtFingerprint }
        : {}),
      alpn: ready.alpn,
      adaptiveRedundancy: ready.adaptiveRedundancy,
      ...(typeof ready.bulkSidecar === "boolean" ? { bulkSidecar: ready.bulkSidecar } : {}),
      ...(typeof ready.bulkPipelineDepth === "number" && Number.isInteger(ready.bulkPipelineDepth)
        ? { bulkPipelineDepth: ready.bulkPipelineDepth }
        : {}),
      ...(ready.quicRpcStreams === true ? { quicRpcStreams: true } : {}),
      ...(ready.quicChannelPool === true ? { quicChannelPool: true } : {}),
    });
    child.once("exit", () => {
      detachStdout();
      runFork(SubscriptionRef.set(advertisedRef, undefined));
    });
    yield* Effect.logInfo(
      ready.reattached
        ? "Reattached to surviving QUIC flaky-link bridge after handover"
        : ready.replaced
          ? "Replaced older QUIC flaky-link bridge daemon for upgrade"
          : "QUIC flaky-link bridge listening",
      {
        listenAddr: ready.listenAddr,
        port: ready.port,
        alpn: ready.alpn,
        adaptiveRedundancy: ready.adaptiveRedundancy,
        quicRpcStreams: ready.quicRpcStreams === true,
        quicChannelPool: ready.quicChannelPool === true,
        ...(typeof ready.binaryHash === "string" && ready.binaryHash.length > 0
          ? { binaryHash: ready.binaryHash.slice(0, 12) }
          : {}),
        ...(typeof ready.pid === "number" ? { pid: ready.pid } : {}),
        scoped,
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
