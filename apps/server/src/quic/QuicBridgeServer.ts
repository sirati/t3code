// oxlint-disable effecttsgo/node-builtin-import -- Spawns and manages the native Rust QUIC bridge helper process.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import type { QuicTransportCapability } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";

import { isRemoteReachableHost, loopbackBindAddress } from "../auth/utils.ts";
import * as ServerConfig from "../config.ts";

const QUIC_BRIDGE_PATH_ENV = "T3CODE_QUIC_BRIDGE_PATH";
const QUIC_DISABLED_ENV = "T3CODE_QUIC_DISABLED";
const QUIC_PORT_ENV = "T3CODE_QUIC_PORT";
const QUIC_HOST_ENV = "T3CODE_QUIC_HOST";
const QUIC_REDUNDANCY_ENV = "T3CODE_QUIC_REDUNDANCY";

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

function stopChildProcess(proc: NodeChildProcess.ChildProcess): void {
  try {
    proc.stdin?.end();
  } catch {
    // Ignore already-closed pipe.
  }
  if (proc.exitCode === null && !proc.killed) {
    proc.kill("SIGTERM");
  }
}

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const env = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const path = yield* Path.Path;
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  const advertisedRef = yield* Ref.make<QuicTransportCapability | undefined>(undefined);

  const shouldStart =
    env[QUIC_DISABLED_ENV] !== "1" &&
    (isRemoteReachableHost(config.host) ||
      config.tailscaleServeEnabled ||
      Boolean(env[QUIC_PORT_ENV]?.trim()));

  if (!shouldStart) {
    return QuicBridgeServer.of({
      getAdvertisedTransport: Ref.get(advertisedRef),
    });
  }

  const binaryPath = resolveQuicBridgeBinaryPath(env, platform);
  if (!binaryPath) {
    yield* Effect.logDebug("QUIC bridge binary not found; serving HTTP/WS over TCP only.");
    return QuicBridgeServer.of({
      getAdvertisedTransport: Ref.get(advertisedRef),
    });
  }

  const quicPort = parseQuicPort(env[QUIC_PORT_ENV], config.port);
  const listenHost =
    env[QUIC_HOST_ENV]?.trim() ||
    (isRemoteReachableHost(config.host) && config.host ? config.host : "0.0.0.0");
  const upstreamHost = loopbackBindAddress(config.host) ?? "127.0.0.1";
  const certDir = path.join(config.stateDir, "quic");
  const redundancyMode = env[QUIC_REDUNDANCY_ENV]?.trim() || "auto";

  const childArgs = [
    "server",
    "--listen",
    formatListenAddr(listenHost, quicPort),
    "--upstream",
    formatListenAddr(upstreamHost, config.port),
    "--cert-dir",
    certDir,
    "--redundancy",
    redundancyMode,
  ];

  const child = yield* Effect.acquireRelease(
    Effect.sync(() =>
      NodeChildProcess.spawn(binaryPath, childArgs, {
        stdio: ["pipe", "pipe", "pipe"],
        windowsHide: true,
      }),
    ),
    (proc) => Effect.sync(() => stopChildProcess(proc)),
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
  if (ready !== undefined) {
    yield* Ref.set(advertisedRef, {
      port: ready.port,
      fingerprintSha256: ready.fingerprintSha256,
      alpn: ready.alpn,
      adaptiveRedundancy: ready.adaptiveRedundancy,
    });
    child.on("exit", () => {
      runFork(Ref.set(advertisedRef, undefined));
    });
    yield* Effect.logInfo("QUIC flaky-link bridge listening", {
      listenAddr: ready.listenAddr,
      port: ready.port,
      alpn: ready.alpn,
      adaptiveRedundancy: ready.adaptiveRedundancy,
    });
  } else {
    yield* Effect.logWarning(
      "QUIC flaky-link bridge did not become ready; falling back to TCP only.",
    );
    yield* Effect.sync(() => stopChildProcess(child));
  }

  return QuicBridgeServer.of({
    getAdvertisedTransport: Ref.get(advertisedRef),
  });
});

export const layer = Layer.effect(QuicBridgeServer, make);
