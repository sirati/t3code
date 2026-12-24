// oxlint-disable effecttsgo/node-builtin-import -- Loads the in-process Rust Node-API (.node) QUIC flaky-link client module.
import * as NodeFS from "node:fs";
import * as NodeModule from "node:module";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeTls from "node:tls";

import {
  DesktopQuicTunnelEnsureResultSchema,
  DesktopQuicTunnelStatusSchema,
  QuicRpcStreamEventSchema,
  type DesktopQuicTunnelEnsureInput,
  type DesktopQuicTunnelEnsureResult,
  type DesktopQuicTunnelStatus,
  type QuicRedundancyMode,
  type QuicRpcStreamEvent,
  type QuicRpcStreamOpenRequest,
  type QuicTransportClass,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ElectronPowerMonitor from "../electron/ElectronPowerMonitor.ts";

const QUIC_ADDON_PATH_ENV = "T3CODE_QUIC_ADDON_PATH";
const FAILED_PROBE_COOLDOWN_MS = 3_000;
const DIRECT_FALLBACK_CONNECT_TIMEOUT_MS = 5_000;

const decodeEnsureResultJson = Schema.decodeEffect(
  Schema.fromJsonString(DesktopQuicTunnelEnsureResultSchema),
);
const decodeTunnelStatusesJson = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Array(DesktopQuicTunnelStatusSchema)),
);
const encodeUnknownJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const decodeUnknownJson = Schema.decodeEffect(Schema.fromJsonString(Schema.Unknown));
const decodeRpcStreamEventJson = Schema.decodeUnknownOption(
  Schema.fromJsonString(QuicRpcStreamEventSchema),
);

const HEADER_DELIMITER = Buffer.from("\r\n\r\n");
const MAX_FORWARDER_HEAD_BYTES = 64 * 1024;

export interface DirectOriginForwarder {
  readonly addr: string;
  readonly close: () => void;
}

export interface DirectOriginForwarderOptions {
  readonly connectTimeoutMs?: number;
}

function rewriteForwardedHttpHead(headText: string, hostHeader: string): string {
  const hasUpgrade = /^upgrade:/im.test(headText);
  let rewritten = /^host:[^\r\n]*/im.test(headText)
    ? headText.replace(/^host:[^\r\n]*/im, `Host: ${hostHeader}`)
    : `${headText}\r\nHost: ${hostHeader}`;
  if (!hasUpgrade) {
    rewritten = /^connection:[^\r\n]*/im.test(rewritten)
      ? rewritten.replace(/^connection:[^\r\n]*/im, "Connection: close")
      : `${rewritten}\r\nConnection: close`;
  }
  return rewritten;
}

export function startDirectOriginForwarder(
  originHttpBaseUrl: string,
  options?: DirectOriginForwarderOptions,
): Promise<DirectOriginForwarder | null> {
  const parsed = URL.parse(originHttpBaseUrl);
  if (!parsed || (parsed.protocol !== "https:" && parsed.protocol !== "http:")) {
    return Promise.resolve(null);
  }
  const isHttps = parsed.protocol === "https:";
  const host = parsed.hostname;
  const port = parsed.port ? Number(parsed.port) : isHttps ? 443 : 80;
  const hostHeader = parsed.host;
  if (!host || !Number.isInteger(port) || port <= 0) {
    return Promise.resolve(null);
  }
  const connectTimeoutMs = Math.max(
    100,
    options?.connectTimeoutMs ?? DIRECT_FALLBACK_CONNECT_TIMEOUT_MS,
  );

  return new Promise((resolve) => {
    const server = NodeNet.createServer((clientSock) => {
      clientSock.setNoDelay(true);
      let buffered: Buffer = Buffer.alloc(0);
      let bridged = false;

      const onData = (chunk: Buffer) => {
        if (bridged) return;
        buffered = buffered.length === 0 ? chunk : Buffer.concat([buffered, chunk]);
        const headEnd = buffered.indexOf(HEADER_DELIMITER);
        if (headEnd === -1) {
          if (buffered.length > MAX_FORWARDER_HEAD_BYTES) {
            clientSock.destroy();
          }
          return;
        }
        bridged = true;
        clientSock.off("data", onData);
        clientSock.pause();

        const headText = buffered.subarray(0, headEnd).toString("latin1");
        const rest = buffered.subarray(headEnd + HEADER_DELIMITER.length);
        const rewrittenHead = Buffer.from(
          `${rewriteForwardedHttpHead(headText, hostHeader)}\r\n\r\n`,
          "latin1",
        );

        let upstream: NodeNet.Socket;
        try {
          upstream = isHttps
            ? NodeTls.connect({
                host,
                port,
                ...(NodeNet.isIP(host) === 0 ? { servername: host } : {}),
              })
            : NodeNet.connect({ host, port });
        } catch {
          if (!clientSock.destroyed) clientSock.destroy();
          return;
        }
        upstream.setNoDelay(true);

        const closeBoth = () => {
          upstream.setTimeout(0);
          if (!clientSock.destroyed) clientSock.destroy();
          if (!upstream.destroyed) upstream.destroy();
        };
        upstream.setTimeout(connectTimeoutMs, closeBoth);
        upstream.once(isHttps ? "secureConnect" : "connect", () => {
          upstream.setTimeout(0);
        });
        upstream.on("error", closeBoth);
        clientSock.on("error", closeBoth);
        upstream.on("close", () => {
          upstream.setTimeout(0);
          if (!clientSock.destroyed) clientSock.end();
        });
        clientSock.on("close", () => {
          upstream.setTimeout(0);
          if (!upstream.destroyed) upstream.end();
        });

        upstream.write(rewrittenHead);
        if (rest.length > 0) {
          upstream.write(rest);
        }
        clientSock.resume();
        clientSock.pipe(upstream);
        upstream.pipe(clientSock);
      };

      clientSock.on("data", onData);
      clientSock.on("error", () => {
        if (!clientSock.destroyed) clientSock.destroy();
      });
    });

    server.once("error", () => resolve(null));
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (!address || typeof address === "string") {
        server.close();
        resolve(null);
        return;
      }
      resolve({
        addr: `127.0.0.1:${address.port}`,
        close: () => {
          server.close();
        },
      });
    });
  });
}

export interface DesktopQuicDirectFileDownloadInput {
  readonly tunnelKey?: string;
  readonly remoteHost?: string;
  readonly path: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly destPath: string;
  readonly priority?: number;
}

export interface DesktopQuicDirectFileDownloadResult {
  readonly status: number;
  readonly bytesWritten: number;
  readonly blake3Hex: string;
  readonly goodputMbps: number;
  readonly destPath: string;
}

export interface DesktopQuicDirectFileUploadInput {
  readonly tunnelKey?: string;
  readonly remoteHost?: string;
  readonly method?: string;
  readonly path: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly srcPath: string;
  readonly priority?: number;
}

export interface DesktopQuicDirectFileUploadResult {
  readonly status: number;
  readonly bytesSent: number;
  readonly goodputMbps: number;
  readonly bodyUtf8: string | null;
}

export interface DesktopQuicBulkBatchItemInput {
  readonly objectId: number;
  readonly method?: string;
  readonly path: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly priority?: number;
  readonly deps?: ReadonlyArray<number>;
}

export interface DesktopQuicBulkBatchInput {
  readonly tunnelKey?: string;
  readonly remoteHost?: string;
  readonly items: ReadonlyArray<DesktopQuicBulkBatchItemInput>;
}

export interface DesktopQuicBulkBatchItemResult {
  readonly objectId: number;
  readonly status: number;
  readonly contentType: string | null;
  readonly bodyLen: number;
  readonly bodyUtf8: string | null;
  readonly bodyBase64: string | null;
  readonly error: string | null;
}

export interface DesktopQuicBulkBatchResult {
  readonly items: ReadonlyArray<DesktopQuicBulkBatchItemResult>;
  readonly totalBytes: number;
  readonly goodputMbps: number;
}

export class DesktopQuicRpcStreamError extends Schema.TaggedError<DesktopQuicRpcStreamError>()(
  "DesktopQuicRpcStreamError",
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export class DesktopQuicTunnel extends Context.Service<
  DesktopQuicTunnel,
  {
    readonly ensureTunnel: (
      input: DesktopQuicTunnelEnsureInput,
    ) => Effect.Effect<DesktopQuicTunnelEnsureResult | null>;
    readonly getTunnelStatuses: Effect.Effect<readonly DesktopQuicTunnelStatus[]>;
    readonly migrateTunnels: Effect.Effect<void>;
    readonly setRedundancyMode: (mode: QuicRedundancyMode) => Effect.Effect<void>;
    readonly setDisabledClasses: (
      classes: ReadonlyArray<QuicTransportClass>,
    ) => Effect.Effect<void>;
    readonly closeAllTunnels: Effect.Effect<void>;
    readonly downloadFileToPath: (
      input: DesktopQuicDirectFileDownloadInput,
    ) => Effect.Effect<DesktopQuicDirectFileDownloadResult | null>;
    readonly uploadFileFromPath: (
      input: DesktopQuicDirectFileUploadInput,
    ) => Effect.Effect<DesktopQuicDirectFileUploadResult | null>;
    readonly fetchBulkBatch: (
      input: DesktopQuicBulkBatchInput,
    ) => Effect.Effect<DesktopQuicBulkBatchResult | null>;
    readonly openRpcStream: (
      input: QuicRpcStreamOpenRequest,
    ) => Effect.Effect<number, DesktopQuicRpcStreamError>;
    readonly closeRpcStream: (streamId: number) => Effect.Effect<void>;
    readonly subscribeRpcStreamEvents: (
      listener: (event: QuicRpcStreamEvent) => Effect.Effect<void>,
    ) => Effect.Effect<void, never, Scope.Scope>;
  }
>()("@t3tools/desktop/quic/DesktopQuicTunnel") {}

export interface NativeQuicTunnelManager {
  ensureTunnel(requestJson: string): Promise<string>;
  getTunnelStatuses(): Promise<string>;
  migrateTunnels(): void;
  setRedundancyMode(mode: string): void;
  setDisabledClasses?(classesJson: string): void;
  closeAllTunnels(): void;
  downloadFileToPath?(requestJson: string): Promise<string>;
  uploadFileFromPath?(requestJson: string): Promise<string>;
  fetchBulkBatch?(requestJson: string): Promise<string>;
  setRpcEventCallback?(callback: (eventJson: string) => void): void;
  openRpcStream?(requestJson: string): Promise<number>;
  closeRpcStream?(streamId: number): void;
}

interface NativeQuicAddon {
  QuicTunnelManager: new () => NativeQuicTunnelManager;
}

function addonFileCandidates(
  platform: NodeJS.Platform,
  arch: NodeJS.Architecture,
): readonly string[] {
  const archTag = arch === "arm64" ? "arm64" : "x64";
  if (platform === "darwin") {
    return [`t3-quic-node.darwin-${archTag}.node`, "libt3_quic_node.dylib"];
  }
  if (platform === "win32") {
    return [`t3-quic-node.win32-${archTag}-msvc.node`, "t3_quic_node.dll"];
  }
  return [`t3-quic-node.linux-${archTag}-gnu.node`, "libt3_quic_node.so"];
}

function isReadableFile(candidate: string): boolean {
  try {
    return NodeFS.statSync(candidate).isFile();
  } catch {
    return false;
  }
}

function resolveDesktopQuicAddonPath(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
  arch: NodeJS.Architecture,
): string | undefined {
  const fromEnv = env[QUIC_ADDON_PATH_ENV]?.trim();
  if (fromEnv && isReadableFile(fromEnv)) {
    return fromEnv;
  }
  const names = addonFileCandidates(platform, arch);
  const dirs = [
    NodePath.resolve(import.meta.dirname, "../../../../native/quic-bridge/target/release"),
    NodePath.resolve(import.meta.dirname, "../../../../native/quic-bridge/target/debug"),
    NodePath.resolve(import.meta.dirname, "../../../native/quic-bridge/target/release"),
    NodePath.resolve(import.meta.dirname, "../../../native/quic-bridge/target/debug"),
  ];
  for (const dir of dirs) {
    for (const name of names) {
      const candidate = NodePath.join(dir, name);
      if (isReadableFile(candidate)) return candidate;
    }
  }
  return undefined;
}

function loadNativeManager(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
  arch: NodeJS.Architecture,
): NativeQuicTunnelManager | undefined {
  const addonPath = resolveDesktopQuicAddonPath(env, platform, arch);
  if (!addonPath) return undefined;
  try {
    let mod: Partial<NativeQuicAddon>;
    if (addonPath.endsWith(".node")) {
      const req = NodeModule.createRequire(import.meta.url);
      mod = req(addonPath) as Partial<NativeQuicAddon>;
    } else {
      // `require()` treats `.so`/`.dylib`/`.dll` as JS; load debug/shared builds via `dlopen`.
      const dlopenModule = { exports: {} as Partial<NativeQuicAddon> };
      process.dlopen(dlopenModule, addonPath);
      mod = dlopenModule.exports;
    }
    if (typeof mod.QuicTunnelManager !== "function") return undefined;
    return new mod.QuicTunnelManager();
  } catch {
    return undefined;
  }
}

function tunnelKey(input: DesktopQuicTunnelEnsureInput): string {
  return `${input.remoteHost.toLowerCase()}:${input.quicPort}:${input.fingerprintSha256.toLowerCase()}`;
}

export const makeDesktopQuicTunnel = Effect.fn("DesktopQuicTunnel.make")(function* (options?: {
  readonly loadManager?: () => NativeQuicTunnelManager | undefined;
  readonly directForwarderConnectTimeoutMs?: number;
}) {
  const env = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const arch = yield* HostProcess.Architecture;
  const powerMonitor = yield* ElectronPowerMonitor.ElectronPowerMonitor;

  let manager: NativeQuicTunnelManager | undefined;
  let loadAttempted = false;
  const rpcEventListeners = new Set<(event: QuicRpcStreamEvent) => void>();
  const ensureNativeManager = (): NativeQuicTunnelManager | undefined => {
    if (!loadAttempted) {
      loadAttempted = true;
      manager = options?.loadManager
        ? options.loadManager()
        : loadNativeManager(env, platform, arch);
      if (manager?.setRpcEventCallback) {
        try {
          manager.setRpcEventCallback((eventJson: string) => {
            const parsed = decodeRpcStreamEventJson(eventJson);
            if (Option.isNone(parsed)) return;
            for (const listener of rpcEventListeners) {
              try {
                listener(parsed.value);
              } catch {
                // Keep delivering events to remaining listeners.
              }
            }
          });
        } catch {
          // Ignore callback registration failure on incompatible native builds.
        }
      }
    }
    return manager;
  };

  const failedCooldownUntil = new Map<string, number>();
  const directForwarders = new Map<string, DirectOriginForwarder>();
  let currentMode: QuicRedundancyMode = "auto";
  let currentDisabledClasses: ReadonlyArray<QuicTransportClass> = [];

  const ensureDirectForwarder = Effect.fn("DesktopQuicTunnel.ensureDirectForwarder")(function* (
    originHttpBaseUrl: string | undefined,
  ) {
    const trimmed = originHttpBaseUrl?.trim();
    if (!trimmed) return undefined;
    const existing = directForwarders.get(trimmed);
    if (existing) return existing.addr;
    const created = yield* Effect.tryPromise({
      try: () =>
        startDirectOriginForwarder(
          trimmed,
          options?.directForwarderConnectTimeoutMs !== undefined
            ? { connectTimeoutMs: options.directForwarderConnectTimeoutMs }
            : undefined,
        ),
      catch: () => null,
    }).pipe(Effect.orElseSucceed(() => null));
    if (!created) return undefined;
    directForwarders.set(trimmed, created);
    return created.addr;
  });

  const closeAll = () => {
    manager?.closeAllTunnels();
    for (const forwarder of directForwarders.values()) {
      forwarder.close();
    }
    directForwarders.clear();
  };

  yield* Effect.addFinalizer(() => Effect.sync(closeAll));

  yield* powerMonitor.onSimpleEvent("resume", () => {
    failedCooldownUntil.clear();
    manager?.migrateTunnels();
  });

  return DesktopQuicTunnel.of({
    ensureTunnel: Effect.fn("DesktopQuicTunnel.ensureTunnel")(function* (input) {
      const nativeManager = ensureNativeManager();
      if (!nativeManager) {
        return null;
      }
      const key = tunnelKey(input);
      const nowMs = yield* Clock.currentTimeMillis;
      const cooldownUntil = failedCooldownUntil.get(key);
      if (cooldownUntil !== undefined && nowMs < cooldownUntil) {
        return null;
      }

      const directFallbackAddr = yield* ensureDirectForwarder(input.originHttpBaseUrl);
      const effectiveDisabledClasses = input.disabledClasses ?? currentDisabledClasses;
      if (input.disabledClasses !== undefined) {
        currentDisabledClasses = input.disabledClasses;
      }

      const payload = yield* encodeUnknownJson({
        remoteHost: input.remoteHost,
        quicPort: input.quicPort,
        fingerprintSha256: input.fingerprintSha256,
        ...(input.alpn !== undefined ? { alpn: input.alpn } : {}),
        redundancyMode: input.redundancyMode ?? currentMode,
        ...(directFallbackAddr !== undefined ? { directFallbackAddr } : {}),
        disabledClasses: effectiveDisabledClasses,
        ...(input.prefetchPaths !== undefined ? { prefetchPaths: input.prefetchPaths } : {}),
      }).pipe(Effect.orElseSucceed(() => null));
      if (payload === null) {
        return null;
      }

      const raw = yield* Effect.tryPromise({
        try: () => nativeManager.ensureTunnel(payload),
        catch: () => null,
      }).pipe(Effect.orElseSucceed(() => null));

      if (raw === null) {
        const failedAt = yield* Clock.currentTimeMillis;
        failedCooldownUntil.set(key, failedAt + FAILED_PROBE_COOLDOWN_MS);
        return null;
      }
      failedCooldownUntil.delete(key);
      const decoded = yield* decodeEnsureResultJson(raw).pipe(Effect.orElseSucceed(() => null));
      if (decoded === null) {
        return null;
      }
      const nativeRpcSupported =
        typeof nativeManager.openRpcStream === "function" &&
        typeof nativeManager.setRpcEventCallback === "function" &&
        decoded.negotiatedAlpn !== "t3-quic/1";
      return {
        ...decoded,
        quicRpcStreams: nativeRpcSupported,
      };
    }),
    getTunnelStatuses: Effect.gen(function* () {
      const nativeManager = ensureNativeManager();
      if (!nativeManager) {
        return [] as readonly DesktopQuicTunnelStatus[];
      }
      const raw = yield* Effect.tryPromise({
        try: () => nativeManager.getTunnelStatuses(),
        catch: () => "[]",
      }).pipe(Effect.orElseSucceed(() => "[]"));
      return yield* decodeTunnelStatusesJson(raw).pipe(
        Effect.orElseSucceed(() => [] as readonly DesktopQuicTunnelStatus[]),
      );
    }),
    migrateTunnels: Effect.sync(() => {
      failedCooldownUntil.clear();
      manager?.migrateTunnels();
    }),
    setRedundancyMode: Effect.fn("DesktopQuicTunnel.setRedundancyMode")(function* (mode) {
      yield* Effect.sync(() => {
        currentMode = mode;
        const nativeManager = ensureNativeManager();
        try {
          nativeManager?.setRedundancyMode(mode);
        } catch {
          // Ignore invalid mode errors.
        }
      });
    }),
    setDisabledClasses: Effect.fn("DesktopQuicTunnel.setDisabledClasses")(function* (classes) {
      currentDisabledClasses = [...classes];
      const payload = yield* encodeUnknownJson(currentDisabledClasses).pipe(
        Effect.orElseSucceed(() => "[]"),
      );
      yield* Effect.sync(() => {
        const nativeManager = ensureNativeManager();
        try {
          nativeManager?.setDisabledClasses?.(payload);
        } catch {
          // Ignore invalid class list errors.
        }
      });
    }),
    closeAllTunnels: Effect.sync(closeAll),
    downloadFileToPath: Effect.fn("DesktopQuicTunnel.downloadFileToPath")(function* (input) {
      const nativeManager = ensureNativeManager();
      if (!nativeManager?.downloadFileToPath) {
        return null;
      }
      const payload = yield* encodeUnknownJson(input).pipe(Effect.orElseSucceed(() => null));
      if (payload === null) return null;
      const raw = yield* Effect.tryPromise({
        try: () => nativeManager.downloadFileToPath!(payload),
        catch: () => null,
      }).pipe(Effect.orElseSucceed(() => null));
      if (raw === null) return null;
      return yield* decodeUnknownJson(raw).pipe(
        Effect.map((parsed) => parsed as DesktopQuicDirectFileDownloadResult),
        Effect.orElseSucceed(() => null),
      );
    }),
    uploadFileFromPath: Effect.fn("DesktopQuicTunnel.uploadFileFromPath")(function* (input) {
      const nativeManager = ensureNativeManager();
      if (!nativeManager?.uploadFileFromPath) {
        return null;
      }
      const payload = yield* encodeUnknownJson(input).pipe(Effect.orElseSucceed(() => null));
      if (payload === null) return null;
      const raw = yield* Effect.tryPromise({
        try: () => nativeManager.uploadFileFromPath!(payload),
        catch: () => null,
      }).pipe(Effect.orElseSucceed(() => null));
      if (raw === null) return null;
      return yield* decodeUnknownJson(raw).pipe(
        Effect.map((parsed) => parsed as DesktopQuicDirectFileUploadResult),
        Effect.orElseSucceed(() => null),
      );
    }),
    fetchBulkBatch: Effect.fn("DesktopQuicTunnel.fetchBulkBatch")(function* (input) {
      const nativeManager = ensureNativeManager();
      if (!nativeManager?.fetchBulkBatch) {
        return null;
      }
      const payload = yield* encodeUnknownJson(input).pipe(Effect.orElseSucceed(() => null));
      if (payload === null) return null;
      const raw = yield* Effect.tryPromise({
        try: () => nativeManager.fetchBulkBatch!(payload),
        catch: () => null,
      }).pipe(Effect.orElseSucceed(() => null));
      if (raw === null) return null;
      return yield* decodeUnknownJson(raw).pipe(
        Effect.map((parsed) => parsed as DesktopQuicBulkBatchResult),
        Effect.orElseSucceed(() => null),
      );
    }),
    openRpcStream: Effect.fn("DesktopQuicTunnel.openRpcStream")(function* (input) {
      const nativeManager = ensureNativeManager();
      if (!nativeManager?.openRpcStream) {
        return yield* new DesktopQuicRpcStreamError({
          message: "Native QUIC RPC stream API is unavailable.",
        });
      }
      const payload = yield* encodeUnknownJson(input).pipe(
        Effect.mapError(
          (cause) =>
            new DesktopQuicRpcStreamError({
              message: `Failed to encode QUIC RPC stream request: ${cause}`,
              cause,
            }),
        ),
      );
      return yield* Effect.tryPromise({
        try: () => nativeManager.openRpcStream!(payload),
        catch: (cause) =>
          new DesktopQuicRpcStreamError({
            message:
              cause instanceof Error ? cause.message : `Failed to open QUIC RPC stream: ${cause}`,
            cause,
          }),
      });
    }),
    closeRpcStream: Effect.fn("DesktopQuicTunnel.closeRpcStream")(function* (streamId) {
      yield* Effect.sync(() => {
        try {
          manager?.closeRpcStream?.(streamId);
        } catch {
          // Ignore native stream-close errors.
        }
      });
    }),
    subscribeRpcStreamEvents: Effect.fn("DesktopQuicTunnel.subscribeRpcStreamEvents")(
      function* (listener) {
        const queue = yield* Queue.unbounded<QuicRpcStreamEvent>();
        const enqueue = (event: QuicRpcStreamEvent) => {
          Queue.offerUnsafe(queue, event);
        };
        yield* Effect.acquireRelease(
          Effect.sync(() => {
            rpcEventListeners.add(enqueue);
          }),
          () =>
            Effect.sync(() => {
              rpcEventListeners.delete(enqueue);
              Queue.shutdownUnsafe(queue);
            }),
        );
        yield* Stream.fromQueue(queue).pipe(
          Stream.runForEach(listener),
          Effect.ignoreCause,
          Effect.forkScoped({ startImmediately: true }),
        );
      },
    ),
  });
});

export const layer = Layer.effect(DesktopQuicTunnel, makeDesktopQuicTunnel());
