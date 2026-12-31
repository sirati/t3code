// oxlint-disable effecttsgo/node-builtin-import -- Streaming SHA-256 hashing and fallback transferId generation use node builtins directly.
import * as NodeCrypto from "node:crypto";

import {
  ANDROID_UPDATE_PROFILE_MAX_BODY_BYTES,
  ANDROID_UPDATE_PROFILE_MAX_EVENTS,
  ANDROID_UPDATE_PROFILE_MAX_SAMPLES,
  ANDROID_UPDATE_PROFILE_MAX_STALLS,
  ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
  type AndroidUpdateProfilePhase,
  type AndroidUpdateProfileStatus,
  AndroidUpdateSideProfile,
  isValidAndroidUpdateTransferId,
  sanitizeAndroidUpdateTransferId,
  T3_QUIC_PROXY_HEADER,
  T3_QUIC_SERVER_PROFILE_HEADER,
  T3_QUIC_SERVER_PROFILE_TOKEN_HEADER,
  T3_UPDATE_TRANSFER_ID_HEADER,
  type TransferProtocolEvent,
  type TransferStallEvent,
  type TransferTimelineSample,
} from "@t3tools/contracts/androidUpdateProfile";
import { AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import { semanticBulkHeaders, T3_QUIC_BULK_ACTIVE_HEADER } from "@t3tools/contracts/quicTransport";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import * as ByteSize from "effect/ByteSize";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import { downloadContentDisposition } from "../http.ts";
import { matchesIfNoneMatch } from "../httpConditional.ts";
import * as QuicBridgeServer from "../quic/QuicBridgeServer.ts";
import * as AndroidUpdateProfileStore from "./AndroidUpdateProfileStore.ts";

const ANDROID_UPDATE_MANIFEST_PATH = "/api/mobile/android/update";
const ANDROID_UPDATE_APK_PATH = "/api/mobile/android/apk";
const ANDROID_UPDATE_APK_SHORTCUT_PATH = "/android.apk";
const ANDROID_UPDATE_PROFILE_CLIENT_PATH = "/api/mobile/android/update-profile";
const ANDROID_UPDATE_PROFILE_SERVER_PATH = "/api/mobile/android/update-profile/server";
const ANDROID_UPDATE_PROFILES_LIST_PATH = "/api/mobile/android/update-profiles";
const ANDROID_UPDATE_PROFILE_DETAIL_PATH = "/api/mobile/android/update-profiles/:transferId";

const ANDROID_APK_PATH_ENV = "T3CODE_ANDROID_APK_PATH";
const ANDROID_APK_MIME_TYPE = "application/vnd.android.package-archive";
const DEFAULT_APK_FILENAME = "latest.apk";
const DEFAULT_PACKAGE_NAME = "com.t3tools.t3code";

const SAMPLE_INTERVAL_MS = 250;
const STALL_THRESHOLD_MS = 250;
const STREAM_CHUNK_BYTES = 65_536;

const ApkSidecarManifest = Schema.Struct({
  packageName: Schema.optional(Schema.String),
  versionCode: Schema.optional(Schema.Number),
  versionName: Schema.optional(Schema.String),
  sha256: Schema.optional(Schema.String),
  sizeBytes: Schema.optional(Schema.Number),
  builtAt: Schema.optional(Schema.String),
  fileName: Schema.optional(Schema.String),
});

const decodeSidecarManifest = Schema.decodeUnknownOption(Schema.fromJsonString(ApkSidecarManifest));
const decodeSideProfileJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(AndroidUpdateSideProfile),
);

interface ResolvedAndroidApkInfo {
  readonly filePath: string;
  readonly packageName: string;
  readonly versionCode: number;
  readonly versionName: string;
  readonly sha256: string;
  readonly sizeBytes: number;
  readonly builtAt: string;
  readonly fileName: string;
  readonly etag: string;
}

interface CachedDigest {
  readonly filePath: string;
  readonly sizeBytes: number;
  readonly mtimeMs: number;
  readonly sha256: string;
}

const digestCache = new Map<string, CachedDigest>();

function readRemoteAddress(source: unknown): string | undefined {
  if (!source || typeof source !== "object") return undefined;
  const candidate = source as {
    readonly remoteAddress?: string | null;
    readonly socket?: { readonly remoteAddress?: string | null };
  };
  const raw = candidate.socket?.remoteAddress ?? candidate.remoteAddress;
  if (typeof raw !== "string") return undefined;
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  return trimmed.startsWith("::ffff:") ? trimmed.slice("::ffff:".length) : trimmed;
}

function hasProxyForwardingHeaders(request: HttpServerRequest.HttpServerRequest): boolean {
  return (
    request.headers["x-forwarded-for"] !== undefined ||
    request.headers["x-forwarded-host"] !== undefined ||
    request.headers["x-forwarded-proto"] !== undefined ||
    request.headers.forwarded !== undefined ||
    request.headers["cf-ray"] !== undefined ||
    request.headers["cf-connecting-ip"] !== undefined ||
    request.headers["x-real-ip"] !== undefined ||
    request.headers[T3_QUIC_PROXY_HEADER] !== undefined ||
    request.headers[T3_QUIC_BULK_ACTIVE_HEADER] !== undefined ||
    request.headers["x-t3-rpc-lane"] !== undefined ||
    request.headers["x-t3-channel-id"] !== undefined
  );
}

function matchesServerProfileToken(provided: string | undefined, expected: string): boolean {
  if (typeof provided !== "string" || provided.length === 0 || expected.length === 0) {
    return false;
  }
  const providedBuf = Buffer.from(provided, "utf8");
  const expectedBuf = Buffer.from(expected, "utf8");
  if (providedBuf.byteLength !== expectedBuf.byteLength) {
    return false;
  }
  return NodeCrypto.timingSafeEqual(providedBuf, expectedBuf);
}

/**
 * True only when the request arrived directly over loopback without reverse-proxy, tunnel, or
 * QUIC-proxy forwarding headers. Used for local `t3-quic-server` profile uploads and local host
 * diagnostic reads.
 */
function isDirectLoopbackRequest(request: HttpServerRequest.HttpServerRequest): boolean {
  if (hasProxyForwardingHeaders(request)) return false;
  const peer = readRemoteAddress(request.source);
  if (peer !== undefined) {
    return isLocalLoopbackHost(peer);
  }
  // Web Request harness (HttpRouter.toWebHandler tests) has no Node socket; read source.url host.
  const sourceUrl =
    request.source && typeof request.source === "object" && "url" in request.source
      ? (request.source as { readonly url?: unknown }).url
      : undefined;
  if (typeof sourceUrl !== "string") return false;
  try {
    return isLocalLoopbackHost(new URL(sourceUrl).hostname);
  } catch {
    return false;
  }
}

function parseByteRange(header: string, size: bigint) {
  const match = /^bytes=(\d*)-(\d*)$/i.exec(header.trim());
  if (!match || (!match[1] && !match[2])) return null;
  const first = match[1] ? BigInt(match[1]) : null;
  const last = match[2] ? BigInt(match[2]) : null;
  if (first !== null && last !== null && last < first) return null;
  if (size === 0n || (first !== null && first >= size) || (first === null && last === 0n)) {
    return { _tag: "Unsatisfiable" as const };
  }
  const start = first ?? (last! >= size ? 0n : size - last!);
  const end = first === null || last === null || last >= size ? size - 1n : last;
  if (!Number.isSafeInteger(Number(start)) || !Number.isSafeInteger(Number(end))) {
    return { _tag: "Unsatisfiable" as const };
  }
  return {
    _tag: "Range" as const,
    offset: start,
    bytesToRead: end - start + 1n,
    contentRange: `bytes ${start}-${end}/${size}`,
  };
}

function compactSamples(samples: Array<TransferTimelineSample>): void {
  if (samples.length <= 2) return;
  const last = samples.pop();
  const next: Array<TransferTimelineSample> = [];
  for (let idx = 0; idx < samples.length; idx += 2) {
    const entry = samples[idx];
    if (entry !== undefined) next.push(entry);
  }
  if (last !== undefined) next.push(last);
  samples.length = 0;
  samples.push(...next);
}

function nsToMs(ns: bigint): number {
  return Number(ns / 1_000_000n);
}

function createProfiledApkStream(input: {
  readonly fs: FileSystem.FileSystem;
  readonly filePath: string;
  readonly offset: bigint;
  readonly bytesToRead: bigint;
  readonly transferId: string;
  readonly requestPath: string;
  readonly rangeHeader: string | undefined;
  readonly viaQuicBulk: boolean;
  readonly info: ResolvedAndroidApkInfo;
  readonly profileStore: AndroidUpdateProfileStore.AndroidUpdateProfileStore["Service"];
}) {
  return Stream.unwrap(
    Effect.gen(function* () {
      const { fs } = input;
      const startedAtMs = yield* Clock.currentTimeMillis;
      const startNs = process.hrtime.bigint();
      const elapsedMs = () => Math.max(0, nsToMs(process.hrtime.bigint() - startNs));
      const expectedBytes = Number(input.bytesToRead);

      let phase: AndroidUpdateProfilePhase = "disk_read";
      let bytesEmitted = 0;
      let fileOpenMs: number | null = null;
      let firstChunkReadMs: number | null = null;
      let firstChunkEmittedMs: number | null = null;
      let streamDoneMs: number | null = null;
      let abortedMs: number | null = null;
      let diskReadWaitMs = 0;
      let downstreamWriteWaitMs = 0;
      let lastEmitNs: bigint | null = null;
      let completed = false;
      let errorMessage: string | null = null;

      let prevSampleMs = 0;
      let prevBytes = 0;
      let peakSampleMbps = 0;
      let sampleStride = 1;
      const samples: Array<TransferTimelineSample> = [];
      const stalls: Array<TransferStallEvent> = [];
      const explicitStalls: Array<TransferStallEvent> = [];
      const events: Array<TransferProtocolEvent> = [];
      let openStall: {
        readonly startMs: number;
        readonly bytesAtStart: number;
        readonly where: AndroidUpdateProfilePhase;
      } | null = null;

      if (input.rangeHeader !== undefined && events.length < ANDROID_UPDATE_PROFILE_MAX_EVENTS) {
        events.push({
          atMs: 0,
          kind: "range_resume",
          detail: input.rangeHeader,
        });
      }

      const takeSample = (isFinal: boolean) => {
        const nowMs = elapsedMs();
        const dtMs = Math.max(0, nowMs - prevSampleMs);
        const deltaBytes = Math.max(0, bytesEmitted - prevBytes);
        const rateMbps = dtMs > 0 ? Math.round(((deltaBytes * 8) / (dtMs * 1_000)) * 100) / 100 : 0;
        if (rateMbps > peakSampleMbps) {
          peakSampleMbps = rateMbps;
        }

        if (deltaBytes === 0 && dtMs > 0 && phase !== "idle") {
          if (openStall === null) {
            openStall = {
              startMs: prevSampleMs,
              bytesAtStart: prevBytes,
              where: phase,
            };
          }
        } else if (openStall !== null) {
          const durationMs = Math.max(0, nowMs - openStall.startMs);
          if (
            durationMs >= STALL_THRESHOLD_MS &&
            stalls.length < ANDROID_UPDATE_PROFILE_MAX_STALLS
          ) {
            stalls.push({
              startMs: openStall.startMs,
              endMs: nowMs,
              durationMs,
              bytesAtStart: openStall.bytesAtStart,
              bytesAtEnd: bytesEmitted,
              where: openStall.where,
              note:
                openStall.where === "downstream_backpressure"
                  ? "waiting for HTTP consumer pull"
                  : "waiting for local file read",
            });
          }
          openStall = null;
        }

        if (isFinal && openStall !== null) {
          const durationMs = Math.max(0, nowMs - openStall.startMs);
          if (
            durationMs >= STALL_THRESHOLD_MS &&
            stalls.length < ANDROID_UPDATE_PROFILE_MAX_STALLS
          ) {
            stalls.push({
              startMs: openStall.startMs,
              endMs: nowMs,
              durationMs,
              bytesAtStart: openStall.bytesAtStart,
              bytesAtEnd: bytesEmitted,
              where: openStall.where,
              note:
                openStall.where === "downstream_backpressure"
                  ? "stream ended while waiting for HTTP consumer pull"
                  : "stream ended during file read",
            });
          }
          openStall = null;
        }

        if (samples.length >= ANDROID_UPDATE_PROFILE_MAX_SAMPLES) {
          compactSamples(samples);
          sampleStride *= 2;
        }
        samples.push({
          tMs: nowMs,
          bytes: bytesEmitted,
          deltaBytes,
          rateMbps,
          phase,
          waitsMs: {
            ...(diskReadWaitMs > 0 ? { diskReadMs: Math.round(diskReadWaitMs) } : {}),
            ...(downstreamWriteWaitMs > 0
              ? { downstreamWriteWaitMs: Math.round(downstreamWriteWaitMs) }
              : {}),
          },
        });
        prevSampleMs = nowMs;
        prevBytes = bytesEmitted;
      };

      takeSample(false);

      const samplerFiber = yield* Effect.sync(() => takeSample(false)).pipe(
        Effect.repeat(Schedule.spaced(`${SAMPLE_INTERVAL_MS} millis`)),
        Effect.forkScoped,
      );

      yield* Effect.addFinalizer((exit) =>
        Effect.gen(function* () {
          yield* Fiber.interrupt(samplerFiber).pipe(Effect.ignore);
          const durationMs = elapsedMs();
          let status: AndroidUpdateProfileStatus;
          if (completed) {
            status = "completed";
            phase = "finishing";
          } else if (Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause)) {
            status = "failed";
            errorMessage = errorMessage ?? Cause.pretty(exit.cause).slice(0, 500);
          } else {
            status = "aborted";
            abortedMs = durationMs;
          }

          takeSample(true);

          for (const exp of explicitStalls) {
            const overlaps = stalls.some(
              (existing) => existing.startMs <= exp.endMs && exp.startMs <= existing.endMs,
            );
            if (!overlaps && stalls.length < ANDROID_UPDATE_PROFILE_MAX_STALLS) {
              stalls.push(exp);
            }
          }
          stalls.sort((a, b) => a.startMs - b.startMs);

          let stallCount250ms = 0;
          let stallCount1000ms = 0;
          let maxStallMs = 0;
          let totalStalledMs = 0;
          for (const stall of stalls) {
            if (stall.durationMs >= 250) stallCount250ms += 1;
            if (stall.durationMs >= 1000) stallCount1000ms += 1;
            if (stall.durationMs > maxStallMs) maxStallMs = stall.durationMs;
            totalStalledMs += stall.durationMs;
          }

          const avgGoodputMbps =
            durationMs > 0
              ? Math.round(((bytesEmitted * 8) / (durationMs * 1_000)) * 100) / 100
              : 0;

          const profile: AndroidUpdateSideProfile = {
            schemaVersion: ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
            transferId: input.transferId,
            role: "server_http",
            startedAtMs,
            finishedAtMs: yield* Clock.currentTimeMillis,
            durationMs,
            status,
            error: errorMessage,
            transport: input.viaQuicBulk ? "quic-bulk" : "https",
            path: input.requestPath,
            expectedBytes,
            transferredBytes: bytesEmitted,
            ...(input.rangeHeader !== undefined ? { rangeHeader: input.rangeHeader } : {}),
            offsetBytes: Number(input.offset),
            avgGoodputMbps,
            peakSampleMbps,
            timeToFirstByteMs: firstChunkEmittedMs,
            stallCount250ms,
            stallCount1000ms,
            maxStallMs,
            totalStalledMs,
            sampleIntervalMs: SAMPLE_INTERVAL_MS,
            sampleStride,
            milestones: {
              requestReceivedMs: 0,
              fileOpenMs,
              firstChunkReadMs,
              firstChunkEmittedMs,
              streamDoneMs,
              abortedMs,
            },
            waitsMs: {
              ...(diskReadWaitMs > 0 ? { diskReadMs: Math.round(diskReadWaitMs) } : {}),
              ...(downstreamWriteWaitMs > 0
                ? { downstreamWriteWaitMs: Math.round(downstreamWriteWaitMs) }
                : {}),
            },
            samples,
            stalls,
            events,
          };

          yield* input.profileStore
            .recordSideProfile(profile, {
              versionCode: input.info.versionCode,
              versionName: input.info.versionName,
              sha256: input.info.sha256,
            })
            .pipe(Effect.ignore);
        }),
      );

      const file = yield* fs.open(input.filePath, { flag: "r" });
      if (input.offset > 0n) {
        yield* file.seek(input.offset, "start");
      }
      fileOpenMs = elapsedMs();

      return Stream.unfold(
        0n,
        // Per-chunk file streaming loop is covered by the request span.
        Effect.fnUntraced(function* (readSoFar: bigint) {
          if (lastEmitNs !== null) {
            const gapMs = Number(process.hrtime.bigint() - lastEmitNs) / 1_000_000;
            downstreamWriteWaitMs += gapMs;
            if (
              gapMs >= STALL_THRESHOLD_MS &&
              explicitStalls.length < ANDROID_UPDATE_PROFILE_MAX_STALLS
            ) {
              const endMs = elapsedMs();
              explicitStalls.push({
                startMs: Math.max(0, endMs - Math.round(gapMs)),
                endMs,
                durationMs: Math.round(gapMs),
                bytesAtStart: bytesEmitted,
                bytesAtEnd: bytesEmitted,
                where: "downstream_backpressure",
                note: "HTTP response stream pull delayed by downstream consumer",
              });
            }
          }
          if (readSoFar >= input.bytesToRead) {
            completed = true;
            streamDoneMs = elapsedMs();
            phase = "finishing";
            return;
          }
          phase = "disk_read";
          const remaining = input.bytesToRead - readSoFar;
          const toRead = Number(
            remaining < BigInt(STREAM_CHUNK_BYTES) ? remaining : BigInt(STREAM_CHUNK_BYTES),
          );
          const readStartNs = process.hrtime.bigint();
          const readStartMs = elapsedMs();
          const chunkOption = yield* file.readAlloc(toRead).pipe(
            Effect.tapError((cause) =>
              Effect.sync(() => {
                errorMessage = String(cause);
              }),
            ),
          );
          const readMs = Number(process.hrtime.bigint() - readStartNs) / 1_000_000;
          diskReadWaitMs += readMs;
          if (Option.isNone(chunkOption)) {
            completed = true;
            streamDoneMs = elapsedMs();
            phase = "finishing";
            return;
          }
          const chunk = chunkOption.value;
          const nowMs = elapsedMs();
          if (firstChunkReadMs === null) {
            firstChunkReadMs = nowMs;
          }
          if (
            readMs >= STALL_THRESHOLD_MS &&
            explicitStalls.length < ANDROID_UPDATE_PROFILE_MAX_STALLS
          ) {
            explicitStalls.push({
              startMs: readStartMs,
              endMs: nowMs,
              durationMs: Math.round(readMs),
              bytesAtStart: bytesEmitted,
              bytesAtEnd: bytesEmitted + chunk.byteLength,
              where: "disk_read",
              note: "slow local APK file read",
            });
          }
          bytesEmitted += chunk.byteLength;
          if (firstChunkEmittedMs === null) {
            firstChunkEmittedMs = nowMs;
          }
          phase = "downstream_backpressure";
          lastEmitNs = process.hrtime.bigint();
          return [chunk, readSoFar + BigInt(chunk.byteLength)] as const;
        }),
      );
    }),
  );
}

const computeFileSha256 = Effect.fn("AndroidApkUpdate.computeFileSha256")(function* (
  filePath: string,
  sizeBytes: number,
  mtimeMs: number,
) {
  const cached = digestCache.get(filePath);
  if (cached !== undefined && cached.sizeBytes === sizeBytes && cached.mtimeMs === mtimeMs) {
    return cached.sha256;
  }
  const fs = yield* FileSystem.FileSystem;
  const hasher = NodeCrypto.createHash("sha256");
  yield* Stream.runForEach(fs.stream(filePath, { chunkSize: 256 * 1024 }), (chunk) =>
    Effect.sync(() => {
      hasher.update(chunk);
    }),
  );
  const sha256 = hasher.digest("hex");
  digestCache.set(filePath, { filePath, sizeBytes, mtimeMs, sha256 });
  return sha256;
});

const resolveConfiguredApkPath = Effect.fn("AndroidApkUpdate.resolveConfiguredApkPath")(
  function* () {
    const config = yield* ServerConfig.ServerConfig;
    const path = yield* Path.Path;
    const fs = yield* FileSystem.FileSystem;
    const env = yield* HostProcess.Environment;
    const configured = env[ANDROID_APK_PATH_ENV]?.trim();
    const candidate =
      configured && configured.length > 0
        ? path.resolve(configured)
        : path.join(config.stateDir, "android", DEFAULT_APK_FILENAME);

    const stat = yield* fs.stat(candidate).pipe(Effect.orElseSucceed(() => null));
    if (stat === null) return null;
    if (stat.type === "Directory") {
      const nested = path.join(candidate, DEFAULT_APK_FILENAME);
      const nestedStat = yield* fs.stat(nested).pipe(Effect.orElseSucceed(() => null));
      return nestedStat?.type === "File" ? { filePath: nested, stat: nestedStat } : null;
    }
    return stat.type === "File" ? { filePath: candidate, stat } : null;
  },
);

const resolveAndroidApkInfo = Effect.fn("AndroidApkUpdate.resolveAndroidApkInfo")(function* () {
  const resolved = yield* resolveConfiguredApkPath();
  if (resolved === null) return null;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { filePath, stat } = resolved;
  const sizeBytes = Number(stat.size);
  const mtime = Option.getOrUndefined(stat.mtime);
  const mtimeMs = mtime?.getTime() ?? 0;

  const sidecarPath = filePath.endsWith(".apk")
    ? `${filePath.slice(0, -4)}.json`
    : `${filePath}.json`;
  const sidecarRaw = yield* fs.readFileString(sidecarPath).pipe(Effect.orElseSucceed(() => null));
  const sidecar =
    sidecarRaw !== null ? Option.getOrUndefined(decodeSidecarManifest(sidecarRaw)) : undefined;

  const sha256 = yield* computeFileSha256(filePath, sizeBytes, mtimeMs).pipe(
    Effect.orElseSucceed(() => null),
  );
  if (sha256 === null) return null;

  const versionCode =
    sidecar?.versionCode !== undefined &&
    Number.isInteger(sidecar.versionCode) &&
    sidecar.versionCode > 0
      ? sidecar.versionCode
      : Math.max(1, Math.floor(mtimeMs / 60_000));
  const versionName =
    sidecar?.versionName?.trim() && sidecar.versionName.trim().length > 0
      ? sidecar.versionName.trim()
      : `0.0.0.${versionCode}`;
  const packageName =
    sidecar?.packageName?.trim() && sidecar.packageName.trim().length > 0
      ? sidecar.packageName.trim()
      : DEFAULT_PACKAGE_NAME;
  const fileName =
    sidecar?.fileName?.trim() && sidecar.fileName.trim().length > 0
      ? sidecar.fileName.trim()
      : path.basename(filePath);
  const builtAt =
    sidecar?.builtAt?.trim() && sidecar.builtAt.trim().length > 0
      ? sidecar.builtAt.trim()
      : (mtime?.toISOString() ?? "1970-01-01T00:00:00.000Z");

  return {
    filePath,
    packageName,
    versionCode,
    versionName,
    sha256,
    sizeBytes,
    builtAt,
    fileName,
    etag: `"apk-${sha256.slice(0, 32)}"`,
  } satisfies ResolvedAndroidApkInfo;
});

const readBoundedProfileBody = Effect.fn("AndroidApkUpdate.readBoundedProfileBody")(function* (
  request: HttpServerRequest.HttpServerRequest,
) {
  const contentLengthRaw = request.headers["content-length"];
  if (contentLengthRaw !== undefined) {
    const parsedLength = Number(contentLengthRaw);
    if (
      !Number.isFinite(parsedLength) ||
      parsedLength < 0 ||
      parsedLength > ANDROID_UPDATE_PROFILE_MAX_BODY_BYTES
    ) {
      return { _tag: "TooLarge" as const };
    }
  }
  const bytesResult = yield* request.arrayBuffer.pipe(
    Effect.provideService(
      HttpIncomingMessage.MaxBodySize,
      ByteSize.bytes(ANDROID_UPDATE_PROFILE_MAX_BODY_BYTES),
    ),
    Effect.result,
  );
  if (bytesResult._tag === "Failure") {
    const { reason } = bytesResult.failure;
    if (reason._tag === "RequestParseError" && reason.reason === "BodyTooLarge") {
      return { _tag: "TooLarge" as const };
    }
    return { _tag: "ReadError" as const };
  }
  if (bytesResult.success.byteLength > ANDROID_UPDATE_PROFILE_MAX_BODY_BYTES) {
    return { _tag: "TooLarge" as const };
  }
  return {
    _tag: "Body" as const,
    text: new TextDecoder().decode(bytesResult.success),
  };
});

const authorizeProfileRead = Effect.fn("AndroidApkUpdate.authorizeProfileRead")(function* (
  request: HttpServerRequest.HttpServerRequest,
) {
  const maybeAuth = yield* Effect.serviceOption(EnvironmentAuth.EnvironmentAuth);
  if (Option.isSome(maybeAuth)) {
    const session = yield* maybeAuth.value.authenticateHttpRequest(request).pipe(Effect.result);
    if (session._tag === "Failure") {
      return HttpServerResponse.text("Unauthorized", {
        status: 401,
        headers: { "Cache-Control": "no-store" },
      });
    }
    if (!session.success.scopes.includes(AuthOrchestrationReadScope)) {
      return HttpServerResponse.text("Forbidden", {
        status: 403,
        headers: { "Cache-Control": "no-store" },
      });
    }
    return null;
  }
  if (isDirectLoopbackRequest(request)) {
    return null;
  }
  return HttpServerResponse.text("Unauthorized", {
    status: 401,
    headers: { "Cache-Control": "no-store" },
  });
});

const handleUpdateManifest = Effect.fn("AndroidApkUpdate.handleUpdateManifest")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const info = yield* resolveAndroidApkInfo();
  if (info === null) {
    return HttpServerResponse.text("No Android APK update is published on this server.", {
      status: 404,
      headers: { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" },
    });
  }
  const headers = {
    "Cache-Control": "no-cache",
    ETag: info.etag,
    "X-Content-Type-Options": "nosniff",
  };
  if (matchesIfNoneMatch(request.headers["if-none-match"], info.etag)) {
    return HttpServerResponse.empty({ status: 304, headers });
  }
  const payload = {
    available: true,
    packageName: info.packageName,
    versionCode: info.versionCode,
    versionName: info.versionName,
    sha256: info.sha256,
    sizeBytes: info.sizeBytes,
    builtAt: info.builtAt,
    fileName: info.fileName,
    downloadPath: ANDROID_UPDATE_APK_PATH,
    quinnBulk: true,
  };
  if (request.method === "HEAD") {
    return HttpServerResponse.empty({
      status: 200,
      headers: { ...headers, "Content-Type": "application/json; charset=utf-8" },
    });
  }
  return yield* HttpServerResponse.json(payload, { status: 200, headers }).pipe(
    Effect.orElseSucceed(() => HttpServerResponse.text("Internal Server Error", { status: 500 })),
  );
});

const handleApkDownload = Effect.fn("AndroidApkUpdate.handleApkDownload")(function* (
  profileStore: AndroidUpdateProfileStore.AndroidUpdateProfileStore["Service"],
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const fs = yield* FileSystem.FileSystem;
  const info = yield* resolveAndroidApkInfo();
  if (info === null) {
    return HttpServerResponse.text("No Android APK is published on this server.", {
      status: 404,
      headers: { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" },
    });
  }
  const transferId =
    sanitizeAndroidUpdateTransferId(request.headers[T3_UPDATE_TRANSFER_ID_HEADER]) ??
    `http-${NodeCrypto.randomUUID()}`;
  const requestPath = request.url.split("?", 1)[0] || ANDROID_UPDATE_APK_PATH;
  const viaQuicBulk = request.headers[T3_QUIC_BULK_ACTIVE_HEADER] === "1";

  const baseHeaders: Record<string, string> = {
    "Accept-Ranges": "bytes",
    "Cache-Control": "no-cache",
    "Content-Disposition": downloadContentDisposition(info.fileName),
    ETag: info.etag,
    "X-Content-Sha256": info.sha256,
    "X-Content-Type-Options": "nosniff",
    "X-T3-Update-Transfer-Id": transferId,
    ...semanticBulkHeaders({
      transportClass: "bulk-file",
      priority: "2",
      compression: "raw",
    }),
  };
  if (matchesIfNoneMatch(request.headers["if-none-match"], info.etag)) {
    return HttpServerResponse.empty({ status: 304, headers: baseHeaders });
  }
  const totalSize = BigInt(info.sizeBytes);
  const rangeHeader = request.method === "GET" ? request.headers.range : undefined;
  if (rangeHeader) {
    const parsedRange = parseByteRange(rangeHeader, totalSize);
    if (parsedRange?._tag === "Unsatisfiable") {
      return HttpServerResponse.empty({
        status: 416,
        headers: { ...baseHeaders, "Content-Range": `bytes */${totalSize}` },
      });
    }
    if (parsedRange?._tag === "Range") {
      return HttpServerResponse.stream(
        createProfiledApkStream({
          fs,
          filePath: info.filePath,
          offset: parsedRange.offset,
          bytesToRead: parsedRange.bytesToRead,
          transferId,
          requestPath,
          rangeHeader,
          viaQuicBulk,
          info,
          profileStore,
        }),
        {
          status: 206,
          headers: { ...baseHeaders, "Content-Range": parsedRange.contentRange },
          contentType: ANDROID_APK_MIME_TYPE,
          contentLength: Number(parsedRange.bytesToRead),
        },
      );
    }
  }
  if (request.method === "HEAD") {
    return HttpServerResponse.stream(Stream.empty, {
      status: 200,
      headers: baseHeaders,
      contentType: ANDROID_APK_MIME_TYPE,
      contentLength: info.sizeBytes,
    });
  }
  return HttpServerResponse.stream(
    createProfiledApkStream({
      fs,
      filePath: info.filePath,
      offset: 0n,
      bytesToRead: totalSize,
      transferId,
      requestPath,
      rangeHeader: undefined,
      viaQuicBulk,
      info,
      profileStore,
    }),
    {
      status: 200,
      headers: baseHeaders,
      contentType: ANDROID_APK_MIME_TYPE,
      contentLength: info.sizeBytes,
    },
  );
});

const handleClientProfileUpload = Effect.fn("AndroidApkUpdate.handleClientProfileUpload")(
  function* (profileStore: AndroidUpdateProfileStore.AndroidUpdateProfileStore["Service"]) {
    const request = yield* HttpServerRequest.HttpServerRequest;

    const rateLimit = yield* profileStore.checkClientUploadRateLimit().pipe(Effect.result);
    if (rateLimit._tag === "Failure") {
      return HttpServerResponse.text(rateLimit.failure.message, {
        status: 429,
        headers: { "Cache-Control": "no-store" },
      });
    }

    const body = yield* readBoundedProfileBody(request);
    if (body._tag === "TooLarge") {
      return HttpServerResponse.text("Profile payload exceeds 2 MiB limit.", {
        status: 413,
        headers: { "Cache-Control": "no-store" },
      });
    }
    if (body._tag === "ReadError") {
      return HttpServerResponse.text("Failed to read profile request body.", {
        status: 400,
        headers: { "Cache-Control": "no-store" },
      });
    }

    const decoded = yield* decodeSideProfileJson(body.text).pipe(Effect.result);
    if (decoded._tag === "Failure" || decoded.success.role !== "client") {
      return HttpServerResponse.text("Invalid client update profile payload.", {
        status: 400,
        headers: { "Cache-Control": "no-store" },
      });
    }

    const stored = yield* profileStore.recordSideProfile(decoded.success).pipe(Effect.result);
    if (stored._tag === "Failure") {
      const status = stored.failure._tag === "AndroidUpdateProfileInvalidIdError" ? 400 : 500;
      return HttpServerResponse.text(stored.failure.message, {
        status,
        headers: { "Cache-Control": "no-store" },
      });
    }

    return yield* HttpServerResponse.json(
      { ok: true, transferId: stored.success.transferId },
      {
        status: 200,
        headers: { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" },
      },
    ).pipe(
      Effect.orElseSucceed(() => HttpServerResponse.text("Internal Server Error", { status: 500 })),
    );
  },
);

const handleServerQuicProfileUpload = Effect.fn("AndroidApkUpdate.handleServerQuicProfileUpload")(
  function* (profileStore: AndroidUpdateProfileStore.AndroidUpdateProfileStore["Service"]) {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const maybeQuicBridge = yield* Effect.serviceOption(QuicBridgeServer.QuicBridgeServer);
    const env = yield* HostProcess.Environment;
    const expectedToken = Option.isSome(maybeQuicBridge)
      ? maybeQuicBridge.value.serverProfileToken
      : env[QuicBridgeServer.QUIC_SERVER_PROFILE_TOKEN_ENV]?.trim();
    if (
      !expectedToken ||
      !isDirectLoopbackRequest(request) ||
      request.headers[T3_QUIC_SERVER_PROFILE_HEADER] !== "1" ||
      !matchesServerProfileToken(
        request.headers[T3_QUIC_SERVER_PROFILE_TOKEN_HEADER],
        expectedToken,
      )
    ) {
      return HttpServerResponse.text("Forbidden", {
        status: 403,
        headers: { "Cache-Control": "no-store" },
      });
    }

    const body = yield* readBoundedProfileBody(request);
    if (body._tag === "TooLarge") {
      return HttpServerResponse.text("Profile payload exceeds 2 MiB limit.", {
        status: 413,
        headers: { "Cache-Control": "no-store" },
      });
    }
    if (body._tag === "ReadError") {
      return HttpServerResponse.text("Failed to read profile request body.", {
        status: 400,
        headers: { "Cache-Control": "no-store" },
      });
    }

    const decoded = yield* decodeSideProfileJson(body.text).pipe(Effect.result);
    if (decoded._tag === "Failure" || decoded.success.role !== "server_quic") {
      return HttpServerResponse.text("Invalid server QUIC update profile payload.", {
        status: 400,
        headers: { "Cache-Control": "no-store" },
      });
    }

    const stored = yield* profileStore.recordSideProfile(decoded.success).pipe(Effect.result);
    if (stored._tag === "Failure") {
      const status = stored.failure._tag === "AndroidUpdateProfileInvalidIdError" ? 400 : 500;
      return HttpServerResponse.text(stored.failure.message, {
        status,
        headers: { "Cache-Control": "no-store" },
      });
    }

    return yield* HttpServerResponse.json(
      { ok: true, transferId: stored.success.transferId },
      {
        status: 200,
        headers: { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" },
      },
    ).pipe(
      Effect.orElseSucceed(() => HttpServerResponse.text("Internal Server Error", { status: 500 })),
    );
  },
);

const handleListProfiles = Effect.fn("AndroidApkUpdate.handleListProfiles")(function* (
  profileStore: AndroidUpdateProfileStore.AndroidUpdateProfileStore["Service"],
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const authDenied = yield* authorizeProfileRead(request);
  if (authDenied !== null) return authDenied;

  const summaries = yield* profileStore.listSummaries().pipe(Effect.result);
  if (summaries._tag === "Failure") {
    return HttpServerResponse.text("Failed to list Android update profiles.", {
      status: 500,
      headers: { "Cache-Control": "no-store" },
    });
  }

  return yield* HttpServerResponse.json(
    { profiles: summaries.success },
    {
      status: 200,
      headers: { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" },
    },
  ).pipe(
    Effect.orElseSucceed(() => HttpServerResponse.text("Internal Server Error", { status: 500 })),
  );
});

const handleGetProfileDetail = Effect.fn("AndroidApkUpdate.handleGetProfileDetail")(function* (
  profileStore: AndroidUpdateProfileStore.AndroidUpdateProfileStore["Service"],
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const authDenied = yield* authorizeProfileRead(request);
  if (authDenied !== null) return authDenied;

  const params = yield* HttpRouter.params;
  const rawId = params.transferId;
  const transferId = typeof rawId === "string" ? decodeURIComponent(rawId).trim() : "";
  if (!isValidAndroidUpdateTransferId(transferId)) {
    return HttpServerResponse.text("Invalid transferId.", {
      status: 400,
      headers: { "Cache-Control": "no-store" },
    });
  }

  const result = yield* profileStore.getProfile(transferId).pipe(Effect.result);
  if (result._tag === "Failure") {
    const status = result.failure._tag === "AndroidUpdateProfileInvalidIdError" ? 400 : 500;
    return HttpServerResponse.text(result.failure.message, {
      status,
      headers: { "Cache-Control": "no-store" },
    });
  }
  if (result.success === null) {
    return HttpServerResponse.text("Android update profile not found.", {
      status: 404,
      headers: { "Cache-Control": "no-store" },
    });
  }

  return yield* HttpServerResponse.json(result.success, {
    status: 200,
    headers: { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" },
  }).pipe(
    Effect.orElseSucceed(() => HttpServerResponse.text("Internal Server Error", { status: 500 })),
  );
});

const routesLayer = Layer.unwrap(
  Effect.gen(function* () {
    const profileStore = yield* AndroidUpdateProfileStore.AndroidUpdateProfileStore;
    return Layer.mergeAll(
      HttpRouter.add("GET", ANDROID_UPDATE_MANIFEST_PATH, handleUpdateManifest()),
      HttpRouter.add("GET", ANDROID_UPDATE_APK_PATH, handleApkDownload(profileStore)),
      HttpRouter.add("GET", ANDROID_UPDATE_APK_SHORTCUT_PATH, handleApkDownload(profileStore)),
      HttpRouter.add(
        "POST",
        ANDROID_UPDATE_PROFILE_CLIENT_PATH,
        handleClientProfileUpload(profileStore),
      ),
      HttpRouter.add(
        "POST",
        ANDROID_UPDATE_PROFILE_SERVER_PATH,
        handleServerQuicProfileUpload(profileStore),
      ),
      HttpRouter.add("GET", ANDROID_UPDATE_PROFILES_LIST_PATH, handleListProfiles(profileStore)),
      HttpRouter.add(
        "GET",
        ANDROID_UPDATE_PROFILE_DETAIL_PATH,
        handleGetProfileDetail(profileStore),
      ),
    );
  }),
);

export const layer = routesLayer.pipe(Layer.provide(AndroidUpdateProfileStore.layer));
