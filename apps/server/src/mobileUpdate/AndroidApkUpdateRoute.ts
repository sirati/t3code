// oxlint-disable effecttsgo/node-builtin-import -- Streaming SHA-256 hashing of large APK files uses node:crypto directly.
import * as NodeCrypto from "node:crypto";

import { semanticBulkHeaders } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";

import * as ServerConfig from "../config.ts";
import { downloadContentDisposition } from "../http.ts";
import { matchesIfNoneMatch } from "../httpConditional.ts";

const ANDROID_UPDATE_MANIFEST_PATH = "/api/mobile/android/update";
const ANDROID_UPDATE_APK_PATH = "/api/mobile/android/apk";
const ANDROID_UPDATE_APK_SHORTCUT_PATH = "/android.apk";

const ANDROID_APK_PATH_ENV = "T3CODE_ANDROID_APK_PATH";
const ANDROID_APK_MIME_TYPE = "application/vnd.android.package-archive";
const DEFAULT_APK_FILENAME = "latest.apk";
const DEFAULT_PACKAGE_NAME = "com.t3tools.t3code";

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

const handleApkDownload = Effect.fn("AndroidApkUpdate.handleApkDownload")(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const fs = yield* FileSystem.FileSystem;
  const info = yield* resolveAndroidApkInfo();
  if (info === null) {
    return HttpServerResponse.text("No Android APK is published on this server.", {
      status: 404,
      headers: { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" },
    });
  }
  const baseHeaders: Record<string, string> = {
    "Accept-Ranges": "bytes",
    "Cache-Control": "no-cache",
    "Content-Disposition": downloadContentDisposition(info.fileName),
    ETag: info.etag,
    "X-Content-Sha256": info.sha256,
    "X-Content-Type-Options": "nosniff",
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
        fs.stream(info.filePath, {
          offset: parsedRange.offset,
          bytesToRead: parsedRange.bytesToRead,
          chunkSize: 65_536,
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
  return HttpServerResponse.stream(fs.stream(info.filePath, { chunkSize: 65_536 }), {
    status: 200,
    headers: baseHeaders,
    contentType: ANDROID_APK_MIME_TYPE,
    contentLength: info.sizeBytes,
  });
});

export const layer = Layer.mergeAll(
  HttpRouter.add("GET", ANDROID_UPDATE_MANIFEST_PATH, handleUpdateManifest()),
  HttpRouter.add("GET", ANDROID_UPDATE_APK_PATH, handleApkDownload()),
  HttpRouter.add("GET", ANDROID_UPDATE_APK_SHORTCUT_PATH, handleApkDownload()),
);
