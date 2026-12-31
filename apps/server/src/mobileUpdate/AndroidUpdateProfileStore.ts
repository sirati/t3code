import {
  ANDROID_UPDATE_PROFILE_MAX_EVENTS,
  ANDROID_UPDATE_PROFILE_MAX_SAMPLES,
  ANDROID_UPDATE_PROFILE_MAX_STALLS,
  ANDROID_UPDATE_PROFILE_RETENTION_LIMIT,
  ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
  AndroidUpdateCorrelatedProfile,
  type AndroidUpdateCorrelatedSummary,
  type AndroidUpdateProfileRole,
  type AndroidUpdateSideProfile,
  isValidAndroidUpdateTransferId,
} from "@t3tools/contracts/androidUpdateProfile";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../config.ts";

const PROFILES_SUBDIR = "profiles";
const MAX_ERROR_LENGTH = 1_000;
const MAX_NOTE_LENGTH = 500;
const MAX_ATTEMPTS = 6;
const CLIENT_UPLOAD_WINDOW_MS = 60_000;
const CLIENT_UPLOAD_MAX_PER_WINDOW = 60;

export class AndroidUpdateProfileInvalidIdError extends Schema.TaggedError<AndroidUpdateProfileInvalidIdError>()(
  "AndroidUpdateProfileInvalidIdError",
  {
    transferIdLength: Schema.Number,
  },
) {
  override get message(): string {
    return "Invalid Android update transferId.";
  }
}

export class AndroidUpdateProfileRateLimitedError extends Schema.TaggedError<AndroidUpdateProfileRateLimitedError>()(
  "AndroidUpdateProfileRateLimitedError",
  {
    limit: Schema.Number,
    windowMs: Schema.Number,
  },
) {
  override get message(): string {
    return "Too many Android update profile uploads; try again shortly.";
  }
}

export class AndroidUpdateProfileStorageError extends Schema.TaggedError<AndroidUpdateProfileStorageError>()(
  "AndroidUpdateProfileStorageError",
  {
    operation: Schema.Literals(["mkdir", "read", "write", "list", "prune"]),
    path: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Android update profile store failed during '${this.operation}'.`;
  }
}

export interface AndroidUpdateApkMetadataHint {
  readonly versionCode?: number;
  readonly versionName?: string;
  readonly sha256?: string;
}

const decodeCorrelatedProfile = Schema.decodeUnknownOption(
  Schema.fromJsonString(AndroidUpdateCorrelatedProfile),
);
const encodeCorrelatedProfile = Schema.encodeEffect(
  Schema.fromJsonString(AndroidUpdateCorrelatedProfile, { space: 2 }),
);

function clampString(value: string | null | undefined, maxLen: number): string | null {
  if (typeof value !== "string") return null;
  return value.length <= maxLen ? value : value.slice(0, maxLen);
}

function sanitizeSideProfileBase<T extends Omit<AndroidUpdateSideProfile, "attempts">>(
  profile: T,
): T {
  const samples =
    profile.samples.length <= ANDROID_UPDATE_PROFILE_MAX_SAMPLES
      ? profile.samples
      : profile.samples.slice(0, ANDROID_UPDATE_PROFILE_MAX_SAMPLES);
  const stalls = profile.stalls.slice(0, ANDROID_UPDATE_PROFILE_MAX_STALLS).map((stall) => ({
    ...stall,
    where: stall.where.slice(0, 64),
    ...(stall.note !== undefined ? { note: clampString(stall.note, MAX_NOTE_LENGTH) } : {}),
  }));
  const events = profile.events.slice(0, ANDROID_UPDATE_PROFILE_MAX_EVENTS).map((event) => ({
    ...event,
    kind: event.kind.slice(0, 64),
    ...(event.detail !== undefined ? { detail: clampString(event.detail, MAX_NOTE_LENGTH) } : {}),
  }));
  return {
    ...profile,
    path: profile.path.slice(0, 256),
    error: clampString(profile.error, MAX_ERROR_LENGTH),
    samples,
    stalls,
    events,
  };
}

function sanitizeSideProfile(profile: AndroidUpdateSideProfile): AndroidUpdateSideProfile {
  const base = sanitizeSideProfileBase(profile);
  if (profile.attempts === undefined) {
    return base;
  }
  return {
    ...base,
    attempts: profile.attempts
      .slice(0, MAX_ATTEMPTS)
      .map((attempt) => sanitizeSideProfileBase(attempt)),
  };
}

function computeSummary(input: {
  readonly transferId: string;
  readonly updatedAtMs: number;
  readonly client: AndroidUpdateSideProfile | null;
  readonly serverQuic: AndroidUpdateSideProfile | null;
  readonly serverHttp: AndroidUpdateSideProfile | null;
  readonly existingSummary?: AndroidUpdateCorrelatedSummary;
  readonly apkHint?: AndroidUpdateApkMetadataHint;
}): AndroidUpdateCorrelatedSummary {
  const { transferId, updatedAtMs, client, serverQuic, serverHttp, existingSummary, apkHint } =
    input;
  const present: Array<AndroidUpdateSideProfile> = [];
  const sidesPresent: Array<AndroidUpdateProfileRole> = [];
  if (client !== null) {
    present.push(client);
    sidesPresent.push("client");
  }
  if (serverQuic !== null) {
    present.push(serverQuic);
    sidesPresent.push("server_quic");
  }
  if (serverHttp !== null) {
    present.push(serverHttp);
    sidesPresent.push("server_http");
  }

  const startedCandidates = present
    .map((side) => side.startedAtMs)
    .filter((value) => Number.isFinite(value) && value > 0);
  const startedAtMs = startedCandidates.length > 0 ? Math.min(...startedCandidates) : updatedAtMs;

  const primary = client ?? serverQuic ?? serverHttp;
  const expectedBytes =
    client?.expectedBytes ??
    serverHttp?.expectedBytes ??
    serverQuic?.expectedBytes ??
    existingSummary?.expectedBytes ??
    null;
  const transferredBytes =
    client?.transferredBytes ??
    present.reduce((max, side) => Math.max(max, side.transferredBytes), 0);

  const maxStallMs = present.reduce((max, side) => Math.max(max, side.maxStallMs), 0);
  const totalStalledMs = present.reduce((max, side) => Math.max(max, side.totalStalledMs), 0);
  const stallCount250ms = present.reduce((max, side) => Math.max(max, side.stallCount250ms), 0);
  const stallCount1000ms = present.reduce((max, side) => Math.max(max, side.stallCount1000ms), 0);

  const apkVersionCode =
    client?.device?.toVersionCode ??
    apkHint?.versionCode ??
    existingSummary?.apkVersionCode ??
    null;
  const apkVersionName =
    client?.device?.toVersionName ??
    apkHint?.versionName ??
    existingSummary?.apkVersionName ??
    null;
  const apkSha256 =
    client?.device?.targetSha256 ?? apkHint?.sha256 ?? existingSummary?.apkSha256 ?? null;

  return {
    schemaVersion: ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
    transferId,
    startedAtMs,
    updatedAtMs,
    status: primary?.status ?? "completed",
    transport: primary?.transport ?? "https",
    path: primary?.path ?? "/api/mobile/android/apk",
    sidesPresent,
    expectedBytes,
    transferredBytes,
    clientDurationMs: client ? client.durationMs : null,
    serverQuicDurationMs: serverQuic ? serverQuic.durationMs : null,
    serverHttpDurationMs: serverHttp ? serverHttp.durationMs : null,
    clientAvgMbps: client ? client.avgGoodputMbps : null,
    serverQuicAvgMbps: serverQuic ? serverQuic.avgGoodputMbps : null,
    serverHttpAvgMbps: serverHttp ? serverHttp.avgGoodputMbps : null,
    clientMaxStallMs: client ? client.maxStallMs : null,
    serverQuicMaxStallMs: serverQuic ? serverQuic.maxStallMs : null,
    serverHttpMaxStallMs: serverHttp ? serverHttp.maxStallMs : null,
    maxStallMs,
    totalStalledMs,
    stallCount250ms,
    stallCount1000ms,
    apkVersionCode,
    apkVersionName,
    apkSha256,
    error: client?.error ?? serverQuic?.error ?? serverHttp?.error ?? null,
  };
}

export class AndroidUpdateProfileStore extends Context.Service<
  AndroidUpdateProfileStore,
  {
    readonly checkClientUploadRateLimit: () => Effect.Effect<
      void,
      AndroidUpdateProfileRateLimitedError
    >;
    readonly recordSideProfile: (
      profile: AndroidUpdateSideProfile,
      apkHint?: AndroidUpdateApkMetadataHint,
    ) => Effect.Effect<
      AndroidUpdateCorrelatedProfile,
      AndroidUpdateProfileInvalidIdError | AndroidUpdateProfileStorageError
    >;
    readonly listSummaries: () => Effect.Effect<
      ReadonlyArray<AndroidUpdateCorrelatedSummary>,
      AndroidUpdateProfileStorageError
    >;
    readonly getProfile: (
      transferId: string,
    ) => Effect.Effect<
      AndroidUpdateCorrelatedProfile | null,
      AndroidUpdateProfileInvalidIdError | AndroidUpdateProfileStorageError
    >;
  }
>()("t3/mobileUpdate/AndroidUpdateProfileStore") {}

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const writeMutex = yield* Semaphore.make(1);
  const profilesDir = path.join(config.stateDir, "android", PROFILES_SUBDIR);
  const clientUploadTimestamps: Array<number> = [];

  const profileFilePath = (transferId: string) => path.join(profilesDir, `${transferId}.json`);

  const readExistingProfile = Effect.fnUntraced(function* (transferId: string) {
    const targetPath = profileFilePath(transferId);
    const raw = yield* fs.readFileString(targetPath).pipe(
      Effect.catchTags({
        PlatformError: (error) =>
          error.reason._tag === "NotFound"
            ? Effect.succeed(null)
            : Effect.fail(
                new AndroidUpdateProfileStorageError({
                  operation: "read",
                  path: targetPath,
                  cause: error,
                }),
              ),
      }),
    );
    if (raw === null) return null;
    return Option.getOrUndefined(decodeCorrelatedProfile(raw)) ?? null;
  });

  const pruneRetention = Effect.fnUntraced(function* () {
    const entries = yield* fs.readDirectory(profilesDir).pipe(
      Effect.catchTags({
        PlatformError: (error) =>
          error.reason._tag === "NotFound"
            ? Effect.succeed([] as ReadonlyArray<string>)
            : Effect.fail(
                new AndroidUpdateProfileStorageError({
                  operation: "prune",
                  path: profilesDir,
                  cause: error,
                }),
              ),
      }),
    );
    const jsonFiles = entries.filter((name) => name.endsWith(".json") && !name.includes(".tmp"));
    if (jsonFiles.length <= ANDROID_UPDATE_PROFILE_RETENTION_LIMIT) {
      return;
    }

    const withTimes = yield* Effect.forEach(jsonFiles, (name) =>
      Effect.gen(function* () {
        const fullPath = path.join(profilesDir, name);
        const stat = yield* fs.stat(fullPath).pipe(Effect.orElseSucceed(() => null));
        const mtimeMs = stat ? (Option.getOrUndefined(stat.mtime)?.getTime() ?? 0) : 0;
        const parsed = yield* fs.readFileString(fullPath).pipe(
          Effect.map((raw) => Option.getOrUndefined(decodeCorrelatedProfile(raw))),
          Effect.orElseSucceed(() => undefined),
        );
        const sortKey = parsed?.updatedAtMs ?? mtimeMs;
        return { fullPath, sortKey };
      }),
    );

    withTimes.sort((a, b) => b.sortKey - a.sortKey);
    const toRemove = withTimes.slice(ANDROID_UPDATE_PROFILE_RETENTION_LIMIT);
    yield* Effect.forEach(
      toRemove,
      (entry) => fs.remove(entry.fullPath, { force: true }).pipe(Effect.ignore),
      { discard: true },
    );
  });

  const checkClientUploadRateLimit: AndroidUpdateProfileStore["Service"]["checkClientUploadRateLimit"] =
    Effect.fn("AndroidUpdateProfileStore.checkClientUploadRateLimit")(function* () {
      const now = yield* Clock.currentTimeMillis;
      const cutoff = now - CLIENT_UPLOAD_WINDOW_MS;
      while (clientUploadTimestamps.length > 0 && (clientUploadTimestamps[0] ?? 0) < cutoff) {
        clientUploadTimestamps.shift();
      }
      if (clientUploadTimestamps.length >= CLIENT_UPLOAD_MAX_PER_WINDOW) {
        return yield* new AndroidUpdateProfileRateLimitedError({
          limit: CLIENT_UPLOAD_MAX_PER_WINDOW,
          windowMs: CLIENT_UPLOAD_WINDOW_MS,
        });
      }
      clientUploadTimestamps.push(now);
    });

  const recordSideProfile: AndroidUpdateProfileStore["Service"]["recordSideProfile"] = Effect.fn(
    "AndroidUpdateProfileStore.recordSideProfile",
  )(function* (rawProfile, apkHint) {
    const transferId = rawProfile.transferId.trim();
    if (!isValidAndroidUpdateTransferId(transferId)) {
      return yield* new AndroidUpdateProfileInvalidIdError({
        transferIdLength: transferId.length,
      });
    }
    const sanitized = sanitizeSideProfile({ ...rawProfile, transferId });

    return yield* writeMutex.withPermits(1)(
      Effect.gen(function* () {
        yield* fs.makeDirectory(profilesDir, { recursive: true }).pipe(
          Effect.mapError(
            (cause) =>
              new AndroidUpdateProfileStorageError({
                operation: "mkdir",
                path: profilesDir,
                cause,
              }),
          ),
        );

        const existing = yield* readExistingProfile(transferId);
        const now = yield* Clock.currentTimeMillis;
        const client = sanitized.role === "client" ? sanitized : (existing?.client ?? null);
        const serverQuic =
          sanitized.role === "server_quic" ? sanitized : (existing?.serverQuic ?? null);
        const serverHttp =
          sanitized.role === "server_http" ? sanitized : (existing?.serverHttp ?? null);

        const summary = computeSummary({
          transferId,
          updatedAtMs: now,
          client,
          serverQuic,
          serverHttp,
          ...(existing ? { existingSummary: existing.summary } : {}),
          ...(apkHint ? { apkHint } : {}),
        });

        const correlated: AndroidUpdateCorrelatedProfile = {
          schemaVersion: ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
          transferId,
          createdAtMs: existing?.createdAtMs ?? now,
          updatedAtMs: now,
          summary,
          ...(client !== null ? { client } : {}),
          ...(serverQuic !== null ? { serverQuic } : {}),
          ...(serverHttp !== null ? { serverHttp } : {}),
        };

        const targetPath = profileFilePath(transferId);
        const tempPath = path.join(
          profilesDir,
          `.${transferId}.${SecureRandom.uuidV4Unsafe().slice(0, 8)}.tmp`,
        );
        const serializedJson = yield* encodeCorrelatedProfile(correlated).pipe(
          Effect.mapError(
            (cause) =>
              new AndroidUpdateProfileStorageError({
                operation: "write",
                path: targetPath,
                cause,
              }),
          ),
        );
        const serialized = `${serializedJson}\n`;

        yield* fs.writeFileString(tempPath, serialized).pipe(
          Effect.andThen(fs.rename(tempPath, targetPath)),
          Effect.tapError(() => fs.remove(tempPath, { force: true }).pipe(Effect.ignore)),
          Effect.mapError(
            (cause) =>
              new AndroidUpdateProfileStorageError({
                operation: "write",
                path: targetPath,
                cause,
              }),
          ),
        );

        yield* pruneRetention();
        return correlated;
      }),
    );
  });

  const listSummaries: AndroidUpdateProfileStore["Service"]["listSummaries"] = Effect.fn(
    "AndroidUpdateProfileStore.listSummaries",
  )(function* () {
    const entries = yield* fs.readDirectory(profilesDir).pipe(
      Effect.catchTags({
        PlatformError: (error) =>
          error.reason._tag === "NotFound"
            ? Effect.succeed([] as ReadonlyArray<string>)
            : Effect.fail(
                new AndroidUpdateProfileStorageError({
                  operation: "list",
                  path: profilesDir,
                  cause: error,
                }),
              ),
      }),
    );
    const jsonFiles = entries.filter((name) => name.endsWith(".json") && !name.includes(".tmp"));
    const summaries: Array<AndroidUpdateCorrelatedSummary> = [];
    for (const name of jsonFiles) {
      const fullPath = path.join(profilesDir, name);
      const raw = yield* fs.readFileString(fullPath).pipe(Effect.orElseSucceed(() => null));
      if (raw === null) continue;
      const decoded = Option.getOrUndefined(decodeCorrelatedProfile(raw));
      if (decoded !== undefined) {
        summaries.push(decoded.summary);
      }
    }
    summaries.sort((a, b) => b.updatedAtMs - a.updatedAtMs);
    return summaries.slice(0, ANDROID_UPDATE_PROFILE_RETENTION_LIMIT);
  });

  const getProfile: AndroidUpdateProfileStore["Service"]["getProfile"] = Effect.fn(
    "AndroidUpdateProfileStore.getProfile",
  )(function* (rawTransferId) {
    const transferId = rawTransferId.trim();
    if (!isValidAndroidUpdateTransferId(transferId)) {
      return yield* new AndroidUpdateProfileInvalidIdError({
        transferIdLength: transferId.length,
      });
    }
    return yield* readExistingProfile(transferId);
  });

  return AndroidUpdateProfileStore.of({
    checkClientUploadRateLimit,
    recordSideProfile,
    listSummaries,
    getProfile,
  });
});

export const layer = Layer.effect(AndroidUpdateProfileStore, make);
