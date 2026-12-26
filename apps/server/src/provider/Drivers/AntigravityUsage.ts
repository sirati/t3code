// oxlint-disable-next-line effecttsgo/node-builtin-import -- Generates snapshot base IDs without adding a service dependency to the layer.
import * as NodeCrypto from "node:crypto";
import { type AntigravitySettings, ProviderInstanceId, UsageReadError } from "@t3tools/contracts";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import type {
  ProviderUsageInstance,
  ProviderUsageReader,
  ProviderUsageScan,
} from "@t3tools/provider-core/server/usage";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Duration from "effect/Duration";
import { directoryCandidateNames } from "@t3tools/shared/directoryEntries";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { resolveAntigravityInstanceDirectories } from "../antigravityAuthSupport.ts";
import {
  ANTIGRAVITY_CACHE_CHANGES_FILE_NAME,
  ANTIGRAVITY_CACHE_FILE_NAME,
  antigravityRateModel,
  decodeAntigravityUsageCacheDocument,
  encodeAntigravityUsageCacheChangeLine,
  encodeAntigravityUsageCacheChunks,
  makeAntigravityUsageCache,
  readAntigravityUsage,
  readAntigravityUsageFromCache,
  replayAntigravityUsageCacheChanges,
} from "./antigravityUsageReader.ts";

const PERSIST_DEBOUNCE_MS = 30_000;
const IDLE_CACHE_EVICT_MS = 5 * 60_000;
const LEGACY_COMPACTION_MIN_REMOVED = 1_024;
const COMPACT_MAX_RECORDS = 256;
const COMPACT_MAX_BYTES = 8 * 1024 * 1024;
const COMPACT_MAX_BASE_RATIO = 0.1;
const COMPACT_MIN_RATIO_BYTES = 64 * 1024;

export interface AntigravityUsagePersistThresholds {
  readonly compactMaxRecords?: number;
  readonly compactMaxBytes?: number;
  readonly compactMaxBaseRatio?: number;
  readonly compactMinRatioBytes?: number;
  readonly idleEvictMs?: number;
}

export class AntigravityUsagePersistConfig extends Context.Reference<AntigravityUsagePersistThresholds>(
  "t3/provider/Drivers/AntigravityUsagePersistConfig",
  { defaultValue: () => ({}) },
) {}
const decodeCacheFile = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Unknown as unknown as Schema.Codec<unknown>),
);

export class AntigravityUsage extends Context.Service<
  AntigravityUsage,
  {
    readonly scan: (input: {
      readonly instances: ReadonlyArray<ProviderUsageInstance<AntigravitySettings>>;
      /** Configured instances that are off or not allowed; their T3-managed profiles stay unread. */
      readonly unreadInstanceIds: ReadonlyArray<ProviderInstanceId>;
      readonly windowStartMs: number;
      readonly retentionCutoffMs: number;
      readonly fromMemory?: boolean;
      readonly maxStaleMs?: number;
    }) => Effect.Effect<ReadonlyArray<ProviderUsageScan>, UsageReadError>;
    readonly awaitPersisted: Effect.Effect<void>;
  }
>()("t3/provider/Drivers/AntigravityUsage") {}

const make = Effect.gen(function* () {
  const serviceScope = yield* Effect.scope;
  const digest = yield* Digest.Digest;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const host = yield* ProviderHost.ProviderHost;
  const persistConfig = yield* AntigravityUsagePersistConfig;
  const compactMaxRecords = persistConfig.compactMaxRecords ?? COMPACT_MAX_RECORDS;
  const compactMaxBytes = persistConfig.compactMaxBytes ?? COMPACT_MAX_BYTES;
  const compactMaxBaseRatio = persistConfig.compactMaxBaseRatio ?? COMPACT_MAX_BASE_RATIO;
  const compactMinRatioBytes = persistConfig.compactMinRatioBytes ?? COMPACT_MIN_RATIO_BYTES;
  const idleEvictMs = persistConfig.idleEvictMs ?? IDLE_CACHE_EVICT_MS;
  const cache = makeAntigravityUsageCache();
  const cachePath = path.join(host.paths.stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
  const changesPath = path.join(host.paths.stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);
  const scanLock = yield* Semaphore.make(1);
  const persistLock = yield* Semaphore.make(1);
  const loadLock = yield* Semaphore.make(1);

  let loaded = false;
  let activeScans = 0;
  let inFlightPersists = 0;
  let baseExists = false;
  let baseId: string | undefined;
  let baseBytes = 0;
  let journalRecords = 0;
  let journalBytes = 0;
  let journalNeedsNewline = false;
  let journalHasStaleContent = false;
  let needsLegacyCompaction = false;
  let idleEvictFiber: Fiber.Fiber<void> | undefined;

  const cancelIdleEvict = Effect.suspend(() => {
    const waiting = idleEvictFiber;
    idleEvictFiber = undefined;
    return waiting !== undefined ? Fiber.interrupt(waiting) : Effect.void;
  });

  const evictIfIdle = scanLock.withPermit(
    persistLock.withPermit(
      loadLock.withPermit(
        Effect.sync(() => {
          if (
            !loaded ||
            activeScans > 0 ||
            inFlightPersists > 0 ||
            cache.dirty ||
            cache.changedKeys.size > 0 ||
            debounceFiber !== undefined
          ) {
            return;
          }
          cache.databases.clear();
          cache.resolved = undefined;
          cache.provisional = undefined;
          cache.lastScannedAtMs = 0;
          baseExists = false;
          baseId = undefined;
          baseBytes = 0;
          journalRecords = 0;
          journalBytes = 0;
          journalNeedsNewline = false;
          journalHasStaleContent = false;
          needsLegacyCompaction = false;
          loaded = false;
        }),
      ),
    ),
  );

  const scheduleIdleEvict = Effect.suspend(() => {
    if (
      idleEvictMs <= 0 ||
      !loaded ||
      activeScans > 0 ||
      inFlightPersists > 0 ||
      cache.dirty ||
      cache.changedKeys.size > 0 ||
      debounceFiber !== undefined
    ) {
      return Effect.void;
    }
    return cancelIdleEvict.pipe(
      Effect.andThen(
        Effect.forkIn(
          Effect.sleep(Duration.millis(idleEvictMs)).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                idleEvictFiber = undefined;
              }),
            ),
            Effect.andThen(evictIfIdle),
            Effect.asVoid,
          ),
          serviceScope,
        ),
      ),
      Effect.map((fiber) => {
        idleEvictFiber = fiber;
      }),
    );
  });

  const ensureLoaded = loadLock.withPermit(
    Effect.gen(function* () {
      if (loaded) return;
      const raw = yield* fileSystem
        .readFileString(cachePath)
        .pipe(Effect.catchCause(() => Effect.succeed(null)));
      if (raw === null) {
        loaded = true;
        return;
      }
      const document = yield* decodeCacheFile(raw).pipe(
        Effect.catchCause(() => Effect.succeed(null)),
      );
      const decoded = decodeAntigravityUsageCacheDocument(document);
      if (!decoded.valid) {
        loaded = true;
        return;
      }
      for (const [canonical, entry] of decoded.databases) {
        cache.databases.set(canonical, entry);
      }
      baseExists = true;
      baseId = decoded.baseId;
      baseBytes = Buffer.byteLength(raw);
      needsLegacyCompaction = decoded.removedCandidates >= LEGACY_COMPACTION_MIN_REMOVED;

      const changesRaw = yield* fileSystem
        .readFileString(changesPath)
        .pipe(Effect.catchCause(() => Effect.succeed(null)));
      if (changesRaw === null) {
        loaded = true;
        return;
      }
      const replay = replayAntigravityUsageCacheChanges(changesRaw, baseId, cache.databases);
      if (replay.hadBaseMismatch && replay.appliedRecords === 0) {
        journalHasStaleContent = true;
        loaded = true;
        return;
      }
      journalRecords = replay.appliedRecords;
      journalBytes = Buffer.byteLength(changesRaw);
      journalNeedsNewline = changesRaw.length > 0 && !replay.endsWithNewline;
      loaded = true;
    }),
  );

  const persistNow = Effect.gen(function* () {
    yield* cancelIdleEvict;
    if (!cache.dirty) return;
    const mutatedKeys = [...cache.changedKeys];
    cache.changedKeys.clear();
    cache.dirty = false;
    const batch = mutatedKeys.map(
      (canonical) => [canonical, cache.databases.get(canonical)] as const,
    );

    const restoreOnFailure = () =>
      Effect.sync(() => {
        for (const canonical of mutatedKeys) cache.changedKeys.add(canonical);
        cache.dirty = true;
      });

    let shouldCompact = !baseExists || batch.length === 0 || needsLegacyCompaction;
    let chunk = "";
    let chunkBytes = 0;
    let nextJournalRecords = 0;
    let nextJournalBytes = 0;

    if (!shouldCompact) {
      const lines = batch.map(([canonical, entry]) =>
        encodeAntigravityUsageCacheChangeLine({ canonical, entry, baseId }),
      );
      chunk = `${journalNeedsNewline && !journalHasStaleContent ? "\n" : ""}${lines.join("\n")}\n`;
      chunkBytes = Buffer.byteLength(chunk);
      nextJournalRecords = (journalHasStaleContent ? 0 : journalRecords) + lines.length;
      nextJournalBytes = (journalHasStaleContent ? 0 : journalBytes) + chunkBytes;
      const ratioThresholdBytes = Math.max(
        compactMinRatioBytes,
        Math.floor(baseBytes * compactMaxBaseRatio),
      );
      shouldCompact =
        nextJournalRecords >= compactMaxRecords ||
        nextJournalBytes >= compactMaxBytes ||
        (baseBytes > 0 && nextJournalBytes >= ratioThresholdBytes);
    }

    if (shouldCompact) {
      const nextBaseId = NodeCrypto.randomUUID();
      const snapshotEntries = [...cache.databases];
      let writtenBytes = 0;
      const contents = (function* () {
        for (const piece of encodeAntigravityUsageCacheChunks(snapshotEntries, nextBaseId)) {
          writtenBytes += Buffer.byteLength(piece);
          yield piece;
        }
      })();
      yield* writeFileStringAtomically({ filePath: cachePath, contents }).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.andThen(
          Effect.sync(() => {
            baseExists = true;
            baseId = nextBaseId;
            baseBytes = writtenBytes;
            journalRecords = 0;
            journalBytes = 0;
            journalNeedsNewline = false;
            journalHasStaleContent = false;
            needsLegacyCompaction = false;
          }),
        ),
        Effect.andThen(fileSystem.remove(changesPath).pipe(Effect.ignore)),
        Effect.catchCause(restoreOnFailure),
      );
      return;
    }

    const writeFlag = journalHasStaleContent ? "w" : "a";
    yield* fileSystem.makeDirectory(path.dirname(changesPath), { recursive: true }).pipe(
      Effect.andThen(fileSystem.writeFileString(changesPath, chunk, { flag: writeFlag })),
      Effect.andThen(
        Effect.sync(() => {
          journalRecords = nextJournalRecords;
          journalBytes = nextJournalBytes;
          journalNeedsNewline = false;
          journalHasStaleContent = false;
        }),
      ),
      Effect.catchCause(() =>
        restoreOnFailure().pipe(
          Effect.andThen(
            Effect.sync(() => {
              journalNeedsNewline = true;
            }),
          ),
        ),
      ),
    );
  }).pipe(persistLock.withPermit, Effect.withSpan("AntigravityUsage.persist"));

  let debounceFiber: Fiber.Fiber<void> | undefined;
  const pendingPersists = new Set<Fiber.Fiber<void>>();

  const trackPersist = (effect: Effect.Effect<void>) =>
    Effect.suspend(() => {
      inFlightPersists += 1;
      return Effect.forkDetach(
        effect.pipe(
          Effect.ensuring(
            Effect.sync(() => {
              inFlightPersists -= 1;
            }).pipe(Effect.andThen(scheduleIdleEvict)),
          ),
        ),
      ).pipe(
        Effect.map((fiber) => {
          pendingPersists.add(fiber);
          fiber.addObserver(() => pendingPersists.delete(fiber));
          return fiber;
        }),
      );
    });

  const schedulePersist = Effect.suspend(() => {
    if (!cache.dirty || debounceFiber !== undefined) return Effect.void;
    return Effect.forkDetach(
      Effect.sleep(Duration.millis(PERSIST_DEBOUNCE_MS)).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            debounceFiber = undefined;
          }),
        ),
        Effect.andThen(trackPersist(persistNow)),
        Effect.asVoid,
      ),
    ).pipe(
      Effect.map((fiber) => {
        debounceFiber = fiber;
      }),
    );
  });

  const awaitPersisted = Effect.suspend(() => {
    const waiting = debounceFiber;
    debounceFiber = undefined;
    return (waiting !== undefined ? Fiber.interrupt(waiting) : Effect.void).pipe(
      Effect.andThen(Fiber.awaitAll([...pendingPersists])),
      Effect.andThen(
        Effect.suspend(() =>
          cache.dirty ? trackPersist(persistNow).pipe(Effect.flatMap(Fiber.await)) : Effect.void,
        ),
      ),
      Effect.asVoid,
    );
  });
  yield* Effect.addFinalizer(() => awaitPersisted);

  const dataRoots = Effect.fn("AntigravityUsage.dataRoots")(function* (
    environment: NodeJS.ProcessEnv,
  ) {
    const home = yield* HostProcess.HomeDirectory;
    const configured = environment["ANTIGRAVITY_DATA_DIR"]
      ?.split(",")
      .map((value) => value.trim())
      .filter(Boolean);
    const defaults = [
      ...["antigravity", "antigravity-cli", "antigravity-ide", "antigravity-backup"].map((name) =>
        path.join(home, ".gemini", name),
      ),
      path.join(home, ".config", "antigravity"),
    ];
    const canonical = new Set<string>();
    for (const root of configured?.length ? configured : defaults) {
      const resolved = path.resolve(expandHomePath(root, home));
      canonical.add(
        yield* fileSystem.realPath(resolved).pipe(Effect.orElseSucceed(() => resolved)),
      );
    }
    return [...canonical];
  });

  const profileDirectory = (instanceId: ProviderInstanceId) =>
    resolveAntigravityInstanceDirectories(host.paths.stateDir, instanceId).pipe(
      Effect.map((directories) => directories.profile),
      Effect.provideService(Digest.Digest, digest),
      Effect.provideService(Path.Path, path),
      Effect.mapError(
        (cause) =>
          new UsageReadError({
            reason: "scanFailed",
            detail: "Antigravity profile directory could not be resolved.",
            cause,
          }),
      ),
    );

  const buildScanned = (
    dirs: readonly string[],
    result: {
      readonly files: readonly {
        readonly root: string;
        readonly path: string;
        readonly records: readonly import("@t3tools/provider-core/server/usage").UsageRecord[];
      }[];
      readonly errors: readonly string[];
      readonly existingDirs: ReadonlySet<string>;
    },
    markRefreshing: boolean,
  ): ProviderUsageScan[] => {
    const scanned: ProviderUsageScan[] = [];
    for (const dir of dirs) {
      const exists = result.existingDirs.has(dir);
      const failed = result.errors.some(
        (error) => error === dir || error.startsWith(`${dir}${path.sep}`),
      );
      const filesForDir =
        !exists && !failed ? null : result.files.filter((file) => file.root === dir);
      const hasRecords =
        filesForDir !== null && filesForDir.some((file) => file.records.length > 0);
      scanned.push({
        dir,
        files: filesForDir,
        status: failed ? "partial" : "ok",
        ...(failed ? { message: "Some Antigravity history could not be read." } : {}),
        ...(markRefreshing && hasRecords ? { refreshing: true as const } : {}),
      });
    }
    return scanned;
  };

  const scan: AntigravityUsage["Service"]["scan"] = Effect.fn("AntigravityUsage.scan")(function* ({
    instances,
    unreadInstanceIds,
    windowStartMs,
    retentionCutoffMs,
    fromMemory = false,
    maxStaleMs,
  }) {
    // No allowed instance means nothing to count, not even T3's own Antigravity profiles.
    if (instances.length === 0) return [];
    activeScans += 1;
    yield* cancelIdleEvict;
    return yield* Effect.gen(function* () {
      yield* ensureLoaded;
      const roots: Array<string> = [];
      for (const instance of instances) roots.push(...(yield* dataRoots(instance.environment)));
      for (const { instanceId } of instances) {
        roots.push(path.join(yield* profileDirectory(instanceId), "antigravity-acp"));
      }
      const unreadProfiles = new Set<string>();
      for (const instanceId of unreadInstanceIds)
        unreadProfiles.add(yield* profileDirectory(instanceId));
      // Profiles of removed or renamed instances keep their history on disk; keep counting it.
      const profilesDir = path.join(host.paths.stateDir, "providers", "antigravity");
      const profiles = yield* fileSystem.readDirectoryEntries(profilesDir).pipe(
        Effect.map(directoryCandidateNames),
        Effect.orElseSucceed((): ReadonlyArray<string> => []),
      );
      for (const profile of profiles) {
        const profileDir = path.join(profilesDir, profile);
        if (!unreadProfiles.has(profileDir)) roots.push(path.join(profileDir, "antigravity-acp"));
      }
      const conversationDirs = new Set<string>();
      for (const root of roots) {
        const resolvedRoot = yield* fileSystem
          .realPath(root)
          .pipe(Effect.orElseSucceed(() => root));
        const nested = path.join(resolvedRoot, "conversations");
        const dir = (yield* fileSystem
          .exists(nested)
          .pipe(Effect.catchCause(() => Effect.succeed(false))))
          ? nested
          : resolvedRoot;
        conversationDirs.add(yield* fileSystem.realPath(dir).pipe(Effect.orElseSucceed(() => dir)));
      }
      const dirs = [...conversationDirs];
      const rootsKey = dirs.join("\0");

      if (fromMemory && (cache.resolved?.rootsKey === rootsKey || cache.databases.size > 0)) {
        const cachedResult = yield* readAntigravityUsageFromCache(dirs, windowStartMs, cache).pipe(
          Effect.provideService(Path.Path, path),
        );
        if (cachedResult.files.some((file) => file.records.length > 0)) {
          return buildScanned(dirs, cachedResult, true);
        }
      }

      const nowMs = yield* Clock.currentTimeMillis;
      if (
        maxStaleMs !== undefined &&
        maxStaleMs > 0 &&
        cache.resolved?.rootsKey === rootsKey &&
        cache.lastScannedAtMs > 0 &&
        nowMs - cache.lastScannedAtMs <= maxStaleMs
      ) {
        const cachedResult = yield* readAntigravityUsageFromCache(dirs, windowStartMs, cache).pipe(
          Effect.provideService(Path.Path, path),
        );
        return buildScanned(dirs, cachedResult, false);
      }

      return yield* scanLock.withPermit(
        Effect.gen(function* () {
          const insideNowMs = yield* Clock.currentTimeMillis;
          if (
            maxStaleMs !== undefined &&
            maxStaleMs > 0 &&
            cache.resolved?.rootsKey === rootsKey &&
            cache.lastScannedAtMs > 0 &&
            insideNowMs - cache.lastScannedAtMs <= maxStaleMs
          ) {
            const cachedResult = yield* readAntigravityUsageFromCache(
              dirs,
              windowStartMs,
              cache,
            ).pipe(Effect.provideService(Path.Path, path));
            return buildScanned(dirs, cachedResult, false);
          }
          const result = yield* readAntigravityUsage(
            dirs,
            windowStartMs,
            cache,
            retentionCutoffMs,
          ).pipe(
            Effect.provideService(FileSystem.FileSystem, fileSystem),
            Effect.provideService(Path.Path, path),
          );
          // Never mark a partial scan fresh; a transient DB lock must retry on the next read.
          cache.lastScannedAtMs = result.errors.length === 0 ? yield* Clock.currentTimeMillis : 0;
          if (cache.dirty) yield* schedulePersist;
          return buildScanned(dirs, result, false);
        }),
      );
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          activeScans -= 1;
        }).pipe(Effect.andThen(scheduleIdleEvict)),
      ),
    );
  });

  return AntigravityUsage.of({ scan, awaitPersisted });
});

export const layer = Layer.effect(AntigravityUsage, make);

export const antigravityUsageReader: ProviderUsageReader<AntigravitySettings, AntigravityUsage> = {
  kind: "scan",
  provider: "antigravity",
  rateModel: antigravityRateModel,
  awaitPersisted: () => AntigravityUsage.pipe(Effect.flatMap((usage) => usage.awaitPersisted)),
  scan: ({ instances, settings, windowStartMs, retentionCutoffMs, fromMemory, maxStaleMs }) => {
    const read = new Set(instances.map(({ instanceId }) => instanceId));
    const unreadInstanceIds = Object.entries(settings.providerInstances)
      .filter(
        ([id, instance]) =>
          instance.driver === "antigravity" && !read.has(ProviderInstanceId.make(id)),
      )
      .map(([id]) => ProviderInstanceId.make(id));
    return AntigravityUsage.pipe(
      Effect.flatMap((usage) =>
        usage.scan({
          instances,
          unreadInstanceIds,
          windowStartMs,
          retentionCutoffMs,
          ...(fromMemory === undefined ? {} : { fromMemory }),
          ...(maxStaleMs === undefined ? {} : { maxStaleMs }),
        }),
      ),
    );
  },
};
