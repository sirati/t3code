import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { noCompatibilityPolicy } from "@t3tools/provider-core/server/compatibility";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Scope from "effect/Scope";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as AntigravityUsage from "./AntigravityUsage.ts";
import {
  ANTIGRAVITY_CACHE_CHANGES_FILE_NAME,
  ANTIGRAVITY_CACHE_FILE_NAME,
  encodeAntigravityUsageCache,
  makeAntigravityUsageCache,
  readAntigravityUsage,
} from "./antigravityUsageReader.ts";

function protoNumber(field: number, value: number): number[] {
  const varint = (number: number) => {
    const bytes: number[] = [];
    do {
      const byte = number % 128;
      number = Math.floor(number / 128);
      bytes.push(byte + (number > 0 ? 128 : 0));
    } while (number > 0);
    return bytes;
  };
  return [...varint(field * 8), ...varint(value)];
}

function protoBytes(field: number, bytes: readonly number[]): number[] {
  const encoded = protoNumber(field, bytes.length);
  encoded[0] = encoded[0]! + 2;
  return [...encoded, ...bytes];
}

function protoText(field: number, value: string): number[] {
  return protoBytes(field, [...Buffer.from(value)]);
}

const seedSessionDb = (filename: string, responseKey: string, inputTokens: number) =>
  Effect.scoped(
    Effect.gen(function* () {
      const context = yield* Layer.build(NodeSqliteClient.layer({ filename }));
      const sql = Context.get(context, SqlClient.SqlClient);
      yield* sql.unsafe("CREATE TABLE IF NOT EXISTS gen_metadata (idx INTEGER, data BLOB)");
      yield* sql.unsafe("CREATE TABLE IF NOT EXISTS steps (idx INTEGER, metadata BLOB)");
      const usage = [
        ...protoNumber(1, 1026),
        ...protoNumber(2, inputTokens),
        ...protoNumber(3, 10),
        ...protoText(11, responseKey),
      ];
      const step = [...protoBytes(9, usage), ...protoBytes(8, protoNumber(1, 1_780_000_000))];
      yield* sql.unsafe("INSERT INTO steps VALUES (?, ?)", [inputTokens, new Uint8Array(step)]);
    }),
  );

const makeHostLayer = (stateDir: string) =>
  Layer.succeed(
    ProviderHost.ProviderHost,
    ProviderHost.ProviderHost.of({
      paths: {
        cwd: stateDir,
        baseDir: stateDir,
        stateDir,
        providerStatusCacheDir: stateDir,
        attachmentsDir: stateDir,
      },
      settings: {
        get: Effect.die("unused"),
        withSnapshot: () => Effect.die("unused"),
        changes: Stream.empty,
        subscribe: Effect.succeed(Stream.empty),
      },
      shouldRunBackgroundWork: () => Effect.succeed(true),
      resolveAttachmentPath: () => null,
      credentials: () => Effect.die("unused"),
      compatibility: noCompatibilityPolicy,
    }),
  );

const makeUsageLayer = (
  stateDir: string,
  homeDir: string,
  thresholds?: AntigravityUsage.AntigravityUsagePersistThresholds,
) => {
  const base = AntigravityUsage.layer.pipe(
    Layer.provide(makeHostLayer(stateDir)),
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provide(Layer.succeed(HostProcess.HomeDirectory, homeDir)),
  );
  return thresholds === undefined
    ? base
    : base.pipe(
        Layer.provide(Layer.succeed(AntigravityUsage.AntigravityUsagePersistConfig, thresholds)),
      );
};

const totalInputTokens = (
  scans: Effect.Success<ReturnType<AntigravityUsage.AntigravityUsage["Service"]["scan"]>>,
) =>
  scans.reduce(
    (sum, scan) =>
      sum +
      (scan.files ?? []).reduce(
        (fileSum, file) =>
          fileSum +
          file.records.reduce(
            (recordSum, record) => recordSum + record.totals.uncachedInputTokens,
            0,
          ),
        0,
      ),
    0,
  );

const scanInput = (dataDir: string, retentionCutoffMs = 0) => ({
  instances: [
    {
      instanceId: ProviderInstanceId.make("antigravity"),
      config: undefined,
      environment: { ANTIGRAVITY_DATA_DIR: dataDir },
      configured: true,
    },
  ],
  unreadInstanceIds: [] as ReadonlyArray<ProviderInstanceId>,
  windowStartMs: 0,
  retentionCutoffMs,
});

describe("AntigravityUsage incremental persistence", () => {
  it.effect(
    "appends incremental .changes without rewriting base, replays cleanly across restart, tolerates truncated tail, and handles legacy bases",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-usage-inc-" }),
        );
        const stateDir = path.join(root, "state");
        const homeDir = path.join(root, "home");
        const dataDir = path.join(root, "data");
        yield* fs.makeDirectory(stateDir, { recursive: true });
        yield* fs.makeDirectory(homeDir, { recursive: true });
        yield* fs.makeDirectory(dataDir, { recursive: true });

        const dbA = path.join(dataDir, "session-a.db");
        const dbB = path.join(dataDir, "session-b.db");
        yield* seedSessionDb(dbA, "resp-a1", 100);
        yield* seedSessionDb(dbB, "resp-b1", 200);

        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const changesPath = path.join(stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);

        // Seed a legacy v3 base snapshot (without baseId) to verify backwards compatibility.
        const legacyCache = makeAntigravityUsageCache();
        yield* readAntigravityUsage(dataDir, 0, legacyCache);
        yield* fs.writeFileString(basePath, encodeAntigravityUsageCache(legacyCache));
        const baseBefore = yield* fs.stat(basePath);

        // Mutate one DB: should append ONLY to .changes, leaving base untouched.
        yield* seedSessionDb(dbA, "resp-a2", 50);
        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          const scans = yield* usage.scan(scanInput(dataDir));
          assert.equal(totalInputTokens(scans), 350);
          yield* usage.awaitPersisted;
        }).pipe(Effect.provide(makeUsageLayer(stateDir, homeDir)));

        const baseAfterAppend = yield* fs.stat(basePath);
        assert.deepEqual(baseAfterAppend.ino, baseBefore.ino);
        assert.equal(baseAfterAppend.size, baseBefore.size);
        assert.isTrue(yield* fs.exists(changesPath));

        // Simulate a crash mid-append leaving a truncated trailing line without newline.
        yield* fs.writeFileString(changesPath, '{"v":3,"b":null,"op":"set","k":"trunc', {
          flag: "a",
        });

        // Restart and serve fromMemory: truncated line is ignored, valid journal entry replays.
        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          const cached = yield* usage.scan({ ...scanInput(dataDir), fromMemory: true });
          assert.equal(totalInputTokens(cached), 350);

          // Another incremental update prepends a newline so the new line is not glued onto the truncated tail.
          yield* seedSessionDb(dbB, "resp-b2", 75);
          const updated = yield* usage.scan(scanInput(dataDir));
          assert.equal(totalInputTokens(updated), 425);
          yield* usage.awaitPersisted;
        }).pipe(Effect.provide(makeUsageLayer(stateDir, homeDir)));

        // Delete dbB past retention cutoff and verify the delete entry replays on next restart.
        yield* fs.remove(dbB);
        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          const afterDelete = yield* usage.scan(scanInput(dataDir, Number.MAX_SAFE_INTEGER));
          assert.equal(totalInputTokens(afterDelete), 150);
          yield* usage.awaitPersisted;
        }).pipe(Effect.provide(makeUsageLayer(stateDir, homeDir)));

        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          const replayed = yield* usage.scan({ ...scanInput(dataDir), fromMemory: true });
          assert.equal(totalInputTokens(replayed), 150);
        }).pipe(Effect.provide(makeUsageLayer(stateDir, homeDir)));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "compacts base snapshot once journal hits threshold, clears .changes, and flushes on scope close",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-usage-compact-" }),
        );
        const stateDir = path.join(root, "state");
        const homeDir = path.join(root, "home");
        const dataDir = path.join(root, "data");
        yield* fs.makeDirectory(stateDir, { recursive: true });
        yield* fs.makeDirectory(homeDir, { recursive: true });
        yield* fs.makeDirectory(dataDir, { recursive: true });

        const dbA = path.join(dataDir, "session-a.db");
        yield* seedSessionDb(dbA, "resp-1", 10);

        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const changesPath = path.join(stateDir, ANTIGRAVITY_CACHE_CHANGES_FILE_NAME);
        const thresholds = { compactMaxRecords: 2 };

        // Scope shutdown must flush pending debounced writes without waiting for the 30 s timer.
        const scope = yield* Scope.make();
        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          const first = yield* usage.scan(scanInput(dataDir));
          assert.equal(totalInputTokens(first), 10);
        }).pipe(
          Effect.provide(makeUsageLayer(stateDir, homeDir, thresholds)),
          Scope.provide(scope),
        );
        yield* Scope.close(scope, Exit.void);
        assert.isTrue(yield* fs.exists(basePath));
        assert.isFalse(yield* fs.exists(changesPath));

        // 1st update after base creation -> appends to .changes (1 < compactMaxRecords=2).
        const baseStat1 = yield* fs.stat(basePath);
        yield* seedSessionDb(dbA, "resp-2", 20);
        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          assert.equal(totalInputTokens(yield* usage.scan(scanInput(dataDir))), 30);
          yield* usage.awaitPersisted;
          assert.isTrue(yield* fs.exists(changesPath));
          const baseStat2 = yield* fs.stat(basePath);
          assert.equal(baseStat2.size, baseStat1.size);

          // 2nd update reaches compactMaxRecords=2 -> compacts base and removes .changes.
          yield* seedSessionDb(dbA, "resp-3", 30);
          assert.equal(totalInputTokens(yield* usage.scan(scanInput(dataDir))), 60);
          yield* usage.awaitPersisted;
        }).pipe(Effect.provide(makeUsageLayer(stateDir, homeDir, thresholds)));

        assert.isFalse(yield* fs.exists(changesPath));

        // Simulate a stale .changes file left behind from an older baseId before unlink.
        yield* fs.writeFileString(
          changesPath,
          `${JSON.stringify({ v: 3, b: "stale-base-id", op: "del", k: dbA })}\n`,
        );

        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          const replayed = yield* usage.scan({ ...scanInput(dataDir), fromMemory: true });
          assert.equal(totalInputTokens(replayed), 60);
        }).pipe(Effect.provide(makeUsageLayer(stateDir, homeDir, thresholds)));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "evicts idle in-memory caches after idleEvictMs and reloads cleanly on subsequent scans",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-usage-evict-" }),
        );
        const stateDir = path.join(root, "state");
        const homeDir = path.join(root, "home");
        const dataDir = path.join(root, "data");
        yield* fs.makeDirectory(stateDir, { recursive: true });
        yield* fs.makeDirectory(homeDir, { recursive: true });
        yield* fs.makeDirectory(dataDir, { recursive: true });

        const dbA = path.join(dataDir, "session-a.db");
        yield* seedSessionDb(dbA, "resp-1", 100);

        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          const first = yield* usage.scan(scanInput(dataDir));
          assert.equal(totalInputTokens(first), 100);
          yield* usage.awaitPersisted;

          // Advance past idleEvictMs so in-memory databases and resolved snapshots are released.
          yield* TestClock.adjust("2 seconds");

          // Both fromMemory and live scans reload transparently from the persisted cache.
          const fromMemory = yield* usage.scan({ ...scanInput(dataDir), fromMemory: true });
          assert.equal(totalInputTokens(fromMemory), 100);

          yield* seedSessionDb(dbA, "resp-2", 40);
          const updated = yield* usage.scan(scanInput(dataDir));
          assert.equal(totalInputTokens(updated), 140);
          yield* usage.awaitPersisted;
        }).pipe(Effect.provide(makeUsageLayer(stateDir, homeDir, { idleEvictMs: 1_000 })));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "rewrites bloated legacy snapshots with duplicate candidates on the next dirty persist",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-usage-legacy-compact-" }),
        );
        const stateDir = path.join(root, "state");
        const homeDir = path.join(root, "home");
        const dataDir = path.join(root, "data");
        yield* fs.makeDirectory(stateDir, { recursive: true });
        yield* fs.makeDirectory(homeDir, { recursive: true });
        yield* fs.makeDirectory(dataDir, { recursive: true });

        const dbA = path.join(dataDir, "session-a.db");
        yield* seedSessionDb(dbA, "resp-1", 100);

        const basePath = path.join(stateDir, ANTIGRAVITY_CACHE_FILE_NAME);
        const legacyCache = makeAntigravityUsageCache();
        yield* readAntigravityUsage(dataDir, 0, legacyCache);
        const rawDoc = JSON.parse(encodeAntigravityUsageCache(legacyCache)) as {
          databases: Record<string, { c?: unknown[][] }>;
        };
        const [key, entry] = Object.entries(rawDoc.databases)[0]!;
        const dupRow = entry.c![0]!;
        rawDoc.databases[key] = {
          ...entry,
          c: Array.from({ length: 1_100 }, () => [...dupRow]),
        };
        yield* fs.writeFileString(basePath, JSON.stringify(rawDoc));
        const bloatedSize = (yield* fs.stat(basePath)).size;

        // Trigger a single dirty scan: should compact base instead of keeping the bloated snapshot.
        yield* seedSessionDb(dbA, "resp-2", 50);
        yield* Effect.gen(function* () {
          const usage = yield* AntigravityUsage.AntigravityUsage;
          assert.equal(totalInputTokens(yield* usage.scan(scanInput(dataDir))), 150);
          yield* usage.awaitPersisted;
        }).pipe(Effect.provide(makeUsageLayer(stateDir, homeDir)));

        const compactedSize = (yield* fs.stat(basePath)).size;
        assert.isBelow(Number(compactedSize), Number(bloatedSize) / 5);
      }).pipe(Effect.provide(NodeServices.layer)),
  );
});
