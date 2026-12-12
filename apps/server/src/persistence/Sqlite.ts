import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlError from "effect/sql/SqlError";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";

import { hasPendingMigrations, runMigrations } from "./Migrations.ts";
import { initializeV2Database } from "./initializeV2Database.ts";
import * as ServerConfig from "../config.ts";
import * as ServerOwnership from "../serverOwnership.ts";

const WAL_SIZE_LIMIT_BYTES = 128 * 1024 * 1024;

export class ServerOwnsDatabaseError extends Schema.TaggedError<ServerOwnsDatabaseError>()(
  "ServerOwnsDatabaseError",
  { stateDir: Schema.String },
) {
  override get message(): string {
    return `Another T3 Code process, usually a running server, owns ${this.stateDir}, and this CLI would change its database schema. Use the \`t3\` that matches the running server, or stop that server, then retry. The database was not changed.`;
  }
}

// SQLITE_CORRUPT and SQLITE_NOTADB; node:sqlite reports extended codes whose low byte is the primary code.
const DAMAGED_SQLITE_CODES = new Set([11, 26]);

const isDamagedDatabase = (error: SqlError.SqlError): boolean => {
  const seen = new Set<unknown>();
  let cause: unknown = error.cause;
  while (Predicate.isObject(cause) && !seen.has(cause)) {
    seen.add(cause);
    if (typeof cause.errcode === "number" && DAMAGED_SQLITE_CODES.has(cause.errcode & 0xff)) {
      return true;
    }
    cause = cause.cause;
  }
  return false;
};

// Keeps the SqlError type so callers' error channels do not change; the original stays as the cause.
const damagedDatabaseError = (dbPath: string, cause: SqlError.SqlError) =>
  new SqlError.SqlError({
    reason: new SqlError.UnknownError({
      cause,
      operation: "open",
      message: `The T3 Code database at ${dbPath} is damaged or is not a SQLite database, so T3 Code cannot start. To recover, quit T3 Code, then move that file and any -wal and -shm files next to it out of the folder, or replace them with a backup. T3 Code creates a new database on the next start.`,
    }),
  });

// CLI commands open the server's database from another process; migrating behind its owner changes the schema it runs on.
const runMigrationsAsOwner = Effect.fn("SqlitePersistence.runMigrationsAsOwner")(function* () {
  // With nothing pending, runMigrations only validates the recorded history and writes nothing.
  if (!(yield* hasPendingMigrations())) return yield* runMigrations();
  const { serverRuntimeStatePath } = yield* ServerConfig.ServerConfig;
  yield* ServerOwnership.holdServerOwnershipLock(serverRuntimeStatePath).pipe(
    Effect.catchTags({
      ServerAlreadyRunningError: ({ stateDir }) =>
        Effect.fail(new ServerOwnsDatabaseError({ stateDir })),
    }),
  );
  yield* runMigrations();
}, Effect.scoped);

const makeLayerSetup = <E, R>(migrate: Effect.Effect<unknown, E, R>) =>
  Layer.effectDiscard(
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      // CLI and server write from separate processes; wait rather than fail with SQLITE_BUSY.
      yield* sql`PRAGMA busy_timeout = 5000;`;
      yield* sql`PRAGMA foreign_keys = ON;`;
      // Existing databases need doctor's offline VACUUM to add pointer maps for this mode.
      const tables = yield* sql<{
        readonly count: number;
      }>`SELECT COUNT(*) AS count FROM sqlite_schema WHERE type = 'table'`;
      if (tables[0]?.count === 0) yield* sql`PRAGMA auto_vacuum = INCREMENTAL;`;
      yield* sql`PRAGMA journal_mode = WAL;`;
      // FULL fsyncs every event commit; NORMAL syncs only at WAL checkpoints.
      // App crashes lose nothing; OS crashes or power loss can roll back post-checkpoint commits without corruption.
      yield* sql`PRAGMA synchronous = NORMAL;`;
      // macOS fsync misses drive caches; F_FULLFSYNC flushes them at checkpoints and is ignored elsewhere.
      yield* sql`PRAGMA checkpoint_fullfsync = ON;`;
      // Keep statement journals and sort spills off the disk.
      // Large statements and open savepoints can increase peak memory use.
      yield* sql`PRAGMA temp_store = MEMORY;`;
      // Keep hot B-tree index pages resident on large multi-GB databases (lazily allocated up to 64 MiB).
      yield* sql`PRAGMA cache_size = -65536;`;
      // PASSIVE checkpoints retain peak WAL size until the last connection closes.
      yield* sql.unsafe(`PRAGMA journal_size_limit = ${WAL_SIZE_LIMIT_BYTES};`);
      yield* migrate;
      // Collecting stats scans every page, and stale small-table stats cause scans after growth; use indexes by default.
      // Connections cache stats; reload after deleting them.
      const statTables = yield* sql`SELECT 1 FROM sqlite_schema WHERE name = 'sqlite_stat1'`;
      if (statTables.length > 0) {
        yield* sql`DELETE FROM sqlite_stat1;`;
        yield* sql`ANALYZE sqlite_schema;`;
      }
    }).pipe(Effect.withSpan("Sqlite.setup")),
  );

// Fork performance indexes live outside Migrations.ts so upstream's sequential migration IDs never
// collide with local schema history. Each index is created idempotently after migrations finish.
const ensurePerformanceIndexes = Effect.fn("SqlitePersistence.ensurePerformanceIndexes")(
  function* () {
    const sql = yield* SqlClient.SqlClient;
    const threadTables = yield* sql<{ readonly name: string }>`
      SELECT name FROM sqlite_schema
      WHERE type = 'table' AND name = 'orchestration_v2_projection_threads'
    `;
    if (threadTables.length === 0) return;

    const existing = new Set(
      (yield* sql<{ readonly name: string }>`
          SELECT name FROM sqlite_schema
          WHERE type = 'index' AND tbl_name = 'orchestration_v2_projection_threads'
        `).map((row) => row.name),
    );

    if (!existing.has("orchestration_v2_projection_threads_active_shell_v2_idx")) {
      // Covers every column ProjectionStore.listActiveShellIndex reads, including delegatedFrom.*
      // added after Migration 098, avoiding main-table payload reads across thousands of subagents.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_active_shell_v2_idx
        ON orchestration_v2_projection_threads(
          updated_at,
          thread_id,
          project_id,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.relationshipToParent') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.parentThreadId') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.rootThreadId') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.sideChat') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.delegatedFrom.environmentId') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.delegatedFrom.threadId') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.delegatedFrom.title') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.settledOverride') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.settledAt') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.pinnedAt') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.pinOrderKey') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.snoozedUntil') END
        )
        WHERE deleted_at IS NULL AND archived_at IS NULL
      `;
    }
    if (existing.has("orchestration_v2_projection_threads_active_shell_idx")) {
      // Drop the superseded index so SQLite chooses active_shell_v2_idx deterministically and
      // thread updates do not maintain two overlapping 15-expression indexes.
      yield* sql`DROP INDEX IF EXISTS orchestration_v2_projection_threads_active_shell_idx`;
    }
    if (!existing.has("orchestration_v2_projection_threads_settlement_candidates_idx")) {
      // Lets getSettlementCandidates visit only unsettled/unpinned active threads in updated_at order
      // instead of full-scanning every settled subagent thread on each settlement sweep.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_settlement_candidates_idx
        ON orchestration_v2_projection_threads(updated_at, thread_id)
        WHERE deleted_at IS NULL
          AND archived_at IS NULL
          AND CASE WHEN json_valid(payload_json) THEN
            json_extract(payload_json, '$.settledOverride') IS NULL
            AND json_extract(payload_json, '$.pinnedAt') IS NULL
            AND json_extract(payload_json, '$.autoSettleDisabledAt') IS NULL
          ELSE 0 END
      `;
    }
    if (!existing.has("orchestration_v2_projection_threads_limit_recovery_wake_idx")) {
      // Covers getLimitRecoveryWakeAt without scanning every thread on each scheduler tick.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_limit_recovery_wake_idx
        ON orchestration_v2_projection_threads(
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.limitRecovery.resetAt') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.snoozedUntil') END
        )
        WHERE deleted_at IS NULL
          AND CASE WHEN json_valid(payload_json)
            THEN json_extract(payload_json, '$.limitRecovery.autoResume') = 1
            ELSE 0 END
      `;
    }
    if (!existing.has("orchestration_v2_projection_threads_active_listed_idx")) {
      // Keeps PR sweeps and agent-awareness snapshots off settled subagent rows.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_active_listed_idx
        ON orchestration_v2_projection_threads(
          updated_at,
          thread_id,
          project_id,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.settledOverride') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.settledAt') END,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.sideChat') END,
          CASE WHEN json_valid(payload_json) THEN json_type(payload_json, '$.delegatedFrom') END
        )
        WHERE deleted_at IS NULL
          AND archived_at IS NULL
          AND CASE WHEN json_valid(payload_json)
            THEN json_extract(payload_json, '$.lineage.relationshipToParent') IS NOT 'subagent'
            ELSE 0 END
      `;
    }
    if (!existing.has("orchestration_v2_projection_threads_older_settled_idx")) {
      // Covers listOlderSettledThreads in (settledAt DESC, thread_id ASC) order without
      // scanning unsettled threads, subagents, or sorting with a temp B-tree even after ANALYZE.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_older_settled_idx
        ON orchestration_v2_projection_threads(
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.settledAt') END DESC,
          thread_id ASC,
          project_id
        )
        WHERE deleted_at IS NULL
          AND archived_at IS NULL
          AND CASE WHEN json_valid(payload_json)
            THEN json_extract(payload_json, '$.lineage.relationshipToParent') IS NOT 'subagent'
            ELSE 0 END
          AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.sideChat') END IS NOT 1
          AND CASE WHEN json_valid(payload_json) THEN json_type(payload_json, '$.delegatedFrom') END IS NOT 'object'
          AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.settledOverride') END = 'settled'
          AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.settledAt') END IS NOT NULL
      `;
    }
    if (!existing.has("orchestration_v2_projection_threads_active_worktree_idx")) {
      // Covers getThreadWorktreePaths without scanning every active thread payload.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_active_worktree_idx
        ON orchestration_v2_projection_threads(
          thread_id,
          CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.worktreePath') END
        )
        WHERE deleted_at IS NULL
          AND archived_at IS NULL
          AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.worktreePath') END IS NOT NULL
      `;
    }

    const otherIndexes = new Set(
      (yield* sql<{ readonly name: string }>`
          SELECT name FROM sqlite_schema
          WHERE type = 'index'
            AND tbl_name IN (
              'orchestration_v2_projection_turn_items',
              'orchestration_v2_projection_provider_threads',
              'orchestration_v2_projection_run_attempts'
            )
        `).map((row) => row.name),
    );
    if (!otherIndexes.has("orchestration_v2_projection_turn_items_timeline_index_idx")) {
      // Covers ProjectionStore.readTimelineIndex without loading multi-KB payload_json rows for tool items.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_turn_items_timeline_index_idx
        ON orchestration_v2_projection_turn_items(
          thread_id,
          ordinal,
          turn_item_id,
          run_id,
          node_id,
          parent_item_id,
          type,
          status,
          inline_work_output
        )
      `;
    }
    if (!otherIndexes.has("orchestration_v2_projection_provider_threads_active_idx")) {
      // Lets runtime recovery find active provider threads without scanning thousands of stopped rows.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_provider_threads_active_idx
        ON orchestration_v2_projection_provider_threads(provider_thread_id, thread_id, owner_node_id)
        WHERE status = 'active'
      `;
    }
    if (!otherIndexes.has("orchestration_v2_projection_run_attempts_thread_run_ordinal_idx")) {
      // Covers getThreadRecords(attempts) ordering without a temp B-tree sort.
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_run_attempts_thread_run_ordinal_idx
        ON orchestration_v2_projection_run_attempts(thread_id, run_id, attempt_ordinal)
      `;
    }
  },
);

const layerSetup = makeLayerSetup(runMigrations().pipe(Effect.andThen(ensurePerformanceIndexes())));

const makeLayerFromPath = <E, R>(makeSetup: (dbPath: string) => Layer.Layer<never, E, R>) =>
  Effect.fn("makeSqlitePersistenceLive")(function* (dbPath: string) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fs.makeDirectory(path.dirname(dbPath), { recursive: true });

    return Layer.provideMerge(
      makeSetup(dbPath),
      NodeSqliteClient.layer({
        filename: dbPath,
        readerWorker: true,
        // Lazy workers: extra slots stay unspawned when idle and keep interactive reads moving during sweeps.
        readerPoolSize: 8,
        // A slow disk then delays writes instead of freezing every client.
        writerWorker: true,
        spanAttributes: {
          "db.name": path.basename(dbPath),
          "service.name": "t3code-server",
        },
      }),
    ).pipe(
      Layer.catchTag("SqlError", (error) =>
        Layer.effect(
          SqlClient.SqlClient,
          Effect.fail(
            SqlError.isSqlError(error) && isDamagedDatabase(error)
              ? damagedDatabaseError(dbPath, error)
              : error,
          ),
        ),
      ),
    );
  }, Layer.unwrap);

export const layerFromPath = makeLayerFromPath(() => layerSetup);

export const layerMemory = Layer.provideMerge(
  layerSetup,
  NodeSqliteClient.layer({ filename: ":memory:" }),
);

const makeLayerConfig = <E, R>(
  fromPath: (dbPath: string) => Layer.Layer<SqlClient.SqlClient, E, R>,
) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const { dbPath } = yield* ServerConfig.ServerConfig;
      yield* initializeV2Database(dbPath);
      return fromPath(dbPath);
    }),
  );

export const layerConfig = makeLayerConfig(layerFromPath);

/** For CLI commands: pending migrations run only while no server owns the T3 home. */
export const layerCliConfig = makeLayerConfig(
  makeLayerFromPath(() => makeLayerSetup(runMigrationsAsOwner())),
);
