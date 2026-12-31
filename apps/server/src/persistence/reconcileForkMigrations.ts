import * as Effect from "effect/Effect";
import * as Migrator from "effect/sql/Migrator";
import * as SqlClient from "effect/sql/SqlClient";

type MigrationRow = { readonly id: number; readonly name: string };

export const FIRST_FORK_MIGRATION_ID = 177;
const LAST_FORK_MIGRATION_ID = 185;

const LEGACY_FORK_MIGRATIONS: ReadonlyArray<readonly [number, string]> = [
  [177, "ThreadWorkspaceState"],
  [178, "AuthSessionWorkspaceProfile"],
  [179, "ThreadWorkspaceSentFrom"],
  [180, "PruneSubthreadWorkspaceStates"],
  [181, "NormalizeLegacyImplicitJobForks"],
  [182, "ReconcileWorkspaceStateWithGlobalThreads"],
  [183, "ScopedMessageSearchThreadTriggers"],
  [184, "FewerEventIndexWrites"],
  [185, "ResumingMessageIndex"],
];

const LEGACY_FORK_MIGRATION_MAP = new Map<number, string>(LEGACY_FORK_MIGRATIONS);

const UPSTREAM_177_TO_185: ReadonlyArray<readonly [number, string]> = [
  [177, "ProviderAutoUpdateReleases"],
  [178, "ScheduledTaskCreatedFrom"],
  [179, "ContextHandoffWindowIndex"],
  [180, "ScopedMessageSearchThreadTriggers"],
  [181, "RefreshEscapeSearchText"],
  [182, "WorkflowStepMessage"],
  [183, "DeletedThreadCleanupClaims"],
  [184, "LatestAuthoredMessageIndex"],
  [185, "FewerEventIndexWrites"],
];

interface LegacyForkMigrationState {
  readonly hasFork183: boolean;
  readonly hasFork184: boolean;
}

function detectLegacyForkMigrations(
  history: ReadonlyArray<MigrationRow>,
): LegacyForkMigrationState | "invalid" | undefined {
  const later = history.filter((row) => row.id >= FIRST_FORK_MIGRATION_ID);
  if (later.length === 0) return undefined;
  const startsWithForkWorkspaces = later.some(
    (row) => row.id === FIRST_FORK_MIGRATION_ID && row.name === "ThreadWorkspaceState",
  );
  if (!startsWithForkWorkspaces) return undefined;

  let hasFork183 = false;
  let hasFork184 = false;
  for (const row of later) {
    const expectedName = LEGACY_FORK_MIGRATION_MAP.get(row.id);
    if (expectedName === undefined || expectedName !== row.name) {
      return "invalid";
    }
    if (row.id === 183) hasFork183 = true;
    if (row.id === 184) hasFork184 = true;
  }
  return { hasFork183, hasFork184 };
}

/** The history as startup's fork reconciliation leaves it, or null when startup rejects it. */
export function reconciledForkMigrationHistory(
  history: ReadonlyArray<MigrationRow>,
): ReadonlyArray<MigrationRow> | null {
  const state = detectLegacyForkMigrations(history);
  if (state === undefined) return history;
  if (state === "invalid") return null;
  return [
    ...history.filter((row) => row.id < FIRST_FORK_MIGRATION_ID),
    ...UPSTREAM_177_TO_185.map(([id, name]) => ({ id, name })),
  ];
}

const tableExists = Effect.fn("reconcileForkMigrations.tableExists")(function* (
  sql: SqlClient.SqlClient,
  tableName: string,
) {
  const rows = yield* sql`
    SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ${tableName} LIMIT 1
  `;
  return rows.length > 0;
});

const columnExists = Effect.fn("reconcileForkMigrations.columnExists")(function* (
  sql: SqlClient.SqlClient,
  tableName: string,
  columnName: string,
) {
  const rows = yield* sql`
    SELECT 1 FROM pragma_table_info(${tableName}) WHERE name = ${columnName} LIMIT 1
  `;
  return rows.length > 0;
});

const indexExists = Effect.fn("reconcileForkMigrations.indexExists")(function* (
  sql: SqlClient.SqlClient,
  indexName: string,
) {
  const rows = yield* sql`
    SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ${indexName} LIMIT 1
  `;
  return rows.length > 0;
});

const hasScopedMessageSearchTriggers = Effect.fn(
  "reconcileForkMigrations.hasScopedMessageSearchTriggers",
)(function* (sql: SqlClient.SqlClient) {
  const rows = yield* sql`
    SELECT 1
    FROM sqlite_master
    WHERE type = 'trigger'
      AND name = 'orchestration_v2_message_search_thread_exclude'
      AND sql LIKE '%AFTER UPDATE OF deleted_at, archived_at, payload_json%'
    LIMIT 1
  `;
  return rows.length > 0;
});

const hasPartialCommandIdIndexOnly = Effect.fn(
  "reconcileForkMigrations.hasPartialCommandIdIndexOnly",
)(function* (sql: SqlClient.SqlClient) {
  if (yield* indexExists(sql, "idx_orch_events_stream_sequence")) {
    return false;
  }
  const rows = yield* sql`
    SELECT 1
    FROM sqlite_master
    WHERE type = 'index'
      AND tbl_name = 'orchestration_events'
      AND name = 'idx_orch_events_command_id'
      AND sql LIKE '%WHERE command_id IS NOT NULL%'
    LIMIT 1
  `;
  return rows.length > 0;
});

export const reconcileForkMigrations = Effect.fn("reconcileForkMigrations")(function* () {
  const sql = yield* SqlClient.SqlClient;
  const tables = yield* sql`
    SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'effect_sql_migrations'
  `;
  if (tables.length === 0) return [];

  const rows = yield* sql<{ readonly migration_id: number; readonly name: string }>`
    SELECT migration_id, name
    FROM effect_sql_migrations
    WHERE migration_id >= ${FIRST_FORK_MIGRATION_ID}
    ORDER BY migration_id
  `;
  const forkState = detectLegacyForkMigrations(
    rows.map((row) => ({ id: row.migration_id, name: row.name })),
  );
  if (forkState === undefined) return [];
  if (forkState === "invalid") {
    return yield* new Migrator.MigrationError({
      kind: "BadState",
      message:
        "Cannot upgrade fork database with unexpected migrations after 177_ThreadWorkspaceState.",
    });
  }

  const executed: Array<readonly [number, string]> = [];

  // Each upstream 177..185 step runs in its own transaction to avoid autocommit fsync storms
  // (e.g. 181) and keep multi-statement DDL/backfills atomic (e.g. 183) across crashes.
  const migration177 = yield* Effect.promise(
    () => import("./Migrations/177_ProviderAutoUpdateReleases.ts"),
  );
  const ran177 = yield* sql.withTransaction(
    Effect.gen(function* () {
      if (yield* tableExists(sql, "provider_auto_update_releases")) return false;
      yield* migration177.default;
      return true;
    }),
  );
  if (ran177) executed.push([177, "ProviderAutoUpdateReleases"]);

  const migration178 = yield* Effect.promise(
    () => import("./Migrations/178_ScheduledTaskCreatedFrom.ts"),
  );
  const ran178 = yield* sql.withTransaction(
    Effect.gen(function* () {
      if (yield* columnExists(sql, "scheduled_tasks", "created_from_json")) return false;
      yield* migration178.default;
      return true;
    }),
  );
  if (ran178) executed.push([178, "ScheduledTaskCreatedFrom"]);

  const migration179 = yield* Effect.promise(
    () => import("./Migrations/179_ContextHandoffWindowIndex.ts"),
  );
  const ran179 = yield* sql.withTransaction(
    Effect.gen(function* () {
      if (yield* indexExists(sql, "orchestration_v2_projection_context_handoffs_window_idx")) {
        return false;
      }
      yield* migration179.default;
      return true;
    }),
  );
  if (ran179) executed.push([179, "ContextHandoffWindowIndex"]);

  const migration180 = yield* Effect.promise(
    () => import("./Migrations/180_ScopedMessageSearchThreadTriggers.ts"),
  );
  const ran180 = yield* sql.withTransaction(
    Effect.gen(function* () {
      if (forkState.hasFork183 && (yield* hasScopedMessageSearchTriggers(sql))) return false;
      yield* migration180.default;
      return true;
    }),
  );
  if (ran180) executed.push([180, "ScopedMessageSearchThreadTriggers"]);

  const migration181 = yield* Effect.promise(
    () => import("./Migrations/181_RefreshEscapeSearchText.ts"),
  );
  yield* sql.withTransaction(migration181.default);
  executed.push([181, "RefreshEscapeSearchText"]);

  const migration182 = yield* Effect.promise(
    () => import("./Migrations/182_WorkflowStepMessage.ts"),
  );
  const ran182 = yield* sql.withTransaction(
    Effect.gen(function* () {
      if (yield* columnExists(sql, "workflow_steps", "message_id")) return false;
      yield* migration182.default;
      return true;
    }),
  );
  if (ran182) executed.push([182, "WorkflowStepMessage"]);

  const migration183 = yield* Effect.promise(
    () => import("./Migrations/183_DeletedThreadCleanupClaims.ts"),
  );
  const ran183 = yield* sql.withTransaction(
    Effect.gen(function* () {
      const hasColumn = yield* columnExists(
        sql,
        "orchestration_v2_effect_outbox",
        "deleted_thread_cleanup",
      );
      if (!hasColumn) {
        yield* migration183.default;
        return true;
      }
      if (yield* indexExists(sql, "orchestration_v2_effect_outbox_claim_live_idx")) {
        return false;
      }
      yield* sql`
        UPDATE orchestration_v2_effect_outbox
        SET deleted_thread_cleanup = 1
        WHERE status IN ('pending', 'running')
          AND effect_type IN (
            'scheduled-tasks.cleanup', 'terminal.cleanup', 'preview.cleanup',
            'attachment.cleanup', 'thread-content.purge'
          )
          AND EXISTS (
            SELECT 1 FROM orchestration_v2_effect_outbox AS purge
            WHERE purge.thread_id = orchestration_v2_effect_outbox.thread_id
              AND purge.status IN ('pending', 'running')
              AND purge.effect_type = 'thread-content.purge'
          )
      `;
      yield* sql`
        CREATE INDEX IF NOT EXISTS orchestration_v2_effect_outbox_claim_live_idx
        ON orchestration_v2_effect_outbox(status, available_at, created_at, effect_id)
        WHERE status = 'pending' AND deleted_thread_cleanup = 0
      `;
      return true;
    }),
  );
  if (ran183) executed.push([183, "DeletedThreadCleanupClaims"]);

  const migration184 = yield* Effect.promise(
    () => import("./Migrations/184_LatestAuthoredMessageIndex.ts"),
  );
  const ran184 = yield* sql.withTransaction(
    Effect.gen(function* () {
      if (yield* indexExists(sql, "orchestration_v2_projection_messages_latest_authored_idx")) {
        return false;
      }
      yield* migration184.default;
      return true;
    }),
  );
  if (ran184) executed.push([184, "LatestAuthoredMessageIndex"]);

  const migration185 = yield* Effect.promise(
    () => import("./Migrations/185_FewerEventIndexWrites.ts"),
  );
  const ran185 = yield* sql.withTransaction(
    Effect.gen(function* () {
      if (yield* hasPartialCommandIdIndexOnly(sql)) return false;
      yield* migration185.default;
      return true;
    }),
  );
  if (ran185) executed.push([185, "FewerEventIndexWrites"]);

  yield* sql.withTransaction(
    Effect.gen(function* () {
      yield* sql`
        DELETE FROM effect_sql_migrations
        WHERE migration_id BETWEEN ${FIRST_FORK_MIGRATION_ID} AND ${LAST_FORK_MIGRATION_ID}
      `;
      yield* Effect.forEach(
        UPSTREAM_177_TO_185,
        ([id, name]) => sql`
          INSERT INTO effect_sql_migrations (migration_id, name)
          VALUES (${id}, ${name})
        `,
        { discard: true },
      );
    }),
  );

  return executed;
});
