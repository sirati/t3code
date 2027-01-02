import { assert, describe, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import { runServicePreflight } from "../cloud/servicePreflight.ts";
import { SERVICE_LAUNCHER_PROTOCOL } from "../cloud/serviceProtocol.ts";
import { recreateMessageSearchTriggers } from "../orchestration-v2/messageSearchIndex.ts";
import { resumingMessageCondition } from "../orchestration-v2/resumingMessage.ts";
import {
  BUILD_MIGRATION_HEAD,
  checkDatabaseFile,
  checkMigrationHistory,
  checkMigrations,
  migrationManifest,
  runMigrations,
} from "./Migrations.ts";
import { reconciledForkMigrationHistory } from "./reconcileForkMigrations.ts";

const LEGACY_FORK_ENTRIES: ReadonlyArray<readonly [number, string]> = [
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

const LEGACY_FORK_ROUND2_ENTRIES: ReadonlyArray<readonly [number, string]> = [
  [192, "ThreadWorkspaceState"],
  [193, "AuthSessionWorkspaceProfile"],
  [194, "ThreadWorkspaceSentFrom"],
  [195, "PruneSubthreadWorkspaceStates"],
  [196, "ReconcileWorkspaceStateWithGlobalThreads"],
  [197, "NormalizeLegacyImplicitJobForks"],
];

const UPSTREAM_1_TO_176 = migrationManifest
  .filter(([id]) => id <= 176)
  .map(([id, name]) => ({ id, name }));

const UPSTREAM_1_TO_191 = migrationManifest
  .filter(([id]) => id <= 191)
  .map(([id, name]) => ({ id, name }));

const readHistory = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly migration_id: number; readonly name: string }>`
    SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id
  `;
  return rows.map((row) => [row.migration_id, row.name] as const);
});

const applyForkSchemaAndHistory = (forkIds: ReadonlyArray<number>) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const included = new Set(forkIds);

    if (included.has(177)) {
      yield* sql`
        CREATE TABLE IF NOT EXISTS thread_workspace_state (
          thread_id TEXT NOT NULL,
          workspace_id TEXT NOT NULL,
          seen_at TEXT NOT NULL,
          last_sent_at TEXT,
          settled_at TEXT,
          archived_at TEXT,
          pinned_at TEXT,
          group_json TEXT,
          PRIMARY KEY (thread_id, workspace_id)
        )
      `;
      yield* sql`
        CREATE INDEX IF NOT EXISTS idx_thread_workspace_state_workspace_id
        ON thread_workspace_state (workspace_id)
      `;
      yield* sql`
        CREATE INDEX IF NOT EXISTS idx_thread_workspace_state_thread_id
        ON thread_workspace_state (thread_id)
      `;
    }

    if (included.has(178)) {
      yield* sql`ALTER TABLE auth_sessions ADD COLUMN workspace_profile_id TEXT`;
      yield* sql`ALTER TABLE auth_connect_devices ADD COLUMN workspace_profile_id TEXT`;
    }

    if (included.has(179)) {
      yield* sql`ALTER TABLE thread_workspace_state ADD COLUMN sent_from_workspace_id TEXT`;
    }

    if (included.has(183)) {
      yield* recreateMessageSearchTriggers(sql);
    }

    if (included.has(184)) {
      yield* sql`DROP INDEX IF EXISTS idx_orch_events_stream_sequence`;
      yield* sql`DROP INDEX IF EXISTS idx_orch_events_command_id`;
      yield* sql`
        CREATE INDEX IF NOT EXISTS idx_orch_events_command_id
        ON orchestration_events(command_id)
        WHERE command_id IS NOT NULL
      `;
    }

    if (included.has(185)) {
      yield* sql.unsafe(`
        CREATE INDEX IF NOT EXISTS orchestration_v2_projection_messages_resuming_idx
        ON orchestration_v2_projection_messages(thread_id, updated_at DESC, message_id DESC)
        WHERE role = 'user' AND ${resumingMessageCondition("payload_json")}
      `);
    }

    yield* Effect.forEach(
      LEGACY_FORK_ENTRIES.filter(([id]) => included.has(id)),
      ([id, name]) => sql`
        INSERT INTO effect_sql_migrations (migration_id, name)
        VALUES (${id}, ${name})
      `,
      { discard: true },
    );
  });

const applyRound2ForkSchemaAndHistory = (forkIds: ReadonlyArray<number>) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const included = new Set(forkIds);

    if (included.has(192)) {
      yield* sql`
        CREATE TABLE IF NOT EXISTS thread_workspace_state (
          thread_id TEXT NOT NULL,
          workspace_id TEXT NOT NULL,
          seen_at TEXT NOT NULL,
          last_sent_at TEXT,
          settled_at TEXT,
          archived_at TEXT,
          pinned_at TEXT,
          group_json TEXT,
          PRIMARY KEY (thread_id, workspace_id)
        )
      `;
      yield* sql`
        CREATE INDEX IF NOT EXISTS idx_thread_workspace_state_workspace_id
        ON thread_workspace_state (workspace_id)
      `;
      yield* sql`
        CREATE INDEX IF NOT EXISTS idx_thread_workspace_state_thread_id
        ON thread_workspace_state (thread_id)
      `;
    }

    if (included.has(193)) {
      yield* sql`ALTER TABLE auth_sessions ADD COLUMN workspace_profile_id TEXT`;
      yield* sql`ALTER TABLE auth_connect_devices ADD COLUMN workspace_profile_id TEXT`;
    }

    if (included.has(194)) {
      yield* sql`ALTER TABLE thread_workspace_state ADD COLUMN sent_from_workspace_id TEXT`;
    }

    yield* Effect.forEach(
      LEGACY_FORK_ROUND2_ENTRIES.filter(([id]) => included.has(id)),
      ([id, name]) => sql`
        INSERT INTO effect_sql_migrations (migration_id, name)
        VALUES (${id}, ${name})
      `,
      { discard: true },
    );
  });

const assertUpstream192To193Schema = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const indexes = yield* sql<{ readonly name: string; readonly sql: string | null }>`
    SELECT name, sql FROM sqlite_master WHERE type = 'index'
  `;
  const indexMap = new Map(indexes.map((row) => [row.name, row.sql]));
  assert.include(
    indexMap.get("orchestration_v2_projection_runs_thread_instance_idx") ?? "",
    "(completed_at IS NULL) DESC, completed_at DESC, ordinal DESC, run_id DESC",
  );
  assert.isFalse(indexMap.has("orchestration_v2_projection_turn_items_thread_ordinal_idx"));
  assert.isFalse(indexMap.has("orchestration_v2_projection_turn_items_run_ordinal_idx"));
  assert.isFalse(indexMap.has("orchestration_v2_projection_turn_items_thread_run_idx"));
  assert.isFalse(indexMap.has("orchestration_v2_projection_turn_items_active_run_idx"));
  assert.isFalse(indexMap.has("orchestration_v2_projection_turn_items_recovery_idx"));

  const triggers = yield* sql<{ readonly name: string; readonly sql: string }>`
    SELECT name, sql FROM sqlite_master
    WHERE type = 'trigger'
      AND name IN (
        'orchestration_v2_thread_item_counts_run_insert',
        'orchestration_v2_thread_item_counts_run_delete'
      )
  `;
  const triggerMap = new Map(triggers.map((row) => [row.name, row.sql]));
  assert.include(
    triggerMap.get("orchestration_v2_thread_item_counts_run_insert") ?? "",
    "WHERE inline_work_output >= 0 AND run_id = new.run_id",
  );
  assert.include(
    triggerMap.get("orchestration_v2_thread_item_counts_run_delete") ?? "",
    "WHERE item.inline_work_output >= 0 AND item.run_id = old.run_id",
  );
});

const assertUpstream177To191Schema = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const tables = yield* sql<{ readonly name: string }>`
    SELECT name FROM sqlite_master WHERE type = 'table'
  `;
  const tableNames = new Set(tables.map((row) => row.name));
  assert.isTrue(tableNames.has("provider_auto_update_releases"));
  assert.isTrue(tableNames.has("launch_notices"));

  const scheduledTaskCols = yield* sql<{ readonly name: string }>`
    PRAGMA table_info(scheduled_tasks)
  `;
  assert.isTrue(scheduledTaskCols.some((col) => col.name === "created_from_json"));

  const workflowStepCols = yield* sql<{ readonly name: string }>`
    PRAGMA table_info(workflow_steps)
  `;
  assert.isTrue(workflowStepCols.some((col) => col.name === "message_id"));

  const outboxCols = yield* sql<{ readonly name: string }>`
    PRAGMA table_info(orchestration_v2_effect_outbox)
  `;
  assert.isTrue(outboxCols.some((col) => col.name === "deleted_thread_cleanup"));

  const indexes = yield* sql<{ readonly name: string; readonly sql: string | null }>`
    SELECT name, sql FROM sqlite_master WHERE type = 'index'
  `;
  const indexMap = new Map(indexes.map((row) => [row.name, row.sql]));
  assert.isTrue(indexMap.has("orchestration_v2_projection_context_handoffs_window_idx"));
  assert.isTrue(indexMap.has("orchestration_v2_effect_outbox_claim_live_idx"));
  assert.isTrue(indexMap.has("orchestration_v2_projection_messages_latest_authored_idx"));
  assert.isFalse(indexMap.has("idx_orch_events_stream_sequence"));
  assert.include(indexMap.get("idx_orch_events_command_id") ?? "", "WHERE command_id IS NOT NULL");
  assert.isTrue(indexMap.has("orchestration_v2_projection_messages_resuming_idx"));
  assert.isTrue(indexMap.has("orchestration_v2_projection_subagents_running_native_idx"));
  assert.isTrue(indexMap.has("orchestration_v2_projection_subagents_id_thread_idx"));

  const triggerRows = yield* sql<{ readonly sql: string }>`
    SELECT sql FROM sqlite_master
    WHERE type = 'trigger' AND name = 'orchestration_v2_message_search_thread_exclude'
  `;
  assert.include(
    triggerRows[0]?.sql ?? "",
    "AFTER UPDATE OF deleted_at, archived_at, payload_json",
  );

  yield* assertUpstream192To193Schema;
});

describe("reconciledForkMigrationHistory & checkMigrationHistory", () => {
  it("leaves clean, <=176, and canonical upstream histories unchanged", () => {
    assert.deepStrictEqual(reconciledForkMigrationHistory([]), []);
    assert.deepStrictEqual(reconciledForkMigrationHistory(UPSTREAM_1_TO_176), UPSTREAM_1_TO_176);

    const canonical = migrationManifest.map(([id, name]) => ({ id, name }));
    assert.strictEqual(reconciledForkMigrationHistory(canonical), canonical);

    const check = checkMigrationHistory(canonical);
    assert.isUndefined(check.reason);
    assert.strictEqual(check.latest, BUILD_MIGRATION_HEAD);
    assert.isFalse(check.forkReconcile);
    assert.isFalse(check.preview);
  });

  it("projects full and partial fork 177..185 histories and respects throughId < 177", () => {
    const fullFork = [
      ...UPSTREAM_1_TO_176,
      ...LEGACY_FORK_ENTRIES.map(([id, name]) => ({ id, name })),
    ];

    const checkFull = checkMigrationHistory(fullFork);
    assert.isUndefined(checkFull.reason);
    assert.strictEqual(checkFull.latest, 185);
    assert.isTrue(checkFull.forkReconcile);
    assert.isFalse(checkFull.preview);

    // throughId < 177 skips fork reconciliation so partial targets below 177 do not trigger it.
    const checkBelow177 = checkMigrationHistory(fullFork, 176);
    assert.isUndefined(checkBelow177.reason);
    assert.strictEqual(checkBelow177.latest, 185);
    assert.isFalse(checkBelow177.forkReconcile);
    assert.strictEqual(checkBelow177.history, fullFork);

    for (const ids of [
      [177],
      [177, 178, 179, 180, 182],
      [177, 178, 179, 180, 181, 182],
      [177, 178, 179, 180, 181, 182, 183, 184],
    ]) {
      const subset = [
        ...UPSTREAM_1_TO_176,
        ...LEGACY_FORK_ENTRIES.filter(([id]) => ids.includes(id)).map(([id, name]) => ({
          id,
          name,
        })),
      ];
      const checkSubset = checkMigrationHistory(subset);
      assert.isUndefined(checkSubset.reason);
      assert.strictEqual(checkSubset.latest, 185);
      assert.isTrue(checkSubset.forkReconcile);
    }
  });

  it("rejects unexpected migrations after 177_ThreadWorkspaceState", () => {
    const unexpectedAfterFork = [
      ...UPSTREAM_1_TO_176,
      { id: 177, name: "ThreadWorkspaceState" },
      { id: 178, name: "UnexpectedForkMigration" },
    ];
    assert.isNull(reconciledForkMigrationHistory(unexpectedAfterFork));
    const checkUnexpected = checkMigrationHistory(unexpectedAfterFork);
    assert.include(
      checkUnexpected.reason ?? "",
      "unexpected migrations after 177_ThreadWorkspaceState",
    );

    const beyond185 = [
      ...UPSTREAM_1_TO_176,
      ...LEGACY_FORK_ENTRIES.map(([id, name]) => ({ id, name })),
      { id: 186, name: "ResumingMessageIndex" },
    ];
    assert.isNull(reconciledForkMigrationHistory(beyond185));
    const checkBeyond185 = checkMigrationHistory(beyond185);
    assert.include(
      checkBeyond185.reason ?? "",
      "unexpected migrations after 177_ThreadWorkspaceState",
    );
  });

  it("projects Round 2 fork 192..197 and contiguous prefixes, and respects throughId < 192", () => {
    for (const prefixLen of [1, 2, 3, 4, 5, 6]) {
      const subset = [
        ...UPSTREAM_1_TO_191,
        ...LEGACY_FORK_ROUND2_ENTRIES.slice(0, prefixLen).map(([id, name]) => ({ id, name })),
      ];

      const check = checkMigrationHistory(subset);
      assert.isUndefined(check.reason);
      assert.strictEqual(check.latest, 193);
      assert.isTrue(check.forkReconcile);
      assert.isFalse(check.preview);
      assert.deepStrictEqual(check.history?.slice(-2), [
        { id: 192, name: "RunInstanceExecutionOrder" },
        { id: 193, name: "FewerTurnItemIndexes" },
      ]);
    }

    const fullRound2 = [
      ...UPSTREAM_1_TO_191,
      ...LEGACY_FORK_ROUND2_ENTRIES.map(([id, name]) => ({ id, name })),
    ];

    const checkAt192 = checkMigrationHistory(fullRound2, 192);
    assert.isUndefined(checkAt192.reason);
    assert.strictEqual(checkAt192.latest, 193);
    assert.isTrue(checkAt192.forkReconcile);

    const checkBelow192 = checkMigrationHistory(fullRound2, 191);
    assert.isUndefined(checkBelow192.reason);
    assert.strictEqual(checkBelow192.latest, 197);
    assert.isFalse(checkBelow192.forkReconcile);
    assert.strictEqual(checkBelow192.history, fullRound2);
  });

  it("rejects invalid Round 2 fork histories and genuinely unknown or mismatched migrations", () => {
    const nonContiguous = [
      ...UPSTREAM_1_TO_191,
      { id: 192, name: "ThreadWorkspaceState" },
      { id: 194, name: "ThreadWorkspaceSentFrom" },
    ];
    assert.isNull(reconciledForkMigrationHistory(nonContiguous));
    assert.include(
      checkMigrationHistory(nonContiguous).reason ?? "",
      "unexpected migrations after 192_ThreadWorkspaceState",
    );

    const mismatchedRound2 = [
      ...UPSTREAM_1_TO_191,
      { id: 192, name: "ThreadWorkspaceState" },
      { id: 193, name: "UnexpectedRound2Migration" },
    ];
    assert.isNull(reconciledForkMigrationHistory(mismatchedRound2));
    assert.include(
      checkMigrationHistory(mismatchedRound2).reason ?? "",
      "unexpected migrations after 192_ThreadWorkspaceState",
    );

    const futureId = BUILD_MIGRATION_HEAD + 1;
    const beyond197 = [
      ...UPSTREAM_1_TO_191,
      ...LEGACY_FORK_ROUND2_ENTRIES.map(([id, name]) => ({ id, name })),
      { id: 198, name: "UnknownFuture" },
    ];
    assert.isNull(reconciledForkMigrationHistory(beyond197));
    assert.include(
      checkMigrationHistory(beyond197).reason ?? "",
      "unexpected migrations after 192_ThreadWorkspaceState",
    );
    const beyondHead = [
      ...UPSTREAM_1_TO_191,
      ...LEGACY_FORK_ROUND2_ENTRIES.map(([id, name]) => ({ id, name })),
      { id: futureId, name: "UnknownFuture" },
    ];
    assert.include(
      checkMigrationHistory(beyondHead, 191).reason ?? "",
      `${futureId}_UnknownFuture`,
    );

    const unknownAfterCanonical = [
      ...migrationManifest.map(([id, name]) => ({ id, name })),
      { id: futureId, name: "UnknownFuture" },
    ];
    assert.strictEqual(
      reconciledForkMigrationHistory(unknownAfterCanonical),
      unknownAfterCanonical,
    );
    assert.include(
      checkMigrationHistory(unknownAfterCanonical).reason ?? "",
      `${futureId}_UnknownFuture`,
    );

    const mismatched192 = [...UPSTREAM_1_TO_191, { id: 192, name: "DifferentMigration" }];
    assert.strictEqual(reconciledForkMigrationHistory(mismatched192), mismatched192);
    assert.include(
      checkMigrationHistory(mismatched192).reason ?? "",
      "192_RunInstanceExecutionOrder (recorded: DifferentMigration)",
    );

    const missing191BeforeRound2 = [
      ...UPSTREAM_1_TO_191.filter((row) => row.id !== 191),
      ...LEGACY_FORK_ROUND2_ENTRIES.map(([id, name]) => ({ id, name })),
    ];
    assert.include(
      checkMigrationHistory(missing191BeforeRound2).reason ?? "",
      "191_SubagentThreadIndex (recorded: nothing)",
    );
  });
});

describe("reconcileForkMigrations", () => {
  it.effect(
    "upgrades a full fork 177..185 on-disk DB, preserves fork data, passes read-only preflight before and after, and is idempotent",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-fork-reconcile-" });
          const dbPath = path.join(dir, "statev2.sqlite");

          yield* Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            yield* runMigrations({ toMigrationInclusive: 176 });
            yield* applyForkSchemaAndHistory([177, 178, 179, 180, 181, 182, 183, 184, 185]);

            yield* sql`
              INSERT INTO orchestration_v2_projection_threads (
                thread_id, project_id, title, default_provider, runtime_mode,
                interaction_mode, created_at, updated_at, payload_json
              ) VALUES (
                'thread-ws-1', 'proj-1', 'Workspace thread', 'claudeAgent', 'auto',
                'default', '2026-12-01T00:00:00.000Z', '2026-12-01T01:00:00.000Z', '{}'
              )
            `;
            yield* sql`
              INSERT INTO thread_workspace_state (
                thread_id, workspace_id, seen_at, last_sent_at, settled_at,
                archived_at, pinned_at, group_json, sent_from_workspace_id
              ) VALUES (
                'thread-ws-1', 'ws-main', '2026-12-01T00:00:00.000Z',
                '2026-12-01T01:00:00.000Z', NULL, NULL, NULL, '{"id":"g1"}', 'ws-origin'
              )
            `;
            yield* sql`
              INSERT INTO auth_sessions (
                session_id, subject, scopes, method, issued_at, expires_at, workspace_profile_id
              ) VALUES (
                'sess-1', 'user-1', '["owner"]', 'token',
                '2026-12-01T00:00:00.000Z', '2027-01-01T00:00:00.000Z', 'ws-profile-1'
              )
            `;
            yield* sql`
              INSERT INTO auth_connect_devices (
                proof_key_thumbprint, client_json, approved_at, workspace_profile_id
              ) VALUES (
                'thumb-1', '{}', '2026-12-01T00:00:00.000Z', 'ws-profile-2'
              )
            `;
            yield* sql`
              INSERT INTO orchestration_v2_effect_outbox (
                effect_id, command_id, thread_id, effect_type, payload_json,
                status, available_at, created_at, updated_at
              ) VALUES
                ('eff-purge', 'cmd-1', 'thread-del', 'thread-content.purge', '{}', 'pending', '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z'),
                ('eff-term', 'cmd-1', 'thread-del', 'terminal.cleanup', '{}', 'pending', '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z'),
                ('eff-live', 'cmd-2', 'thread-live', 'terminal.cleanup', '{}', 'pending', '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z')
            `;
            yield* sql`
              INSERT INTO orchestration_v2_projection_messages (
                message_id, thread_id, role, streaming, created_at, updated_at, payload_json, search_text
              ) VALUES (
                'msg-esc', 'thread-ws-1', 'user', 0,
                '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z',
                ${JSON.stringify({ text: "Look at \\_escaped\\_ text" })}, NULL
              )
            `;
          }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: dbPath })));

          // Read-only checks pass before migration runs.
          yield* checkDatabaseFile(dbPath);
          const preflightBefore = runServicePreflight({
            databasePath: dbPath,
            launcherProtocol: SERVICE_LAUNCHER_PROTOCOL,
          });
          assert.strictEqual(preflightBefore.status, "ready");

          // Full upgrade through 191.
          yield* Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const executed = yield* runMigrations();
            const executedIds = executed.map(([id]) => id);
            // Fork 183 & 184 already applied matching triggers and partial command_id index.
            assert.notInclude(executedIds, 180);
            assert.notInclude(executedIds, 185);
            assert.includeMembers(
              executedIds,
              [
                177, 178, 179, 181, 182, 183, 184, 186, 187, 188, 189, 190, 191, 192, 193, 194, 195,
                196, 197, 198,
              ],
            );

            assert.deepStrictEqual(yield* readHistory, migrationManifest);
            yield* assertUpstream177To191Schema;

            // Verify fork tables, columns, and seeded rows are untouched.
            assert.deepStrictEqual(
              yield* sql`
                SELECT thread_id, workspace_id, group_json, sent_from_workspace_id
                FROM thread_workspace_state
              `,
              [
                {
                  thread_id: "thread-ws-1",
                  workspace_id: "ws-main",
                  group_json: '{"id":"g1"}',
                  sent_from_workspace_id: "ws-origin",
                },
              ],
            );
            assert.deepStrictEqual(
              yield* sql`SELECT session_id, workspace_profile_id FROM auth_sessions`,
              [{ session_id: "sess-1", workspace_profile_id: "ws-profile-1" }],
            );
            assert.deepStrictEqual(
              yield* sql`SELECT proof_key_thumbprint, workspace_profile_id FROM auth_connect_devices`,
              [{ proof_key_thumbprint: "thumb-1", workspace_profile_id: "ws-profile-2" }],
            );

            // Verify 183 backfill and 181 search text refresh ran.
            assert.deepStrictEqual(
              yield* sql`
                SELECT effect_id, deleted_thread_cleanup
                FROM orchestration_v2_effect_outbox
                ORDER BY effect_id
              `,
              [
                { effect_id: "eff-live", deleted_thread_cleanup: 0 },
                { effect_id: "eff-purge", deleted_thread_cleanup: 1 },
                { effect_id: "eff-term", deleted_thread_cleanup: 1 },
              ],
            );
            assert.deepStrictEqual(
              yield* sql`
                SELECT search_text FROM orchestration_v2_projection_messages WHERE message_id = 'msg-esc'
              `,
              [{ search_text: "Look at _escaped_ text" }],
            );

            // Second startup is a 0-migration no-op, even read-only.
            assert.deepStrictEqual(yield* runMigrations(), []);
            yield* sql`PRAGMA query_only = ON`;
            assert.deepStrictEqual(yield* runMigrations(), []);
          }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: dbPath })));

          // Read-only checks pass after migration runs.
          yield* checkDatabaseFile(dbPath);
          const preflightAfter = runServicePreflight({
            databasePath: dbPath,
            launcherProtocol: SERVICE_LAUNCHER_PROTOCOL,
          });
          assert.strictEqual(preflightAfter.status, "ready");
        }),
      ).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "upgrades partial fork histories (177..182, 177..184, workspaces-only 177..180+182)",
    () =>
      Effect.forEach(
        [
          {
            ids: [177, 178, 179, 180, 181, 182],
            expectSkipped: [] as ReadonlyArray<number>,
          },
          {
            ids: [177, 178, 179, 180, 181, 182, 183, 184],
            expectSkipped: [180, 185] as ReadonlyArray<number>,
          },
          {
            ids: [177, 178, 179, 180, 182],
            expectSkipped: [] as ReadonlyArray<number>,
          },
        ],
        ({ ids, expectSkipped }) =>
          Effect.gen(function* () {
            yield* runMigrations({ toMigrationInclusive: 176 });
            yield* applyForkSchemaAndHistory(ids);

            const check = yield* checkMigrations();
            assert.strictEqual(check.latest, 185);
            assert.isTrue(check.forkReconcile);

            const executed = yield* runMigrations();
            const executedIds = executed.map(([id]) => id);
            for (const skippedId of expectSkipped) {
              assert.notInclude(executedIds, skippedId);
            }
            if (expectSkipped.length === 0) {
              assert.includeMembers(
                executedIds,
                [177, 178, 179, 180, 181, 182, 183, 184, 185, 186, 191],
              );
            }

            assert.deepStrictEqual(yield* readHistory, migrationManifest);
            yield* assertUpstream177To191Schema;
            assert.deepStrictEqual(yield* runMigrations(), []);
          }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
        { discard: true },
      ),
  );

  it.effect(
    "does not fast-path skip 185 unless both stream_sequence is absent and command_id is partial",
    () =>
      Effect.forEach(
        ["unfiltered-command-id", "stream-sequence-still-present"] as const,
        (mode) =>
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            yield* runMigrations({ toMigrationInclusive: 176 });
            yield* applyForkSchemaAndHistory([177, 178, 179, 180, 181, 182, 183, 184, 185]);

            if (mode === "unfiltered-command-id") {
              // idx_orch_events_stream_sequence is absent, but command_id lacks WHERE clause.
              yield* sql`DROP INDEX IF EXISTS idx_orch_events_command_id`;
              yield* sql`CREATE INDEX idx_orch_events_command_id ON orchestration_events(command_id)`;
            } else {
              // command_id is partial, but legacy stream_sequence index is still present.
              yield* sql`
              CREATE INDEX idx_orch_events_stream_sequence
              ON orchestration_events(stream_id, sequence)
            `;
            }

            const executed = yield* runMigrations();
            assert.include(
              executed.map(([id]) => id),
              185,
            );
            yield* assertUpstream177To191Schema;
          }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
        { discard: true },
      ),
  );

  it.effect(
    "recovers cleanly if upstream 177/178/182/183 DDL was partially applied before crash",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations({ toMigrationInclusive: 176 });
        yield* applyForkSchemaAndHistory([177, 178, 179, 180, 181, 182]);

        // Simulate an interrupted reconciliation after 177, 178, 182, and partial 183 column.
        yield* sql`
        CREATE TABLE provider_auto_update_releases (
          installation TEXT PRIMARY KEY,
          version TEXT NOT NULL,
          install_at INTEGER NOT NULL,
          attempts INTEGER NOT NULL
        )
      `;
        yield* sql`ALTER TABLE scheduled_tasks ADD COLUMN created_from_json TEXT`;
        yield* sql`ALTER TABLE workflow_steps ADD COLUMN message_id TEXT`;
        yield* sql`
        ALTER TABLE orchestration_v2_effect_outbox
        ADD COLUMN deleted_thread_cleanup INTEGER NOT NULL DEFAULT 0
      `;

        yield* runMigrations();
        assert.deepStrictEqual(yield* readHistory, migrationManifest);
        yield* assertUpstream177To191Schema;
        assert.deepStrictEqual(yield* runMigrations(), []);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("leaves clean fresh DBs and canonical upstream 177..191 DBs untouched", () =>
    Effect.gen(function* () {
      // Fresh DB
      const executedFresh = yield* runMigrations();
      assert.deepStrictEqual(executedFresh, migrationManifest);

      // Canonical DB
      const check = yield* checkMigrations();
      assert.strictEqual(check.latest, BUILD_MIGRATION_HEAD);
      assert.isFalse(check.forkReconcile);
      assert.isFalse(check.preview);
      assert.deepStrictEqual(yield* runMigrations(), []);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("refuses fork DBs with unexpected later migrations during runMigrations", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 176 });
      yield* applyForkSchemaAndHistory([177]);
      yield* sql`
        INSERT INTO effect_sql_migrations (migration_id, name)
        VALUES (178, 'UnexpectedMigration')
      `;
      const exit = yield* Effect.exit(runMigrations());
      assert.isTrue(Exit.isFailure(exit));
      assert.include(String(exit), "unexpected migrations after 177_ThreadWorkspaceState");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "upgrades Round 2 fork DBs (1..196 and 1..197 with retired 197), preserves fork data, passes read-only preflight before and after, and is idempotent",
    () =>
      Effect.forEach(
        [
          [192, 193, 194, 195, 196],
          [192, 193, 194, 195, 196, 197],
        ] as const,
        (round2Ids) =>
          Effect.scoped(
            Effect.gen(function* () {
              const fs = yield* FileSystem.FileSystem;
              const path = yield* Path.Path;
              const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-fork-r2-reconcile-" });
              const dbPath = path.join(dir, "statev2.sqlite");

              yield* Effect.gen(function* () {
                const sql = yield* SqlClient.SqlClient;
                yield* runMigrations({ toMigrationInclusive: 191 });
                yield* applyRound2ForkSchemaAndHistory(round2Ids);

                yield* sql`
                  INSERT INTO orchestration_v2_projection_threads (
                    thread_id, project_id, title, default_provider, runtime_mode,
                    interaction_mode, created_at, updated_at, payload_json
                  ) VALUES (
                    'thread-r2-1', 'proj-1', 'Round 2 workspace thread', 'claudeAgent', 'auto',
                    'default', '2026-12-30T00:00:00.000Z', '2026-12-30T01:00:00.000Z', '{}'
                  )
                `;
                yield* sql`
                  INSERT INTO thread_workspace_state (
                    thread_id, workspace_id, seen_at, last_sent_at, settled_at,
                    archived_at, pinned_at, group_json, sent_from_workspace_id
                  ) VALUES (
                    'thread-r2-1', 'ws-main', '2026-12-30T00:00:00.000Z',
                    '2026-12-30T01:00:00.000Z', NULL, NULL, NULL, '{"id":"g2"}', 'ws-origin'
                  )
                `;
                yield* sql`
                  INSERT INTO auth_sessions (
                    session_id, subject, scopes, method, issued_at, expires_at, workspace_profile_id
                  ) VALUES (
                    'sess-r2', 'user-1', '["owner"]', 'token',
                    '2026-12-30T00:00:00.000Z', '2027-01-30T00:00:00.000Z', 'ws-profile-r2'
                  )
                `;
                yield* sql`
                  INSERT INTO auth_connect_devices (
                    proof_key_thumbprint, client_json, approved_at, workspace_profile_id
                  ) VALUES (
                    'thumb-r2', '{}', '2026-12-30T00:00:00.000Z', 'ws-profile-r2-dev'
                  )
                `;
              }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: dbPath })));

              // Read-only checks pass before migration runs even when BUILD_MIGRATION_HEAD is 193.
              yield* checkDatabaseFile(dbPath);
              const preflightBefore = runServicePreflight({
                databasePath: dbPath,
                launcherProtocol: SERVICE_LAUNCHER_PROTOCOL,
              });
              assert.strictEqual(preflightBefore.status, "ready");

              yield* Effect.gen(function* () {
                const sql = yield* SqlClient.SqlClient;
                const checkBefore = yield* checkMigrations();
                assert.strictEqual(checkBefore.latest, 193);
                assert.isTrue(checkBefore.forkReconcile);
                assert.isFalse(checkBefore.preview);

                const executed = yield* runMigrations();
                assert.deepStrictEqual(executed, [
                  [192, "RunInstanceExecutionOrder"],
                  [193, "FewerTurnItemIndexes"],
                  [194, "ThreadWorkspaceState"],
                  [195, "AuthSessionWorkspaceProfile"],
                  [196, "ThreadWorkspaceSentFrom"],
                  [197, "PruneSubthreadWorkspaceStates"],
                  [198, "ReconcileWorkspaceStateWithGlobalThreads"],
                ]);

                assert.deepStrictEqual(yield* readHistory, migrationManifest);
                yield* assertUpstream192To193Schema;

                assert.deepStrictEqual(
                  yield* sql`
                    SELECT thread_id, workspace_id, group_json, sent_from_workspace_id
                    FROM thread_workspace_state
                  `,
                  [
                    {
                      thread_id: "thread-r2-1",
                      workspace_id: "ws-main",
                      group_json: '{"id":"g2"}',
                      sent_from_workspace_id: "ws-origin",
                    },
                  ],
                );
                assert.deepStrictEqual(
                  yield* sql`SELECT session_id, workspace_profile_id FROM auth_sessions`,
                  [{ session_id: "sess-r2", workspace_profile_id: "ws-profile-r2" }],
                );
                assert.deepStrictEqual(
                  yield* sql`
                    SELECT proof_key_thumbprint, workspace_profile_id FROM auth_connect_devices
                  `,
                  [{ proof_key_thumbprint: "thumb-r2", workspace_profile_id: "ws-profile-r2-dev" }],
                );

                // Second startup is a 0-migration no-op, even read-only.
                assert.deepStrictEqual(yield* runMigrations(), []);
                yield* sql`PRAGMA query_only = ON`;
                assert.deepStrictEqual(yield* runMigrations(), []);
              }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: dbPath })));

              yield* checkDatabaseFile(dbPath);
              const preflightAfter = runServicePreflight({
                databasePath: dbPath,
                launcherProtocol: SERVICE_LAUNCHER_PROTOCOL,
              });
              assert.strictEqual(preflightAfter.status, "ready");
            }),
          ),
        { discard: true },
      ).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("recovers cleanly if Round 2 upstream 192/193 DDL already ran before crash", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 191 });
      yield* applyRound2ForkSchemaAndHistory([192, 193, 194, 195, 196, 197]);

      // Simulate an interrupted Round 2 reconciliation after 192 already updated the index.
      yield* sql`DROP INDEX IF EXISTS orchestration_v2_projection_runs_thread_instance_idx`;
      yield* sql`
        CREATE INDEX orchestration_v2_projection_runs_thread_instance_idx
        ON orchestration_v2_projection_runs(
          thread_id, provider_instance_id, (completed_at IS NULL) DESC, completed_at DESC, ordinal DESC, run_id DESC
        )
      `;

      const executed = yield* runMigrations();
      assert.deepStrictEqual(executed, [
        [192, "RunInstanceExecutionOrder"],
        [193, "FewerTurnItemIndexes"],
        [194, "ThreadWorkspaceState"],
        [195, "AuthSessionWorkspaceProfile"],
        [196, "ThreadWorkspaceSentFrom"],
        [197, "PruneSubthreadWorkspaceStates"],
        [198, "ReconcileWorkspaceStateWithGlobalThreads"],
      ]);
      assert.deepStrictEqual(yield* readHistory, migrationManifest);
      yield* assertUpstream192To193Schema;
      assert.deepStrictEqual(yield* runMigrations(), []);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("refuses invalid Round 2 fork DBs during runMigrations without mutating history", () =>
    Effect.forEach(
      [
        {
          seed: [192, 193, 194, 195, 196, 197],
          extra: [198, "UnknownFuture"] as const,
        },
        {
          seed: [192],
          extra: [193, "UnexpectedMigration"] as const,
        },
        {
          seed: [192],
          extra: [194, "ThreadWorkspaceSentFrom"] as const,
        },
      ],
      ({ seed, extra }) =>
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* runMigrations({ toMigrationInclusive: 191 });
          yield* applyRound2ForkSchemaAndHistory(seed);
          yield* sql`
            INSERT INTO effect_sql_migrations (migration_id, name)
            VALUES (${extra[0]}, ${extra[1]})
          `;
          const before = yield* readHistory;
          const exit = yield* Effect.exit(runMigrations());
          assert.isTrue(Exit.isFailure(exit));
          assert.include(String(exit), "unexpected migrations after 192_ThreadWorkspaceState");
          assert.deepStrictEqual(yield* readHistory, before);
        }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
      { discard: true },
    ),
  );
});
