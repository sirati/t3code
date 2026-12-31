import { assert, describe, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as CliError from "effect/cli/CliError";
import * as SqlClient from "effect/sql/SqlClient";
import * as Ref from "effect/Ref";
import * as Logger from "effect/Logger";
import * as Console from "effect/Console";
import * as NodeUtil from "node:util";
import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { serializeAssistantCitation } from "@t3tools/shared/assistantCitations";
import type { DatabaseMigrationProgress as Progress } from "@t3tools/contracts/server";
import {
  databaseMigrationProgress,
  DATABASE_MIGRATION_PROGRESS_MESSAGE,
} from "@t3tools/shared/databaseMigrationLog";
import * as DatabaseMigrationProgress from "./DatabaseMigrationProgress.ts";

import { BUILD_MIGRATION_HEAD, migrationManifest, runMigrations } from "./Migrations.ts";

const v2Migrations = migrationManifest.filter(([id]) => id >= 55);
const newerMigrationId = BUILD_MIGRATION_HEAD + 1;

const history = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly migration_id: number; readonly name: string }>`
    SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id
  `;
  return rows.map((row) => [row.migration_id, row.name] as const);
});

const v2TableCount = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql`
    SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'orchestration_v2_%'
  `;
  return rows.length;
});

describe("runMigrations", () => {
  it.effect("refuses to start when another migration took a V2 id", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 54 });
      yield* sql`
        INSERT INTO effect_sql_migrations (migration_id, name) VALUES (55, 'FutureMainMigration')
      `;
      const before = yield* history;

      assert.deepStrictEqual(yield* runMigrations({ toMigrationInclusive: 54 }), []);
      const exit = yield* Effect.exit(runMigrations());

      assert.isTrue(Exit.isFailure(exit));
      assert.include(String(exit), "55_OrchestrationV2 (recorded: FutureMainMigration)");
      assert.deepStrictEqual(yield* history, before);
      assert.strictEqual(yield* v2TableCount, 0);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("upgrades a database at exactly 54, then rechecks it without a write lock", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 54 });
      const current = yield* Ref.make<Progress | null>(null);
      const steps: Array<Progress | null> = [];
      const loggedSteps: Array<Progress | null> = [];
      let output = "";
      const pretty = Logger.consolePretty({ mode: "tty", colors: false });
      const logger = Logger.make((options) => {
        pretty.log(options);
        if (String(options.message).startsWith(DATABASE_MIGRATION_PROGRESS_MESSAGE)) {
          steps.push(Ref.getUnsafe(current));
          loggedSteps.push(databaseMigrationProgress(output.slice(-4_000)));
        }
      });
      assert.deepStrictEqual(
        yield* runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
          Effect.provide(Logger.layer([logger], { mergeWithExisting: false })),
          Effect.provideService(Console.Console, {
            ...globalThis.console,
            log: (...args) => {
              output += `${NodeUtil.format(...args)}\n`;
            },
          }),
        ),
        v2Migrations,
      );
      assert.deepStrictEqual(
        steps.map((step) => step && { current: step.current, total: step.total }),
        v2Migrations.map((_, index) => ({ current: index + 1, total: v2Migrations.length })),
      );
      assert.isTrue(steps.some((step) => step?.long));
      assert.deepStrictEqual(loggedSteps, steps);
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(
        yield* runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
        ),
        [],
      );
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(yield* history, migrationManifest);
      assert.isAbove(yield* v2TableCount, 0);

      // query_only rejects BEGIN IMMEDIATE, which CLI startup would otherwise take on the live database.
      yield* sql`PRAGMA query_only = ON`;
      assert.deepStrictEqual(yield* runMigrations(), []);
      assert.deepStrictEqual(yield* history, migrationManifest);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("keeps the migrations that finished before a later one failed", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 81 });
      yield* sql`CREATE TABLE orchestration_v2_projection_turn_item_counts (thread_id TEXT)`;

      const current = yield* Ref.make<Progress | null>(null);
      const exit = yield* Effect.exit(
        runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
        ),
      );

      assert.isTrue(Exit.isFailure(exit));
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(
        yield* history,
        migrationManifest.filter(([id]) => id <= 84),
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("rejects unknown migrations but permits a lower partial target", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations();
      assert.deepStrictEqual(yield* runMigrations({ toMigrationInclusive: 55 }), []);
      yield* sql`
        INSERT INTO effect_sql_migrations (migration_id, name)
        VALUES (${newerMigrationId}, 'NewerV2Migration')
      `;

      const failure = yield* Effect.flip(runMigrations());
      assert.equal(failure._tag, "MigrationError");
      assert.include(failure.message, `${newerMigrationId}_NewerV2Migration`);
      assert.equal(CliError.getUserMessage(failure), failure.message);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("seeks one webhook task's claimed deliveries in delivery order", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations();
      const rows = yield* sql<{ readonly detail: string }>`
        EXPLAIN QUERY PLAN
        SELECT delivery_id, task_json, request_json, state FROM scheduled_task_webhook_pending
        WHERE task_id = 'task' AND state IN ('dispatching', 'running', 'completed', 'failed')
        ORDER BY due_at, rowid LIMIT 1
      `;
      const details = rows.map((row) => row.detail);
      assert.isTrue(
        details.some(
          (detail) =>
            detail.includes("idx_webhook_pending_task_due") && detail.includes("task_id=?"),
        ),
        details.join("\n"),
      );
      assert.isFalse(
        details.some((detail) => detail.includes("TEMP B-TREE")),
        details.join("\n"),
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("seeks the provider thread that owns a native id, past malformed payloads", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 163 });
      yield* sql`
        INSERT INTO orchestration_v2_projection_provider_threads
          (provider_thread_id, thread_id, provider, status, updated_at, payload_json, driver, provider_instance_id)
        VALUES
          ('owned', 'thread-a', 'codex', 'idle', '2026-01-01', '{"nativeThreadRef":{"nativeId":"n1"}}', 'codex', 'codex'),
          ('broken', 'thread-b', 'codex', 'idle', '2026-01-01', 'not json', 'codex', 'codex')
      `;
      yield* runMigrations();
      const rows = yield* sql<{ readonly detail: string }>`
        EXPLAIN QUERY PLAN
        SELECT 1 FROM orchestration_v2_projection_provider_threads
        WHERE driver = 'codex'
          AND provider_instance_id = 'codex'
          AND thread_id IS NOT 'thread-c'
          AND (
            CASE
              WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.nativeThreadRef.nativeId')
            END
          ) = 'n1'
        LIMIT 1
      `;
      const details = rows.map((row) => row.detail).join("\n");
      assert.include(details, "orchestration_v2_projection_provider_threads_native_id_idx");
      assert.include(details, "<expr>=?");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("builds the authored and resuming message indexes past a malformed user message", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 183 });
      yield* sql`
        INSERT INTO orchestration_v2_projection_messages
          (message_id, thread_id, role, streaming, created_at, updated_at, payload_json)
        VALUES ('broken', 'thread-a', 'user', 0, '2026-01-01', '2026-01-01', 'not json')
      `;

      yield* runMigrations({ toMigrationInclusive: 186 });

      const indexes = yield* sql`PRAGMA index_list(orchestration_v2_projection_messages)`;
      assert.includeMembers(
        indexes.map((index) => index.name),
        [
          "orchestration_v2_projection_messages_latest_authored_idx",
          "orchestration_v2_projection_messages_resuming_idx",
        ],
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("refreshes the search text of settled messages with multiline or quoted code", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 187 });
      const code = "Find `before\nold\\_東京\nafter`.";
      const stale = "Find `before\nold_東京\nafter`.";
      const quote = serializeAssistantCitation({
        version: 1,
        environmentId: EnvironmentId.make("environment"),
        threadId: ThreadId.make("thread"),
        messageId: MessageId.make("message"),
        text: "東京",
        start: 0,
        end: 2,
        prefix: "",
        suffix: "",
      });
      const insert = (
        id: string,
        streaming: number,
        text: string,
        searchText: string | null,
      ) => sql`
        INSERT INTO orchestration_v2_projection_messages (
          message_id, thread_id, role, streaming, created_at, updated_at, payload_json, search_text
        ) VALUES (
          ${id}, 'thread', 'user', ${streaming}, '2026-12-01T00:00:00.000Z',
          '2026-12-01T00:00:00.000Z', ${JSON.stringify({ text })}, ${searchText}
        )
      `;
      yield* insert("code", 0, code, stale);
      yield* insert("quote", 0, `See \`${quote}\`.`, null);
      yield* insert("streaming", 1, code, stale);

      yield* runMigrations({ toMigrationInclusive: 188 });

      const rows = yield* sql`
        SELECT message_id, search_text, cjk_bigrams
        FROM orchestration_v2_projection_messages ORDER BY message_id
      `;
      assert.deepStrictEqual(rows, [
        { message_id: "code", search_text: null, cjk_bigrams: "東京" },
        { message_id: "quote", search_text: "See `東京`.", cjk_bigrams: "東京" },
        { message_id: "streaming", search_text: stale, cjk_bigrams: null },
      ]);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("strips image bytes stored before #49136 from tool rows with a viewedImagePath", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 131 });
      const data = "iVBORw0KGgo".padEnd(4096, "A");
      const payload = {
        id: "item-read",
        threadId: "thread-1",
        type: "dynamic_tool",
        status: "completed",
        toolName: "Read",
        viewedImagePath: "/repo/shot.png",
        input: { file_path: "/repo/shot.png" },
        output: {
          content: [{ type: "image", source: { type: "base64", data, media_type: "image/png" } }],
          structuredContent: { type: "image", file: { type: "image/png", sizeBytes: 3072 } },
        },
      };
      yield* sql`
        INSERT INTO orchestration_v2_projection_turn_items (
          turn_item_id, thread_id, ordinal, type, status, updated_at, payload_json
        )
        VALUES (
          'item-read', 'thread-1', 1, 'dynamic_tool', 'completed',
          '2026-12-01T00:00:00.000Z', ${JSON.stringify(payload)}
        )
      `;
      yield* sql`
        INSERT INTO orchestration_events (
          event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at,
          command_id, causation_event_id, correlation_id, actor_kind, payload_json, metadata_json,
          application_event_version
        )
        VALUES (
          'event-read', 'thread', 'thread-1', 0, 'turn-item.updated', '2026-12-01T00:00:00.000Z',
          NULL, NULL, NULL, 'provider', ${JSON.stringify(payload)}, '{}', 2
        )
      `;

      yield* runMigrations();

      const [row] = yield* sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM orchestration_v2_projection_turn_items
        WHERE turn_item_id = 'item-read'
      `;
      const source = JSON.parse(row!.payload_json).output.content[0].source;
      assert.isUndefined(source.data);
      assert.strictEqual(source.sizeBytes, 3072);
      const [event] = yield* sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM orchestration_events WHERE event_id = 'event-read'
      `;
      assert.deepStrictEqual(JSON.parse(event!.payload_json), JSON.parse(row!.payload_json));
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "prunes subthread and orphan thread_workspace_state rows in migration 195 while keeping listed threads",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations({ toMigrationInclusive: 194 });

        const insertThread = (threadId: string, payloadJson: string) => sql`
          INSERT INTO orchestration_v2_projection_threads (
            thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
            active_provider_thread_id, created_at, updated_at, archived_at, deleted_at, payload_json
          )
          VALUES (
            ${threadId}, 'proj-1', ${threadId}, 'codex', 'full-access', 'default',
            NULL, '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z', NULL, NULL, ${payloadJson}
          )
        `;

        const insertState = (threadId: string, workspaceId: string) => sql`
          INSERT INTO thread_workspace_state (
            thread_id, workspace_id, seen_at, last_sent_at, sent_from_workspace_id,
            settled_at, archived_at, pinned_at, group_json
          )
          VALUES (
            ${threadId}, ${workspaceId}, '2026-12-01T00:00:00.000Z', NULL, NULL,
            NULL, NULL, NULL, NULL
          )
        `;

        yield* insertThread(
          "t-top",
          JSON.stringify({
            lineage: { rootThreadId: "t-top", parentThreadId: null, relationshipToParent: null },
            delegatedFrom: null,
          }),
        );
        yield* insertThread(
          "t-fork",
          JSON.stringify({
            lineage: {
              rootThreadId: "t-top",
              parentThreadId: "t-top",
              relationshipToParent: "fork",
            },
          }),
        );
        yield* insertThread("t-malformed", "not valid json");
        yield* insertThread(
          "t-subagent",
          JSON.stringify({
            lineage: {
              rootThreadId: "t-top",
              parentThreadId: "t-top",
              relationshipToParent: "subagent",
            },
          }),
        );
        yield* insertThread(
          "t-sidechat",
          JSON.stringify({
            lineage: {
              rootThreadId: "t-top",
              parentThreadId: "t-top",
              relationshipToParent: "fork",
              sideChat: true,
            },
          }),
        );
        yield* insertThread(
          "t-workflow-step",
          JSON.stringify({
            lineage: {
              rootThreadId: "t-top",
              parentThreadId: "t-top",
              relationshipToParent: null,
              workflowStep: true,
            },
          }),
        );
        yield* insertThread(
          "t-delegated",
          JSON.stringify({
            lineage: {
              rootThreadId: "t-delegated",
              parentThreadId: null,
              relationshipToParent: null,
            },
            delegatedFrom: { environmentId: "env-remote", threadId: "t-remote-parent" },
          }),
        );

        for (const ws of ["default", "default-2", "jolly"]) {
          yield* insertState("t-top", ws);
        }
        yield* insertState("t-fork", "default");
        yield* insertState("t-fork", "jolly");
        yield* insertState("t-malformed", "default");
        for (const prunedId of [
          "t-subagent",
          "t-sidechat",
          "t-workflow-step",
          "t-delegated",
          "t-orphan-missing",
        ]) {
          yield* insertState(prunedId, "default");
          yield* insertState(prunedId, "jolly");
        }

        yield* runMigrations();

        const readRemaining = () =>
          sql<{ readonly thread_id: string; readonly workspace_id: string }>`
            SELECT thread_id, workspace_id
            FROM thread_workspace_state
            ORDER BY thread_id, workspace_id
          `;

        const expected = [
          { thread_id: "t-fork", workspace_id: "default" },
          { thread_id: "t-fork", workspace_id: "jolly" },
          { thread_id: "t-malformed", workspace_id: "default" },
          { thread_id: "t-top", workspace_id: "default" },
          { thread_id: "t-top", workspace_id: "default-2" },
          { thread_id: "t-top", workspace_id: "jolly" },
        ];
        assert.deepStrictEqual(yield* readRemaining(), expected);

        // Re-running the migration SQL directly must be completely idempotent.
        const migration195 = (yield* Effect.promise(
          () => import("./Migrations/195_PruneSubthreadWorkspaceStates.ts"),
        )).default;
        yield* migration195;
        assert.deepStrictEqual(yield* readRemaining(), expected);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "normalizes legacy implicit job forks in migration 197 while leaving real forks and live subagents untouched",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations({ toMigrationInclusive: 196 });

        const insertThread = (input: {
          readonly threadId: string;
          readonly title: string;
          readonly updatedAt?: string;
          readonly archivedAt?: string | null;
          readonly payload: Record<string, unknown>;
        }) => sql`
          INSERT INTO orchestration_v2_projection_threads (
            thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
            active_provider_thread_id, created_at, updated_at, archived_at, deleted_at, payload_json
          )
          VALUES (
            ${input.threadId}, 'proj-1', ${input.title}, 'codex', 'full-access', 'default',
            NULL, '2026-12-01T00:00:00.000Z', ${input.updatedAt ?? "2026-12-02T00:00:00.000Z"},
            ${input.archivedAt ?? null}, NULL, ${JSON.stringify(input.payload)}
          )
        `;

        const insertState = (threadId: string, workspaceId: string) => sql`
          INSERT INTO thread_workspace_state (
            thread_id, workspace_id, seen_at, last_sent_at, sent_from_workspace_id,
            settled_at, archived_at, pinned_at, group_json
          )
          VALUES (
            ${threadId}, ${workspaceId}, '2026-12-01T00:00:00.000Z', NULL, NULL,
            NULL, NULL, NULL, NULL
          )
        `;

        // Legacy archived fork-send:* row with [Fork] prefix, relationshipToParent: "fork", sideChat: true
        yield* insertThread({
          threadId: "fork-send:legacy-1",
          title: "[Fork] GeistAttn Impl",
          archivedAt: "2026-12-03T00:00:00.000Z",
          payload: {
            id: "fork-send:legacy-1",
            title: "[Fork] GeistAttn Impl",
            archivedAt: "2026-12-03T00:00:00.000Z",
            settledAt: null,
            settledOverride: null,
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "t-parent",
              relationshipToParent: "fork",
              sideChat: true,
            },
          },
        });
        yield* insertState("fork-send:legacy-1", "default");

        // Legacy unarchived fork-send:* row with relationshipToParent: "fork" and sideChat: true
        yield* insertThread({
          threadId: "fork-send:legacy-unarchived",
          title: "[Fork] Live Legacy",
          updatedAt: "2026-12-04T00:00:00.000Z",
          archivedAt: null,
          payload: {
            id: "fork-send:legacy-unarchived",
            title: "[Fork] Live Legacy",
            archivedAt: null,
            settledAt: null,
            settledOverride: null,
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "t-parent",
              relationshipToParent: "fork",
              sideChat: true,
            },
          },
        });

        // Legacy archived agent-city:fork-loop:* row
        yield* insertThread({
          threadId: "agent-city:fork-loop:old-1",
          title: "Loop run",
          archivedAt: "2026-12-05T00:00:00.000Z",
          payload: {
            id: "agent-city:fork-loop:old-1",
            title: "Loop run",
            archivedAt: "2026-12-05T00:00:00.000Z",
            settledAt: "2026-12-05T00:00:00.000Z",
            settledOverride: "settled",
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "t-parent",
              relationshipToParent: "fork",
              sideChat: true,
            },
          },
        });

        // Active post-Wave-13 postbox-triage:* subagent must NOT be force-settled
        yield* insertThread({
          threadId: "postbox-triage:live-1",
          title: "[Postbox Triage] abc12345",
          archivedAt: null,
          payload: {
            id: "postbox-triage:live-1",
            title: "[Postbox Triage] abc12345",
            archivedAt: null,
            settledAt: null,
            settledOverride: null,
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "postbox-base:owner",
              relationshipToParent: "subagent",
            },
          },
        });

        // Real user conversation fork (UUID) must remain untouched
        yield* insertThread({
          threadId: "019c0000-0000-7000-8000-000000000001",
          title: "[Fork] User Exploration",
          archivedAt: "2026-12-06T00:00:00.000Z",
          payload: {
            id: "019c0000-0000-7000-8000-000000000001",
            title: "[Fork] User Exploration",
            archivedAt: "2026-12-06T00:00:00.000Z",
            settledAt: null,
            settledOverride: null,
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "t-parent",
              relationshipToParent: "fork",
            },
          },
        });
        yield* insertState("019c0000-0000-7000-8000-000000000001", "default");

        yield* runMigrations();

        const readRows = () =>
          sql<{
            readonly thread_id: string;
            readonly title: string;
            readonly archived_at: string | null;
            readonly payload_json: string;
          }>`
            SELECT thread_id, title, archived_at, payload_json
            FROM orchestration_v2_projection_threads
            ORDER BY thread_id
          `;

        const readStates = () =>
          sql<{ readonly thread_id: string; readonly workspace_id: string }>`
            SELECT thread_id, workspace_id
            FROM thread_workspace_state
            ORDER BY thread_id, workspace_id
          `;

        const verify = Effect.gen(function* () {
          const rows = new Map((yield* readRows()).map((row) => [row.thread_id, row]));

          const legacyArchived = rows.get("fork-send:legacy-1")!;
          assert.strictEqual(legacyArchived.title, "[Task] GeistAttn Impl");
          assert.isNull(legacyArchived.archived_at);
          assert.deepStrictEqual(JSON.parse(legacyArchived.payload_json), {
            id: "fork-send:legacy-1",
            title: "[Task] GeistAttn Impl",
            archivedAt: null,
            settledAt: "2026-12-03T00:00:00.000Z",
            settledOverride: "settled",
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "t-parent",
              relationshipToParent: "subagent",
            },
          });

          const legacyUnarchived = rows.get("fork-send:legacy-unarchived")!;
          assert.strictEqual(legacyUnarchived.title, "[Task] Live Legacy");
          assert.isNull(legacyUnarchived.archived_at);
          assert.deepStrictEqual(JSON.parse(legacyUnarchived.payload_json), {
            id: "fork-send:legacy-unarchived",
            title: "[Task] Live Legacy",
            archivedAt: null,
            settledAt: "2026-12-04T00:00:00.000Z",
            settledOverride: "settled",
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "t-parent",
              relationshipToParent: "subagent",
            },
          });

          const legacyLoop = rows.get("agent-city:fork-loop:old-1")!;
          assert.strictEqual(legacyLoop.title, "Loop run");
          assert.isNull(legacyLoop.archived_at);
          assert.deepStrictEqual(JSON.parse(legacyLoop.payload_json), {
            id: "agent-city:fork-loop:old-1",
            title: "Loop run",
            archivedAt: null,
            settledAt: "2026-12-05T00:00:00.000Z",
            settledOverride: "settled",
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "t-parent",
              relationshipToParent: "subagent",
            },
          });

          const liveTriage = rows.get("postbox-triage:live-1")!;
          assert.deepStrictEqual(JSON.parse(liveTriage.payload_json), {
            id: "postbox-triage:live-1",
            title: "[Postbox Triage] abc12345",
            archivedAt: null,
            settledAt: null,
            settledOverride: null,
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "postbox-base:owner",
              relationshipToParent: "subagent",
            },
          });

          const userFork = rows.get("019c0000-0000-7000-8000-000000000001")!;
          assert.strictEqual(userFork.title, "[Fork] User Exploration");
          assert.strictEqual(userFork.archived_at, "2026-12-06T00:00:00.000Z");
          assert.deepStrictEqual(JSON.parse(userFork.payload_json), {
            id: "019c0000-0000-7000-8000-000000000001",
            title: "[Fork] User Exploration",
            archivedAt: "2026-12-06T00:00:00.000Z",
            settledAt: null,
            settledOverride: null,
            lineage: {
              rootThreadId: "t-parent",
              parentThreadId: "t-parent",
              relationshipToParent: "fork",
            },
          });

          assert.deepStrictEqual(yield* readStates(), [
            { thread_id: "019c0000-0000-7000-8000-000000000001", workspace_id: "default" },
          ]);
        });

        yield* verify;

        // Re-running migration 197 directly must be completely idempotent.
        const migration197 = (yield* Effect.promise(
          () => import("./Migrations/197_NormalizeLegacyImplicitJobForks.ts"),
        )).default;
        yield* migration197;
        yield* verify;
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "reconciles desynced thread_workspace_state rows against global threads in migration 196 while preserving partial settle",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations({ toMigrationInclusive: 195 });

        const insertThread = (input: {
          readonly threadId: string;
          readonly archivedAt?: string | null;
          readonly deletedAt?: string | null;
          readonly updatedAt?: string;
          readonly payload: Record<string, unknown>;
        }) => sql`
          INSERT INTO orchestration_v2_projection_threads (
            thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
            created_at, updated_at, archived_at, deleted_at, payload_json
          ) VALUES (
            ${input.threadId}, 'proj-1', ${input.threadId}, 'codex', 'full-access', 'default',
            '2026-12-01T00:00:00.000Z', ${input.updatedAt ?? "2026-12-02T00:00:00.000Z"},
            ${input.archivedAt ?? null}, ${input.deletedAt ?? null},
            ${JSON.stringify(input.payload)}
          )
        `;

        const insertState = (input: {
          readonly threadId: string;
          readonly workspaceId: string;
          readonly settledAt?: string | null;
          readonly archivedAt?: string | null;
          readonly pinnedAt?: string | null;
          readonly sentFrom?: string | null;
        }) => sql`
          INSERT INTO thread_workspace_state (
            thread_id, workspace_id, seen_at, last_sent_at, sent_from_workspace_id,
            settled_at, archived_at, pinned_at, group_json
          ) VALUES (
            ${input.threadId}, ${input.workspaceId}, '2026-12-01T00:00:00.000Z',
            '2026-12-01T00:00:00.000Z', ${input.sentFrom ?? null},
            ${input.settledAt ?? null}, ${input.archivedAt ?? null}, ${input.pinnedAt ?? null}, NULL
          )
        `;

        // 1. Deleted thread still having workspace rows -> deleted.
        yield* insertThread({
          threadId: "t-deleted",
          deletedAt: "2026-12-03T00:00:00.000Z",
          payload: { id: "t-deleted", deletedAt: "2026-12-03T00:00:00.000Z" },
        });
        yield* insertState({ threadId: "t-deleted", workspaceId: "default" });

        // 2. Globally archived thread with unarchived workspace row -> archived, pin & sent_from cleared.
        yield* insertThread({
          threadId: "t-archived",
          archivedAt: "2026-12-04T00:00:00.000Z",
          payload: { id: "t-archived", archivedAt: "2026-12-04T00:00:00.000Z" },
        });
        yield* insertState({
          threadId: "t-archived",
          workspaceId: "default",
          pinnedAt: "2026-12-02T00:00:00.000Z",
          sentFrom: "work",
        });

        // 2b. Globally unarchived thread where EVERY workspace row is archived -> both unarchived.
        yield* insertThread({
          threadId: "t-desynced-unarchived",
          archivedAt: null,
          payload: { id: "t-desynced-unarchived", archivedAt: null, settledOverride: null },
        });
        yield* insertState({
          threadId: "t-desynced-unarchived",
          workspaceId: "default",
          archivedAt: "2026-12-04T00:00:00.000Z",
          sentFrom: "work",
        });
        yield* insertState({
          threadId: "t-desynced-unarchived",
          workspaceId: "work",
          archivedAt: "2026-12-04T01:00:00.000Z",
        });

        // 2c. Legitimate partial per-workspace archive (default unarchived, work archived) -> preserved.
        yield* insertThread({
          threadId: "t-partial-archive",
          archivedAt: null,
          payload: { id: "t-partial-archive", archivedAt: null, settledOverride: null },
        });
        yield* insertState({
          threadId: "t-partial-archive",
          workspaceId: "default",
          archivedAt: null,
        });
        yield* insertState({
          threadId: "t-partial-archive",
          workspaceId: "work",
          archivedAt: "2026-12-04T01:00:00.000Z",
        });

        // 3. Globally settled thread with unsettled workspace rows -> settledAt propagated, pin & sent_from cleared.
        yield* insertThread({
          threadId: "t-global-settled",
          payload: {
            id: "t-global-settled",
            settledOverride: "settled",
            settledAt: "2026-12-05T00:00:00.000Z",
          },
        });
        yield* insertState({
          threadId: "t-global-settled",
          workspaceId: "default",
          pinnedAt: "2026-12-02T00:00:00.000Z",
          sentFrom: "work",
        });
        yield* insertState({
          threadId: "t-global-settled",
          workspaceId: "work",
          settledAt: "2026-12-04T12:00:00.000Z",
        });

        // 4a. Globally unsettled thread where EVERY non-archived workspace row is settled -> both unsettled!
        yield* insertThread({
          threadId: "t-desynced-unsettled",
          payload: { id: "t-desynced-unsettled", settledOverride: null, settledAt: null },
        });
        yield* insertState({
          threadId: "t-desynced-unsettled",
          workspaceId: "default",
          settledAt: "2026-12-04T00:00:00.000Z",
        });
        yield* insertState({
          threadId: "t-desynced-unsettled",
          workspaceId: "work",
          settledAt: "2026-12-04T01:00:00.000Z",
        });

        // 4b. Legitimate partial per-workspace settle (W1 settled, W2 unsettled, global null) -> MUST be preserved!
        yield* insertThread({
          threadId: "t-partial-settle",
          payload: { id: "t-partial-settle", settledOverride: null, settledAt: null },
        });
        yield* insertState({
          threadId: "t-partial-settle",
          workspaceId: "default",
          settledAt: "2026-12-04T00:00:00.000Z",
        });
        yield* insertState({
          threadId: "t-partial-settle",
          workspaceId: "work",
          settledAt: null,
        });

        yield* runMigrations();

        const verify = Effect.gen(function* () {
          const rows = yield* sql<{
            readonly thread_id: string;
            readonly workspace_id: string;
            readonly settled_at: string | null;
            readonly archived_at: string | null;
            readonly pinned_at: string | null;
            readonly sent_from_workspace_id: string | null;
          }>`
            SELECT thread_id, workspace_id, settled_at, archived_at, pinned_at, sent_from_workspace_id
            FROM thread_workspace_state
            ORDER BY thread_id, workspace_id
          `;
          const byKey = new Map(rows.map((r) => [`${r.thread_id}:${r.workspace_id}`, r]));

          assert.isUndefined(byKey.get("t-deleted:default"));

          assert.deepStrictEqual(byKey.get("t-archived:default"), {
            thread_id: "t-archived",
            workspace_id: "default",
            settled_at: null,
            archived_at: "2026-12-04T00:00:00.000Z",
            pinned_at: null,
            sent_from_workspace_id: null,
          });

          assert.isNull(byKey.get("t-desynced-unarchived:default")?.archived_at);
          assert.isNull(byKey.get("t-desynced-unarchived:default")?.sent_from_workspace_id);
          assert.isNull(byKey.get("t-desynced-unarchived:work")?.archived_at);

          assert.isNull(byKey.get("t-partial-archive:default")?.archived_at);
          assert.strictEqual(
            byKey.get("t-partial-archive:work")?.archived_at,
            "2026-12-04T01:00:00.000Z",
          );

          assert.deepStrictEqual(byKey.get("t-global-settled:default"), {
            thread_id: "t-global-settled",
            workspace_id: "default",
            settled_at: "2026-12-05T00:00:00.000Z",
            archived_at: null,
            pinned_at: null,
            sent_from_workspace_id: null,
          });
          assert.strictEqual(
            byKey.get("t-global-settled:work")?.settled_at,
            "2026-12-04T12:00:00.000Z",
          );

          assert.isNull(byKey.get("t-desynced-unsettled:default")?.settled_at);
          assert.isNull(byKey.get("t-desynced-unsettled:work")?.settled_at);

          assert.strictEqual(
            byKey.get("t-partial-settle:default")?.settled_at,
            "2026-12-04T00:00:00.000Z",
          );
          assert.isNull(byKey.get("t-partial-settle:work")?.settled_at);
        });

        yield* verify;

        // Re-running migration 196 directly must be idempotent.
        const migration196 = (yield* Effect.promise(
          () => import("./Migrations/196_ReconcileWorkspaceStateWithGlobalThreads.ts"),
        )).default;
        yield* migration196;
        yield* verify;
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "runs migrations 192..196 idempotently when thread_workspace_state and workspace columns already exist",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations({ toMigrationInclusive: 191 });

        yield* sql`
          CREATE TABLE thread_workspace_state (
            thread_id TEXT NOT NULL,
            workspace_id TEXT NOT NULL,
            seen_at TEXT NOT NULL,
            last_sent_at TEXT,
            settled_at TEXT,
            archived_at TEXT,
            pinned_at TEXT,
            group_json TEXT,
            sent_from_workspace_id TEXT,
            PRIMARY KEY (thread_id, workspace_id)
          )
        `;
        yield* sql`ALTER TABLE auth_sessions ADD COLUMN workspace_profile_id TEXT`;
        yield* sql`ALTER TABLE auth_connect_devices ADD COLUMN workspace_profile_id TEXT`;

        yield* sql`
          INSERT INTO orchestration_v2_projection_threads (
            thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
            active_provider_thread_id, created_at, updated_at, archived_at, deleted_at, payload_json
          ) VALUES (
            't-keep', 'proj-1', 'Keep', 'codex', 'full-access', 'default',
            NULL, '2026-12-01T00:00:00.000Z', '2026-12-01T00:00:00.000Z', NULL, NULL,
            '{"id":"t-keep","lineage":{"rootThreadId":"t-keep","parentThreadId":null,"relationshipToParent":null}}'
          )
        `;
        yield* sql`
          INSERT INTO thread_workspace_state (
            thread_id, workspace_id, seen_at, last_sent_at, sent_from_workspace_id,
            settled_at, archived_at, pinned_at, group_json
          ) VALUES (
            't-keep', 'default', '2026-12-01T00:00:00.000Z', NULL, 'work',
            NULL, NULL, NULL, NULL
          )
        `;

        yield* runMigrations();

        const rows = yield* sql<{
          readonly thread_id: string;
          readonly workspace_id: string;
          readonly sent_from_workspace_id: string | null;
        }>`
          SELECT thread_id, workspace_id, sent_from_workspace_id
          FROM thread_workspace_state
        `;
        assert.deepStrictEqual(rows, [
          { thread_id: "t-keep", workspace_id: "default", sent_from_workspace_id: "work" },
        ]);

        // Re-running 192..196 directly must also remain idempotent.
        for (const load of [
          () => import("./Migrations/192_ThreadWorkspaceState.ts"),
          () => import("./Migrations/193_AuthSessionWorkspaceProfile.ts"),
          () => import("./Migrations/194_ThreadWorkspaceSentFrom.ts"),
          () => import("./Migrations/195_PruneSubthreadWorkspaceStates.ts"),
          () => import("./Migrations/196_ReconcileWorkspaceStateWithGlobalThreads.ts"),
        ]) {
          yield* (yield* Effect.promise(load)).default;
        }
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );
});

// The npm launcher reads the highest migration id from these file names.
it.effect("registers every migration file", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = path.join(import.meta.dirname, "Migrations");
    const files = (yield* fs.readDirectory(dir)).flatMap((name) => {
      const match = /^(\d+)_(\w+)\.ts$/.exec(name);
      return match ? [[Number(match[1]), match[2]] as const] : [];
    });
    assert.deepStrictEqual(
      files.toSorted(([a], [b]) => a - b),
      migrationManifest,
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);
