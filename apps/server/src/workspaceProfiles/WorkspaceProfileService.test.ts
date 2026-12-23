import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  IsoDateTime,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2Command,
  type OrchestrationV2ThreadShell,
  type ThreadGroup,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { runMigrations } from "../persistence/Migrations.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspaceProfileService from "./WorkspaceProfileService.ts";
import * as WorkspaceProfileStore from "./WorkspaceProfileStore.ts";

const ENV_ID = EnvironmentId.make("env-test");
const PROJECT_ID = ProjectId.make("proj-1");
const PROVIDER_ID = ProviderInstanceId.make("codex");

const makeTestLayer = () => {
  const sqliteLayer = NodeSqliteClient.layer({ filename: ":memory:" });
  const settingsLayer = ServerSettings.layerTest();
  const envLayer = Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
    getEnvironmentId: Effect.succeed(ENV_ID),
  });
  const storeLayer = WorkspaceProfileStore.layer.pipe(Layer.provide(sqliteLayer));
  const serviceLayer = WorkspaceProfileService.layer.pipe(
    Layer.provide(storeLayer),
    Layer.provide(settingsLayer),
    Layer.provide(envLayer),
  );
  return Layer.mergeAll(sqliteLayer, settingsLayer, envLayer, storeLayer, serviceLayer);
};

interface MockThreadRow {
  readonly id: ThreadId;
  readonly createdAt: string;
  readonly settledOverride: "settled" | "active" | null;
  readonly settledAt: string | null;
  readonly archivedAt: string | null;
  readonly pinnedAt: string | null;
  readonly group: ThreadGroup | null;
}

const insertMockThread = Effect.fn("test.insertMockThread")(function* (row: MockThreadRow) {
  const sql = yield* SqlClient.SqlClient;
  const payload = JSON.stringify({
    settledOverride: row.settledOverride,
    settledAt: row.settledAt,
    pinnedAt: row.pinnedAt,
    group: row.group,
  });
  yield* sql`
    INSERT INTO orchestration_v2_projection_threads (
      thread_id,
      project_id,
      title,
      default_provider,
      runtime_mode,
      interaction_mode,
      active_provider_thread_id,
      created_at,
      updated_at,
      archived_at,
      deleted_at,
      payload_json
    ) VALUES (
      ${row.id},
      ${PROJECT_ID},
      ${"Thread " + row.id},
      ${PROVIDER_ID},
      'full-access',
      'default',
      NULL,
      ${row.createdAt},
      ${row.createdAt},
      ${row.archivedAt},
      NULL,
      ${payload}
    )
  `;
});

function makeMockShell(row: MockThreadRow): OrchestrationV2ThreadShell {
  const created = DateTime.makeUnsafe(row.createdAt);
  return {
    id: row.id,
    projectId: PROJECT_ID,
    title: `Thread ${row.id}`,
    providerInstanceId: PROVIDER_ID,
    modelSelection: { instanceId: PROVIDER_ID, model: "gpt-5" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: {
      rootThreadId: row.id,
      parentThreadId: null,
      relationshipToParent: null,
    },
    forkedFrom: null,
    createdBy: "user",
    creationSource: "web",
    latestRunId: null,
    activeRunId: null,
    status: "idle",
    pendingRuntimeRequest: null,
    latestVisibleMessage: null,
    latestUserMessageAt: created,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    createdAt: created,
    updatedAt: created,
    archivedAt: row.archivedAt ? DateTime.makeUnsafe(row.archivedAt) : null,
    settledOverride: row.settledOverride,
    settledAt: row.settledAt ? DateTime.makeUnsafe(row.settledAt) : null,
    deletedAt: null,
    pinnedAt: row.pinnedAt ? DateTime.makeUnsafe(row.pinnedAt) : null,
    group: row.group,
  };
}

describe("WorkspaceProfileService (SQLite)", () => {
  it.effect(
    "createWorkspace respects includeExistingThreads true vs false and copies existing settled/archived state",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;

        const tActive = ThreadId.make("t-active");
        const tSettled = ThreadId.make("t-settled");
        const tArchived = ThreadId.make("t-archived");

        yield* insertMockThread({
          id: tActive,
          createdAt: "2026-04-01T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: tSettled,
          createdAt: "2026-04-01T11:00:00.000Z",
          settledOverride: "settled",
          settledAt: "2026-04-01T12:00:00.000Z",
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: tArchived,
          createdAt: "2026-04-01T13:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: "2026-04-01T14:00:00.000Z",
          pinnedAt: null,
          group: null,
        });

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: true,
        });
        const workStates = (yield* store.listAll()).filter(
          (row) => row.workspaceId === work.workspace.id,
        );
        assert.strictEqual(workStates.length, 3);
        const workActive = workStates.find((row) => row.threadId === tActive);
        const workSettled = workStates.find((row) => row.threadId === tSettled);
        const workArchived = workStates.find((row) => row.threadId === tArchived);
        assert.isNull(workActive?.settledAt);
        assert.isNull(workActive?.archivedAt);
        assert.isNull(workActive?.lastSentAt);
        assert.strictEqual(workSettled?.settledAt, IsoDateTime.make("2026-04-01T12:00:00.000Z"));
        assert.strictEqual(workArchived?.archivedAt, IsoDateTime.make("2026-04-01T14:00:00.000Z"));

        const defaultActive = (yield* store.listByThreadId(tActive)).find(
          (row) => row.workspaceId === "default",
        );
        assert.strictEqual(defaultActive?.lastSentAt, IsoDateTime.make("2026-04-01T10:00:00.000Z"));

        const side = yield* service.createWorkspace({
          name: "Side",
          includeExistingThreads: false,
        });
        const sideStates = (yield* store.listAll()).filter(
          (row) => row.workspaceId === side.workspace.id,
        );
        assert.strictEqual(sideStates.length, 0);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "enforces global consensus for settled and archived across shared threads and settles/archives immediately for single-workspace threads",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;
        const sql = yield* SqlClient.SqlClient;

        const tShared = ThreadId.make("t-shared");
        const tSolo = ThreadId.make("t-solo");

        yield* insertMockThread({
          id: tShared,
          createdAt: "2026-04-02T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: true,
        });

        const globalCommands: OrchestrationV2Command[] = [];
        let seq = 1;
        const dispatchGlobal = (command: OrchestrationV2Command) =>
          Effect.gen(function* () {
            globalCommands.push(command);
            if (command.type === "thread.settle") {
              yield* sql`
                UPDATE orchestration_v2_projection_threads
                SET payload_json = json_set(payload_json, '$.settledOverride', 'settled', '$.settledAt', '2026-04-02T11:00:00.000Z')
                WHERE thread_id = ${command.threadId}
              `;
            } else if (command.type === "thread.unsettle") {
              yield* sql`
                UPDATE orchestration_v2_projection_threads
                SET payload_json = json_set(payload_json, '$.settledOverride', null, '$.settledAt', null)
                WHERE thread_id = ${command.threadId}
              `;
            } else if (command.type === "thread.archive") {
              yield* sql`
                UPDATE orchestration_v2_projection_threads
                SET archived_at = '2026-04-02T12:00:00.000Z'
                WHERE thread_id = ${command.threadId}
              `;
            } else if (command.type === "thread.unarchive") {
              yield* sql`
                UPDATE orchestration_v2_projection_threads
                SET archived_at = NULL
                WHERE thread_id = ${command.threadId}
              `;
            } else if (command.type === "thread.create") {
              yield* insertMockThread({
                id: command.threadId,
                createdAt: "2026-04-02T13:00:00.000Z",
                settledOverride: null,
                settledAt: null,
                archivedAt: null,
                pinnedAt: null,
                group: null,
              });
            }
            seq += 1;
            return { sequence: seq, replayed: false };
          });

        // Default settles tShared -> settled for default only, NOT globally settled yet.
        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-settle-default"),
            threadId: tShared,
            workspaceProfileId: "default",
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.settle").length, 0);
        const afterDefaultSettle = yield* store.listByThreadId(tShared);
        assert.isNotNull(afterDefaultSettle.find((r) => r.workspaceId === "default")?.settledAt);
        assert.isNull(
          afterDefaultSettle.find((r) => r.workspaceId === work.workspace.id)?.settledAt,
        );

        // Work also settles tShared -> ALL viewers settled -> global thread.settle fires.
        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-settle-work"),
            threadId: tShared,
            workspaceProfileId: work.workspace.id,
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.settle").length, 1);

        // Default unsettles tShared -> global thread.unsettle fires, Work stays settled.
        yield* service.dispatchCommand(
          {
            type: "thread.unsettle",
            commandId: CommandId.make("cmd-unsettle-default"),
            threadId: tShared,
            workspaceProfileId: "default",
            reason: "user",
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.unsettle").length, 1);
        const afterDefaultUnsettle = yield* store.listByThreadId(tShared);
        assert.isNull(afterDefaultUnsettle.find((r) => r.workspaceId === "default")?.settledAt);
        assert.isNotNull(
          afterDefaultUnsettle.find((r) => r.workspaceId === work.workspace.id)?.settledAt,
        );

        // Default archives tShared -> archived for default only, NOT globally archived yet.
        yield* service.dispatchCommand(
          {
            type: "thread.archive",
            commandId: CommandId.make("cmd-archive-default"),
            threadId: tShared,
            workspaceProfileId: "default",
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.archive").length, 0);

        // Work also archives tShared -> ALL viewers archived -> global thread.archive fires.
        yield* service.dispatchCommand(
          {
            type: "thread.archive",
            commandId: CommandId.make("cmd-archive-work"),
            threadId: tShared,
            workspaceProfileId: work.workspace.id,
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.archive").length, 1);

        // Default unarchives tShared -> global thread.unarchive fires, Work stays archived.
        yield* service.dispatchCommand(
          {
            type: "thread.unarchive",
            commandId: CommandId.make("cmd-unarchive-default"),
            threadId: tShared,
            workspaceProfileId: "default",
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.unarchive").length, 1);
        const afterUnarchive = yield* store.listByThreadId(tShared);
        assert.isNull(afterUnarchive.find((r) => r.workspaceId === "default")?.archivedAt);
        assert.isNotNull(
          afterUnarchive.find((r) => r.workspaceId === work.workspace.id)?.archivedAt,
        );

        // Work creates a new thread -> ONLY Work sees it -> settling & archiving fire globally at once.
        yield* service.dispatchCommand(
          {
            type: "thread.create",
            commandId: CommandId.make("cmd-create-solo"),
            createdBy: "user",
            creationSource: "web",
            workspaceProfileId: work.workspace.id,
            threadId: tSolo,
            projectId: PROJECT_ID,
            title: "Work Solo",
            modelSelection: { instanceId: PROVIDER_ID, model: "gpt-5" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
          },
          dispatchGlobal,
        );
        const soloRows = yield* store.listByThreadId(tSolo);
        assert.deepStrictEqual(
          soloRows.map((r) => r.workspaceId),
          [work.workspace.id],
        );
        assert.isNotNull(soloRows[0]?.lastSentAt);

        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-settle-solo"),
            threadId: tSolo,
            workspaceProfileId: work.workspace.id,
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.settle").length, 2);

        yield* service.dispatchCommand(
          {
            type: "thread.archive",
            commandId: CommandId.make("cmd-archive-solo"),
            threadId: tSolo,
            workspaceProfileId: work.workspace.id,
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.archive").length, 2);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "toggles thread workspace visibility via setThreadVisibility and reconciles consensus",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const sql = yield* SqlClient.SqlClient;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });
        const tWork = ThreadId.make("t-work-toggle");
        yield* insertMockThread({
          id: tWork,
          createdAt: "2026-04-04T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* service.recordThreadCreated({
          threadId: tWork,
          workspaceProfileId: work.workspace.id,
        });

        const reconciled: OrchestrationV2Command[] = [];
        const reconcile = (commands: ReadonlyArray<OrchestrationV2Command>) =>
          Effect.forEach(
            commands,
            (command) =>
              Effect.gen(function* () {
                reconciled.push(command);
                if (command.type === "thread.settle") {
                  yield* sql`
                    UPDATE orchestration_v2_projection_threads
                    SET payload_json = json_set(payload_json, '$.settledOverride', 'settled')
                    WHERE thread_id = ${command.threadId}
                  `;
                }
              }),
            { discard: true },
          ).pipe(Effect.orDie);

        // Show tWork in default workspace too.
        const shown = yield* service.setThreadVisibility(
          { threadId: tWork, workspaceId: "default", visible: true },
          reconcile,
        );
        assert.deepStrictEqual(
          shown.states.map((entry) => entry.workspaceId).toSorted(),
          ["default", work.workspace.id].toSorted(),
        );
        assert.isNull(shown.states.find((entry) => entry.workspaceId === "default")?.archivedAt);

        // Settle in default only -> still globally unsettled because Work is active.
        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-settle-toggle"),
            threadId: tWork,
            workspaceProfileId: "default",
          },
          () => Effect.succeed({ sequence: 2, replayed: false }),
        );

        // Hide from Work -> remaining workspace (default) is settled -> global settle consensus fires.
        const hidden = yield* service.setThreadVisibility(
          { threadId: tWork, workspaceId: work.workspace.id, visible: false },
          reconcile,
        );
        assert.deepStrictEqual(
          hidden.states.map((entry) => entry.workspaceId),
          ["default"],
        );
        assert.isTrue(reconciled.some((command) => command.type === "thread.settle"));

        // Hiding from the last remaining workspace archives it rather than removing the row.
        const lastHidden = yield* service.setThreadVisibility(
          { threadId: tWork, workspaceId: "default", visible: false },
          reconcile,
        );
        assert.strictEqual(lastHidden.states.length, 1);
        assert.isNotNull(lastHidden.states[0]?.archivedAt);
        assert.isTrue(reconciled.some((command) => command.type === "thread.archive"));
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "projects other workspaces' active threads as archived (not settled) to vanilla clients and exposes them in vanilla archive",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });
        const tDefault = ThreadId.make("t-default-own");
        const tWork = ThreadId.make("t-work-own");

        const defaultRow: MockThreadRow = {
          id: tDefault,
          createdAt: "2026-04-03T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        };
        const workRow: MockThreadRow = {
          id: tWork,
          createdAt: "2026-04-03T11:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: "2026-04-03T11:05:00.000Z",
          group: { id: "g1", name: "Work Group" },
        };
        yield* insertMockThread(defaultRow);
        yield* insertMockThread(workRow);
        yield* service.recordThreadCreated({
          threadId: tDefault,
          workspaceProfileId: "default",
        });
        yield* service.recordThreadCreated({
          threadId: tWork,
          workspaceProfileId: work.workspace.id,
        });

        const projected = yield* service.projectShellsForVanilla([
          makeMockShell(defaultRow),
          makeMockShell(workRow),
        ]);
        const projDefault = projected.find((t) => t.id === tDefault)!;
        const projWork = projected.find((t) => t.id === tWork)!;

        // Default workspace's own thread stays active and unarchived for vanilla clients.
        assert.isNull(projDefault.archivedAt);
        assert.isNull(projDefault.settledOverride);

        // Work's active thread projects as ARCHIVED (not settled) with pins/groups cleared for vanilla clients.
        assert.isNotNull(projWork.archivedAt);
        assert.isNull(projWork.settledOverride);
        assert.isNull(projWork.pinnedAt);
        assert.isNull(projWork.group);

        // Vanilla archive list includes Work's active thread so vanilla archive and search still find it.
        const vanillaArchivedIds = yield* service.listArchivedThreadIdsForDefaultWorkspace();
        assert.include(vanillaArchivedIds, tWork);
        assert.notInclude(vanillaArchivedIds, tDefault);

        // Reassigning environment default workspace to Work flips vanilla projection cleanly.
        yield* service.setDefaultWorkspace({ workspaceId: work.workspace.id });
        const flipped = yield* service.projectShellsForVanilla([
          makeMockShell(defaultRow),
          makeMockShell(workRow),
        ]);
        assert.isNotNull(flipped.find((t) => t.id === tDefault)?.archivedAt);
        assert.isNull(flipped.find((t) => t.id === tDefault)?.settledOverride);
        assert.isNull(flipped.find((t) => t.id === tWork)?.archivedAt);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect("prevents deleting the last remaining workspace and supports renaming", () =>
    Effect.gen(function* () {
      yield* runMigrations();
      const service = yield* WorkspaceProfileService.WorkspaceProfileService;

      const deleteLastExit = yield* Effect.exit(
        service.deleteWorkspace({ workspaceId: "default" }),
      );
      assert.isTrue(Exit.isFailure(deleteLastExit));

      const renamed = yield* service.renameWorkspace({
        workspaceId: "default",
        name: "Personal",
      });
      assert.strictEqual(renamed.workspaces[0]?.name, "Personal");

      const work = yield* service.createWorkspace({
        name: "Work",
        includeExistingThreads: false,
      });
      const afterDelete = yield* service.deleteWorkspace({ workspaceId: work.workspace.id });
      assert.strictEqual(afterDelete.workspaces.length, 1);
      assert.strictEqual(afterDelete.defaultWorkspaceId, "default");
    }).pipe(Effect.provide(makeTestLayer())),
  );
});
