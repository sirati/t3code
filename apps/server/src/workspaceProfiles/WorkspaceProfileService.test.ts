import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  IsoDateTime,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadShell,
  ThreadGroup,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import { EVERYTHING_WORKSPACE_PROFILE_ID } from "@t3tools/contracts/workspaceProfileId";
import {
  getConcreteWorkspaceProfiles,
  WorkspaceProfileError,
  WorkspaceThreadStateStreamEvent,
} from "@t3tools/contracts/workspaceProfiles";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Rpc from "effect/rpc/Rpc";
import * as RpcGroup from "effect/rpc/RpcGroup";
import * as RpcTest from "effect/rpc/RpcTest";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { runMigrations } from "../persistence/Migrations.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import { projectThreadShellForVanillaWorkspace } from "./vanillaProjection.ts";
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
  const projectionStoreLayer = ProjectionStore.layer.pipe(
    Layer.provide(sqliteLayer),
    Layer.provide(NodeCrypto.layer),
  );
  const serviceLayer = WorkspaceProfileService.layer.pipe(
    Layer.provide(storeLayer),
    Layer.provide(settingsLayer),
    Layer.provide(envLayer),
  );
  return Layer.mergeAll(
    sqliteLayer,
    NodeCrypto.layer,
    settingsLayer,
    envLayer,
    storeLayer,
    projectionStoreLayer,
    serviceLayer,
  );
};

interface MockThreadRow {
  readonly id: ThreadId;
  readonly createdAt: string;
  readonly settledOverride: "settled" | "active" | null;
  readonly settledAt: string | null;
  readonly archivedAt: string | null;
  readonly pinnedAt: string | null;
  readonly group: ThreadGroup | null;
  readonly lineage?: {
    readonly rootThreadId: ThreadId;
    readonly parentThreadId: ThreadId | null;
    readonly relationshipToParent: "subagent" | "fork" | null;
    readonly sideChat?: boolean;
    readonly workflowStep?: boolean;
  };
}

const insertMockThread = Effect.fn("test.insertMockThread")(function* (row: MockThreadRow) {
  const sql = yield* SqlClient.SqlClient;
  const payload = JSON.stringify({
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
    lineage: row.lineage ?? {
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
    latestUserMessageAt: row.createdAt,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    createdAt: row.createdAt,
    updatedAt: row.createdAt,
    archivedAt: row.archivedAt,
    settledOverride: row.settledOverride,
    settledAt: row.settledAt,
    deletedAt: null,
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
    lineage: row.lineage ?? {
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
        assert.strictEqual(workActive?.lastSentAt, IsoDateTime.make("2026-04-01T10:00:00.000Z"));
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

        // Archiving ALWAYS archives globally across all workspaces immediately!
        yield* service.dispatchCommand(
          {
            type: "thread.archive",
            commandId: CommandId.make("cmd-archive-default"),
            threadId: tShared,
            workspaceProfileId: "default",
          },
          dispatchGlobal,
        );
        assert.strictEqual(globalCommands.filter((c) => c.type === "thread.archive").length, 1);
        const afterGlobalArchive = yield* store.listByThreadId(tShared);
        assert.isNotNull(afterGlobalArchive.find((r) => r.workspaceId === "default")?.archivedAt);
        assert.isNotNull(
          afterGlobalArchive.find((r) => r.workspaceId === work.workspace.id)?.archivedAt,
        );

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
        const vanillaArchivedIds = yield* service.listArchivedThreadIdsForWorkspace();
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
      assert.strictEqual(getConcreteWorkspaceProfiles(afterDelete.workspaces).length, 1);
      assert.strictEqual(afterDelete.defaultWorkspaceId, "default");
    }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "createWorkspace with includeExistingThreads: true inherits views, deferrals, pins, groups, and per-thread states from default and non-default source workspaces",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;
        const settingsService = yield* ServerSettings.ServerSettingsService;

        const tPinned = ThreadId.make("t-pinned-grouped");
        const tSettled = ThreadId.make("t-settled-only");
        const workGroup: ThreadGroup = { id: "grp-backend", name: "Backend" };
        yield* insertMockThread({
          id: tPinned,
          createdAt: "2026-04-05T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: "2026-04-05T10:05:00.000Z",
          group: workGroup,
        });
        yield* insertMockThread({
          id: tSettled,
          createdAt: "2026-04-05T11:00:00.000Z",
          settledOverride: "settled",
          settledAt: "2026-04-05T11:30:00.000Z",
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });

        const inboxView = {
          id: "inbox",
          name: "Inbox",
          mode: "mailbox" as const,
          projectKeys: [],
          hiddenThreadKeys: [],
          pinMode: "separate" as const,
          pinnedThreadKeys: [`${ENV_ID}:${tPinned}`],
          unpinnedThreadKeys: [],
          groupMode: "separate" as const,
          threadGroups: [],
          ungroupedThreadKeys: [],
          mailboxSnoozes: [],
          workingVisibility: "shelf" as const,
          pinnedBehavior: "follow-working" as const,
        };
        const deferral = {
          threadKey: `${ENV_ID}:${tPinned}`,
          deferredAt: "2026-04-05T10:10:00.000Z",
          runCompletedAt: null,
          requeuedWhileWorking: false,
          anchorMessageId: null,
          anchorMessageSnippet: null,
        };
        const currentSettings = yield* settingsService.getSettings;
        yield* settingsService.updateSettings({
          workspaces: [
            {
              ...currentSettings.workspaces[0]!,
              threadViews: [inboxView],
              mailboxQueueDeferrals: [deferral],
              defaultViewPinnedThreadKeys: [`${ENV_ID}:${tPinned}`],
              defaultViewGroups: { [`${ENV_ID}:${tPinned}`]: workGroup },
            },
          ],
        });

        // Clone from default workspace
        const cloneFromDefault = yield* service.createWorkspace({
          name: "Clone A",
          includeExistingThreads: true,
        });
        assert.deepStrictEqual(
          cloneFromDefault.workspace.threadViews.map((v) => v.id),
          ["inbox"],
        );
        assert.deepStrictEqual(cloneFromDefault.workspace.mailboxQueueDeferrals, [deferral]);
        assert.deepStrictEqual(cloneFromDefault.workspace.defaultViewPinnedThreadKeys, [
          `${ENV_ID}:${tPinned}`,
        ]);
        assert.deepStrictEqual(cloneFromDefault.workspace.defaultViewGroups, {
          [`${ENV_ID}:${tPinned}`]: workGroup,
        });
        const cloneAStates = yield* store.listByWorkspaceId(cloneFromDefault.workspace.id);
        const cloneAPinned = cloneAStates.find((row) => row.threadId === tPinned);
        const cloneASettled = cloneAStates.find((row) => row.threadId === tSettled);
        assert.strictEqual(cloneAPinned?.pinnedAt, IsoDateTime.make("2026-04-05T10:05:00.000Z"));
        assert.deepStrictEqual(cloneAPinned?.group, workGroup);
        assert.strictEqual(cloneASettled?.settledAt, IsoDateTime.make("2026-04-05T11:30:00.000Z"));

        // Mutate Clone A's thread state independently, then clone from non-default Clone A
        const customGroup: ThreadGroup = { id: "grp-clone-a", name: "Clone A Group" };
        yield* service.dispatchCommand(
          {
            type: "thread.group.set",
            commandId: CommandId.make("cmd-group-clone-a"),
            threadId: tPinned,
            group: customGroup,
            workspaceProfileId: cloneFromDefault.workspace.id,
          },
          () => Effect.succeed({ sequence: 5, replayed: false }),
        );
        const cloneFromNonDefault = yield* service.createWorkspace({
          name: "Clone B",
          includeExistingThreads: true,
          sourceWorkspaceId: cloneFromDefault.workspace.id,
        });
        assert.deepStrictEqual(
          cloneFromNonDefault.workspace.threadViews.map((v) => v.id),
          ["inbox"],
        );
        assert.deepStrictEqual(cloneFromNonDefault.workspace.defaultViewGroups, {
          [`${ENV_ID}:${tPinned}`]: customGroup,
        });
        const cloneBStates = yield* store.listByWorkspaceId(cloneFromNonDefault.workspace.id);
        const cloneBPinned = cloneBStates.find((row) => row.threadId === tPinned);
        assert.deepStrictEqual(cloneBPinned?.group, customGroup);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "excludes subagents, side chats, and workflow steps from thread workspace state while keeping top-level and forked threads",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;

        const parentId = ThreadId.make("t-parent");
        const forkId = ThreadId.make("t-fork");
        const subagentId = ThreadId.make("t-subagent");
        const sideChatId = ThreadId.make("t-sidechat");
        const workflowStepId = ThreadId.make("t-workflow-step");

        yield* insertMockThread({
          id: parentId,
          createdAt: "2026-04-05T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: forkId,
          createdAt: "2026-04-05T10:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: "fork",
          },
        });
        yield* insertMockThread({
          id: subagentId,
          createdAt: "2026-04-05T10:02:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: "subagent",
          },
        });
        yield* insertMockThread({
          id: sideChatId,
          createdAt: "2026-04-05T10:03:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: "fork",
            sideChat: true,
          },
        });
        yield* insertMockThread({
          id: workflowStepId,
          createdAt: "2026-04-05T10:04:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: null,
            workflowStep: true,
          },
        });

        // Creating a workspace with includeExistingThreads must skip subagent/sideChat/workflowStep.
        yield* service.createWorkspace({ name: "Work", includeExistingThreads: true });
        // Attempting to record a subagent explicitly must also be ignored.
        yield* service.recordThreadCreated({
          threadId: subagentId,
          workspaceProfileId: "work",
        });

        const snapshot = yield* service.listThreadStates();
        const threadIds = [...new Set(snapshot.states.map((row) => row.threadId))].toSorted();
        assert.deepStrictEqual(threadIds, [forkId, parentId].toSorted());

        // Even if a stale subagent row existed in SQLite before upgrade, listAll filters it out.
        yield* store.upsertMany([
          {
            threadId: subagentId,
            workspaceId: "default",
            seenAt: IsoDateTime.make("2026-04-05T10:02:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
        ]);
        const filteredAll = yield* store.listAll();
        assert.isFalse(filteredAll.some((row) => row.threadId === subagentId));
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "scopes vanilla shell projection, archived listing, and serverSettings to an assigned non-default workspace",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const settingsService = yield* ServerSettings.ServerSettingsService;
        const tDefault = ThreadId.make("t-vanilla-default");
        const tWork = ThreadId.make("t-vanilla-work");

        yield* insertMockThread({
          id: tDefault,
          createdAt: "2026-04-06T09:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: tWork,
          createdAt: "2026-04-06T09:30:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });
        yield* service.setThreadVisibility({
          threadId: tWork,
          workspaceId: work.workspace.id,
          visible: true,
        });
        yield* service.setThreadVisibility({
          threadId: tWork,
          workspaceId: "default",
          visible: false,
        });

        const makeShellById = (id: ThreadId): OrchestrationV2ThreadShell =>
          ({
            id,
            projectId: PROJECT_ID,
            title: id,
            createdAt: DateTime.makeUnsafe("2026-04-06T09:00:00.000Z"),
            updatedAt: DateTime.makeUnsafe("2026-04-06T09:00:00.000Z"),
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            pinnedAt: null,
            group: null,
            deletedAt: null,
          }) as unknown as OrchestrationV2ThreadShell;

        const projectedForWork = yield* service.projectShellsForVanilla(
          [makeShellById(tDefault), makeShellById(tWork)],
          work.workspace.id,
        );
        const defaultRowInWork = projectedForWork.find((t) => t.id === tDefault);
        const workRowInWork = projectedForWork.find((t) => t.id === tWork);
        assert.isNotNull(defaultRowInWork?.archivedAt);
        assert.isNull(workRowInWork?.archivedAt);

        const projectedForEverything = yield* service.projectShellsForVanilla(
          [makeShellById(tDefault), makeShellById(tWork)],
          EVERYTHING_WORKSPACE_PROFILE_ID,
        );
        assert.isNull(projectedForEverything.find((t) => t.id === tDefault)?.archivedAt);
        assert.isNull(projectedForEverything.find((t) => t.id === tWork)?.archivedAt);
        assert.deepStrictEqual(
          yield* service.listArchivedThreadIdsForWorkspace(EVERYTHING_WORKSPACE_PROFILE_ID),
          [],
        );

        const archivedForWork = new Set(
          yield* service.listArchivedThreadIdsForWorkspace(work.workspace.id),
        );
        assert.isTrue(archivedForWork.has(tDefault));
        assert.isFalse(archivedForWork.has(tWork));

        // Vanilla serverSettings redaction projects threadViews from the assigned workspace
        const workView = {
          id: "work-triage",
          name: "Work Triage",
          mode: "mailbox" as const,
          projectKeys: [],
          hiddenThreadKeys: [],
          pinMode: "separate" as const,
          pinnedThreadKeys: [],
          unpinnedThreadKeys: [],
          groupMode: "separate" as const,
          threadGroups: [],
          ungroupedThreadKeys: [],
          mailboxSnoozes: [],
          workingVisibility: "shelf" as const,
          pinnedBehavior: "follow-working" as const,
        };
        const current = yield* settingsService.getSettings;
        yield* settingsService.updateSettings({
          workspaces: current.workspaces.map((ws) =>
            ws.id === work.workspace.id ? { ...ws, threadViews: [workView] } : ws,
          ),
        });
        const updatedSettings = yield* settingsService.getSettings;
        const redactedForWork = ServerSettings.redactServerSettingsForClient(updatedSettings, {
          secretReferences: true,
          workspaceProfiles: false,
          workspaceProfileId: work.workspace.id,
        });
        assert.deepStrictEqual(
          redactedForWork.threadViews.map((v) => v.id),
          ["work-triage"],
        );
        const redactedForDefault = ServerSettings.redactServerSettingsForClient(updatedSettings, {
          secretReferences: true,
          workspaceProfiles: false,
          workspaceProfileId: null,
        });
        assert.deepStrictEqual(redactedForDefault.threadViews, []);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "supports built-in immutable Everything workspace (cannot rename/delete, selectable default, union view, concrete ownership on create)",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;

        // Immutable guards on Everything.
        assert.isTrue(
          Exit.isFailure(
            yield* Effect.exit(
              service.renameWorkspace({
                workspaceId: EVERYTHING_WORKSPACE_PROFILE_ID,
                name: "All",
              }),
            ),
          ),
        );
        assert.isTrue(
          Exit.isFailure(
            yield* Effect.exit(
              service.deleteWorkspace({ workspaceId: EVERYTHING_WORKSPACE_PROFILE_ID }),
            ),
          ),
        );
        assert.isTrue(
          Exit.isFailure(
            yield* Effect.exit(
              service.createWorkspace({
                name: "Everything",
                includeExistingThreads: false,
              }),
            ),
          ),
        );

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });

        const tDefault = ThreadId.make("t-ev-default");
        const tWork = ThreadId.make("t-ev-work");
        const tCreatedFromEverything = ThreadId.make("t-ev-created");
        const defaultRow: MockThreadRow = {
          id: tDefault,
          createdAt: "2026-04-06T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        };
        const workRow: MockThreadRow = {
          id: tWork,
          createdAt: "2026-04-06T11:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        };
        yield* insertMockThread(defaultRow);
        yield* insertMockThread(workRow);
        yield* insertMockThread({
          id: tCreatedFromEverything,
          createdAt: "2026-04-06T12:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });

        yield* service.recordThreadCreated({ threadId: tDefault, workspaceProfileId: "default" });
        yield* service.recordThreadCreated({
          threadId: tWork,
          workspaceProfileId: work.workspace.id,
        });
        // Creating while in Everything records ownership in the default concrete workspace (not "everything").
        yield* service.recordThreadCreated({
          threadId: tCreatedFromEverything,
          workspaceProfileId: EVERYTHING_WORKSPACE_PROFILE_ID,
        });
        const createdRows = yield* store.listByThreadId(tCreatedFromEverything);
        assert.deepStrictEqual(
          createdRows.map((row) => row.workspaceId),
          ["default"],
        );

        // Everything CAN be set as environment default -> vanilla clients see union of all non-archived threads.
        yield* service.setDefaultWorkspace({ workspaceId: EVERYTHING_WORKSPACE_PROFILE_ID });
        const vanillaProjected = yield* service.projectShellsForVanilla([
          makeMockShell(defaultRow),
          makeMockShell(workRow),
        ]);
        assert.isNull(vanillaProjected.find((t) => t.id === tDefault)?.archivedAt);
        assert.isNull(vanillaProjected.find((t) => t.id === tWork)?.archivedAt);
        assert.deepStrictEqual(yield* service.listArchivedThreadIdsForWorkspace(), []);

        // Settling from Everything settles across ALL workspaces globally.
        const settledCommands: OrchestrationV2Command[] = [];
        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-settle-everything"),
            threadId: tWork,
            workspaceProfileId: EVERYTHING_WORKSPACE_PROFILE_ID,
          },
          (command) =>
            Effect.sync(() => {
              settledCommands.push(command);
              return { sequence: 1, replayed: false };
            }),
        );
        assert.strictEqual(settledCommands.filter((c) => c.type === "thread.settle").length, 1);
        const workRowsAfterSettle = yield* store.listByThreadId(tWork);
        assert.isNotNull(
          workRowsAfterSettle.find((r) => r.workspaceId === work.workspace.id)?.settledAt,
        );
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "deleteWorkspace handles unsettledThreadsAction move-to-default, move-to-other, and settle-with-consensus",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;

        const wsA = yield* service.createWorkspace({
          name: "Alpha",
          includeExistingThreads: false,
        });
        const wsB = yield* service.createWorkspace({ name: "Beta", includeExistingThreads: false });
        const wsC = yield* service.createWorkspace({
          name: "Gamma",
          includeExistingThreads: false,
        });

        const tMoveDefault = ThreadId.make("t-del-move-default");
        const tMoveOther = ThreadId.make("t-del-move-other");
        const tSettleSolo = ThreadId.make("t-del-settle-solo");
        const tSettleShared = ThreadId.make("t-del-settle-shared");

        for (const id of [tMoveDefault, tMoveOther, tSettleSolo, tSettleShared]) {
          yield* insertMockThread({
            id,
            createdAt: "2026-04-07T10:00:00.000Z",
            settledOverride: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          });
        }

        // Alpha owns tMoveDefault -> delete Alpha with move to default.
        yield* service.recordThreadCreated({
          threadId: tMoveDefault,
          workspaceProfileId: wsA.workspace.id,
        });
        yield* service.deleteWorkspace({
          workspaceId: wsA.workspace.id,
          unsettledThreadsAction: { kind: "move", targetWorkspaceId: "default" },
        });
        const movedDefaultRows = yield* store.listByThreadId(tMoveDefault);
        assert.deepStrictEqual(
          movedDefaultRows.map((row) => row.workspaceId),
          ["default"],
        );
        assert.isNull(movedDefaultRows[0]?.settledAt);

        // Beta owns tMoveOther -> delete Beta with move to Gamma.
        yield* service.recordThreadCreated({
          threadId: tMoveOther,
          workspaceProfileId: wsB.workspace.id,
        });
        yield* service.deleteWorkspace({
          workspaceId: wsB.workspace.id,
          unsettledThreadsAction: { kind: "move", targetWorkspaceId: wsC.workspace.id },
        });
        const movedOtherRows = yield* store.listByThreadId(tMoveOther);
        assert.deepStrictEqual(
          movedOtherRows.map((row) => row.workspaceId),
          [wsC.workspace.id],
        );
        assert.isNull(movedOtherRows[0]?.settledAt);

        // Gamma owns tSettleSolo alone AND shares tSettleShared with default (active in both).
        yield* service.recordThreadCreated({
          threadId: tSettleSolo,
          workspaceProfileId: wsC.workspace.id,
        });
        yield* service.recordThreadCreated({
          threadId: tSettleShared,
          workspaceProfileId: "default",
        });
        yield* service.setThreadVisibility({
          threadId: tSettleShared,
          workspaceId: wsC.workspace.id,
          visible: true,
        });

        const reconciled: OrchestrationV2Command[] = [];
        yield* service.deleteWorkspace(
          {
            workspaceId: wsC.workspace.id,
            unsettledThreadsAction: { kind: "settle" },
          },
          (commands) =>
            Effect.sync(() => {
              reconciled.push(...commands);
            }),
        );
        // tSettleSolo (no remaining active workspace) MUST be globally settled;
        // tSettleShared (still active in default) MUST NOT be globally settled!
        const settledIds = reconciled
          .filter(
            (c): c is Extract<OrchestrationV2Command, { type: "thread.settle" }> =>
              c.type === "thread.settle",
          )
          .map((c) => c.threadId);
        assert.include(settledIds, tSettleSolo);
        assert.notInclude(settledIds, tSettleShared);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "filters ProjectionStore.listOlderSettledThreads counts and pages per workspace and enforces global settlement",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });

        const tLegacyDefaultSettled = ThreadId.make("t-older-legacy");
        const tWorkSettled = ThreadId.make("t-older-work");
        const tPartialSettled = ThreadId.make("t-older-partial");

        yield* insertMockThread({
          id: tLegacyDefaultSettled,
          createdAt: "2026-04-01T09:00:00.000Z",
          settledOverride: "settled",
          settledAt: "2026-04-01T09:30:00.000Z",
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: tWorkSettled,
          createdAt: "2026-04-01T10:00:00.000Z",
          settledOverride: "settled",
          settledAt: "2026-04-01T10:30:00.000Z",
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: tPartialSettled,
          createdAt: "2026-04-01T11:00:00.000Z",
          settledOverride: "settled",
          settledAt: "2026-04-01T11:30:00.000Z",
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });

        // tWorkSettled belongs to Work only (settled).
        // tPartialSettled belongs to both Work (settled) and Default (NOT settled yet!).
        yield* store.upsertMany([
          {
            threadId: tWorkSettled,
            workspaceId: work.workspace.id,
            seenAt: IsoDateTime.make("2026-04-01T10:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-01T10:00:00.000Z"),
            sentFromWorkspaceId: null,
            settledAt: IsoDateTime.make("2026-04-01T10:30:00.000Z"),
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
          {
            threadId: tPartialSettled,
            workspaceId: work.workspace.id,
            seenAt: IsoDateTime.make("2026-04-01T11:00:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: null,
            settledAt: IsoDateTime.make("2026-04-01T11:30:00.000Z"),
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
          {
            threadId: tPartialSettled,
            workspaceId: "default",
            seenAt: IsoDateTime.make("2026-04-01T11:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-01T11:00:00.000Z"),
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
        ]);

        const activeConcreteWorkspaceIds = ["default", work.workspace.id];
        const before = { settledAt: IsoDateTime.make("2026-04-02T00:00:00.000Z") };
        const sumCounts = (counts: ReadonlyArray<{ readonly count: number }>) =>
          counts.reduce((acc, row) => acc + row.count, 0);

        const workPage = yield* projectionStore.listOlderSettledThreads({
          before,
          limit: 20,
          workspaceFilter: {
            workspaceId: work.workspace.id,
            isDefaultConcreteWorkspace: false,
            activeConcreteWorkspaceIds,
          },
        });
        assert.deepStrictEqual(workPage.threadIds, [tWorkSettled]);
        const workCounts = yield* projectionStore.listOlderSettledThreads({
          before,
          limit: 0,
          workspaceFilter: {
            workspaceId: work.workspace.id,
            isDefaultConcreteWorkspace: false,
            activeConcreteWorkspaceIds,
          },
        });
        assert.strictEqual(sumCounts(workCounts.counts), 1);

        const defaultPage = yield* projectionStore.listOlderSettledThreads({
          before,
          limit: 20,
          workspaceFilter: {
            workspaceId: "default",
            isDefaultConcreteWorkspace: true,
            activeConcreteWorkspaceIds,
          },
        });
        assert.deepStrictEqual(defaultPage.threadIds, [tLegacyDefaultSettled]);
        const defaultCounts = yield* projectionStore.listOlderSettledThreads({
          before,
          limit: 0,
          workspaceFilter: {
            workspaceId: "default",
            isDefaultConcreteWorkspace: true,
            activeConcreteWorkspaceIds,
          },
        });
        assert.strictEqual(sumCounts(defaultCounts.counts), 1);

        // Everything passes no per-workspace membership restriction -> sees all older settled threads.
        const everythingPage = yield* projectionStore.listOlderSettledThreads({
          before,
          limit: 20,
        });
        assert.include(everythingPage.threadIds, tLegacyDefaultSettled);
        assert.include(everythingPage.threadIds, tWorkSettled);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "streams workspaceProfiles.subscribeThreadStates over WS RPC and recovers across reconnects",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;

        const t1 = ThreadId.make("t-rpc-1");
        const t2 = ThreadId.make("t-rpc-2");
        yield* insertMockThread({
          id: t1,
          createdAt: "2026-04-08T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: t2,
          createdAt: "2026-04-08T10:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* service.recordThreadCreated({ threadId: t1, workspaceProfileId: "default" });

        const subscribeRpc = Rpc.make(WS_METHODS.workspaceProfilesSubscribeThreadStates, {
          payload: Schema.Struct({}),
          success: WorkspaceThreadStateStreamEvent,
          error: WorkspaceProfileError,
          stream: true,
        });
        const rpcGroup = RpcGroup.make(subscribeRpc);
        const rpcLayer = rpcGroup.toLayer({
          [WS_METHODS.workspaceProfilesSubscribeThreadStates]: () =>
            service.subscribeThreadStates(),
        });

        const client = yield* RpcTest.makeClient(rpcGroup).pipe(Effect.provide(rpcLayer));

        // First connection receives initial snapshot + live upsert when t2 is created.
        const firstTwoFiber = yield* client[WS_METHODS.workspaceProfilesSubscribeThreadStates](
          {},
        ).pipe(Stream.take(2), Stream.runCollect, Effect.forkChild);
        yield* Effect.yieldNow;
        yield* service.recordThreadCreated({ threadId: t2, workspaceProfileId: "default" });
        const firstEvents = Array.from(yield* Fiber.join(firstTwoFiber));
        assert.strictEqual(firstEvents[0]?.kind, "snapshot");
        assert.strictEqual(firstEvents[1]?.kind, "upsert");

        // Reconnect: new subscription immediately gets fresh snapshot containing BOTH t1 and t2.
        const reconnectFirst = Array.from(
          yield* client[WS_METHODS.workspaceProfilesSubscribeThreadStates]({}).pipe(
            Stream.take(1),
            Stream.runCollect,
          ),
        );
        assert.strictEqual(reconnectFirst[0]?.kind, "snapshot");
        if (reconnectFirst[0]?.kind === "snapshot") {
          assert.deepStrictEqual(
            reconnectFirst[0].states.map((s) => s.threadId).toSorted(),
            [t1, t2].toSorted(),
          );
        }
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "sets sentFromWorkspaceId only on explicit cross-workspace Show in workspace and clears it on recipient thread.visit",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });
        const t1 = ThreadId.make("t-explicit-send");
        yield* insertMockThread({
          id: t1,
          createdAt: "2026-04-09T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* service.recordThreadCreated({ threadId: t1, workspaceProfileId: "default" });

        // Normal creation does not set sentFromWorkspaceId.
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;
        const initialRows = yield* store.listByThreadId(t1);
        assert.isNull(initialRows[0]?.sentFromWorkspaceId);

        // Activating without sentFromWorkspaceId or self-sending never stamps sentFromWorkspaceId.
        const selfSent = yield* service.setThreadVisibility({
          threadId: t1,
          workspaceId: work.workspace.id,
          visible: true,
          sentFromWorkspaceId: work.workspace.id,
        });
        assert.isNull(
          selfSent.states.find((entry) => entry.workspaceId === work.workspace.id)
            ?.sentFromWorkspaceId,
        );

        // Explicit Show in workspace from default -> work stamps sentFromWorkspaceId = "default".
        const sent = yield* service.setThreadVisibility({
          threadId: t1,
          workspaceId: work.workspace.id,
          visible: true,
          sentFromWorkspaceId: "default",
        });
        assert.strictEqual(
          sent.states.find((entry) => entry.workspaceId === work.workspace.id)?.sentFromWorkspaceId,
          "default",
        );

        // Visiting from Everything or from default does NOT clear work's sentFromWorkspaceId.
        yield* service.dispatchCommand(
          {
            type: "thread.visit",
            commandId: CommandId.make("cmd-visit-everything"),
            threadId: t1,
            visitedAt: IsoDateTime.make("2026-04-09T10:05:00.000Z"),
            opened: true,
            workspaceProfileId: EVERYTHING_WORKSPACE_PROFILE_ID,
          },
          () => Effect.succeed({ sequence: 1, replayed: false }),
        );
        yield* service.dispatchCommand(
          {
            type: "thread.visit",
            commandId: CommandId.make("cmd-visit-default"),
            threadId: t1,
            visitedAt: IsoDateTime.make("2026-04-09T10:06:00.000Z"),
            opened: true,
            workspaceProfileId: "default",
          },
          () => Effect.succeed({ sequence: 2, replayed: false }),
        );
        const afterOtherVisits = yield* store.listByThreadId(t1);
        assert.strictEqual(
          afterOtherVisits.find((entry) => entry.workspaceId === work.workspace.id)
            ?.sentFromWorkspaceId,
          "default",
        );

        // Visiting from work clears work's sentFromWorkspaceId.
        yield* service.dispatchCommand(
          {
            type: "thread.visit",
            commandId: CommandId.make("cmd-visit-work"),
            threadId: t1,
            visitedAt: IsoDateTime.make("2026-04-09T10:07:00.000Z"),
            opened: true,
            workspaceProfileId: work.workspace.id,
          },
          () => Effect.succeed({ sequence: 3, replayed: false }),
        );
        const afterRecipientVisit = yield* store.listByThreadId(t1);
        assert.isNull(
          afterRecipientVisit.find((entry) => entry.workspaceId === work.workspace.id)
            ?.sentFromWorkspaceId,
        );
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "rejects setThreadVisibility on subthreads and preserves direct subagent settling/archiving parity without touching parent workspace rows",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });

        const parentId = ThreadId.make("t-parity-parent");
        const subagentId = ThreadId.make("t-parity-subagent");
        const nestedSubagentId = ThreadId.make("t-parity-nested-subagent");
        const sideChatId = ThreadId.make("t-parity-sidechat");
        const createdSubagentId = ThreadId.make("t-parity-created-subagent");

        yield* insertMockThread({
          id: parentId,
          createdAt: "2026-04-10T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: subagentId,
          createdAt: "2026-04-10T10:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: "subagent",
          },
        });
        yield* insertMockThread({
          id: nestedSubagentId,
          createdAt: "2026-04-10T10:02:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: parentId,
            parentThreadId: subagentId,
            relationshipToParent: "subagent",
          },
        });
        yield* insertMockThread({
          id: sideChatId,
          createdAt: "2026-04-10T10:03:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: "fork",
            sideChat: true,
          },
        });

        // Parent is active in BOTH default and Work (multi-workspace consensus applies to parent).
        yield* service.recordThreadCreated({ threadId: parentId, workspaceProfileId: "default" });
        yield* service.setThreadVisibility({
          threadId: parentId,
          workspaceId: work.workspace.id,
          visible: true,
        });

        // setThreadVisibility MUST reject every subthread kind and create ZERO rows.
        for (const nonListedId of [subagentId, nestedSubagentId, sideChatId]) {
          const exit = yield* Effect.exit(
            service.setThreadVisibility({
              threadId: nonListedId,
              workspaceId: work.workspace.id,
              visible: true,
            }),
          );
          assert.isTrue(Exit.isFailure(exit));
          assert.deepStrictEqual(yield* store.listByThreadId(nonListedId), []);
        }

        const dispatched: OrchestrationV2Command[] = [];
        let seq = 1;
        const dispatchGlobal = (command: OrchestrationV2Command) =>
          Effect.gen(function* () {
            dispatched.push(command);
            if (command.type === "thread.create") {
              yield* insertMockThread({
                id: command.threadId,
                createdAt: "2026-04-10T10:05:00.000Z",
                settledOverride: null,
                settledAt: null,
                archivedAt: null,
                pinnedAt: null,
                group: null,
                lineage: {
                  rootThreadId: parentId,
                  parentThreadId: parentId,
                  relationshipToParent: "subagent",
                },
              });
            }
            seq += 1;
            return { sequence: seq, replayed: false };
          });

        // thread.create with delegatedFrom never writes workspace state rows.
        yield* service.dispatchCommand(
          {
            type: "thread.create",
            commandId: CommandId.make("cmd-create-subagent-direct"),
            createdBy: "agent",
            creationSource: "mcp",
            workspaceProfileId: work.workspace.id,
            threadId: createdSubagentId,
            projectId: PROJECT_ID,
            title: "Subagent",
            modelSelection: { instanceId: PROVIDER_ID, model: "gpt-5" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            delegatedFrom: {
              environmentId: EnvironmentId.make("env:caller"),
              threadId: parentId,
              title: "Parent",
            },
          },
          dispatchGlobal,
        );
        assert.deepStrictEqual(yield* store.listByThreadId(createdSubagentId), []);

        // Subagent settle, unsettle, auto-settle, archive, and unarchive bypass workspace consensus
        // completely across custom workspace, default, and Everything, never create rows, and never
        // alter the parent's workspace state rows.
        const parentBefore = yield* store.listByThreadId(parentId);
        for (const wsId of [work.workspace.id, "default", EVERYTHING_WORKSPACE_PROFILE_ID]) {
          yield* service.dispatchCommand(
            {
              type: "thread.settle",
              commandId: CommandId.make(`cmd-sub-settle-${wsId}`),
              threadId: subagentId,
              workspaceProfileId: wsId,
            },
            dispatchGlobal,
          );
          yield* service.dispatchCommand(
            {
              type: "thread.unsettle",
              commandId: CommandId.make(`cmd-sub-unsettle-${wsId}`),
              threadId: subagentId,
              workspaceProfileId: wsId,
              reason: "user",
            },
            dispatchGlobal,
          );
        }
        yield* service.dispatchCommand(
          {
            type: "thread.auto-settle",
            commandId: CommandId.make("cmd-sub-autosettle"),
            threadId: subagentId,
            snapshotAt: DateTime.makeUnsafe("2026-04-10T10:10:00.000Z"),
          },
          dispatchGlobal,
        );
        yield* service.dispatchCommand(
          {
            type: "thread.archive",
            commandId: CommandId.make("cmd-sub-archive"),
            threadId: subagentId,
            workspaceProfileId: work.workspace.id,
          },
          dispatchGlobal,
        );
        yield* service.dispatchCommand(
          {
            type: "thread.unarchive",
            commandId: CommandId.make("cmd-sub-unarchive"),
            threadId: subagentId,
            workspaceProfileId: work.workspace.id,
          },
          dispatchGlobal,
        );

        assert.strictEqual(dispatched.filter((c) => c.type === "thread.settle").length, 3);
        assert.strictEqual(dispatched.filter((c) => c.type === "thread.unsettle").length, 3);
        assert.strictEqual(dispatched.filter((c) => c.type === "thread.auto-settle").length, 1);
        assert.strictEqual(dispatched.filter((c) => c.type === "thread.archive").length, 1);
        assert.strictEqual(dispatched.filter((c) => c.type === "thread.unarchive").length, 1);
        assert.deepStrictEqual(yield* store.listByThreadId(subagentId), []);
        assert.deepStrictEqual(yield* store.listByThreadId(parentId), parentBefore);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "projects subthreads for vanilla clients using ancestor workspace visibility while preserving subthread settle/archive state",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });

        const workParentId = ThreadId.make("t-van-work-parent");
        const workSubId = ThreadId.make("t-van-work-sub");
        const workNestedSubId = ThreadId.make("t-van-work-nested-sub");
        const legacyParentId = ThreadId.make("t-van-legacy-parent");
        const legacySubId = ThreadId.make("t-van-legacy-sub");

        const workParentRow: MockThreadRow = {
          id: workParentId,
          createdAt: "2026-04-11T10:00:00.000Z",
          settledOverride: "settled",
          settledAt: "2026-04-11T11:00:00.000Z",
          archivedAt: null,
          pinnedAt: "2026-04-11T10:05:00.000Z",
          group: { id: "g-work", name: "Work Group" },
        };
        const workSubRow: MockThreadRow = {
          id: workSubId,
          createdAt: "2026-04-11T10:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: workParentId,
            parentThreadId: workParentId,
            relationshipToParent: "subagent",
          },
        };
        const workNestedSubRow: MockThreadRow = {
          id: workNestedSubId,
          createdAt: "2026-04-11T10:02:00.000Z",
          settledOverride: "settled",
          settledAt: "2026-04-11T12:00:00.000Z",
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: workParentId,
            parentThreadId: workSubId,
            relationshipToParent: "subagent",
          },
        };
        const legacyParentRow: MockThreadRow = {
          id: legacyParentId,
          createdAt: "2026-04-11T10:03:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        };
        const legacySubRow: MockThreadRow = {
          id: legacySubId,
          createdAt: "2026-04-11T10:04:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: legacyParentId,
            parentThreadId: legacyParentId,
            relationshipToParent: "subagent",
          },
        };

        for (const row of [
          workParentRow,
          workSubRow,
          workNestedSubRow,
          legacyParentRow,
          legacySubRow,
        ]) {
          yield* insertMockThread(row);
        }
        // Only workParentId has explicit Work row; legacyParentId stays unmaterialized (default).
        yield* service.recordThreadCreated({
          threadId: workParentId,
          workspaceProfileId: work.workspace.id,
        });
        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-settle-van-parent"),
            threadId: workParentId,
            workspaceProfileId: work.workspace.id,
          },
          () => Effect.succeed({ sequence: 1, replayed: false }),
        );

        // Project ONLY the subagent shells (without passing parent shells in the array) to test ancestor DB lookup!
        const subShells = [
          makeMockShell(workSubRow),
          makeMockShell(workNestedSubRow),
          makeMockShell(legacySubRow),
        ];

        const inWork = yield* service.projectShellsForVanilla(subShells, work.workspace.id);
        const workSubInWork = inWork.find((s) => s.id === workSubId)!;
        const workNestedInWork = inWork.find((s) => s.id === workNestedSubId)!;
        const legacySubInWork = inWork.find((s) => s.id === legacySubId)!;

        // Work subagents stay visible (unarchived) in Work and keep their OWN settledOverride/pinned/group.
        assert.isNull(workSubInWork.archivedAt);
        assert.isNull(workSubInWork.settledOverride);
        assert.isNull(workSubInWork.pinnedAt);
        assert.isNull(workSubInWork.group);
        assert.isNull(workNestedInWork.archivedAt);
        assert.strictEqual(workNestedInWork.settledOverride, "settled");
        // Legacy default parent's subagent is archived when viewing Work.
        assert.isNotNull(legacySubInWork.archivedAt);

        // In default workspace, Work's subagents are archived while legacy default parent's subagent is visible.
        const inDefault = yield* service.projectShellsForVanilla(subShells, "default");
        assert.isNotNull(inDefault.find((s) => s.id === workSubId)?.archivedAt);
        assert.isNotNull(inDefault.find((s) => s.id === workNestedSubId)?.archivedAt);
        assert.isNull(inDefault.find((s) => s.id === legacySubId)?.archivedAt);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "copyThreadWorkspacesOnPromote copies all accessible workspaces from former top-level ancestor (explicit and legacy) and clearSubthreadWorkspaceStates removes stray rows",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });
        const side = yield* service.createWorkspace({
          name: "Side",
          includeExistingThreads: false,
        });

        const multiParentId = ThreadId.make("t-promote-multi-parent");
        const midSubId = ThreadId.make("t-promote-mid-sub");
        const promotedId = ThreadId.make("t-promote-target");
        const legacyParentId = ThreadId.make("t-promote-legacy-parent");
        const promotedFromLegacyId = ThreadId.make("t-promote-from-legacy");

        yield* insertMockThread({
          id: multiParentId,
          createdAt: "2026-04-12T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: midSubId,
          createdAt: "2026-04-12T10:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: multiParentId,
            parentThreadId: multiParentId,
            relationshipToParent: "subagent",
          },
        });
        // Promoted thread is already listed after reparent mutation and happens to be settled itself.
        yield* insertMockThread({
          id: promotedId,
          createdAt: "2026-04-12T10:02:00.000Z",
          settledOverride: "settled",
          settledAt: "2026-04-12T10:30:00.000Z",
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: legacyParentId,
          createdAt: "2026-04-12T10:03:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: promotedFromLegacyId,
          createdAt: "2026-04-12T10:04:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });

        // multiParentId accesses default (settled) + Work (active), and is archived in Side.
        yield* store.upsertMany([
          {
            threadId: multiParentId,
            workspaceId: "default",
            seenAt: IsoDateTime.make("2026-04-12T10:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-12T10:00:00.000Z"),
            sentFromWorkspaceId: null,
            settledAt: IsoDateTime.make("2026-04-12T10:15:00.000Z"),
            archivedAt: null,
            pinnedAt: IsoDateTime.make("2026-04-12T10:05:00.000Z"),
            group: { id: "g1", name: "Parent Group" },
          },
          {
            threadId: multiParentId,
            workspaceId: work.workspace.id,
            seenAt: IsoDateTime.make("2026-04-12T10:00:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: "default",
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
          {
            threadId: multiParentId,
            workspaceId: side.workspace.id,
            seenAt: IsoDateTime.make("2026-04-12T10:00:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: IsoDateTime.make("2026-04-12T10:20:00.000Z"),
            pinnedAt: null,
            group: null,
          },
        ]);

        // Watch stream events during promotion from nested midSubId -> resolves through multiParentId!
        const eventFiber = yield* service
          .subscribeThreadStates()
          .pipe(Stream.take(2), Stream.runCollect, Effect.forkChild);
        yield* Effect.yieldNow;

        const copied = yield* service.copyThreadWorkspacesOnPromote({
          sourceThreadId: midSubId,
          promotedThreadId: promotedId,
        });
        assert.deepStrictEqual(
          copied.map((entry) => entry.workspaceId).toSorted(),
          ["default", work.workspace.id].toSorted(),
        );
        for (const entry of copied) {
          assert.isNull(entry.archivedAt);
          assert.isNull(entry.pinnedAt);
          assert.isNull(entry.group);
          assert.isNull(entry.sentFromWorkspaceId);
          assert.strictEqual(entry.settledAt, IsoDateTime.make("2026-04-12T10:30:00.000Z"));
        }

        const events = Array.from(yield* Fiber.join(eventFiber));
        assert.strictEqual(events[1]?.kind, "upsert");
        if (events[1]?.kind === "upsert") {
          assert.deepStrictEqual(
            events[1].entries.map((entry) => entry.workspaceId).toSorted(),
            ["default", work.workspace.id].toSorted(),
          );
        }

        // Legacy unmaterialized parent (0 rows) falls back to default concrete workspace.
        const copiedFromLegacy = yield* service.copyThreadWorkspacesOnPromote({
          sourceThreadId: legacyParentId,
          promotedThreadId: promotedFromLegacyId,
        });
        assert.deepStrictEqual(
          copiedFromLegacy.map((entry) => entry.workspaceId),
          ["default"],
        );
        assert.isNull(copiedFromLegacy[0]?.settledAt);

        // clearSubthreadWorkspaceStates cleans up any stray rows and emits thread.states.replaced.
        yield* store.upsertMany([
          {
            threadId: midSubId,
            workspaceId: work.workspace.id,
            seenAt: IsoDateTime.make("2026-04-12T10:01:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
        ]);
        const clearEventFiber = yield* service
          .subscribeThreadStates()
          .pipe(Stream.take(2), Stream.runCollect, Effect.forkChild);
        yield* Effect.yieldNow;

        yield* service.clearSubthreadWorkspaceStates(midSubId);
        assert.deepStrictEqual(yield* store.listByThreadId(midSubId), []);
        const clearEvents = Array.from(yield* Fiber.join(clearEventFiber));
        assert.strictEqual(clearEvents[1]?.kind, "thread.states.replaced");
        if (clearEvents[1]?.kind === "thread.states.replaced") {
          assert.strictEqual(clearEvents[1].threadId, midSubId);
          assert.deepStrictEqual(clearEvents[1].entries, []);
        }
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "inheritThreadWorkspaces copies single and multi-workspace affinity from settled or active top-level threads, syncs group, and sets sentFromWorkspaceId and settledAt to null",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;
        const settingsService = yield* ServerSettings.ServerSettingsService;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });
        const papa = yield* service.createWorkspace({
          name: "Papa",
          includeExistingThreads: false,
        });

        const singleSourceId = ThreadId.make("t-inherit-single-src");
        const singleTargetId = ThreadId.make("t-inherit-single-dst");
        const multiSourceId = ThreadId.make("t-inherit-multi-src");
        const multiTargetId = ThreadId.make("t-inherit-multi-dst");
        const group: ThreadGroup = { id: "grp-spawn", name: "Spawned" };

        for (const id of [singleSourceId, singleTargetId, multiSourceId, multiTargetId]) {
          yield* insertMockThread({
            id,
            createdAt: "2026-04-13T10:00:00.000Z",
            settledOverride: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          });
        }

        // Single-workspace source is settled in Papa with a sentFromWorkspaceId badge.
        yield* store.upsert({
          threadId: singleSourceId,
          workspaceId: papa.workspace.id,
          seenAt: IsoDateTime.make("2026-04-13T10:00:00.000Z"),
          lastSentAt: IsoDateTime.make("2026-04-13T10:00:00.000Z"),
          sentFromWorkspaceId: "default",
          settledAt: IsoDateTime.make("2026-04-13T10:10:00.000Z"),
          archivedAt: null,
          pinnedAt: IsoDateTime.make("2026-04-13T10:05:00.000Z"),
          group: { id: "grp-parent", name: "Parent" },
        });

        const singleInherited = yield* service.inheritThreadWorkspaces({
          sourceThreadId: singleSourceId,
          targetThreadId: singleTargetId,
        });
        assert.deepStrictEqual(
          singleInherited.map((entry) => entry.workspaceId),
          [papa.workspace.id],
        );
        assert.isNull(singleInherited[0]?.sentFromWorkspaceId);
        assert.isNull(singleInherited[0]?.settledAt);
        assert.isNull(singleInherited[0]?.archivedAt);
        assert.isNull(singleInherited[0]?.pinnedAt);
        assert.isNull(singleInherited[0]?.group);
        assert.isNotNull(singleInherited[0]?.lastSentAt);

        // Multi-workspace source is active in Work and settled in Papa.
        yield* store.upsertMany([
          {
            threadId: multiSourceId,
            workspaceId: work.workspace.id,
            seenAt: IsoDateTime.make("2026-04-13T10:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-13T10:00:00.000Z"),
            sentFromWorkspaceId: "default",
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
          {
            threadId: multiSourceId,
            workspaceId: papa.workspace.id,
            seenAt: IsoDateTime.make("2026-04-13T10:00:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: work.workspace.id,
            settledAt: IsoDateTime.make("2026-04-13T10:15:00.000Z"),
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
        ]);

        const multiInherited = yield* service.inheritThreadWorkspaces({
          sourceThreadId: multiSourceId,
          targetThreadId: multiTargetId,
          group,
        });
        assert.deepStrictEqual(
          multiInherited.map((entry) => entry.workspaceId).toSorted(),
          [work.workspace.id, papa.workspace.id].toSorted(),
        );
        for (const entry of multiInherited) {
          assert.isNull(entry.sentFromWorkspaceId);
          assert.isNull(entry.settledAt);
          assert.isNull(entry.archivedAt);
          assert.isNull(entry.pinnedAt);
          assert.deepStrictEqual(entry.group, group);
        }

        const settings = yield* settingsService.getSettings;
        const scoped = `${ENV_ID}:${multiTargetId}`;
        for (const wsId of [work.workspace.id, papa.workspace.id]) {
          const ws = settings.workspaces.find((candidate) => candidate.id === wsId);
          assert.deepStrictEqual(ws?.defaultViewGroups?.[scoped], group);
        }
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "inheritThreadWorkspaces resolves through nested subagents to top-level ancestor, ignores archived workspaces, and falls back when unmaterialized or null source",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });
        const side = yield* service.createWorkspace({
          name: "Side",
          includeExistingThreads: false,
        });

        const rootId = ThreadId.make("t-inherit-root");
        const childSubId = ThreadId.make("t-inherit-sub-1");
        const grandChildSubId = ThreadId.make("t-inherit-sub-2");
        const spawnedFromSubId = ThreadId.make("t-inherit-from-sub");
        const archivedSourceId = ThreadId.make("t-inherit-archived-src");
        const spawnedFromArchivedId = ThreadId.make("t-inherit-from-archived");
        const legacySourceId = ThreadId.make("t-inherit-legacy-src");
        const spawnedFromLegacyId = ThreadId.make("t-inherit-from-legacy");
        const spawnedFromNullId = ThreadId.make("t-inherit-from-null");
        const spawnedWithFallbackId = ThreadId.make("t-inherit-with-fallback");

        for (const row of [
          { id: rootId },
          {
            id: childSubId,
            lineage: {
              rootThreadId: rootId,
              parentThreadId: rootId,
              relationshipToParent: "subagent" as const,
            },
          },
          {
            id: grandChildSubId,
            lineage: {
              rootThreadId: rootId,
              parentThreadId: childSubId,
              relationshipToParent: "subagent" as const,
            },
          },
          { id: spawnedFromSubId },
          { id: archivedSourceId },
          { id: spawnedFromArchivedId },
          { id: legacySourceId },
          { id: spawnedFromLegacyId },
          { id: spawnedFromNullId },
          { id: spawnedWithFallbackId },
        ]) {
          yield* insertMockThread({
            id: row.id,
            createdAt: "2026-04-13T11:00:00.000Z",
            settledOverride: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
            ...(row.lineage === undefined ? {} : { lineage: row.lineage }),
          });
        }

        // Root is visible in Work and archived in Side.
        yield* store.upsertMany([
          {
            threadId: rootId,
            workspaceId: work.workspace.id,
            seenAt: IsoDateTime.make("2026-04-13T11:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-13T11:00:00.000Z"),
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
          {
            threadId: rootId,
            workspaceId: side.workspace.id,
            seenAt: IsoDateTime.make("2026-04-13T11:00:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: IsoDateTime.make("2026-04-13T11:05:00.000Z"),
            pinnedAt: null,
            group: null,
          },
          {
            threadId: archivedSourceId,
            workspaceId: work.workspace.id,
            seenAt: IsoDateTime.make("2026-04-13T11:00:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: IsoDateTime.make("2026-04-13T11:05:00.000Z"),
            pinnedAt: null,
            group: null,
          },
        ]);

        // Nested subagent inherits Work (and skips archived Side).
        const fromSub = yield* service.inheritThreadWorkspaces({
          sourceThreadId: grandChildSubId,
          targetThreadId: spawnedFromSubId,
        });
        assert.deepStrictEqual(
          fromSub.map((entry) => entry.workspaceId),
          [work.workspace.id],
        );

        // Source with only archived rows falls back to default concrete workspace.
        const fromArchived = yield* service.inheritThreadWorkspaces({
          sourceThreadId: archivedSourceId,
          targetThreadId: spawnedFromArchivedId,
        });
        assert.deepStrictEqual(
          fromArchived.map((entry) => entry.workspaceId),
          ["default"],
        );

        // Unmaterialized legacy source (0 rows) falls back to default concrete workspace.
        const fromLegacy = yield* service.inheritThreadWorkspaces({
          sourceThreadId: legacySourceId,
          targetThreadId: spawnedFromLegacyId,
        });
        assert.deepStrictEqual(
          fromLegacy.map((entry) => entry.workspaceId),
          ["default"],
        );

        // Null source falls back to default concrete workspace (or explicit fallbackWorkspaceProfileId).
        const fromNull = yield* service.inheritThreadWorkspaces({
          sourceThreadId: null,
          targetThreadId: spawnedFromNullId,
        });
        assert.deepStrictEqual(
          fromNull.map((entry) => entry.workspaceId),
          ["default"],
        );

        const withFallback = yield* service.inheritThreadWorkspaces({
          sourceThreadId: null,
          targetThreadId: spawnedWithFallbackId,
          fallbackWorkspaceProfileId: side.workspace.id,
        });
        assert.deepStrictEqual(
          withFallback.map((entry) => entry.workspaceId),
          [side.workspace.id],
        );
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "inheritThreadWorkspaces refuses non-listed targets, publishes live upserts, is idempotent on retries, and Everything forks inherit source workspaces",
    () =>
      Effect.gen(function* () {
        yield* runMigrations();
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });
        const side = yield* service.createWorkspace({
          name: "Side",
          includeExistingThreads: false,
        });

        const sourceId = ThreadId.make("t-inherit-guard-src");
        const targetSubagentId = ThreadId.make("t-inherit-target-sub");
        const targetSideChatId = ThreadId.make("t-inherit-target-sidechat");
        const targetWorkflowId = ThreadId.make("t-inherit-target-workflow");
        const targetListedId = ThreadId.make("t-inherit-target-listed");
        const forkEverythingId = ThreadId.make("t-fork-everything-target");
        const forkConcreteId = ThreadId.make("t-fork-concrete-target");
        const forkSideChatId = ThreadId.make("t-fork-sidechat-target");

        yield* insertMockThread({
          id: sourceId,
          createdAt: "2026-04-13T12:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: targetSubagentId,
          createdAt: "2026-04-13T12:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: sourceId,
            parentThreadId: sourceId,
            relationshipToParent: "subagent",
          },
        });
        yield* insertMockThread({
          id: targetSideChatId,
          createdAt: "2026-04-13T12:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: sourceId,
            parentThreadId: sourceId,
            relationshipToParent: "fork",
            sideChat: true,
          },
        });
        yield* insertMockThread({
          id: targetWorkflowId,
          createdAt: "2026-04-13T12:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: targetWorkflowId,
            parentThreadId: null,
            relationshipToParent: null,
            workflowStep: true,
          },
        });
        for (const id of [targetListedId, forkEverythingId, forkConcreteId]) {
          yield* insertMockThread({
            id,
            createdAt: "2026-04-13T12:02:00.000Z",
            settledOverride: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          });
        }
        yield* insertMockThread({
          id: forkSideChatId,
          createdAt: "2026-04-13T12:02:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: sourceId,
            parentThreadId: sourceId,
            relationshipToParent: "fork",
            sideChat: true,
          },
        });

        yield* service.recordThreadCreated({
          threadId: sourceId,
          workspaceProfileId: work.workspace.id,
        });

        // Non-listed targets never get workspace state rows.
        for (const nonListedId of [targetSubagentId, targetSideChatId, targetWorkflowId]) {
          const rows = yield* service.inheritThreadWorkspaces({
            sourceThreadId: sourceId,
            targetThreadId: nonListedId,
          });
          assert.deepStrictEqual(rows, []);
          assert.deepStrictEqual(yield* store.listByThreadId(nonListedId), []);
        }

        // Listed target receives upsert event on pubsub.
        const eventFiber = yield* service
          .subscribeThreadStates()
          .pipe(Stream.take(2), Stream.runCollect, Effect.forkChild);
        yield* Effect.yieldNow;

        const first = yield* service.inheritThreadWorkspaces({
          sourceThreadId: sourceId,
          targetThreadId: targetListedId,
        });
        assert.deepStrictEqual(
          first.map((entry) => entry.workspaceId),
          [work.workspace.id],
        );

        const events = Array.from(yield* Fiber.join(eventFiber));
        assert.strictEqual(events[1]?.kind, "upsert");
        if (events[1]?.kind === "upsert") {
          assert.deepStrictEqual(
            events[1].entries.map((entry) => entry.threadId),
            [targetListedId],
          );
        }

        // User moves targetListedId to Side and settles it; retry must NOT clobber or resurrect Work.
        yield* service.setThreadVisibility({
          threadId: targetListedId,
          workspaceId: side.workspace.id,
          visible: true,
        });
        yield* service.setThreadVisibility({
          threadId: targetListedId,
          workspaceId: work.workspace.id,
          visible: false,
        });
        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-settle-retry-target"),
            threadId: targetListedId,
            workspaceProfileId: side.workspace.id,
          },
          () => Effect.succeed({ sequence: 10, replayed: false }),
        );

        const replayed = yield* service.inheritThreadWorkspaces({
          sourceThreadId: sourceId,
          targetThreadId: targetListedId,
        });
        assert.deepStrictEqual(
          replayed.map((entry) => entry.workspaceId),
          [side.workspace.id],
        );
        assert.isNotNull(replayed[0]?.settledAt);

        // dispatchCommand thread.fork while viewing Everything inherits source workspaces (Work).
        yield* service.dispatchCommand(
          {
            type: "thread.fork",
            commandId: CommandId.make("cmd-fork-everything"),
            createdBy: "user",
            creationSource: "web",
            sourceThreadId: sourceId,
            targetThreadId: forkEverythingId,
            sourcePoint: { type: "latest_stable" },
            workspaceProfileId: EVERYTHING_WORKSPACE_PROFILE_ID,
          },
          () => Effect.succeed({ sequence: 11, replayed: false }),
        );
        assert.deepStrictEqual(
          (yield* store.listByThreadId(forkEverythingId)).map((row) => row.workspaceId),
          [work.workspace.id],
        );

        // dispatchCommand thread.fork while viewing concrete workspace Side records in Side.
        yield* service.dispatchCommand(
          {
            type: "thread.fork",
            commandId: CommandId.make("cmd-fork-concrete"),
            createdBy: "user",
            creationSource: "web",
            sourceThreadId: sourceId,
            targetThreadId: forkConcreteId,
            sourcePoint: { type: "latest_stable" },
            workspaceProfileId: side.workspace.id,
          },
          () => Effect.succeed({ sequence: 12, replayed: false }),
        );
        assert.deepStrictEqual(
          (yield* store.listByThreadId(forkConcreteId)).map((row) => row.workspaceId),
          [side.workspace.id],
        );

        // dispatchCommand thread.fork with sideChat: true writes 0 workspace rows.
        yield* service.dispatchCommand(
          {
            type: "thread.fork",
            commandId: CommandId.make("cmd-fork-sidechat"),
            createdBy: "user",
            creationSource: "web",
            sourceThreadId: sourceId,
            targetThreadId: forkSideChatId,
            sourcePoint: { type: "latest_stable" },
            sideChat: true,
            workspaceProfileId: EVERYTHING_WORKSPACE_PROFILE_ID,
          },
          () => Effect.succeed({ sequence: 13, replayed: false }),
        );
        assert.deepStrictEqual(yield* store.listByThreadId(forkSideChatId), []);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "syncs global orchestration domain events into thread_workspace_state while preserving WS per-workspace isolation",
    () => {
      const sqliteLayer = NodeSqliteClient.layer({ filename: ":memory:" });
      const migratedLayer = Layer.effectDiscard(runMigrations()).pipe(
        Layer.provideMerge(sqliteLayer),
      );
      const settingsLayer = ServerSettings.layerTest();
      const envLayer = Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
        getEnvironmentId: Effect.succeed(ENV_ID),
      });
      const eventStoreLayer = OrchestrationEventStore.layer.pipe(Layer.provideMerge(migratedLayer));
      const storeLayer = WorkspaceProfileStore.layer.pipe(Layer.provide(migratedLayer));
      const serviceLayer = WorkspaceProfileService.layer.pipe(
        Layer.provide(storeLayer),
        Layer.provide(settingsLayer),
        Layer.provide(envLayer),
        Layer.provide(eventStoreLayer),
      );
      const fullLayer = Layer.mergeAll(
        migratedLayer,
        NodeCrypto.layer,
        settingsLayer,
        envLayer,
        eventStoreLayer,
        storeLayer,
        serviceLayer,
      );

      const makeAppThread = (
        id: ThreadId,
        overrides: Partial<OrchestrationV2AppThread> = {},
      ): OrchestrationV2AppThread => ({
        id,
        projectId: PROJECT_ID,
        title: `Thread ${id}`,
        providerInstanceId: PROVIDER_ID,
        modelSelection: { instanceId: PROVIDER_ID, model: "gpt-5" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        activeProviderThreadId: null,
        lineage: {
          rootThreadId: id,
          parentThreadId: null,
          relationshipToParent: null,
        },
        forkedFrom: null,
        createdBy: "user",
        creationSource: "web",
        createdAt: DateTime.makeUnsafe("2026-04-20T10:00:00.000Z"),
        updatedAt: DateTime.makeUnsafe("2026-04-20T10:00:00.000Z"),
        archivedAt: null,
        settledOverride: null,
        settledAt: null,
        deletedAt: null,
        lastVisitedAt: null,
        pinnedAt: null,
        group: null,
        ...overrides,
      });

      return Effect.gen(function* () {
        const service = yield* WorkspaceProfileService.WorkspaceProfileService;
        const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;
        const settingsService = yield* ServerSettings.ServerSettingsService;
        const eventStore = yield* OrchestrationEventStore.OrchestrationEventStore;

        const work = yield* service.createWorkspace({
          name: "Work",
          includeExistingThreads: false,
        });

        const tMain = ThreadId.make("t-global-sync-main");
        const tLegacy = ThreadId.make("t-global-sync-legacy");
        const tSub = ThreadId.make("t-global-sync-sub");

        yield* insertMockThread({
          id: tMain,
          createdAt: "2026-04-20T10:00:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: tLegacy,
          createdAt: "2026-04-20T10:01:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        });
        yield* insertMockThread({
          id: tSub,
          createdAt: "2026-04-20T10:02:00.000Z",
          settledOverride: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
          lineage: {
            rootThreadId: tMain,
            parentThreadId: tMain,
            relationshipToParent: "subagent",
          },
        });

        // Put tMain in both "default" and Work with a pin and sentFrom on Work.
        const initialPin = IsoDateTime.make("2026-04-20T10:05:00.000Z");
        yield* store.upsertMany([
          {
            threadId: tMain,
            workspaceId: "default",
            seenAt: IsoDateTime.make("2026-04-20T10:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-20T10:00:00.000Z"),
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: initialPin,
            group: null,
          },
          {
            threadId: tMain,
            workspaceId: work.workspace.id,
            seenAt: IsoDateTime.make("2026-04-20T10:00:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: "default",
            settledAt: null,
            archivedAt: null,
            pinnedAt: initialPin,
            group: null,
          },
        ]);

        // Seed defaultViewPinnedThreadKeys and defaultViewGroups on default + Everything + Work (defined on default/Everything, undefined on Work for group safety check).
        const mainScopedKey = `${ENV_ID}:${tMain}`;
        const legacyScopedKey = `${ENV_ID}:${tLegacy}`;
        const existingSettings = yield* settingsService.getSettings;
        yield* settingsService.updateSettings({
          workspaces: existingSettings.workspaces.map((ws) =>
            ws.id === "default" || ws.id === EVERYTHING_WORKSPACE_PROFILE_ID
              ? {
                  ...ws,
                  defaultViewPinnedThreadKeys: [mainScopedKey, legacyScopedKey],
                  defaultViewGroups: {},
                }
              : {
                  ...ws,
                  defaultViewPinnedThreadKeys: [mainScopedKey],
                },
          ),
        });

        const rawEvents = yield* service.subscribeRawEvents;
        const eventQueue = yield* Queue.unbounded<WorkspaceThreadStateStreamEvent>();
        yield* rawEvents.pipe(
          Stream.runForEach((event) => Queue.offer(eventQueue, event).pipe(Effect.asVoid)),
          Effect.forkScoped,
        );

        let eventCounter = 0;
        const commitDomainEvent = (event: OrchestrationV2DomainEvent, commandId?: CommandId) =>
          Effect.gen(function* () {
            const stored = yield* eventStore.appendAgentEvents({
              ...(commandId === undefined ? {} : { commandId }),
              events: [event],
            });
            yield* eventStore.publishCommitted(stored);
            return stored[0]!.sequence;
          });

        const nextEventMatching = (
          predicate: (event: WorkspaceThreadStateStreamEvent) => boolean,
        ) =>
          Effect.gen(function* () {
            while (true) {
              const event = yield* Queue.take(eventQueue);
              if (predicate(event)) return event;
            }
          });

        // 1. Non-WS thread.settled settles all non-archived concrete rows, clears pin & sentFrom,
        // clears defaultViewPinnedThreadKeys across workspaces + Everything, and emits upsert.
        const settleTime = DateTime.makeUnsafe("2026-04-20T10:10:00.000Z");
        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.settled",
          threadId: tMain,
          occurredAt: settleTime,
          payload: makeAppThread(tMain, {
            settledOverride: "settled",
            settledAt: settleTime,
            pinnedAt: null,
          }),
        });
        const settledEvent = yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" && event.entries.some((entry) => entry.threadId === tMain),
        );
        assert.strictEqual(settledEvent.kind, "upsert");
        if (settledEvent.kind === "upsert") {
          assert.strictEqual(settledEvent.entries.length, 2);
          for (const entry of settledEvent.entries) {
            assert.strictEqual(entry.settledAt, IsoDateTime.make("2026-04-20T10:10:00.000Z"));
            assert.isNull(entry.pinnedAt);
            assert.isNull(entry.sentFromWorkspaceId);
          }
        }
        const afterSettleSettings = yield* settingsService.getSettings;
        for (const ws of afterSettleSettings.workspaces) {
          assert.isFalse(ws.defaultViewPinnedThreadKeys?.includes(mainScopedKey) ?? false);
        }

        // Legacy thread (0 rows) settled globally must NOT materialize synthetic rows,
        // yet MUST still clean up defaultViewPinnedThreadKeys.
        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.settled",
          threadId: tLegacy,
          occurredAt: settleTime,
          payload: makeAppThread(tLegacy, {
            settledOverride: "settled",
            settledAt: settleTime,
            pinnedAt: null,
          }),
        });
        // Subagent event must be ignored completely (0 rows).
        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.settled",
          threadId: tSub,
          occurredAt: settleTime,
          payload: makeAppThread(tSub, {
            settledOverride: "settled",
            settledAt: settleTime,
            lineage: {
              rootThreadId: tMain,
              parentThreadId: tMain,
              relationshipToParent: "subagent",
            },
          }),
        });

        // 2. UI workspace-scoped thread.unsettle on "default" must preserve Work's settledAt
        // even when dispatchGlobal commits thread.unsettled to OrchestrationEventStore!
        const uiUnsettleCmdId = CommandId.make("cmd-ui-unsettle-default");
        yield* service.dispatchCommand(
          {
            type: "thread.unsettle",
            commandId: uiUnsettleCmdId,
            threadId: tMain,
            workspaceProfileId: "default",
            reason: "user",
          },
          (cmd) =>
            commitDomainEvent(
              {
                id: EventId.make(`evt-${++eventCounter}`),
                type: "thread.unsettled",
                threadId: tMain,
                occurredAt: DateTime.makeUnsafe("2026-04-20T10:11:00.000Z"),
                payload: makeAppThread(tMain, { settledOverride: "active", settledAt: null }),
              },
              cmd.commandId,
            ).pipe(Effect.map((sequence) => ({ sequence, replayed: false }))),
        );
        // Drain the WS-emitted upsert for default.
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.some(
              (entry) => entry.threadId === tMain && entry.workspaceId === "default",
            ),
        );

        // UI workspace-scoped message.dispatch on "default" (after re-settling default) must also preserve Work's settledAt.
        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-ui-resettled-default"),
            threadId: tMain,
            workspaceProfileId: "default",
          },
          (cmd) =>
            commitDomainEvent(
              {
                id: EventId.make(`evt-${++eventCounter}`),
                type: "thread.settled",
                threadId: tMain,
                occurredAt: DateTime.makeUnsafe("2026-04-20T10:12:00.000Z"),
                payload: makeAppThread(tMain, {
                  settledOverride: "settled",
                  settledAt: DateTime.makeUnsafe("2026-04-20T10:12:00.000Z"),
                }),
              },
              cmd.commandId,
            ).pipe(Effect.map((sequence) => ({ sequence, replayed: false }))),
        );
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.some(
              (entry) => entry.threadId === tMain && entry.workspaceId === "default",
            ),
        );

        // UI workspace-scoped thread.pin on a settled thread dispatches synthetic `${commandId}:unsettle`
        // plus `thread.pin`; both must be skipped by the event-store subscriber so Work stays settled & unpinned.
        yield* service.dispatchCommand(
          {
            type: "thread.pin",
            commandId: CommandId.make("cmd-ui-pin-default"),
            threadId: tMain,
            workspaceProfileId: "default",
          },
          (cmd) =>
            commitDomainEvent(
              cmd.type === "thread.unsettle"
                ? {
                    id: EventId.make(`evt-${++eventCounter}`),
                    type: "thread.unsettled",
                    threadId: tMain,
                    occurredAt: DateTime.makeUnsafe("2026-04-20T10:12:30.000Z"),
                    payload: makeAppThread(tMain, { settledOverride: "active", settledAt: null }),
                  }
                : {
                    id: EventId.make(`evt-${++eventCounter}`),
                    type: "thread.pinned",
                    threadId: tMain,
                    occurredAt: DateTime.makeUnsafe("2026-04-20T10:12:31.000Z"),
                    payload: makeAppThread(tMain, {
                      settledOverride: "active",
                      settledAt: null,
                      pinnedAt: DateTime.makeUnsafe("2026-04-20T10:12:31.000Z"),
                    }),
                  },
              cmd.commandId,
            ).pipe(Effect.map((sequence) => ({ sequence, replayed: false }))),
        );
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.some(
              (entry) =>
                entry.threadId === tMain &&
                entry.workspaceId === "default" &&
                entry.pinnedAt !== null,
            ),
        );
        yield* service.dispatchCommand(
          {
            type: "thread.settle",
            commandId: CommandId.make("cmd-ui-resettled-default-2"),
            threadId: tMain,
            workspaceProfileId: "default",
          },
          (cmd) =>
            commitDomainEvent(
              {
                id: EventId.make(`evt-${++eventCounter}`),
                type: "thread.settled",
                threadId: tMain,
                occurredAt: DateTime.makeUnsafe("2026-04-20T10:12:45.000Z"),
                payload: makeAppThread(tMain, {
                  settledOverride: "settled",
                  settledAt: DateTime.makeUnsafe("2026-04-20T10:12:45.000Z"),
                }),
              },
              cmd.commandId,
            ).pipe(Effect.map((sequence) => ({ sequence, replayed: false }))),
        );
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.some(
              (entry) =>
                entry.threadId === tMain &&
                entry.workspaceId === "default" &&
                entry.settledAt !== null,
            ),
        );

        yield* service.dispatchCommand(
          {
            type: "message.dispatch",
            commandId: CommandId.make("cmd-ui-msg-default"),
            threadId: tMain,
            messageId: "msg-1" as never,
            text: "follow up",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
            workspaceProfileId: "default",
          },
          (cmd) =>
            commitDomainEvent(
              {
                id: EventId.make(`evt-${++eventCounter}`),
                type: "thread.unsettled",
                threadId: tMain,
                occurredAt: DateTime.makeUnsafe("2026-04-20T10:13:00.000Z"),
                payload: makeAppThread(tMain, { settledOverride: null, settledAt: null }),
              },
              cmd.commandId,
            ).pipe(Effect.map((sequence) => ({ sequence, replayed: false }))),
        );
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.some(
              (entry) => entry.threadId === tMain && entry.workspaceId === "default",
            ),
        );

        // 3. Non-WS thread.unsettled (e.g. MCP unsettle or agent message waking thread) clears Work's settledAt too!
        // Emit a non-WS thread.unsettled to also act as a barrier confirming earlier events were processed.
        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.unsettled",
          threadId: tMain,
          occurredAt: DateTime.makeUnsafe("2026-04-20T10:14:00.000Z"),
          payload: makeAppThread(tMain, { settledOverride: null, settledAt: null }),
        });
        const globalUnsettledEvent = yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.some(
              (entry) =>
                entry.threadId === tMain &&
                entry.workspaceId === work.workspace.id &&
                entry.settledAt === null,
            ),
        );
        // Only Work changed (default was already unsettled by WS message.dispatch, confirming WS kept Work settled and unpinned until the global event arrived!).
        assert.strictEqual(globalUnsettledEvent.kind, "upsert");
        if (globalUnsettledEvent.kind === "upsert") {
          assert.deepStrictEqual(
            globalUnsettledEvent.entries.map((entry) => entry.workspaceId),
            [work.workspace.id],
          );
          assert.isNull(globalUnsettledEvent.entries[0]?.pinnedAt);
        }
        // Confirm legacy thread still has 0 rows, subagent has 0 rows, and legacy defaultViewPinnedThreadKeys was cleaned up!
        assert.deepStrictEqual(yield* store.listByThreadId(tLegacy), []);
        assert.deepStrictEqual(yield* store.listByThreadId(tSub), []);
        const afterLegacyCleanSettings = yield* settingsService.getSettings;
        for (const ws of afterLegacyCleanSettings.workspaces) {
          assert.isFalse(ws.defaultViewPinnedThreadKeys?.includes(legacyScopedKey) ?? false);
        }

        // 4. Non-WS thread.pinned and thread.unpinned sync concrete rows + defined defaultViewPinnedThreadKeys.
        const pinTime = DateTime.makeUnsafe("2026-04-20T10:15:00.000Z");
        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.pinned",
          threadId: tMain,
          occurredAt: pinTime,
          payload: makeAppThread(tMain, { pinnedAt: pinTime }),
        });
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.length === 2 &&
            event.entries.every((entry) => entry.pinnedAt !== null),
        );
        const afterPinSettings = yield* settingsService.getSettings;
        assert.isTrue(
          afterPinSettings.workspaces
            .find((ws) => ws.id === EVERYTHING_WORKSPACE_PROFILE_ID)
            ?.defaultViewPinnedThreadKeys?.includes(mainScopedKey) ?? false,
        );

        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.unpinned",
          threadId: tMain,
          occurredAt: DateTime.makeUnsafe("2026-04-20T10:16:00.000Z"),
          payload: makeAppThread(tMain, { pinnedAt: null }),
        });
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.length === 2 &&
            event.entries.every((entry) => entry.pinnedAt === null),
        );

        // 5. Non-WS thread.archived and thread.unarchived sync concrete rows.
        const archiveTime = DateTime.makeUnsafe("2026-04-20T10:17:00.000Z");
        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.archived",
          threadId: tMain,
          occurredAt: archiveTime,
          payload: makeAppThread(tMain, { archivedAt: archiveTime }),
        });
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.length === 2 &&
            event.entries.every((entry) => entry.archivedAt !== null),
        );

        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.unarchived",
          threadId: tMain,
          occurredAt: DateTime.makeUnsafe("2026-04-20T10:18:00.000Z"),
          payload: makeAppThread(tMain, { archivedAt: null }),
        });
        yield* nextEventMatching(
          (event) =>
            event.kind === "upsert" &&
            event.entries.length === 2 &&
            event.entries.every((entry) => entry.archivedAt === null),
        );

        // 6. syncGlobalThreadGroup updates concrete rows + defined defaultViewGroups without initializing undefined ones.
        const mcpGroup: ThreadGroup = { id: "grp-mcp", name: "MCP Group" };
        yield* service.syncGlobalThreadGroup({ threadId: tMain, group: mcpGroup });
        const groupedRows = yield* store.listByThreadId(tMain);
        assert.strictEqual(groupedRows.length, 2);
        for (const row of groupedRows) {
          assert.deepStrictEqual(row.group, mcpGroup);
        }
        const afterGroupSettings = yield* settingsService.getSettings;
        assert.deepStrictEqual(
          afterGroupSettings.workspaces.find((ws) => ws.id === "default")?.defaultViewGroups?.[
            mainScopedKey
          ],
          mcpGroup,
        );
        assert.deepStrictEqual(
          afterGroupSettings.workspaces.find((ws) => ws.id === EVERYTHING_WORKSPACE_PROFILE_ID)
            ?.defaultViewGroups?.[mainScopedKey],
          mcpGroup,
        );
        assert.isUndefined(
          afterGroupSettings.workspaces.find((ws) => ws.id === work.workspace.id)
            ?.defaultViewGroups,
        );

        // 7. Non-WS thread.deleted deletes rows and publishes thread.deleted.
        yield* commitDomainEvent({
          id: EventId.make(`evt-${++eventCounter}`),
          type: "thread.deleted",
          threadId: tMain,
          occurredAt: DateTime.makeUnsafe("2026-04-20T10:19:00.000Z"),
          payload: makeAppThread(tMain, {
            deletedAt: DateTime.makeUnsafe("2026-04-20T10:19:00.000Z"),
          }),
        });
        const deletedEvent = yield* nextEventMatching(
          (event) => event.kind === "thread.deleted" && event.threadId === tMain,
        );
        assert.strictEqual(deletedEvent.kind, "thread.deleted");
        assert.deepStrictEqual(yield* store.listByThreadId(tMain), []);
      }).pipe(Effect.provide(fullLayer));
    },
  );

  it("vanilla projection respects global settledOverride and archivedAt over stale workspace rows while keeping partial settle intact", () => {
    const tId = ThreadId.make("t-vanilla-defense");
    const scoped = `${ENV_ID}:${tId}`;
    const settledAt = DateTime.makeUnsafe("2026-04-20T11:00:00.000Z");
    const archivedAt = DateTime.makeUnsafe("2026-04-20T11:05:00.000Z");
    const staleRow = {
      threadId: tId,
      workspaceId: "work",
      seenAt: IsoDateTime.make("2026-04-20T10:00:00.000Z"),
      lastSentAt: IsoDateTime.make("2026-04-20T10:00:00.000Z"),
      sentFromWorkspaceId: null,
      settledAt: null,
      archivedAt: null,
      pinnedAt: IsoDateTime.make("2026-04-20T10:05:00.000Z"),
      group: null,
    };
    const profileWithPin = {
      id: "work",
      name: "Work",
      createdAt: IsoDateTime.make("2026-04-01T00:00:00.000Z"),
      threadViews: [],
      mailboxQueueDeferrals: [],
      defaultViewPinnedThreadKeys: [scoped],
    };

    const globallySettledShell = makeMockShell({
      id: tId,
      createdAt: "2026-04-20T10:00:00.000Z",
      settledOverride: "settled",
      settledAt: "2026-04-20T11:00:00.000Z",
      archivedAt: null,
      pinnedAt: "2026-04-20T10:05:00.000Z",
      group: null,
    });

    // Concrete workspace projects global settle and clears pin even if targetState.settledAt is stale null.
    const projectedConcrete = projectThreadShellForVanillaWorkspace(globallySettledShell, {
      defaultWorkspaceId: "default",
      targetWorkspaceId: "work",
      targetWorkspaceProfile: profileWithPin,
      environmentId: ENV_ID,
      statesForThread: [staleRow],
    });
    assert.strictEqual(projectedConcrete.settledOverride, "settled");
    assert.strictEqual(projectedConcrete.settledAt?.epochMilliseconds, settledAt.epochMilliseconds);
    assert.isNull(projectedConcrete.pinnedAt);

    // Everything workspace projects global settle and clears pin too.
    const projectedEverything = projectThreadShellForVanillaWorkspace(globallySettledShell, {
      defaultWorkspaceId: "default",
      targetWorkspaceId: EVERYTHING_WORKSPACE_PROFILE_ID,
      targetWorkspaceProfile: { ...profileWithPin, id: EVERYTHING_WORKSPACE_PROFILE_ID },
      environmentId: ENV_ID,
      statesForThread: [staleRow],
    });
    assert.strictEqual(projectedEverything.settledOverride, "settled");
    assert.isNull(projectedEverything.pinnedAt);

    // Global archive is never overwritten back to null by stale workspace rows.
    const globallyArchivedShell = makeMockShell({
      id: tId,
      createdAt: "2026-04-20T10:00:00.000Z",
      settledOverride: null,
      settledAt: null,
      archivedAt: "2026-04-20T11:05:00.000Z",
      pinnedAt: "2026-04-20T10:05:00.000Z",
      group: null,
    });
    const archivedConcrete = projectThreadShellForVanillaWorkspace(globallyArchivedShell, {
      defaultWorkspaceId: "default",
      targetWorkspaceId: "work",
      targetWorkspaceProfile: profileWithPin,
      environmentId: ENV_ID,
      statesForThread: [staleRow],
    });
    assert.strictEqual(
      archivedConcrete.archivedAt?.epochMilliseconds,
      archivedAt.epochMilliseconds,
    );
    assert.isNull(archivedConcrete.pinnedAt);

    // Legitimate partial per-workspace settle (W1 settled, W2 unsettled, global null) stays per-workspace.
    const partialShell = makeMockShell({
      id: tId,
      createdAt: "2026-04-20T10:00:00.000Z",
      settledOverride: null,
      settledAt: null,
      archivedAt: null,
      pinnedAt: null,
      group: null,
    });
    const partialStates = [
      {
        ...staleRow,
        workspaceId: "default",
        settledAt: IsoDateTime.make("2026-04-20T10:30:00.000Z"),
      },
      { ...staleRow, workspaceId: "work", settledAt: null },
    ];
    assert.strictEqual(
      projectThreadShellForVanillaWorkspace(partialShell, {
        defaultWorkspaceId: "default",
        targetWorkspaceId: "default",
        statesForThread: partialStates,
      }).settledOverride,
      "settled",
    );
    assert.isNull(
      projectThreadShellForVanillaWorkspace(partialShell, {
        defaultWorkspaceId: "default",
        targetWorkspaceId: "work",
        statesForThread: partialStates,
      }).settledOverride,
    );
  });
});
