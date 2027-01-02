import {
  type AuthClientSession,
  type AuthConnectDevice,
  AuthStandardClientScopes,
} from "@t3tools/contracts/auth";
import {
  AuthSessionId,
  EnvironmentId,
  IsoDateTime,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import { normalizeThreadViews, type ThreadView } from "@t3tools/contracts/threadViews";
import {
  DEFAULT_WORKSPACE_PROFILE_ID,
  EVERYTHING_WORKSPACE_PROFILE_ID,
  T3WorkspaceProfileId,
} from "@t3tools/contracts/workspaceProfileId";
import {
  DEFAULT_WORKSPACE_PROFILE,
  EVERYTHING_WORKSPACE_PROFILE,
  type T3WorkspaceProfile,
  type ThreadWorkspaceStateEntry,
  type WorkspaceThreadStateStreamEvent,
} from "@t3tools/contracts/workspaceProfiles";
import { it as effectIt } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { describe, expect, it } from "vite-plus/test";
import * as EnvironmentRegistry from "../connection/registry.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import {
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  applyWorkspaceThreadStateStreamEvent,
  beginOptimisticThreadWorkspaceOwnership,
  buildBulkThreadWorkspaceVisibilityEntries,
  buildClientWorkspaceAssignmentTargets,
  buildThreadWorkspaceVisibilityEntries,
  canDeleteWorkspaceProfile,
  countUnsettledThreadsInWorkspace,
  createSessionWorkspaceObserver,
  createWorkspaceProfileEnvironmentAtoms,
  createWorkspaceProfilesConvergenceController,
  formatSentFromWorkspaceLabel,
  isSubthreadWithoutWorkspaceAffinity,
  isThreadSeenByWorkspace,
  isThreadVisibleInWorkspace,
  nextWorkspacesUpdatedAt,
  planBulkThreadWorkspaceVisibilityChange,
  planWorkspaceSyncWrites,
  projectThreadShellForWorkspace,
  resetOptimisticThreadWorkspaceStatesForTests,
  resolveActiveWorkspaceForEnvironment,
  resolveActiveWorkspaceSentFromKey,
  resolveConvergedWorkspacesState,
  resolveExplicitSendSourceWorkspaceId,
  resolveOtherOwnerWorkspaceNames,
  resolveThreadOriginWorkspace,
  resolveThreadRowSentFromLabel,
  resolveThreadVisibleWorkspaceIds,
  resolveThreadWorkspacePlacement,
  resolveWorkspaceAffinityOwner,
  shouldLabelArchiveEverywhere,
  updateWorkspaceProfileInSettings,
  validateWorkspaceProfileName,
  type EnvironmentWorkspaceThreadStates,
  type ProjectableWorkspaceThreadShell,
  type WorkspaceAffinityThreadNode,
  type WorkspaceSyncEnvironmentTarget,
} from "./workspaceProfiles.ts";

const ENV_ID = EnvironmentId.make("env-1");
const THREAD_1 = ThreadId.make("thread-1");
const THREAD_2 = ThreadId.make("thread-2");

const makeView = (id: string, name: string): ThreadView => ({
  id,
  name,
  mode: "standard",
  projectKeys: [],
  hiddenThreadKeys: [],
  workingVisibility: "inherit",
  pinnedBehavior: "top",
  pinMode: "separate",
  pinnedThreadKeys: [],
  unpinnedThreadKeys: [],
  groupMode: "separate",
  threadGroups: [],
  ungroupedThreadKeys: [],
  mailboxSnoozes: [],
});

const PERSONAL: T3WorkspaceProfile = {
  id: "personal",
  name: "Personal",
  createdAt: IsoDateTime.make("2026-04-01T00:00:00.000Z"),
  threadViews: [makeView("view-personal", "Personal Inbox")],
  mailboxQueueDeferrals: [],
  defaultViewPinnedThreadKeys: [`${ENV_ID}:${THREAD_1}`],
  defaultViewGroups: { [`${ENV_ID}:${THREAD_1}`]: { id: "g-personal", name: "Personal Group" } },
};

const WORK: T3WorkspaceProfile = {
  id: "work",
  name: "Work",
  createdAt: IsoDateTime.make("2026-04-01T00:00:00.000Z"),
  threadViews: [makeView("view-work", "Work Triage")],
  mailboxQueueDeferrals: [],
  defaultViewPinnedThreadKeys: [],
  defaultViewGroups: {},
};

const makeShell = (id: ThreadId): ProjectableWorkspaceThreadShell => ({
  environmentId: ENV_ID,
  id,
  updatedAt: "2026-04-10T10:00:00.000Z",
  settledOverride: null,
  settledAt: null,
  archivedAt: null,
  pinnedAt: null,
  pinOrderKey: null,
  group: null,
});

describe("workspaceProfiles client-runtime state", () => {
  it("enforces Settled vs Other Workspaces state machine and isolates per-workspace pins and groups", () => {
    const workspaces = [PERSONAL, WORK, EVERYTHING_WORKSPACE_PROFILE];
    const partiallySettledStates: ThreadWorkspaceStateEntry[] = [
      {
        threadId: THREAD_1,
        workspaceId: "personal",
        seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        pinnedAt: IsoDateTime.make("2026-04-10T10:05:00.000Z"),
        group: { id: "g-personal", name: "Personal Group" },
      },
      {
        threadId: THREAD_1,
        workspaceId: "work",
        seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        lastSentAt: null,
        sentFromWorkspaceId: null,
        settledAt: IsoDateTime.make("2026-04-10T11:00:00.000Z"),
        archivedAt: null,
        pinnedAt: null,
        group: null,
      },
    ];

    // Personal still has THREAD_1 unsettled -> active in Personal, Other Workspaces in Work (NOT Settled yet!).
    expect(
      resolveThreadWorkspacePlacement({
        activeWorkspaceId: "personal",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: partiallySettledStates,
        statesLoaded: true,
      }),
    ).toBe("active");
    expect(
      resolveThreadWorkspacePlacement({
        activeWorkspaceId: "work",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: partiallySettledStates,
        statesLoaded: true,
      }),
    ).toBe("otherWorkspaces");
    expect(
      resolveThreadWorkspacePlacement({
        activeWorkspaceId: EVERYTHING_WORKSPACE_PROFILE_ID,
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: partiallySettledStates,
        statesLoaded: true,
      }),
    ).toBe("active");

    const forPersonal = projectThreadShellForWorkspace(makeShell(THREAD_1), {
      activeWorkspace: PERSONAL,
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: partiallySettledStates,
      statesLoaded: true,
    });
    expect(forPersonal.settledOverride).toBeNull();
    expect(forPersonal.archivedAt).toBeNull();
    expect(forPersonal.pinnedAt).not.toBeNull();
    expect(forPersonal.group?.name).toBe("Personal Group");

    // In Work, THREAD_1 is in Other Workspaces (unarchived, not globally settled yet, pins/groups cleared).
    const forWork = projectThreadShellForWorkspace(makeShell(THREAD_1), {
      activeWorkspace: WORK,
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: partiallySettledStates,
      statesLoaded: true,
    });
    expect(forWork.settledOverride).toBeNull();
    expect(forWork.archivedAt).toBeNull();
    expect(forWork.pinnedAt).toBeNull();
    expect(forWork.group).toBeNull();

    // Once Personal (the last unsettled workspace) settles THREAD_1 -> globally settled in both Personal, Work, and Everything!
    const fullySettledStates: ThreadWorkspaceStateEntry[] = [
      { ...partiallySettledStates[0]!, settledAt: IsoDateTime.make("2026-04-10T11:30:00.000Z") },
      partiallySettledStates[1]!,
    ];
    for (const activeId of ["personal", "work", EVERYTHING_WORKSPACE_PROFILE_ID]) {
      expect(
        resolveThreadWorkspacePlacement({
          activeWorkspaceId: activeId,
          workspaces,
          defaultWorkspaceId: "personal",
          statesForThread: fullySettledStates,
          statesLoaded: true,
        }),
      ).toBe("settled");
    }
    const settledInWork = projectThreadShellForWorkspace(makeShell(THREAD_1), {
      activeWorkspace: WORK,
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: fullySettledStates,
      statesLoaded: true,
    });
    expect(settledInWork.settledOverride).toBe("settled");
    expect(settledInWork.archivedAt).toBeNull();

    // Thread owned exclusively by Work goes to Other Workspaces (not archived) for workspace-aware clients.
    const workOnlyStates: ThreadWorkspaceStateEntry[] = [
      {
        threadId: THREAD_2,
        workspaceId: "work",
        seenAt: IsoDateTime.make("2026-04-10T12:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T12:00:00.000Z"),
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        pinnedAt: IsoDateTime.make("2026-04-10T12:01:00.000Z"),
        group: { id: "g-work", name: "Work Group" },
      },
    ];
    expect(
      isThreadSeenByWorkspace({
        workspaceId: "personal",
        defaultWorkspaceId: "personal",
        statesForThread: workOnlyStates,
      }),
    ).toBe(false);
    expect(
      isThreadVisibleInWorkspace({
        workspaceId: "personal",
        defaultWorkspaceId: "personal",
        statesForThread: workOnlyStates,
      }),
    ).toBe(false);
    expect(
      resolveThreadWorkspacePlacement({
        activeWorkspaceId: "personal",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: workOnlyStates,
        statesLoaded: true,
      }),
    ).toBe("otherWorkspaces");

    // Never falsely hide threads when workspace states have not finished loading yet.
    expect(
      resolveThreadWorkspacePlacement({
        activeWorkspaceId: "work",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: [],
        statesLoaded: false,
      }),
    ).toBe("active");

    const workThreadForPersonal = projectThreadShellForWorkspace(makeShell(THREAD_2), {
      activeWorkspace: PERSONAL,
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: workOnlyStates,
      statesLoaded: true,
    });
    expect(workThreadForPersonal.archivedAt).toBeNull();
    expect(workThreadForPersonal.settledOverride).toBeNull();
    expect(workThreadForPersonal.pinnedAt).toBeNull();
    expect(workThreadForPersonal.group).toBeNull();

    expect(
      resolveOtherOwnerWorkspaceNames({
        activeWorkspaceId: "personal",
        defaultWorkspaceId: "personal",
        workspaces: [PERSONAL, WORK],
        statesForThread: workOnlyStates,
      }),
    ).toEqual(["Work"]);
  });

  it("resolves originating workspace and formats Sent from <Name> without the word workspace", () => {
    const states: ThreadWorkspaceStateEntry[] = [
      {
        threadId: THREAD_1,
        workspaceId: "personal",
        seenAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        pinnedAt: null,
        group: null,
      },
      {
        threadId: THREAD_1,
        workspaceId: "work",
        seenAt: IsoDateTime.make("2026-04-10T09:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T11:30:00.000Z"),
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        pinnedAt: null,
        group: null,
      },
    ];

    const origin = resolveThreadOriginWorkspace({
      defaultWorkspaceId: "personal",
      workspaces: [PERSONAL, WORK],
      statesForThread: states,
    });
    expect(origin).toEqual({ id: "work", name: "Work" });

    const label = formatSentFromWorkspaceLabel(origin!.name);
    expect(label).toBe("Sent from Work");
    expect(label.toLowerCase()).not.toContain("workspace");

    const visibleIds = resolveThreadVisibleWorkspaceIds({
      workspaces: [PERSONAL, WORK],
      defaultWorkspaceId: "personal",
      statesForThread: states,
    });
    expect([...visibleIds].toSorted()).toEqual(["personal", "work"]);
  });

  it("isolates per-workspace threadViews when updating one workspace's views", () => {
    const baseSettings = {
      workspaces: [PERSONAL, WORK],
      defaultWorkspaceId: "personal",
      threadViews: PERSONAL.threadViews,
      mailboxQueueDeferrals: [],
    };
    const nextWorkViews = [...WORK.threadViews, makeView("view-work-2", "Work Urgent")];
    const workPatch = updateWorkspaceProfileInSettings(baseSettings, "work", {
      threadViews: nextWorkViews,
    });
    expect(workPatch.threadViews).toBeUndefined();
    expect(workPatch.workspaces.find((w) => w.id === "personal")?.threadViews).toEqual(
      PERSONAL.threadViews,
    );
    expect(workPatch.workspaces.find((w) => w.id === "work")?.threadViews.map((v) => v.id)).toEqual(
      ["view-work", "view-work-2"],
    );

    const activeWork = resolveActiveWorkspaceForEnvironment(
      { workspaces: workPatch.workspaces, defaultWorkspaceId: workPatch.defaultWorkspaceId },
      { [ENV_ID]: "work" },
      ENV_ID,
    );
    expect(activeWork.id).toBe("work");
    expect(activeWork.threadViews.map((v) => v.id)).toEqual(["view-work", "view-work-2"]);
  });

  it("applies workspace thread state stream events including snapshot, upsert, thread.states.replaced, and deletions", () => {
    const entryA: ThreadWorkspaceStateEntry = {
      threadId: THREAD_1,
      workspaceId: "personal",
      seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
      lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
      sentFromWorkspaceId: null,
      settledAt: null,
      archivedAt: null,
      pinnedAt: null,
      group: null,
    };
    const entryB: ThreadWorkspaceStateEntry = {
      threadId: THREAD_1,
      workspaceId: "work",
      seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
      lastSentAt: null,
      sentFromWorkspaceId: null,
      settledAt: null,
      archivedAt: null,
      pinnedAt: null,
      group: null,
    };

    let state = applyWorkspaceThreadStateStreamEvent(EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES, {
      kind: "snapshot",
      defaultWorkspaceId: DEFAULT_WORKSPACE_PROFILE_ID,
      states: [entryA],
    });
    expect(state.loaded).toBe(true);
    expect(state.statesByThreadId.get(THREAD_1)).toHaveLength(1);

    state = applyWorkspaceThreadStateStreamEvent(state, { kind: "upsert", entries: [entryB] });
    expect(state.statesByThreadId.get(THREAD_1)).toHaveLength(2);

    state = applyWorkspaceThreadStateStreamEvent(state, {
      kind: "thread.states.replaced",
      threadId: THREAD_1,
      entries: [entryA],
    });
    expect(state.statesByThreadId.get(THREAD_1)?.map((e) => e.workspaceId)).toEqual(["personal"]);

    state = applyWorkspaceThreadStateStreamEvent(state, {
      kind: "workspace.deleted",
      workspaceId: "personal",
    });
    expect(state.statesByThreadId.get(THREAD_1)).toBeUndefined();

    state = applyWorkspaceThreadStateStreamEvent(state, { kind: "upsert", entries: [entryB] });
    state = applyWorkspaceThreadStateStreamEvent(state, {
      kind: "thread.deleted",
      threadId: THREAD_1,
    });
    expect(state.statesByThreadId.has(THREAD_1)).toBe(false);
  });

  it("converges workspaces and per-workspace views/pins/groups across connected writable environments using updatedAt while keeping activeWorkspaceId local per device", async () => {
    const LOCAL_ENV = EnvironmentId.make("local");
    const PAPA_ENV = EnvironmentId.make("papa");
    const READONLY_ENV = EnvironmentId.make("readonly");

    const newerPapaWorkspaces: ReadonlyArray<T3WorkspaceProfile> = [
      {
        ...PERSONAL,
        updatedAt: IsoDateTime.make("2026-04-15T12:00:00.000Z"),
        threadViews: [makeView("view-personal", "Personal Inbox")],
      },
      {
        ...WORK,
        updatedAt: IsoDateTime.make("2026-04-15T12:05:00.000Z"),
        threadViews: [
          makeView("view-work", "Work Triage"),
          makeView("view-work-urgent", "Work Urgent"),
        ],
      },
    ];

    const environments: WorkspaceSyncEnvironmentTarget[] = [
      {
        // Desktop's local primary env starts untouched / lagging behind remote papa.
        environmentId: LOCAL_ENV,
        writable: true,
        settings: {
          workspaces: [DEFAULT_WORKSPACE_PROFILE],
          defaultWorkspaceId: DEFAULT_WORKSPACE_PROFILE_ID,
          workspacesUpdatedAt: "",
          threadViews: [],
          mailboxQueueDeferrals: [],
        },
      },
      {
        // Remote papa edited by Android/Web has newer workspaces + views.
        environmentId: PAPA_ENV,
        writable: true,
        settings: {
          workspaces: newerPapaWorkspaces,
          defaultWorkspaceId: "work",
          workspacesUpdatedAt: "2026-04-15T12:05:00.000Z",
          threadViews: newerPapaWorkspaces[1]!.threadViews,
          mailboxQueueDeferrals: [],
        },
      },
      {
        // Read-only connected env must never receive writes.
        environmentId: READONLY_ENV,
        writable: false,
        settings: {
          workspaces: [DEFAULT_WORKSPACE_PROFILE],
          defaultWorkspaceId: DEFAULT_WORKSPACE_PROFILE_ID,
          workspacesUpdatedAt: "",
          threadViews: [],
          mailboxQueueDeferrals: [],
        },
      },
    ];

    const { converged, writes } = planWorkspaceSyncWrites({
      environments,
      nowIso: "2026-04-15T12:06:00.000Z",
    });

    // Papa's newer state wins and replicates ONLY to lagging writable env (local), not papa or readonly.
    expect(converged.workspacesUpdatedAt).toBe("2026-04-15T12:05:00.000Z");
    expect(converged.workspaces.map((w) => w.id)).toEqual(["personal", "work", "everything"]);
    expect(writes.map((w) => w.environmentId)).toEqual([LOCAL_ENV]);
    expect(writes[0]?.patch.workspaces?.map((w) => w.id)).toEqual([
      "personal",
      "work",
      "everything",
    ]);
    expect(writes[0]?.patch.workspacesUpdatedAt).toBe("2026-04-15T12:05:00.000Z");
    // Local's old default ("default") was removed, so it falls back to the first surviving workspace ("personal")
    // and syncs local's top-level vanilla threadViews from "personal".
    expect(writes[0]?.patch.defaultWorkspaceId).toBe("personal");
    expect(writes[0]?.patch.threadViews?.map((v) => v.id)).toEqual(["view-personal"]);

    // Device A (Desktop) stays on "personal", Device B (Android) stays on "work" independently!
    const deviceAActive = resolveActiveWorkspaceForEnvironment(
      { workspaces: converged.workspaces, defaultWorkspaceId: "work" },
      {},
      PAPA_ENV,
      "personal",
    );
    const deviceBActive = resolveActiveWorkspaceForEnvironment(
      { workspaces: converged.workspaces, defaultWorkspaceId: "personal" },
      {},
      PAPA_ENV,
      "work",
    );
    expect(deviceAActive.id).toBe("personal");
    expect(deviceBActive.id).toBe("work");

    // Controller converges without ping-ponging repeated writes for the same sync key.
    const applied: EnvironmentId[] = [];
    let currentEnvs = environments;
    const controller = createWorkspaceProfilesConvergenceController({
      readEnvironments: () => currentEnvs,
      applyWrite: async (write) => {
        applied.push(write.environmentId);
        currentEnvs = currentEnvs.map((env) =>
          env.environmentId === write.environmentId
            ? {
                ...env,
                settings: {
                  ...env.settings,
                  workspaces: write.patch.workspaces ?? env.settings.workspaces,
                  defaultWorkspaceId:
                    write.patch.defaultWorkspaceId ?? env.settings.defaultWorkspaceId,
                  workspacesUpdatedAt:
                    write.patch.workspacesUpdatedAt ?? env.settings.workspacesUpdatedAt,
                  threadViews: write.patch.threadViews ?? env.settings.threadViews,
                },
              }
            : env,
        );
        return true;
      },
      nowIso: () => "2026-04-15T12:06:00.000Z",
    });

    controller.sync();
    controller.sync(); // duplicate while in-flight must not double-send
    await Promise.resolve();
    controller.sync(); // already converged: no more writes!
    expect(applied).toEqual([LOCAL_ENV]);

    // Monotonic timestamp advances strictly even on same-millisecond rapid edits.
    expect(nextWorkspacesUpdatedAt("2026-04-15T12:05:00.000Z", "2026-04-15T12:05:00.000Z")).toBe(
      "2026-04-15T12:05:00.001Z",
    );

    // Populated env wins over untouched default env even when both have empty timestamps.
    const bootstrap = resolveConvergedWorkspacesState([
      {
        environmentId: LOCAL_ENV,
        settings: {
          workspaces: [DEFAULT_WORKSPACE_PROFILE],
          defaultWorkspaceId: DEFAULT_WORKSPACE_PROFILE_ID,
          workspacesUpdatedAt: "",
        },
      },
      {
        environmentId: PAPA_ENV,
        settings: {
          workspaces: [PERSONAL, WORK],
          defaultWorkspaceId: "personal",
          workspacesUpdatedAt: "",
        },
      },
    ]);
    expect(bootstrap.workspaces.map((w) => w.id)).toEqual(["personal", "work", "everything"]);
    controller.dispose();
  });

  it("validates workspace names, guards built-in Everything / default / last concrete deletion, and enforces strict Sent from & Archive everywhere rules", () => {
    const workspaces = [PERSONAL, WORK, EVERYTHING_WORKSPACE_PROFILE];
    expect(validateWorkspaceProfileName("   ", workspaces)).toBe("required");
    expect(validateWorkspaceProfileName("work", workspaces)).toBe("duplicate");
    expect(validateWorkspaceProfileName("Everything", workspaces)).toBe("duplicate");
    expect(validateWorkspaceProfileName("WORK", workspaces, "work")).toBeNull();
    expect(validateWorkspaceProfileName("Side Projects", workspaces)).toBeNull();

    // Sole concrete workspace (+ Everything) cannot be deleted; Everything cannot be deleted; defaults cannot be deleted; non-default concrete can.
    expect(
      canDeleteWorkspaceProfile({
        workspaceId: "personal",
        workspaces: [PERSONAL, EVERYTHING_WORKSPACE_PROFILE],
        defaultWorkspaceIds: new Set(["personal"]),
      }),
    ).toBe(false);
    expect(
      canDeleteWorkspaceProfile({
        workspaceId: EVERYTHING_WORKSPACE_PROFILE_ID,
        workspaces,
        defaultWorkspaceIds: new Set(["personal"]),
      }),
    ).toBe(false);
    expect(
      canDeleteWorkspaceProfile({
        workspaceId: "personal",
        workspaces,
        defaultWorkspaceIds: new Set(["personal"]),
      }),
    ).toBe(false);
    expect(
      canDeleteWorkspaceProfile({
        workspaceId: "work",
        workspaces,
        defaultWorkspaceIds: new Set(["personal"]),
      }),
    ).toBe(true);

    // Visibility entries exclude built-in Everything and return empty for 1 concrete workspace.
    expect(
      buildThreadWorkspaceVisibilityEntries({
        workspaces: [PERSONAL, EVERYTHING_WORKSPACE_PROFILE],
        defaultWorkspaceId: "personal",
        statesForThread: [],
      }),
    ).toEqual([]);
    const singleVisible = buildThreadWorkspaceVisibilityEntries({
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: [
        {
          threadId: THREAD_1,
          workspaceId: "personal",
          seenAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
          lastSentAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
          sentFromWorkspaceId: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        },
      ],
    });
    expect(singleVisible).toEqual([
      { id: "personal", name: "Personal", visible: true, disabled: true },
      { id: "work", name: "Work", visible: false, disabled: false },
    ]);

    const bothVisibleStates: ThreadWorkspaceStateEntry[] = [
      {
        threadId: THREAD_1,
        workspaceId: "personal",
        seenAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        pinnedAt: null,
        group: null,
      },
      {
        threadId: THREAD_1,
        workspaceId: "work",
        seenAt: IsoDateTime.make("2026-04-10T09:00:00.000Z"),
        lastSentAt: null,
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        pinnedAt: null,
        group: null,
      },
    ];
    const bothVisible = buildThreadWorkspaceVisibilityEntries({
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: bothVisibleStates,
    });
    expect(bothVisible).toEqual([
      { id: "personal", name: "Personal", visible: true, disabled: false },
      { id: "work", name: "Work", visible: true, disabled: false },
    ]);

    // Archive everywhere label rules.
    expect(
      shouldLabelArchiveEverywhere({
        activeWorkspaceId: "personal",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: [bothVisibleStates[0]!],
        statesLoaded: true,
      }),
    ).toBe(false);
    expect(
      shouldLabelArchiveEverywhere({
        activeWorkspaceId: "personal",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: bothVisibleStates,
        statesLoaded: true,
      }),
    ).toBe(true);
    expect(
      shouldLabelArchiveEverywhere({
        activeWorkspaceId: EVERYTHING_WORKSPACE_PROFILE_ID,
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: bothVisibleStates,
        statesLoaded: true,
      }),
    ).toBe(false);
    expect(
      shouldLabelArchiveEverywhere({
        activeWorkspaceId: "personal",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: bothVisibleStates.map((row) => ({
          ...row,
          settledAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        })),
        statesLoaded: true,
      }),
    ).toBe(false);

    // Count unsettled threads in a workspace.
    expect(
      countUnsettledThreadsInWorkspace({
        workspaceId: "work",
        statesByEnvironment: new Map([
          [
            ENV_ID,
            {
              defaultWorkspaceId: "personal",
              loaded: true,
              statesByThreadId: new Map([[THREAD_1, bothVisibleStates]]),
            },
          ],
        ]),
      }),
    ).toBe(1);

    // Strict Sent from <Name> row status rules:
    // 1) Never shown with only 1 concrete workspace (+ Everything).
    expect(
      resolveThreadRowSentFromLabel({
        workspaces: [PERSONAL, EVERYTHING_WORKSPACE_PROFILE],
        activeWorkspaceId: "personal",
        statesForThread: [
          {
            threadId: THREAD_1,
            workspaceId: "personal",
            seenAt: IsoDateTime.make("2026-04-10T09:00:00.000Z"),
            lastSentAt: null,
            sentFromWorkspaceId: "work",
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
        ],
      }),
    ).toBeNull();
    // 2) Never shown merely because another workspace sent messages on the thread (Other Workspaces).
    expect(
      resolveThreadRowSentFromLabel({
        workspaces,
        activeWorkspaceId: "personal",
        statesForThread: [
          {
            threadId: THREAD_1,
            workspaceId: "work",
            seenAt: IsoDateTime.make("2026-04-10T09:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-10T09:30:00.000Z"),
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
        ],
      }),
    ).toBeNull();
    // 3) Never shown in Everything, for Settled rows, or when sentFromWorkspaceId is null/self.
    expect(
      resolveThreadRowSentFromLabel({
        workspaces,
        activeWorkspaceId: EVERYTHING_WORKSPACE_PROFILE_ID,
        statesForThread: [
          {
            ...bothVisibleStates[0]!,
            sentFromWorkspaceId: "work",
          },
        ],
      }),
    ).toBeNull();
    expect(
      resolveThreadRowSentFromLabel({
        workspaces,
        activeWorkspaceId: "personal",
        statesForThread: [
          {
            ...bothVisibleStates[0]!,
            sentFromWorkspaceId: "work",
            settledAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
          },
        ],
      }),
    ).toBeNull();
    expect(
      resolveThreadRowSentFromLabel({
        workspaces,
        activeWorkspaceId: "personal",
        statesForThread: bothVisibleStates,
      }),
    ).toBeNull();
    // 4) Shown ONLY when the active concrete workspace row has explicit sentFromWorkspaceId !== active.
    const explicitSentStates: ReadonlyArray<ThreadWorkspaceStateEntry> = [
      {
        ...bothVisibleStates[0]!,
        sentFromWorkspaceId: "work",
      },
      bothVisibleStates[1]!,
    ];
    const otherSenderLabel = resolveThreadRowSentFromLabel({
      workspaces,
      activeWorkspaceId: "personal",
      statesForThread: explicitSentStates,
    });
    expect(otherSenderLabel).toBe("Sent from Work");
    expect(otherSenderLabel?.toLowerCase()).not.toContain("workspace");
    expect(
      resolveActiveWorkspaceSentFromKey({
        activeWorkspaceId: "personal",
        statesForThread: explicitSentStates,
      }),
    ).toBe("personal:work");
    expect(
      resolveExplicitSendSourceWorkspaceId({
        activeWorkspaceId: "work",
        targetWorkspaceId: "personal",
        visible: true,
      }),
    ).toBe("work");
    expect(
      resolveExplicitSendSourceWorkspaceId({
        activeWorkspaceId: EVERYTHING_WORKSPACE_PROFILE_ID,
        targetWorkspaceId: "personal",
        visible: true,
      }),
    ).toBeNull();
    expect(
      resolveExplicitSendSourceWorkspaceId({
        activeWorkspaceId: "personal",
        targetWorkspaceId: "personal",
        visible: true,
      }),
    ).toBeNull();

    // Multi-select bulk Show in workspace entries & toggle plan.
    const bulkEntries = buildBulkThreadWorkspaceVisibilityEntries({
      workspaces,
      targets: [
        { visibleWorkspaceIds: new Set(["personal"]) },
        { visibleWorkspaceIds: new Set(["personal", "work"]) },
      ],
    });
    expect(bulkEntries).toEqual([
      { id: "personal", name: "Personal", visible: true, disabled: false },
      { id: "work", name: "Work", visible: false, disabled: false },
    ]);
    expect(
      planBulkThreadWorkspaceVisibilityChange({
        workspaceId: "work",
        items: [
          { item: "t1", visibleWorkspaceIds: new Set(["personal"]) },
          { item: "t2", visibleWorkspaceIds: new Set(["personal", "work"]) },
        ],
      }),
    ).toEqual({ visible: true, targets: ["t1"] });
    expect(
      planBulkThreadWorkspaceVisibilityChange({
        workspaceId: "personal",
        items: [
          { item: "t1", visibleWorkspaceIds: new Set(["personal"]) },
          { item: "t2", visibleWorkspaceIds: new Set(["personal", "work"]) },
        ],
      }),
    ).toEqual({ visible: false, targets: ["t2"] });
  });

  it("defaults to sessionWorkspaceProfileId before defaultWorkspaceId when no local override exists and preserves ThreadView.icon", () => {
    const resolvedFromSession = resolveActiveWorkspaceForEnvironment(
      { workspaces: [PERSONAL, WORK], defaultWorkspaceId: "personal" },
      {},
      ENV_ID,
      null,
      "work",
    );
    expect(resolvedFromSession.id).toBe("work");

    const resolvedLocalWins = resolveActiveWorkspaceForEnvironment(
      { workspaces: [PERSONAL, WORK], defaultWorkspaceId: "personal" },
      { [ENV_ID]: "personal" },
      ENV_ID,
      null,
      "work",
    );
    expect(resolvedLocalWins.id).toBe("personal");

    const viewWithIcon: ThreadView = {
      ...makeView("reviews", "Reviews"),
      icon: { kind: "lucide", name: "bug", color: "rose" },
    };
    const normalized = normalizeThreadViews([viewWithIcon]);
    expect(normalized[0]?.icon).toEqual({ kind: "lucide", name: "bug", color: "rose" });
  });

  it("builds deduplicated per-client workspace assignment targets across Connect devices and client sessions", () => {
    const envPapa = EnvironmentId.make("env-papa");
    const envLaptop = EnvironmentId.make("env-laptop");
    const jollyWorkspaceId = T3WorkspaceProfileId.make("jolly");
    const jollyThumbprint = "jolly-proof-key-thumbprint";
    const pairedThumbprint = "paired-phone-thumbprint";

    const makeSession = (
      overrides: Partial<AuthClientSession> & { readonly sessionId: AuthSessionId },
    ): AuthClientSession => ({
      subject: "one-time-token",
      scopes: [...AuthStandardClientScopes],
      method: "dpop-access-token",
      client: { deviceType: "mobile", os: "Android" },
      issuedAt: DateTime.makeUnsafe("2026-04-10T10:00:00.000Z"),
      expiresAt: DateTime.makeUnsafe("2026-05-10T10:00:00.000Z"),
      lastConnectedAt: DateTime.makeUnsafe("2026-04-10T10:05:00.000Z"),
      connected: true,
      current: false,
      workspaceProfileId: null,
      ...overrides,
    });

    const jollyDevice: AuthConnectDevice = {
      proofKeyThumbprint: jollyThumbprint,
      verificationCode: "JOLY-1234",
      client: { label: "Jolly", deviceType: "mobile", os: "Android" },
      approvedAt: DateTime.makeUnsafe("2026-04-01T00:00:00.000Z"),
      workspaceProfileId: jollyWorkspaceId,
    };

    const targets = buildClientWorkspaceAssignmentTargets([
      {
        environmentId: envPapa,
        environmentLabel: "papa",
        defaultWorkspaceId: "personal",
        writable: true,
        access: {
          connectDevices: [jollyDevice],
          clientSessions: [
            // Active T3 Connect session for Jolly sharing proofKeyThumbprint must merge into the Connect device row.
            makeSession({
              sessionId: AuthSessionId.make("sess-jolly-connect"),
              subject: "cloud-connect",
              client: { label: "T3 Connect", deviceType: "mobile", os: "Android" },
              proofKeyThumbprint: jollyThumbprint,
              current: true,
              connected: true,
              workspaceProfileId: jollyWorkspaceId,
            }),
            // Paired non-Connect DPoP client with two overlapping sessions merges into one clientSession target.
            makeSession({
              sessionId: AuthSessionId.make("sess-paired-old"),
              client: { label: "Pixel", deviceType: "mobile", os: "Android" },
              proofKeyThumbprint: pairedThumbprint,
              issuedAt: DateTime.makeUnsafe("2026-04-09T10:00:00.000Z"),
              connected: false,
            }),
            makeSession({
              sessionId: AuthSessionId.make("sess-paired-new"),
              client: { label: "Pixel", deviceType: "mobile", os: "Android" },
              proofKeyThumbprint: pairedThumbprint,
              issuedAt: DateTime.makeUnsafe("2026-04-10T12:00:00.000Z"),
              connected: true,
            }),
            // Plain browser session.
            makeSession({
              sessionId: AuthSessionId.make("sess-macbook"),
              method: "browser-session-cookie",
              client: { label: "MacBook", deviceType: "desktop", os: "macOS", browser: "Chrome" },
              connected: false,
              workspaceProfileId: null,
            }),
            // External MCP bot session is excluded from UI workspace defaults.
            makeSession({
              sessionId: AuthSessionId.make("sess-mcp"),
              subject: "mcp-client",
              method: "bearer-access-token",
              client: { label: "Claude MCP", deviceType: "bot" },
            }),
          ],
        },
      },
      {
        environmentId: envLaptop,
        environmentLabel: "laptop",
        defaultWorkspaceId: "work",
        writable: false,
        access: {
          // Older server omitting session.proofKeyThumbprint on cloud-connect still deduplicates uniquely.
          connectDevices: [
            {
              ...jollyDevice,
              workspaceProfileId: null,
            },
          ],
          clientSessions: [
            makeSession({
              sessionId: AuthSessionId.make("sess-jolly-legacy"),
              subject: "cloud-connect",
              client: { label: "T3 Connect", deviceType: "mobile", os: "Android" },
              connected: true,
              current: false,
              workspaceProfileId: jollyWorkspaceId,
            }),
          ],
        },
      },
    ]);

    expect(
      targets.map((target) => [target.label, target.environmentLabel, target.mutation]),
    ).toEqual([
      ["Jolly", "papa", { kind: "connectDevice", proofKeyThumbprint: jollyThumbprint }],
      ["Jolly", "laptop", { kind: "connectDevice", proofKeyThumbprint: jollyThumbprint }],
      [
        "Pixel",
        "papa",
        { kind: "clientSession", sessionId: AuthSessionId.make("sess-paired-new") },
      ],
      ["MacBook", "papa", { kind: "clientSession", sessionId: AuthSessionId.make("sess-macbook") }],
    ]);

    // Current Jolly client keeps its assigned Jolly workspace while server default remains "personal"
    // and other clients stay unassigned (null).
    expect(targets[0]).toMatchObject({
      isCurrent: true,
      connected: true,
      workspaceProfileId: jollyWorkspaceId,
      environmentDefaultWorkspaceId: "personal",
      writable: true,
    });
    // Explicit null on Connect device wins over stale session workspaceProfileId.
    expect(targets[1]).toMatchObject({
      isCurrent: false,
      connected: true,
      workspaceProfileId: null,
      environmentDefaultWorkspaceId: "work",
      writable: false,
    });
    expect(targets[2]?.workspaceProfileId).toBeNull();
    expect(targets[3]?.workspaceProfileId).toBeNull();
  });

  it("tracks server-assigned session workspace changes without fighting local manual switches", () => {
    const adopted: Array<readonly [EnvironmentId, T3WorkspaceProfileId]> = [];
    const observedChanges: Array<readonly [EnvironmentId, T3WorkspaceProfileId | null, boolean]> =
      [];
    const available = new Set<T3WorkspaceProfileId>(["personal", "work"]);
    const jollyId = T3WorkspaceProfileId.make("jolly");

    const observer = createSessionWorkspaceObserver({
      workspaceExists: (id) => available.has(id),
      onAdopt: (envId, workspaceId) => adopted.push([envId, workspaceId]),
      onObservedChange: (envId, workspaceId, details) =>
        observedChanges.push([envId, workspaceId, details.adopted]),
    });

    // Baseline observation records initial state without clobbering manual choice.
    expect(observer.observe(ENV_ID, null)).toBe(false);
    expect(adopted).toEqual([]);
    expect(observedChanges).toEqual([[ENV_ID, null, false]]);

    // Server assigns "jolly" before workspaces list has loaded "jolly" -> queued pending.
    expect(observer.observe(ENV_ID, jollyId)).toBe(false);
    expect(adopted).toEqual([]);

    // Workspaces finish loading "jolly" -> pending assignment adopts immediately.
    available.add(jollyId);
    expect(observer.recheckPending()).toEqual([ENV_ID]);
    expect(adopted).toEqual([[ENV_ID, jollyId]]);

    // Re-observing the same "jolly" does not override a manual local switch.
    expect(observer.observe(ENV_ID, jollyId)).toBe(false);
    expect(adopted).toEqual([[ENV_ID, jollyId]]);

    // Clearing assignment back to null updates observed baseline so a future assignment adopts again.
    expect(observer.observe(ENV_ID, null)).toBe(false);
    expect(observer.observe(ENV_ID, "work")).toBe(true);
    expect(adopted).toEqual([
      [ENV_ID, jollyId],
      [ENV_ID, "work"],
    ]);

    // Persisted initialObserved detects an assignment made while the client was offline.
    const offlineAdopted: Array<T3WorkspaceProfileId> = [];
    const relaunched = createSessionWorkspaceObserver({
      initialObserved: { [ENV_ID]: null },
      workspaceExists: (id) => available.has(id),
      onAdopt: (_envId, workspaceId) => offlineAdopted.push(workspaceId),
    });
    expect(relaunched.observe(ENV_ID, jollyId)).toBe(true);
    expect(offlineAdopted).toEqual([jollyId]);

    // Relaunching when server assignment has not changed does not override manual local choice.
    const unchangedAdopted: Array<T3WorkspaceProfileId> = [];
    const relaunchedUnchanged = createSessionWorkspaceObserver({
      initialObserved: { [ENV_ID]: jollyId },
      workspaceExists: (id) => available.has(id),
      onAdopt: (_envId, workspaceId) => unchangedAdopted.push(workspaceId),
    });
    expect(relaunchedUnchanged.observe(ENV_ID, jollyId)).toBe(false);
    expect(unchangedAdopted).toEqual([]);
  });

  effectIt.effect(
    "recovers createWorkspaceProfileEnvironmentAtoms statesSubscription after an initial defect or reconnect without permanently bricking statesAtom",
    () =>
      Effect.gen(function* () {
        let attempts = 0;
        const firstAttemptFailed = yield* Deferred.make<void>();
        const recovered = yield* Deferred.make<void>();
        const snapshotEvent: WorkspaceThreadStateStreamEvent = {
          kind: "snapshot",
          defaultWorkspaceId: "personal",
          states: [
            {
              threadId: THREAD_1,
              workspaceId: "work",
              seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
              lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ],
        };

        const makeSession = (failWithDefect: boolean) => ({
          id: failWithDefect ? "session-1" : "session-2",
          client: {
            [WS_METHODS.workspaceProfilesSubscribeThreadStates]: () =>
              Stream.suspend(() => {
                attempts += 1;
                if (failWithDefect) {
                  Deferred.doneUnsafe(firstAttemptFailed, Exit.void);
                  return Stream.die(new Error("Unknown RPC on older server"));
                }
                return Stream.concat(Stream.make(snapshotEvent), Stream.never);
              }),
          },
          reportProtocolError: () => Effect.void,
        });

        const sessionRef = yield* SubscriptionRef.make<Option.Option<unknown>>(
          Option.some(makeSession(true)),
        );
        const supervisor = {
          target: { environmentId: ENV_ID, label: "Test" },
          session: sessionRef,
        } as unknown as EnvironmentSupervisor.EnvironmentSupervisor["Service"];

        const environmentRegistry = EnvironmentRegistry.EnvironmentRegistry.of({
          followStream: <A, E>(
            _environmentId: EnvironmentId,
            source: Stream.Stream<A, E, EnvironmentSupervisor.EnvironmentSupervisor>,
          ) =>
            Stream.provideService(source, EnvironmentSupervisor.EnvironmentSupervisor, supervisor),
        } as unknown as EnvironmentRegistry.EnvironmentRegistry["Service"]);

        const runtime = Atom.runtime(
          Layer.succeed(EnvironmentRegistry.EnvironmentRegistry, environmentRegistry),
        );
        const atoms = createWorkspaceProfileEnvironmentAtoms(runtime);
        const registry = AtomRegistry.make();
        const unsubscribe = registry.subscribe(
          atoms.statesAtom(ENV_ID),
          (states) => {
            if (states.loaded && states.statesByThreadId.has(THREAD_1)) {
              Deferred.doneUnsafe(recovered, Exit.void);
            }
          },
          { immediate: true },
        );
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            unsubscribe();
            registry.dispose();
          }),
        );

        // Session 1 dies with a defect -> subscription parks cleanly without failing the atom.
        yield* Deferred.await(firstAttemptFailed);
        // Simulate server upgrade / reconnect with Session 2 -> subscription recovers automatically!
        yield* SubscriptionRef.set(sessionRef, Option.some(makeSession(false)));
        yield* Deferred.await(recovered);

        expect(attempts).toBe(2);
        const result = registry.get(atoms.statesResultAtom(ENV_ID));
        expect(AsyncResult.isSuccess(result)).toBe(true);
        const states = registry.get(atoms.statesAtom(ENV_ID));
        expect(states.loaded).toBe(true);
        expect(states.statesByThreadId.get(THREAD_1)?.[0]?.workspaceId).toBe("work");
      }),
  );

  it("inherits owning top-level thread workspace affinity for subthreads without overriding subthread settle/archive state", () => {
    const ROOT = ThreadId.make("thread-root");
    const USER_FORK = ThreadId.make("thread-user-fork");
    const SUB_1 = ThreadId.make("thread-sub-1");
    const SUB_2 = ThreadId.make("thread-sub-2");
    const FORK_SUB = ThreadId.make("thread-fork-sub");
    const SIDE_CHAT = ThreadId.make("thread-side-chat");
    const WORKFLOW_STEP = ThreadId.make("thread-workflow-step");
    const CYCLE_A = ThreadId.make("thread-cycle-a");
    const CYCLE_B = ThreadId.make("thread-cycle-b");
    const REMOTE_ENV = EnvironmentId.make("env-remote");
    const REMOTE_PARENT = ThreadId.make("thread-remote-parent");
    const REMOTE_CHILD = ThreadId.make("thread-remote-child");

    const nodes = new Map<ThreadId, WorkspaceAffinityThreadNode>([
      [
        ROOT,
        {
          environmentId: ENV_ID,
          id: ROOT,
          lineage: { rootThreadId: ROOT, parentThreadId: null, relationshipToParent: null },
        },
      ],
      [
        USER_FORK,
        {
          environmentId: ENV_ID,
          id: USER_FORK,
          lineage: { rootThreadId: ROOT, parentThreadId: ROOT, relationshipToParent: "fork" },
        },
      ],
      [
        SUB_1,
        {
          environmentId: ENV_ID,
          id: SUB_1,
          lineage: { rootThreadId: ROOT, parentThreadId: ROOT, relationshipToParent: "subagent" },
        },
      ],
      [
        SUB_2,
        {
          environmentId: ENV_ID,
          id: SUB_2,
          lineage: { rootThreadId: ROOT, parentThreadId: SUB_1, relationshipToParent: "subagent" },
        },
      ],
      [
        FORK_SUB,
        {
          environmentId: ENV_ID,
          id: FORK_SUB,
          lineage: {
            rootThreadId: ROOT,
            parentThreadId: USER_FORK,
            relationshipToParent: "subagent",
          },
        },
      ],
      [
        SIDE_CHAT,
        {
          environmentId: ENV_ID,
          id: SIDE_CHAT,
          lineage: {
            rootThreadId: ROOT,
            parentThreadId: ROOT,
            relationshipToParent: "fork",
            sideChat: true,
          },
        },
      ],
      [
        WORKFLOW_STEP,
        {
          environmentId: ENV_ID,
          id: WORKFLOW_STEP,
          lineage: {
            rootThreadId: ROOT,
            parentThreadId: ROOT,
            relationshipToParent: null,
            workflowStep: true,
          },
        },
      ],
      [
        CYCLE_A,
        {
          environmentId: ENV_ID,
          id: CYCLE_A,
          lineage: {
            rootThreadId: CYCLE_A,
            parentThreadId: CYCLE_B,
            relationshipToParent: "subagent",
          },
        },
      ],
      [
        CYCLE_B,
        {
          environmentId: ENV_ID,
          id: CYCLE_B,
          lineage: {
            rootThreadId: CYCLE_A,
            parentThreadId: CYCLE_A,
            relationshipToParent: "subagent",
          },
        },
      ],
      [
        REMOTE_CHILD,
        {
          environmentId: ENV_ID,
          id: REMOTE_CHILD,
          lineage: {
            rootThreadId: REMOTE_CHILD,
            parentThreadId: null,
            relationshipToParent: "subagent",
          },
          delegatedFrom: {
            environmentId: REMOTE_ENV,
            threadId: REMOTE_PARENT,
            title: "Remote Parent",
          },
        },
      ],
    ]);
    const findThread = ({ threadId }: { readonly threadId: ThreadId }) => nodes.get(threadId);

    // Top-level and normal user forks own their own workspace affinity.
    expect(isSubthreadWithoutWorkspaceAffinity(nodes.get(ROOT)!)).toBe(false);
    expect(isSubthreadWithoutWorkspaceAffinity(nodes.get(USER_FORK)!)).toBe(false);
    expect(resolveWorkspaceAffinityOwner(nodes.get(ROOT)!, { findThread })).toMatchObject({
      environmentId: ENV_ID,
      threadId: ROOT,
      isSubthread: false,
    });
    expect(resolveWorkspaceAffinityOwner(nodes.get(USER_FORK)!, { findThread })).toMatchObject({
      environmentId: ENV_ID,
      threadId: USER_FORK,
      isSubthread: false,
    });

    // Direct subagent, nested sub-sub-agent, side chat, and workflow step inherit root owner.
    for (const id of [SUB_1, SUB_2, SIDE_CHAT, WORKFLOW_STEP]) {
      expect(isSubthreadWithoutWorkspaceAffinity(nodes.get(id)!)).toBe(true);
      expect(resolveWorkspaceAffinityOwner(nodes.get(id)!, { findThread })).toMatchObject({
        environmentId: ENV_ID,
        threadId: ROOT,
        isSubthread: true,
      });
    }

    // Bare thread ref without lineage hydrates via findThread (e.g. ThreadQuickSearch).
    expect(
      resolveWorkspaceAffinityOwner({ environmentId: ENV_ID, id: SUB_2 }, { findThread }),
    ).toMatchObject({
      environmentId: ENV_ID,
      threadId: ROOT,
      isSubthread: true,
    });

    // Subagent of a user fork inherits the user fork (nearest listed ancestor), NOT grandparent root.
    expect(resolveWorkspaceAffinityOwner(nodes.get(FORK_SUB)!, { findThread }).threadId).toBe(
      USER_FORK,
    );

    // Deep link with unloaded intermediate subagent falls back to rootThreadId.
    const withoutIntermediate = ({ threadId }: { readonly threadId: ThreadId }) =>
      threadId === SUB_1 ? undefined : nodes.get(threadId);
    expect(
      resolveWorkspaceAffinityOwner(nodes.get(SUB_2)!, { findThread: withoutIntermediate })
        .threadId,
    ).toBe(ROOT);

    // Unloaded listed user fork that has workspace state rows keeps fork affinity instead of jumping to root.
    const withoutFork = ({ threadId }: { readonly threadId: ThreadId }) =>
      threadId === USER_FORK ? undefined : nodes.get(threadId);
    expect(
      resolveWorkspaceAffinityOwner(nodes.get(FORK_SUB)!, {
        findThread: withoutFork,
        hasStatesForThread: ({ threadId }) => threadId === USER_FORK,
      }).threadId,
    ).toBe(USER_FORK);

    // Cycle guard terminates safely without hanging.
    expect(resolveWorkspaceAffinityOwner(nodes.get(CYCLE_A)!, { findThread }).isSubthread).toBe(
      true,
    );

    // Cross-environment delegated child inherits remote parent's ref.
    expect(resolveWorkspaceAffinityOwner(nodes.get(REMOTE_CHILD)!, { findThread })).toMatchObject({
      environmentId: REMOTE_ENV,
      threadId: REMOTE_PARENT,
      isSubthread: true,
    });

    // Subthread projection preserves the subthread's OWN settled/archived/pinned/group state,
    // never overwriting it from parent workspace rows (nor hiding it as settled/archived).
    const workspaces = [PERSONAL, WORK, EVERYTHING_WORKSPACE_PROFILE];
    const parentSettledInWork: ReadonlyArray<ThreadWorkspaceStateEntry> = [
      {
        threadId: ROOT,
        workspaceId: "work",
        seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        sentFromWorkspaceId: null,
        settledAt: IsoDateTime.make("2026-04-10T11:00:00.000Z"),
        archivedAt: IsoDateTime.make("2026-04-10T12:00:00.000Z"),
        pinnedAt: IsoDateTime.make("2026-04-10T10:05:00.000Z"),
        group: { id: "g-work", name: "Work Group" },
      },
    ];
    const unsettledSubagentShell: ProjectableWorkspaceThreadShell = {
      ...makeShell(SUB_1),
      lineage: nodes.get(SUB_1)!.lineage,
      settledOverride: null,
      settledAt: null,
      archivedAt: null,
    };
    const projectedUnsettled = projectThreadShellForWorkspace(unsettledSubagentShell, {
      activeWorkspace: WORK,
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: parentSettledInWork,
      statesLoaded: true,
    });
    expect(projectedUnsettled).toBe(unsettledSubagentShell);
    expect(projectedUnsettled.settledOverride).toBeNull();
    expect(projectedUnsettled.archivedAt).toBeNull();
    expect(projectedUnsettled.pinnedAt).toBeNull();
    expect(projectedUnsettled.group).toBeNull();

    const settledSubagentShell: ProjectableWorkspaceThreadShell = {
      ...makeShell(SUB_2),
      lineage: nodes.get(SUB_2)!.lineage,
      settledOverride: "settled",
      settledAt: "2026-04-10T13:00:00.000Z",
      archivedAt: null,
    };
    const projectedSettled = projectThreadShellForWorkspace(settledSubagentShell, {
      activeWorkspace: PERSONAL,
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: [],
      statesLoaded: true,
    });
    expect(projectedSettled).toBe(settledSubagentShell);
    expect(projectedSettled.settledOverride).toBe("settled");
    expect(projectedSettled.settledAt).toBe("2026-04-10T13:00:00.000Z");

    // Subthreads never show workspace visibility menus or "Archive everywhere".
    expect(
      buildThreadWorkspaceVisibilityEntries({
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: parentSettledInWork,
        isSubthread: true,
      }),
    ).toEqual([]);
    expect(
      shouldLabelArchiveEverywhere({
        activeWorkspaceId: "work",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: [
          { ...parentSettledInWork[0]!, settledAt: null, archivedAt: null },
          {
            ...parentSettledInWork[0]!,
            workspaceId: "personal",
            settledAt: null,
            archivedAt: null,
          },
        ],
        statesLoaded: true,
        isSubthread: true,
      }),
    ).toBe(false);
  });

  effectIt.effect(
    "overlays optimistic workspace ownership immediately, resolves Everything to concrete default, prunes permanently on stream events, and rolls back cleanly",
    () =>
      Effect.gen(function* () {
        const workspaces = [PERSONAL, WORK, EVERYTHING_WORKSPACE_PROFILE];
        const events = yield* Queue.unbounded<WorkspaceThreadStateStreamEvent>();
        const sessionRef = yield* SubscriptionRef.make<Option.Option<unknown>>(
          Option.some({
            id: "session-optimistic",
            client: {
              [WS_METHODS.workspaceProfilesSubscribeThreadStates]: () => Stream.fromQueue(events),
            },
            reportProtocolError: () => Effect.void,
          }),
        );
        const supervisor = {
          target: { environmentId: ENV_ID, label: "Test" },
          session: sessionRef,
        } as unknown as EnvironmentSupervisor.EnvironmentSupervisor["Service"];
        const environmentRegistry = EnvironmentRegistry.EnvironmentRegistry.of({
          followStream: <A, E>(
            _environmentId: EnvironmentId,
            source: Stream.Stream<A, E, EnvironmentSupervisor.EnvironmentSupervisor>,
          ) =>
            Stream.provideService(source, EnvironmentSupervisor.EnvironmentSupervisor, supervisor),
        } as unknown as EnvironmentRegistry.EnvironmentRegistry["Service"]);

        const runtime = Atom.runtime(
          Layer.succeed(EnvironmentRegistry.EnvironmentRegistry, environmentRegistry),
        );
        const atoms = createWorkspaceProfileEnvironmentAtoms(runtime);
        const registry = AtomRegistry.make();
        let waitPredicate: ((states: EnvironmentWorkspaceThreadStates) => boolean) | null = null;
        let waitDeferred: Deferred.Deferred<void> | null = null;
        const statesAtom = atoms.statesAtom(ENV_ID);
        const unsubscribe = registry.subscribe(
          statesAtom,
          (states) => {
            if (waitPredicate && waitDeferred && waitPredicate(states)) {
              const target = waitDeferred;
              waitPredicate = null;
              waitDeferred = null;
              Deferred.doneUnsafe(target, Exit.void);
            }
          },
          { immediate: true },
        );
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            unsubscribe();
            registry.dispose();
            resetOptimisticThreadWorkspaceStatesForTests();
          }),
        );

        const pushAndAwait = (
          event: WorkspaceThreadStateStreamEvent,
          predicate: (states: EnvironmentWorkspaceThreadStates) => boolean,
        ) =>
          Effect.gen(function* () {
            const done = yield* Deferred.make<void>();
            waitPredicate = predicate;
            waitDeferred = done;
            yield* Queue.offer(events, event);
            if (predicate(registry.get(statesAtom))) {
              waitPredicate = null;
              waitDeferred = null;
              return;
            }
            yield* Deferred.await(done);
          });

        // Initial snapshot loads default concrete workspace "personal" with no rows.
        yield* pushAndAwait(
          { kind: "snapshot", defaultWorkspaceId: "personal", states: [] },
          (states) => states.loaded,
        );

        // 1) Optimistic creation in non-default workspace "work" is immediately active in Work and otherWorkspaces in Personal.
        const handleWork = beginOptimisticThreadWorkspaceOwnership({
          environmentId: ENV_ID,
          threadId: THREAD_1,
          workspaceProfileId: "work",
          group: { id: "g-1", name: "Launch" },
        });
        const afterStamp = registry.get(statesAtom);
        expect(
          afterStamp.statesByThreadId.get(THREAD_1)?.map((entry) => entry.workspaceId),
        ).toEqual(["work"]);
        expect(afterStamp.statesByThreadId.get(THREAD_1)?.[0]?.group).toEqual({
          id: "g-1",
          name: "Launch",
        });
        expect(
          resolveThreadWorkspacePlacement({
            activeWorkspaceId: "work",
            workspaces,
            defaultWorkspaceId: "personal",
            statesForThread: afterStamp.statesByThreadId.get(THREAD_1) ?? [],
            statesLoaded: afterStamp.loaded,
          }),
        ).toBe("active");
        expect(
          resolveThreadWorkspacePlacement({
            activeWorkspaceId: "personal",
            workspaces,
            defaultWorkspaceId: "personal",
            statesForThread: afterStamp.statesByThreadId.get(THREAD_1) ?? [],
            statesLoaded: afterStamp.loaded,
          }),
        ).toBe("otherWorkspaces");

        // 2) Server upsert permanently prunes the optimistic entry so a later server hide/remove cannot resurrect it.
        const serverWorkRow: ThreadWorkspaceStateEntry = {
          threadId: THREAD_1,
          workspaceId: "work",
          seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
          lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
          sentFromWorkspaceId: null,
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: { id: "g-server", name: "Server Group" },
        };
        yield* pushAndAwait(
          { kind: "upsert", entries: [serverWorkRow] },
          (states) => states.statesByThreadId.get(THREAD_1)?.[0]?.group?.id === "g-server",
        );
        handleWork.confirm();
        yield* pushAndAwait(
          { kind: "thread.states.replaced", threadId: THREAD_1, entries: [] },
          (states) => states.statesByThreadId.get(THREAD_1) === undefined,
        );
        expect(registry.get(statesAtom).statesByThreadId.get(THREAD_1)).toBeUndefined();

        // 3) Everything resolves to the environment's concrete default workspace ("personal"), never "everything", and rolls back cleanly.
        const handleEverything = beginOptimisticThreadWorkspaceOwnership({
          environmentId: ENV_ID,
          threadId: THREAD_2,
          workspaceProfileId: EVERYTHING_WORKSPACE_PROFILE_ID,
        });
        expect(
          registry
            .get(statesAtom)
            .statesByThreadId.get(THREAD_2)
            ?.map((entry) => entry.workspaceId),
        ).toEqual(["personal"]);
        handleEverything.rollback();
        expect(registry.get(statesAtom).statesByThreadId.get(THREAD_2)).toBeUndefined();

        // 4) thread.deleted prunes optimistic-only entries immediately even when server state had no row yet.
        beginOptimisticThreadWorkspaceOwnership({
          environmentId: ENV_ID,
          threadId: THREAD_2,
          workspaceProfileId: "work",
        });
        expect(registry.get(statesAtom).statesByThreadId.get(THREAD_2)).toHaveLength(1);
        yield* pushAndAwait(
          { kind: "thread.deleted", threadId: THREAD_2 },
          (states) => states.statesByThreadId.get(THREAD_2) === undefined,
        );

        // 5) Optimistic activation clears settledAt immediately on an existing partially-settled row and rolls back on failure.
        const settledWorkRow: ThreadWorkspaceStateEntry = {
          ...serverWorkRow,
          settledAt: IsoDateTime.make("2026-04-10T11:00:00.000Z"),
        };
        const activePersonalRow: ThreadWorkspaceStateEntry = {
          ...serverWorkRow,
          workspaceId: "personal",
          settledAt: null,
        };
        yield* pushAndAwait(
          {
            kind: "thread.states.replaced",
            threadId: THREAD_1,
            entries: [activePersonalRow, settledWorkRow],
          },
          (states) => states.statesByThreadId.get(THREAD_1)?.length === 2,
        );
        expect(
          resolveThreadWorkspacePlacement({
            activeWorkspaceId: "work",
            workspaces,
            defaultWorkspaceId: "personal",
            statesForThread: registry.get(statesAtom).statesByThreadId.get(THREAD_1) ?? [],
            statesLoaded: true,
          }),
        ).toBe("otherWorkspaces");

        const activateHandle = beginOptimisticThreadWorkspaceOwnership({
          environmentId: ENV_ID,
          threadId: THREAD_1,
          workspaceProfileId: "work",
          kind: "activate",
        });
        expect(
          resolveThreadWorkspacePlacement({
            activeWorkspaceId: "work",
            workspaces,
            defaultWorkspaceId: "personal",
            statesForThread: registry.get(statesAtom).statesByThreadId.get(THREAD_1) ?? [],
            statesLoaded: true,
          }),
        ).toBe("active");
        activateHandle.rollback();
        expect(
          resolveThreadWorkspacePlacement({
            activeWorkspaceId: "work",
            workspaces,
            defaultWorkspaceId: "personal",
            statesForThread: registry.get(statesAtom).statesByThreadId.get(THREAD_1) ?? [],
            statesLoaded: true,
          }),
        ).toBe("otherWorkspaces");
      }),
  );

  it("treats global threadSettledOverride === 'settled' as settled in member concrete workspaces and Everything even before workspace-state upsert arrives", () => {
    const workspaces = [PERSONAL, WORK, EVERYTHING_WORKSPACE_PROFILE];
    const staleStates: ThreadWorkspaceStateEntry[] = [
      {
        threadId: THREAD_1,
        workspaceId: "personal",
        seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        sentFromWorkspaceId: "work",
        settledAt: null,
        archivedAt: null,
        pinnedAt: IsoDateTime.make("2026-04-10T10:05:00.000Z"),
        group: { id: "g-personal", name: "Personal Group" },
      },
    ];
    const globallySettledShell: ProjectableWorkspaceThreadShell = {
      ...makeShell(THREAD_1),
      settledOverride: "settled",
      settledAt: "2026-04-10T12:00:00.000Z",
      pinnedAt: "2026-04-10T10:05:00.000Z",
    };

    expect(
      resolveThreadWorkspacePlacement({
        activeWorkspaceId: "personal",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: staleStates,
        statesLoaded: true,
        threadSettledOverride: "settled",
      }),
    ).toBe("settled");
    expect(
      resolveThreadWorkspacePlacement({
        activeWorkspaceId: EVERYTHING_WORKSPACE_PROFILE_ID,
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: staleStates,
        statesLoaded: true,
        threadSettledOverride: "settled",
      }),
    ).toBe("settled");
    // Non-member workspace still places it in otherWorkspaces.
    expect(
      resolveThreadWorkspacePlacement({
        activeWorkspaceId: "work",
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: staleStates,
        statesLoaded: true,
        threadSettledOverride: "settled",
      }),
    ).toBe("otherWorkspaces");

    const projectedPersonal = projectThreadShellForWorkspace(globallySettledShell, {
      activeWorkspace: PERSONAL,
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: staleStates,
      statesLoaded: true,
    });
    expect(projectedPersonal.settledOverride).toBe("settled");
    expect(projectedPersonal.settledAt).toBe("2026-04-10T12:00:00.000Z");
    expect(projectedPersonal.pinnedAt).toBeNull();

    const projectedEverything = projectThreadShellForWorkspace(globallySettledShell, {
      activeWorkspace: EVERYTHING_WORKSPACE_PROFILE,
      workspaces,
      defaultWorkspaceId: "personal",
      statesForThread: staleStates,
      statesLoaded: true,
    });
    expect(projectedEverything.settledOverride).toBe("settled");
    expect(projectedEverything.settledAt).toBe("2026-04-10T12:00:00.000Z");
    expect(projectedEverything.pinnedAt).toBeNull();
  });
});
