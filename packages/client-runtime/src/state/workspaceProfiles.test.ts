import {
  DEFAULT_WORKSPACE_PROFILE,
  DEFAULT_WORKSPACE_PROFILE_ID,
  EnvironmentId,
  IsoDateTime,
  ThreadId,
  normalizeThreadViews,
  type T3WorkspaceProfile,
  type ThreadView,
  type ThreadWorkspaceStateEntry,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";
import {
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  applyWorkspaceThreadStateStreamEvent,
  buildThreadWorkspaceVisibilityEntries,
  canDeleteWorkspaceProfile,
  createWorkspaceProfilesConvergenceController,
  formatSentFromWorkspaceLabel,
  isStaleSettledThread,
  isThreadSeenByWorkspace,
  isThreadVisibleInWorkspace,
  nextWorkspacesUpdatedAt,
  planWorkspaceSyncWrites,
  projectThreadShellForWorkspace,
  resolveActiveWorkspaceForEnvironment,
  resolveConvergedWorkspacesState,
  resolveOtherOwnerWorkspaceNames,
  resolveThreadOriginWorkspace,
  resolveThreadRowSentFromLabel,
  resolveThreadVisibleWorkspaceIds,
  updateWorkspaceProfileInSettings,
  validateWorkspaceProfileName,
  type ProjectableWorkspaceThreadShell,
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
  it("projects non-member threads as archived (not settled) and isolates per-workspace pins, groups, and settled states", () => {
    const states: ThreadWorkspaceStateEntry[] = [
      {
        threadId: THREAD_1,
        workspaceId: "personal",
        seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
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
        settledAt: IsoDateTime.make("2026-04-10T11:00:00.000Z"),
        archivedAt: null,
        pinnedAt: null,
        group: null,
      },
    ];

    const forPersonal = projectThreadShellForWorkspace(makeShell(THREAD_1), {
      activeWorkspace: PERSONAL,
      defaultWorkspaceId: "personal",
      statesForThread: states,
    });
    expect(forPersonal.settledOverride).toBeNull();
    expect(forPersonal.archivedAt).toBeNull();
    expect(forPersonal.pinnedAt).not.toBeNull();
    expect(forPersonal.group?.name).toBe("Personal Group");

    const forWork = projectThreadShellForWorkspace(makeShell(THREAD_1), {
      activeWorkspace: WORK,
      defaultWorkspaceId: "personal",
      statesForThread: states,
    });
    expect(forWork.settledOverride).toBe("settled");
    expect(forWork.archivedAt).toBeNull();
    expect(forWork.pinnedAt).toBeNull();
    expect(forWork.group).toBeNull();

    // Thread owned exclusively by Work projects as ARCHIVED (not settled) when viewed from Personal.
    const workOnlyStates: ThreadWorkspaceStateEntry[] = [
      {
        threadId: THREAD_2,
        workspaceId: "work",
        seenAt: IsoDateTime.make("2026-04-10T12:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T12:00:00.000Z"),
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

    const workThreadForPersonal = projectThreadShellForWorkspace(makeShell(THREAD_2), {
      activeWorkspace: PERSONAL,
      defaultWorkspaceId: "personal",
      statesForThread: workOnlyStates,
    });
    expect(workThreadForPersonal.archivedAt).toBe("2026-04-10T12:00:00.000Z");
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

  it("identifies stale settled threads older than 1 week since last interaction", () => {
    const nowMs = Date.parse("2026-04-20T00:00:00.000Z");
    const eightDaysAgo = "2026-04-12T00:00:00.000Z";
    const threeDaysAgo = "2026-04-17T00:00:00.000Z";

    expect(
      isStaleSettledThread(
        {
          settledOverride: "settled",
          latestRun: { completedAt: eightDaysAgo },
          updatedAt: threeDaysAgo,
        },
        nowMs,
      ),
    ).toBe(true);

    expect(
      isStaleSettledThread(
        {
          settledOverride: "settled",
          latestRun: { completedAt: threeDaysAgo },
          updatedAt: eightDaysAgo,
        },
        nowMs,
      ),
    ).toBe(false);

    expect(
      isStaleSettledThread(
        {
          settledOverride: null,
          latestRun: { completedAt: eightDaysAgo },
          updatedAt: eightDaysAgo,
        },
        nowMs,
      ),
    ).toBe(false);
  });

  it("applies workspace thread state stream events including snapshot, upsert, thread.states.replaced, and deletions", () => {
    const entryA: ThreadWorkspaceStateEntry = {
      threadId: THREAD_1,
      workspaceId: "personal",
      seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
      lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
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
    expect(converged.workspaces.map((w) => w.id)).toEqual(["personal", "work"]);
    expect(writes.map((w) => w.environmentId)).toEqual([LOCAL_ENV]);
    expect(writes[0]?.patch.workspaces?.map((w) => w.id)).toEqual(["personal", "work"]);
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
    expect(bootstrap.workspaces.map((w) => w.id)).toEqual(["personal", "work"]);
    controller.dispose();
  });

  it("validates workspace names, guards default/last workspace deletion, and builds thread visibility & Sent from badges", () => {
    expect(validateWorkspaceProfileName("   ", [PERSONAL, WORK])).toBe("required");
    expect(validateWorkspaceProfileName("work", [PERSONAL, WORK])).toBe("duplicate");
    expect(validateWorkspaceProfileName("WORK", [PERSONAL, WORK], "work")).toBeNull();
    expect(validateWorkspaceProfileName("Side Projects", [PERSONAL, WORK])).toBeNull();

    // Sole workspace cannot be deleted; default workspaces cannot be deleted; non-default can.
    expect(
      canDeleteWorkspaceProfile({
        workspaceId: "personal",
        workspaces: [PERSONAL],
        defaultWorkspaceIds: new Set(["personal"]),
      }),
    ).toBe(false);
    expect(
      canDeleteWorkspaceProfile({
        workspaceId: "personal",
        workspaces: [PERSONAL, WORK],
        defaultWorkspaceIds: new Set(["personal"]),
      }),
    ).toBe(false);
    expect(
      canDeleteWorkspaceProfile({
        workspaceId: "work",
        workspaces: [PERSONAL, WORK],
        defaultWorkspaceIds: new Set(["personal"]),
      }),
    ).toBe(true);

    // Visibility entries return empty for 1 workspace, disable the sole visible workspace when >1 exist.
    expect(
      buildThreadWorkspaceVisibilityEntries({
        workspaces: [PERSONAL],
        defaultWorkspaceId: "personal",
        statesForThread: [],
      }),
    ).toEqual([]);
    const singleVisible = buildThreadWorkspaceVisibilityEntries({
      workspaces: [PERSONAL, WORK],
      defaultWorkspaceId: "personal",
      statesForThread: [
        {
          threadId: THREAD_1,
          workspaceId: "personal",
          seenAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
          lastSentAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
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

    const bothVisible = buildThreadWorkspaceVisibilityEntries({
      workspaces: [PERSONAL, WORK],
      defaultWorkspaceId: "personal",
      statesForThread: [
        {
          threadId: THREAD_1,
          workspaceId: "personal",
          seenAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
          lastSentAt: IsoDateTime.make("2026-04-10T08:00:00.000Z"),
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
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        },
      ],
    });
    expect(bothVisible).toEqual([
      { id: "personal", name: "Personal", visible: true, disabled: false },
      { id: "work", name: "Work", visible: true, disabled: false },
    ]);

    // Sent from <Name> row badge rules.
    expect(
      resolveThreadRowSentFromLabel({
        hasMultipleWorkspaces: false,
        activeWorkspaceId: "personal",
        originWorkspace: { id: "work", name: "Work" },
        isVisibleInActiveWorkspace: true,
        searching: false,
      }),
    ).toBeNull();
    expect(
      resolveThreadRowSentFromLabel({
        hasMultipleWorkspaces: true,
        activeWorkspaceId: "personal",
        originWorkspace: { id: "personal", name: "Personal" },
        isVisibleInActiveWorkspace: true,
        searching: false,
      }),
    ).toBeNull();
    const otherOriginLabel = resolveThreadRowSentFromLabel({
      hasMultipleWorkspaces: true,
      activeWorkspaceId: "personal",
      originWorkspace: { id: "work", name: "Work" },
      isVisibleInActiveWorkspace: true,
      searching: false,
    });
    expect(otherOriginLabel).toBe("Sent from Work");
    expect(otherOriginLabel?.toLowerCase()).not.toContain("workspace");

    const hiddenSearchResultLabel = resolveThreadRowSentFromLabel({
      hasMultipleWorkspaces: true,
      activeWorkspaceId: "personal",
      originWorkspace: { id: "work", name: "Work" },
      isVisibleInActiveWorkspace: false,
      searching: true,
    });
    expect(hiddenSearchResultLabel).toBe("Sent from Work");
    expect(hiddenSearchResultLabel?.toLowerCase()).not.toContain("workspace");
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
});
