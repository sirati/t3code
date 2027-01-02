import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  type EnvironmentWorkspaceThreadStates,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { EnvironmentId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerConfig } from "@t3tools/contracts/server";
import { type ThreadView, ThreadViewId } from "@t3tools/contracts/threadViews";
import {
  DEFAULT_WORKSPACE_PROFILE_ID,
  T3WorkspaceProfileId,
} from "@t3tools/contracts/workspaceProfileId";
import {
  DEFAULT_WORKSPACE_PROFILE,
  type T3WorkspaceProfile,
} from "@t3tools/contracts/workspaceProfiles";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it } from "vite-plus/test";

import { scopedThreadKey } from "../../lib/scopedEntities";
import {
  createMobileMailboxPrefetchInstaller,
  resolveActiveMobileThreadKeyFromPathname,
  type MobileMailboxListScope,
} from "./mobileMailboxAdvance";

const ENV_PAPA = EnvironmentId.make("env-papa");
const PROJECT_1 = ProjectId.make("project-1");
const PROVIDER_1 = ProviderInstanceId.make("codex");
const WS_PAPA = DEFAULT_WORKSPACE_PROFILE_ID;
const WS_JOLLY = T3WorkspaceProfileId.make("ws-jolly");

const MAILBOX_VIEW: ThreadView = {
  id: ThreadViewId.make("view-mailbox"),
  name: "Mailbox",
  mode: "mailbox",
  projectKeys: [],
  workingVisibility: "inherit",
  pinnedBehavior: "top",
  pinMode: "separate",
  pinnedThreadKeys: [],
  unpinnedThreadKeys: [],
  hiddenThreadKeys: [],
  groupMode: "disabled",
  threadGroups: [],
  ungroupedThreadKeys: [],
  mailboxSnoozes: [],
};

function makeShell(id: string, updatedAt: string): EnvironmentThreadShell {
  const threadId = ThreadId.make(id);
  return {
    environmentId: ENV_PAPA,
    id: threadId,
    projectId: PROJECT_1,
    title: id,
    providerInstanceId: PROVIDER_1,
    modelSelection: { instanceId: PROVIDER_1, model: "gpt-5.4" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    linkOrigin: null,
    delegatedFrom: null,
    handoff: null,
    workflowRun: null,
    activeProviderThreadId: null,
    latestRun: {
      runId: RunId.make(`run-${id}`),
      status: "completed",
      requestedAt: updatedAt,
      startedAt: updatedAt,
      completedAt: updatedAt,
      assistantMessageId: null,
    },
    runtime: null,
    latestUserMessageAt: updatedAt,
    hasPendingApprovals: false,
    hasPendingUserInput: false,
    pendingUserInputAt: null,
    pendingSubagentRequest: null,
    pendingGuestMessageCount: 0,
    hasActionableProposedPlan: false,
    pendingBackgroundTasks: [],
    providerInstanceHistory: [PROVIDER_1],
    goal: null,
    itemCount: 2,
    visibleItemCount: 2,
    createdAt: updatedAt,
    updatedAt,
    lastVisitedAt: "2026-06-01T07:00:00.000Z",
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    unsettledAt: null,
    snoozedUntil: null,
    snoozedAt: null,
    pinnedAt: null,
    pinOrderKey: null,
    activeOrderKey: null,
    pullRequests: [],
    deletedAt: null,
    source: {
      id: threadId,
      projectId: PROJECT_1,
      title: id,
      providerInstanceId: PROVIDER_1,
      modelSelection: { instanceId: PROVIDER_1, model: "gpt-5.4" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
      createdBy: "user",
      creationSource: "mobile",
      latestRunId: RunId.make(`run-${id}`),
      activeRunId: null,
      status: "idle",
      pendingRuntimeRequest: null,
      latestVisibleMessage: null,
      latestUserMessageAt: null,
      hasActionableProposedPlan: false,
      itemCount: 2,
      visibleItemCount: 2,
      createdAt: updatedAt as never,
      updatedAt: updatedAt as never,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      unsettledAt: null,
      activeOrderKey: null,
      pinnedAt: null,
      pinOrderKey: null,
      snoozedUntil: null,
      snoozedAt: null,
      deletedAt: null,
      pullRequests: [],
    },
  };
}

async function flushMicrotasks(): Promise<void> {
  for (let i = 0; i < 8; i += 1) {
    await Promise.resolve();
  }
}

describe("createMobileMailboxPrefetchInstaller", () => {
  it("gates multi-workspace environments until workspace states load, skips wrong-workspace threads, tracks active path, and releases holds on dispose", async () => {
    const registry = AtomRegistry.make();
    const prefetchedCalls: Array<string> = [];
    const heldTargetHistory: Array<ReadonlyArray<string>> = [];
    const warmKeys = new Set<string>();

    const jollyWorkspace: T3WorkspaceProfile = {
      ...DEFAULT_WORKSPACE_PROFILE,
      id: WS_JOLLY,
      name: "Jolly",
    };

    const preferencesAtom = Atom.make(
      AsyncResult.success({ activeThreadViewId: MAILBOX_VIEW.id }),
    ).pipe(Atom.keepAlive);
    const effectiveThreadViewsAtom = Atom.make({
      threadViews: [MAILBOX_VIEW],
      mailboxQueueDeferrals: [],
    }).pipe(Atom.keepAlive);
    const liveNavigationThreadShellsAtom = Atom.make<ReadonlyArray<EnvironmentThreadShell>>(
      [],
    ).pipe(Atom.keepAlive);
    const quietThreadShellsAtom = Atom.make<ReadonlyArray<EnvironmentThreadShell>>([]).pipe(
      Atom.keepAlive,
    );
    const shellAtoms = new Map<string, Atom.Writable<EnvironmentThreadShell | null>>();
    const threadShellAtom = (ref: ScopedThreadRef) => {
      const key = scopedThreadKey(ref.environmentId, ref.threadId);
      let atom = shellAtoms.get(key);
      if (atom === undefined) {
        atom = Atom.make<EnvironmentThreadShell | null>(null).pipe(Atom.keepAlive);
        shellAtoms.set(key, atom);
      }
      return atom;
    };
    const syncedWorkspacesAtom = Atom.make<{
      readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
      readonly defaultWorkspaceId: T3WorkspaceProfileId;
      readonly activeWorkspace: T3WorkspaceProfile;
    }>({
      workspaces: [DEFAULT_WORKSPACE_PROFILE, jollyWorkspace],
      defaultWorkspaceId: WS_PAPA,
      activeWorkspace: DEFAULT_WORKSPACE_PROFILE,
    }).pipe(Atom.keepAlive);
    const serverConfigsAtom = Atom.make<ReadonlyMap<EnvironmentId, ServerConfig>>(new Map()).pipe(
      Atom.keepAlive,
    );
    const workspaceStatesByEnvironmentAtom = Atom.make<
      ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>
    >(new Map([[ENV_PAPA, EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES]])).pipe(Atom.keepAlive);
    const connectedEnvironmentIdsAtom = Atom.make<ReadonlyArray<EnvironmentId>>([ENV_PAPA]).pipe(
      Atom.keepAlive,
    );
    const queuedThreadKeysAtom = Atom.make<ReadonlySet<string>>(new Set<string>()).pipe(
      Atom.keepAlive,
    );
    const activeThreadKeyAtom = Atom.make<string | null>(null).pipe(Atom.keepAlive);
    const listScopeAtom = Atom.make<MobileMailboxListScope>({
      environmentId: null,
      fallbackProjectRefs: null,
    }).pipe(Atom.keepAlive);
    const inboxReturnsVersionAtom = Atom.make(0).pipe(Atom.keepAlive);

    const jolly1 = makeShell("jolly-1", "2026-06-01T08:00:00.000Z");
    const jolly2 = makeShell("jolly-2", "2026-06-01T08:01:00.000Z");
    const papa1 = makeShell("papa-1", "2026-06-01T08:02:00.000Z");
    const papa2 = makeShell("papa-2", "2026-06-01T08:03:00.000Z");
    const papa3 = makeShell("papa-3", "2026-06-01T08:04:00.000Z");
    const papa4 = makeShell("papa-4", "2026-06-01T08:05:00.000Z");
    registry.set(liveNavigationThreadShellsAtom, [jolly1, jolly2, papa1, papa2, papa3, papa4]);

    const install = createMobileMailboxPrefetchInstaller({
      registry,
      preferencesAtom,
      effectiveThreadViewsAtom,
      liveNavigationThreadShellsAtom,
      quietThreadShellsAtom,
      threadShellAtom,
      syncedWorkspacesAtom,
      serverConfigsAtom,
      workspaceStatesByEnvironmentAtom,
      connectedEnvironmentIdsAtom,
      queuedThreadKeysAtom,
      activeThreadKeyAtom,
      listScopeAtom,
      inboxReturnsVersionAtom,
      inboxReturnAt: () => undefined,
      subscribeInboxReturns: () => () => {},
      bumpInboxReturnsVersion: () => {
        registry.update(inboxReturnsVersionAtom, (version) => version + 1);
      },
      isTargetWarm: (target) => warmKeys.has(target.key),
      setPrefetchedThreads: (refs) => {
        heldTargetHistory.push(refs.map((ref) => String(ref.threadId)));
      },
      prefetchTarget: async (target) => {
        prefetchedCalls.push(String(target.ref.threadId));
        warmKeys.add(target.key);
        return "completed";
      },
    });

    const dispose = install();
    await flushMicrotasks();

    // Workspace states are not loaded yet -> zero requests burned on wrong-workspace threads.
    expect(prefetchedCalls).toEqual([]);
    expect(heldTargetHistory).toEqual([["jolly-1", "jolly-2", "papa-1"]]);

    const workspaceEntry = (threadId: ThreadId, workspaceId: T3WorkspaceProfileId) => ({
      threadId,
      workspaceId,
      seenAt: "2026-06-01T08:00:00.000Z",
      lastSentAt: null,
      sentFromWorkspaceId: null,
      settledAt: null,
      archivedAt: null,
      pinnedAt: null,
      group: null,
    });

    // Once workspace states hydrate, only active-workspace top-3 threads are prefetched in FIFO order.
    registry.set(
      workspaceStatesByEnvironmentAtom,
      new Map<EnvironmentId, EnvironmentWorkspaceThreadStates>([
        [
          ENV_PAPA,
          {
            defaultWorkspaceId: WS_PAPA,
            loaded: true,
            statesByThreadId: new Map([
              [jolly1.id, [workspaceEntry(jolly1.id, WS_JOLLY)]],
              [jolly2.id, [workspaceEntry(jolly2.id, WS_JOLLY)]],
            ]),
          },
        ],
      ]),
    );
    await flushMicrotasks();

    expect(prefetchedCalls).toEqual(["papa-1", "papa-2", "papa-3"]);

    // Switching active thread excludes papa-1 and prefetches papa-4 into the top-3 window.
    registry.set(activeThreadKeyAtom, scopedThreadKey(ENV_PAPA, papa1.id));
    await flushMicrotasks();
    expect(prefetchedCalls).toEqual(["papa-1", "papa-2", "papa-3", "papa-4"]);

    // Evicting papa-2 from memory re-warms it when targets re-pump instead of silently skipping.
    warmKeys.delete(scopedThreadKey(ENV_PAPA, papa2.id));
    registry.set(activeThreadKeyAtom, null);
    await flushMicrotasks();
    expect(prefetchedCalls).toEqual(["papa-1", "papa-2", "papa-3", "papa-4", "papa-2"]);

    // Disposing clears memory holds.
    dispose();
    expect(heldTargetHistory.at(-1)).toEqual([]);
    registry.dispose();
  });

  it("parses active thread keys from compact and split-view thread pathnames", () => {
    expect(resolveActiveMobileThreadKeyFromPathname(`/threads/${ENV_PAPA}/thread-abc`)).toBe(
      scopedThreadKey(ENV_PAPA, ThreadId.make("thread-abc")),
    );
    expect(resolveActiveMobileThreadKeyFromPathname(`/threads/${ENV_PAPA}/thread-xyz/files`)).toBe(
      scopedThreadKey(ENV_PAPA, ThreadId.make("thread-xyz")),
    );
    expect(resolveActiveMobileThreadKeyFromPathname("/")).toBeNull();
  });
});
