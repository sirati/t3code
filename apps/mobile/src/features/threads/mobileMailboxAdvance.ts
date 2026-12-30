import { parseScopedThreadKey } from "@t3tools/client-runtime/environment";
import { isThreadWorking } from "@t3tools/client-runtime/state/thread-inbox";
import {
  createMailboxThreadPrefetcher,
  isEnvironmentReadyForMailboxPrefetch,
  mailboxPrefetchTargetsEqual,
  selectMailboxPrefetchTargets,
  type MailboxPrefetchOutcome,
  type MailboxPrefetchTarget,
} from "@t3tools/client-runtime/state/mailbox-prefetch";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  buildThreadListItems,
  resolveActiveThreadView,
  resolveEffectiveGroupMode,
  resolveEffectivePinMode,
  resolveNextMailboxThread,
  threadViewHiddenKeysSet,
  threadViewPinnedKeysSet,
  threadViewProjectKeysSet,
  threadViewUnpinnedKeysSet,
} from "@t3tools/client-runtime/state/thread-list";
import { resolveListedAncestorThreadRef } from "@t3tools/client-runtime/state/threads";
import {
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  createWorkspaceProfileQueryHelpers,
  type EnvironmentWorkspaceThreadStates,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { EnvironmentId, ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { ServerConfig } from "@t3tools/contracts/server";
import {
  DEFAULT_THREAD_VIEW_ID,
  type MailboxQueueDeferral,
  type ThreadView,
} from "@t3tools/contracts/threadViews";
import type { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import {
  getConcreteWorkspaceProfiles,
  normalizeWorkspaceProfiles,
  type T3WorkspaceProfile,
} from "@t3tools/contracts/workspaceProfiles";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

import { scopedThreadKey } from "../../lib/scopedEntities";
import { parseActiveThreadPath } from "../keyboard/hardwareKeyboardCommands";

export function resolveThreadViewProjectRefs(view: ThreadView): ReadonlyArray<{
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
}> | null {
  if (view.id === DEFAULT_THREAD_VIEW_ID) return null;
  const keys = threadViewProjectKeysSet(view);
  if (keys === null) return null;
  return [...keys].flatMap((entry) => {
    const separator = entry.indexOf(":");
    if (separator <= 0 || separator >= entry.length - 1) return [];
    return [
      {
        environmentId: EnvironmentId.make(entry.slice(0, separator)),
        projectId: ProjectId.make(entry.slice(separator + 1)),
      },
    ];
  });
}

export interface ResolveMobileMailboxQueueInput {
  readonly activeView: ThreadView;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly threads: ReadonlyArray<EnvironmentThreadShell>;
  readonly environmentId: EnvironmentId | null;
  readonly projectRefs: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly projectId: ProjectId;
  }> | null;
  readonly now: string;
  readonly otherWorkspaceThreadKeys: ReadonlySet<string>;
  readonly sentFromThreadKeys: ReadonlySet<string>;
  readonly queuedThreadKeys: ReadonlySet<string>;
  readonly inboxReturnAt?: (thread: EnvironmentThreadShell) => number | undefined;
}

export function resolveMobileMailboxQueue(input: ResolveMobileMailboxQueueInput): {
  readonly mailboxQueueThreads: ReadonlyArray<EnvironmentThreadShell>;
  readonly mailboxSnoozedThreads: ReadonlyArray<EnvironmentThreadShell>;
} {
  if (input.activeView.mode !== "mailbox") {
    return { mailboxQueueThreads: [], mailboxSnoozedThreads: [] };
  }

  const layout = buildThreadListItems({
    threads: input.threads.filter((thread) => thread.archivedAt === null),
    environmentId: input.environmentId,
    projectRefs: input.projectRefs,
    searchQuery: "",
    queuedThreadKeys: input.queuedThreadKeys,
    now: input.now,
    workingShelfEnabled: true,
    mailboxMode: true,
    hiddenThreadKeys: threadViewHiddenKeysSet(input.activeView),
    otherWorkspaceThreadKeys: input.otherWorkspaceThreadKeys,
    sentFromThreadKeys: input.sentFromThreadKeys,
    mailboxQueueDeferrals: input.mailboxQueueDeferrals,
    mailboxSnoozes: input.activeView.mailboxSnoozes,
    pinnedBehavior: input.activeView.pinnedBehavior,
    pinMode: resolveEffectivePinMode(input.activeView),
    pinnedThreadKeys: threadViewPinnedKeysSet(input.activeView),
    unpinnedThreadKeys: threadViewUnpinnedKeysSet(input.activeView),
    pinnedThreadOrder: input.activeView.pinnedThreadKeys,
    groupMode: resolveEffectiveGroupMode(input.activeView),
    viewThreadGroups: input.activeView.threadGroups,
    ungroupedThreadKeys: input.activeView.ungroupedThreadKeys,
    isWorking: isThreadWorking,
    inboxReturnAt: input.inboxReturnAt,
  });

  return {
    mailboxQueueThreads: layout.mailboxQueueThreads ?? [],
    mailboxSnoozedThreads: layout.mailboxSnoozedThreads ?? [],
  };
}

export interface SelectMobileMailboxPrefetchTargetsInput extends ResolveMobileMailboxQueueInput {
  readonly currentThreadKey: string | null;
  readonly excludeKeys?: ReadonlySet<string> | undefined;
  readonly count?: number | undefined;
}

export function selectMobileMailboxPrefetchTargets(
  input: SelectMobileMailboxPrefetchTargetsInput,
): ReadonlyArray<MailboxPrefetchTarget> {
  if (input.activeView.mode !== "mailbox") return [];
  const { mailboxQueueThreads, mailboxSnoozedThreads } = resolveMobileMailboxQueue(input);
  return selectMailboxPrefetchTargets({
    mailboxQueueThreads,
    mailboxSnoozedThreads,
    currentThreadKey: input.currentThreadKey,
    excludeKeys: input.excludeKeys,
    count: input.count,
  });
}

export interface PlanMobileMailboxAdvanceInput extends ResolveMobileMailboxQueueInput {
  readonly threadRef: ScopedThreadRef;
  readonly excludeKeys?: ReadonlySet<string> | undefined;
  readonly onClearSearch?: (() => void) | undefined;
  readonly onSelectThread: (thread: EnvironmentThreadShell) => void;
}

/**
 * Plans a mailbox-mode advance against the unfiltered FIFO mailbox queue (ignoring any active
 * search query). Executing the returned callback closes/clears search first and then navigates
 * to the top remaining thread, or returns false at inbox zero.
 */
export function planMobileMailboxAdvanceTarget(
  input: PlanMobileMailboxAdvanceInput,
): () => boolean {
  if (input.activeView.mode !== "mailbox") return () => false;

  const { mailboxQueueThreads, mailboxSnoozedThreads } = resolveMobileMailboxQueue(input);
  const currentKey = scopedThreadKey(input.threadRef.environmentId, input.threadRef.threadId);
  const nextThread =
    resolveNextMailboxThread(mailboxQueueThreads, currentKey, input.excludeKeys) ??
    resolveNextMailboxThread(mailboxSnoozedThreads, currentKey, input.excludeKeys);

  return () => {
    input.onClearSearch?.();
    if (nextThread) {
      input.onSelectThread(nextThread);
      return true;
    }
    return false;
  };
}

export interface MobileMailboxListScope {
  readonly environmentId: EnvironmentId | null;
  readonly fallbackProjectRefs: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly projectId: ProjectId;
  }> | null;
}

const EMPTY_PREFETCH_TARGETS: ReadonlyArray<MailboxPrefetchTarget> = [];
const EMPTY_ENVIRONMENT_IDS: ReadonlySet<EnvironmentId> = new Set();

interface MobileMailboxPrefetchState {
  readonly targets: ReadonlyArray<MailboxPrefetchTarget>;
  readonly readyEnvironmentIds: ReadonlySet<EnvironmentId>;
}

const EMPTY_PREFETCH_STATE: MobileMailboxPrefetchState = {
  targets: EMPTY_PREFETCH_TARGETS,
  readyEnvironmentIds: EMPTY_ENVIRONMENT_IDS,
};

function sameEnvironmentIdSets(
  left: ReadonlySet<EnvironmentId>,
  right: ReadonlySet<EnvironmentId>,
): boolean {
  if (left === right) return true;
  if (left.size !== right.size) return false;
  for (const id of left) {
    if (!right.has(id)) return false;
  }
  return true;
}

function sameMobileMailboxPrefetchState(
  left: MobileMailboxPrefetchState,
  right: MobileMailboxPrefetchState,
): boolean {
  return (
    mailboxPrefetchTargetsEqual(left.targets, right.targets) &&
    sameEnvironmentIdSets(left.readyEnvironmentIds, right.readyEnvironmentIds)
  );
}

export function resolveActiveMobileThreadKeyFromPathname(pathname: string): string | null {
  const activeThread = parseActiveThreadPath(pathname);
  return activeThread === null
    ? null
    : scopedThreadKey(activeThread.environmentId, activeThread.threadId);
}

interface MobileMailboxPrefetchRuntimeDeps {
  readonly registry: AtomRegistry.AtomRegistry;
  readonly preferencesAtom: Atom.Atom<
    AsyncResult.AsyncResult<{ readonly activeThreadViewId?: string | null | undefined }, unknown>
  >;
  readonly effectiveThreadViewsAtom: Atom.Atom<{
    readonly threadViews: ReadonlyArray<ThreadView>;
    readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  }>;
  readonly liveNavigationThreadShellsAtom: Atom.Atom<ReadonlyArray<EnvironmentThreadShell>>;
  readonly quietThreadShellsAtom: Atom.Atom<ReadonlyArray<EnvironmentThreadShell>>;
  readonly threadShellAtom: (ref: ScopedThreadRef) => Atom.Atom<EnvironmentThreadShell | null>;
  readonly syncedWorkspacesAtom: Atom.Atom<{
    readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
    readonly defaultWorkspaceId: T3WorkspaceProfileId;
    readonly activeWorkspace: T3WorkspaceProfile;
  }>;
  readonly serverConfigsAtom: Atom.Atom<ReadonlyMap<EnvironmentId, ServerConfig>>;
  readonly workspaceStatesByEnvironmentAtom: Atom.Atom<
    ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>
  >;
  readonly connectedEnvironmentIdsAtom: Atom.Atom<ReadonlyArray<EnvironmentId>>;
  readonly queuedThreadKeysAtom: Atom.Atom<ReadonlySet<string>>;
  readonly activeThreadKeyAtom: Atom.Atom<string | null>;
  readonly listScopeAtom: Atom.Atom<MobileMailboxListScope>;
  readonly inboxReturnsVersionAtom: Atom.Atom<number>;
  readonly inboxReturnAt: (thread: EnvironmentThreadShell) => number | undefined;
  readonly subscribeInboxReturns: (listener: () => void) => () => void;
  readonly bumpInboxReturnsVersion: () => void;
  readonly isTargetWarm: (target: MailboxPrefetchTarget) => boolean;
  readonly setPrefetchedThreads: (refs: ReadonlyArray<ScopedThreadRef>) => void;
  readonly prefetchTarget: (target: MailboxPrefetchTarget) => Promise<MailboxPrefetchOutcome>;
}

export function createMobileMailboxPrefetchInstaller(deps: MobileMailboxPrefetchRuntimeDeps) {
  const stateAtom = Atom.make((get): MobileMailboxPrefetchState => {
    const preferencesResult = get(deps.preferencesAtom);
    const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
    const effective = get(deps.effectiveThreadViewsAtom);
    const activeView = resolveActiveThreadView(
      effective.threadViews,
      preferences.activeThreadViewId,
    );
    if (activeView.mode !== "mailbox") {
      return EMPTY_PREFETCH_STATE;
    }

    get(deps.inboxReturnsVersionAtom);
    const liveRawThreads = get(deps.liveNavigationThreadShellsAtom);
    if (liveRawThreads.length === 0) {
      return EMPTY_PREFETCH_STATE;
    }

    const syncedWorkspaces = get(deps.syncedWorkspacesAtom);
    const hasMultipleWorkspaces =
      getConcreteWorkspaceProfiles(syncedWorkspaces.workspaces).length > 1;
    const serverConfigs = get(deps.serverConfigsAtom);
    const statesByEnvironment = get(deps.workspaceStatesByEnvironmentAtom);
    const connectedIds = get(deps.connectedEnvironmentIdsAtom);
    const readyEnvironmentIds = new Set<EnvironmentId>();
    for (const environmentId of connectedIds) {
      if (
        isEnvironmentReadyForMailboxPrefetch({
          isConnected: true,
          hasMultipleWorkspaces,
          workspaceStatesLoaded: statesByEnvironment.get(environmentId)?.loaded === true,
        })
      ) {
        readyEnvironmentIds.add(environmentId);
      }
    }

    const workspaceHelpers = createWorkspaceProfileQueryHelpers({
      workspaces: syncedWorkspaces.workspaces,
      statesByEnvironment,
      lookupThreadShell: (ref) =>
        ref.environmentId === undefined
          ? null
          : get(
              deps.threadShellAtom({
                environmentId: ref.environmentId,
                threadId: ref.threadId,
              }),
            ),
      resolveEnvContext: (environmentId) => {
        const envSettings = serverConfigs.get(environmentId)?.settings;
        const normalizedEnv = normalizeWorkspaceProfiles(
          syncedWorkspaces.workspaces.length > 0
            ? syncedWorkspaces.workspaces
            : envSettings?.workspaces,
          envSettings?.defaultWorkspaceId ?? syncedWorkspaces.defaultWorkspaceId,
        );
        return {
          workspaces: normalizedEnv.workspaces,
          defaultWorkspaceId: normalizedEnv.defaultWorkspaceId,
          activeWorkspace: syncedWorkspaces.activeWorkspace,
          statesForEnv:
            statesByEnvironment.get(environmentId) ?? EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
        };
      },
    });

    const otherWorkspaceThreadKeys = new Set<string>();
    const sentFromThreadKeys = new Set<string>();
    for (const thread of liveRawThreads) {
      const key = scopedThreadKey(thread.environmentId, thread.id);
      if (workspaceHelpers.isThreadInOtherWorkspaces(thread)) {
        otherWorkspaceThreadKeys.add(key);
      } else if (workspaceHelpers.getRowSentFromLabel(thread) !== null) {
        sentFromThreadKeys.add(key);
      }
    }
    const liveThreads = liveRawThreads.map(workspaceHelpers.projectThreadForActiveWorkspace);

    const rawActiveThreadKey = get(deps.activeThreadKeyAtom);
    let currentThreadKey = rawActiveThreadKey;
    if (rawActiveThreadKey !== null) {
      const isListed = liveRawThreads.some(
        (thread) => scopedThreadKey(thread.environmentId, thread.id) === rawActiveThreadKey,
      );
      if (!isListed) {
        const parsed = parseScopedThreadKey(rawActiveThreadKey);
        if (parsed !== null) {
          const rowRef = resolveListedAncestorThreadRef(parsed, get(deps.quietThreadShellsAtom));
          currentThreadKey = scopedThreadKey(rowRef.environmentId, rowRef.threadId);
        }
      }
    }

    const listScope = get(deps.listScopeAtom);
    const viewProjectRefs = resolveThreadViewProjectRefs(activeView);
    const queuedThreadKeys = get(deps.queuedThreadKeysAtom);

    const targets = selectMobileMailboxPrefetchTargets({
      activeView,
      mailboxQueueDeferrals: effective.mailboxQueueDeferrals,
      threads: liveThreads,
      environmentId: listScope.environmentId,
      projectRefs: viewProjectRefs ?? listScope.fallbackProjectRefs,
      now: new Date().toISOString(),
      otherWorkspaceThreadKeys,
      sentFromThreadKeys,
      queuedThreadKeys,
      inboxReturnAt: deps.inboxReturnAt,
      currentThreadKey,
    });

    return { targets, readyEnvironmentIds };
  }).pipe(
    Atom.withEquality(sameMobileMailboxPrefetchState),
    Atom.withLabel("mobile:mailbox-prefetch:state"),
  );

  return (): (() => void) => {
    let readyIds: ReadonlySet<EnvironmentId> = EMPTY_ENVIRONMENT_IDS;

    const prefetcher = createMailboxThreadPrefetcher({
      isEnvironmentReady: (environmentId) => readyIds.has(environmentId),
      isTargetWarm: deps.isTargetWarm,
      onTargetsChange: (targets) => {
        deps.setPrefetchedThreads(targets.map((target) => target.ref));
      },
      prefetch: deps.prefetchTarget,
    });

    const unsubInboxReturns = deps.subscribeInboxReturns(deps.bumpInboxReturnsVersion);

    const unsubState = deps.registry.subscribe(
      stateAtom,
      (next) => {
        const previousReady = readyIds;
        readyIds = next.readyEnvironmentIds;
        prefetcher.update(next.targets);
        for (const environmentId of next.readyEnvironmentIds) {
          if (!previousReady.has(environmentId)) {
            prefetcher.invalidateEnvironment(environmentId);
          }
        }
      },
      { immediate: true },
    );

    return () => {
      unsubState();
      unsubInboxReturns();
      prefetcher.dispose();
    };
  };
}
