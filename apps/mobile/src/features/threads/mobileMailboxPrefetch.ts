import { parseScopedThreadKey } from "@t3tools/client-runtime/environment";
import {
  createMailboxThreadPrefetcher,
  mailboxPrefetchOutcomeFromSaveResult,
  mailboxPrefetchTargetsEqual,
  type MailboxPrefetchTarget,
} from "@t3tools/client-runtime/state/mailbox-prefetch";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { resolveActiveThreadView } from "@t3tools/client-runtime/state/thread-list";
import { resolveListedAncestorThreadRef } from "@t3tools/client-runtime/state/threads";
import type { EnvironmentId, ProjectId } from "@t3tools/contracts";
import { AsyncResult, Atom } from "effect/reactivity";

import { scopedThreadKey } from "../../lib/scopedEntities";
import { appAtomRegistry } from "../../state/atom-registry";
import { mobilePreferencesAtom } from "../../state/preferences";
import { connectedEnvironmentIdsAtom } from "../../state/presentation";
import { environmentServerConfigsAtom } from "../../state/server";
import { environmentThreadShells, threadEnvironment } from "../../state/threads";
import { effectiveMobileThreadViewsAtom } from "../../state/threadViews";
import { queuedThreadKeysAtom } from "../../state/use-thread-outbox";
import {
  createMobileWorkspaceQueryHelpers,
  mobileWorkspaceStatesByEnvironmentAtom,
  syncedMobileWorkspacesStateAtom,
} from "../../state/workspaceProfiles";
import { parseActiveThreadPath } from "../keyboard/hardwareKeyboardCommands";
import {
  resolveThreadViewProjectRefs,
  selectMobileMailboxPrefetchTargets,
} from "./mobileMailboxAdvance";
import { threadListInboxReturns } from "./threadList";

export interface MobileMailboxListScope {
  readonly environmentId: EnvironmentId | null;
  readonly fallbackProjectRefs: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly projectId: ProjectId;
  }> | null;
}

const DEFAULT_LIST_SCOPE: MobileMailboxListScope = {
  environmentId: null,
  fallbackProjectRefs: null,
};

const EMPTY_PREFETCH_TARGETS: ReadonlyArray<MailboxPrefetchTarget> = [];

function sameProjectRefs(
  left: MobileMailboxListScope["fallbackProjectRefs"],
  right: MobileMailboxListScope["fallbackProjectRefs"],
): boolean {
  if (left === right) return true;
  if (left === null || right === null || left.length !== right.length) return false;
  for (let index = 0; index < left.length; index += 1) {
    const a = left[index]!;
    const b = right[index]!;
    if (a.environmentId !== b.environmentId || a.projectId !== b.projectId) return false;
  }
  return true;
}

function sameListScope(left: MobileMailboxListScope, right: MobileMailboxListScope): boolean {
  return (
    left.environmentId === right.environmentId &&
    sameProjectRefs(left.fallbackProjectRefs, right.fallbackProjectRefs)
  );
}

/**
 * Active open thread key across all mobile layouts (compact phone stack and split-view tablet),
 * updated from root navigation state so covered Home lists never freeze the active thread key.
 */
export const activeMobileThreadKeyAtom = Atom.make<string | null>(null).pipe(
  Atom.keepAlive,
  Atom.withLabel("mobile:mailbox-prefetch:active-thread-key"),
);

export function recordActiveMobileThreadPathname(pathname: string): void {
  const activeThread = parseActiveThreadPath(pathname);
  const nextKey =
    activeThread === null
      ? null
      : scopedThreadKey(activeThread.environmentId, activeThread.threadId);
  if (appAtomRegistry.get(activeMobileThreadKeyAtom) !== nextKey) {
    appAtomRegistry.set(activeMobileThreadKeyAtom, nextKey);
  }
}

const mobileMailboxListScopeAtom = Atom.make<MobileMailboxListScope>(DEFAULT_LIST_SCOPE).pipe(
  Atom.keepAlive,
  Atom.withLabel("mobile:mailbox-prefetch:list-scope"),
);

const registeredListScopes: Array<{ readonly token: object; scope: MobileMailboxListScope }> = [];

function publishActiveListScope(): void {
  const next = registeredListScopes.at(-1)?.scope ?? DEFAULT_LIST_SCOPE;
  const current = appAtomRegistry.get(mobileMailboxListScopeAtom);
  if (!sameListScope(current, next)) {
    appAtomRegistry.set(mobileMailboxListScopeAtom, next);
  }
}

export function createMobileMailboxListScopeRegistration(): {
  readonly update: (scope: MobileMailboxListScope) => void;
  readonly dispose: () => void;
} {
  const entry: { readonly token: object; scope: MobileMailboxListScope } = {
    token: {},
    scope: DEFAULT_LIST_SCOPE,
  };
  registeredListScopes.push(entry);
  publishActiveListScope();
  return {
    update: (scope) => {
      if (sameListScope(entry.scope, scope)) return;
      entry.scope = scope;
      publishActiveListScope();
    },
    dispose: () => {
      const index = registeredListScopes.findIndex((candidate) => candidate.token === entry.token);
      if (index !== -1) {
        registeredListScopes.splice(index, 1);
        publishActiveListScope();
      }
    },
  };
}

const inboxReturnsVersionAtom = Atom.make(0).pipe(
  Atom.keepAlive,
  Atom.withLabel("mobile:mailbox-prefetch:inbox-returns-version"),
);

const mobileMailboxPrefetchTargetsAtom = Atom.make((get): ReadonlyArray<MailboxPrefetchTarget> => {
  const preferencesResult = get(mobilePreferencesAtom);
  const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
  const effective = get(effectiveMobileThreadViewsAtom);
  const activeView = resolveActiveThreadView(effective.threadViews, preferences.activeThreadViewId);
  if (activeView.mode !== "mailbox") {
    return EMPTY_PREFETCH_TARGETS;
  }

  get(inboxReturnsVersionAtom);
  const liveRawThreads = get(environmentThreadShells.liveNavigationThreadShellsAtom);
  if (liveRawThreads.length === 0) {
    return EMPTY_PREFETCH_TARGETS;
  }

  const syncedWorkspaces = get(syncedMobileWorkspacesStateAtom);
  const serverConfigs = get(environmentServerConfigsAtom);
  const statesByEnvironment = get(mobileWorkspaceStatesByEnvironmentAtom);
  const workspaceHelpers = createMobileWorkspaceQueryHelpers({
    workspaces: syncedWorkspaces.workspaces,
    defaultWorkspaceId: syncedWorkspaces.defaultWorkspaceId,
    activeWorkspace: syncedWorkspaces.activeWorkspace,
    serverConfigs,
    statesByEnvironment,
    lookupThreadShell: (ref) =>
      ref.environmentId === undefined
        ? null
        : appAtomRegistry.get(
            environmentThreadShells.threadShellAtom({
              environmentId: ref.environmentId,
              threadId: ref.threadId,
            }),
          ),
  });

  const liveThreads = liveRawThreads.map(workspaceHelpers.projectThreadForActiveWorkspace);
  const otherWorkspaceThreadKeys = new Set<string>();
  const sentFromThreadKeys = new Set<string>();
  for (const thread of liveThreads) {
    const key = scopedThreadKey(thread.environmentId, thread.id);
    if (workspaceHelpers.isThreadInOtherWorkspaces(thread)) {
      otherWorkspaceThreadKeys.add(key);
    } else if (workspaceHelpers.getRowSentFromLabel(thread) !== null) {
      sentFromThreadKeys.add(key);
    }
  }

  const rawActiveThreadKey = get(activeMobileThreadKeyAtom);
  let currentThreadKey = rawActiveThreadKey;
  if (rawActiveThreadKey !== null) {
    const isListed = liveRawThreads.some(
      (thread) => scopedThreadKey(thread.environmentId, thread.id) === rawActiveThreadKey,
    );
    if (!isListed) {
      const parsed = parseScopedThreadKey(rawActiveThreadKey);
      if (parsed !== null) {
        const rowRef = resolveListedAncestorThreadRef(
          parsed,
          get(environmentThreadShells.quietThreadShellsAtom),
        );
        currentThreadKey = scopedThreadKey(rowRef.environmentId, rowRef.threadId);
      }
    }
  }

  const listScope = get(mobileMailboxListScopeAtom);
  const viewProjectRefs = resolveThreadViewProjectRefs(activeView);
  const queuedThreadKeys = get(queuedThreadKeysAtom);

  return selectMobileMailboxPrefetchTargets({
    activeView,
    mailboxQueueDeferrals: effective.mailboxQueueDeferrals,
    threads: liveThreads,
    environmentId: listScope.environmentId,
    projectRefs: viewProjectRefs ?? listScope.fallbackProjectRefs,
    now: new Date().toISOString(),
    otherWorkspaceThreadKeys,
    sentFromThreadKeys,
    queuedThreadKeys,
    inboxReturnAt: threadListInboxReturns.returnedAt,
    currentThreadKey,
  });
}).pipe(
  Atom.withEquality(mailboxPrefetchTargetsEqual),
  Atom.withLabel("mobile:mailbox-prefetch:targets"),
);

/**
 * Installs a single app-level ordered mailbox prefetcher driven directly by live atoms so
 * covered Home lists on compact phones never freeze or duplicate prefetching.
 */
export function installMobileMailboxPrefetch(): () => void {
  let connectedIds = new Set<EnvironmentId>(appAtomRegistry.get(connectedEnvironmentIdsAtom));

  const prefetcher = createMailboxThreadPrefetcher({
    isEnvironmentReady: (environmentId) => connectedIds.has(environmentId),
    prefetch: async (target) => {
      const result = await runAtomCommand(
        appAtomRegistry,
        threadEnvironment.saveLatestPage,
        { environmentId: target.ref.environmentId, input: { threadId: target.ref.threadId } },
        { reportFailure: false },
      );
      if (result._tag !== "Success") {
        return "retry";
      }
      return mailboxPrefetchOutcomeFromSaveResult(result.value);
    },
  });

  const unsubConnected = appAtomRegistry.subscribe(
    connectedEnvironmentIdsAtom,
    (nextIds) => {
      const nextSet = new Set(nextIds);
      const newlyConnected: EnvironmentId[] = [];
      for (const environmentId of nextSet) {
        if (!connectedIds.has(environmentId)) {
          newlyConnected.push(environmentId);
        }
      }
      connectedIds = nextSet;
      for (const environmentId of newlyConnected) {
        prefetcher.invalidateEnvironment(environmentId);
      }
    },
    { immediate: true },
  );

  const unsubInboxReturns = threadListInboxReturns.subscribe(() => {
    appAtomRegistry.update(inboxReturnsVersionAtom, (version) => version + 1);
  });

  const unsubTargets = appAtomRegistry.subscribe(
    mobileMailboxPrefetchTargetsAtom,
    (targets) => {
      prefetcher.update(targets);
    },
    { immediate: true },
  );

  return () => {
    unsubTargets();
    unsubInboxReturns();
    unsubConnected();
    prefetcher.dispose();
  };
}
