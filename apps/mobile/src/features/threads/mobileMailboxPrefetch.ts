import { mailboxPrefetchOutcomeFromSaveResult } from "@t3tools/client-runtime/state/mailbox-prefetch";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { threadListInboxReturns } from "@t3tools/client-runtime/state/thread-list";
import * as Atom from "effect/reactivity/Atom";

import { appAtomRegistry } from "../../state/atom-registry";
import { mobilePreferencesAtom } from "../../state/preferences";
import { connectedEnvironmentIdsAtom } from "../../state/presentation";
import { environmentServerConfigsAtom } from "../../state/server";
import {
  environmentThreads,
  environmentThreadShells,
  threadEnvironment,
} from "../../state/threads";
import { effectiveMobileThreadViewsAtom } from "../../state/threadViews";
import { queuedThreadKeysAtom } from "../../state/use-thread-outbox";
import {
  mobileWorkspaceStatesByEnvironmentAtom,
  syncedMobileWorkspacesStateAtom,
} from "../../state/workspaceProfiles";
import {
  createMobileMailboxPrefetchInstaller,
  resolveActiveMobileThreadKeyFromPathname,
  type MobileMailboxListScope,
} from "./mobileMailboxAdvance";

const DEFAULT_LIST_SCOPE: MobileMailboxListScope = {
  environmentId: null,
  fallbackProjectRefs: null,
};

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
const activeMobileThreadKeyAtom = Atom.make<string | null>(null).pipe(
  Atom.keepAlive,
  Atom.withLabel("mobile:mailbox-prefetch:active-thread-key"),
);

export function recordActiveMobileThreadPathname(pathname: string): void {
  const nextKey = resolveActiveMobileThreadKeyFromPathname(pathname);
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

/**
 * Installs a single app-level ordered mailbox prefetcher driven directly by live atoms so
 * covered Home lists on compact phones never freeze or duplicate prefetching.
 */
export function installMobileMailboxPrefetch(): () => void {
  const install = createMobileMailboxPrefetchInstaller({
    registry: appAtomRegistry,
    preferencesAtom: mobilePreferencesAtom,
    effectiveThreadViewsAtom: effectiveMobileThreadViewsAtom,
    liveNavigationThreadShellsAtom: environmentThreadShells.liveNavigationThreadShellsAtom,
    quietThreadShellsAtom: environmentThreadShells.quietThreadShellsAtom,
    threadShellAtom: environmentThreadShells.threadShellAtom,
    syncedWorkspacesAtom: syncedMobileWorkspacesStateAtom,
    serverConfigsAtom: environmentServerConfigsAtom,
    workspaceStatesByEnvironmentAtom: mobileWorkspaceStatesByEnvironmentAtom,
    connectedEnvironmentIdsAtom,
    queuedThreadKeysAtom,
    activeThreadKeyAtom: activeMobileThreadKeyAtom,
    listScopeAtom: mobileMailboxListScopeAtom,
    inboxReturnsVersionAtom,
    inboxReturnAt: threadListInboxReturns.returnedAt,
    subscribeInboxReturns: threadListInboxReturns.subscribe,
    bumpInboxReturnsVersion: () => {
      appAtomRegistry.update(inboxReturnsVersionAtom, (version) => version + 1);
    },
    isTargetWarm: (target) =>
      environmentThreads.peekWarmState(appAtomRegistry, target.ref) !== undefined,
    setPrefetchedThreads: (refs) => {
      environmentThreads.setPrefetchedThreads(appAtomRegistry, refs);
    },
    prefetchTarget: async (target) => {
      const result = await runAtomCommand(
        appAtomRegistry,
        threadEnvironment.prefetchLatestPage,
        { environmentId: target.ref.environmentId, input: { threadId: target.ref.threadId } },
        { reportFailure: false },
      );
      if (result._tag !== "Success") {
        return "retry";
      }
      return mailboxPrefetchOutcomeFromSaveResult(result.value);
    },
  });
  return install();
}
