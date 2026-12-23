import {
  DEFAULT_THREAD_VIEW_ID,
  IsoDateTime,
  MailboxQueueDeferrals,
  ThreadViews,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type MailboxQueueDeferral,
  type ThreadGroup,
  type ThreadView,
} from "@t3tools/contracts";
import {
  clearMailboxDeferral,
  clearMailboxViewSnooze,
  deferMailboxThread,
  editThreadGroupInView,
  reorderPinnedThreadsInView,
  resolveActiveThreadView,
  resolveThreadViews,
  setThreadGroupsInView,
  setThreadPinnedInView,
  setThreadsHiddenInView,
  setThreadsPinnedInView,
  snoozeThreadInMailboxView,
  type DeferMailboxThreadOptions,
  type MailQueueThread,
  type ThreadViewGroupChange,
} from "@t3tools/client-runtime/state/thread-list";
import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { updateWorkspaceProfileInSettings } from "@t3tools/client-runtime/state/workspace-profiles";
import { Atom } from "effect/reactivity";
import * as Schema from "effect/Schema";

import { appAtomRegistry } from "../rpc/atomRegistry";
import {
  getClientSettings,
  subscribeClientSettings,
  updateClientSettings,
} from "../hooks/useSettings";
import {
  persistWorkspacesToConnectedEnvironments,
  syncedWorkspacesStateAtom,
} from "./workspaceProfiles";

const LOCAL_THREAD_VIEWS_STORAGE_KEY = "t3code:thread-views-local:v1";

const LocalThreadViewsFallbackSchema = Schema.Struct({
  threadViews: ThreadViews,
  mailboxQueueDeferrals: MailboxQueueDeferrals,
});

interface LocalThreadViewsFallback {
  readonly threadViews: ReadonlyArray<ThreadView>;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
}

const EMPTY_LOCAL_FALLBACK: LocalThreadViewsFallback = {
  threadViews: [],
  mailboxQueueDeferrals: [],
};

const decodeLocalFallback = Schema.decodeUnknownOption(LocalThreadViewsFallbackSchema);
const fallbackListeners = new Set<() => void>();

function readLocalFallbackFromStorage(): LocalThreadViewsFallback {
  if (typeof window === "undefined") return EMPTY_LOCAL_FALLBACK;
  try {
    const raw = window.localStorage.getItem(LOCAL_THREAD_VIEWS_STORAGE_KEY);
    if (!raw) return EMPTY_LOCAL_FALLBACK;
    const decoded = decodeLocalFallback(JSON.parse(raw));
    if (decoded._tag === "None") return EMPTY_LOCAL_FALLBACK;
    return {
      threadViews: normalizeThreadViews(decoded.value.threadViews),
      mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(decoded.value.mailboxQueueDeferrals),
    };
  } catch {
    return EMPTY_LOCAL_FALLBACK;
  }
}

let localFallbackSnapshot: LocalThreadViewsFallback = readLocalFallbackFromStorage();

function emitFallbackChange(): void {
  for (const listener of Array.from(fallbackListeners)) listener();
}

export function subscribeLocalThreadViewsFallback(listener: () => void): () => void {
  fallbackListeners.add(listener);
  return () => {
    fallbackListeners.delete(listener);
  };
}

export function getLocalThreadViewsFallbackSnapshot(): LocalThreadViewsFallback {
  return localFallbackSnapshot;
}

export function writeLocalThreadViewsFallback(next: LocalThreadViewsFallback): void {
  const normalized: LocalThreadViewsFallback = {
    threadViews: normalizeThreadViews(next.threadViews),
    mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(next.mailboxQueueDeferrals),
  };
  localFallbackSnapshot = normalized;
  if (typeof window !== "undefined") {
    try {
      window.localStorage.setItem(LOCAL_THREAD_VIEWS_STORAGE_KEY, JSON.stringify(normalized));
    } catch {
      // Ignore quota / storage errors.
    }
  }
  emitFallbackChange();
}

export function readPersistedThreadViews(): ReadonlyArray<ThreadView> {
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  if (synced.hasConnectedServer) {
    return synced.activeWorkspace.threadViews;
  }
  return localFallbackSnapshot.threadViews;
}

export function readResolvedThreadViews(): ReadonlyArray<ThreadView> {
  return resolveThreadViews(readPersistedThreadViews());
}

export function readActiveThreadView(): ThreadView {
  return resolveActiveThreadView(
    readPersistedThreadViews(),
    getClientSettings().activeThreadViewId,
  );
}

export function isActiveThreadViewMailboxMode(): boolean {
  return readActiveThreadView().mode === "mailbox";
}

export function readMailboxQueueDeferrals(): ReadonlyArray<MailboxQueueDeferral> {
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  if (synced.hasConnectedServer) {
    return synced.activeWorkspace.mailboxQueueDeferrals;
  }
  return localFallbackSnapshot.mailboxQueueDeferrals;
}

const activeThreadViewIdAtom = Atom.make((get) => {
  get.addFinalizer(
    subscribeClientSettings(() => get.setSelf(getClientSettings().activeThreadViewId)),
  );
  return getClientSettings().activeThreadViewId;
}).pipe(Atom.withLabel("web-active-thread-view-id"));

const localThreadViewsFallbackAtom = Atom.make((get) => {
  get.addFinalizer(
    subscribeLocalThreadViewsFallback(() =>
      get.setSelf(getLocalThreadViewsFallbackSnapshot().threadViews),
    ),
  );
  return getLocalThreadViewsFallbackSnapshot().threadViews;
}).pipe(Atom.withLabel("web-local-thread-views-fallback"));

/** Reactive atom tracking whether the active view is currently in mailbox mode. */
export const activeThreadViewIsMailboxAtom = Atom.make((get) => {
  const synced = get(syncedWorkspacesStateAtom);
  const persistedViews = synced.hasConnectedServer
    ? synced.activeWorkspace.threadViews
    : get(localThreadViewsFallbackAtom);
  const activeView = resolveActiveThreadView(persistedViews, get(activeThreadViewIdAtom));
  return activeView.mode === "mailbox";
}).pipe(Atom.withLabel("web-active-thread-view-is-mailbox"));

export function selectActiveThreadView(viewId: string): Promise<void> {
  return updateClientSettings({ activeThreadViewId: viewId || DEFAULT_THREAD_VIEW_ID });
}

function persistThreadViewsImperative(next: ReadonlyArray<ThreadView>): void {
  const normalized = normalizeThreadViews(next);
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  if (synced.hasConnectedServer) {
    const nowIso = IsoDateTime.make(new Date().toISOString());
    const updated = updateWorkspaceProfileInSettings(
      {
        workspaces: synced.workspaces,
        defaultWorkspaceId: synced.defaultWorkspaceId,
        workspacesUpdatedAt: synced.workspacesUpdatedAt,
        threadViews: synced.activeWorkspace.threadViews,
        mailboxQueueDeferrals: synced.activeWorkspace.mailboxQueueDeferrals,
      },
      synced.activeWorkspace.id,
      { threadViews: normalized, updatedAt: nowIso },
    );
    persistWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
    return;
  }
  writeLocalThreadViewsFallback({
    ...getLocalThreadViewsFallbackSnapshot(),
    threadViews: normalized,
  });
}

export function setThreadsHiddenInViewImperative(
  viewId: string,
  threadKeys: ReadonlyArray<string>,
  hidden: boolean,
): void {
  const current = readPersistedThreadViews();
  const next = setThreadsHiddenInView(current, viewId, threadKeys, hidden);
  if (next === current) return;
  persistThreadViewsImperative(next);
}

export function setThreadPinnedInViewImperative(
  viewId: string,
  threadKey: string,
  pinned: boolean,
): void {
  const current = readPersistedThreadViews();
  const next = setThreadPinnedInView(current, viewId, threadKey, pinned);
  if (next === current) return;
  persistThreadViewsImperative(next);
}

export function setThreadsPinnedInViewImperative(
  viewId: string,
  threadKeys: ReadonlyArray<string>,
  pinned: boolean,
): void {
  const current = readPersistedThreadViews();
  const next = setThreadsPinnedInView(current, viewId, threadKeys, pinned);
  if (next === current) return;
  persistThreadViewsImperative(next);
}

export function reorderPinnedThreadsInViewImperative(
  viewId: string,
  orderedPinnedKeys: ReadonlyArray<string>,
): void {
  const current = readPersistedThreadViews();
  const next = reorderPinnedThreadsInView(current, viewId, orderedPinnedKeys);
  if (next === current) return;
  persistThreadViewsImperative(next);
}

export function setThreadGroupsInViewImperative(
  viewId: string,
  changes: ReadonlyArray<ThreadViewGroupChange>,
): void {
  const current = readPersistedThreadViews();
  const next = setThreadGroupsInView(current, viewId, changes);
  if (next === current) return;
  persistThreadViewsImperative(next);
}

export function editThreadGroupInViewImperative(
  viewId: string,
  groupId: string,
  nextGroup: ThreadGroup | null,
  loadedThreads: ReadonlyArray<Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">>,
): void {
  const current = readPersistedThreadViews();
  const next = editThreadGroupInView(current, viewId, groupId, nextGroup, loadedThreads);
  if (next === current) return;
  persistThreadViewsImperative(next);
}

function persistMailboxDeferralsImperative(next: ReadonlyArray<MailboxQueueDeferral>): void {
  const normalized = normalizeMailboxQueueDeferrals(next);
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  if (synced.hasConnectedServer) {
    const nowIso = IsoDateTime.make(new Date().toISOString());
    const updated = updateWorkspaceProfileInSettings(
      {
        workspaces: synced.workspaces,
        defaultWorkspaceId: synced.defaultWorkspaceId,
        workspacesUpdatedAt: synced.workspacesUpdatedAt,
        threadViews: synced.activeWorkspace.threadViews,
        mailboxQueueDeferrals: synced.activeWorkspace.mailboxQueueDeferrals,
      },
      synced.activeWorkspace.id,
      { mailboxQueueDeferrals: normalized, updatedAt: nowIso },
    );
    persistWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
    return;
  }
  writeLocalThreadViewsFallback({
    ...getLocalThreadViewsFallbackSnapshot(),
    mailboxQueueDeferrals: normalized,
  });
}

export function clearMailboxViewSnoozeImperative(threadKey: string, viewId?: string): void {
  const current = readPersistedThreadViews();
  const next = clearMailboxViewSnooze(current, threadKey, viewId);
  if (next === current) return;
  persistThreadViewsImperative(next);
}

export function snoozeThreadInMailboxViewImperative(
  viewId: string,
  thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
  snoozedAt = new Date().toISOString(),
  durationMs?: number,
): void {
  const current = readPersistedThreadViews();
  const next = snoozeThreadInMailboxView(current, viewId, thread, snoozedAt, durationMs);
  if (next === current) return;
  persistThreadViewsImperative(next);
}

export function clearMailboxDeferralImperative(threadKey: string): void {
  const current = readMailboxQueueDeferrals();
  const next = clearMailboxDeferral(current, threadKey);
  if (next !== current) {
    persistMailboxDeferralsImperative(next);
  }
  clearMailboxViewSnoozeImperative(threadKey);
}

export function deferMailboxThreadImperative(
  thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
  deferredAt = new Date().toISOString(),
  options?: DeferMailboxThreadOptions,
): void {
  const next = deferMailboxThread(readMailboxQueueDeferrals(), thread, deferredAt, options);
  persistMailboxDeferralsImperative(next);
  clearMailboxViewSnoozeImperative(
    scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
  );
}

export function __resetLocalThreadViewsFallbackForTests(): void {
  localFallbackSnapshot = EMPTY_LOCAL_FALLBACK;
  fallbackListeners.clear();
  if (typeof window !== "undefined") {
    try {
      window.localStorage.removeItem(LOCAL_THREAD_VIEWS_STORAGE_KEY);
    } catch {
      // Ignore storage errors in tests.
    }
  }
}
