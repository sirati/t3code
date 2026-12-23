import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  clearMailboxDeferral,
  clearMailboxViewSnooze,
  deferMailboxThread,
  deleteThreadView,
  editThreadGroupInView,
  reorderPinnedThreadsInView,
  resolveActiveThreadView,
  resolveThreadViews,
  setThreadGroupsInView,
  setThreadHiddenInView,
  setThreadPinnedInView,
  setThreadsHiddenInView,
  setThreadsPinnedInView,
  snoozeThreadInMailboxView,
  upsertThreadView,
  type DeferMailboxThreadOptions,
  type MailQueueThread,
  type ThreadViewGroupChange,
} from "@t3tools/client-runtime/state/thread-list";
import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import { updateWorkspaceProfileInSettings } from "@t3tools/client-runtime/state/workspace-profiles";
import {
  DEFAULT_THREAD_VIEW_ID,
  IsoDateTime,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type MailboxQueueDeferral,
  type ScopedThreadRef,
  type ThreadGroup,
  type ThreadView,
} from "@t3tools/contracts";
import { AsyncResult, Atom } from "effect/reactivity";

import { appAtomRegistry } from "./atom-registry";
import { mobilePreferencesAtom, saveMobilePreferences } from "./preferences";
import { useAtomCommand } from "./use-atom-command";
import {
  persistMobileWorkspacesToConnectedEnvironments,
  syncedMobileWorkspacesStateAtom,
} from "./workspaceProfiles";

export const threadViewSwitcherOpenAtom = Atom.make(false).pipe(
  Atom.keepAlive,
  Atom.withLabel("mobile:thread-view-switcher:open"),
);

export function openThreadViewSwitcher(): void {
  appAtomRegistry.set(threadViewSwitcherOpenAtom, true);
}

export function closeThreadViewSwitcher(): void {
  appAtomRegistry.set(threadViewSwitcherOpenAtom, false);
}

type MobileMailboxAdvancePlanner = (threadRef: ScopedThreadRef) => () => boolean;
let registeredMobileMailboxPlanner: MobileMailboxAdvancePlanner | null = null;

export function registerMobileMailboxAdvance(planner: MobileMailboxAdvancePlanner): () => void {
  registeredMobileMailboxPlanner = planner;
  return () => {
    if (registeredMobileMailboxPlanner === planner) registeredMobileMailboxPlanner = null;
  };
}

export function planMobileMailboxAdvance(threadRef: ScopedThreadRef): (() => boolean) | null {
  return registeredMobileMailboxPlanner?.(threadRef) ?? null;
}

function readPersistedMobileThreadViewsState() {
  const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
  const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
  const synced = appAtomRegistry.get(syncedMobileWorkspacesStateAtom);
  const persistedViews = synced.activeWorkspace.threadViews;
  return { preferences, synced, persistedViews };
}

export function readActiveMobileThreadView(): ThreadView {
  const { preferences, persistedViews } = readPersistedMobileThreadViewsState();
  return resolveActiveThreadView(persistedViews, preferences.activeThreadViewId);
}

function persistMobileThreadViewsImperative(nextViews: ReadonlyArray<ThreadView>): void {
  const normalized = normalizeThreadViews(nextViews);
  const { synced } = readPersistedMobileThreadViewsState();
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
  persistMobileWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
}

export function setMobileThreadGroupsImperative(
  viewId: string,
  changes: ReadonlyArray<ThreadViewGroupChange>,
): void {
  const { persistedViews } = readPersistedMobileThreadViewsState();
  const next = setThreadGroupsInView(persistedViews, viewId, changes);
  if (next !== persistedViews) {
    persistMobileThreadViewsImperative(next);
  }
}

export function editMobileThreadGroupImperative(
  viewId: string,
  groupId: string,
  nextGroup: ThreadGroup | null,
  loadedThreads: ReadonlyArray<Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">>,
): void {
  const { persistedViews } = readPersistedMobileThreadViewsState();
  const next = editThreadGroupInView(persistedViews, viewId, groupId, nextGroup, loadedThreads);
  if (next !== persistedViews) {
    persistMobileThreadViewsImperative(next);
  }
}

export function useMobileThreadViews() {
  const preferencesResult = useAtomValue(mobilePreferencesAtom);
  const syncedWorkspaces = useAtomValue(syncedMobileWorkspacesStateAtom);
  const savePreferences = useAtomCommand(saveMobilePreferences);

  const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
  const activeWorkspace = syncedWorkspaces.activeWorkspace;
  const persistedViews = activeWorkspace.threadViews;
  const mailboxQueueDeferrals = activeWorkspace.mailboxQueueDeferrals;

  const views = resolveThreadViews(persistedViews);
  const activeView = resolveActiveThreadView(persistedViews, preferences.activeThreadViewId);

  const persistViews = (nextViews: ReadonlyArray<ThreadView>) => {
    const normalized = normalizeThreadViews(nextViews);
    const nowIso = IsoDateTime.make(new Date().toISOString());
    const updated = updateWorkspaceProfileInSettings(
      {
        workspaces: syncedWorkspaces.workspaces,
        defaultWorkspaceId: syncedWorkspaces.defaultWorkspaceId,
        workspacesUpdatedAt: syncedWorkspaces.workspacesUpdatedAt,
        threadViews: activeWorkspace.threadViews,
        mailboxQueueDeferrals: activeWorkspace.mailboxQueueDeferrals,
      },
      activeWorkspace.id,
      { threadViews: normalized, updatedAt: nowIso },
    );
    persistMobileWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
  };

  const persistDeferrals = (nextDeferrals: ReadonlyArray<MailboxQueueDeferral>) => {
    const normalized = normalizeMailboxQueueDeferrals(nextDeferrals);
    const nowIso = IsoDateTime.make(new Date().toISOString());
    const updated = updateWorkspaceProfileInSettings(
      {
        workspaces: syncedWorkspaces.workspaces,
        defaultWorkspaceId: syncedWorkspaces.defaultWorkspaceId,
        workspacesUpdatedAt: syncedWorkspaces.workspacesUpdatedAt,
        threadViews: activeWorkspace.threadViews,
        mailboxQueueDeferrals: activeWorkspace.mailboxQueueDeferrals,
      },
      activeWorkspace.id,
      { mailboxQueueDeferrals: normalized, updatedAt: nowIso },
    );
    persistMobileWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
  };

  return {
    views,
    activeView,
    activeViewId: activeView.id,
    isDefaultView: activeView.id === DEFAULT_THREAD_VIEW_ID,
    isMailboxMode: activeView.mode === "mailbox",
    mailboxQueueDeferrals,
    selectView: (viewId: string) => {
      void savePreferences({
        activeThreadViewId: viewId || DEFAULT_THREAD_VIEW_ID,
        threadListNotSettledShelfExpanded: false,
        threadListHiddenShelfExpanded: false,
      });
    },
    saveView: (view: ThreadView) => {
      persistViews(upsertThreadView(persistedViews, view));
    },
    removeView: (viewId: string) => {
      if (viewId === DEFAULT_THREAD_VIEW_ID) return;
      persistViews(deleteThreadView(persistedViews, viewId));
      if (activeView.id === viewId) {
        void savePreferences({ activeThreadViewId: DEFAULT_THREAD_VIEW_ID });
      }
    },
    setThreadHidden: (viewId: string, threadKey: string, hidden: boolean) => {
      const next = setThreadHiddenInView(persistedViews, viewId, threadKey, hidden);
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    setThreadsHidden: (viewId: string, threadKeys: ReadonlyArray<string>, hidden: boolean) => {
      const next = setThreadsHiddenInView(persistedViews, viewId, threadKeys, hidden);
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    setThreadPinned: (viewId: string, threadKey: string, pinned: boolean) => {
      const next = setThreadPinnedInView(persistedViews, viewId, threadKey, pinned);
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    setThreadsPinned: (viewId: string, threadKeys: ReadonlyArray<string>, pinned: boolean) => {
      const next = setThreadsPinnedInView(persistedViews, viewId, threadKeys, pinned);
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    reorderViewPinnedThreads: (viewId: string, orderedPinnedKeys: ReadonlyArray<string>) => {
      const next = reorderPinnedThreadsInView(persistedViews, viewId, orderedPinnedKeys);
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    setThreadGroups: (viewId: string, changes: ReadonlyArray<ThreadViewGroupChange>) => {
      const next = setThreadGroupsInView(persistedViews, viewId, changes);
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    editThreadGroup: (
      viewId: string,
      groupId: string,
      nextGroup: ThreadGroup | null,
      loadedThreads: ReadonlyArray<Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">>,
    ) => {
      const next = editThreadGroupInView(persistedViews, viewId, groupId, nextGroup, loadedThreads);
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    deferThreadInMailbox: (
      thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
      deferredAt = new Date().toISOString(),
      options?: DeferMailboxThreadOptions,
    ) => {
      persistDeferrals(deferMailboxThread(mailboxQueueDeferrals, thread, deferredAt, options));
      const threadKey = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
      const nextViews = clearMailboxViewSnooze(persistedViews, threadKey);
      if (nextViews !== persistedViews) {
        persistViews(nextViews);
      }
    },
    snoozeThreadInMailbox: (
      viewId: string,
      thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
      snoozedAt = new Date().toISOString(),
      durationMs?: number,
    ) => {
      const next = snoozeThreadInMailboxView(persistedViews, viewId, thread, snoozedAt, durationMs);
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    clearThreadDeferral: (threadKey: string) => {
      const next = clearMailboxDeferral(mailboxQueueDeferrals, threadKey);
      if (next !== mailboxQueueDeferrals) {
        persistDeferrals(next);
      }
      const nextViews = clearMailboxViewSnooze(persistedViews, threadKey);
      if (nextViews !== persistedViews) {
        persistViews(nextViews);
      }
    },
  };
}
