import { useAtomValue } from "@effect/atom-react";
import {
  DEFAULT_THREAD_VIEW_ID,
  IsoDateTime,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type MailboxQueueDeferral,
  type ThreadGroup,
  type ThreadView,
} from "@t3tools/contracts";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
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
import { useSyncExternalStore } from "react";

import {
  persistWorkspacesToConnectedEnvironments,
  syncedWorkspacesStateAtom,
} from "../state/workspaceProfiles";
import {
  getLocalThreadViewsFallbackSnapshot,
  selectActiveThreadView,
  subscribeLocalThreadViewsFallback,
  writeLocalThreadViewsFallback,
} from "../state/threadViews";
import { useClientSettings } from "./useSettings";

export function useThreadViews() {
  const syncedWorkspaces = useAtomValue(syncedWorkspacesStateAtom);
  const activeThreadViewId = useClientSettings((settings) => settings.activeThreadViewId);
  const localFallback = useSyncExternalStore(
    subscribeLocalThreadViewsFallback,
    getLocalThreadViewsFallbackSnapshot,
    getLocalThreadViewsFallbackSnapshot,
  );

  const hasConnectedServer = syncedWorkspaces.hasConnectedServer;
  const activeWorkspace = syncedWorkspaces.activeWorkspace;
  const persistedViews = hasConnectedServer
    ? activeWorkspace.threadViews
    : localFallback.threadViews;
  const mailboxQueueDeferrals = hasConnectedServer
    ? activeWorkspace.mailboxQueueDeferrals
    : localFallback.mailboxQueueDeferrals;

  const views = resolveThreadViews(persistedViews);
  const activeView = resolveActiveThreadView(persistedViews, activeThreadViewId);

  const persistViews = (nextViews: ReadonlyArray<ThreadView>) => {
    const normalized = normalizeThreadViews(nextViews);
    if (hasConnectedServer) {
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
      persistWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
    } else {
      writeLocalThreadViewsFallback({
        ...getLocalThreadViewsFallbackSnapshot(),
        threadViews: normalized,
      });
    }
  };

  const persistDeferrals = (nextDeferrals: ReadonlyArray<MailboxQueueDeferral>) => {
    const normalized = normalizeMailboxQueueDeferrals(nextDeferrals);
    if (hasConnectedServer) {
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
      persistWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
    } else {
      writeLocalThreadViewsFallback({
        ...getLocalThreadViewsFallbackSnapshot(),
        mailboxQueueDeferrals: normalized,
      });
    }
  };

  return {
    views,
    activeView,
    activeViewId: activeView.id,
    isDefaultView: activeView.id === DEFAULT_THREAD_VIEW_ID,
    isMailboxMode: activeView.mode === "mailbox",
    mailboxQueueDeferrals,
    selectView: (viewId: string) => {
      void selectActiveThreadView(viewId);
    },
    saveView: (view: ThreadView) => {
      persistViews(upsertThreadView(persistedViews, view));
    },
    removeView: (viewId: string) => {
      if (viewId === DEFAULT_THREAD_VIEW_ID) return;
      persistViews(deleteThreadView(persistedViews, viewId));
      if (activeView.id === viewId) {
        void selectActiveThreadView(DEFAULT_THREAD_VIEW_ID);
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
