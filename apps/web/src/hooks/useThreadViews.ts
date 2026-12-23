import { useAtomValue } from "@effect/atom-react";
import { DEFAULT_THREAD_VIEW_ID, type ThreadGroup, type ThreadView } from "@t3tools/contracts";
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

import {
  convergedThreadViewsStateAtom,
  persistThreadViewsPatch,
  selectActiveThreadView,
} from "../state/threadViews";
import { useClientSettings } from "./useSettings";

export function useThreadViews() {
  const { threadViews: persistedViews, mailboxQueueDeferrals } = useAtomValue(
    convergedThreadViewsStateAtom,
  );
  const activeThreadViewId = useClientSettings((settings) => settings.activeThreadViewId);

  const views = resolveThreadViews(persistedViews);
  const activeView = resolveActiveThreadView(persistedViews, activeThreadViewId);

  const persistViews = (nextViews: ReadonlyArray<ThreadView>) => {
    persistThreadViewsPatch({ threadViews: nextViews });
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
      deferredAt?: string,
      options?: DeferMailboxThreadOptions,
    ) => {
      const nextDeferrals = deferMailboxThread(
        mailboxQueueDeferrals,
        thread,
        deferredAt ?? new Date().toISOString(),
        options,
      );
      const threadKey = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
      const nextViews = clearMailboxViewSnooze(persistedViews, threadKey);
      persistThreadViewsPatch({
        mailboxQueueDeferrals: nextDeferrals,
        ...(nextViews !== persistedViews ? { threadViews: nextViews } : {}),
      });
    },
    snoozeThreadInMailbox: (
      viewId: string,
      thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
      snoozedAt?: string,
      durationMs?: number,
    ) => {
      const next = snoozeThreadInMailboxView(
        persistedViews,
        viewId,
        thread,
        snoozedAt ?? new Date().toISOString(),
        durationMs,
      );
      if (next !== persistedViews) {
        persistViews(next);
      }
    },
    clearThreadDeferral: (threadKey: string) => {
      const nextDeferrals = clearMailboxDeferral(mailboxQueueDeferrals, threadKey);
      const nextViews = clearMailboxViewSnooze(persistedViews, threadKey);
      if (nextDeferrals === mailboxQueueDeferrals && nextViews === persistedViews) return;
      persistThreadViewsPatch({
        ...(nextDeferrals !== mailboxQueueDeferrals
          ? { mailboxQueueDeferrals: nextDeferrals }
          : {}),
        ...(nextViews !== persistedViews ? { threadViews: nextViews } : {}),
      });
    },
  };
}
