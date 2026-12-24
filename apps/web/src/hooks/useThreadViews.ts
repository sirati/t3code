import { useAtomValue } from "@effect/atom-react";
import {
  DEFAULT_THREAD_VIEW_ID,
  type EnvironmentId,
  type ThreadGroup,
  type ThreadView,
} from "@t3tools/contracts";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { subjectEnvironmentIdsFromThreadKeys } from "@t3tools/client-runtime/state/optimistic-synced-settings";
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
  effectiveThreadViewsStateAtom,
  persistThreadViewsPatch,
  selectActiveThreadView,
} from "../state/threadViews";
import { useClientSettings } from "./useSettings";

export function useThreadViews() {
  const { threadViews: persistedViews, mailboxQueueDeferrals } = useAtomValue(
    effectiveThreadViewsStateAtom,
  );
  const activeThreadViewId = useClientSettings((settings) => settings.activeThreadViewId);

  const views = resolveThreadViews(persistedViews);
  const activeView = resolveActiveThreadView(persistedViews, activeThreadViewId);

  const persistViews = (
    nextViews: ReadonlyArray<ThreadView>,
    subjectEnvironmentIds?: ReadonlyArray<EnvironmentId>,
  ) =>
    persistThreadViewsPatch(
      { threadViews: nextViews },
      subjectEnvironmentIds && subjectEnvironmentIds.length > 0
        ? { subjectEnvironmentIds }
        : undefined,
    );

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
      return persistViews(upsertThreadView(persistedViews, view));
    },
    removeView: (viewId: string) => {
      if (viewId === DEFAULT_THREAD_VIEW_ID) return false;
      const applied = persistViews(deleteThreadView(persistedViews, viewId));
      if (activeView.id === viewId) {
        void selectActiveThreadView(DEFAULT_THREAD_VIEW_ID);
      }
      return applied;
    },
    setThreadHidden: (viewId: string, threadKey: string, hidden: boolean) => {
      const next = setThreadHiddenInView(persistedViews, viewId, threadKey, hidden);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys([threadKey]));
    },
    setThreadsHidden: (viewId: string, threadKeys: ReadonlyArray<string>, hidden: boolean) => {
      const next = setThreadsHiddenInView(persistedViews, viewId, threadKeys, hidden);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys(threadKeys));
    },
    setThreadPinned: (viewId: string, threadKey: string, pinned: boolean) => {
      const next = setThreadPinnedInView(persistedViews, viewId, threadKey, pinned);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys([threadKey]));
    },
    setThreadsPinned: (viewId: string, threadKeys: ReadonlyArray<string>, pinned: boolean) => {
      const next = setThreadsPinnedInView(persistedViews, viewId, threadKeys, pinned);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys(threadKeys));
    },
    reorderViewPinnedThreads: (viewId: string, orderedPinnedKeys: ReadonlyArray<string>) => {
      const next = reorderPinnedThreadsInView(persistedViews, viewId, orderedPinnedKeys);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys(orderedPinnedKeys));
    },
    setThreadGroups: (viewId: string, changes: ReadonlyArray<ThreadViewGroupChange>) => {
      const next = setThreadGroupsInView(persistedViews, viewId, changes);
      if (next === persistedViews) return false;
      return persistViews(
        next,
        subjectEnvironmentIdsFromThreadKeys(changes.map((change) => change.threadKey)),
      );
    },
    editThreadGroup: (
      viewId: string,
      groupId: string,
      nextGroup: ThreadGroup | null,
      loadedThreads: ReadonlyArray<Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">>,
    ) => {
      const next = editThreadGroupInView(persistedViews, viewId, groupId, nextGroup, loadedThreads);
      if (next === persistedViews) return false;
      return persistViews(next);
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
      return persistThreadViewsPatch(
        {
          mailboxQueueDeferrals: nextDeferrals,
          ...(nextViews !== persistedViews ? { threadViews: nextViews } : {}),
        },
        { subjectEnvironmentIds: [thread.environmentId] },
      );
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
      if (next === persistedViews) return false;
      return persistViews(next, [thread.environmentId]);
    },
    clearThreadDeferral: (threadKey: string) => {
      const nextDeferrals = clearMailboxDeferral(mailboxQueueDeferrals, threadKey);
      const nextViews = clearMailboxViewSnooze(persistedViews, threadKey);
      if (nextDeferrals === mailboxQueueDeferrals && nextViews === persistedViews) return false;
      return persistThreadViewsPatch(
        {
          ...(nextDeferrals !== mailboxQueueDeferrals
            ? { mailboxQueueDeferrals: nextDeferrals }
            : {}),
          ...(nextViews !== persistedViews ? { threadViews: nextViews } : {}),
        },
        { subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys([threadKey]) },
      );
    },
  };
}
