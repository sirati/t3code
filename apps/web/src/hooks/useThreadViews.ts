import { useAtomValue } from "@effect/atom-react";
import {
  DEFAULT_THREAD_VIEW_ID,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type MailboxQueueDeferral,
  type ThreadView,
} from "@t3tools/contracts";
import {
  clearMailboxDeferral,
  deferMailboxThread,
  deleteThreadView,
  resolveActiveThreadView,
  resolveThreadViews,
  setThreadHiddenInView,
  upsertThreadView,
  type DeferMailboxThreadOptions,
  type MailQueueThread,
} from "@t3tools/client-runtime/state/thread-list";
import { useSyncExternalStore } from "react";

import { usePrimaryEnvironment } from "../state/environments";
import { primaryServerSettingsAtom } from "../state/server";
import {
  getLocalThreadViewsFallbackSnapshot,
  selectActiveThreadView,
  subscribeLocalThreadViewsFallback,
  writeLocalThreadViewsFallback,
} from "../state/threadViews";
import { useClientSettings, useUpdatePrimarySettings } from "./useSettings";

export function useThreadViews() {
  const primaryEnvironment = usePrimaryEnvironment();
  const primaryServerSettings = useAtomValue(primaryServerSettingsAtom);
  const updatePrimarySettings = useUpdatePrimarySettings();
  const activeThreadViewId = useClientSettings((settings) => settings.activeThreadViewId);
  const localFallback = useSyncExternalStore(
    subscribeLocalThreadViewsFallback,
    getLocalThreadViewsFallbackSnapshot,
    getLocalThreadViewsFallbackSnapshot,
  );

  const hasPrimaryServer = primaryEnvironment !== null;
  const persistedViews = hasPrimaryServer
    ? primaryServerSettings.threadViews
    : localFallback.threadViews;
  const mailboxQueueDeferrals = hasPrimaryServer
    ? primaryServerSettings.mailboxQueueDeferrals
    : localFallback.mailboxQueueDeferrals;

  const views = resolveThreadViews(persistedViews);
  const activeView = resolveActiveThreadView(persistedViews, activeThreadViewId);

  const persistViews = (nextViews: ReadonlyArray<ThreadView>) => {
    const normalized = normalizeThreadViews(nextViews);
    if (hasPrimaryServer) {
      updatePrimarySettings({ threadViews: normalized });
    } else {
      writeLocalThreadViewsFallback({
        ...getLocalThreadViewsFallbackSnapshot(),
        threadViews: normalized,
      });
    }
  };

  const persistDeferrals = (nextDeferrals: ReadonlyArray<MailboxQueueDeferral>) => {
    const normalized = normalizeMailboxQueueDeferrals(nextDeferrals);
    if (hasPrimaryServer) {
      updatePrimarySettings({ mailboxQueueDeferrals: normalized });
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
    deferThreadInMailbox: (
      thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
      deferredAt = new Date().toISOString(),
      options?: DeferMailboxThreadOptions,
    ) => {
      persistDeferrals(deferMailboxThread(mailboxQueueDeferrals, thread, deferredAt, options));
    },
    clearThreadDeferral: (threadKey: string) => {
      const next = clearMailboxDeferral(mailboxQueueDeferrals, threadKey);
      if (next !== mailboxQueueDeferrals) {
        persistDeferrals(next);
      }
    },
  };
}
