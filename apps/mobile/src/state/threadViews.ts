import { useAtomValue } from "@effect/atom-react";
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
import {
  DEFAULT_THREAD_VIEW_ID,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type EnvironmentId,
  type MailboxQueueDeferral,
  type ScopedThreadRef,
  type ThreadView,
} from "@t3tools/contracts";
import { AsyncResult, Atom } from "effect/reactivity";

import { appAtomRegistry } from "./atom-registry";
import { mobilePreferencesAtom, saveMobilePreferences } from "./preferences";
import { environmentServerConfigsAtom, serverEnvironment } from "./server";
import { useAtomCommand } from "./use-atom-command";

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

function selectPrimarySettingsTarget(
  configs: ReadonlyMap<
    EnvironmentId,
    {
      readonly settings: {
        readonly threadViews: ReadonlyArray<ThreadView>;
        readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
      };
    }
  >,
): {
  readonly environmentId: EnvironmentId;
  readonly threadViews: ReadonlyArray<ThreadView>;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
} | null {
  let fallback: {
    readonly environmentId: EnvironmentId;
    readonly threadViews: ReadonlyArray<ThreadView>;
    readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  } | null = null;
  for (const [environmentId, config] of configs) {
    const candidate = {
      environmentId,
      threadViews: config.settings.threadViews,
      mailboxQueueDeferrals: config.settings.mailboxQueueDeferrals,
    };
    if (candidate.threadViews.length > 0 || candidate.mailboxQueueDeferrals.length > 0) {
      return candidate;
    }
    fallback ??= candidate;
  }
  return fallback;
}

export function useMobileThreadViews() {
  const preferencesResult = useAtomValue(mobilePreferencesAtom);
  const serverConfigs = useAtomValue(environmentServerConfigsAtom);
  const savePreferences = useAtomCommand(saveMobilePreferences);
  const updateServerSettings = useAtomCommand(serverEnvironment.updateSettings);

  const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
  const serverTarget = selectPrimarySettingsTarget(serverConfigs);
  const persistedViews = serverTarget?.threadViews ?? preferences.localThreadViews ?? [];
  const mailboxQueueDeferrals =
    serverTarget?.mailboxQueueDeferrals ?? preferences.localMailboxQueueDeferrals ?? [];

  const views = resolveThreadViews(persistedViews);
  const activeView = resolveActiveThreadView(persistedViews, preferences.activeThreadViewId);

  const persistViews = (nextViews: ReadonlyArray<ThreadView>) => {
    const normalized = normalizeThreadViews(nextViews);
    void savePreferences({ localThreadViews: normalized });
    if (serverTarget) {
      void updateServerSettings({
        environmentId: serverTarget.environmentId,
        input: { patch: { threadViews: normalized } },
      });
    }
  };

  const persistDeferrals = (nextDeferrals: ReadonlyArray<MailboxQueueDeferral>) => {
    const normalized = normalizeMailboxQueueDeferrals(nextDeferrals);
    void savePreferences({ localMailboxQueueDeferrals: normalized });
    if (serverTarget) {
      void updateServerSettings({
        environmentId: serverTarget.environmentId,
        input: { patch: { mailboxQueueDeferrals: normalized } },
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
