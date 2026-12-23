import { useAtomValue } from "@effect/atom-react";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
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
import {
  DEFAULT_THREAD_VIEW_ID,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type EnvironmentId,
  type MailboxQueueDeferral,
  type ScopedThreadRef,
  type ThreadGroup,
  type ThreadView,
} from "@t3tools/contracts";
import { AsyncResult, Atom } from "effect/reactivity";

import {
  clearThreadViewPopupGesturePointer,
  dispatchThreadViewPopupGestureRelease,
  dispatchThreadViewPopupPointerMove,
  registerThreadViewPopupGestureController,
  setInitialThreadViewPopupGesturePointer,
  type ThreadViewPopupGestureController,
} from "../features/layout/workspace/threadViewPopupController";
import type {
  PopupPoint,
  ThreadViewPopupAnchor,
} from "../features/layout/workspace/threadViewPopupGeometry";
import { appAtomRegistry } from "./atom-registry";
import { mobilePreferencesAtom, saveMobilePreferences } from "./preferences";
import { environmentServerConfigsAtom, serverEnvironment } from "./server";
import { useAtomCommand } from "./use-atom-command";

export interface ThreadViewSwitcherState {
  readonly mode: "closed" | "popup" | "editor";
  readonly anchor: ThreadViewPopupAnchor | null;
  readonly gestureActive: boolean;
  readonly initialPointer: PopupPoint | null;
  readonly editingView: ThreadView | "new" | null;
}

const CLOSED_THREAD_VIEW_SWITCHER_STATE: ThreadViewSwitcherState = {
  mode: "closed",
  anchor: null,
  gestureActive: false,
  initialPointer: null,
  editingView: null,
};

export const threadViewSwitcherStateAtom = Atom.make<ThreadViewSwitcherState>(
  CLOSED_THREAD_VIEW_SWITCHER_STATE,
).pipe(Atom.keepAlive, Atom.withLabel("mobile:thread-view-switcher:state"));

export const threadViewSwitcherOpenAtom = Atom.make(
  (get) => get(threadViewSwitcherStateAtom).mode !== "closed",
).pipe(Atom.keepAlive, Atom.withLabel("mobile:thread-view-switcher:open"));

export { registerThreadViewPopupGestureController, type ThreadViewPopupGestureController };

export function openThreadViewSwitcher(options?: {
  readonly anchor?: ThreadViewPopupAnchor | null;
  readonly gestureActive?: boolean;
  readonly pointer?: PopupPoint | null;
}): void {
  setInitialThreadViewPopupGesturePointer(options?.pointer ?? null);
  appAtomRegistry.set(threadViewSwitcherStateAtom, {
    mode: "popup",
    anchor: options?.anchor ?? null,
    gestureActive: options?.gestureActive ?? false,
    initialPointer: options?.pointer ?? null,
    editingView: null,
  });
}

export function openThreadViewEditor(editingView: ThreadView | "new"): void {
  clearThreadViewPopupGesturePointer();
  appAtomRegistry.set(threadViewSwitcherStateAtom, {
    mode: "editor",
    anchor: null,
    gestureActive: false,
    initialPointer: null,
    editingView,
  });
}

export function updateThreadViewSwitcherPointer(point: PopupPoint): void {
  dispatchThreadViewPopupPointerMove(point);
}

export function finishThreadViewSwitcherGesture(point: PopupPoint | null, cancelled = false): void {
  if (dispatchThreadViewPopupGestureRelease(point, cancelled)) {
    return;
  }
  const current = appAtomRegistry.get(threadViewSwitcherStateAtom);
  if (current.mode === "popup" && current.gestureActive) {
    appAtomRegistry.set(threadViewSwitcherStateAtom, {
      ...current,
      gestureActive: false,
    });
  }
}

export function keepThreadViewPopupOpenAfterGesture(): void {
  const current = appAtomRegistry.get(threadViewSwitcherStateAtom);
  if (current.mode === "popup" && current.gestureActive) {
    appAtomRegistry.set(threadViewSwitcherStateAtom, {
      ...current,
      gestureActive: false,
    });
  }
}

export function closeThreadViewSwitcher(): void {
  clearThreadViewPopupGesturePointer();
  appAtomRegistry.set(threadViewSwitcherStateAtom, CLOSED_THREAD_VIEW_SWITCHER_STATE);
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

function readPersistedMobileThreadViewsState() {
  const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
  const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
  const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
  const serverTarget = selectPrimarySettingsTarget(serverConfigs);
  const persistedViews = serverTarget?.threadViews ?? preferences.localThreadViews ?? [];
  return { preferences, serverTarget, persistedViews };
}

export function readActiveMobileThreadView(): ThreadView {
  const { preferences, persistedViews } = readPersistedMobileThreadViewsState();
  return resolveActiveThreadView(persistedViews, preferences.activeThreadViewId);
}

function persistMobileThreadViewsImperative(nextViews: ReadonlyArray<ThreadView>): void {
  const normalized = normalizeThreadViews(nextViews);
  const { serverTarget } = readPersistedMobileThreadViewsState();
  void runAtomCommand(
    appAtomRegistry,
    saveMobilePreferences,
    { localThreadViews: normalized },
    { reportFailure: false },
  );
  if (serverTarget) {
    void runAtomCommand(
      appAtomRegistry,
      serverEnvironment.updateSettings,
      {
        environmentId: serverTarget.environmentId,
        input: { patch: { threadViews: normalized } },
      },
      { reportFailure: false },
    );
  }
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
