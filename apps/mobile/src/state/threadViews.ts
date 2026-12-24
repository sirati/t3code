import { useAtomValue } from "@effect/atom-react";
import { createDefaultMobileThreadViewsSyncRuntime } from "./threadViewsSync";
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
import {
  isMobileMultiWorkspaceMode,
  isMobileMultiWorkspaceModeAtom,
  persistMobileWorkspacesToConnectedEnvironments,
  syncedMobileWorkspacesStateAtom,
} from "./workspaceProfiles";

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

type MobileMailboxAdvancePlanner = (
  threadRef: ScopedThreadRef,
  excludeKeys?: ReadonlySet<string>,
) => () => boolean;
const registeredMobileMailboxPlanners: MobileMailboxAdvancePlanner[] = [];

export function registerMobileMailboxAdvance(planner: MobileMailboxAdvancePlanner): () => void {
  registeredMobileMailboxPlanners.push(planner);
  return () => {
    const index = registeredMobileMailboxPlanners.lastIndexOf(planner);
    if (index !== -1) registeredMobileMailboxPlanners.splice(index, 1);
  };
}

export function planMobileMailboxAdvance(
  threadRef: ScopedThreadRef,
  excludeKeys?: ReadonlySet<string>,
): (() => boolean) | null {
  const planner = registeredMobileMailboxPlanners.at(-1);
  return planner?.(threadRef, excludeKeys) ?? null;
}

const threadViewsSync = createDefaultMobileThreadViewsSyncRuntime({
  serverConfigsAtom: environmentServerConfigsAtom,
  updateSettings: serverEnvironment.updateSettings,
  shouldSuspendConvergence: isMobileMultiWorkspaceMode,
});

export const convergedMobileThreadViewsAtom = threadViewsSync.convergedStateAtom;

export const effectiveMobileThreadViewsAtom = Atom.make((get) => {
  if (get(isMobileMultiWorkspaceModeAtom)) {
    const synced = get(syncedMobileWorkspacesStateAtom);
    return {
      threadViews: synced.activeWorkspace.threadViews,
      mailboxQueueDeferrals: synced.activeWorkspace.mailboxQueueDeferrals,
    };
  }
  const converged = get(threadViewsSync.convergedStateAtom);
  return {
    threadViews: converged.threadViews,
    mailboxQueueDeferrals: converged.mailboxQueueDeferrals,
  };
}).pipe(Atom.withLabel("mobile:thread-views:effective"));

export function installMobileThreadViewsSync(): () => void {
  const stop = threadViewsSync.install();
  const unsubMultiWorkspace = appAtomRegistry.subscribe(isMobileMultiWorkspaceModeAtom, () => {
    threadViewsSync.syncAcrossEnvironments();
  });
  return () => {
    unsubMultiWorkspace();
    stop();
  };
}

export function __resetMobileThreadViewsSyncForTests(): void {
  threadViewsSync.resetForTests();
}

function readPersistedMobileThreadViewsState() {
  const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
  const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
  const effective = appAtomRegistry.get(effectiveMobileThreadViewsAtom);
  return { preferences, persistedViews: effective.threadViews };
}

export function readActiveMobileThreadView(): ThreadView {
  const { preferences, persistedViews } = readPersistedMobileThreadViewsState();
  return resolveActiveThreadView(persistedViews, preferences.activeThreadViewId);
}

function persistMobileThreadViewsPatch(patch: {
  readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
  readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
}): void {
  if (isMobileMultiWorkspaceMode()) {
    const synced = appAtomRegistry.get(syncedMobileWorkspacesStateAtom);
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
      {
        ...(patch.threadViews !== undefined
          ? { threadViews: normalizeThreadViews(patch.threadViews) }
          : {}),
        ...(patch.mailboxQueueDeferrals !== undefined
          ? { mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(patch.mailboxQueueDeferrals) }
          : {}),
        updatedAt: nowIso,
      },
    );
    persistMobileWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
    return;
  }
  threadViewsSync.persistPatch(patch);
}

function persistMobileThreadViewsImperative(nextViews: ReadonlyArray<ThreadView>): void {
  persistMobileThreadViewsPatch({ threadViews: nextViews });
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
  const { threadViews: persistedViews, mailboxQueueDeferrals } = useAtomValue(
    effectiveMobileThreadViewsAtom,
  );
  const savePreferences = useAtomCommand(saveMobilePreferences);

  const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};

  const views = resolveThreadViews(persistedViews);
  const activeView = resolveActiveThreadView(persistedViews, preferences.activeThreadViewId);

  const persistViews = (nextViews: ReadonlyArray<ThreadView>) => {
    persistMobileThreadViewsPatch({ threadViews: nextViews });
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
      persistMobileThreadViewsPatch({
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
      persistMobileThreadViewsPatch({
        ...(nextDeferrals !== mailboxQueueDeferrals
          ? { mailboxQueueDeferrals: nextDeferrals }
          : {}),
        ...(nextViews !== persistedViews ? { threadViews: nextViews } : {}),
      });
    },
  };
}
