import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  createThreadViewActions,
  editThreadGroupInView,
  resolveActiveThreadView,
  setThreadGroupsInView,
  type ThreadViewGroupChange,
} from "@t3tools/client-runtime/state/thread-list";
import { subjectEnvironmentIdsFromThreadKeys } from "@t3tools/client-runtime/state/optimistic-synced-settings";
import { updateWorkspaceProfileInSettings } from "@t3tools/client-runtime/state/workspace-profiles";
import { IsoDateTime, type EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { ThreadGroup } from "@t3tools/contracts/orchestrationV2";
import {
  DEFAULT_THREAD_VIEW_ID,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type MailboxQueueDeferral,
  type ThreadView,
} from "@t3tools/contracts/threadViews";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";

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
import { createDefaultMobileThreadViewsSyncRuntime } from "./threadViewsSync";
import { useAtomCommand } from "./use-atom-command";
import {
  isMobileMultiWorkspaceMode,
  isMobileMultiWorkspaceModeAtom,
  persistMobileWorkspacesToConnectedEnvironments,
  syncedMobileWorkspacesStateAtom,
} from "./workspaceProfiles";

interface ThreadViewSwitcherState {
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

function persistMobileThreadViewsPatch(
  patch: {
    readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
    readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
  },
  options?: { readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined },
): boolean {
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
    const targets = persistMobileWorkspacesToConnectedEnvironments(
      updated.workspaces,
      nowIso,
      options,
    );
    if (targets.length > 0) {
      return true;
    }
    return appAtomRegistry.get(environmentServerConfigsAtom).size === 0;
  }
  return threadViewsSync.persistPatch(patch, options);
}

export function setMobileThreadGroupsImperative(
  viewId: string,
  changes: ReadonlyArray<ThreadViewGroupChange>,
): boolean {
  const { persistedViews } = readPersistedMobileThreadViewsState();
  const next = setThreadGroupsInView(persistedViews, viewId, changes);
  if (next === persistedViews) return false;
  return persistMobileThreadViewsPatch(
    { threadViews: next },
    {
      subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys(
        changes.map((change) => change.threadKey),
      ),
    },
  );
}

export function editMobileThreadGroupImperative(
  viewId: string,
  groupId: string,
  nextGroup: ThreadGroup | null,
  loadedThreads: ReadonlyArray<Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">>,
): boolean {
  const { persistedViews } = readPersistedMobileThreadViewsState();
  const next = editThreadGroupInView(persistedViews, viewId, groupId, nextGroup, loadedThreads);
  if (next === persistedViews) return false;
  return persistMobileThreadViewsPatch({ threadViews: next });
}

export function useMobileThreadViews() {
  const preferencesResult = useAtomValue(mobilePreferencesAtom);
  const { threadViews: persistedViews, mailboxQueueDeferrals } = useAtomValue(
    effectiveMobileThreadViewsAtom,
  );
  const savePreferences = useAtomCommand(saveMobilePreferences);
  const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};

  return createThreadViewActions({
    persistedViews,
    mailboxQueueDeferrals,
    activeThreadViewId: preferences.activeThreadViewId,
    persistPatch: persistMobileThreadViewsPatch,
    onSelectView: (viewId) => {
      void savePreferences({
        activeThreadViewId: viewId || DEFAULT_THREAD_VIEW_ID,
        threadListNotSettledShelfExpanded: false,
        threadListHiddenShelfExpanded: false,
      });
    },
    onRemoveActiveView: (applied) => {
      if (applied) {
        void savePreferences({ activeThreadViewId: DEFAULT_THREAD_VIEW_ID });
      }
    },
  });
}
