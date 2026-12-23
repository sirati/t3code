import {
  AuthSettingsWriteScope,
  DEFAULT_THREAD_VIEW_ID,
  IsoDateTime,
  MailboxQueueDeferrals,
  SyncedSettingUpdatedAt,
  ThreadViews,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type EnvironmentId,
  type MailboxQueueDeferral,
  type ServerConfig,
  type ServerSettingsPatch,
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
import {
  createThreadViewsSyncController,
  createThreadViewsSyncEnvironmentsAtom,
  EMPTY_THREAD_VIEWS_LOCAL_FALLBACK,
  resolveConvergedThreadViewsState,
  sameData,
  type ThreadViewsSyncLocalFallback,
} from "@t3tools/client-runtime/state/thread-views-sync";
import { scopeThreadRef, scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { updateWorkspaceProfileInSettings } from "@t3tools/client-runtime/state/workspace-profiles";
import * as Effect from "effect/Effect";
import { AsyncResult, Atom, type AtomRegistry } from "effect/reactivity";
import * as Schema from "effect/Schema";

import { environmentCatalog } from "../connection/catalog";
import { appAtomRegistry } from "../rpc/atomRegistry";
import {
  getClientSettings,
  subscribeClientSettings,
  updateClientSettings,
} from "../hooks/useSettings";
import { primaryEnvironmentIdAtom } from "./primaryEnvironment";
import { environmentServerConfigsAtom, serverEnvironment } from "./server";
import { environmentSession, sessionHasScope } from "./session";
import {
  isWebMultiWorkspaceMode,
  isWebMultiWorkspaceModeAtom,
  persistWorkspacesToConnectedEnvironments,
  syncedWorkspacesStateAtom,
} from "./workspaceProfiles";

const LOCAL_THREAD_VIEWS_STORAGE_KEY = "t3code:thread-views-local:v1";

const LocalThreadViewsFallbackSchema = Schema.Struct({
  threadViews: ThreadViews,
  threadViewsUpdatedAt: Schema.NullOr(SyncedSettingUpdatedAt).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
  mailboxQueueDeferrals: MailboxQueueDeferrals,
  mailboxQueueDeferralsUpdatedAt: Schema.NullOr(SyncedSettingUpdatedAt).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
});

export interface LocalThreadViewsFallbackInput {
  readonly threadViews: ReadonlyArray<ThreadView>;
  readonly threadViewsUpdatedAt?: string | null | undefined;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly mailboxQueueDeferralsUpdatedAt?: string | null | undefined;
}

const decodeLocalFallback = Schema.decodeUnknownOption(LocalThreadViewsFallbackSchema);
const fallbackListeners = new Set<() => void>();

function readLocalFallbackFromStorage(): ThreadViewsSyncLocalFallback {
  if (typeof window === "undefined") return EMPTY_THREAD_VIEWS_LOCAL_FALLBACK;
  try {
    const raw = window.localStorage.getItem(LOCAL_THREAD_VIEWS_STORAGE_KEY);
    if (!raw) return EMPTY_THREAD_VIEWS_LOCAL_FALLBACK;
    const decoded = decodeLocalFallback(JSON.parse(raw));
    if (decoded._tag === "None") return EMPTY_THREAD_VIEWS_LOCAL_FALLBACK;
    return {
      threadViews: normalizeThreadViews(decoded.value.threadViews),
      threadViewsUpdatedAt: decoded.value.threadViewsUpdatedAt,
      mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(decoded.value.mailboxQueueDeferrals),
      mailboxQueueDeferralsUpdatedAt: decoded.value.mailboxQueueDeferralsUpdatedAt,
    };
  } catch {
    return EMPTY_THREAD_VIEWS_LOCAL_FALLBACK;
  }
}

let localFallbackSnapshot: ThreadViewsSyncLocalFallback = readLocalFallbackFromStorage();

function emitFallbackChange(): void {
  for (const listener of Array.from(fallbackListeners)) listener();
}

function subscribeLocalThreadViewsFallback(listener: () => void): () => void {
  fallbackListeners.add(listener);
  return () => {
    fallbackListeners.delete(listener);
  };
}

function getLocalThreadViewsFallbackSnapshot(): ThreadViewsSyncLocalFallback {
  return localFallbackSnapshot;
}

export function writeLocalThreadViewsFallback(next: LocalThreadViewsFallbackInput): void {
  const normalized: ThreadViewsSyncLocalFallback = {
    threadViews: normalizeThreadViews(next.threadViews),
    threadViewsUpdatedAt: next.threadViewsUpdatedAt ?? null,
    mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(next.mailboxQueueDeferrals),
    mailboxQueueDeferralsUpdatedAt: next.mailboxQueueDeferralsUpdatedAt ?? null,
  };
  if (sameData(localFallbackSnapshot, normalized)) {
    return;
  }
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

const defaultCanWriteSettingsAtom = Atom.family((environmentId: EnvironmentId) =>
  Atom.make((get) =>
    sessionHasScope(
      get(environmentSession.sessionStateAtom(environmentId)),
      AuthSettingsWriteScope,
    ),
  ).pipe(Atom.withLabel(`web-thread-views-can-write-settings:${environmentId}`)),
);

export function createWebThreadViewsSyncRuntime(input: {
  readonly registry: AtomRegistry.AtomRegistry;
  readonly serverConfigsAtom: Atom.Atom<ReadonlyMap<EnvironmentId, Pick<ServerConfig, "settings">>>;
  readonly connectionStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<
    AsyncResult.AsyncResult<{ readonly phase: string; readonly generation: number }, unknown>
  >;
  readonly canWriteSettingsAtom: (environmentId: EnvironmentId) => Atom.Atom<boolean>;
  readonly primaryEnvironmentIdAtom: Atom.Atom<EnvironmentId | null>;
  readonly getLocalFallback: () => ThreadViewsSyncLocalFallback;
  readonly writeLocalFallback: (next: LocalThreadViewsFallbackInput) => void;
  readonly subscribeLocalFallback: (listener: () => void) => () => void;
  readonly sendUpdateSettings: (
    environmentId: EnvironmentId,
    patch: ServerSettingsPatch,
    label: string,
  ) => void;
  readonly shouldSuspendConvergence?: () => boolean;
}) {
  const controller = createThreadViewsSyncController();

  const syncEnvironmentsAtom = createThreadViewsSyncEnvironmentsAtom({
    serverConfigsAtom: input.serverConfigsAtom,
    connectionStateAtom: input.connectionStateAtom,
    canWriteSettingsAtom: input.canWriteSettingsAtom,
    label: "web-thread-views-sync-environments",
  });

  const localFallbackAtom = Atom.make((get) => {
    get.addFinalizer(input.subscribeLocalFallback(() => get.setSelf(input.getLocalFallback())));
    return input.getLocalFallback();
  }).pipe(Atom.withEquality(sameData), Atom.withLabel("web-local-thread-views-fallback"));

  const convergedStateAtom = Atom.make((get) =>
    resolveConvergedThreadViewsState(
      get(syncEnvironmentsAtom),
      get(localFallbackAtom),
      get(input.primaryEnvironmentIdAtom),
    ),
  ).pipe(Atom.withEquality(sameData), Atom.withLabel("web-converged-thread-views"));

  const persistPatch = (patch: {
    readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
    readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
  }): void => {
    const plan = controller.planMutation({
      environments: input.registry.get(syncEnvironmentsAtom),
      local: input.getLocalFallback(),
      threadViews: patch.threadViews,
      mailboxQueueDeferrals: patch.mailboxQueueDeferrals,
    });
    input.writeLocalFallback(plan.nextLocal);
    for (const write of plan.writes) {
      input.sendUpdateSettings(write.environmentId, write.patch, "update thread views");
    }
  };

  const syncAcrossEnvironments = (): void => {
    if (input.shouldSuspendConvergence?.()) return;
    const plan = controller.planConvergence({
      environments: input.registry.get(syncEnvironmentsAtom),
      local: input.getLocalFallback(),
      preferredEnvironmentId: input.registry.get(input.primaryEnvironmentIdAtom),
    });
    if (plan.nextLocal !== null) {
      input.writeLocalFallback(plan.nextLocal);
    }
    for (const write of plan.writes) {
      input.sendUpdateSettings(write.environmentId, write.patch, "sync thread views");
    }
  };

  const start = (): (() => void) => {
    let running = false;
    let rerun = false;
    const run = () => {
      if (running) {
        rerun = true;
        return;
      }
      running = true;
      try {
        do {
          rerun = false;
          syncAcrossEnvironments();
        } while (rerun);
      } finally {
        running = false;
      }
    };
    const unsubscribes = [
      input.registry.subscribe(syncEnvironmentsAtom, run),
      input.subscribeLocalFallback(run),
    ];
    run();
    return () => {
      for (const unsubscribe of unsubscribes) unsubscribe();
    };
  };

  return {
    syncEnvironmentsAtom,
    convergedStateAtom,
    persistPatch,
    syncAcrossEnvironments,
    start,
    reset: () => controller.reset(),
  };
}

const webThreadViewsSync = createWebThreadViewsSyncRuntime({
  registry: appAtomRegistry,
  serverConfigsAtom: environmentServerConfigsAtom,
  connectionStateAtom: environmentCatalog.stateAtom,
  canWriteSettingsAtom: defaultCanWriteSettingsAtom,
  primaryEnvironmentIdAtom,
  getLocalFallback: getLocalThreadViewsFallbackSnapshot,
  writeLocalFallback: writeLocalThreadViewsFallback,
  subscribeLocalFallback: subscribeLocalThreadViewsFallback,
  sendUpdateSettings: (environmentId, patch, label) => {
    void runAtomCommand(
      appAtomRegistry,
      serverEnvironment.updateSettings,
      {
        environmentId,
        input: { patch },
      },
      { label, reportFailure: false, reportDefect: false },
    );
  },
  shouldSuspendConvergence: isWebMultiWorkspaceMode,
});

export const convergedThreadViewsStateAtom = webThreadViewsSync.convergedStateAtom;

export const effectiveThreadViewsStateAtom = Atom.make((get) => {
  if (get(isWebMultiWorkspaceModeAtom)) {
    const synced = get(syncedWorkspacesStateAtom);
    return {
      threadViews: synced.activeWorkspace.threadViews,
      mailboxQueueDeferrals: synced.activeWorkspace.mailboxQueueDeferrals,
    };
  }
  const converged = get(convergedThreadViewsStateAtom);
  return {
    threadViews: converged.threadViews,
    mailboxQueueDeferrals: converged.mailboxQueueDeferrals,
  };
}).pipe(Atom.withEquality(sameData), Atom.withLabel("web-effective-thread-views"));

export function readPersistedThreadViews(): ReadonlyArray<ThreadView> {
  return appAtomRegistry.get(effectiveThreadViewsStateAtom).threadViews;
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
  return appAtomRegistry.get(effectiveThreadViewsStateAtom).mailboxQueueDeferrals;
}

const activeThreadViewIdAtom = Atom.make((get) => {
  get.addFinalizer(
    subscribeClientSettings(() => get.setSelf(getClientSettings().activeThreadViewId)),
  );
  return getClientSettings().activeThreadViewId;
}).pipe(Atom.withLabel("web-active-thread-view-id"));

/** Reactive atom tracking whether the active view is currently in mailbox mode. */
export const activeThreadViewIsMailboxAtom = Atom.make((get) => {
  const persistedViews = get(effectiveThreadViewsStateAtom).threadViews;
  const activeView = resolveActiveThreadView(persistedViews, get(activeThreadViewIdAtom));
  return activeView.mode === "mailbox";
}).pipe(Atom.withLabel("web-active-thread-view-is-mailbox"));

export function selectActiveThreadView(viewId: string): Promise<void> {
  return updateClientSettings({ activeThreadViewId: viewId || DEFAULT_THREAD_VIEW_ID });
}

export function persistThreadViewsPatch(patch: {
  readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
  readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
}): void {
  if (isWebMultiWorkspaceMode()) {
    const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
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
    const targets = persistWorkspacesToConnectedEnvironments(updated.workspaces, nowIso);
    if (targets.length === 0) {
      const currentFallback = getLocalThreadViewsFallbackSnapshot();
      writeLocalThreadViewsFallback({
        threadViews:
          patch.threadViews !== undefined
            ? normalizeThreadViews(patch.threadViews)
            : currentFallback.threadViews,
        threadViewsUpdatedAt:
          patch.threadViews !== undefined ? nowIso : currentFallback.threadViewsUpdatedAt,
        mailboxQueueDeferrals:
          patch.mailboxQueueDeferrals !== undefined
            ? normalizeMailboxQueueDeferrals(patch.mailboxQueueDeferrals)
            : currentFallback.mailboxQueueDeferrals,
        mailboxQueueDeferralsUpdatedAt:
          patch.mailboxQueueDeferrals !== undefined
            ? nowIso
            : currentFallback.mailboxQueueDeferralsUpdatedAt,
      });
    }
    return;
  }
  webThreadViewsSync.persistPatch(patch);
}

/** Keeps thread views and mailbox deferrals converged across all connected writable environments. */
export function startThreadViewsSync(): () => void {
  const stop = webThreadViewsSync.start();
  const unsubMultiWorkspace = appAtomRegistry.subscribe(isWebMultiWorkspaceModeAtom, () => {
    webThreadViewsSync.syncAcrossEnvironments();
  });
  return () => {
    unsubMultiWorkspace();
    stop();
  };
}

export function setThreadsHiddenInViewImperative(
  viewId: string,
  threadKeys: ReadonlyArray<string>,
  hidden: boolean,
): void {
  const current = readPersistedThreadViews();
  const next = setThreadsHiddenInView(current, viewId, threadKeys, hidden);
  if (next === current) return;
  persistThreadViewsPatch({ threadViews: next });
}

export function setThreadPinnedInViewImperative(
  viewId: string,
  threadKey: string,
  pinned: boolean,
): void {
  const current = readPersistedThreadViews();
  const next = setThreadPinnedInView(current, viewId, threadKey, pinned);
  if (next === current) return;
  persistThreadViewsPatch({ threadViews: next });
}

export function setThreadsPinnedInViewImperative(
  viewId: string,
  threadKeys: ReadonlyArray<string>,
  pinned: boolean,
): void {
  const current = readPersistedThreadViews();
  const next = setThreadsPinnedInView(current, viewId, threadKeys, pinned);
  if (next === current) return;
  persistThreadViewsPatch({ threadViews: next });
}

export function reorderPinnedThreadsInViewImperative(
  viewId: string,
  orderedPinnedKeys: ReadonlyArray<string>,
): void {
  const current = readPersistedThreadViews();
  const next = reorderPinnedThreadsInView(current, viewId, orderedPinnedKeys);
  if (next === current) return;
  persistThreadViewsPatch({ threadViews: next });
}

export function setThreadGroupsInViewImperative(
  viewId: string,
  changes: ReadonlyArray<ThreadViewGroupChange>,
): void {
  const current = readPersistedThreadViews();
  const next = setThreadGroupsInView(current, viewId, changes);
  if (next === current) return;
  persistThreadViewsPatch({ threadViews: next });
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
  persistThreadViewsPatch({ threadViews: next });
}

export function clearMailboxViewSnoozeImperative(threadKey: string, viewId?: string): void {
  const current = readPersistedThreadViews();
  const next = clearMailboxViewSnooze(current, threadKey, viewId);
  if (next === current) return;
  persistThreadViewsPatch({ threadViews: next });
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
  persistThreadViewsPatch({ threadViews: next });
}

export function clearMailboxDeferralImperative(threadKey: string): void {
  const currentDeferrals = readMailboxQueueDeferrals();
  const nextDeferrals = clearMailboxDeferral(currentDeferrals, threadKey);
  const currentViews = readPersistedThreadViews();
  const nextViews = clearMailboxViewSnooze(currentViews, threadKey);
  if (nextDeferrals === currentDeferrals && nextViews === currentViews) return;
  persistThreadViewsPatch({
    ...(nextDeferrals !== currentDeferrals ? { mailboxQueueDeferrals: nextDeferrals } : {}),
    ...(nextViews !== currentViews ? { threadViews: nextViews } : {}),
  });
}

export function deferMailboxThreadImperative(
  thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
  deferredAt = new Date().toISOString(),
  options?: DeferMailboxThreadOptions,
): void {
  const nextDeferrals = deferMailboxThread(
    readMailboxQueueDeferrals(),
    thread,
    deferredAt,
    options,
  );
  const currentViews = readPersistedThreadViews();
  const nextViews = clearMailboxViewSnooze(
    currentViews,
    scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
  );
  persistThreadViewsPatch({
    mailboxQueueDeferrals: nextDeferrals,
    ...(nextViews !== currentViews ? { threadViews: nextViews } : {}),
  });
}

export function __resetLocalThreadViewsFallbackForTests(): void {
  localFallbackSnapshot = EMPTY_THREAD_VIEWS_LOCAL_FALLBACK;
  webThreadViewsSync.reset();
  fallbackListeners.clear();
  if (typeof window !== "undefined") {
    try {
      window.localStorage.removeItem(LOCAL_THREAD_VIEWS_STORAGE_KEY);
    } catch {
      // Ignore storage errors in tests.
    }
  }
}
