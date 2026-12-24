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
  createOptimisticSyncedSettingsOverlay,
  isEnvironmentConnectionHealthy,
  resolveOptimisticSyncedValue,
  subjectEnvironmentIdsFromThreadKeys,
} from "@t3tools/client-runtime/state/optimistic-synced-settings";
import { parseSyncedSettingTimestampMs } from "@t3tools/client-runtime/state/synced-setting-convergence";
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
  __resetWebWorkspacesOptimisticOverlayForTests,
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
  ) => Promise<boolean> | void;
  readonly shouldSuspendConvergence?: () => boolean;
}) {
  const controller = createThreadViewsSyncController();
  const viewsOverlay = createOptimisticSyncedSettingsOverlay<ReadonlyArray<ThreadView>>({
    registry: input.registry,
    connectionStateAtom: input.connectionStateAtom,
    label: "web-optimistic-thread-views",
  });
  const deferralsOverlay = createOptimisticSyncedSettingsOverlay<
    ReadonlyArray<MailboxQueueDeferral>
  >({
    registry: input.registry,
    connectionStateAtom: input.connectionStateAtom,
    label: "web-optimistic-mailbox-deferrals",
  });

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

  const convergedStateAtom = Atom.make((get) => {
    const base = resolveConvergedThreadViewsState(
      get(syncEnvironmentsAtom),
      get(localFallbackAtom),
      get(input.primaryEnvironmentIdAtom),
    );
    const effectiveViews = resolveOptimisticSyncedValue(
      get(viewsOverlay.entriesAtom),
      base.threadViews,
      base.threadViewsUpdatedAt,
    );
    const effectiveDeferrals = resolveOptimisticSyncedValue(
      get(deferralsOverlay.entriesAtom),
      base.mailboxQueueDeferrals,
      base.mailboxQueueDeferralsUpdatedAt,
    );
    if (!effectiveViews.optimistic && !effectiveDeferrals.optimistic) {
      return base;
    }
    return {
      ...base,
      threadViews: effectiveViews.value,
      threadViewsUpdatedAt: effectiveViews.updatedAt,
      mailboxQueueDeferrals: effectiveDeferrals.value,
      mailboxQueueDeferralsUpdatedAt: effectiveDeferrals.updatedAt,
    };
  }).pipe(Atom.withEquality(sameData), Atom.withLabel("web-converged-thread-views"));

  const persistPatch = (
    patch: {
      readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
      readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
    },
    options?: { readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined },
  ): boolean => {
    const environments = input.registry.get(syncEnvironmentsAtom);
    if (environments.length === 0) {
      const plan = controller.planMutation({
        environments,
        local: input.getLocalFallback(),
        threadViews: patch.threadViews,
        mailboxQueueDeferrals: patch.mailboxQueueDeferrals,
      });
      input.writeLocalFallback(plan.nextLocal);
      return true;
    }
    const candidateTargetIds = environments
      .filter((environment) => environment.generation !== null && environment.canWriteSettings)
      .map((environment) => environment.environmentId);
    const targetPlan = viewsOverlay.planTargets({
      targetEnvironmentIds: candidateTargetIds,
      subjectEnvironmentIds: options?.subjectEnvironmentIds,
    });
    if (targetPlan === null) {
      return false;
    }
    const plan = controller.planMutation({
      environments,
      local: input.getLocalFallback(),
      threadViews: patch.threadViews,
      mailboxQueueDeferrals: patch.mailboxQueueDeferrals,
    });
    const viewsEntryId =
      patch.threadViews !== undefined && plan.threadViewsUpdatedAt !== null
        ? viewsOverlay.begin({
            value: plan.nextLocal.threadViews,
            revisionAt: plan.threadViewsUpdatedAt,
            plan: targetPlan,
            onConfirmed: (confirmedViews, revisionAt) => {
              const currentFallback = input.getLocalFallback();
              const currentMs = parseSyncedSettingTimestampMs(currentFallback.threadViewsUpdatedAt);
              const nextMs = parseSyncedSettingTimestampMs(revisionAt);
              if (currentMs !== null && nextMs !== null && currentMs > nextMs) return;
              input.writeLocalFallback({
                ...currentFallback,
                threadViews: confirmedViews,
                threadViewsUpdatedAt: revisionAt,
              });
            },
          })
        : null;
    const deferralsEntryId =
      patch.mailboxQueueDeferrals !== undefined && plan.mailboxQueueDeferralsUpdatedAt !== null
        ? deferralsOverlay.begin({
            value: plan.nextLocal.mailboxQueueDeferrals,
            revisionAt: plan.mailboxQueueDeferralsUpdatedAt,
            plan: targetPlan,
            onConfirmed: (confirmedDeferrals, revisionAt) => {
              const currentFallback = input.getLocalFallback();
              const currentMs = parseSyncedSettingTimestampMs(
                currentFallback.mailboxQueueDeferralsUpdatedAt,
              );
              const nextMs = parseSyncedSettingTimestampMs(revisionAt);
              if (currentMs !== null && nextMs !== null && currentMs > nextMs) return;
              input.writeLocalFallback({
                ...currentFallback,
                mailboxQueueDeferrals: confirmedDeferrals,
                mailboxQueueDeferralsUpdatedAt: revisionAt,
              });
            },
          })
        : null;

    for (const write of plan.writes) {
      if (!targetPlan.targets.has(write.environmentId)) continue;
      const result = input.sendUpdateSettings(
        write.environmentId,
        write.patch,
        "update thread views",
      );
      if (result && typeof result.then === "function") {
        void result.then(
          (succeeded) => {
            if (viewsEntryId !== null) {
              viewsOverlay.settleTarget(viewsEntryId, write.environmentId, succeeded);
            }
            if (deferralsEntryId !== null) {
              deferralsOverlay.settleTarget(deferralsEntryId, write.environmentId, succeeded);
            }
          },
          () => {
            if (viewsEntryId !== null) {
              viewsOverlay.settleTarget(viewsEntryId, write.environmentId, false);
            }
            if (deferralsEntryId !== null) {
              deferralsOverlay.settleTarget(deferralsEntryId, write.environmentId, false);
            }
          },
        );
      }
    }
    return true;
  };

  const syncAcrossEnvironments = (): void => {
    const environments = input.registry.get(syncEnvironmentsAtom);
    const local = input.getLocalFallback();
    const preferredEnvironmentId = input.registry.get(input.primaryEnvironmentIdAtom);
    const confirmed = resolveConvergedThreadViewsState(environments, local, preferredEnvironmentId);
    viewsOverlay.pruneConfirmed(confirmed.threadViews, confirmed.threadViewsUpdatedAt);
    deferralsOverlay.pruneConfirmed(
      confirmed.mailboxQueueDeferrals,
      confirmed.mailboxQueueDeferralsUpdatedAt,
    );
    if (input.shouldSuspendConvergence?.()) return;
    const plan = controller.planConvergence({
      environments,
      local,
      preferredEnvironmentId,
    });
    if (plan.nextLocal !== null) {
      input.writeLocalFallback(plan.nextLocal);
    }
    for (const write of plan.writes) {
      void input.sendUpdateSettings(write.environmentId, write.patch, "sync thread views");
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
    reset: () => {
      viewsOverlay.reset();
      deferralsOverlay.reset();
      controller.reset();
    },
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
  sendUpdateSettings: (environmentId, patch, label) =>
    runAtomCommand(
      appAtomRegistry,
      serverEnvironment.updateSettings,
      {
        environmentId,
        input: { patch },
      },
      { label, reportFailure: false, reportDefect: false },
    ).then(
      (result) => result._tag === "Success",
      () => false,
    ),
  shouldSuspendConvergence: isWebMultiWorkspaceMode,
});

export function isWebEnvironmentConnectedForMailbox(environmentId: EnvironmentId): boolean {
  return isEnvironmentConnectionHealthy(
    appAtomRegistry,
    environmentCatalog.stateAtom,
    environmentId,
  );
}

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

export function persistThreadViewsPatch(
  patch: {
    readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
    readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
  },
  options?: { readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined },
): boolean {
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
    const targets = persistWorkspacesToConnectedEnvironments(updated.workspaces, nowIso, options);
    if (targets.length > 0) {
      return true;
    }
    if (appAtomRegistry.get(environmentServerConfigsAtom).size === 0) {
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
      return true;
    }
    return false;
  }
  return webThreadViewsSync.persistPatch(patch, options);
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
): boolean {
  const current = readPersistedThreadViews();
  const next = setThreadsHiddenInView(current, viewId, threadKeys, hidden);
  if (next === current) return false;
  return persistThreadViewsPatch(
    { threadViews: next },
    { subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys(threadKeys) },
  );
}

export function setThreadPinnedInViewImperative(
  viewId: string,
  threadKey: string,
  pinned: boolean,
): boolean {
  const current = readPersistedThreadViews();
  const next = setThreadPinnedInView(current, viewId, threadKey, pinned);
  if (next === current) return false;
  return persistThreadViewsPatch(
    { threadViews: next },
    { subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys([threadKey]) },
  );
}

export function setThreadsPinnedInViewImperative(
  viewId: string,
  threadKeys: ReadonlyArray<string>,
  pinned: boolean,
): boolean {
  const current = readPersistedThreadViews();
  const next = setThreadsPinnedInView(current, viewId, threadKeys, pinned);
  if (next === current) return false;
  return persistThreadViewsPatch(
    { threadViews: next },
    { subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys(threadKeys) },
  );
}

export function reorderPinnedThreadsInViewImperative(
  viewId: string,
  orderedPinnedKeys: ReadonlyArray<string>,
): boolean {
  const current = readPersistedThreadViews();
  const next = reorderPinnedThreadsInView(current, viewId, orderedPinnedKeys);
  if (next === current) return false;
  return persistThreadViewsPatch(
    { threadViews: next },
    { subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys(orderedPinnedKeys) },
  );
}

export function setThreadGroupsInViewImperative(
  viewId: string,
  changes: ReadonlyArray<ThreadViewGroupChange>,
): boolean {
  const current = readPersistedThreadViews();
  const next = setThreadGroupsInView(current, viewId, changes);
  if (next === current) return false;
  return persistThreadViewsPatch(
    { threadViews: next },
    {
      subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys(
        changes.map((change) => change.threadKey),
      ),
    },
  );
}

export function editThreadGroupInViewImperative(
  viewId: string,
  groupId: string,
  nextGroup: ThreadGroup | null,
  loadedThreads: ReadonlyArray<Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">>,
): boolean {
  const current = readPersistedThreadViews();
  const next = editThreadGroupInView(current, viewId, groupId, nextGroup, loadedThreads);
  if (next === current) return false;
  return persistThreadViewsPatch({ threadViews: next });
}

export function clearMailboxViewSnoozeImperative(threadKey: string, viewId?: string): boolean {
  const current = readPersistedThreadViews();
  const next = clearMailboxViewSnooze(current, threadKey, viewId);
  if (next === current) return false;
  return persistThreadViewsPatch(
    { threadViews: next },
    { subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys([threadKey]) },
  );
}

export function snoozeThreadInMailboxViewImperative(
  viewId: string,
  thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
  snoozedAt = new Date().toISOString(),
  durationMs?: number,
): boolean {
  const current = readPersistedThreadViews();
  const next = snoozeThreadInMailboxView(current, viewId, thread, snoozedAt, durationMs);
  if (next === current) return false;
  return persistThreadViewsPatch(
    { threadViews: next },
    { subjectEnvironmentIds: [thread.environmentId] },
  );
}

export function clearMailboxDeferralImperative(threadKey: string): boolean {
  const currentDeferrals = readMailboxQueueDeferrals();
  const nextDeferrals = clearMailboxDeferral(currentDeferrals, threadKey);
  const currentViews = readPersistedThreadViews();
  const nextViews = clearMailboxViewSnooze(currentViews, threadKey);
  if (nextDeferrals === currentDeferrals && nextViews === currentViews) return false;
  return persistThreadViewsPatch(
    {
      ...(nextDeferrals !== currentDeferrals ? { mailboxQueueDeferrals: nextDeferrals } : {}),
      ...(nextViews !== currentViews ? { threadViews: nextViews } : {}),
    },
    { subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys([threadKey]) },
  );
}

export function deferMailboxThreadImperative(
  thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
  deferredAt = new Date().toISOString(),
  options?: DeferMailboxThreadOptions,
): boolean {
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
  return persistThreadViewsPatch(
    {
      mailboxQueueDeferrals: nextDeferrals,
      ...(nextViews !== currentViews ? { threadViews: nextViews } : {}),
    },
    { subjectEnvironmentIds: [thread.environmentId] },
  );
}

export function __resetLocalThreadViewsFallbackForTests(): void {
  localFallbackSnapshot = EMPTY_THREAD_VIEWS_LOCAL_FALLBACK;
  webThreadViewsSync.reset();
  __resetWebWorkspacesOptimisticOverlayForTests();
  emitFallbackChange();
  if (typeof window !== "undefined") {
    try {
      window.localStorage.removeItem(LOCAL_THREAD_VIEWS_STORAGE_KEY);
    } catch {
      // Ignore storage errors in tests.
    }
  }
}
