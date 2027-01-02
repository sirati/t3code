import { AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import { IsoDateTime, type EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_THREAD_VIEW_ID,
  type MailboxQueueDeferral,
  MailboxQueueDeferrals,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  SyncedSettingUpdatedAt,
  type ThreadView,
  ThreadViews,
} from "@t3tools/contracts/threadViews";
import {
  clearMailboxDeferral,
  clearMailboxViewSnooze,
  resolveActiveThreadView,
  setThreadGroupsInView,
  setThreadPinnedInView,
  type ThreadViewGroupChange,
} from "@t3tools/client-runtime/state/thread-list";
import {
  isEnvironmentConnectionHealthy,
  subjectEnvironmentIdsFromThreadKeys,
} from "@t3tools/client-runtime/state/optimistic-synced-settings";
import {
  createThreadViewsSyncRuntime,
  EMPTY_THREAD_VIEWS_LOCAL_FALLBACK,
  sameData,
  type ThreadViewsSyncLocalFallback,
} from "@t3tools/client-runtime/state/thread-views-sync";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { updateWorkspaceProfileInSettings } from "@t3tools/client-runtime/state/workspace-profiles";
import * as Effect from "effect/Effect";
import * as Atom from "effect/reactivity/Atom";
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

interface LocalThreadViewsFallbackInput {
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

const webLocalFallbackAtom = Atom.make((get) => {
  get.addFinalizer(subscribeLocalThreadViewsFallback(() => get.setSelf(localFallbackSnapshot)));
  return localFallbackSnapshot;
}).pipe(Atom.withEquality(sameData), Atom.withLabel("web-local-thread-views-fallback"));

const webThreadViewsSync = createThreadViewsSyncRuntime({
  labelPrefix: "web",
  registry: appAtomRegistry,
  serverConfigsAtom: environmentServerConfigsAtom,
  connectionStateAtom: environmentCatalog.stateAtom,
  canWriteSettingsAtom: defaultCanWriteSettingsAtom,
  primaryEnvironmentIdAtom,
  localFallbackAtom: webLocalFallbackAtom,
  writeLocalFallback: (next) => writeLocalThreadViewsFallback(next),
  subscribeExtraSources: (run) => [subscribeLocalThreadViewsFallback(run)],
  sendUpdateSettings: (environmentId, patch, label) =>
    runAtomCommand(
      appAtomRegistry,
      serverEnvironment.updateSettings,
      { environmentId, input: { patch } },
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

export const effectiveThreadViewsStateAtom = Atom.make((get) => {
  if (get(isWebMultiWorkspaceModeAtom)) {
    const synced = get(syncedWorkspacesStateAtom);
    return {
      threadViews: synced.activeWorkspace.threadViews,
      mailboxQueueDeferrals: synced.activeWorkspace.mailboxQueueDeferrals,
    };
  }
  const converged = get(webThreadViewsSync.convergedStateAtom);
  return {
    threadViews: converged.threadViews,
    mailboxQueueDeferrals: converged.mailboxQueueDeferrals,
  };
}).pipe(Atom.withEquality(sameData), Atom.withLabel("web-effective-thread-views"));

function readPersistedThreadViews(): ReadonlyArray<ThreadView> {
  return appAtomRegistry.get(effectiveThreadViewsStateAtom).threadViews;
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

function readMailboxQueueDeferrals(): ReadonlyArray<MailboxQueueDeferral> {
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
      writeLocalThreadViewsFallback({
        threadViews:
          patch.threadViews !== undefined
            ? normalizeThreadViews(patch.threadViews)
            : localFallbackSnapshot.threadViews,
        threadViewsUpdatedAt:
          patch.threadViews !== undefined ? nowIso : localFallbackSnapshot.threadViewsUpdatedAt,
        mailboxQueueDeferrals:
          patch.mailboxQueueDeferrals !== undefined
            ? normalizeMailboxQueueDeferrals(patch.mailboxQueueDeferrals)
            : localFallbackSnapshot.mailboxQueueDeferrals,
        mailboxQueueDeferralsUpdatedAt:
          patch.mailboxQueueDeferrals !== undefined
            ? nowIso
            : localFallbackSnapshot.mailboxQueueDeferralsUpdatedAt,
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
