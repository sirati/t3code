import {
  AuthAccessReadScope,
  AuthSettingsWriteScope,
  DEFAULT_WORKSPACE_PROFILE,
  DEFAULT_WORKSPACE_PROFILE_ID,
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  normalizeWorkspaceProfiles,
  resolveWorkspaceProfile,
  type EnvironmentId,
  type ScopedThreadRef,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
  type ThreadId,
  type ThreadWorkspaceStateEntry,
} from "@t3tools/contracts";
import {
  createOptimisticSyncedSettingsOverlay,
  isEnvironmentConnectionHealthy,
  resolveOptimisticSyncedValue,
} from "@t3tools/client-runtime/state/optimistic-synced-settings";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import {
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  buildBulkThreadWorkspaceVisibilityEntries,
  buildThreadWorkspaceVisibilityEntries,
  buildWorkspaceSettingsPatchForEnvironment,
  canonicalWorkspaceProfilesSignature,
  createWorkspaceProfileEnvironmentAtoms,
  createWorkspaceProfilesConvergenceController,
  isMultiWorkspaceSnapshot,
  isSubthreadWithoutWorkspaceAffinity,
  nextWorkspacesUpdatedAt,
  registerActiveWorkspaceIdResolver,
  resolveActiveWorkspaceForEnvironment,
  resolveConvergedWorkspacesState,
  resolveThreadVisibleWorkspaceIds,
  shouldLabelArchiveEverywhere,
  type EnvironmentWorkspaceThreadStates,
  type ThreadWorkspaceVisibilityEntry,
  type WorkspaceSyncEnvironmentTarget,
  type WorkspaceSyncSource,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { AsyncResult, Atom } from "effect/reactivity";

import { environmentCatalog } from "../connection/catalog";
import { connectionAtomRuntime } from "../connection/runtime";
import {
  getClientSettings,
  subscribeClientSettings,
  updateClientSettings,
} from "../hooks/useSettings";
import { appAtomRegistry } from "../rpc/atomRegistry";
import { authEnvironment } from "./auth";
import { primaryEnvironmentIdAtom } from "./primaryEnvironment";
import {
  environmentServerConfigsAtom,
  primaryServerSettingsAtom,
  serverEnvironment,
} from "./server";
import { environmentSession, readEnvironmentScope, readEnvironmentScopeDenied } from "./session";
import { environmentThreadShells } from "./threads";

export const workspaceProfileEnvironment =
  createWorkspaceProfileEnvironmentAtoms(connectionAtomRuntime);

export const activeWorkspaceIdAtom = Atom.make((get) => {
  get.addFinalizer(
    subscribeClientSettings(() => get.setSelf(getClientSettings().activeWorkspaceId)),
  );
  return getClientSettings().activeWorkspaceId;
}).pipe(Atom.withLabel("web-active-workspace-id"));

export const activeWorkspaceIdByEnvironmentAtom = Atom.make((get) => {
  get.addFinalizer(
    subscribeClientSettings(() => get.setSelf(getClientSettings().activeWorkspaceIdByEnvironment)),
  );
  return getClientSettings().activeWorkspaceIdByEnvironment;
}).pipe(Atom.withLabel("web-active-workspace-id-by-environment"));

function collectWorkspaceSyncSources(
  serverConfigs: ReadonlyMap<
    EnvironmentId,
    {
      readonly settings: {
        readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
        readonly defaultWorkspaceId: T3WorkspaceProfileId;
        readonly workspacesUpdatedAt: string;
        readonly threadViews: T3WorkspaceProfile["threadViews"];
        readonly threadViewsUpdatedAt?: string | null | undefined;
        readonly mailboxQueueDeferrals: T3WorkspaceProfile["mailboxQueueDeferrals"];
        readonly mailboxQueueDeferralsUpdatedAt?: string | null | undefined;
      };
    }
  >,
  primaryEnvironmentId: EnvironmentId | null,
  primarySettings: {
    readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
    readonly defaultWorkspaceId: T3WorkspaceProfileId;
    readonly workspacesUpdatedAt: string;
    readonly threadViews: T3WorkspaceProfile["threadViews"];
    readonly threadViewsUpdatedAt?: string | null | undefined;
    readonly mailboxQueueDeferrals: T3WorkspaceProfile["mailboxQueueDeferrals"];
    readonly mailboxQueueDeferralsUpdatedAt?: string | null | undefined;
  },
): ReadonlyArray<WorkspaceSyncSource> {
  if (serverConfigs.size > 0) {
    return Array.from(serverConfigs.entries(), ([environmentId, config]) => ({
      environmentId,
      settings: config.settings,
    }));
  }
  if (primaryEnvironmentId !== null) {
    return [{ environmentId: primaryEnvironmentId, settings: primarySettings }];
  }
  return [];
}

/** True when any connected environment uses multiple or custom workspace profiles. */
export const isWebMultiWorkspaceModeAtom = Atom.make((get) => {
  const primaryEnvironmentId = get(primaryEnvironmentIdAtom);
  const serverConfigs = get(environmentServerConfigsAtom);
  const primarySettings = get(primaryServerSettingsAtom);
  const sources = collectWorkspaceSyncSources(serverConfigs, primaryEnvironmentId, primarySettings);
  return sources.some((source) => isMultiWorkspaceSnapshot(source.settings));
}).pipe(Atom.withLabel("web-is-multi-workspace-mode"));

export function isWebMultiWorkspaceMode(): boolean {
  return appAtomRegistry.get(isWebMultiWorkspaceModeAtom);
}

const sameWorkspacesValue = (
  left: ReadonlyArray<T3WorkspaceProfile>,
  right: ReadonlyArray<T3WorkspaceProfile>,
): boolean =>
  canonicalWorkspaceProfilesSignature(left) === canonicalWorkspaceProfilesSignature(right);

const webWorkspacesOptimisticOverlay = createOptimisticSyncedSettingsOverlay<
  ReadonlyArray<T3WorkspaceProfile>
>({
  registry: appAtomRegistry,
  connectionStateAtom: environmentCatalog.stateAtom,
  sameValue: sameWorkspacesValue,
  label: "web-optimistic-workspaces",
});

export function __resetWebWorkspacesOptimisticOverlayForTests(): void {
  webWorkspacesOptimisticOverlay.reset();
}

/**
 * Converged workspace profiles across ALL connected environments, paired with this device's
 * local `activeWorkspaceId` selection (never synced across devices).
 */
export const syncedWorkspacesStateAtom = Atom.make((get) => {
  const primaryEnvironmentId = get(primaryEnvironmentIdAtom);
  const serverConfigs = get(environmentServerConfigsAtom);
  const primarySettings = get(primaryServerSettingsAtom);
  const localActiveWorkspaceId = get(activeWorkspaceIdAtom);
  const activeMap = get(activeWorkspaceIdByEnvironmentAtom);

  const sources = collectWorkspaceSyncSources(serverConfigs, primaryEnvironmentId, primarySettings);
  const converged = resolveConvergedWorkspacesState(sources);
  const optimistic = resolveOptimisticSyncedValue(
    get(webWorkspacesOptimisticOverlay.entriesAtom),
    converged.workspaces,
    converged.workspacesUpdatedAt || null,
    sameWorkspacesValue,
  );
  const primaryConfig =
    primaryEnvironmentId !== null ? serverConfigs.get(primaryEnvironmentId) : undefined;
  const preferredDefault =
    primaryConfig?.settings.defaultWorkspaceId ??
    (serverConfigs.size > 0
      ? Array.from(serverConfigs.values())[0]?.settings.defaultWorkspaceId
      : primarySettings.defaultWorkspaceId) ??
    DEFAULT_WORKSPACE_PROFILE_ID;
  const normalized = normalizeWorkspaceProfiles(optimistic.value, preferredDefault);
  const primarySessionWorkspaceId =
    primaryEnvironmentId !== null
      ? (get(environmentSession.sessionStateValueAtom(primaryEnvironmentId))?.workspaceProfileId ??
        null)
      : null;
  const activeWorkspace = resolveActiveWorkspaceForEnvironment(
    { workspaces: normalized.workspaces, defaultWorkspaceId: normalized.defaultWorkspaceId },
    activeMap,
    primaryEnvironmentId,
    localActiveWorkspaceId,
    primarySessionWorkspaceId,
  );
  return {
    environmentId:
      primaryEnvironmentId ??
      (serverConfigs.size > 0 ? Array.from(serverConfigs.keys())[0]! : null),
    hasConnectedServer: serverConfigs.size > 0 || primaryEnvironmentId !== null,
    workspaces: normalized.workspaces,
    workspacesUpdatedAt: optimistic.updatedAt ?? converged.workspacesUpdatedAt,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    activeWorkspace,
  };
}).pipe(Atom.withLabel("web-synced-workspaces-state"));

export const primaryWorkspacesStateAtom = syncedWorkspacesStateAtom;

export function readActiveWorkspaceForEnvironment(
  environmentId: EnvironmentId | null | undefined,
): T3WorkspaceProfile {
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  const clientSettings = getClientSettings();
  const serverConfig = environmentId
    ? appAtomRegistry.get(environmentServerConfigsAtom).get(environmentId)
    : undefined;
  const defaultWorkspaceId = serverConfig?.settings.defaultWorkspaceId ?? synced.defaultWorkspaceId;
  const targetEnvId = environmentId ?? synced.environmentId;
  const sessionWorkspaceId =
    targetEnvId !== null
      ? (appAtomRegistry.get(environmentSession.sessionStateValueAtom(targetEnvId))
          ?.workspaceProfileId ?? null)
      : null;
  return resolveActiveWorkspaceForEnvironment(
    { workspaces: synced.workspaces, defaultWorkspaceId },
    clientSettings.activeWorkspaceIdByEnvironment,
    targetEnvId,
    clientSettings.activeWorkspaceId,
    sessionWorkspaceId,
  );
}

export function readPrimaryActiveWorkspace(): T3WorkspaceProfile {
  return appAtomRegistry.get(syncedWorkspacesStateAtom).activeWorkspace;
}

/**
 * Switches the active workspace locally on this device only (never synced to other devices).
 */
export function selectActiveWorkspaceForEnvironment(
  workspaceId: T3WorkspaceProfileId,
  environmentId?: EnvironmentId | null,
): Promise<void> {
  const clientSettings = getClientSettings();
  const targetEnvId = environmentId ?? appAtomRegistry.get(primaryEnvironmentIdAtom);
  const currentMap = clientSettings.activeWorkspaceIdByEnvironment;
  if (
    clientSettings.activeWorkspaceId === workspaceId &&
    (!targetEnvId || currentMap[targetEnvId] === workspaceId)
  ) {
    return Promise.resolve();
  }
  return updateClientSettings({
    activeWorkspaceId: workspaceId,
    ...(targetEnvId
      ? {
          activeWorkspaceIdByEnvironment: {
            ...currentMap,
            [targetEnvId]: workspaceId,
          },
        }
      : {}),
  });
}

/** Returns every connected environment whose server config is loaded and not denied settings write. */
export function readConnectedWritableEnvironmentIds(): ReadonlyArray<EnvironmentId> {
  const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
  const primaryEnvId = appAtomRegistry.get(primaryEnvironmentIdAtom);
  const candidateIds =
    serverConfigs.size > 0
      ? Array.from(serverConfigs.keys())
      : primaryEnvId !== null
        ? [primaryEnvId]
        : [];
  const writable: EnvironmentId[] = [];
  for (const environmentId of candidateIds) {
    if (
      !isEnvironmentConnectionHealthy(appAtomRegistry, environmentCatalog.stateAtom, environmentId)
    ) {
      continue;
    }
    if (readEnvironmentScope(environmentId, AuthSettingsWriteScope)) {
      writable.push(environmentId);
    } else if (!readEnvironmentScopeDenied(environmentId, AuthSettingsWriteScope)) {
      // Allow single-env test harnesses where session scope atoms are not seeded, while still
      // skipping any environment that explicitly denied AuthSettingsWriteScope.
      const sessionResult = appAtomRegistry.get(environmentSession.sessionStateAtom(environmentId));
      if (AsyncResult.isInitial(sessionResult)) {
        writable.push(environmentId);
      }
    }
  }
  return writable;
}

/**
 * Persists the updated workspace list (including all per-workspace views/pins/groups/deferrals)
 * with a monotonic `workspacesUpdatedAt` timestamp to ALL connected writable environments,
 * applying immediately through the optimistic overlay and rolling back on connection drop or error.
 */
export function persistWorkspacesToConnectedEnvironments(
  nextWorkspaces: ReadonlyArray<T3WorkspaceProfile>,
  nowIso = new Date().toISOString(),
  options?: { readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined },
): ReadonlyArray<EnvironmentId> {
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  const nextUpdatedAt = nextWorkspacesUpdatedAt(synced.workspacesUpdatedAt, nowIso);
  const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
  const primarySettings = appAtomRegistry.get(primaryServerSettingsAtom);
  const targetIds = readConnectedWritableEnvironmentIds();
  const plan = webWorkspacesOptimisticOverlay.planTargets({
    targetEnvironmentIds: targetIds,
    subjectEnvironmentIds: options?.subjectEnvironmentIds,
  });
  if (plan === null) {
    return [];
  }
  const normalized = normalizeWorkspaceProfiles(nextWorkspaces, synced.defaultWorkspaceId);
  const entryId = webWorkspacesOptimisticOverlay.begin({
    value: normalized.workspaces,
    revisionAt: nextUpdatedAt,
    plan,
  });
  const activeTargets = [...plan.targets.keys()];
  for (const environmentId of activeTargets) {
    const envSettings = serverConfigs.get(environmentId)?.settings ?? primarySettings;
    const patch = buildWorkspaceSettingsPatchForEnvironment(
      envSettings,
      normalized.workspaces,
      nextUpdatedAt,
    );
    void runAtomCommand(
      appAtomRegistry,
      serverEnvironment.updateSettings,
      {
        environmentId,
        input: { patch },
      },
      { reportFailure: false },
    ).then(
      (result) =>
        webWorkspacesOptimisticOverlay.settleTarget(
          entryId,
          environmentId,
          result._tag === "Success",
        ),
      () => webWorkspacesOptimisticOverlay.settleTarget(entryId, environmentId, false),
    );
  }
  return activeTargets;
}

/**
 * Continuously converges workspaces and per-workspace views/pins/groups/deferrals across ALL
 * connected writable environments using `workspacesUpdatedAt` (newest wins, lagging envs catch up).
 */
export function startWorkspaceProfilesSync(): () => void {
  const controller = createWorkspaceProfilesConvergenceController({
    readEnvironments: (): ReadonlyArray<WorkspaceSyncEnvironmentTarget> => {
      if (!isWebMultiWorkspaceMode()) return [];
      const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
      return Array.from(serverConfigs.entries(), ([environmentId, config]) => ({
        environmentId,
        writable: readEnvironmentScope(environmentId, AuthSettingsWriteScope),
        settings: config.settings,
      }));
    },
    applyWrite: async (write) => {
      const result = await runAtomCommand(
        appAtomRegistry,
        serverEnvironment.updateSettings,
        {
          environmentId: write.environmentId,
          input: { patch: write.patch },
        },
        { reportFailure: false },
      );
      return result._tag === "Success";
    },
  });

  const sessionUnsubscribes = new Map<EnvironmentId, () => void>();
  const accessUnsubscribes = new Map<EnvironmentId, () => void>();
  const lastObservedSessionWorkspaceByEnv = new Map<EnvironmentId, T3WorkspaceProfileId | null>();

  const observeSessionWorkspace = (
    envId: EnvironmentId,
    observed: T3WorkspaceProfileId | null | undefined,
  ) => {
    if (observed === undefined) return;
    if (!lastObservedSessionWorkspaceByEnv.has(envId)) {
      lastObservedSessionWorkspaceByEnv.set(envId, observed);
      return;
    }
    const previous = lastObservedSessionWorkspaceByEnv.get(envId) ?? null;
    if (previous === observed) return;
    lastObservedSessionWorkspaceByEnv.set(envId, observed);
    if (observed === null) return;
    const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
    if (synced.workspaces.some((workspace) => workspace.id === observed)) {
      void selectActiveWorkspaceForEnvironment(observed, envId);
    }
  };

  const syncAccessWatcher = (envId: EnvironmentId) => {
    const canReadAccess = readEnvironmentScope(envId, AuthAccessReadScope);
    if (!canReadAccess) {
      const existing = accessUnsubscribes.get(envId);
      if (existing) {
        existing();
        accessUnsubscribes.delete(envId);
      }
      return;
    }
    if (accessUnsubscribes.has(envId)) return;
    const atom = authEnvironment.accessChanges({ environmentId: envId, input: null });
    const checkAccess = () => {
      const result = appAtomRegistry.get(atom);
      const event = AsyncResult.getOrElse(result, () => null);
      if (event?.type !== "snapshot") return;
      const current = event.payload.clientSessions.find((session) => session.current);
      if (current !== undefined) {
        observeSessionWorkspace(envId, current.workspaceProfileId);
      }
    };
    accessUnsubscribes.set(envId, appAtomRegistry.subscribe(atom, checkAccess));
    checkAccess();
  };

  const syncSessionWatchers = () => {
    const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
    const primaryEnvironmentId = appAtomRegistry.get(primaryEnvironmentIdAtom);
    const primarySettings = appAtomRegistry.get(primaryServerSettingsAtom);
    const sources = collectWorkspaceSyncSources(
      serverConfigs,
      primaryEnvironmentId,
      primarySettings,
    );
    const converged = resolveConvergedWorkspacesState(sources);
    webWorkspacesOptimisticOverlay.pruneConfirmed(
      converged.workspaces,
      converged.workspacesUpdatedAt || null,
    );
    const activeIds = new Set(serverConfigs.keys());
    for (const [envId, unsub] of sessionUnsubscribes) {
      if (!activeIds.has(envId)) {
        unsub();
        sessionUnsubscribes.delete(envId);
        lastObservedSessionWorkspaceByEnv.delete(envId);
      }
    }
    for (const [envId, unsub] of accessUnsubscribes) {
      if (!activeIds.has(envId)) {
        unsub();
        accessUnsubscribes.delete(envId);
      }
    }
    for (const envId of activeIds) {
      if (sessionUnsubscribes.has(envId)) continue;
      const sessionAtom = environmentSession.sessionStateAtom(envId);
      const onSessionUpdate = () => {
        const state = AsyncResult.getOrElse(appAtomRegistry.get(sessionAtom), () => null);
        if (state?.authenticated) {
          observeSessionWorkspace(envId, state.workspaceProfileId);
        }
        syncAccessWatcher(envId);
        controller.sync();
      };
      sessionUnsubscribes.set(envId, appAtomRegistry.subscribe(sessionAtom, onSessionUpdate));
      onSessionUpdate();
    }
    controller.sync();
  };

  const unsubscribes = [
    appAtomRegistry.subscribe(environmentServerConfigsAtom, syncSessionWatchers),
    appAtomRegistry.subscribe(environmentCatalog.catalogValueAtom, syncSessionWatchers),
  ];
  syncSessionWatchers();

  return () => {
    controller.dispose();
    for (const unsub of unsubscribes) unsub();
    for (const unsub of sessionUnsubscribes.values()) unsub();
    sessionUnsubscribes.clear();
    for (const unsub of accessUnsubscribes.values()) unsub();
    accessUnsubscribes.clear();
    lastObservedSessionWorkspaceByEnv.clear();
  };
}

export function readEnvironmentWorkspaceThreadStates(
  environmentId: EnvironmentId,
): EnvironmentWorkspaceThreadStates {
  return appAtomRegistry.get(workspaceProfileEnvironment.statesAtom(environmentId));
}

export function getThreadStatesForThread(
  statesByEnvironment: ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>,
  environmentId: EnvironmentId,
  threadId: ThreadId,
): ReadonlyArray<ThreadWorkspaceStateEntry> {
  return (
    statesByEnvironment.get(environmentId)?.statesByThreadId.get(threadId) ??
    EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES.statesByThreadId.get(threadId) ??
    []
  );
}

export type ThreadWorkspaceMenuEntry = ThreadWorkspaceVisibilityEntry;

export function readThreadVisibleWorkspaceIds(
  threadRef: ScopedThreadRef,
  archivedAt?: string | null,
): ReadonlySet<T3WorkspaceProfileId> {
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  const serverConfig = appAtomRegistry
    .get(environmentServerConfigsAtom)
    .get(threadRef.environmentId);
  const normalized = normalizeWorkspaceProfiles(
    synced.workspaces.length > 0
      ? synced.workspaces
      : (serverConfig?.settings.workspaces ?? [DEFAULT_WORKSPACE_PROFILE]),
    serverConfig?.settings.defaultWorkspaceId ?? DEFAULT_WORKSPACE_PROFILE_ID,
  );
  const statesForEnv = readEnvironmentWorkspaceThreadStates(threadRef.environmentId);
  const statesForThread = statesForEnv.statesByThreadId.get(threadRef.threadId) ?? [];
  return resolveThreadVisibleWorkspaceIds({
    workspaces: normalized.workspaces,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    statesForThread,
    archivedAt: archivedAt ?? null,
  });
}

/**
 * Reads the concrete workspace visibility entries for the "Show in workspace" thread context menu.
 * Returns an empty array when only a single concrete workspace exists.
 */
export function readThreadWorkspaceMenuEntries(
  threadRef: ScopedThreadRef,
  archivedAt?: string | null,
): ReadonlyArray<ThreadWorkspaceMenuEntry> {
  const shell = appAtomRegistry.get(environmentThreadShells.threadShellAtom(threadRef));
  if (shell !== null && isSubthreadWithoutWorkspaceAffinity(shell)) {
    return [];
  }
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  const serverConfig = appAtomRegistry
    .get(environmentServerConfigsAtom)
    .get(threadRef.environmentId);
  const normalized = normalizeWorkspaceProfiles(
    synced.workspaces.length > 0
      ? synced.workspaces
      : (serverConfig?.settings.workspaces ?? [DEFAULT_WORKSPACE_PROFILE]),
    serverConfig?.settings.defaultWorkspaceId ?? DEFAULT_WORKSPACE_PROFILE_ID,
  );
  const statesForEnv = readEnvironmentWorkspaceThreadStates(threadRef.environmentId);
  const statesForThread = statesForEnv.statesByThreadId.get(threadRef.threadId) ?? [];
  return buildThreadWorkspaceVisibilityEntries({
    workspaces: normalized.workspaces,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    statesForThread,
    archivedAt: archivedAt ?? null,
  });
}

/**
 * Reads the concrete workspace visibility entries for multi-selected threads in "Show in workspace".
 * Returns an empty array when only a single concrete workspace exists or no threads are selected.
 */
export function readBulkThreadWorkspaceMenuEntries(
  threads: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly id: ThreadId;
    readonly archivedAt?: string | null;
  }>,
): ReadonlyArray<ThreadWorkspaceMenuEntry> {
  if (threads.length === 0) return [];
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  const firstEnvConfig = appAtomRegistry
    .get(environmentServerConfigsAtom)
    .get(threads[0]!.environmentId);
  const normalized = normalizeWorkspaceProfiles(
    synced.workspaces.length > 0
      ? synced.workspaces
      : (firstEnvConfig?.settings.workspaces ?? [DEFAULT_WORKSPACE_PROFILE]),
    firstEnvConfig?.settings.defaultWorkspaceId ?? DEFAULT_WORKSPACE_PROFILE_ID,
  );
  return buildBulkThreadWorkspaceVisibilityEntries({
    workspaces: normalized.workspaces,
    targets: threads.map((thread) => ({
      visibleWorkspaceIds: readThreadVisibleWorkspaceIds(
        { environmentId: thread.environmentId, threadId: thread.id },
        thread.archivedAt,
      ),
    })),
  });
}

/**
 * True when archiving this thread should display `"Archive everywhere"` because it is still active
 * in at least one other concrete workspace.
 */
export function readShouldLabelArchiveEverywhere(
  threadRef: ScopedThreadRef,
  archivedAt?: string | null,
  settledOverride?: "settled" | "active" | null,
): boolean {
  const shell = appAtomRegistry.get(environmentThreadShells.threadShellAtom(threadRef));
  if (shell !== null && isSubthreadWithoutWorkspaceAffinity(shell)) {
    return false;
  }
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  const serverConfig = appAtomRegistry
    .get(environmentServerConfigsAtom)
    .get(threadRef.environmentId);
  const normalized = normalizeWorkspaceProfiles(
    synced.workspaces.length > 0
      ? synced.workspaces
      : (serverConfig?.settings.workspaces ?? [DEFAULT_WORKSPACE_PROFILE]),
    serverConfig?.settings.defaultWorkspaceId ?? DEFAULT_WORKSPACE_PROFILE_ID,
  );
  const activeWorkspace = readActiveWorkspaceForEnvironment(threadRef.environmentId);
  const statesForEnv = readEnvironmentWorkspaceThreadStates(threadRef.environmentId);
  const statesForThread = statesForEnv.statesByThreadId.get(threadRef.threadId) ?? [];
  return shouldLabelArchiveEverywhere({
    activeWorkspaceId: activeWorkspace.id,
    workspaces: normalized.workspaces,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    statesForThread,
    statesLoaded: statesForEnv.loaded,
    threadArchivedAt: archivedAt ?? null,
    threadSettledOverride: settledOverride ?? null,
  });
}

export function setThreadWorkspaceVisibilityImperative(
  threadRef: ScopedThreadRef,
  workspaceId: T3WorkspaceProfileId,
  visible: boolean,
  options?: { readonly sentFromWorkspaceId?: T3WorkspaceProfileId | null | undefined },
) {
  return runAtomCommand(
    appAtomRegistry,
    workspaceProfileEnvironment.setThreadVisibility,
    {
      environmentId: threadRef.environmentId,
      input: {
        threadId: threadRef.threadId,
        workspaceId,
        visible,
        ...(options?.sentFromWorkspaceId !== undefined
          ? { sentFromWorkspaceId: options.sentFromWorkspaceId }
          : {}),
      },
    },
    { reportFailure: false },
  );
}

// Register active workspace resolver once so all client-runtime commands carry this device's active workspaceProfileId.
registerActiveWorkspaceIdResolver((environmentId) => {
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  const config = appAtomRegistry.get(environmentServerConfigsAtom).get(environmentId);
  const workspaces =
    synced.workspaces.length > 0
      ? synced.workspaces
      : (config?.settings.workspaces ?? [DEFAULT_WORKSPACE_PROFILE]);
  const defaultWorkspaceId = config?.settings.defaultWorkspaceId ?? synced.defaultWorkspaceId;
  const clientSettings = getClientSettings();
  const sessionWorkspaceId =
    appAtomRegistry.get(environmentSession.sessionStateValueAtom(environmentId))
      ?.workspaceProfileId ?? null;
  const preferred =
    clientSettings.activeWorkspaceId ??
    clientSettings.activeWorkspaceIdByEnvironment[environmentId] ??
    sessionWorkspaceId;
  if (
    getConcreteWorkspaceProfiles(workspaces).length <= 1 &&
    !isEverythingWorkspaceId(preferred) &&
    !isEverythingWorkspaceId(defaultWorkspaceId)
  ) {
    return defaultWorkspaceId;
  }
  return resolveWorkspaceProfile(workspaces, preferred, defaultWorkspaceId).id;
});
