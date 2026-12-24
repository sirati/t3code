import { RegistryContext, useAtomValue } from "@effect/atom-react";
import {
  AuthAccessReadScope,
  AuthSettingsWriteScope,
  DEFAULT_WORKSPACE_PROFILE,
  DEFAULT_WORKSPACE_PROFILE_ID,
  createWorkspaceProfileId,
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  normalizeWorkspaceProfiles,
  resolveWorkspaceProfile,
  sanitizeWorkspaceProfileName,
  type EnvironmentId,
  type ScopedThreadRef,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
  type ThreadId,
  type ThreadWorkspaceStateEntry,
  type WorkspaceProfileDeleteUnsettledThreadsAction,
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
  canDeleteWorkspaceProfile,
  canonicalWorkspaceProfilesSignature,
  countUnsettledThreadsInWorkspace,
  createWorkspaceProfileEnvironmentAtoms,
  createWorkspaceProfilesConvergenceController,
  isMultiWorkspaceSnapshot,
  isSubthreadWithoutWorkspaceAffinity,
  isThreadSeenByWorkspace,
  isThreadVisibleInWorkspace,
  nextWorkspacesUpdatedAt,
  projectThreadShellForWorkspace,
  registerActiveWorkspaceIdResolver,
  resolveConvergedWorkspacesState,
  resolveThreadOriginWorkspace,
  resolveThreadRowSentFromLabel,
  resolveThreadVisibleWorkspaceIds,
  resolveThreadWorkspacePlacement,
  resolveWorkspaceAffinityOwner,
  shouldLabelArchiveEverywhere,
  type EnvironmentWorkspaceThreadStates,
  type ProjectableWorkspaceThreadShell,
  type ThreadWorkspacePlacement,
  type ThreadWorkspaceVisibilityEntry,
  type WorkspaceAffinityThreadNode,
  type WorkspaceSyncEnvironmentTarget,
  type WorkspaceSyncSettingsSnapshot,
  type WorkspaceSyncSource,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { AsyncResult, Atom } from "effect/reactivity";
import { type M, mSource } from "gt-react-native";
import { useContext } from "react";

import { environmentCatalog } from "../connection/catalog";
import { connectionAtomRuntime } from "../connection/runtime";
import type { Preferences } from "../persistence/mobile-preferences";
import { appAtomRegistry } from "./atom-registry";
import { authEnvironment } from "./auth";
import { mobilePreferencesAtom, saveMobilePreferences } from "./preferences";
import { connectedEnvironmentIdsAtom } from "./presentation";
import { environmentServerConfigsAtom, serverEnvironment } from "./server";
import { environmentSession, readEnvironmentScope, readEnvironmentScopeDenied } from "./session";
import { environmentThreadShells } from "./threads";
import { useAtomCommand } from "./use-atom-command";
import {
  createMobileSessionWorkspaceSyncRuntime,
  resolveMobileActiveWorkspace,
} from "./workspaceProfilesSyncRuntime";

export const workspaceProfileEnvironment =
  createWorkspaceProfileEnvironmentAtoms(connectionAtomRuntime);

function localFallbackFromPreferences(
  preferences: Preferences,
): WorkspaceSyncSettingsSnapshot | null {
  if (
    preferences.localWorkspaces === undefined &&
    preferences.localThreadViews === undefined &&
    preferences.localMailboxQueueDeferrals === undefined
  ) {
    return null;
  }
  return {
    workspaces: preferences.localWorkspaces,
    defaultWorkspaceId: DEFAULT_WORKSPACE_PROFILE_ID,
    workspacesUpdatedAt: preferences.localWorkspacesUpdatedAt ?? "",
    threadViews: preferences.localThreadViews,
    threadViewsUpdatedAt: preferences.localThreadViewsUpdatedAt,
    mailboxQueueDeferrals: preferences.localMailboxQueueDeferrals,
    mailboxQueueDeferralsUpdatedAt: preferences.localMailboxQueueDeferralsUpdatedAt,
  };
}

/** True when any connected environment or local cache uses multiple or custom workspace profiles. */
export const isMobileMultiWorkspaceModeAtom = Atom.make((get) => {
  const preferencesResult = get(mobilePreferencesAtom);
  const preferences: Preferences = AsyncResult.isSuccess(preferencesResult)
    ? preferencesResult.value
    : {};
  const serverConfigs = get(environmentServerConfigsAtom);
  for (const config of serverConfigs.values()) {
    if (isMultiWorkspaceSnapshot(config.settings)) return true;
  }
  const localFallback = localFallbackFromPreferences(preferences);
  return localFallback !== null && isMultiWorkspaceSnapshot(localFallback);
}).pipe(Atom.withLabel("mobile:is-multi-workspace-mode"));

export function isMobileMultiWorkspaceMode(): boolean {
  return appAtomRegistry.get(isMobileMultiWorkspaceModeAtom);
}

const sameWorkspacesValue = (
  left: ReadonlyArray<T3WorkspaceProfile>,
  right: ReadonlyArray<T3WorkspaceProfile>,
): boolean =>
  canonicalWorkspaceProfilesSignature(left) === canonicalWorkspaceProfilesSignature(right);

const mobileWorkspacesOptimisticOverlay = createOptimisticSyncedSettingsOverlay<
  ReadonlyArray<T3WorkspaceProfile>
>({
  registry: appAtomRegistry,
  connectionStateAtom: environmentCatalog.stateAtom,
  sameValue: sameWorkspacesValue,
  label: "mobile:optimistic-workspaces",
});

export function __resetMobileWorkspacesOptimisticOverlayForTests(): void {
  mobileWorkspacesOptimisticOverlay.reset();
}

/**
 * Converged workspace profiles across ALL connected environments + local offline cache,
 * paired with this mobile device's local `activeWorkspaceId` selection (never synced across devices).
 */
export const syncedMobileWorkspacesStateAtom = Atom.make((get) => {
  const preferencesResult = get(mobilePreferencesAtom);
  const preferences: Preferences = AsyncResult.isSuccess(preferencesResult)
    ? preferencesResult.value
    : {};
  const serverConfigs = get(environmentServerConfigsAtom);
  const sources: WorkspaceSyncSource[] = Array.from(
    serverConfigs.entries(),
    ([environmentId, config]) => ({
      environmentId,
      settings: config.settings,
    }),
  );
  const localFallback = localFallbackFromPreferences(preferences);
  if (localFallback !== null) {
    sources.push({ environmentId: null, settings: localFallback });
  }
  const converged = resolveConvergedWorkspacesState(sources);
  const optimistic = resolveOptimisticSyncedValue(
    get(mobileWorkspacesOptimisticOverlay.entriesAtom),
    converged.workspaces,
    converged.workspacesUpdatedAt || null,
    sameWorkspacesValue,
  );
  const preferredDefault =
    (serverConfigs.size > 0
      ? Array.from(serverConfigs.values())[0]?.settings.defaultWorkspaceId
      : undefined) ?? DEFAULT_WORKSPACE_PROFILE_ID;
  const normalized = normalizeWorkspaceProfiles(optimistic.value, preferredDefault);
  const activeWorkspace = resolveMobileActiveWorkspace({
    workspaces: normalized.workspaces,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    activeWorkspaceId: preferences.activeWorkspaceId,
    sessionWorkspaceProfileIds: Array.from(
      serverConfigs.keys(),
      (environmentId) =>
        get(environmentSession.sessionStateValueAtom(environmentId))?.workspaceProfileId ?? null,
    ),
  });
  return {
    hasConnectedServer: serverConfigs.size > 0,
    workspaces: normalized.workspaces,
    workspacesUpdatedAt: optimistic.updatedAt ?? converged.workspacesUpdatedAt,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    activeWorkspace,
  };
}).pipe(Atom.withLabel("mobile:synced-workspaces-state"));

const mobileWorkspaceThreadStatesMapAtom = Atom.family((key: string) => {
  const environmentIds = JSON.parse(key) as ReadonlyArray<EnvironmentId>;
  return Atom.make((get) => {
    const map = new Map<EnvironmentId, EnvironmentWorkspaceThreadStates>();
    for (const environmentId of environmentIds) {
      map.set(environmentId, get(workspaceProfileEnvironment.statesAtom(environmentId)));
    }
    return map as ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>;
  }).pipe(Atom.withLabel(`mobile:workspace-thread-states-map:${key}`));
});

export function useMobileWorkspaces() {
  const registry = useContext(RegistryContext);
  const synced = useAtomValue(syncedMobileWorkspacesStateAtom);
  const environmentIds = useAtomValue(connectedEnvironmentIdsAtom);
  const serverConfigs = useAtomValue(environmentServerConfigsAtom);
  const statesByEnvironment = useAtomValue(
    mobileWorkspaceThreadStatesMapAtom(JSON.stringify(environmentIds)),
  );
  const createWorkspaceCmd = useAtomCommand(workspaceProfileEnvironment.createWorkspace, {
    reportFailure: false,
  });
  const renameWorkspaceCmd = useAtomCommand(workspaceProfileEnvironment.renameWorkspace, {
    reportFailure: false,
  });
  const deleteWorkspaceCmd = useAtomCommand(workspaceProfileEnvironment.deleteWorkspace, {
    reportFailure: false,
  });
  const setDefaultWorkspaceCmd = useAtomCommand(workspaceProfileEnvironment.setDefaultWorkspace, {
    reportFailure: false,
  });
  const setThreadVisibilityCmd = useAtomCommand(workspaceProfileEnvironment.setThreadVisibility, {
    reportFailure: false,
  });

  const resolveEnvContext = (environmentId: EnvironmentId) => {
    const envSettings = serverConfigs.get(environmentId)?.settings;
    const normalizedEnv = normalizeWorkspaceProfiles(
      synced.workspaces.length > 0 ? synced.workspaces : envSettings?.workspaces,
      envSettings?.defaultWorkspaceId ?? synced.defaultWorkspaceId,
    );
    const statesForEnv =
      statesByEnvironment.get(environmentId) ?? EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES;
    return {
      workspaces: normalizedEnv.workspaces,
      defaultWorkspaceId: normalizedEnv.defaultWorkspaceId,
      statesForEnv,
    };
  };

  const resolveMutationTargets = (explicitEnvId?: EnvironmentId): ReadonlyArray<EnvironmentId> => {
    if (explicitEnvId) return [explicitEnvId];
    return readConnectedWritableEnvironmentIds();
  };

  const lookupThreadShell = (ref: {
    readonly environmentId?: EnvironmentId | undefined;
    readonly threadId: ThreadId;
  }): WorkspaceAffinityThreadNode | null => {
    if (ref.environmentId === undefined) return null;
    return registry.get(
      environmentThreadShells.threadShellAtom({
        environmentId: ref.environmentId,
        threadId: ref.threadId,
      }),
    );
  };

  const resolveAffinity = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    > & {
      readonly archivedAt?: string | null | undefined;
      readonly settledOverride?: "settled" | "active" | null | undefined;
    },
  ) =>
    resolveWorkspaceAffinityOwner(thread, {
      findThread: lookupThreadShell,
      hasStatesForThread: (ref) =>
        ref.environmentId !== undefined &&
        (statesByEnvironment.get(ref.environmentId)?.statesByThreadId.get(ref.threadId)?.length ??
          0) > 0,
    });

  const resolveAffinityThreadRef = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ): ScopedThreadRef => {
    const owner = resolveAffinity(thread);
    return {
      environmentId: owner.environmentId ?? thread.environmentId,
      threadId: owner.threadId,
    };
  };

  const getEnvironmentDefaultWorkspaceId = (environmentId: EnvironmentId): T3WorkspaceProfileId =>
    resolveEnvContext(environmentId).defaultWorkspaceId;

  const getThreadStates = (
    environmentId: EnvironmentId,
    threadId: ThreadId,
  ): ReadonlyArray<ThreadWorkspaceStateEntry> => {
    const shell = lookupThreadShell({ environmentId, threadId });
    if (shell !== null) {
      const owner = resolveAffinity({
        environmentId,
        id: threadId,
        lineage: shell.lineage,
        delegatedFrom: shell.delegatedFrom,
      });
      const ownerEnvId = owner.environmentId ?? environmentId;
      return statesByEnvironment.get(ownerEnvId)?.statesByThreadId.get(owner.threadId) ?? [];
    }
    return statesByEnvironment.get(environmentId)?.statesByThreadId.get(threadId) ?? [];
  };

  const isThreadSeenByActiveWorkspace = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ): boolean => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { defaultWorkspaceId, statesForEnv } = resolveEnvContext(ownerEnvId);
    return isThreadSeenByWorkspace({
      workspaceId: synced.activeWorkspace.id,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      statesLoaded: statesForEnv.loaded,
    });
  };

  const isThreadVisibleInActiveWorkspace = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
    >,
  ): boolean => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(ownerEnvId);
    return isThreadVisibleInWorkspace({
      workspaceId: synced.activeWorkspace.id,
      defaultWorkspaceId,
      workspaces,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      archivedAt: owner.isSubthread ? (owner.ownerThread?.archivedAt ?? null) : thread.archivedAt,
      statesLoaded: statesForEnv.loaded,
    });
  };

  const getThreadPlacement = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "settledOverride" | "lineage" | "delegatedFrom"
    >,
  ): ThreadWorkspacePlacement => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(ownerEnvId);
    return resolveThreadWorkspacePlacement({
      activeWorkspaceId: synced.activeWorkspace.id,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      threadArchivedAt: owner.isSubthread
        ? (owner.ownerThread?.archivedAt ?? null)
        : thread.archivedAt,
      threadSettledOverride: owner.isSubthread
        ? (owner.ownerThread?.settledOverride ?? null)
        : thread.settledOverride,
      statesLoaded: statesForEnv.loaded,
    });
  };

  const isThreadInOtherWorkspaces = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "settledOverride" | "lineage" | "delegatedFrom"
    >,
  ): boolean => getThreadPlacement(thread) === "otherWorkspaces";

  const shouldArchiveEverywhere = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "settledOverride" | "lineage" | "delegatedFrom"
    >,
  ): boolean => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) return false;
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(
      thread.environmentId,
    );
    return shouldLabelArchiveEverywhere({
      activeWorkspaceId: synced.activeWorkspace.id,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      threadArchivedAt: thread.archivedAt,
      threadSettledOverride: thread.settledOverride,
      statesLoaded: statesForEnv.loaded,
    });
  };

  const countUnsettledThreads = (workspaceId: T3WorkspaceProfileId): number =>
    countUnsettledThreadsInWorkspace({ workspaceId, statesByEnvironment });

  const getVisibleWorkspaceIds = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
    >,
  ): ReadonlySet<T3WorkspaceProfileId> => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(ownerEnvId);
    return resolveThreadVisibleWorkspaceIds({
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      archivedAt: owner.isSubthread ? (owner.ownerThread?.archivedAt ?? null) : thread.archivedAt,
    });
  };

  const getThreadWorkspaceEntries = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
    >,
  ): ReadonlyArray<ThreadWorkspaceVisibilityEntry> => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) return [];
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(
      thread.environmentId,
    );
    return buildThreadWorkspaceVisibilityEntries({
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      archivedAt: thread.archivedAt,
    });
  };

  const getBulkThreadWorkspaceEntries = (
    threads: ReadonlyArray<
      Pick<
        ProjectableWorkspaceThreadShell,
        "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
      >
    >,
  ): ReadonlyArray<ThreadWorkspaceVisibilityEntry> =>
    buildBulkThreadWorkspaceVisibilityEntries({
      workspaces: synced.workspaces,
      targets: threads.map((thread) => ({
        visibleWorkspaceIds: getVisibleWorkspaceIds(thread),
      })),
    });

  const projectThreadForActiveWorkspace = <T extends ProjectableWorkspaceThreadShell>(
    thread: T,
  ): T => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) {
      return thread;
    }
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(
      thread.environmentId,
    );
    return projectThreadShellForWorkspace(thread, {
      activeWorkspace: synced.activeWorkspace,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      statesLoaded: statesForEnv.loaded,
    });
  };

  const getThreadOriginWorkspace = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ): { readonly id: T3WorkspaceProfileId; readonly name: string } | null => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(ownerEnvId);
    return resolveThreadOriginWorkspace({
      defaultWorkspaceId,
      workspaces,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
    });
  };

  const getSentFromLabel = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
    resolve: M = mSource,
  ): string | null => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) return null;
    const { workspaces, statesForEnv } = resolveEnvContext(thread.environmentId);
    return resolveThreadRowSentFromLabel(
      {
        workspaces,
        activeWorkspaceId: synced.activeWorkspace.id,
        statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      },
      resolve,
    );
  };

  const getRowSentFromLabel = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
    resolve: M = mSource,
  ): string | null => getSentFromLabel(thread, resolve);

  const selectWorkspace = async (workspaceId: T3WorkspaceProfileId): Promise<void> => {
    await runAtomCommand(
      appAtomRegistry,
      saveMobilePreferences,
      { activeWorkspaceId: workspaceId },
      { reportFailure: false },
    );
  };

  const defaultWorkspaceIdsAcrossEnvironments = (): ReadonlySet<T3WorkspaceProfileId> => {
    const ids = new Set<T3WorkspaceProfileId>([synced.defaultWorkspaceId]);
    for (const config of serverConfigs.values()) {
      ids.add(config.settings.defaultWorkspaceId);
    }
    return ids;
  };

  const concreteWorkspaces = getConcreteWorkspaceProfiles(synced.workspaces);

  return {
    ...synced,
    concreteWorkspaces,
    activeWorkspaceId: synced.activeWorkspace.id,
    hasMultipleWorkspaces: concreteWorkspaces.length > 1,
    statesByEnvironment,
    resolveAffinityThreadRef,
    getEnvironmentDefaultWorkspaceId,
    getThreadStates,
    isThreadSeenByActiveWorkspace,
    isThreadVisibleInActiveWorkspace,
    getThreadPlacement,
    isThreadInOtherWorkspaces,
    shouldArchiveEverywhere,
    countUnsettledThreads,
    getVisibleWorkspaceIds,
    getThreadWorkspaceEntries,
    getBulkThreadWorkspaceEntries,
    projectThreadForActiveWorkspace,
    getThreadOriginWorkspace,
    getSentFromLabel,
    getRowSentFromLabel,
    selectWorkspace,
    createWorkspace: async (input: {
      readonly name: string;
      readonly includeExistingThreads: boolean;
      readonly environmentId?: EnvironmentId;
    }): Promise<T3WorkspaceProfile | null> => {
      const targetIds = resolveMutationTargets(input.environmentId);
      if (targetIds.length === 0) return null;
      const cleanName = sanitizeWorkspaceProfileName(input.name);
      if (cleanName.length === 0) return null;
      const existingIds = new Set(synced.workspaces.map((ws) => ws.id));
      const sharedId = createWorkspaceProfileId(cleanName, existingIds);
      const sourceWorkspace = synced.activeWorkspace;
      const results = await Promise.all(
        targetIds.map((envId) =>
          createWorkspaceCmd({
            environmentId: envId,
            input: {
              id: sharedId,
              name: cleanName,
              includeExistingThreads: input.includeExistingThreads,
              sourceWorkspaceId: sourceWorkspace.id,
              ...(input.includeExistingThreads
                ? {
                    initialThreadViews: sourceWorkspace.threadViews,
                    initialMailboxQueueDeferrals: sourceWorkspace.mailboxQueueDeferrals,
                    ...(sourceWorkspace.defaultViewPinnedThreadKeys !== undefined
                      ? {
                          initialDefaultViewPinnedThreadKeys:
                            sourceWorkspace.defaultViewPinnedThreadKeys,
                        }
                      : {}),
                    ...(sourceWorkspace.defaultViewGroups !== undefined
                      ? { initialDefaultViewGroups: sourceWorkspace.defaultViewGroups }
                      : {}),
                  }
                : {}),
            },
          }),
        ),
      );
      const firstSuccess = results.find((result) => result._tag === "Success");
      if (!firstSuccess) return null;
      const nextUpdatedAt = nextWorkspacesUpdatedAt(
        synced.workspacesUpdatedAt,
        new Date().toISOString(),
      );
      void runAtomCommand(
        appAtomRegistry,
        saveMobilePreferences,
        {
          localWorkspaces: firstSuccess.value.workspaces,
          localWorkspacesUpdatedAt: nextUpdatedAt,
        },
        { reportFailure: false },
      );
      return firstSuccess.value.workspace;
    },
    renameWorkspace: async (input: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly name: string;
      readonly environmentId?: EnvironmentId;
    }): Promise<boolean> => {
      const targetIds = resolveMutationTargets(input.environmentId);
      if (targetIds.length === 0) return false;
      const cleanName = sanitizeWorkspaceProfileName(input.name);
      if (cleanName.length === 0) return false;
      const results = await Promise.all(
        targetIds.map((envId) =>
          renameWorkspaceCmd({
            environmentId: envId,
            input: { workspaceId: input.workspaceId, name: cleanName },
          }),
        ),
      );
      const firstSuccess = results.find((result) => result._tag === "Success");
      if (!firstSuccess) return false;
      const nextUpdatedAt = nextWorkspacesUpdatedAt(
        synced.workspacesUpdatedAt,
        new Date().toISOString(),
      );
      void runAtomCommand(
        appAtomRegistry,
        saveMobilePreferences,
        {
          localWorkspaces: firstSuccess.value.workspaces,
          localWorkspacesUpdatedAt: nextUpdatedAt,
        },
        { reportFailure: false },
      );
      return true;
    },
    deleteWorkspace: async (input: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly unsettledThreadsAction?: WorkspaceProfileDeleteUnsettledThreadsAction;
      readonly environmentId?: EnvironmentId;
    }): Promise<boolean> => {
      if (
        !canDeleteWorkspaceProfile({
          workspaceId: input.workspaceId,
          workspaces: synced.workspaces,
          defaultWorkspaceIds: defaultWorkspaceIdsAcrossEnvironments(),
        })
      ) {
        return false;
      }
      const targetIds = resolveMutationTargets(input.environmentId);
      if (targetIds.length === 0) return false;
      const results = await Promise.all(
        targetIds.map((envId) =>
          deleteWorkspaceCmd({
            environmentId: envId,
            input: {
              workspaceId: input.workspaceId,
              ...(input.unsettledThreadsAction !== undefined
                ? { unsettledThreadsAction: input.unsettledThreadsAction }
                : {}),
            },
          }),
        ),
      );
      const firstSuccess = results.find((result) => result._tag === "Success");
      if (!firstSuccess) return false;
      const nextUpdatedAt = nextWorkspacesUpdatedAt(
        synced.workspacesUpdatedAt,
        new Date().toISOString(),
      );
      void runAtomCommand(
        appAtomRegistry,
        saveMobilePreferences,
        {
          localWorkspaces: firstSuccess.value.workspaces,
          localWorkspacesUpdatedAt: nextUpdatedAt,
          ...(synced.activeWorkspace.id === input.workspaceId
            ? { activeWorkspaceId: firstSuccess.value.defaultWorkspaceId }
            : {}),
        },
        { reportFailure: false },
      );
      return true;
    },
    setDefaultWorkspace: async (input: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly environmentId: EnvironmentId;
    }): Promise<boolean> => {
      const result = await setDefaultWorkspaceCmd({
        environmentId: input.environmentId,
        input: { workspaceId: input.workspaceId },
      });
      return result._tag === "Success";
    },
    setThreadVisibility: async (input: {
      readonly threadRef: ScopedThreadRef;
      readonly workspaceId: T3WorkspaceProfileId;
      readonly visible: boolean;
      readonly sentFromWorkspaceId?: T3WorkspaceProfileId | null | undefined;
    }): Promise<boolean> => {
      const shell = lookupThreadShell(input.threadRef);
      const targetRef =
        shell !== null && isSubthreadWithoutWorkspaceAffinity(shell)
          ? resolveAffinityThreadRef({
              environmentId: input.threadRef.environmentId,
              id: input.threadRef.threadId,
              lineage: shell.lineage,
              delegatedFrom: shell.delegatedFrom,
            })
          : input.threadRef;
      const result = await setThreadVisibilityCmd({
        environmentId: targetRef.environmentId,
        input: {
          threadId: targetRef.threadId,
          workspaceId: input.workspaceId,
          visible: input.visible,
          ...(input.sentFromWorkspaceId !== undefined
            ? { sentFromWorkspaceId: input.sentFromWorkspaceId }
            : {}),
        },
      });
      return result._tag === "Success";
    },
  };
}

export function readConnectedWritableEnvironmentIds(): ReadonlyArray<EnvironmentId> {
  const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
  const writable: EnvironmentId[] = [];
  for (const environmentId of serverConfigs.keys()) {
    if (
      !isEnvironmentConnectionHealthy(appAtomRegistry, environmentCatalog.stateAtom, environmentId)
    ) {
      continue;
    }
    if (readEnvironmentScope(environmentId, AuthSettingsWriteScope)) {
      writable.push(environmentId);
    } else if (!readEnvironmentScopeDenied(environmentId, AuthSettingsWriteScope)) {
      const sessionResult = appAtomRegistry.get(environmentSession.sessionStateAtom(environmentId));
      if (AsyncResult.isInitial(sessionResult)) {
        writable.push(environmentId);
      }
    }
  }
  return writable;
}

/**
 * Persists updated workspaces (including per-workspace views/pins/groups/deferrals) with a
 * monotonic `workspacesUpdatedAt` timestamp to ALL connected writable environments, applying
 * immediately through the optimistic overlay and rolling back on connection drop or error.
 */
export function persistMobileWorkspacesToConnectedEnvironments(
  nextWorkspaces: ReadonlyArray<T3WorkspaceProfile>,
  nowIso = new Date().toISOString(),
  options?: { readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined },
): ReadonlyArray<EnvironmentId> {
  const synced = appAtomRegistry.get(syncedMobileWorkspacesStateAtom);
  const nextUpdatedAt = nextWorkspacesUpdatedAt(synced.workspacesUpdatedAt, nowIso);
  const normalized = normalizeWorkspaceProfiles(nextWorkspaces, synced.defaultWorkspaceId);
  const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);

  const mirrorConfirmedToPreferences = (
    workspaces: ReadonlyArray<T3WorkspaceProfile>,
    revisionAt: string,
  ): void => {
    const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
    const currentUpdatedAt = AsyncResult.isSuccess(preferencesResult)
      ? (preferencesResult.value.localWorkspacesUpdatedAt ?? "")
      : "";
    if (currentUpdatedAt !== "" && currentUpdatedAt > revisionAt) return;
    const preferredActiveId = AsyncResult.isSuccess(preferencesResult)
      ? preferencesResult.value.activeWorkspaceId
      : synced.activeWorkspace.id;
    const activeWorkspace = resolveWorkspaceProfile(
      workspaces,
      preferredActiveId,
      synced.defaultWorkspaceId,
    );
    void runAtomCommand(
      appAtomRegistry,
      saveMobilePreferences,
      {
        localWorkspaces: workspaces,
        localWorkspacesUpdatedAt: revisionAt,
        localThreadViews: activeWorkspace.threadViews,
        localThreadViewsUpdatedAt: revisionAt,
        localMailboxQueueDeferrals: activeWorkspace.mailboxQueueDeferrals,
        localMailboxQueueDeferralsUpdatedAt: revisionAt,
      },
      { reportFailure: false },
    );
  };

  if (serverConfigs.size === 0) {
    mirrorConfirmedToPreferences(normalized.workspaces, nextUpdatedAt);
    return [];
  }

  const plan = mobileWorkspacesOptimisticOverlay.planTargets({
    targetEnvironmentIds: readConnectedWritableEnvironmentIds(),
    subjectEnvironmentIds: options?.subjectEnvironmentIds,
  });
  if (plan === null) {
    return [];
  }

  const entryId = mobileWorkspacesOptimisticOverlay.begin({
    value: normalized.workspaces,
    revisionAt: nextUpdatedAt,
    plan,
    onConfirmed: mirrorConfirmedToPreferences,
  });

  const activeTargets = [...plan.targets.keys()];
  for (const environmentId of activeTargets) {
    const envSettings = serverConfigs.get(environmentId)?.settings;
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
        mobileWorkspacesOptimisticOverlay.settleTarget(
          entryId,
          environmentId,
          result._tag === "Success",
        ),
      () => mobileWorkspacesOptimisticOverlay.settleTarget(entryId, environmentId, false),
    );
  }
  return activeTargets;
}

/**
 * Continuously converges workspaces and per-workspace views across ALL connected writable
 * environments and keeps the mobile offline cache updated.
 */
export function installMobileWorkspaceProfilesSync(): () => void {
  const controller = createWorkspaceProfilesConvergenceController({
    readEnvironments: (): ReadonlyArray<WorkspaceSyncEnvironmentTarget> => {
      if (!isMobileMultiWorkspaceMode()) return [];
      const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
      return Array.from(serverConfigs.entries(), ([environmentId, config]) => ({
        environmentId,
        writable: readEnvironmentScope(environmentId, AuthSettingsWriteScope),
        settings: config.settings,
      }));
    },
    readLocalFallback: () => {
      const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
      if (!AsyncResult.isSuccess(preferencesResult)) return null;
      return localFallbackFromPreferences(preferencesResult.value);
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
    onAdopted: (converged) => {
      const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
      if (!AsyncResult.isSuccess(preferencesResult)) return;
      const currentUpdatedAt = preferencesResult.value.localWorkspacesUpdatedAt ?? "";
      if (
        converged.workspacesUpdatedAt !== "" &&
        currentUpdatedAt >= converged.workspacesUpdatedAt
      ) {
        return;
      }
      const active = resolveWorkspaceProfile(
        converged.workspaces,
        preferencesResult.value.activeWorkspaceId,
        DEFAULT_WORKSPACE_PROFILE_ID,
      );
      void runAtomCommand(
        appAtomRegistry,
        saveMobilePreferences,
        {
          localWorkspaces: converged.workspaces,
          localWorkspacesUpdatedAt: converged.workspacesUpdatedAt,
          localThreadViews: active.threadViews,
          localMailboxQueueDeferrals: active.mailboxQueueDeferrals,
        },
        { reportFailure: false },
      );
    },
  });

  const activeEnvironmentIdsAtom = Atom.make((get) =>
    Array.from(get(environmentServerConfigsAtom).keys()),
  ).pipe(Atom.withLabel("mobile:workspace-sync-active-env-ids"));

  const sessionWorkspaceSync = createMobileSessionWorkspaceSyncRuntime({
    registry: appAtomRegistry,
    activeEnvironmentIdsAtom,
    preferencesAtom: mobilePreferencesAtom,
    readWorkspaces: () => appAtomRegistry.get(syncedMobileWorkspacesStateAtom).workspaces,
    sessionStateAtom: (envId) => environmentSession.sessionStateAtom(envId),
    canReadAccess: (envId) => readEnvironmentScope(envId, AuthAccessReadScope),
    accessChangesAtom: (envId) =>
      authEnvironment.accessChanges({ environmentId: envId, input: null }),
    updatePreferences: (transform) => {
      void runAtomCommand(
        appAtomRegistry,
        saveMobilePreferences,
        { transform },
        { reportFailure: false },
      );
    },
  });

  const sessionUnsubscribes = new Map<EnvironmentId, () => void>();
  const syncSessionWatchers = () => {
    const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
    const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
    const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
    const sources: WorkspaceSyncSource[] = Array.from(
      serverConfigs.entries(),
      ([environmentId, config]) => ({
        environmentId,
        settings: config.settings,
      }),
    );
    const localFallback = localFallbackFromPreferences(preferences);
    if (localFallback !== null) {
      sources.push({ environmentId: null, settings: localFallback });
    }
    const converged = resolveConvergedWorkspacesState(sources);
    mobileWorkspacesOptimisticOverlay.pruneConfirmed(
      converged.workspaces,
      converged.workspacesUpdatedAt || null,
    );
    const activeIds = new Set(serverConfigs.keys());
    for (const [envId, unsub] of sessionUnsubscribes) {
      if (!activeIds.has(envId)) {
        unsub();
        sessionUnsubscribes.delete(envId);
      }
    }
    for (const envId of activeIds) {
      if (sessionUnsubscribes.has(envId)) continue;
      sessionUnsubscribes.set(
        envId,
        appAtomRegistry.subscribe(environmentSession.sessionStateAtom(envId), () =>
          controller.sync(),
        ),
      );
    }
    sessionWorkspaceSync.syncWatchers();
    controller.sync();
  };

  const unsubscribes = [
    appAtomRegistry.subscribe(environmentServerConfigsAtom, syncSessionWatchers),
    appAtomRegistry.subscribe(environmentCatalog.catalogValueAtom, syncSessionWatchers),
    appAtomRegistry.subscribe(mobilePreferencesAtom, () => controller.sync()),
  ];
  syncSessionWatchers();

  return () => {
    controller.dispose();
    sessionWorkspaceSync.dispose();
    for (const unsub of unsubscribes) unsub();
    for (const unsub of sessionUnsubscribes.values()) unsub();
    sessionUnsubscribes.clear();
  };
}

// Register device-local active workspace resolver so mobile commands carry active workspaceProfileId.
registerActiveWorkspaceIdResolver((environmentId) => {
  const synced = appAtomRegistry.get(syncedMobileWorkspacesStateAtom);
  const config = appAtomRegistry.get(environmentServerConfigsAtom).get(environmentId);
  const workspaces =
    synced.workspaces.length > 0
      ? synced.workspaces
      : (config?.settings.workspaces ?? [DEFAULT_WORKSPACE_PROFILE]);
  const defaultWorkspaceId = config?.settings.defaultWorkspaceId ?? synced.defaultWorkspaceId;
  const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
  const sessionWorkspaceId =
    appAtomRegistry.get(environmentSession.sessionStateValueAtom(environmentId))
      ?.workspaceProfileId ?? null;
  const preferred =
    (AsyncResult.isSuccess(preferencesResult)
      ? preferencesResult.value.activeWorkspaceId
      : undefined) ?? sessionWorkspaceId;
  if (
    getConcreteWorkspaceProfiles(workspaces).length <= 1 &&
    !isEverythingWorkspaceId(preferred) &&
    !isEverythingWorkspaceId(defaultWorkspaceId)
  ) {
    return defaultWorkspaceId;
  }
  return resolveWorkspaceProfile(workspaces, preferred, defaultWorkspaceId).id;
});
