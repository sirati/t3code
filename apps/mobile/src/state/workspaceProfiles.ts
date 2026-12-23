import { useAtomValue } from "@effect/atom-react";
import {
  AuthSettingsWriteScope,
  DEFAULT_WORKSPACE_PROFILE,
  DEFAULT_WORKSPACE_PROFILE_ID,
  normalizeWorkspaceProfiles,
  resolveWorkspaceProfile,
  type EnvironmentId,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import {
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  buildWorkspaceSettingsPatchForEnvironment,
  createWorkspaceProfileEnvironmentAtoms,
  createWorkspaceProfilesConvergenceController,
  isMultiWorkspaceSnapshot,
  isThreadVisibleInWorkspace,
  nextWorkspacesUpdatedAt,
  projectThreadShellForWorkspace,
  registerActiveWorkspaceIdResolver,
  resolveConvergedWorkspacesState,
  type EnvironmentWorkspaceThreadStates,
  type ProjectableWorkspaceThreadShell,
  type WorkspaceSyncEnvironmentTarget,
  type WorkspaceSyncSettingsSnapshot,
  type WorkspaceSyncSource,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { AsyncResult, Atom } from "effect/reactivity";

import { environmentCatalog } from "../connection/catalog";
import { connectionAtomRuntime } from "../connection/runtime";
import type { Preferences } from "../persistence/mobile-preferences";
import { appAtomRegistry } from "./atom-registry";
import { mobilePreferencesAtom, saveMobilePreferences } from "./preferences";
import { connectedEnvironmentIdsAtom } from "./presentation";
import { environmentServerConfigsAtom, serverEnvironment } from "./server";
import { environmentSession, readEnvironmentScope, readEnvironmentScopeDenied } from "./session";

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
  const preferredDefault =
    (serverConfigs.size > 0
      ? Array.from(serverConfigs.values())[0]?.settings.defaultWorkspaceId
      : undefined) ?? DEFAULT_WORKSPACE_PROFILE_ID;
  const normalized = normalizeWorkspaceProfiles(converged.workspaces, preferredDefault);
  const activeWorkspace = resolveWorkspaceProfile(
    normalized.workspaces,
    preferences.activeWorkspaceId,
    normalized.defaultWorkspaceId,
  );
  return {
    hasConnectedServer: serverConfigs.size > 0,
    workspaces: normalized.workspaces,
    workspacesUpdatedAt: converged.workspacesUpdatedAt,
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
  const synced = useAtomValue(syncedMobileWorkspacesStateAtom);
  const environmentIds = useAtomValue(connectedEnvironmentIdsAtom);
  const serverConfigs = useAtomValue(environmentServerConfigsAtom);
  const statesByEnvironment = useAtomValue(
    mobileWorkspaceThreadStatesMapAtom(JSON.stringify(environmentIds)),
  );

  const resolveEnvContext = (environmentId: EnvironmentId) => {
    const defaultWorkspaceId =
      serverConfigs.get(environmentId)?.settings.defaultWorkspaceId ?? synced.defaultWorkspaceId;
    const statesForEnv =
      statesByEnvironment.get(environmentId) ?? EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES;
    return { defaultWorkspaceId, statesForEnv };
  };

  const isThreadVisibleInActiveWorkspace = (
    thread: Pick<ProjectableWorkspaceThreadShell, "environmentId" | "id" | "archivedAt">,
  ): boolean => {
    const { defaultWorkspaceId, statesForEnv } = resolveEnvContext(thread.environmentId);
    return isThreadVisibleInWorkspace({
      workspaceId: synced.activeWorkspace.id,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      archivedAt: thread.archivedAt,
    });
  };

  const projectThreadForActiveWorkspace = <T extends ProjectableWorkspaceThreadShell>(
    thread: T,
  ): T => {
    const { defaultWorkspaceId, statesForEnv } = resolveEnvContext(thread.environmentId);
    return projectThreadShellForWorkspace(thread, {
      activeWorkspace: synced.activeWorkspace,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
    });
  };

  return {
    ...synced,
    isThreadVisibleInActiveWorkspace,
    projectThreadForActiveWorkspace,
    selectWorkspace: (workspaceId: T3WorkspaceProfileId) => {
      void runAtomCommand(
        appAtomRegistry,
        saveMobilePreferences,
        { activeWorkspaceId: workspaceId },
        { reportFailure: false },
      );
    },
  };
}

function readConnectedWritableEnvironmentIds(): ReadonlyArray<EnvironmentId> {
  const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
  const writable: EnvironmentId[] = [];
  for (const environmentId of serverConfigs.keys()) {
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
 * monotonic `workspacesUpdatedAt` timestamp to ALL connected writable environments and updates
 * the device's offline cache.
 */
export function persistMobileWorkspacesToConnectedEnvironments(
  nextWorkspaces: ReadonlyArray<T3WorkspaceProfile>,
  nowIso = new Date().toISOString(),
): void {
  const synced = appAtomRegistry.get(syncedMobileWorkspacesStateAtom);
  const nextUpdatedAt = nextWorkspacesUpdatedAt(synced.workspacesUpdatedAt, nowIso);
  const normalized = normalizeWorkspaceProfiles(nextWorkspaces, synced.defaultWorkspaceId);
  const activeWorkspace = resolveWorkspaceProfile(
    normalized.workspaces,
    synced.activeWorkspace.id,
    normalized.defaultWorkspaceId,
  );
  void runAtomCommand(
    appAtomRegistry,
    saveMobilePreferences,
    {
      localWorkspaces: normalized.workspaces,
      localWorkspacesUpdatedAt: nextUpdatedAt,
      localThreadViews: activeWorkspace.threadViews,
      localThreadViewsUpdatedAt: nextUpdatedAt,
      localMailboxQueueDeferrals: activeWorkspace.mailboxQueueDeferrals,
      localMailboxQueueDeferralsUpdatedAt: nextUpdatedAt,
    },
    { reportFailure: false },
  );

  const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
  for (const environmentId of readConnectedWritableEnvironmentIds()) {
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
    );
  }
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

  const sessionUnsubscribes = new Map<EnvironmentId, () => void>();
  const syncSessionWatchers = () => {
    const serverConfigs = appAtomRegistry.get(environmentServerConfigsAtom);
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
  if (workspaces.length <= 1) {
    return defaultWorkspaceId;
  }
  const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
  const preferred = AsyncResult.isSuccess(preferencesResult)
    ? preferencesResult.value.activeWorkspaceId
    : undefined;
  return resolveWorkspaceProfile(workspaces, preferred, defaultWorkspaceId).id;
});
