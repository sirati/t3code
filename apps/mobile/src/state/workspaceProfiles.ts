import { RegistryContext, useAtomValue } from "@effect/atom-react";
import { AuthAccessReadScope, AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ServerConfig } from "@t3tools/contracts/server";
import {
  DEFAULT_WORKSPACE_PROFILE_ID,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts/workspaceProfileId";
import {
  getConcreteWorkspaceProfiles,
  normalizeWorkspaceProfiles,
  resolveWorkspaceProfile,
  type T3WorkspaceProfile,
} from "@t3tools/contracts/workspaceProfiles";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import {
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  canDeleteWorkspaceProfile,
  createWorkspaceProfileActions,
  createWorkspaceProfileEnvironmentAtoms,
  createWorkspaceProfileQueryHelpers,
  createWorkspaceProfilesRuntime,
  nextWorkspacesUpdatedAt,
  type EnvironmentWorkspaceThreadStates,
  type WorkspaceAffinityThreadNode,
  type WorkspaceSyncSettingsSnapshot,
} from "@t3tools/client-runtime/state/workspace-profiles";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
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
  createMobileObservedSessionWorkspaceAdapter,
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

function mirrorMobileWorkspacesToPreferences(
  workspaces: ReadonlyArray<T3WorkspaceProfile>,
  revisionAt: string,
  fallbackActiveId: T3WorkspaceProfileId,
  defaultWorkspaceId: T3WorkspaceProfileId,
): void {
  const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
  const currentUpdatedAt = AsyncResult.isSuccess(preferencesResult)
    ? (preferencesResult.value.localWorkspacesUpdatedAt ?? "")
    : "";
  if (currentUpdatedAt !== "" && currentUpdatedAt > revisionAt) return;
  const preferredActiveId = AsyncResult.isSuccess(preferencesResult)
    ? preferencesResult.value.activeWorkspaceId
    : fallbackActiveId;
  const activeWorkspace = resolveWorkspaceProfile(
    workspaces,
    preferredActiveId,
    defaultWorkspaceId,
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
}

const sessionWorkspaceAdapter = createMobileObservedSessionWorkspaceAdapter({
  registry: appAtomRegistry,
  preferencesAtom: mobilePreferencesAtom,
  updatePreferences: (transform) => {
    void runAtomCommand(
      appAtomRegistry,
      saveMobilePreferences,
      { transform },
      { reportFailure: false },
    );
  },
});

const mobileWorkspacesRuntime = createWorkspaceProfilesRuntime({
  labelPrefix: "mobile",
  registry: appAtomRegistry,
  serverConfigsAtom: environmentServerConfigsAtom,
  catalogValueAtom: environmentCatalog.catalogValueAtom,
  connectionStateAtom: environmentCatalog.stateAtom,
  sessionStateAtom: environmentSession.sessionStateAtom,
  sessionStateValueAtom: environmentSession.sessionStateValueAtom,
  canWriteSettings: (envId) => readEnvironmentScope(envId, AuthSettingsWriteScope),
  writeSettingsDenied: (envId) => readEnvironmentScopeDenied(envId, AuthSettingsWriteScope),
  canReadAccess: (envId) => readEnvironmentScope(envId, AuthAccessReadScope),
  accessChangesAtom: (envId) =>
    authEnvironment.accessChanges({ environmentId: envId, input: null }),
  updateSettings: async (environmentId, patch) => {
    const result = await runAtomCommand(
      appAtomRegistry,
      serverEnvironment.updateSettings,
      { environmentId, input: { patch } },
      { reportFailure: false },
    );
    return result._tag === "Success";
  },
  statesAtom: workspaceProfileEnvironment.statesAtom,
  readLocalFallback: (get) => {
    const result = get(mobilePreferencesAtom);
    return AsyncResult.isSuccess(result) ? localFallbackFromPreferences(result.value) : null;
  },
  readLocalFallbackNow: () => {
    const result = appAtomRegistry.get(mobilePreferencesAtom);
    return AsyncResult.isSuccess(result) ? localFallbackFromPreferences(result.value) : null;
  },
  resolveActiveWorkspace: ({ get, workspaces, defaultWorkspaceId, serverConfigs }) => {
    const preferencesResult = get(mobilePreferencesAtom);
    const preferences: Preferences = AsyncResult.isSuccess(preferencesResult)
      ? preferencesResult.value
      : {};
    return resolveMobileActiveWorkspace({
      workspaces,
      defaultWorkspaceId,
      activeWorkspaceId: preferences.activeWorkspaceId,
      sessionWorkspaceProfileIds: Array.from(
        serverConfigs.keys(),
        (environmentId) =>
          get(environmentSession.sessionStateValueAtom(environmentId))?.workspaceProfileId ?? null,
      ),
    });
  },
  readPreferredWorkspaceIdForCommand: () => {
    const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
    return AsyncResult.isSuccess(preferencesResult)
      ? preferencesResult.value.activeWorkspaceId
      : undefined;
  },
  onAdoptSessionWorkspace: sessionWorkspaceAdapter.onAdopt,
  onObservedSessionWorkspaceChange: sessionWorkspaceAdapter.onObservedChange,
  readInitialObservedSessionWorkspaces: sessionWorkspaceAdapter.readInitialObserved,
  sessionReadinessAtom: mobilePreferencesAtom,
  onConvergedAdopted: (converged) => {
    const preferencesResult = appAtomRegistry.get(mobilePreferencesAtom);
    if (!AsyncResult.isSuccess(preferencesResult)) return;
    const currentUpdatedAt = preferencesResult.value.localWorkspacesUpdatedAt ?? "";
    if (converged.workspacesUpdatedAt !== "" && currentUpdatedAt >= converged.workspacesUpdatedAt) {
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
  onPersistConfirmed: (workspaces, revisionAt) => {
    const synced = appAtomRegistry.get(syncedMobileWorkspacesStateAtom);
    mirrorMobileWorkspacesToPreferences(
      workspaces,
      revisionAt,
      synced.activeWorkspace.id,
      synced.defaultWorkspaceId,
    );
  },
  persistOfflineFallback: (workspaces, revisionAt) => {
    const synced = appAtomRegistry.get(syncedMobileWorkspacesStateAtom);
    mirrorMobileWorkspacesToPreferences(
      workspaces,
      revisionAt,
      synced.activeWorkspace.id,
      synced.defaultWorkspaceId,
    );
  },
  extraSyncAtoms: [mobilePreferencesAtom],
});

export const isMobileMultiWorkspaceModeAtom = mobileWorkspacesRuntime.isMultiWorkspaceModeAtom;
export const isMobileMultiWorkspaceMode = mobileWorkspacesRuntime.isMultiWorkspaceMode;
export const syncedMobileWorkspacesStateAtom = mobileWorkspacesRuntime.syncedStateAtom;
export const persistMobileWorkspacesToConnectedEnvironments =
  mobileWorkspacesRuntime.persistWorkspacesToConnectedEnvironments;
export const installMobileWorkspaceProfilesSync = mobileWorkspacesRuntime.startSync;

export const mobileWorkspaceStatesByEnvironmentAtom = Atom.make((get) => {
  const environmentIds = get(connectedEnvironmentIdsAtom);
  return get(mobileWorkspacesRuntime.statesMapAtom(JSON.stringify(environmentIds)));
}).pipe(Atom.withLabel("mobile:workspace-profiles:states-by-environment"));

export function createMobileWorkspaceQueryHelpers(input: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly activeWorkspace: T3WorkspaceProfile;
  readonly serverConfigs: ReadonlyMap<EnvironmentId, ServerConfig>;
  readonly statesByEnvironment: ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>;
  readonly lookupThreadShell: (ref: {
    readonly environmentId?: EnvironmentId | undefined;
    readonly threadId: ThreadId;
  }) => WorkspaceAffinityThreadNode | null;
}) {
  return createWorkspaceProfileQueryHelpers({
    workspaces: input.workspaces,
    statesByEnvironment: input.statesByEnvironment,
    lookupThreadShell: input.lookupThreadShell,
    resolveEnvContext: (environmentId) => {
      const envSettings = input.serverConfigs.get(environmentId)?.settings;
      const normalizedEnv = normalizeWorkspaceProfiles(
        input.workspaces.length > 0 ? input.workspaces : envSettings?.workspaces,
        envSettings?.defaultWorkspaceId ?? input.defaultWorkspaceId,
      );
      return {
        workspaces: normalizedEnv.workspaces,
        defaultWorkspaceId: normalizedEnv.defaultWorkspaceId,
        activeWorkspace: input.activeWorkspace,
        statesForEnv:
          input.statesByEnvironment.get(environmentId) ?? EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
      };
    },
  });
}

export function useMobileWorkspaces() {
  const registry = useContext(RegistryContext);
  const synced = useAtomValue(syncedMobileWorkspacesStateAtom);
  const serverConfigs = useAtomValue(environmentServerConfigsAtom);
  const statesByEnvironment = useAtomValue(mobileWorkspaceStatesByEnvironmentAtom);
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

  const lookupThreadShell = (ref: {
    readonly environmentId?: EnvironmentId | undefined;
    readonly threadId: ThreadId;
  }): WorkspaceAffinityThreadNode | null =>
    ref.environmentId === undefined
      ? null
      : registry.get(
          environmentThreadShells.threadShellAtom({
            environmentId: ref.environmentId,
            threadId: ref.threadId,
          }),
        );

  const queryHelpers = createMobileWorkspaceQueryHelpers({
    workspaces: synced.workspaces,
    defaultWorkspaceId: synced.defaultWorkspaceId,
    activeWorkspace: synced.activeWorkspace,
    serverConfigs,
    statesByEnvironment,
    lookupThreadShell,
  });

  const actions = createWorkspaceProfileActions({
    workspaces: synced.workspaces,
    activeWorkspace: synced.activeWorkspace,
    lookupThreadShell,
    resolveAffinityThreadRef: queryHelpers.resolveAffinityThreadRef,
    resolveMutationTargets: (explicitEnvId) =>
      explicitEnvId
        ? [explicitEnvId]
        : mobileWorkspacesRuntime.readConnectedWritableEnvironmentIds(),
    commands: {
      createWorkspace: createWorkspaceCmd,
      renameWorkspace: renameWorkspaceCmd,
      deleteWorkspace: deleteWorkspaceCmd,
      setDefaultWorkspace: setDefaultWorkspaceCmd,
      setThreadVisibility: setThreadVisibilityCmd,
    },
    canDeleteWorkspace: (workspaceId) => {
      const defaultWorkspaceIds = new Set<T3WorkspaceProfileId>([synced.defaultWorkspaceId]);
      for (const config of serverConfigs.values()) {
        defaultWorkspaceIds.add(config.settings.defaultWorkspaceId);
      }
      return canDeleteWorkspaceProfile({
        workspaceId,
        workspaces: synced.workspaces,
        defaultWorkspaceIds,
      });
    },
    onWorkspacesMutated: (workspaces, deletedActiveDefaultId) => {
      const nextUpdatedAt = nextWorkspacesUpdatedAt(
        synced.workspacesUpdatedAt,
        new Date().toISOString(),
      );
      void runAtomCommand(
        appAtomRegistry,
        saveMobilePreferences,
        {
          localWorkspaces: workspaces,
          localWorkspacesUpdatedAt: nextUpdatedAt,
          ...(deletedActiveDefaultId !== undefined
            ? { activeWorkspaceId: deletedActiveDefaultId }
            : {}),
        },
        { reportFailure: false },
      );
    },
  });

  const selectWorkspace = async (workspaceId: T3WorkspaceProfileId): Promise<void> => {
    await runAtomCommand(
      appAtomRegistry,
      saveMobilePreferences,
      { activeWorkspaceId: workspaceId },
      { reportFailure: false },
    );
  };

  const concreteWorkspaces = getConcreteWorkspaceProfiles(synced.workspaces);

  return {
    ...synced,
    concreteWorkspaces,
    activeWorkspaceId: synced.activeWorkspace.id,
    hasMultipleWorkspaces: concreteWorkspaces.length > 1,
    statesByEnvironment,
    ...queryHelpers,
    selectWorkspace,
    ...actions,
  };
}
