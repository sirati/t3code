import { AuthAccessReadScope, AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  DEFAULT_WORKSPACE_PROFILE_ID,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts/workspaceProfileId";
import {
  DEFAULT_WORKSPACE_PROFILE,
  normalizeWorkspaceProfiles,
  type T3WorkspaceProfile,
} from "@t3tools/contracts/workspaceProfiles";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import {
  buildBulkThreadWorkspaceVisibilityEntries,
  buildThreadWorkspaceVisibilityEntries,
  createWorkspaceProfileEnvironmentAtoms,
  createWorkspaceProfilesRuntime,
  isSubthreadWithoutWorkspaceAffinity,
  resolveActiveWorkspaceForEnvironment,
  resolveThreadVisibleWorkspaceIds,
  shouldLabelArchiveEverywhere,
  type ThreadWorkspaceVisibilityEntry,
} from "@t3tools/client-runtime/state/workspace-profiles";
import * as Atom from "effect/reactivity/Atom";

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

/** Switches the active workspace locally on this device only (never synced to other devices). */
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

const webWorkspacesRuntime = createWorkspaceProfilesRuntime({
  labelPrefix: "web",
  registry: appAtomRegistry,
  serverConfigsAtom: environmentServerConfigsAtom,
  primaryEnvironmentIdAtom,
  primaryServerSettingsAtom,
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
  resolveActiveWorkspace: ({ get, workspaces, defaultWorkspaceId, primaryEnvironmentId }) => {
    const primarySessionWorkspaceId =
      primaryEnvironmentId !== null
        ? (get(environmentSession.sessionStateValueAtom(primaryEnvironmentId))
            ?.workspaceProfileId ?? null)
        : null;
    return resolveActiveWorkspaceForEnvironment(
      { workspaces, defaultWorkspaceId },
      get(activeWorkspaceIdByEnvironmentAtom),
      primaryEnvironmentId,
      get(activeWorkspaceIdAtom),
      primarySessionWorkspaceId,
    );
  },
  readPreferredWorkspaceIdForCommand: (environmentId) => {
    const clientSettings = getClientSettings();
    return (
      clientSettings.activeWorkspaceId ??
      clientSettings.activeWorkspaceIdByEnvironment[environmentId]
    );
  },
  onAdoptSessionWorkspace: (envId, workspaceId) => {
    void selectActiveWorkspaceForEnvironment(workspaceId, envId);
  },
});

export const isWebMultiWorkspaceModeAtom = webWorkspacesRuntime.isMultiWorkspaceModeAtom;
export const isWebMultiWorkspaceMode = webWorkspacesRuntime.isMultiWorkspaceMode;
export const __resetWebWorkspacesOptimisticOverlayForTests =
  webWorkspacesRuntime.resetOptimisticOverlayForTests;
export const syncedWorkspacesStateAtom = webWorkspacesRuntime.syncedStateAtom;
export const webWorkspaceThreadStatesMapAtom = webWorkspacesRuntime.statesMapAtom;
export const readConnectedWritableEnvironmentIds =
  webWorkspacesRuntime.readConnectedWritableEnvironmentIds;
export const persistWorkspacesToConnectedEnvironments =
  webWorkspacesRuntime.persistWorkspacesToConnectedEnvironments;
export const startWorkspaceProfilesSync = webWorkspacesRuntime.startSync;

function readEnvWorkspaceSnapshot(environmentId: EnvironmentId) {
  const synced = appAtomRegistry.get(syncedWorkspacesStateAtom);
  const serverConfig = appAtomRegistry.get(environmentServerConfigsAtom).get(environmentId);
  const normalized = normalizeWorkspaceProfiles(
    synced.workspaces.length > 0
      ? synced.workspaces
      : (serverConfig?.settings.workspaces ?? [DEFAULT_WORKSPACE_PROFILE]),
    serverConfig?.settings.defaultWorkspaceId ?? DEFAULT_WORKSPACE_PROFILE_ID,
  );
  const statesForEnv = appAtomRegistry.get(workspaceProfileEnvironment.statesAtom(environmentId));
  return {
    workspaces: normalized.workspaces,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    statesForEnv,
  };
}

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

export function readThreadVisibleWorkspaceIds(
  threadRef: ScopedThreadRef,
  archivedAt?: string | null,
): ReadonlySet<T3WorkspaceProfileId> {
  const { workspaces, defaultWorkspaceId, statesForEnv } = readEnvWorkspaceSnapshot(
    threadRef.environmentId,
  );
  return resolveThreadVisibleWorkspaceIds({
    workspaces,
    defaultWorkspaceId,
    statesForThread: statesForEnv.statesByThreadId.get(threadRef.threadId) ?? [],
    archivedAt: archivedAt ?? null,
  });
}

export function readThreadWorkspaceMenuEntries(
  threadRef: ScopedThreadRef,
  archivedAt?: string | null,
): ReadonlyArray<ThreadWorkspaceVisibilityEntry> {
  const shell = appAtomRegistry.get(environmentThreadShells.threadShellAtom(threadRef));
  if (shell !== null && isSubthreadWithoutWorkspaceAffinity(shell)) {
    return [];
  }
  const { workspaces, defaultWorkspaceId, statesForEnv } = readEnvWorkspaceSnapshot(
    threadRef.environmentId,
  );
  return buildThreadWorkspaceVisibilityEntries({
    workspaces,
    defaultWorkspaceId,
    statesForThread: statesForEnv.statesByThreadId.get(threadRef.threadId) ?? [],
    archivedAt: archivedAt ?? null,
  });
}

export function readBulkThreadWorkspaceMenuEntries(
  threads: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly id: ThreadId;
    readonly archivedAt?: string | null;
  }>,
): ReadonlyArray<ThreadWorkspaceVisibilityEntry> {
  if (threads.length === 0) return [];
  const { workspaces } = readEnvWorkspaceSnapshot(threads[0]!.environmentId);
  return buildBulkThreadWorkspaceVisibilityEntries({
    workspaces,
    targets: threads.map((thread) => ({
      visibleWorkspaceIds: readThreadVisibleWorkspaceIds(
        { environmentId: thread.environmentId, threadId: thread.id },
        thread.archivedAt,
      ),
    })),
  });
}

export function readShouldLabelArchiveEverywhere(
  threadRef: ScopedThreadRef,
  archivedAt?: string | null,
  settledOverride?: "settled" | "active" | null,
): boolean {
  const shell = appAtomRegistry.get(environmentThreadShells.threadShellAtom(threadRef));
  if (shell !== null && isSubthreadWithoutWorkspaceAffinity(shell)) {
    return false;
  }
  const { workspaces, defaultWorkspaceId, statesForEnv } = readEnvWorkspaceSnapshot(
    threadRef.environmentId,
  );
  return shouldLabelArchiveEverywhere({
    activeWorkspaceId: readActiveWorkspaceForEnvironment(threadRef.environmentId).id,
    workspaces,
    defaultWorkspaceId,
    statesForThread: statesForEnv.statesByThreadId.get(threadRef.threadId) ?? [],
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
