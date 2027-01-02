import { RegistryContext, useAtomValue } from "@effect/atom-react";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_WORKSPACE_PROFILE_ID,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts/workspaceProfileId";
import {
  getConcreteWorkspaceProfiles,
  normalizeWorkspaceProfiles,
} from "@t3tools/contracts/workspaceProfiles";
import {
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  createWorkspaceProfileActions,
  createWorkspaceProfileQueryHelpers,
  resolveActiveWorkspaceForEnvironment,
  type WorkspaceAffinityThreadNode,
} from "@t3tools/client-runtime/state/workspace-profiles";
import * as Atom from "effect/reactivity/Atom";
import { useContext } from "react";

import { usePrimaryEnvironmentId } from "../state/environments";
import { environmentSummaries } from "../state/presentation";
import { environmentServerConfigsAtom } from "../state/server";
import { environmentSession } from "../state/session";
import { environmentThreadShells } from "../state/threads";
import { useAtomCommand } from "../state/use-atom-command";
import {
  activeWorkspaceIdAtom,
  activeWorkspaceIdByEnvironmentAtom,
  readConnectedWritableEnvironmentIds,
  selectActiveWorkspaceForEnvironment,
  syncedWorkspacesStateAtom,
  webWorkspaceThreadStatesMapAtom,
  workspaceProfileEnvironment,
} from "../state/workspaceProfiles";

const EMPTY_NULL_SESSION_ATOM = Atom.make(
  null as { readonly workspaceProfileId?: T3WorkspaceProfileId | null } | null,
);

export function useWorkspaceProfiles(targetEnvironmentId?: EnvironmentId | null) {
  const registry = useContext(RegistryContext);
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const environmentIds = useAtomValue(environmentSummaries.environmentIdsAtom);
  const syncedState = useAtomValue(syncedWorkspacesStateAtom);
  const serverConfigs = useAtomValue(environmentServerConfigsAtom);
  const localActiveWorkspaceId = useAtomValue(activeWorkspaceIdAtom);
  const activeWorkspaceIdByEnvironment = useAtomValue(activeWorkspaceIdByEnvironmentAtom);
  const createWorkspaceCmd = useAtomCommand(workspaceProfileEnvironment.createWorkspace);
  const renameWorkspaceCmd = useAtomCommand(workspaceProfileEnvironment.renameWorkspace);
  const deleteWorkspaceCmd = useAtomCommand(workspaceProfileEnvironment.deleteWorkspace);
  const setDefaultWorkspaceCmd = useAtomCommand(workspaceProfileEnvironment.setDefaultWorkspace);
  const setThreadVisibilityCmd = useAtomCommand(workspaceProfileEnvironment.setThreadVisibility);

  const effectiveEnvironmentId =
    targetEnvironmentId !== undefined
      ? targetEnvironmentId
      : (primaryEnvironmentId ?? syncedState.environmentId);

  const targetDefaultWorkspaceId =
    (effectiveEnvironmentId !== null
      ? serverConfigs.get(effectiveEnvironmentId)?.settings.defaultWorkspaceId
      : undefined) ?? syncedState.defaultWorkspaceId;
  const effectiveSessionState = useAtomValue(
    effectiveEnvironmentId !== null
      ? environmentSession.sessionStateValueAtom(effectiveEnvironmentId)
      : EMPTY_NULL_SESSION_ATOM,
  );
  const normalized = normalizeWorkspaceProfiles(syncedState.workspaces, targetDefaultWorkspaceId);
  const activeWorkspace = resolveActiveWorkspaceForEnvironment(
    { workspaces: normalized.workspaces, defaultWorkspaceId: normalized.defaultWorkspaceId },
    activeWorkspaceIdByEnvironment,
    effectiveEnvironmentId,
    localActiveWorkspaceId,
    effectiveSessionState?.workspaceProfileId ?? null,
  );

  const subscribedEnvironmentIds =
    effectiveEnvironmentId !== null && !environmentIds.includes(effectiveEnvironmentId)
      ? [...environmentIds, effectiveEnvironmentId]
      : environmentIds;
  const statesByEnvironment = useAtomValue(
    webWorkspaceThreadStatesMapAtom(JSON.stringify(subscribedEnvironmentIds)),
  );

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

  const queryHelpers = createWorkspaceProfileQueryHelpers({
    workspaces: normalized.workspaces,
    statesByEnvironment,
    lookupThreadShell,
    resolveEnvContext: (environmentId) => {
      const settings = serverConfigs.get(environmentId)?.settings;
      const normalizedEnv = normalizeWorkspaceProfiles(
        syncedState.workspaces.length > 0 ? syncedState.workspaces : settings?.workspaces,
        settings?.defaultWorkspaceId ?? DEFAULT_WORKSPACE_PROFILE_ID,
      );
      return {
        workspaces: normalizedEnv.workspaces,
        defaultWorkspaceId: normalizedEnv.defaultWorkspaceId,
        activeWorkspace: resolveActiveWorkspaceForEnvironment(
          {
            workspaces: normalizedEnv.workspaces,
            defaultWorkspaceId: normalizedEnv.defaultWorkspaceId,
          },
          activeWorkspaceIdByEnvironment,
          environmentId,
          localActiveWorkspaceId,
          environmentId === effectiveEnvironmentId
            ? (effectiveSessionState?.workspaceProfileId ?? null)
            : null,
        ),
        statesForEnv:
          statesByEnvironment.get(environmentId) ?? EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
      };
    },
  });

  const actions = createWorkspaceProfileActions({
    workspaces: normalized.workspaces,
    activeWorkspace,
    effectiveEnvironmentId,
    lookupThreadShell,
    resolveAffinityThreadRef: queryHelpers.resolveAffinityThreadRef,
    resolveMutationTargets: (explicitEnvId) => {
      if (explicitEnvId) return [explicitEnvId];
      const writable = readConnectedWritableEnvironmentIds();
      if (writable.length > 0) return writable;
      return effectiveEnvironmentId !== null ? [effectiveEnvironmentId] : [];
    },
    commands: {
      createWorkspace: createWorkspaceCmd,
      renameWorkspace: renameWorkspaceCmd,
      deleteWorkspace: deleteWorkspaceCmd,
      setDefaultWorkspace: setDefaultWorkspaceCmd,
      setThreadVisibility: setThreadVisibilityCmd,
    },
    onDeletedActiveWorkspace: (defaultWorkspaceId) =>
      selectActiveWorkspaceForEnvironment(defaultWorkspaceId, effectiveEnvironmentId),
  });

  const concreteWorkspaces = getConcreteWorkspaceProfiles(normalized.workspaces);

  return {
    environmentId: effectiveEnvironmentId,
    workspaces: normalized.workspaces,
    concreteWorkspaces,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    activeWorkspace,
    activeWorkspaceId: activeWorkspace.id,
    hasMultipleWorkspaces: concreteWorkspaces.length > 1,
    statesByEnvironment,
    ...queryHelpers,
    selectWorkspace: (workspaceId: T3WorkspaceProfileId, envId?: EnvironmentId | null) =>
      selectActiveWorkspaceForEnvironment(
        workspaceId,
        envId !== undefined ? envId : effectiveEnvironmentId,
      ),
    ...actions,
  };
}
