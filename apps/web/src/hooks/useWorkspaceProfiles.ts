import { RegistryContext, useAtomValue } from "@effect/atom-react";
import {
  DEFAULT_WORKSPACE_PROFILE_ID,
  createWorkspaceProfileId,
  getConcreteWorkspaceProfiles,
  normalizeWorkspaceProfiles,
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
  EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
  countUnsettledThreadsInWorkspace,
  isSubthreadWithoutWorkspaceAffinity,
  isThreadSeenByWorkspace,
  isThreadVisibleInWorkspace,
  projectThreadShellForWorkspace,
  resolveActiveWorkspaceForEnvironment,
  resolveOtherOwnerWorkspaceNames,
  resolveThreadOriginWorkspace,
  resolveThreadRowSentFromLabel,
  resolveThreadVisibleWorkspaceIds,
  resolveThreadWorkspacePlacement,
  resolveWorkspaceAffinityOwner,
  shouldLabelArchiveEverywhere,
  type EnvironmentWorkspaceThreadStates,
  type ProjectableWorkspaceThreadShell,
  type ThreadWorkspacePlacement,
  type WorkspaceAffinityThreadNode,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { Atom } from "effect/reactivity";
import { mSource, type M } from "gt-react";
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
  workspaceProfileEnvironment,
} from "../state/workspaceProfiles";

const EMPTY_NULL_SESSION_ATOM = Atom.make(
  null as { readonly workspaceProfileId?: T3WorkspaceProfileId | null } | null,
);

const environmentWorkspaceThreadStatesMapAtom = Atom.family((key: string) => {
  const environmentIds = JSON.parse(key) as ReadonlyArray<EnvironmentId>;
  return Atom.make((get) => {
    const map = new Map<EnvironmentId, EnvironmentWorkspaceThreadStates>();
    for (const environmentId of environmentIds) {
      map.set(environmentId, get(workspaceProfileEnvironment.statesAtom(environmentId)));
    }
    return map as ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>;
  }).pipe(Atom.withLabel(`web-workspace-thread-states-map:${key}`));
});

export function useEnvironmentWorkspaceThreadStatesMap(
  environmentIds: ReadonlyArray<EnvironmentId>,
): ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates> {
  const key = JSON.stringify(environmentIds);
  return useAtomValue(environmentWorkspaceThreadStatesMapAtom(key));
}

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
  const statesByEnvironment = useEnvironmentWorkspaceThreadStatesMap(subscribedEnvironmentIds);

  const resolveEnvWorkspaces = (environmentId: EnvironmentId) => {
    const settings = serverConfigs.get(environmentId)?.settings;
    const normalizedEnv = normalizeWorkspaceProfiles(
      syncedState.workspaces.length > 0 ? syncedState.workspaces : settings?.workspaces,
      settings?.defaultWorkspaceId ?? DEFAULT_WORKSPACE_PROFILE_ID,
    );
    const envActiveWorkspace = resolveActiveWorkspaceForEnvironment(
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
    );
    const statesForEnv =
      statesByEnvironment.get(environmentId) ?? EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES;
    return {
      workspaces: normalizedEnv.workspaces,
      defaultWorkspaceId: normalizedEnv.defaultWorkspaceId,
      activeWorkspace: envActiveWorkspace,
      statesForEnv,
    };
  };

  const resolveMutationTargets = (explicitEnvId?: EnvironmentId): ReadonlyArray<EnvironmentId> => {
    if (explicitEnvId) return [explicitEnvId];
    const writable = readConnectedWritableEnvironmentIds();
    if (writable.length > 0) return writable;
    return effectiveEnvironmentId !== null ? [effectiveEnvironmentId] : [];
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
    const {
      activeWorkspace: envActiveWorkspace,
      defaultWorkspaceId,
      statesForEnv,
    } = resolveEnvWorkspaces(ownerEnvId);
    return isThreadSeenByWorkspace({
      workspaceId: envActiveWorkspace.id,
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
    const {
      workspaces,
      activeWorkspace: envActiveWorkspace,
      defaultWorkspaceId,
      statesForEnv,
    } = resolveEnvWorkspaces(ownerEnvId);
    return isThreadVisibleInWorkspace({
      workspaceId: envActiveWorkspace.id,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      statesLoaded: statesForEnv.loaded,
      archivedAt: owner.isSubthread ? (owner.ownerThread?.archivedAt ?? null) : thread.archivedAt,
      workspaces,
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
    const {
      workspaces,
      activeWorkspace: envActiveWorkspace,
      defaultWorkspaceId,
      statesForEnv,
    } = resolveEnvWorkspaces(ownerEnvId);
    return resolveThreadWorkspacePlacement({
      activeWorkspaceId: envActiveWorkspace.id,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      statesLoaded: statesForEnv.loaded,
      threadArchivedAt: owner.isSubthread
        ? (owner.ownerThread?.archivedAt ?? null)
        : thread.archivedAt,
      threadSettledOverride: owner.isSubthread
        ? (owner.ownerThread?.settledOverride ?? null)
        : thread.settledOverride,
    });
  };

  const isThreadInOtherWorkspaces = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "settledOverride" | "lineage" | "delegatedFrom"
    >,
  ): boolean => getThreadPlacement(thread) === "otherWorkspaces";

  const getVisibleWorkspaceIds = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
    >,
  ): ReadonlySet<T3WorkspaceProfileId> => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvWorkspaces(ownerEnvId);
    return resolveThreadVisibleWorkspaceIds({
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      archivedAt: owner.isSubthread ? (owner.ownerThread?.archivedAt ?? null) : thread.archivedAt,
    });
  };

  const projectThreadForActiveWorkspace = <T extends ProjectableWorkspaceThreadShell>(
    thread: T,
  ): T => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) {
      return thread;
    }
    const {
      workspaces,
      activeWorkspace: envActiveWorkspace,
      defaultWorkspaceId,
      statesForEnv,
    } = resolveEnvWorkspaces(thread.environmentId);
    return projectThreadShellForWorkspace(thread, {
      activeWorkspace: envActiveWorkspace,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      statesLoaded: statesForEnv.loaded,
    });
  };

  const getOtherOwnerNames = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ): ReadonlyArray<string> => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const {
      workspaces,
      activeWorkspace: envActiveWorkspace,
      defaultWorkspaceId,
      statesForEnv,
    } = resolveEnvWorkspaces(ownerEnvId);
    return resolveOtherOwnerWorkspaceNames({
      activeWorkspaceId: envActiveWorkspace.id,
      defaultWorkspaceId,
      workspaces,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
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
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvWorkspaces(ownerEnvId);
    return resolveThreadOriginWorkspace({
      defaultWorkspaceId,
      workspaces,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
    });
  };

  /**
   * Returns `"Sent from <Name>"` ONLY when multiple concrete workspaces exist AND this active
   * concrete workspace has an unread explicit share (`sentFromWorkspaceId`) from another workspace.
   */
  const getSentFromLabel = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
    resolve: M = mSource,
  ): string | null => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) return null;
    const {
      workspaces,
      activeWorkspace: envActiveWorkspace,
      statesForEnv,
    } = resolveEnvWorkspaces(thread.environmentId);
    return resolveThreadRowSentFromLabel(
      {
        workspaces,
        activeWorkspaceId: envActiveWorkspace.id,
        statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      },
      resolve,
    );
  };

  const shouldArchiveEverywhere = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "settledOverride" | "lineage" | "delegatedFrom"
    >,
  ): boolean => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) return false;
    const {
      workspaces,
      activeWorkspace: envActiveWorkspace,
      defaultWorkspaceId,
      statesForEnv,
    } = resolveEnvWorkspaces(thread.environmentId);
    return shouldLabelArchiveEverywhere({
      activeWorkspaceId: envActiveWorkspace.id,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      statesLoaded: statesForEnv.loaded,
      threadArchivedAt: thread.archivedAt,
      threadSettledOverride: thread.settledOverride,
    });
  };

  const countUnsettledThreads = (workspaceId: T3WorkspaceProfileId): number =>
    countUnsettledThreadsInWorkspace({ workspaceId, statesByEnvironment });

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
    resolveAffinityThreadRef,
    getThreadStates,
    getThreadPlacement,
    isThreadInOtherWorkspaces,
    isThreadSeenByActiveWorkspace,
    isThreadVisibleInActiveWorkspace,
    getVisibleWorkspaceIds,
    projectThreadForActiveWorkspace,
    getOtherOwnerNames,
    getThreadOriginWorkspace,
    getSentFromLabel,
    shouldArchiveEverywhere,
    countUnsettledThreads,
    selectWorkspace: (workspaceId: T3WorkspaceProfileId, envId?: EnvironmentId | null) =>
      selectActiveWorkspaceForEnvironment(
        workspaceId,
        envId !== undefined ? envId : effectiveEnvironmentId,
      ),
    createWorkspace: async (input: {
      readonly name: string;
      readonly includeExistingThreads: boolean;
      readonly environmentId?: EnvironmentId;
    }): Promise<T3WorkspaceProfile | null> => {
      const targetIds = resolveMutationTargets(input.environmentId);
      if (targetIds.length === 0) return null;
      const cleanName = sanitizeWorkspaceProfileName(input.name);
      const existingIds = new Set(normalized.workspaces.map((ws) => ws.id));
      const sharedId = createWorkspaceProfileId(cleanName, existingIds);
      const results = await Promise.all(
        targetIds.map((envId) =>
          createWorkspaceCmd({
            environmentId: envId,
            input: {
              id: sharedId,
              name: cleanName,
              includeExistingThreads: input.includeExistingThreads,
              sourceWorkspaceId: activeWorkspace.id,
              ...(input.includeExistingThreads
                ? {
                    initialThreadViews: activeWorkspace.threadViews,
                    initialMailboxQueueDeferrals: activeWorkspace.mailboxQueueDeferrals,
                    ...(activeWorkspace.defaultViewPinnedThreadKeys !== undefined
                      ? {
                          initialDefaultViewPinnedThreadKeys:
                            activeWorkspace.defaultViewPinnedThreadKeys,
                        }
                      : {}),
                    ...(activeWorkspace.defaultViewGroups !== undefined
                      ? { initialDefaultViewGroups: activeWorkspace.defaultViewGroups }
                      : {}),
                  }
                : {}),
            },
          }),
        ),
      );
      const firstSuccess = results.find((result) => result._tag === "Success");
      return firstSuccess ? firstSuccess.value.workspace : null;
    },
    renameWorkspace: async (input: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly name: string;
      readonly environmentId?: EnvironmentId;
    }): Promise<boolean> => {
      const targetIds = resolveMutationTargets(input.environmentId);
      if (targetIds.length === 0) return false;
      const results = await Promise.all(
        targetIds.map((envId) =>
          renameWorkspaceCmd({
            environmentId: envId,
            input: { workspaceId: input.workspaceId, name: input.name },
          }),
        ),
      );
      return results.some((result) => result._tag === "Success");
    },
    deleteWorkspace: async (input: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly unsettledThreadsAction?: WorkspaceProfileDeleteUnsettledThreadsAction | undefined;
      readonly environmentId?: EnvironmentId;
    }): Promise<boolean> => {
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
      if (firstSuccess && activeWorkspace.id === input.workspaceId) {
        await selectActiveWorkspaceForEnvironment(
          firstSuccess.value.defaultWorkspaceId,
          effectiveEnvironmentId,
        );
      }
      return firstSuccess !== undefined;
    },
    setDefaultWorkspace: async (input: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly environmentId?: EnvironmentId;
    }): Promise<boolean> => {
      const envId = input.environmentId ?? effectiveEnvironmentId;
      if (!envId) return false;
      const result = await setDefaultWorkspaceCmd({
        environmentId: envId,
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
