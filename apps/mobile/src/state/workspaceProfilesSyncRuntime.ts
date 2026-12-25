import {
  createSessionWorkspaceSyncRuntime,
  resolveActiveWorkspaceForEnvironment,
} from "@t3tools/client-runtime/state/workspace-profiles";
import {
  type AuthAccessStreamEvent,
  type AuthSessionState,
  type EnvironmentId,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts";
import { AsyncResult, type Atom, type AtomRegistry } from "effect/reactivity";

import type { Preferences } from "../persistence/mobile-preferences";

export function resolveMobileActiveWorkspace(input: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly activeWorkspaceId: T3WorkspaceProfileId | undefined;
  readonly sessionWorkspaceProfileIds: Iterable<T3WorkspaceProfileId | null | undefined>;
}): T3WorkspaceProfile {
  let sessionWorkspaceProfileId: T3WorkspaceProfileId | null = null;
  for (const assigned of input.sessionWorkspaceProfileIds) {
    if (assigned != null && input.workspaces.some((workspace) => workspace.id === assigned)) {
      sessionWorkspaceProfileId = assigned;
      break;
    }
  }
  return resolveActiveWorkspaceForEnvironment(
    {
      workspaces: input.workspaces,
      defaultWorkspaceId: input.defaultWorkspaceId,
    },
    undefined,
    null,
    input.activeWorkspaceId ?? null,
    sessionWorkspaceProfileId,
  );
}

export function createMobileObservedSessionWorkspaceAdapter(input: {
  readonly registry: AtomRegistry.AtomRegistry;
  readonly preferencesAtom: Atom.Atom<AsyncResult.AsyncResult<Preferences>>;
  readonly updatePreferences: (transform: (current: Preferences) => Partial<Preferences>) => void;
}) {
  const persist = (
    envId: EnvironmentId,
    workspaceId: T3WorkspaceProfileId | null,
    adopt: boolean,
  ) => {
    if (!adopt) {
      const preferencesResult = input.registry.get(input.preferencesAtom);
      if (!AsyncResult.isSuccess(preferencesResult)) return;
      const existing = preferencesResult.value.observedSessionWorkspaces;
      if (
        existing !== undefined &&
        Object.prototype.hasOwnProperty.call(existing, envId) &&
        existing[envId] === workspaceId
      ) {
        return;
      }
    }
    input.updatePreferences((current) => {
      const existing = current.observedSessionWorkspaces;
      const nextObserved = { ...existing, [envId]: workspaceId };
      if (adopt && workspaceId !== null) {
        return {
          activeWorkspaceId: workspaceId,
          observedSessionWorkspaces: nextObserved,
        };
      }
      if (
        existing !== undefined &&
        Object.prototype.hasOwnProperty.call(existing, envId) &&
        existing[envId] === workspaceId
      ) {
        return {};
      }
      return { observedSessionWorkspaces: nextObserved };
    });
  };

  return {
    readInitialObserved: () => {
      const preferencesResult = input.registry.get(input.preferencesAtom);
      if (!AsyncResult.isSuccess(preferencesResult)) {
        return { ready: false as const };
      }
      return {
        ready: true as const,
        observed: preferencesResult.value.observedSessionWorkspaces,
      };
    },
    onAdopt: (envId: EnvironmentId, workspaceId: T3WorkspaceProfileId) =>
      persist(envId, workspaceId, true),
    onObservedChange: (
      envId: EnvironmentId,
      workspaceId: T3WorkspaceProfileId | null,
      details: { readonly adopted: boolean },
    ) => {
      if (!details.adopted) persist(envId, workspaceId, false);
    },
  };
}

export interface MobileSessionWorkspaceSyncRuntimeDeps {
  readonly registry: AtomRegistry.AtomRegistry;
  readonly activeEnvironmentIdsAtom: Atom.Atom<ReadonlyArray<EnvironmentId>>;
  readonly preferencesAtom: Atom.Atom<AsyncResult.AsyncResult<Preferences>>;
  readonly readWorkspaces: () => ReadonlyArray<Pick<T3WorkspaceProfile, "id">>;
  readonly sessionStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<AuthSessionState, unknown>>;
  readonly canReadAccess: (environmentId: EnvironmentId) => boolean;
  readonly accessChangesAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<AuthAccessStreamEvent, unknown>>;
  readonly updatePreferences: (transform: (current: Preferences) => Partial<Preferences>) => void;
}

export function createMobileSessionWorkspaceSyncRuntime(
  deps: MobileSessionWorkspaceSyncRuntimeDeps,
) {
  const adapter = createMobileObservedSessionWorkspaceAdapter(deps);
  return createSessionWorkspaceSyncRuntime({
    registry: deps.registry,
    activeEnvironmentIdsAtom: deps.activeEnvironmentIdsAtom,
    readWorkspaces: deps.readWorkspaces,
    sessionStateAtom: deps.sessionStateAtom,
    canReadAccess: deps.canReadAccess,
    accessChangesAtom: deps.accessChangesAtom,
    onAdopt: adapter.onAdopt,
    onObservedChange: adapter.onObservedChange,
    readInitialObserved: adapter.readInitialObserved,
    readinessAtom: deps.preferencesAtom,
  });
}
