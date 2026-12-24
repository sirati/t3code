import {
  createSessionWorkspaceObserver,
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

/**
 * Observes server-assigned per-session `workspaceProfileId` across connected environments
 * (via both session state and live auth access snapshots) and adopts changes into mobile
 * preferences without overriding later manual local workspace switches.
 */
export function createMobileSessionWorkspaceSyncRuntime(
  deps: MobileSessionWorkspaceSyncRuntimeDeps,
) {
  const sessionUnsubscribes = new Map<EnvironmentId, () => void>();
  const accessUnsubscribes = new Map<EnvironmentId, () => void>();
  let observedSeededFromPreferences = false;

  const persistObservedSessionWorkspace = (
    envId: EnvironmentId,
    workspaceId: T3WorkspaceProfileId | null,
    adopt: boolean,
  ) => {
    if (!adopt) {
      const preferencesResult = deps.registry.get(deps.preferencesAtom);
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
    deps.updatePreferences((current) => {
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

  const sessionWorkspaceObserver = createSessionWorkspaceObserver({
    workspaceExists: (workspaceId) =>
      deps.readWorkspaces().some((workspace) => workspace.id === workspaceId),
    onAdopt: (envId, workspaceId) => {
      persistObservedSessionWorkspace(envId, workspaceId, true);
    },
    onObservedChange: (envId, workspaceId, { adopted }) => {
      if (adopted) return;
      persistObservedSessionWorkspace(envId, workspaceId, false);
    },
  });

  const ensureObservedSeeded = (): boolean => {
    const preferencesResult = deps.registry.get(deps.preferencesAtom);
    if (!AsyncResult.isSuccess(preferencesResult)) return false;
    if (!observedSeededFromPreferences) {
      observedSeededFromPreferences = true;
      sessionWorkspaceObserver.seed(preferencesResult.value.observedSessionWorkspaces);
    }
    return true;
  };

  const observeSessionWorkspace = (
    envId: EnvironmentId,
    observed: T3WorkspaceProfileId | null | undefined,
  ) => {
    if (!ensureObservedSeeded()) return;
    sessionWorkspaceObserver.observe(envId, observed);
  };

  const inspectAccessSnapshot = (envId: EnvironmentId) => {
    const result = deps.registry.get(deps.accessChangesAtom(envId));
    const event = AsyncResult.getOrElse(result, () => null);
    if (event?.type !== "snapshot") return;
    const current = event.payload.clientSessions.find((session) => session.current);
    if (current !== undefined) {
      observeSessionWorkspace(envId, current.workspaceProfileId);
    }
  };

  const syncAccessWatcher = (envId: EnvironmentId) => {
    if (!deps.canReadAccess(envId)) {
      const existing = accessUnsubscribes.get(envId);
      if (existing) {
        existing();
        accessUnsubscribes.delete(envId);
      }
      return;
    }
    if (accessUnsubscribes.has(envId)) {
      inspectAccessSnapshot(envId);
      return;
    }
    const atom = deps.accessChangesAtom(envId);
    const checkAccess = () => inspectAccessSnapshot(envId);
    accessUnsubscribes.set(envId, deps.registry.subscribe(atom, checkAccess));
    checkAccess();
  };

  const inspectSessionState = (envId: EnvironmentId) => {
    const state = AsyncResult.getOrElse(
      deps.registry.get(deps.sessionStateAtom(envId)),
      () => null,
    );
    if (state?.authenticated) {
      observeSessionWorkspace(envId, state.workspaceProfileId);
    }
    syncAccessWatcher(envId);
  };

  const syncWatchers = () => {
    const activeIds = new Set(deps.registry.get(deps.activeEnvironmentIdsAtom));
    for (const [envId, unsub] of sessionUnsubscribes) {
      if (!activeIds.has(envId)) {
        unsub();
        sessionUnsubscribes.delete(envId);
        sessionWorkspaceObserver.clearPending(envId);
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
      const onSessionUpdate = () => {
        inspectSessionState(envId);
      };
      sessionUnsubscribes.set(
        envId,
        deps.registry.subscribe(deps.sessionStateAtom(envId), onSessionUpdate),
      );
      onSessionUpdate();
    }
    if (ensureObservedSeeded()) {
      sessionWorkspaceObserver.recheckPending();
    }
  };

  const onPreferencesUpdate = () => {
    const wasSeeded = observedSeededFromPreferences;
    if (ensureObservedSeeded() && !wasSeeded) {
      for (const envId of deps.registry.get(deps.activeEnvironmentIdsAtom)) {
        inspectSessionState(envId);
      }
      sessionWorkspaceObserver.recheckPending();
    }
  };

  const unsubscribes = [
    deps.registry.subscribe(deps.activeEnvironmentIdsAtom, syncWatchers),
    deps.registry.subscribe(deps.preferencesAtom, onPreferencesUpdate),
  ];
  syncWatchers();

  return {
    syncWatchers,
    dispose: () => {
      for (const unsub of unsubscribes) unsub();
      for (const unsub of sessionUnsubscribes.values()) unsub();
      sessionUnsubscribes.clear();
      for (const unsub of accessUnsubscribes.values()) unsub();
      accessUnsubscribes.clear();
      sessionWorkspaceObserver.reset();
    },
  };
}
