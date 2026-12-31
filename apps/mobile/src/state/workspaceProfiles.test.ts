import {
  AuthAccessReadScope,
  type AuthAccessStreamEvent,
  type AuthSessionState,
  AuthStandardClientScopes,
  sessionGrantsScope,
} from "@t3tools/contracts/auth";
import { AuthSessionId, EnvironmentId, IsoDateTime } from "@t3tools/contracts/baseSchemas";
import { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import {
  DEFAULT_WORKSPACE_PROFILE,
  type T3WorkspaceProfile,
} from "@t3tools/contracts/workspaceProfiles";
import * as DateTime from "effect/DateTime";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it } from "vite-plus/test";

import type { Preferences } from "../persistence/mobile-preferences";
import {
  createMobileSessionWorkspaceSyncRuntime,
  resolveMobileActiveWorkspace,
} from "./workspaceProfilesSyncRuntime";

const ENV_PAPA = EnvironmentId.make("env-papa");
const JOLLY_ID = T3WorkspaceProfileId.make("jolly");
const WORK_ID = T3WorkspaceProfileId.make("work");

const JOLLY_PROFILE: T3WorkspaceProfile = {
  id: JOLLY_ID,
  name: "Jolly",
  createdAt: IsoDateTime.make("2026-04-02T00:00:00.000Z"),
  threadViews: [],
  mailboxQueueDeferrals: [],
};

const WORK_PROFILE: T3WorkspaceProfile = {
  id: WORK_ID,
  name: "Work",
  createdAt: IsoDateTime.make("2026-04-03T00:00:00.000Z"),
  threadViews: [],
  mailboxQueueDeferrals: [],
};

const ALL_WORKSPACES: ReadonlyArray<T3WorkspaceProfile> = [
  DEFAULT_WORKSPACE_PROFILE,
  JOLLY_PROFILE,
  WORK_PROFILE,
];

function makeSessionState(workspaceProfileId: T3WorkspaceProfileId | null): AuthSessionState {
  return {
    authenticated: true,
    auth: {
      policy: "remote-reachable",
      bootstrapMethods: [],
      sessionMethods: ["dpop-access-token"],
      sessionCookieName: "t3_session",
    },
    scopes: [...AuthStandardClientScopes],
    permissions: [...AuthStandardClientScopes],
    sessionMethod: "dpop-access-token",
    sessionId: AuthSessionId.make("sess-jolly"),
    workspaceProfileId,
  };
}

function makeAccessSnapshot(
  workspaceProfileId: T3WorkspaceProfileId | null,
): AuthAccessStreamEvent {
  return {
    version: 1,
    revision: 1,
    type: "snapshot",
    payload: {
      pairingLinks: [],
      connectDevices: [
        {
          proofKeyThumbprint: "jolly-key",
          verificationCode: "JOLY-1234",
          client: { label: "Jolly", deviceType: "mobile", os: "Android" },
          approvedAt: DateTime.makeUnsafe("2026-04-01T00:00:00.000Z"),
          workspaceProfileId,
        },
      ],
      clientSessions: [
        {
          sessionId: AuthSessionId.make("sess-jolly"),
          subject: "cloud-connect",
          scopes: [...AuthStandardClientScopes],
          method: "dpop-access-token",
          client: { label: "T3 Connect", deviceType: "mobile", os: "Android" },
          issuedAt: DateTime.makeUnsafe("2026-04-10T00:00:00.000Z"),
          expiresAt: DateTime.makeUnsafe("2026-05-10T00:00:00.000Z"),
          lastConnectedAt: DateTime.makeUnsafe("2026-04-10T01:00:00.000Z"),
          connected: true,
          current: true,
          proofKeyThumbprint: "jolly-key",
          workspaceProfileId,
        },
      ],
    },
  };
}

function createHarness(initialPreferences: Preferences = {}) {
  const registry = AtomRegistry.make();
  const activeEnvironmentIdsAtom = Atom.make<ReadonlyArray<EnvironmentId>>([ENV_PAPA]).pipe(
    Atom.keepAlive,
  );
  const preferencesAtom = Atom.make<AsyncResult.AsyncResult<Preferences>>(
    AsyncResult.success(initialPreferences),
  ).pipe(Atom.keepAlive);
  let workspaces: ReadonlyArray<T3WorkspaceProfile> = ALL_WORKSPACES;
  const sessionAtoms = new Map<
    EnvironmentId,
    Atom.Writable<
      AsyncResult.AsyncResult<AuthSessionState>,
      AsyncResult.AsyncResult<AuthSessionState>
    >
  >();
  const accessAtoms = new Map<
    EnvironmentId,
    Atom.Writable<
      AsyncResult.AsyncResult<AuthAccessStreamEvent>,
      AsyncResult.AsyncResult<AuthAccessStreamEvent>
    >
  >();

  const sessionAtomFor = (envId: EnvironmentId) => {
    let atom = sessionAtoms.get(envId);
    if (!atom) {
      atom = Atom.make<AsyncResult.AsyncResult<AuthSessionState>>(AsyncResult.initial()).pipe(
        Atom.keepAlive,
      );
      sessionAtoms.set(envId, atom);
    }
    return atom;
  };

  const accessAtomFor = (envId: EnvironmentId) => {
    let atom = accessAtoms.get(envId);
    if (!atom) {
      atom = Atom.make<AsyncResult.AsyncResult<AuthAccessStreamEvent>>(AsyncResult.initial()).pipe(
        Atom.keepAlive,
      );
      accessAtoms.set(envId, atom);
    }
    return atom;
  };

  const readPreferences = (): Preferences => {
    const result = registry.get(preferencesAtom);
    return AsyncResult.isSuccess(result) ? result.value : {};
  };

  const readActiveWorkspace = () =>
    resolveMobileActiveWorkspace({
      workspaces,
      defaultWorkspaceId: DEFAULT_WORKSPACE_PROFILE.id,
      activeWorkspaceId: readPreferences().activeWorkspaceId,
      sessionWorkspaceProfileIds: registry.get(activeEnvironmentIdsAtom).map((envId) => {
        const session = AsyncResult.getOrElse(registry.get(sessionAtomFor(envId)), () => null);
        return session?.workspaceProfileId ?? null;
      }),
    });

  const start = () =>
    createMobileSessionWorkspaceSyncRuntime({
      registry,
      activeEnvironmentIdsAtom,
      preferencesAtom,
      readWorkspaces: () => workspaces,
      sessionStateAtom: sessionAtomFor,
      canReadAccess: (envId) => {
        const session = AsyncResult.getOrElse(registry.get(sessionAtomFor(envId)), () => null);
        return session !== null && sessionGrantsScope(session, AuthAccessReadScope);
      },
      accessChangesAtom: accessAtomFor,
      updatePreferences: (transform) => {
        const current = readPreferences();
        const patch = transform(current);
        if (Object.keys(patch).length > 0) {
          registry.set(preferencesAtom, AsyncResult.success({ ...current, ...patch }));
        }
      },
    });

  return {
    registry,
    preferencesAtom,
    sessionAtomFor,
    accessAtomFor,
    readPreferences,
    readActiveWorkspace,
    setWorkspaces: (next: ReadonlyArray<T3WorkspaceProfile>) => {
      workspaces = next;
    },
    start,
  };
}

describe("mobile workspaceProfiles session workspace adoption", () => {
  it("defaults activeWorkspace to sessionState.workspaceProfileId when no local activeWorkspaceId is saved", () => {
    const harness = createHarness({});
    harness.registry.set(
      harness.sessionAtomFor(ENV_PAPA),
      AsyncResult.success(makeSessionState(JOLLY_ID)),
    );

    expect(harness.readActiveWorkspace().id).toBe(JOLLY_ID);
    harness.registry.dispose();
  });

  it("adopts live server-assigned workspaceProfileId changes via accessChanges and still allows local switching", () => {
    const harness = createHarness({ activeWorkspaceId: DEFAULT_WORKSPACE_PROFILE.id });
    harness.registry.set(
      harness.sessionAtomFor(ENV_PAPA),
      AsyncResult.success(makeSessionState(null)),
    );

    const runtime = harness.start();
    try {
      harness.registry.set(
        harness.accessAtomFor(ENV_PAPA),
        AsyncResult.success(makeAccessSnapshot(null)),
      );
      expect(harness.readActiveWorkspace().id).toBe(DEFAULT_WORKSPACE_PROFILE.id);

      // Server assigns Jolly workspace to this mobile client -> Mobile immediately adopts Jolly.
      harness.registry.set(
        harness.accessAtomFor(ENV_PAPA),
        AsyncResult.success(makeAccessSnapshot(JOLLY_ID)),
      );
      expect(harness.readActiveWorkspace().id).toBe(JOLLY_ID);

      // User manually switches to Work locally -> re-emitting Jolly on server does not override local choice.
      harness.registry.set(
        harness.preferencesAtom,
        AsyncResult.success({ ...harness.readPreferences(), activeWorkspaceId: WORK_ID }),
      );
      harness.registry.set(
        harness.accessAtomFor(ENV_PAPA),
        AsyncResult.success(makeAccessSnapshot(JOLLY_ID)),
      );
      expect(harness.readActiveWorkspace().id).toBe(WORK_ID);

      // Server clears assignment back to null (e.g. reset to fallback or deleted workspace).
      harness.registry.set(
        harness.accessAtomFor(ENV_PAPA),
        AsyncResult.success(makeAccessSnapshot(null)),
      );
      expect(harness.readPreferences().observedSessionWorkspaces?.[ENV_PAPA]).toBeNull();
    } finally {
      runtime.dispose();
      harness.registry.dispose();
    }
  });

  it("adopts an offline server assignment on app launch when observedSessionWorkspaces recorded the prior value", () => {
    const harness = createHarness({
      activeWorkspaceId: DEFAULT_WORKSPACE_PROFILE.id,
      observedSessionWorkspaces: { [ENV_PAPA]: null },
    });
    harness.registry.set(
      harness.sessionAtomFor(ENV_PAPA),
      AsyncResult.success(makeSessionState(JOLLY_ID)),
    );

    const runtime = harness.start();
    try {
      expect(harness.readActiveWorkspace().id).toBe(JOLLY_ID);
      expect(harness.readPreferences().observedSessionWorkspaces?.[ENV_PAPA]).toBe(JOLLY_ID);
    } finally {
      runtime.dispose();
      harness.registry.dispose();
    }
  });
});
