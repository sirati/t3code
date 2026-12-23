import {
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  type ServerConfig,
  type ServerSettings,
  type ServerSettingsPatch,
  type ThreadView,
} from "@t3tools/contracts";
import {
  resolveActiveThreadView,
  setThreadGroupsInView,
} from "@t3tools/client-runtime/state/thread-list";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
import { describe, expect, it } from "vite-plus/test";

import type { Preferences } from "../persistence/mobile-preferences";
import { createMobileThreadViewsSyncRuntime } from "./threadViewsSyncRuntime";

const envLaptop = EnvironmentId.make("env-laptop");
const envPapa = EnvironmentId.make("env-papa");
const envReadOnly = EnvironmentId.make("env-readonly");

const inboxView: ThreadView = {
  id: "view-inbox",
  name: "Inbox",
  mode: "mailbox",
  projectKeys: [],
  hiddenThreadKeys: [],
  workingVisibility: "shelf",
  pinnedBehavior: "follow-working",
  pinMode: "separate",
  pinnedThreadKeys: [],
  unpinnedThreadKeys: [],
  groupMode: "separate",
  threadGroups: [],
  ungroupedThreadKeys: [],
  mailboxSnoozes: [],
};

function createHarness() {
  const registry = AtomRegistry.make();
  const serverConfigsAtom = Atom.make<ReadonlyMap<EnvironmentId, Pick<ServerConfig, "settings">>>(
    new Map(),
  ).pipe(Atom.keepAlive);
  const preferencesAtom = Atom.make<AsyncResult.AsyncResult<Preferences>>(
    AsyncResult.success({}),
  ).pipe(Atom.keepAlive);
  const connectionAtoms = new Map<
    EnvironmentId,
    Atom.Writable<
      AsyncResult.AsyncResult<{ readonly phase: string; readonly generation: number }>,
      AsyncResult.AsyncResult<{ readonly phase: string; readonly generation: number }>
    >
  >();
  const writableAtoms = new Map<EnvironmentId, Atom.Writable<boolean, boolean>>();
  const updateCalls: Array<{
    readonly environmentId: EnvironmentId;
    readonly patch: ServerSettingsPatch;
  }> = [];

  const connectionAtomFor = (environmentId: EnvironmentId) => {
    let atom = connectionAtoms.get(environmentId);
    if (!atom) {
      atom = Atom.make<
        AsyncResult.AsyncResult<{ readonly phase: string; readonly generation: number }>
      >(AsyncResult.initial()).pipe(Atom.keepAlive);
      connectionAtoms.set(environmentId, atom);
    }
    return atom;
  };

  const writableAtomFor = (environmentId: EnvironmentId) => {
    let atom = writableAtoms.get(environmentId);
    if (!atom) {
      atom = Atom.make(false).pipe(Atom.keepAlive);
      writableAtoms.set(environmentId, atom);
    }
    return atom;
  };

  const runtime = createMobileThreadViewsSyncRuntime({
    registry,
    serverConfigsAtom,
    preferencesAtom,
    connectionStateAtom: connectionAtomFor,
    canWriteSettingsAtom: writableAtomFor,
    savePreferences: (patch) => {
      const current = registry.get(preferencesAtom);
      const existing = AsyncResult.isSuccess(current) ? current.value : {};
      registry.set(preferencesAtom, AsyncResult.success({ ...existing, ...patch }));
    },
    sendUpdateSettings: (environmentId, patch) => {
      updateCalls.push({ environmentId, patch });
    },
  });

  const setEnvironments = (
    entries: ReadonlyArray<{
      readonly environmentId: EnvironmentId;
      readonly settings: Partial<ServerSettings>;
      readonly phase?: "connected" | "disconnected";
      readonly generation?: number;
      readonly canWriteSettings?: boolean;
    }>,
  ): void => {
    const configs = new Map<EnvironmentId, Pick<ServerConfig, "settings">>();
    for (const entry of entries) {
      configs.set(entry.environmentId, {
        settings: { ...DEFAULT_SERVER_SETTINGS, ...entry.settings },
      });
      registry.set(
        connectionAtomFor(entry.environmentId),
        AsyncResult.success({
          phase: entry.phase ?? "connected",
          generation: entry.generation ?? 1,
        }),
      );
      registry.set(writableAtomFor(entry.environmentId), entry.canWriteSettings ?? true);
    }
    registry.set(serverConfigsAtom, configs);
  };

  return { registry, runtime, preferencesAtom, updateCalls, setEnvironments };
}

describe("mobile cross-environment threadViews sync", () => {
  it("converges views from laptop to papa on mobile and fans out mutations to all connected writable hosts", () => {
    const { registry, runtime, updateCalls, setEnvironments } = createHarness();
    setEnvironments([
      {
        environmentId: envLaptop,
        settings: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T14:00:00.000Z",
        },
      },
      {
        environmentId: envPapa,
        settings: {
          threadViews: [],
          threadViewsUpdatedAt: null,
        },
      },
      {
        environmentId: envReadOnly,
        settings: {
          threadViews: [],
          threadViewsUpdatedAt: null,
        },
        canWriteSettings: false,
      },
    ]);

    const stop = runtime.install();
    try {
      expect(registry.get(runtime.convergedStateAtom).threadViews).toEqual([inboxView]);
      expect(updateCalls).toEqual([
        {
          environmentId: envPapa,
          patch: {
            threadViews: [inboxView],
            threadViewsUpdatedAt: "2026-12-23T14:00:00.000Z",
          },
        },
      ]);

      // Mutation fans out to both laptop and papa with a strictly newer timestamp.
      updateCalls.length = 0;
      const nextViews = setThreadGroupsInView(
        registry.get(runtime.convergedStateAtom).threadViews,
        "view-inbox",
        [{ threadKey: "env-papa:t-1", group: { id: "g1", name: "Focus" } }],
      );
      runtime.persistPatch({ threadViews: nextViews });

      expect(updateCalls.map((call) => call.environmentId)).toEqual([envLaptop, envPapa]);
      const mutationUpdatedAt = updateCalls[0]?.patch.threadViewsUpdatedAt;
      expect(Date.parse(mutationUpdatedAt ?? "") > Date.parse("2026-12-23T14:00:00.000Z")).toBe(
        true,
      );
      expect(updateCalls[0]?.patch.threadViews?.[0]?.threadGroups).toEqual([
        { threadKey: "env-papa:t-1", group: { id: "g1", name: "Focus" } },
      ]);
    } finally {
      stop();
    }
  });

  it("waits for mobile preferences hydration and replicates timestamped offline edits on reconnect without touching activeThreadViewId", () => {
    const { registry, runtime, preferencesAtom, updateCalls, setEnvironments } = createHarness();
    registry.set(preferencesAtom, AsyncResult.initial());
    setEnvironments([
      {
        environmentId: envPapa,
        settings: { threadViews: [], threadViewsUpdatedAt: "2026-12-23T14:00:00.000Z" },
      },
    ]);

    const stop = runtime.install();
    try {
      // Before preferences finish hydrating, convergence holds off so offline edits are not missed.
      expect(updateCalls).toEqual([]);

      registry.set(
        preferencesAtom,
        AsyncResult.success({
          activeThreadViewId: "view-inbox",
          localThreadViews: [inboxView],
          localThreadViewsUpdatedAt: "2026-12-23T14:10:00.000Z",
        }),
      );

      const activeView = resolveActiveThreadView(
        registry.get(runtime.convergedStateAtom).threadViews,
        "view-inbox",
      );
      expect(activeView.id).toBe("view-inbox");
      expect(updateCalls).toEqual([
        {
          environmentId: envPapa,
          patch: {
            threadViews: [inboxView],
            threadViewsUpdatedAt: "2026-12-23T14:10:00.000Z",
          },
        },
      ]);
    } finally {
      stop();
    }
  });
});
