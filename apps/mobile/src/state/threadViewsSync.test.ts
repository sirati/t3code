import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ServerConfig } from "@t3tools/contracts/server";
import {
  DEFAULT_SERVER_SETTINGS,
  type ServerSettings,
  type ServerSettingsPatch,
} from "@t3tools/contracts/settings";
import type { ThreadView } from "@t3tools/contracts/threadViews";
import {
  resolveActiveThreadView,
  setThreadGroupsInView,
} from "@t3tools/client-runtime/state/thread-list";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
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
    readonly resolve: (succeeded: boolean) => void;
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
    sendUpdateSettings: (environmentId, patch) =>
      new Promise<boolean>((resolve) => {
        updateCalls.push({ environmentId, patch, resolve });
      }),
  });

  const setConnection = (
    environmentId: EnvironmentId,
    phase: "connected" | "reconnecting" | "offline" | "disconnected",
    generation = 1,
  ): void => {
    registry.set(connectionAtomFor(environmentId), AsyncResult.success({ phase, generation }));
  };

  const setEnvironments = (
    entries: ReadonlyArray<{
      readonly environmentId: EnvironmentId;
      readonly settings: Partial<ServerSettings>;
      readonly phase?: "connected" | "reconnecting" | "offline" | "disconnected";
      readonly generation?: number;
      readonly canWriteSettings?: boolean;
    }>,
  ): void => {
    const configs = new Map<EnvironmentId, Pick<ServerConfig, "settings">>();
    for (const entry of entries) {
      configs.set(entry.environmentId, {
        settings: { ...DEFAULT_SERVER_SETTINGS, ...entry.settings },
      });
      setConnection(entry.environmentId, entry.phase ?? "connected", entry.generation ?? 1);
      registry.set(writableAtomFor(entry.environmentId), entry.canWriteSettings ?? true);
    }
    registry.set(serverConfigsAtom, configs);
  };

  return { registry, runtime, preferencesAtom, updateCalls, setEnvironments, setConnection };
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
      expect(updateCalls).toHaveLength(1);
      expect(updateCalls[0]).toMatchObject({
        environmentId: envPapa,
        patch: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T14:00:00.000Z",
        },
      });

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
      expect(updateCalls).toHaveLength(1);
      expect(updateCalls[0]).toMatchObject({
        environmentId: envPapa,
        patch: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T14:10:00.000Z",
        },
      });
    } finally {
      stop();
    }
  });

  it("applies mailbox defer, snooze, and hide optimistically while connected and rolls back immediately on connection drop or RPC failure", async () => {
    const { registry, runtime, preferencesAtom, updateCalls, setEnvironments, setConnection } =
      createHarness();
    setEnvironments([
      {
        environmentId: envPapa,
        settings: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T14:00:00.000Z",
          mailboxQueueDeferrals: [],
          mailboxQueueDeferralsUpdatedAt: "2026-12-23T14:00:00.000Z",
        },
      },
    ]);

    const deferral = {
      threadKey: "env-papa:t-1",
      deferredAt: "2026-12-23T14:05:00.000Z",
      runCompletedAt: null,
      requeuedWhileWorking: false,
      anchorMessageId: null,
      anchorMessageSnippet: null,
    } as const;

    const stop = runtime.install();
    try {
      expect(
        runtime.persistPatch(
          { mailboxQueueDeferrals: [deferral] },
          { subjectEnvironmentIds: [envPapa] },
        ),
      ).toBe(true);
      expect(registry.get(runtime.convergedStateAtom).mailboxQueueDeferrals).toEqual([deferral]);
      const prefsBeforeDrop = AsyncResult.getOrElse(
        registry.get(preferencesAtom),
        (): Preferences => ({}),
      );
      expect(prefsBeforeDrop.localMailboxQueueDeferrals ?? []).toEqual([]);

      // Connection drops before server ack -> immediate rollback.
      setConnection(envPapa, "offline", 1);
      expect(registry.get(runtime.convergedStateAtom).mailboxQueueDeferrals).toEqual([]);

      // Disconnected mailbox hide does not apply optimistically or send an RPC.
      const callsBeforeOffline = updateCalls.length;
      expect(
        runtime.persistPatch(
          { threadViews: [{ ...inboxView, hiddenThreadKeys: ["env-papa:t-1"] }] },
          { subjectEnvironmentIds: [envPapa] },
        ),
      ).toBe(false);
      expect(registry.get(runtime.convergedStateAtom).threadViews[0]?.hiddenThreadKeys).toEqual([]);
      expect(updateCalls).toHaveLength(callsBeforeOffline);

      // Reconnected: RPC failure rolls back immediately; RPC success confirms into preferences.
      setConnection(envPapa, "connected", 2);
      const hiddenView: ThreadView = { ...inboxView, hiddenThreadKeys: ["env-papa:t-1"] };
      expect(
        runtime.persistPatch({ threadViews: [hiddenView] }, { subjectEnvironmentIds: [envPapa] }),
      ).toBe(true);
      expect(registry.get(runtime.convergedStateAtom).threadViews).toEqual([hiddenView]);
      updateCalls.at(-1)!.resolve(false);
      await Promise.resolve();
      expect(registry.get(runtime.convergedStateAtom).threadViews).toEqual([inboxView]);

      expect(
        runtime.persistPatch(
          { mailboxQueueDeferrals: [deferral] },
          { subjectEnvironmentIds: [envPapa] },
        ),
      ).toBe(true);
      updateCalls.at(-1)!.resolve(true);
      await Promise.resolve();
      const prefsAfterConfirm = AsyncResult.getOrElse(
        registry.get(preferencesAtom),
        (): Preferences => ({}),
      );
      expect(prefsAfterConfirm.localMailboxQueueDeferrals).toEqual([deferral]);
      expect(registry.get(runtime.convergedStateAtom).mailboxQueueDeferrals).toEqual([deferral]);
    } finally {
      stop();
    }
  });
});
