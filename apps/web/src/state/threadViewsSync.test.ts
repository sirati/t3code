import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ServerConfig } from "@t3tools/contracts/server";
import {
  DEFAULT_SERVER_SETTINGS,
  type ServerSettings,
  type ServerSettingsPatch,
} from "@t3tools/contracts/settings";
import type { MailboxQueueDeferral, ThreadView } from "@t3tools/contracts/threadViews";
import {
  createThreadViewsSyncRuntime,
  EMPTY_THREAD_VIEWS_LOCAL_FALLBACK,
  sameData,
  type ThreadViewsSyncLocalFallback,
} from "@t3tools/client-runtime/state/thread-views-sync";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it } from "vite-plus/test";

const envLaptop = EnvironmentId.make("env-laptop");
const envPapa = EnvironmentId.make("env-papa");
const envGuest = EnvironmentId.make("env-guest");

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

const deferralOne: MailboxQueueDeferral = {
  threadKey: "env-papa:t-1",
  deferredAt: "2026-12-23T11:00:00.000Z",
  runCompletedAt: null,
  requeuedWhileWorking: false,
  anchorMessageId: null,
  anchorMessageSnippet: null,
};

function createHarness() {
  const registry = AtomRegistry.make();
  const serverConfigsAtom = Atom.make<ReadonlyMap<EnvironmentId, Pick<ServerConfig, "settings">>>(
    new Map(),
  ).pipe(Atom.keepAlive);
  const primaryEnvironmentIdAtom = Atom.make<EnvironmentId | null>(envLaptop).pipe(Atom.keepAlive);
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

  let localFallback: ThreadViewsSyncLocalFallback = EMPTY_THREAD_VIEWS_LOCAL_FALLBACK;
  const localListeners = new Set<() => void>();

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

  const localFallbackAtom = Atom.make((get) => {
    const listener = () => get.setSelf(localFallback);
    localListeners.add(listener);
    get.addFinalizer(() => {
      localListeners.delete(listener);
    });
    return localFallback;
  }).pipe(Atom.withEquality(sameData));

  const runtime = createThreadViewsSyncRuntime({
    labelPrefix: "web-test",
    registry,
    serverConfigsAtom,
    connectionStateAtom: connectionAtomFor,
    canWriteSettingsAtom: writableAtomFor,
    primaryEnvironmentIdAtom,
    localFallbackAtom,
    writeLocalFallback: (next) => {
      localFallback = next;
      for (const listener of Array.from(localListeners)) listener();
    },
    subscribeExtraSources: (run) => {
      localListeners.add(run);
      return [
        () => {
          localListeners.delete(run);
        },
      ];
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
    primaryEnvironmentId: EnvironmentId | null = envLaptop,
  ): void => {
    const configs = new Map<EnvironmentId, Pick<ServerConfig, "settings">>();
    for (const entry of entries) {
      configs.set(entry.environmentId, {
        settings: { ...DEFAULT_SERVER_SETTINGS, ...entry.settings },
      });
      setConnection(entry.environmentId, entry.phase ?? "connected", entry.generation ?? 1);
      registry.set(writableAtomFor(entry.environmentId), entry.canWriteSettings ?? true);
    }
    registry.set(primaryEnvironmentIdAtom, primaryEnvironmentId);
    registry.set(serverConfigsAtom, configs);
  };

  return {
    registry,
    runtime,
    updateCalls,
    setEnvironments,
    setConnection,
    getLocalFallback: () => localFallback,
  };
}

describe("web cross-environment threadViews sync", () => {
  it("migrates legacy desktop laptop views to connected remote papa without looping and skips read-only hosts", () => {
    const { registry, runtime, updateCalls, setEnvironments } = createHarness();
    setEnvironments([
      {
        environmentId: envLaptop,
        settings: { threadViews: [inboxView], threadViewsUpdatedAt: null },
      },
      { environmentId: envPapa, settings: { threadViews: [], threadViewsUpdatedAt: null } },
      {
        environmentId: envGuest,
        settings: { threadViews: [], threadViewsUpdatedAt: null },
        canWriteSettings: false,
      },
    ]);

    expect(registry.get(runtime.convergedStateAtom).threadViews).toEqual([inboxView]);

    const stop = runtime.start();
    try {
      expect(updateCalls.map((call) => call.environmentId)).toEqual([envLaptop, envPapa]);
      const stampedAt = updateCalls[0]?.patch.threadViewsUpdatedAt ?? null;
      expect(stampedAt).not.toBeNull();
      expect(updateCalls[1]?.patch).toEqual({
        threadViews: [inboxView],
        threadViewsUpdatedAt: stampedAt,
      });

      // Re-emitting configs (including an older server dropping updatedAt) must not loop.
      setEnvironments([
        {
          environmentId: envLaptop,
          settings: { threadViews: [inboxView], threadViewsUpdatedAt: stampedAt },
        },
        {
          environmentId: envPapa,
          settings: { threadViews: [inboxView], threadViewsUpdatedAt: null },
        },
        {
          environmentId: envGuest,
          settings: { threadViews: [], threadViewsUpdatedAt: null },
          canWriteSettings: false,
        },
      ]);
      expect(updateCalls).toHaveLength(2);
    } finally {
      stop();
    }
  });

  it("fans out mutations to all connected writable environments and propagates remote deletions", () => {
    const { registry, runtime, updateCalls, setEnvironments } = createHarness();
    setEnvironments([
      {
        environmentId: envLaptop,
        settings: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T12:00:00.000Z",
        },
      },
      {
        environmentId: envPapa,
        settings: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T12:00:00.000Z",
        },
      },
      {
        environmentId: envGuest,
        settings: { threadViews: [] },
        canWriteSettings: false,
      },
    ]);

    const stop = runtime.start();
    try {
      expect(updateCalls).toEqual([]);

      // Local edit fans out to both laptop and papa (not read-only guest) with a monotonic timestamp.
      runtime.persistPatch({ mailboxQueueDeferrals: [deferralOne] });
      expect(registry.get(runtime.convergedStateAtom).mailboxQueueDeferrals).toEqual([deferralOne]);
      expect(updateCalls.map((call) => call.environmentId)).toEqual([envLaptop, envPapa]);
      const deferralsUpdatedAt = updateCalls[0]?.patch.mailboxQueueDeferralsUpdatedAt ?? null;
      expect(deferralsUpdatedAt).not.toBeNull();

      // Remote Android client deletes views on papa with a newer timestamp -> web converges laptop too.
      const deleteAt = "2026-12-23T12:30:00.000Z";
      setEnvironments([
        {
          environmentId: envLaptop,
          settings: {
            threadViews: [inboxView],
            threadViewsUpdatedAt: "2026-12-23T12:00:00.000Z",
            mailboxQueueDeferrals: [deferralOne],
            mailboxQueueDeferralsUpdatedAt: deferralsUpdatedAt,
          },
        },
        {
          environmentId: envPapa,
          settings: {
            threadViews: [],
            threadViewsUpdatedAt: deleteAt,
            mailboxQueueDeferrals: [deferralOne],
            mailboxQueueDeferralsUpdatedAt: deferralsUpdatedAt,
          },
        },
      ]);

      expect(registry.get(runtime.convergedStateAtom).threadViews).toEqual([]);
      expect(updateCalls).toHaveLength(3);
      expect(updateCalls[2]).toMatchObject({
        environmentId: envLaptop,
        patch: {
          threadViews: [],
          threadViewsUpdatedAt: deleteAt,
        },
      });
    } finally {
      stop();
    }
  });

  it("applies mailbox defer, snooze, and hide optimistically while connected and rolls back immediately on connection drop or RPC failure", async () => {
    const { registry, runtime, updateCalls, setEnvironments, setConnection, getLocalFallback } =
      createHarness();
    setEnvironments([
      {
        environmentId: envPapa,
        settings: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T12:00:00.000Z",
          mailboxQueueDeferrals: [],
          mailboxQueueDeferralsUpdatedAt: "2026-12-23T12:00:00.000Z",
        },
      },
    ]);

    const stop = runtime.start();
    try {
      // 1. Optimistic defer updates convergedStateAtom before RPC resolves, without polluting local fallback.
      expect(
        runtime.persistPatch(
          { mailboxQueueDeferrals: [deferralOne] },
          { subjectEnvironmentIds: [envPapa] },
        ),
      ).toBe(true);
      expect(registry.get(runtime.convergedStateAtom).mailboxQueueDeferrals).toEqual([deferralOne]);
      expect(getLocalFallback().mailboxQueueDeferrals).toEqual([]);

      // Connection drops while RPC is in flight -> immediate rollback to server-confirmed state.
      setConnection(envPapa, "reconnecting", 1);
      expect(registry.get(runtime.convergedStateAtom).mailboxQueueDeferrals).toEqual([]);
      expect(getLocalFallback().mailboxQueueDeferrals).toEqual([]);

      // New mailbox mutations while disconnected do not apply optimistically or send RPCs.
      const callsBeforeOffline = updateCalls.length;
      expect(
        runtime.persistPatch(
          {
            threadViews: [{ ...inboxView, hiddenThreadKeys: ["env-papa:t-1"] }],
          },
          { subjectEnvironmentIds: [envPapa] },
        ),
      ).toBe(false);
      expect(registry.get(runtime.convergedStateAtom).threadViews[0]?.hiddenThreadKeys).toEqual([]);
      expect(updateCalls).toHaveLength(callsBeforeOffline);

      // 2. Reconnected: optimistic hide + mailbox snooze roll back immediately on RPC rejection.
      setConnection(envPapa, "connected", 2);
      const hiddenAndSnoozed: ThreadView = {
        ...inboxView,
        hiddenThreadKeys: ["env-papa:t-1"],
        mailboxSnoozes: [
          {
            threadKey: "env-papa:t-2",
            snoozedAt: "2026-12-23T12:05:00.000Z",
            snoozedUntil: "2026-12-23T16:05:00.000Z",
            runCompletedAt: null,
          },
        ],
      };
      expect(
        runtime.persistPatch(
          { threadViews: [hiddenAndSnoozed] },
          { subjectEnvironmentIds: [envPapa] },
        ),
      ).toBe(true);
      expect(registry.get(runtime.convergedStateAtom).threadViews).toEqual([hiddenAndSnoozed]);

      const rpc = updateCalls.at(-1)!;
      rpc.resolve(false);
      await Promise.resolve();
      expect(registry.get(runtime.convergedStateAtom).threadViews).toEqual([inboxView]);
      expect(getLocalFallback().threadViews).toEqual([inboxView]);

      // 3. Confirmed defer mirrors to local fallback and survives server echo cleanly.
      expect(
        runtime.persistPatch(
          { mailboxQueueDeferrals: [deferralOne] },
          { subjectEnvironmentIds: [envPapa] },
        ),
      ).toBe(true);
      const confirmRpc = updateCalls.at(-1)!;
      confirmRpc.resolve(true);
      await Promise.resolve();
      expect(getLocalFallback().mailboxQueueDeferrals).toEqual([deferralOne]);
      expect(registry.get(runtime.convergedStateAtom).mailboxQueueDeferrals).toEqual([deferralOne]);
    } finally {
      stop();
    }
  });
});
