import {
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  type MailboxQueueDeferral,
  type ServerConfig,
  type ServerSettings,
  type ServerSettingsPatch,
  type ThreadView,
} from "@t3tools/contracts";
import {
  EMPTY_THREAD_VIEWS_LOCAL_FALLBACK,
  type ThreadViewsSyncLocalFallback,
} from "@t3tools/client-runtime/state/thread-views-sync";
import { AsyncResult, Atom, AtomRegistry } from "effect/reactivity";
import { describe, expect, it } from "vite-plus/test";

import { createWebThreadViewsSyncRuntime, type LocalThreadViewsFallbackInput } from "./threadViews";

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

  const runtime = createWebThreadViewsSyncRuntime({
    registry,
    serverConfigsAtom,
    connectionStateAtom: connectionAtomFor,
    canWriteSettingsAtom: writableAtomFor,
    primaryEnvironmentIdAtom,
    getLocalFallback: () => localFallback,
    writeLocalFallback: (next: LocalThreadViewsFallbackInput) => {
      localFallback = {
        threadViews: next.threadViews,
        threadViewsUpdatedAt: next.threadViewsUpdatedAt ?? null,
        mailboxQueueDeferrals: next.mailboxQueueDeferrals,
        mailboxQueueDeferralsUpdatedAt: next.mailboxQueueDeferralsUpdatedAt ?? null,
      };
      for (const listener of Array.from(localListeners)) listener();
    },
    subscribeLocalFallback: (listener) => {
      localListeners.add(listener);
      return () => {
        localListeners.delete(listener);
      };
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
    primaryEnvironmentId: EnvironmentId | null = envLaptop,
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
    registry.set(primaryEnvironmentIdAtom, primaryEnvironmentId);
    registry.set(serverConfigsAtom, configs);
  };

  return { registry, runtime, updateCalls, setEnvironments };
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
      expect(updateCalls[2]).toEqual({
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
});
