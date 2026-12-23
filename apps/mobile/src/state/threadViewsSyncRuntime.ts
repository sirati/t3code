import { parseSyncedSettingTimestampMs } from "@t3tools/client-runtime/state/synced-setting-convergence";
import {
  createThreadViewsSyncController,
  createThreadViewsSyncEnvironmentsAtom,
  EMPTY_MAILBOX_QUEUE_DEFERRALS,
  EMPTY_THREAD_VIEWS,
  resolveConvergedThreadViewsState,
  sameData,
  type ThreadViewsSyncLocalFallback,
} from "@t3tools/client-runtime/state/thread-views-sync";
import type {
  EnvironmentId,
  MailboxQueueDeferral,
  ServerConfig,
  ServerSettingsPatch,
  ThreadView,
} from "@t3tools/contracts";
import { AsyncResult, Atom, type AtomRegistry } from "effect/reactivity";

import type { Preferences } from "../persistence/mobile-preferences";

function extractLocalFromPreferences(preferences: Preferences): ThreadViewsSyncLocalFallback {
  return {
    threadViews: preferences.localThreadViews ?? EMPTY_THREAD_VIEWS,
    threadViewsUpdatedAt: preferences.localThreadViewsUpdatedAt ?? null,
    mailboxQueueDeferrals: preferences.localMailboxQueueDeferrals ?? EMPTY_MAILBOX_QUEUE_DEFERRALS,
    mailboxQueueDeferralsUpdatedAt: preferences.localMailboxQueueDeferralsUpdatedAt ?? null,
  };
}

interface OptimisticLocalSlices {
  readonly views?: {
    readonly value: ReadonlyArray<ThreadView>;
    readonly updatedAt: string | null;
  };
  readonly deferrals?: {
    readonly value: ReadonlyArray<MailboxQueueDeferral>;
    readonly updatedAt: string | null;
  };
}

function pickNewerSlice<T>(
  persisted: { readonly value: T; readonly updatedAt: string | null },
  optimistic: { readonly value: T; readonly updatedAt: string | null } | undefined,
): { readonly value: T; readonly updatedAt: string | null } {
  if (optimistic === undefined) return persisted;
  const persistedMs = parseSyncedSettingTimestampMs(persisted.updatedAt);
  const optimisticMs = parseSyncedSettingTimestampMs(optimistic.updatedAt);
  if (
    optimisticMs !== null
      ? persistedMs === null || optimisticMs >= persistedMs
      : persistedMs === null
  ) {
    return optimistic;
  }
  return persisted;
}

function mergeLocalSnapshots(
  persisted: ThreadViewsSyncLocalFallback,
  optimistic: OptimisticLocalSlices | null,
): ThreadViewsSyncLocalFallback {
  if (optimistic === null) return persisted;
  const views = pickNewerSlice(
    { value: persisted.threadViews, updatedAt: persisted.threadViewsUpdatedAt },
    optimistic.views,
  );
  const deferrals = pickNewerSlice(
    {
      value: persisted.mailboxQueueDeferrals,
      updatedAt: persisted.mailboxQueueDeferralsUpdatedAt,
    },
    optimistic.deferrals,
  );
  return {
    threadViews: views.value,
    threadViewsUpdatedAt: views.updatedAt,
    mailboxQueueDeferrals: deferrals.value,
    mailboxQueueDeferralsUpdatedAt: deferrals.updatedAt,
  };
}

export function createMobileThreadViewsSyncRuntime(input: {
  readonly registry: AtomRegistry.AtomRegistry;
  readonly serverConfigsAtom: Atom.Atom<ReadonlyMap<EnvironmentId, Pick<ServerConfig, "settings">>>;
  readonly preferencesAtom: Atom.Atom<AsyncResult.AsyncResult<Preferences, unknown>>;
  readonly connectionStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<
    AsyncResult.AsyncResult<{ readonly phase: string; readonly generation: number }, unknown>
  >;
  readonly canWriteSettingsAtom: (environmentId: EnvironmentId) => Atom.Atom<boolean>;
  readonly savePreferences: (patch: Partial<Preferences>) => void;
  readonly sendUpdateSettings: (
    environmentId: EnvironmentId,
    patch: ServerSettingsPatch,
    label: string,
  ) => void;
  readonly shouldSuspendConvergence?: () => boolean;
}) {
  const { registry, preferencesAtom, savePreferences, sendUpdateSettings } = input;
  const controller = createThreadViewsSyncController();
  const optimisticLocalAtom = Atom.make<OptimisticLocalSlices | null>(null).pipe(
    Atom.keepAlive,
    Atom.withLabel("mobile:thread-views:optimistic-local"),
  );

  const syncEnvironmentsAtom = createThreadViewsSyncEnvironmentsAtom({
    serverConfigsAtom: input.serverConfigsAtom,
    connectionStateAtom: input.connectionStateAtom,
    canWriteSettingsAtom: input.canWriteSettingsAtom,
    label: "mobile:thread-views:sync-environments",
  });

  const localFallbackAtom = Atom.make((get): ThreadViewsSyncLocalFallback => {
    const preferencesResult = get(preferencesAtom);
    const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
    return mergeLocalSnapshots(extractLocalFromPreferences(preferences), get(optimisticLocalAtom));
  }).pipe(Atom.withEquality(sameData), Atom.withLabel("mobile:thread-views:local-fallback"));

  const convergedStateAtom = Atom.make((get) =>
    resolveConvergedThreadViewsState(get(syncEnvironmentsAtom), get(localFallbackAtom)),
  ).pipe(Atom.withEquality(sameData), Atom.withLabel("mobile:thread-views:converged"));

  const persistLocalPreferences = (
    nextLocal: ThreadViewsSyncLocalFallback,
    slices: { readonly views: boolean; readonly deferrals: boolean },
  ): void => {
    if (!slices.views && !slices.deferrals) return;
    const current = registry.get(optimisticLocalAtom);
    registry.set(optimisticLocalAtom, {
      ...current,
      ...(slices.views
        ? {
            views: {
              value: nextLocal.threadViews,
              updatedAt: nextLocal.threadViewsUpdatedAt,
            },
          }
        : {}),
      ...(slices.deferrals
        ? {
            deferrals: {
              value: nextLocal.mailboxQueueDeferrals,
              updatedAt: nextLocal.mailboxQueueDeferralsUpdatedAt,
            },
          }
        : {}),
    });
    savePreferences({
      ...(slices.views
        ? {
            localThreadViews: nextLocal.threadViews,
            localThreadViewsUpdatedAt: nextLocal.threadViewsUpdatedAt,
          }
        : {}),
      ...(slices.deferrals
        ? {
            localMailboxQueueDeferrals: nextLocal.mailboxQueueDeferrals,
            localMailboxQueueDeferralsUpdatedAt: nextLocal.mailboxQueueDeferralsUpdatedAt,
          }
        : {}),
    });
  };

  const persistPatch = (patch: {
    readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
    readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
  }): void => {
    const plan = controller.planMutation({
      environments: registry.get(syncEnvironmentsAtom),
      local: registry.get(localFallbackAtom),
      threadViews: patch.threadViews,
      mailboxQueueDeferrals: patch.mailboxQueueDeferrals,
    });
    persistLocalPreferences(plan.nextLocal, {
      views: patch.threadViews !== undefined,
      deferrals: patch.mailboxQueueDeferrals !== undefined,
    });
    for (const write of plan.writes) {
      sendUpdateSettings(write.environmentId, write.patch, "update thread views");
    }
  };

  let lastMirroredLocal: ThreadViewsSyncLocalFallback | null = null;

  const syncAcrossEnvironments = (): void => {
    if (input.shouldSuspendConvergence?.()) return;
    const preferencesResult = registry.get(preferencesAtom);
    if (!AsyncResult.isSuccess(preferencesResult)) return;
    const local = registry.get(localFallbackAtom);
    const plan = controller.planConvergence({
      environments: registry.get(syncEnvironmentsAtom),
      local,
    });
    if (plan.nextLocal !== null && !sameData(lastMirroredLocal, plan.nextLocal)) {
      const writeViews =
        plan.nextLocal.threadViewsUpdatedAt !== local.threadViewsUpdatedAt ||
        !sameData(plan.nextLocal.threadViews, local.threadViews);
      const writeDeferrals =
        plan.nextLocal.mailboxQueueDeferralsUpdatedAt !== local.mailboxQueueDeferralsUpdatedAt ||
        !sameData(plan.nextLocal.mailboxQueueDeferrals, local.mailboxQueueDeferrals);
      lastMirroredLocal = plan.nextLocal;
      persistLocalPreferences(plan.nextLocal, {
        views: writeViews,
        deferrals: writeDeferrals,
      });
    }
    for (const write of plan.writes) {
      sendUpdateSettings(write.environmentId, write.patch, "sync thread views");
    }
  };

  const install = (): (() => void) => {
    let running = false;
    let rerun = false;
    const run = () => {
      if (running) {
        rerun = true;
        return;
      }
      running = true;
      try {
        do {
          rerun = false;
          syncAcrossEnvironments();
        } while (rerun);
      } finally {
        running = false;
      }
    };
    const unsubscribes = [
      registry.subscribe(syncEnvironmentsAtom, run),
      registry.subscribe(preferencesAtom, run),
      registry.subscribe(optimisticLocalAtom, run),
    ];
    run();
    return () => {
      for (const unsubscribe of unsubscribes) unsubscribe();
    };
  };

  const resetForTests = (): void => {
    controller.reset();
    lastMirroredLocal = null;
    registry.set(optimisticLocalAtom, null);
  };

  return {
    syncEnvironmentsAtom,
    convergedStateAtom,
    persistPatch,
    syncAcrossEnvironments,
    install,
    resetForTests,
  };
}
