import { parseSyncedSettingTimestampMs } from "@t3tools/client-runtime/state/synced-setting-convergence";
import {
  createThreadViewsSyncRuntime,
  EMPTY_MAILBOX_QUEUE_DEFERRALS,
  EMPTY_THREAD_VIEWS,
  sameData,
  type ThreadViewsSyncLocalFallback,
  type ThreadViewsSyncLocalSlices,
} from "@t3tools/client-runtime/state/thread-views-sync";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ServerConfig } from "@t3tools/contracts/server";
import type { ServerSettingsPatch } from "@t3tools/contracts/settings";
import type { MailboxQueueDeferral, ThreadView } from "@t3tools/contracts/threadViews";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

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
  ) => Promise<boolean> | void;
  readonly shouldSuspendConvergence?: () => boolean;
}) {
  const { registry, preferencesAtom, savePreferences } = input;
  const optimisticLocalAtom = Atom.make<OptimisticLocalSlices | null>(null).pipe(
    Atom.keepAlive,
    Atom.withLabel("mobile:thread-views:optimistic-local"),
  );

  const localFallbackAtom = Atom.make((get): ThreadViewsSyncLocalFallback => {
    const preferencesResult = get(preferencesAtom);
    const preferences = AsyncResult.isSuccess(preferencesResult) ? preferencesResult.value : {};
    return mergeLocalSnapshots(extractLocalFromPreferences(preferences), get(optimisticLocalAtom));
  }).pipe(Atom.withEquality(sameData), Atom.withLabel("mobile:thread-views:local-fallback"));

  const writeLocalFallback = (
    nextLocal: ThreadViewsSyncLocalFallback,
    slices: ThreadViewsSyncLocalSlices,
  ): void => {
    if (!slices.views && !slices.deferrals) return;
    const current = registry.get(optimisticLocalAtom);
    registry.set(optimisticLocalAtom, {
      ...current,
      ...(slices.views
        ? { views: { value: nextLocal.threadViews, updatedAt: nextLocal.threadViewsUpdatedAt } }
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

  const runtime = createThreadViewsSyncRuntime({
    labelPrefix: "mobile:thread-views",
    registry,
    serverConfigsAtom: input.serverConfigsAtom,
    connectionStateAtom: input.connectionStateAtom,
    canWriteSettingsAtom: input.canWriteSettingsAtom,
    localFallbackAtom,
    writeLocalFallback,
    subscribeExtraSources: (run) => [
      registry.subscribe(preferencesAtom, run),
      registry.subscribe(optimisticLocalAtom, run),
    ],
    canConverge: () => AsyncResult.isSuccess(registry.get(preferencesAtom)),
    sendUpdateSettings: input.sendUpdateSettings,
    shouldSuspendConvergence: input.shouldSuspendConvergence,
    onReset: () => {
      registry.set(optimisticLocalAtom, null);
    },
  });

  return {
    syncEnvironmentsAtom: runtime.syncEnvironmentsAtom,
    convergedStateAtom: runtime.convergedStateAtom,
    persistPatch: runtime.persistPatch,
    syncAcrossEnvironments: runtime.syncAcrossEnvironments,
    install: runtime.start,
  };
}
