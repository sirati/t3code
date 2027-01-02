import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ServerConfig } from "@t3tools/contracts/server";
import type { ServerSettingsPatch } from "@t3tools/contracts/settings";
import {
  type MailboxQueueDeferral,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type ThreadView,
} from "@t3tools/contracts/threadViews";
import * as Option from "effect/Option";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

import {
  createOptimisticSyncedSettingsOverlay,
  resolveOptimisticSyncedValue,
  type OptimisticSyncedConnectionAtom,
} from "./optimisticSyncedSettings.ts";
import { sameData } from "./sameData.ts";
export { sameData };
import {
  createSyncedSettingReplicationTracker,
  parseSyncedSettingTimestampMs,
  resolveAuthoritativeSyncedSetting,
  selectWritableSyncedSettingTargets,
  type SyncedSettingConvergenceOptions,
  type SyncedSettingEnvironmentSnapshot,
  type SyncedSettingReplicationPlan,
} from "./syncedSettingConvergence.ts";

export interface ThreadViewsSyncEnvironment {
  readonly environmentId: EnvironmentId;
  /** Non-null when connected (connection generation). */
  readonly generation: number | null;
  readonly canWriteSettings: boolean;
  readonly threadViews: ReadonlyArray<ThreadView>;
  readonly threadViewsUpdatedAt: string | null;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly mailboxQueueDeferralsUpdatedAt: string | null;
}

export interface ThreadViewsSyncLocalFallback {
  readonly threadViews: ReadonlyArray<ThreadView>;
  readonly threadViewsUpdatedAt: string | null;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly mailboxQueueDeferralsUpdatedAt: string | null;
}

export interface ConvergedThreadViewsState {
  readonly threadViews: ReadonlyArray<ThreadView>;
  readonly threadViewsUpdatedAt: string | null;
  readonly threadViewsSource: EnvironmentId | "local" | null;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly mailboxQueueDeferralsUpdatedAt: string | null;
  readonly mailboxQueueDeferralsSource: EnvironmentId | "local" | null;
}

export interface ThreadViewsEnvironmentWrite {
  readonly environmentId: EnvironmentId;
  readonly patch: ServerSettingsPatch;
}

export interface ThreadViewsMutationPlan {
  readonly nextLocal: ThreadViewsSyncLocalFallback;
  readonly writes: ReadonlyArray<ThreadViewsEnvironmentWrite>;
  readonly threadViewsUpdatedAt: string | null;
  readonly mailboxQueueDeferralsUpdatedAt: string | null;
}

export interface ThreadViewsConvergencePlan {
  readonly writes: ReadonlyArray<ThreadViewsEnvironmentWrite>;
  /** Non-null when authoritative server state supersedes the device's local fallback. */
  readonly nextLocal: ThreadViewsSyncLocalFallback | null;
  readonly viewsPlan: SyncedSettingReplicationPlan<ReadonlyArray<ThreadView>>;
  readonly deferralsPlan: SyncedSettingReplicationPlan<ReadonlyArray<MailboxQueueDeferral>>;
}

export const EMPTY_THREAD_VIEWS: ReadonlyArray<ThreadView> = Object.freeze([]);
export const EMPTY_MAILBOX_QUEUE_DEFERRALS: ReadonlyArray<MailboxQueueDeferral> = Object.freeze([]);

export const EMPTY_THREAD_VIEWS_LOCAL_FALLBACK: ThreadViewsSyncLocalFallback = {
  threadViews: EMPTY_THREAD_VIEWS,
  threadViewsUpdatedAt: null,
  mailboxQueueDeferrals: EMPTY_MAILBOX_QUEUE_DEFERRALS,
  mailboxQueueDeferralsUpdatedAt: null,
};

const makeThreadViewsOptions = (
  preferredEnvironmentId?: EnvironmentId | null,
): SyncedSettingConvergenceOptions<ReadonlyArray<ThreadView>> => ({
  emptyValue: EMPTY_THREAD_VIEWS,
  hasData: (views) => views.length > 0,
  sameValue: sameData,
  preferredEnvironmentId,
});

const makeDeferralsOptions = (
  preferredEnvironmentId?: EnvironmentId | null,
): SyncedSettingConvergenceOptions<ReadonlyArray<MailboxQueueDeferral>> => ({
  emptyValue: EMPTY_MAILBOX_QUEUE_DEFERRALS,
  hasData: (deferrals) => deferrals.length > 0,
  sameValue: sameData,
  preferredEnvironmentId,
});

function toThreadViewSnapshots(
  environments: ReadonlyArray<ThreadViewsSyncEnvironment>,
): ReadonlyArray<SyncedSettingEnvironmentSnapshot<ReadonlyArray<ThreadView>>> {
  return environments.map((environment) => ({
    environmentId: environment.environmentId,
    value: environment.threadViews,
    updatedAt: environment.threadViewsUpdatedAt,
    generation: environment.generation,
    canWriteSettings: environment.canWriteSettings,
  }));
}

function toDeferralSnapshots(
  environments: ReadonlyArray<ThreadViewsSyncEnvironment>,
): ReadonlyArray<SyncedSettingEnvironmentSnapshot<ReadonlyArray<MailboxQueueDeferral>>> {
  return environments.map((environment) => ({
    environmentId: environment.environmentId,
    value: environment.mailboxQueueDeferrals,
    updatedAt: environment.mailboxQueueDeferralsUpdatedAt,
    generation: environment.generation,
    canWriteSettings: environment.canWriteSettings,
  }));
}

export function resolveConvergedThreadViewsState(
  environments: ReadonlyArray<ThreadViewsSyncEnvironment>,
  local: ThreadViewsSyncLocalFallback | null | undefined,
  preferredEnvironmentId?: EnvironmentId | null,
): ConvergedThreadViewsState {
  const views = resolveAuthoritativeSyncedSetting(
    toThreadViewSnapshots(environments),
    local ? { value: local.threadViews, updatedAt: local.threadViewsUpdatedAt } : null,
    makeThreadViewsOptions(preferredEnvironmentId),
  );
  const deferrals = resolveAuthoritativeSyncedSetting(
    toDeferralSnapshots(environments),
    local
      ? { value: local.mailboxQueueDeferrals, updatedAt: local.mailboxQueueDeferralsUpdatedAt }
      : null,
    makeDeferralsOptions(preferredEnvironmentId),
  );
  return {
    threadViews: views.value,
    threadViewsUpdatedAt: views.updatedAt,
    threadViewsSource: views.source,
    mailboxQueueDeferrals: deferrals.value,
    mailboxQueueDeferralsUpdatedAt: deferrals.updatedAt,
    mailboxQueueDeferralsSource: deferrals.source,
  };
}

/**
 * Projects all loaded environment server configs + live connection state + `settings:write`
 * permission into a structurally deduplicated atom, so unrelated config refreshes never trigger
 * re-renders or convergence passes.
 */
export function createThreadViewsSyncEnvironmentsAtom(input: {
  readonly serverConfigsAtom: Atom.Atom<ReadonlyMap<EnvironmentId, Pick<ServerConfig, "settings">>>;
  readonly connectionStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<
    AsyncResult.AsyncResult<{ readonly phase: string; readonly generation: number }, unknown>
  >;
  readonly canWriteSettingsAtom: (environmentId: EnvironmentId) => Atom.Atom<boolean>;
  readonly label?: string;
}): Atom.Atom<ReadonlyArray<ThreadViewsSyncEnvironment>> {
  return Atom.make((get): ReadonlyArray<ThreadViewsSyncEnvironment> => {
    const configs = get(input.serverConfigsAtom);
    if (configs.size === 0) return [];
    const environments: Array<ThreadViewsSyncEnvironment> = [];
    for (const [environmentId, config] of configs) {
      const generation = Option.match(
        AsyncResult.value(get(input.connectionStateAtom(environmentId))),
        {
          onNone: () => null,
          onSome: (connection) => (connection.phase === "connected" ? connection.generation : null),
        },
      );
      environments.push({
        environmentId,
        generation,
        canWriteSettings: get(input.canWriteSettingsAtom(environmentId)),
        threadViews: config.settings.threadViews,
        threadViewsUpdatedAt: config.settings.threadViewsUpdatedAt,
        mailboxQueueDeferrals: config.settings.mailboxQueueDeferrals,
        mailboxQueueDeferralsUpdatedAt: config.settings.mailboxQueueDeferralsUpdatedAt,
      });
    }
    return environments;
  }).pipe(
    Atom.withEquality(sameData),
    Atom.withLabel(input.label ?? "thread-views-sync-environments"),
  );
}

export interface ThreadViewsSyncController {
  planMutation: (input: {
    readonly environments: ReadonlyArray<ThreadViewsSyncEnvironment>;
    readonly local: ThreadViewsSyncLocalFallback;
    readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
    readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
    readonly nowMs?: number | undefined;
  }) => ThreadViewsMutationPlan;
  planConvergence: (input: {
    readonly environments: ReadonlyArray<ThreadViewsSyncEnvironment>;
    readonly local: ThreadViewsSyncLocalFallback;
    readonly preferredEnvironmentId?: EnvironmentId | null | undefined;
    readonly nowMs?: number | undefined;
  }) => ThreadViewsConvergencePlan;
  reset: () => void;
}

/** Shared client-side controller for multi-environment fan-out mutations and convergence replication. */
export function createThreadViewsSyncController(): ThreadViewsSyncController {
  const viewsTracker = createSyncedSettingReplicationTracker();
  const deferralsTracker = createSyncedSettingReplicationTracker();

  return {
    planMutation(input) {
      const { environments, local, nowMs } = input;
      const patchFields: {
        threadViews?: ReadonlyArray<ThreadView>;
        threadViewsUpdatedAt?: string;
        mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral>;
        mailboxQueueDeferralsUpdatedAt?: string;
      } = {};

      let nextViews = local.threadViews;
      let nextViewsUpdatedAt = local.threadViewsUpdatedAt;
      let stampedViewsAt: string | null = null;
      if (input.threadViews !== undefined) {
        nextViews = normalizeThreadViews(input.threadViews);
        stampedViewsAt = viewsTracker.stampNextTimestamp(
          [local.threadViewsUpdatedAt, ...environments.map((env) => env.threadViewsUpdatedAt)],
          nowMs,
        );
        nextViewsUpdatedAt = stampedViewsAt;
        patchFields.threadViews = nextViews;
        patchFields.threadViewsUpdatedAt = stampedViewsAt;
      }

      let nextDeferrals = local.mailboxQueueDeferrals;
      let nextDeferralsUpdatedAt = local.mailboxQueueDeferralsUpdatedAt;
      let stampedDeferralsAt: string | null = null;
      if (input.mailboxQueueDeferrals !== undefined) {
        nextDeferrals = normalizeMailboxQueueDeferrals(input.mailboxQueueDeferrals);
        stampedDeferralsAt = deferralsTracker.stampNextTimestamp(
          [
            local.mailboxQueueDeferralsUpdatedAt,
            ...environments.map((env) => env.mailboxQueueDeferralsUpdatedAt),
          ],
          nowMs,
        );
        nextDeferralsUpdatedAt = stampedDeferralsAt;
        patchFields.mailboxQueueDeferrals = nextDeferrals;
        patchFields.mailboxQueueDeferralsUpdatedAt = stampedDeferralsAt;
      }

      const nextLocal: ThreadViewsSyncLocalFallback = {
        threadViews: nextViews,
        threadViewsUpdatedAt: nextViewsUpdatedAt,
        mailboxQueueDeferrals: nextDeferrals,
        mailboxQueueDeferralsUpdatedAt: nextDeferralsUpdatedAt,
      };

      const hasPatch =
        patchFields.threadViews !== undefined || patchFields.mailboxQueueDeferrals !== undefined;
      if (!hasPatch) {
        return {
          nextLocal,
          writes: [],
          threadViewsUpdatedAt: stampedViewsAt,
          mailboxQueueDeferralsUpdatedAt: stampedDeferralsAt,
        };
      }

      const writableTargets = selectWritableSyncedSettingTargets(
        toThreadViewSnapshots(environments),
      );
      if (stampedViewsAt !== null) {
        viewsTracker.recordWritten(
          writableTargets.map((target) => ({ ...target, revisionKey: stampedViewsAt })),
        );
      }
      if (stampedDeferralsAt !== null) {
        deferralsTracker.recordWritten(
          writableTargets.map((target) => ({ ...target, revisionKey: stampedDeferralsAt })),
        );
      }

      return {
        nextLocal,
        writes: writableTargets.map(({ environmentId }) => ({
          environmentId,
          patch: patchFields,
        })),
        threadViewsUpdatedAt: stampedViewsAt,
        mailboxQueueDeferralsUpdatedAt: stampedDeferralsAt,
      };
    },

    planConvergence(input) {
      const { environments, local, preferredEnvironmentId, nowMs } = input;
      const activeIds = new Set(environments.map((environment) => environment.environmentId));
      viewsTracker.pruneEnvironments(activeIds);
      deferralsTracker.pruneEnvironments(activeIds);

      const viewsPlan = viewsTracker.claimReplication({
        environments: toThreadViewSnapshots(environments),
        local: { value: local.threadViews, updatedAt: local.threadViewsUpdatedAt },
        options: makeThreadViewsOptions(preferredEnvironmentId),
        nowMs,
      });
      const deferralsPlan = deferralsTracker.claimReplication({
        environments: toDeferralSnapshots(environments),
        local: {
          value: local.mailboxQueueDeferrals,
          updatedAt: local.mailboxQueueDeferralsUpdatedAt,
        },
        options: makeDeferralsOptions(preferredEnvironmentId),
        nowMs,
      });

      // Combine both slices into one patch per lagging environment.
      const patchesByEnvironment = new Map<
        EnvironmentId,
        {
          threadViews?: ReadonlyArray<ThreadView>;
          threadViewsUpdatedAt?: string;
          mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral>;
          mailboxQueueDeferralsUpdatedAt?: string;
        }
      >();
      for (const target of viewsPlan.targets) {
        const entry = patchesByEnvironment.get(target.environmentId) ?? {};
        entry.threadViews = normalizeThreadViews(target.value);
        entry.threadViewsUpdatedAt = target.updatedAt;
        patchesByEnvironment.set(target.environmentId, entry);
      }
      for (const target of deferralsPlan.targets) {
        const entry = patchesByEnvironment.get(target.environmentId) ?? {};
        entry.mailboxQueueDeferrals = normalizeMailboxQueueDeferrals(target.value);
        entry.mailboxQueueDeferralsUpdatedAt = target.updatedAt;
        patchesByEnvironment.set(target.environmentId, entry);
      }

      const viewsMirrorNeeded =
        viewsPlan.authoritative.source !== null &&
        viewsPlan.authoritative.source !== "local" &&
        (viewsPlan.authoritative.updatedAt !== local.threadViewsUpdatedAt ||
          !sameData(viewsPlan.authoritative.value, local.threadViews));
      const deferralsMirrorNeeded =
        deferralsPlan.authoritative.source !== null &&
        deferralsPlan.authoritative.source !== "local" &&
        (deferralsPlan.authoritative.updatedAt !== local.mailboxQueueDeferralsUpdatedAt ||
          !sameData(deferralsPlan.authoritative.value, local.mailboxQueueDeferrals));

      const nextLocal: ThreadViewsSyncLocalFallback | null =
        viewsMirrorNeeded || deferralsMirrorNeeded
          ? {
              threadViews: viewsMirrorNeeded
                ? normalizeThreadViews(viewsPlan.authoritative.value)
                : local.threadViews,
              threadViewsUpdatedAt: viewsMirrorNeeded
                ? viewsPlan.authoritative.updatedAt
                : local.threadViewsUpdatedAt,
              mailboxQueueDeferrals: deferralsMirrorNeeded
                ? normalizeMailboxQueueDeferrals(deferralsPlan.authoritative.value)
                : local.mailboxQueueDeferrals,
              mailboxQueueDeferralsUpdatedAt: deferralsMirrorNeeded
                ? deferralsPlan.authoritative.updatedAt
                : local.mailboxQueueDeferralsUpdatedAt,
            }
          : null;

      return {
        writes: [...patchesByEnvironment.entries()].map(([environmentId, patch]) => ({
          environmentId,
          patch,
        })),
        nextLocal,
        viewsPlan,
        deferralsPlan,
      };
    },

    reset() {
      viewsTracker.reset();
      deferralsTracker.reset();
    },
  };
}

export interface ThreadViewsSyncLocalSlices {
  readonly views: boolean;
  readonly deferrals: boolean;
}

/** Shared Web and Mobile runtime for optimistic, cross-environment threadViews synchronization. */
export function createThreadViewsSyncRuntime(input: {
  readonly labelPrefix: string;
  readonly registry: AtomRegistry.AtomRegistry;
  readonly serverConfigsAtom: Atom.Atom<ReadonlyMap<EnvironmentId, Pick<ServerConfig, "settings">>>;
  readonly connectionStateAtom: OptimisticSyncedConnectionAtom;
  readonly canWriteSettingsAtom: (environmentId: EnvironmentId) => Atom.Atom<boolean>;
  readonly primaryEnvironmentIdAtom?: Atom.Atom<EnvironmentId | null> | undefined;
  readonly localFallbackAtom: Atom.Atom<ThreadViewsSyncLocalFallback>;
  readonly writeLocalFallback: (
    next: ThreadViewsSyncLocalFallback,
    slices: ThreadViewsSyncLocalSlices,
  ) => void;
  readonly subscribeExtraSources?: ((run: () => void) => ReadonlyArray<() => void>) | undefined;
  readonly canConverge?: (() => boolean) | undefined;
  readonly sendUpdateSettings: (
    environmentId: EnvironmentId,
    patch: ServerSettingsPatch,
    label: string,
  ) => Promise<boolean> | void;
  readonly shouldSuspendConvergence?: (() => boolean) | undefined;
  readonly onReset?: (() => void) | undefined;
}) {
  const { registry, labelPrefix, localFallbackAtom, writeLocalFallback, sendUpdateSettings } =
    input;
  const controller = createThreadViewsSyncController();
  const viewsOverlay = createOptimisticSyncedSettingsOverlay<ReadonlyArray<ThreadView>>({
    registry,
    connectionStateAtom: input.connectionStateAtom,
    label: `${labelPrefix}:optimistic-thread-views`,
  });
  const deferralsOverlay = createOptimisticSyncedSettingsOverlay<
    ReadonlyArray<MailboxQueueDeferral>
  >({
    registry,
    connectionStateAtom: input.connectionStateAtom,
    label: `${labelPrefix}:optimistic-mailbox-deferrals`,
  });

  const syncEnvironmentsAtom = createThreadViewsSyncEnvironmentsAtom({
    serverConfigsAtom: input.serverConfigsAtom,
    connectionStateAtom: input.connectionStateAtom,
    canWriteSettingsAtom: input.canWriteSettingsAtom,
    label: `${labelPrefix}:thread-views-sync-environments`,
  });

  const convergedStateAtom = Atom.make((get) => {
    const base = resolveConvergedThreadViewsState(
      get(syncEnvironmentsAtom),
      get(localFallbackAtom),
      input.primaryEnvironmentIdAtom ? get(input.primaryEnvironmentIdAtom) : undefined,
    );
    const effectiveViews = resolveOptimisticSyncedValue(
      get(viewsOverlay.entriesAtom),
      base.threadViews,
      base.threadViewsUpdatedAt,
    );
    const effectiveDeferrals = resolveOptimisticSyncedValue(
      get(deferralsOverlay.entriesAtom),
      base.mailboxQueueDeferrals,
      base.mailboxQueueDeferralsUpdatedAt,
    );
    if (!effectiveViews.optimistic && !effectiveDeferrals.optimistic) {
      return base;
    }
    return {
      ...base,
      threadViews: effectiveViews.value,
      threadViewsUpdatedAt: effectiveViews.updatedAt,
      mailboxQueueDeferrals: effectiveDeferrals.value,
      mailboxQueueDeferralsUpdatedAt: effectiveDeferrals.updatedAt,
    };
  }).pipe(Atom.withEquality(sameData), Atom.withLabel(`${labelPrefix}:converged-thread-views`));

  const persistPatch = (
    patch: {
      readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
      readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
    },
    options?: { readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined },
  ): boolean => {
    const environments = registry.get(syncEnvironmentsAtom);
    if (environments.length === 0) {
      const plan = controller.planMutation({
        environments,
        local: registry.get(localFallbackAtom),
        threadViews: patch.threadViews,
        mailboxQueueDeferrals: patch.mailboxQueueDeferrals,
      });
      writeLocalFallback(plan.nextLocal, {
        views: patch.threadViews !== undefined,
        deferrals: patch.mailboxQueueDeferrals !== undefined,
      });
      return true;
    }
    const candidateTargetIds = environments
      .filter((environment) => environment.generation !== null && environment.canWriteSettings)
      .map((environment) => environment.environmentId);
    const targetPlan = viewsOverlay.planTargets({
      targetEnvironmentIds: candidateTargetIds,
      subjectEnvironmentIds: options?.subjectEnvironmentIds,
    });
    if (targetPlan === null) {
      return false;
    }
    const plan = controller.planMutation({
      environments,
      local: registry.get(localFallbackAtom),
      threadViews: patch.threadViews,
      mailboxQueueDeferrals: patch.mailboxQueueDeferrals,
    });

    const viewsEntryId =
      patch.threadViews !== undefined && plan.threadViewsUpdatedAt !== null
        ? viewsOverlay.begin({
            value: plan.nextLocal.threadViews,
            revisionAt: plan.threadViewsUpdatedAt,
            plan: targetPlan,
            onConfirmed: (confirmedViews, revisionAt) => {
              const currentLocal = registry.get(localFallbackAtom);
              const currentMs = parseSyncedSettingTimestampMs(currentLocal.threadViewsUpdatedAt);
              const nextMs = parseSyncedSettingTimestampMs(revisionAt);
              if (currentMs !== null && nextMs !== null && currentMs > nextMs) return;
              writeLocalFallback(
                {
                  ...currentLocal,
                  threadViews: confirmedViews,
                  threadViewsUpdatedAt: revisionAt,
                },
                { views: true, deferrals: false },
              );
            },
          })
        : null;
    const deferralsEntryId =
      patch.mailboxQueueDeferrals !== undefined && plan.mailboxQueueDeferralsUpdatedAt !== null
        ? deferralsOverlay.begin({
            value: plan.nextLocal.mailboxQueueDeferrals,
            revisionAt: plan.mailboxQueueDeferralsUpdatedAt,
            plan: targetPlan,
            onConfirmed: (confirmedDeferrals, revisionAt) => {
              const currentLocal = registry.get(localFallbackAtom);
              const currentMs = parseSyncedSettingTimestampMs(
                currentLocal.mailboxQueueDeferralsUpdatedAt,
              );
              const nextMs = parseSyncedSettingTimestampMs(revisionAt);
              if (currentMs !== null && nextMs !== null && currentMs > nextMs) return;
              writeLocalFallback(
                {
                  ...currentLocal,
                  mailboxQueueDeferrals: confirmedDeferrals,
                  mailboxQueueDeferralsUpdatedAt: revisionAt,
                },
                { views: false, deferrals: true },
              );
            },
          })
        : null;

    for (const write of plan.writes) {
      if (!targetPlan.targets.has(write.environmentId)) continue;
      const result = sendUpdateSettings(write.environmentId, write.patch, "update thread views");
      if (result && typeof result.then === "function") {
        const settle = (succeeded: boolean) => {
          if (viewsEntryId !== null) {
            viewsOverlay.settleTarget(viewsEntryId, write.environmentId, succeeded);
          }
          if (deferralsEntryId !== null) {
            deferralsOverlay.settleTarget(deferralsEntryId, write.environmentId, succeeded);
          }
        };
        void result.then(settle, () => settle(false));
      }
    }
    return true;
  };

  let lastMirroredLocal: ThreadViewsSyncLocalFallback | null = null;

  const syncAcrossEnvironments = (): void => {
    const environments = registry.get(syncEnvironmentsAtom);
    const local = registry.get(localFallbackAtom);
    const preferredEnvironmentId = input.primaryEnvironmentIdAtom
      ? registry.get(input.primaryEnvironmentIdAtom)
      : undefined;
    const confirmed = resolveConvergedThreadViewsState(environments, local, preferredEnvironmentId);
    viewsOverlay.pruneConfirmed(confirmed.threadViews, confirmed.threadViewsUpdatedAt);
    deferralsOverlay.pruneConfirmed(
      confirmed.mailboxQueueDeferrals,
      confirmed.mailboxQueueDeferralsUpdatedAt,
    );
    if (input.shouldSuspendConvergence?.()) return;
    if (input.canConverge && !input.canConverge()) return;
    const plan = controller.planConvergence({
      environments,
      local,
      preferredEnvironmentId,
    });
    if (plan.nextLocal !== null && !sameData(lastMirroredLocal, plan.nextLocal)) {
      const writeViews =
        plan.nextLocal.threadViewsUpdatedAt !== local.threadViewsUpdatedAt ||
        !sameData(plan.nextLocal.threadViews, local.threadViews);
      const writeDeferrals =
        plan.nextLocal.mailboxQueueDeferralsUpdatedAt !== local.mailboxQueueDeferralsUpdatedAt ||
        !sameData(plan.nextLocal.mailboxQueueDeferrals, local.mailboxQueueDeferrals);
      lastMirroredLocal = plan.nextLocal;
      writeLocalFallback(plan.nextLocal, { views: writeViews, deferrals: writeDeferrals });
    }
    for (const write of plan.writes) {
      void sendUpdateSettings(write.environmentId, write.patch, "sync thread views");
    }
  };

  const start = (): (() => void) => {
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
      ...(input.subscribeExtraSources
        ? input.subscribeExtraSources(run)
        : [registry.subscribe(localFallbackAtom, run)]),
    ];
    run();
    return () => {
      for (const unsubscribe of unsubscribes) unsubscribe();
    };
  };

  const reset = (): void => {
    viewsOverlay.reset();
    deferralsOverlay.reset();
    controller.reset();
    lastMirroredLocal = null;
    input.onReset?.();
  };

  return {
    syncEnvironmentsAtom,
    convergedStateAtom,
    persistPatch,
    syncAcrossEnvironments,
    start,
    reset,
  };
}
