import {
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type EnvironmentId,
  type MailboxQueueDeferral,
  type ServerConfig,
  type ServerSettingsPatch,
  type ThreadView,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import { AsyncResult, Atom } from "effect/reactivity";

import { sameData } from "./sameData.ts";
export { sameData };
import {
  createSyncedSettingReplicationTracker,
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
