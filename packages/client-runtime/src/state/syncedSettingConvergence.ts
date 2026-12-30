import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";

/** One environment's snapshot of a revisioned cross-environment synced setting. */
export interface SyncedSettingEnvironmentSnapshot<T> {
  readonly environmentId: EnvironmentId;
  readonly value: T;
  readonly updatedAt: string | null;
  /** Non-null when this environment is currently connected (its connection generation). */
  readonly generation: number | null;
  /** Whether the client session holds `settings:write` on this environment. */
  readonly canWriteSettings: boolean;
}

/** Optional local offline/optimistic snapshot stored on this device. */
export interface SyncedSettingLocalSnapshot<T> {
  readonly value: T;
  readonly updatedAt: string | null;
}

export interface SyncedSettingResolution<T> {
  readonly value: T;
  readonly updatedAt: string | null;
  readonly source: EnvironmentId | "local" | null;
}

export interface SyncedSettingConvergenceOptions<T> {
  readonly emptyValue: T;
  /**
   * Whether `value` carries real user data (e.g. `items.length > 0`). Used as the migration
   * tie-breaker when timestamps are missing so an unmigrated empty host never wipes out data.
   */
  readonly hasData: (value: T) => boolean;
  readonly sameValue: (left: T, right: T) => boolean;
  /** Final deterministic tie-breaker when timestamps, data presence, and connectivity are equal. */
  readonly preferredEnvironmentId?: EnvironmentId | null | undefined;
}

export interface SyncedSettingReplicationRecord {
  readonly generation: number;
  readonly revisionKey: string;
  /** Set on untimestamped legacy migrations to deduplicate while RPCs are still in flight. */
  readonly legacyKey?: string | undefined;
}

export interface SyncedSettingReplicationTarget<T> {
  readonly environmentId: EnvironmentId;
  readonly generation: number;
  readonly value: T;
  readonly updatedAt: string;
  readonly revisionKey: string;
  readonly legacyKey?: string | undefined;
}

export interface SyncedSettingReplicationPlan<T> {
  readonly authoritative: SyncedSettingResolution<T>;
  readonly targetUpdatedAt: string | null;
  readonly targets: ReadonlyArray<SyncedSettingReplicationTarget<T>>;
}

export function parseSyncedSettingTimestampMs(value: string | null | undefined): number | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  if (trimmed.length === 0) return null;
  const ms = Date.parse(trimmed);
  return Number.isFinite(ms) ? ms : null;
}

/** Returns an ISO timestamp strictly greater than every valid existing timestamp and at least `nowMs`. */
export function nextMonotonicSettingTimestamp(
  existingTimestamps: Iterable<string | null | undefined>,
  nowMs = DateTime.toEpochMillis(DateTime.nowUnsafe()),
): string {
  let maxExistingMs: number | null = null;
  for (const timestamp of existingTimestamps) {
    const parsed = parseSyncedSettingTimestampMs(timestamp);
    if (parsed !== null && (maxExistingMs === null || parsed > maxExistingMs)) {
      maxExistingMs = parsed;
    }
  }
  const nextMs = maxExistingMs !== null ? Math.max(nowMs, maxExistingMs + 1) : nowMs;
  return DateTime.formatIso(DateTime.makeUnsafe(nextMs));
}

function compareEnvironmentCandidates<T>(
  left: SyncedSettingEnvironmentSnapshot<T>,
  right: SyncedSettingEnvironmentSnapshot<T>,
  options: SyncedSettingConvergenceOptions<T>,
): number {
  const leftMs = parseSyncedSettingTimestampMs(left.updatedAt);
  const rightMs = parseSyncedSettingTimestampMs(right.updatedAt);
  if (leftMs !== null && rightMs === null) return 1;
  if (leftMs === null && rightMs !== null) return -1;
  if (leftMs !== null && rightMs !== null && leftMs !== rightMs) {
    return leftMs > rightMs ? 1 : -1;
  }

  const leftHasData = options.hasData(left.value);
  const rightHasData = options.hasData(right.value);
  if (leftHasData !== rightHasData) {
    return leftHasData ? 1 : -1;
  }

  const leftConnected = left.generation !== null;
  const rightConnected = right.generation !== null;
  if (leftConnected !== rightConnected) {
    return leftConnected ? 1 : -1;
  }

  if (options.preferredEnvironmentId != null) {
    if (
      left.environmentId === options.preferredEnvironmentId &&
      right.environmentId !== options.preferredEnvironmentId
    ) {
      return 1;
    }
    if (
      right.environmentId === options.preferredEnvironmentId &&
      left.environmentId !== options.preferredEnvironmentId
    ) {
      return -1;
    }
  }

  if (left.environmentId < right.environmentId) return 1;
  if (left.environmentId > right.environmentId) return -1;
  return 0;
}

/**
 * Picks the newest `updatedAt` across loaded environments (breaking missing-timestamp ties toward
 * non-empty data). A local snapshot overrides loaded servers only with a strictly newer timestamp.
 */
export function resolveAuthoritativeSyncedSetting<T>(
  environments: ReadonlyArray<SyncedSettingEnvironmentSnapshot<T>>,
  local: SyncedSettingLocalSnapshot<T> | null | undefined,
  options: SyncedSettingConvergenceOptions<T>,
): SyncedSettingResolution<T> {
  let bestServer: SyncedSettingEnvironmentSnapshot<T> | null = null;
  for (const candidate of environments) {
    if (bestServer === null || compareEnvironmentCandidates(candidate, bestServer, options) > 0) {
      bestServer = candidate;
    }
  }

  if (bestServer === null) {
    if (local !== null && local !== undefined) {
      return {
        value: local.value,
        updatedAt: local.updatedAt,
        source: "local",
      };
    }
    return {
      value: options.emptyValue,
      updatedAt: null,
      source: null,
    };
  }

  const localMs = parseSyncedSettingTimestampMs(local?.updatedAt);
  const serverMs = parseSyncedSettingTimestampMs(bestServer.updatedAt);
  if (local != null && localMs !== null && (serverMs === null || localMs > serverMs)) {
    return {
      value: local.value,
      updatedAt: local.updatedAt,
      source: "local",
    };
  }

  return {
    value: bestServer.value,
    updatedAt: bestServer.updatedAt,
    source: bestServer.environmentId,
  };
}

export function selectWritableSyncedSettingTargets<T>(
  environments: ReadonlyArray<SyncedSettingEnvironmentSnapshot<T>>,
): ReadonlyArray<{ readonly environmentId: EnvironmentId; readonly generation: number }> {
  return environments.flatMap((environment) =>
    environment.generation !== null && environment.canWriteSettings
      ? [{ environmentId: environment.environmentId, generation: environment.generation }]
      : [],
  );
}

/**
 * Computes which connected writable environments lag behind the authoritative snapshot and need
 * replication, deduplicated per `(environmentId, generation, revisionKey)` so old servers or
 * in-flight writes never cause RPC loops.
 */
export function planSyncedSettingReplication<T>(input: {
  readonly environments: ReadonlyArray<SyncedSettingEnvironmentSnapshot<T>>;
  readonly local: SyncedSettingLocalSnapshot<T> | null | undefined;
  readonly options: SyncedSettingConvergenceOptions<T>;
  readonly replicatedByEnvironment: ReadonlyMap<EnvironmentId, SyncedSettingReplicationRecord>;
  readonly lastStampedAt?: string | null | undefined;
  readonly nowMs?: number | undefined;
}): SyncedSettingReplicationPlan<T> {
  const { environments, local, options, replicatedByEnvironment, lastStampedAt, nowMs } = input;
  // Disconnected environments without a monotonic timestamp may hold stale disk caches;
  // do not let them overwrite live servers during convergence.
  const eligibleSources = environments.filter(
    (environment) =>
      environment.generation !== null ||
      parseSyncedSettingTimestampMs(environment.updatedAt) !== null,
  );
  const authoritative = resolveAuthoritativeSyncedSetting(eligibleSources, local, options);
  if (authoritative.source === null) {
    return { authoritative, targetUpdatedAt: null, targets: [] };
  }

  const writable = environments.filter(
    (environment) => environment.generation !== null && environment.canWriteSettings,
  );
  if (writable.length === 0) {
    return { authoritative, targetUpdatedAt: null, targets: [] };
  }

  const authMs = parseSyncedSettingTimestampMs(authoritative.updatedAt);
  if (authMs !== null && authoritative.updatedAt !== null) {
    const targetUpdatedAt = authoritative.updatedAt;
    const targets: Array<SyncedSettingReplicationTarget<T>> = [];
    for (const environment of writable) {
      const envMs = parseSyncedSettingTimestampMs(environment.updatedAt);
      const isLagging =
        envMs === null ||
        envMs < authMs ||
        (envMs === authMs && !options.sameValue(environment.value, authoritative.value));
      if (!isLagging) continue;
      const recorded = replicatedByEnvironment.get(environment.environmentId);
      if (
        recorded !== undefined &&
        recorded.generation === environment.generation &&
        recorded.revisionKey === targetUpdatedAt
      ) {
        continue;
      }
      targets.push({
        environmentId: environment.environmentId,
        generation: environment.generation!,
        value: authoritative.value,
        updatedAt: targetUpdatedAt,
        revisionKey: targetUpdatedAt,
      });
    }
    return {
      authoritative,
      targetUpdatedAt: targets.length > 0 ? targetUpdatedAt : null,
      targets,
    };
  }

  // Legacy untimestamped migration: only replicate when authoritative carries real data and at
  // least one connected writable environment differs (e.g. unmigrated host with `[]`).
  if (!options.hasData(authoritative.value)) {
    return { authoritative, targetUpdatedAt: null, targets: [] };
  }
  const hasLaggingWritable = writable.some(
    (environment) => !options.sameValue(environment.value, authoritative.value),
  );
  if (!hasLaggingWritable) {
    return { authoritative, targetUpdatedAt: null, targets: [] };
  }

  const legacyKey = `legacy:${JSON.stringify(authoritative.value)}`;
  const pendingWritable = writable.filter((environment) => {
    const recorded = replicatedByEnvironment.get(environment.environmentId);
    return !(
      recorded !== undefined &&
      recorded.generation === environment.generation &&
      recorded.legacyKey === legacyKey
    );
  });
  if (pendingWritable.length === 0) {
    return { authoritative, targetUpdatedAt: null, targets: [] };
  }

  const targetUpdatedAt = nextMonotonicSettingTimestamp(
    [lastStampedAt, local?.updatedAt, ...environments.map((environment) => environment.updatedAt)],
    nowMs,
  );
  return {
    authoritative,
    targetUpdatedAt,
    targets: pendingWritable.map((environment) => ({
      environmentId: environment.environmentId,
      generation: environment.generation!,
      value: authoritative.value,
      updatedAt: targetUpdatedAt,
      revisionKey: targetUpdatedAt,
      legacyKey,
    })),
  };
}

export interface SyncedSettingReplicationTracker {
  stampNextTimestamp: (
    existingTimestamps: Iterable<string | null | undefined>,
    nowMs?: number,
  ) => string;
  recordWritten: (
    entries: ReadonlyArray<{
      readonly environmentId: EnvironmentId;
      readonly generation: number;
      readonly revisionKey: string;
      readonly legacyKey?: string | undefined;
    }>,
  ) => void;
  claimReplication: <T>(input: {
    readonly environments: ReadonlyArray<SyncedSettingEnvironmentSnapshot<T>>;
    readonly local: SyncedSettingLocalSnapshot<T> | null | undefined;
    readonly options: SyncedSettingConvergenceOptions<T>;
    readonly nowMs?: number | undefined;
  }) => SyncedSettingReplicationPlan<T>;
  pruneEnvironments: (activeEnvironmentIds: ReadonlySet<EnvironmentId>) => void;
  reset: () => void;
}

/** Stateful per-setting dedup + monotonic timestamp tracker shared by fan-out writes and convergence. */
export function createSyncedSettingReplicationTracker(): SyncedSettingReplicationTracker {
  const replicatedByEnvironment = new Map<EnvironmentId, SyncedSettingReplicationRecord>();
  let lastStampedAt: string | null = null;

  const advanceFloor = (timestamp: string): void => {
    const nextMs = parseSyncedSettingTimestampMs(timestamp);
    const currentMs = parseSyncedSettingTimestampMs(lastStampedAt);
    if (nextMs !== null && (currentMs === null || nextMs > currentMs)) {
      lastStampedAt = timestamp;
    }
  };

  return {
    stampNextTimestamp(existingTimestamps, nowMs) {
      const stamped = nextMonotonicSettingTimestamp([lastStampedAt, ...existingTimestamps], nowMs);
      advanceFloor(stamped);
      return stamped;
    },
    recordWritten(entries) {
      for (const entry of entries) {
        replicatedByEnvironment.set(entry.environmentId, {
          generation: entry.generation,
          revisionKey: entry.revisionKey,
          ...(entry.legacyKey !== undefined ? { legacyKey: entry.legacyKey } : {}),
        });
      }
    },
    claimReplication(input) {
      const plan = planSyncedSettingReplication({
        ...input,
        replicatedByEnvironment,
        lastStampedAt,
      });
      if (plan.targetUpdatedAt !== null) {
        advanceFloor(plan.targetUpdatedAt);
      }
      for (const target of plan.targets) {
        replicatedByEnvironment.set(target.environmentId, {
          generation: target.generation,
          revisionKey: target.revisionKey,
          ...(target.legacyKey !== undefined ? { legacyKey: target.legacyKey } : {}),
        });
      }
      return plan;
    },
    pruneEnvironments(activeEnvironmentIds) {
      for (const environmentId of replicatedByEnvironment.keys()) {
        if (!activeEnvironmentIds.has(environmentId)) {
          replicatedByEnvironment.delete(environmentId);
        }
      }
    },
    reset() {
      replicatedByEnvironment.clear();
      lastStampedAt = null;
    },
  };
}
