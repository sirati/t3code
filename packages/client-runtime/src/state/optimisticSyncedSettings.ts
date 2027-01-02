import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

import { parseScopedThreadKey } from "../environment/scoped.ts";
import { sameData } from "./sameData.ts";
import { parseSyncedSettingTimestampMs } from "./syncedSettingConvergence.ts";

export function subjectEnvironmentIdsFromThreadKeys(
  threadKeys: ReadonlyArray<string>,
): ReadonlyArray<EnvironmentId> {
  const ids = new Set<EnvironmentId>();
  for (const key of threadKeys) {
    const parsed = parseScopedThreadKey(key);
    if (parsed !== null) {
      ids.add(parsed.environmentId);
    }
  }
  return [...ids];
}

export interface OptimisticSyncedConnectionState {
  readonly phase: string;
  readonly generation: number;
}

export type OptimisticSyncedConnectionAtom = (
  environmentId: EnvironmentId,
) => Atom.Atom<AsyncResult.AsyncResult<OptimisticSyncedConnectionState, unknown>>;

interface OptimisticSyncedSettingsEntry<T> {
  readonly id: number;
  readonly value: T;
  readonly revisionAt: string;
  /** Connected writable target environments -> connection generation when dispatched. */
  readonly targets: ReadonlyMap<EnvironmentId, number>;
  /** Optional environments owning the triaged threads; dropping any rolls back before confirmation. */
  readonly subjects: ReadonlyMap<EnvironmentId, number>;
  readonly ackedTargets: ReadonlySet<EnvironmentId>;
  readonly failedTargets: ReadonlySet<EnvironmentId>;
  readonly onConfirmed?: ((value: T, revisionAt: string) => void) | undefined;
  readonly confirmedCallbackFired: boolean;
}

interface OptimisticSyncedTargetPlan {
  readonly targets: ReadonlyMap<EnvironmentId, number>;
  readonly subjects: ReadonlyMap<EnvironmentId, number>;
}

function readConnectedEnvironmentGeneration(
  registry: AtomRegistry.AtomRegistry,
  connectionStateAtom: OptimisticSyncedConnectionAtom,
  environmentId: EnvironmentId,
): number | null {
  const result = registry.get(connectionStateAtom(environmentId));
  if (!AsyncResult.isSuccess(result)) return null;
  return result.value.phase === "connected" ? result.value.generation : null;
}

export function isEnvironmentConnectionHealthy(
  registry: AtomRegistry.AtomRegistry,
  connectionStateAtom: OptimisticSyncedConnectionAtom,
  environmentId: EnvironmentId,
): boolean {
  return readConnectedEnvironmentGeneration(registry, connectionStateAtom, environmentId) !== null;
}

function isOptimisticSyncedEntrySuperseded<T>(
  entry: Pick<OptimisticSyncedSettingsEntry<T>, "value" | "revisionAt" | "ackedTargets">,
  baseValue: T,
  baseUpdatedAt: string | null | undefined,
  sameValue: (left: T, right: T) => boolean = sameData,
): boolean {
  const entryMs = parseSyncedSettingTimestampMs(entry.revisionAt);
  const baseMs = parseSyncedSettingTimestampMs(baseUpdatedAt);
  if (baseMs !== null && entryMs !== null && baseMs >= entryMs) {
    return true;
  }
  if (entry.ackedTargets.size > 0 && sameValue(baseValue, entry.value)) {
    return true;
  }
  return false;
}

export function resolveOptimisticSyncedValue<T>(
  entries: ReadonlyArray<OptimisticSyncedSettingsEntry<T>>,
  baseValue: T,
  baseUpdatedAt: string | null | undefined,
  sameValue: (left: T, right: T) => boolean = sameData,
): {
  readonly value: T;
  readonly updatedAt: string | null;
  readonly optimistic: boolean;
} {
  for (let index = entries.length - 1; index >= 0; index -= 1) {
    const entry = entries[index]!;
    if (!isOptimisticSyncedEntrySuperseded(entry, baseValue, baseUpdatedAt, sameValue)) {
      return {
        value: entry.value,
        updatedAt: entry.revisionAt,
        optimistic: true,
      };
    }
  }
  return {
    value: baseValue,
    updatedAt: baseUpdatedAt ?? null,
    optimistic: false,
  };
}

function isEntryConfirmed<T>(entry: OptimisticSyncedSettingsEntry<T>): boolean {
  if (entry.ackedTargets.size === 0) return false;
  for (const subjectEnvId of entry.subjects.keys()) {
    if (entry.targets.has(subjectEnvId) && !entry.ackedTargets.has(subjectEnvId)) {
      return false;
    }
  }
  return true;
}

function shouldDropEntry<T>(entry: OptimisticSyncedSettingsEntry<T>): boolean {
  if (isEntryConfirmed(entry)) return false;
  for (const subjectEnvId of entry.subjects.keys()) {
    if (entry.failedTargets.has(subjectEnvId) && !entry.ackedTargets.has(subjectEnvId)) {
      return true;
    }
  }
  if (entry.ackedTargets.size > 0) return false;
  for (const environmentId of entry.targets.keys()) {
    if (!entry.failedTargets.has(environmentId)) return false;
  }
  return true;
}

interface OptimisticSyncedSettingsOverlay<T> {
  readonly entriesAtom: Atom.Atom<ReadonlyArray<OptimisticSyncedSettingsEntry<T>>>;
  /**
   * Checks whether an optimistic write may proceed right now. Returns `null` when any subject
   * environment or every target environment is not actively connected.
   */
  readonly planTargets: (input: {
    readonly targetEnvironmentIds: ReadonlyArray<EnvironmentId>;
    readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined;
  }) => OptimisticSyncedTargetPlan | null;
  /** Registers an optimistic value immediately and watches target connections for drops. */
  readonly begin: (input: {
    readonly value: T;
    readonly revisionAt: string;
    readonly plan: OptimisticSyncedTargetPlan;
    readonly onConfirmed?: ((value: T, revisionAt: string) => void) | undefined;
  }) => number;
  /** Marks a target RPC as succeeded or failed; rolls back immediately if no live target remains. */
  readonly settleTarget: (
    entryId: number,
    environmentId: EnvironmentId,
    succeeded: boolean,
  ) => void;
  /** Drops entries already reflected by server-confirmed state and releases idle subscriptions. */
  readonly pruneConfirmed: (baseValue: T, baseUpdatedAt: string | null | undefined) => void;
  /** Clears all optimistic entries and connection subscriptions. */
  readonly reset: () => void;
}

/**
 * Tracks in-flight optimistic synced-setting mutations (such as mailbox deferrals, view snoozes,
 * hides, and workspace view edits) and rolls back unconfirmed entries the moment a watched
 * environment leaves `connected` or its RPC fails.
 */
export function createOptimisticSyncedSettingsOverlay<T>(input: {
  readonly registry: AtomRegistry.AtomRegistry;
  readonly connectionStateAtom: OptimisticSyncedConnectionAtom;
  readonly sameValue?: ((left: T, right: T) => boolean) | undefined;
  readonly label: string;
}): OptimisticSyncedSettingsOverlay<T> {
  const { registry, connectionStateAtom } = input;
  const sameValue = input.sameValue ?? sameData;
  const entriesAtom = Atom.make<ReadonlyArray<OptimisticSyncedSettingsEntry<T>>>([]).pipe(
    Atom.keepAlive,
    Atom.withLabel(input.label),
  );
  const subscriptions = new Map<EnvironmentId, () => void>();
  let nextEntryId = 1;

  const watchedEnvironmentIds = (
    entries: ReadonlyArray<OptimisticSyncedSettingsEntry<T>>,
  ): ReadonlySet<EnvironmentId> => {
    const needed = new Set<EnvironmentId>();
    for (const entry of entries) {
      if (isEntryConfirmed(entry)) continue;
      for (const environmentId of entry.subjects.keys()) {
        if (!entry.ackedTargets.has(environmentId) && !entry.failedTargets.has(environmentId)) {
          needed.add(environmentId);
        }
      }
      for (const environmentId of entry.targets.keys()) {
        if (!entry.ackedTargets.has(environmentId) && !entry.failedTargets.has(environmentId)) {
          needed.add(environmentId);
        }
      }
    }
    return needed;
  };

  const syncSubscriptions = (entries: ReadonlyArray<OptimisticSyncedSettingsEntry<T>>): void => {
    const needed = watchedEnvironmentIds(entries);
    for (const [environmentId, unsubscribe] of subscriptions) {
      if (!needed.has(environmentId)) {
        unsubscribe();
        subscriptions.delete(environmentId);
      }
    }
    for (const environmentId of needed) {
      if (subscriptions.has(environmentId)) continue;
      subscriptions.set(
        environmentId,
        registry.subscribe(connectionStateAtom(environmentId), () =>
          handleConnectionChange(environmentId),
        ),
      );
    }
  };

  const setEntries = (next: ReadonlyArray<OptimisticSyncedSettingsEntry<T>>): void => {
    registry.set(entriesAtom, next);
    syncSubscriptions(next);
  };

  const handleConnectionChange = (environmentId: EnvironmentId): void => {
    const currentGeneration = readConnectedEnvironmentGeneration(
      registry,
      connectionStateAtom,
      environmentId,
    );
    const current = registry.get(entriesAtom);
    if (current.length === 0) return;

    let changed = false;
    const next: Array<OptimisticSyncedSettingsEntry<T>> = [];
    for (const entry of current) {
      if (isEntryConfirmed(entry)) {
        next.push(entry);
        continue;
      }
      const subjectGeneration = entry.subjects.get(environmentId);
      const targetGeneration = entry.targets.get(environmentId);
      if (targetGeneration === undefined && subjectGeneration === undefined) {
        next.push(entry);
        continue;
      }
      const expectedGeneration = subjectGeneration ?? targetGeneration!;
      const dropped = currentGeneration === null || currentGeneration !== expectedGeneration;
      if (!dropped || entry.ackedTargets.has(environmentId)) {
        next.push(entry);
        continue;
      }
      changed = true;
      const failedTargets = new Set(entry.failedTargets);
      failedTargets.add(environmentId);
      const updated: OptimisticSyncedSettingsEntry<T> = {
        ...entry,
        failedTargets,
      };
      if (!shouldDropEntry(updated)) {
        next.push(updated);
      }
    }
    if (changed) {
      setEntries(next);
    }
  };

  const planTargets: OptimisticSyncedSettingsOverlay<T>["planTargets"] = ({
    targetEnvironmentIds,
    subjectEnvironmentIds,
  }) => {
    const subjects = new Map<EnvironmentId, number>();
    if (subjectEnvironmentIds) {
      for (const environmentId of subjectEnvironmentIds) {
        const generation = readConnectedEnvironmentGeneration(
          registry,
          connectionStateAtom,
          environmentId,
        );
        if (generation === null) return null;
        subjects.set(environmentId, generation);
      }
    }
    const targets = new Map<EnvironmentId, number>();
    for (const environmentId of targetEnvironmentIds) {
      const generation = readConnectedEnvironmentGeneration(
        registry,
        connectionStateAtom,
        environmentId,
      );
      if (generation !== null) {
        targets.set(environmentId, generation);
      }
    }
    if (targets.size === 0) return null;
    return { targets, subjects };
  };

  const begin: OptimisticSyncedSettingsOverlay<T>["begin"] = ({
    value,
    revisionAt,
    plan,
    onConfirmed,
  }) => {
    const id = nextEntryId++;
    const entry: OptimisticSyncedSettingsEntry<T> = {
      id,
      value,
      revisionAt,
      targets: new Map(plan.targets),
      subjects: new Map(plan.subjects),
      ackedTargets: new Set(),
      failedTargets: new Set(),
      onConfirmed,
      confirmedCallbackFired: false,
    };
    const next = [...registry.get(entriesAtom), entry];
    setEntries(next);
    return id;
  };

  const settleTarget: OptimisticSyncedSettingsOverlay<T>["settleTarget"] = (
    entryId,
    environmentId,
    succeeded,
  ) => {
    const current = registry.get(entriesAtom);
    const index = current.findIndex((entry) => entry.id === entryId);
    if (index === -1) return;
    const entry = current[index]!;
    let confirmToFire: { readonly value: T; readonly revisionAt: string } | null = null;
    let updated: OptimisticSyncedSettingsEntry<T>;
    if (succeeded) {
      const ackedTargets = new Set(entry.ackedTargets);
      ackedTargets.add(environmentId);
      const failedTargets = new Set(entry.failedTargets);
      failedTargets.delete(environmentId);
      let allWrittenSubjectsAcked = true;
      for (const subjectEnvId of entry.subjects.keys()) {
        if (entry.targets.has(subjectEnvId) && !ackedTargets.has(subjectEnvId)) {
          allWrittenSubjectsAcked = false;
          break;
        }
      }
      const shouldFireConfirm =
        !entry.confirmedCallbackFired && entry.onConfirmed !== undefined && allWrittenSubjectsAcked;
      if (shouldFireConfirm) {
        confirmToFire = { value: entry.value, revisionAt: entry.revisionAt };
      }
      updated = {
        ...entry,
        ackedTargets,
        failedTargets,
        confirmedCallbackFired: entry.confirmedCallbackFired || shouldFireConfirm,
      };
    } else {
      const failedTargets = new Set(entry.failedTargets);
      failedTargets.add(environmentId);
      updated = {
        ...entry,
        failedTargets,
      };
    }

    const next = shouldDropEntry(updated)
      ? current.filter((candidate) => candidate.id !== entryId)
      : current.map((candidate) => (candidate.id === entryId ? updated : candidate));
    setEntries(next);
    if (confirmToFire !== null) {
      entry.onConfirmed?.(confirmToFire.value, confirmToFire.revisionAt);
    }
  };

  const pruneConfirmed: OptimisticSyncedSettingsOverlay<T>["pruneConfirmed"] = (
    baseValue,
    baseUpdatedAt,
  ) => {
    const current = registry.get(entriesAtom);
    if (current.length === 0) return;
    const remaining = current.filter(
      (entry) => !isOptimisticSyncedEntrySuperseded(entry, baseValue, baseUpdatedAt, sameValue),
    );
    if (remaining.length !== current.length) {
      setEntries(remaining);
    }
  };

  const reset = (): void => {
    for (const unsubscribe of subscriptions.values()) unsubscribe();
    subscriptions.clear();
    if (registry.get(entriesAtom).length > 0) {
      registry.set(entriesAtom, []);
    }
  };

  return {
    entriesAtom,
    planTargets,
    begin,
    settleTarget,
    pruneConfirmed,
    reset,
  };
}
