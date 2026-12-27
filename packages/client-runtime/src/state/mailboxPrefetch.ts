import type { EnvironmentId, ScopedThreadRef } from "@t3tools/contracts";

import { scopeThreadRef, scopedThreadKey } from "../environment/scoped.ts";
import type { SaveLatestThreadPageOutcome } from "./environmentThreads.ts";
import type { EnvironmentThreadShell } from "./models.ts";

export const DEFAULT_MAILBOX_PREFETCH_COUNT = 3;

const DEFAULT_MAX_TRACKED_ENTRIES = 256;
const DEFAULT_INITIAL_RETRY_DELAY_MS = 5_000;
const DEFAULT_MAX_RETRY_DELAY_MS = 60_000;

export type MailboxPrefetchThreadInput = Pick<
  EnvironmentThreadShell,
  | "environmentId"
  | "id"
  | "updatedAt"
  | "latestRun"
  | "itemCount"
  | "visibleItemCount"
  | "hasPendingApprovals"
  | "hasPendingUserInput"
  | "hasActionableProposedPlan"
  | "archivedAt"
  | "deletedAt"
> & {
  readonly hasPendingSecret?: EnvironmentThreadShell["hasPendingSecret"] | undefined;
  readonly pendingUserInputAt?: EnvironmentThreadShell["pendingUserInputAt"] | undefined;
  readonly pendingSecretAt?: EnvironmentThreadShell["pendingSecretAt"] | undefined;
  readonly pendingGuestMessageCount?:
    | EnvironmentThreadShell["pendingGuestMessageCount"]
    | undefined;
  readonly source?: Pick<EnvironmentThreadShell["source"], "pendingRuntimeRequest"> | undefined;
};

export interface MailboxPrefetchTarget {
  readonly key: string;
  readonly ref: ScopedThreadRef;
  readonly freshness: string;
}

export type MailboxPrefetchOutcome = "completed" | "unsupported" | "retry";

export function mailboxPrefetchOutcomeFromSaveResult(
  result: SaveLatestThreadPageOutcome,
): MailboxPrefetchOutcome {
  switch (result) {
    case "saved":
    case "already-fresh":
    case "held":
    case "missing":
      return "completed";
    case "unsupported":
      return "unsupported";
    case "unavailable":
      return "retry";
  }
}

/**
 * Fingerprints content-relevant thread fields while ignoring UI-only churn (`lastVisitedAt`,
 * `opens`, `connectionPhase`, clock ticks) so unchanged threads are not re-downloaded.
 */
export function mailboxPrefetchFreshnessKey(thread: MailboxPrefetchThreadInput): string {
  return [
    thread.updatedAt,
    thread.latestRun?.runId ?? "",
    thread.latestRun?.status ?? "",
    thread.latestRun?.completedAt ?? "",
    String(thread.itemCount),
    String(thread.visibleItemCount),
    thread.hasPendingApprovals ? "1" : "0",
    thread.hasPendingUserInput ? "1" : "0",
    thread.hasPendingSecret === true ? "1" : "0",
    thread.pendingUserInputAt ?? "",
    thread.pendingSecretAt ?? "",
    String(thread.pendingGuestMessageCount ?? 0),
    thread.hasActionableProposedPlan ? "1" : "0",
    thread.archivedAt ?? "",
    thread.deletedAt ?? "",
    thread.source?.pendingRuntimeRequest?.id ?? "",
  ].join("\u0000");
}

export function mailboxPrefetchTargetsEqual(
  left: ReadonlyArray<MailboxPrefetchTarget>,
  right: ReadonlyArray<MailboxPrefetchTarget>,
): boolean {
  if (left === right) return true;
  if (left.length !== right.length) return false;
  for (let index = 0; index < left.length; index += 1) {
    const a = left[index]!;
    const b = right[index]!;
    if (a.key !== b.key || a.freshness !== b.freshness) return false;
  }
  return true;
}

/**
 * Selects the next `count` threads in exact mailbox jump order: ordered queue threads first
 * (excluding `currentThreadKey` and `excludeKeys`), then fallback snoozed threads only if
 * fewer than `count` queue threads remain.
 */
export function selectMailboxPrefetchTargets<T extends MailboxPrefetchThreadInput>(input: {
  readonly mailboxQueueThreads: ReadonlyArray<T>;
  readonly mailboxSnoozedThreads?: ReadonlyArray<T> | undefined;
  readonly currentThreadKey: string | null;
  readonly excludeKeys?: ReadonlySet<string> | undefined;
  readonly count?: number | undefined;
}): ReadonlyArray<MailboxPrefetchTarget> {
  const limit = Math.max(0, Math.floor(input.count ?? DEFAULT_MAILBOX_PREFETCH_COUNT));
  if (limit === 0) return [];
  const seen = new Set<string>();
  const targets: MailboxPrefetchTarget[] = [];

  const append = (threads: ReadonlyArray<T>) => {
    for (const thread of threads) {
      if (targets.length >= limit) return;
      const ref = scopeThreadRef(thread.environmentId, thread.id);
      const key = scopedThreadKey(ref);
      if (key === input.currentThreadKey || input.excludeKeys?.has(key) || seen.has(key)) {
        continue;
      }
      seen.add(key);
      targets.push({
        key,
        ref,
        freshness: mailboxPrefetchFreshnessKey(thread),
      });
    }
  };

  append(input.mailboxQueueThreads);
  if (
    targets.length < limit &&
    input.mailboxSnoozedThreads !== undefined &&
    input.mailboxSnoozedThreads.length > 0
  ) {
    append(input.mailboxSnoozedThreads);
  }
  return targets;
}

interface RetryBackoffEntry {
  readonly environmentId: EnvironmentId;
  readonly freshness: string;
  readonly attempts: number;
  readonly nextRetryAt: number;
}

interface SessionScopedFreshnessEntry {
  readonly environmentId: EnvironmentId;
  readonly freshness: string;
}

export interface MailboxThreadPrefetcher {
  readonly update: (targets: ReadonlyArray<MailboxPrefetchTarget>) => void;
  readonly invalidateEnvironment: (environmentId: EnvironmentId) => void;
  readonly dispose: () => void;
}

export interface MailboxThreadPrefetcherOptions<TimerHandle = ReturnType<typeof setTimeout>> {
  readonly prefetch: (target: MailboxPrefetchTarget) => Promise<MailboxPrefetchOutcome>;
  readonly isEnvironmentReady?: ((environmentId: EnvironmentId) => boolean) | undefined;
  readonly maxTrackedEntries?: number | undefined;
  readonly initialRetryDelayMs?: number | undefined;
  readonly maxRetryDelayMs?: number | undefined;
  readonly now?: (() => number) | undefined;
  readonly setTimer?: ((callback: () => void, delayMs: number) => TimerHandle) | undefined;
  readonly clearTimer?: ((handle: TimerHandle) => void) | undefined;
}

function setBoundedLru<K, V>(map: Map<K, V>, key: K, value: V, limit: number): void {
  if (map.has(key)) {
    map.delete(key);
  }
  map.set(key, value);
  while (map.size > limit) {
    const oldest = map.keys().next();
    if (oldest.done) break;
    map.delete(oldest.value);
  }
}

function touchLru<K, V>(map: Map<K, V>, key: K, value: V): void {
  map.delete(key);
  map.set(key, value);
}

/**
 * Runs mailbox thread snapshot prefetches strictly sequentially (concurrency 1) in latest
 * priority order so target #1 never competes with #2 or #3 for bandwidth.
 */
export function createMailboxThreadPrefetcher<TimerHandle = ReturnType<typeof setTimeout>>(
  options: MailboxThreadPrefetcherOptions<TimerHandle>,
): MailboxThreadPrefetcher {
  const maxTrackedEntries = Math.max(
    1,
    Math.floor(options.maxTrackedEntries ?? DEFAULT_MAX_TRACKED_ENTRIES),
  );
  const initialRetryDelayMs = Math.max(
    0,
    options.initialRetryDelayMs ?? DEFAULT_INITIAL_RETRY_DELAY_MS,
  );
  const maxRetryDelayMs = Math.max(
    initialRetryDelayMs,
    options.maxRetryDelayMs ?? DEFAULT_MAX_RETRY_DELAY_MS,
  );
  // oxlint-disable-next-line effecttsgo/global-date -- Prefetch backoff runs outside an Effect runtime.
  const now = options.now ?? (() => Date.now());
  const setTimer =
    options.setTimer ??
    ((callback: () => void, delayMs: number) =>
      // oxlint-disable-next-line effecttsgo/global-timers -- Prefetch backoff runs outside an Effect runtime.
      setTimeout(callback, delayMs) as TimerHandle);
  const clearTimer =
    options.clearTimer ??
    ((handle: TimerHandle) => clearTimeout(handle as ReturnType<typeof setTimeout>));

  let disposed = false;
  let running = false;
  let desiredTargets: ReadonlyArray<MailboxPrefetchTarget> = [];
  const completedFreshness = new Map<string, string>();
  const unsupportedFreshness = new Map<string, SessionScopedFreshnessEntry>();
  const retryBackoff = new Map<string, RetryBackoffEntry>();
  const envGeneration = new Map<EnvironmentId, number>();
  let retryTimer: TimerHandle | null = null;
  let retryTimerDueAt: number | null = null;

  const clearRetryTimer = () => {
    if (retryTimer !== null) {
      clearTimer(retryTimer);
      retryTimer = null;
      retryTimerDueAt = null;
    }
  };

  const scheduleRetryTimer = (dueAt: number, currentNow: number) => {
    if (disposed) return;
    if (retryTimer !== null && retryTimerDueAt !== null && retryTimerDueAt <= dueAt) {
      return;
    }
    clearRetryTimer();
    retryTimerDueAt = dueAt;
    retryTimer = setTimer(
      () => {
        retryTimer = null;
        retryTimerDueAt = null;
        pump();
      },
      Math.max(0, dueAt - currentNow),
    );
  };

  const pickNextTarget = (): {
    readonly target: MailboxPrefetchTarget | undefined;
    readonly earliestRetryAt: number | null;
    readonly currentNow: number;
  } => {
    const currentNow = now();
    let earliestRetryAt: number | null = null;
    for (const target of desiredTargets) {
      if (
        options.isEnvironmentReady !== undefined &&
        !options.isEnvironmentReady(target.ref.environmentId)
      ) {
        continue;
      }
      const completed = completedFreshness.get(target.key);
      if (completed === target.freshness) {
        touchLru(completedFreshness, target.key, completed);
        continue;
      }
      const unsupported = unsupportedFreshness.get(target.key);
      if (unsupported !== undefined && unsupported.freshness === target.freshness) {
        touchLru(unsupportedFreshness, target.key, unsupported);
        continue;
      }
      const retry = retryBackoff.get(target.key);
      if (retry !== undefined && retry.freshness === target.freshness) {
        if (currentNow < retry.nextRetryAt) {
          earliestRetryAt =
            earliestRetryAt === null
              ? retry.nextRetryAt
              : Math.min(earliestRetryAt, retry.nextRetryAt);
          continue;
        }
      }
      return { target, earliestRetryAt, currentNow };
    }
    return { target: undefined, earliestRetryAt, currentNow };
  };

  const drain = async () => {
    running = true;
    try {
      while (!disposed) {
        const picked = pickNextTarget();
        if (picked.target === undefined) {
          if (picked.earliestRetryAt !== null) {
            scheduleRetryTimer(picked.earliestRetryAt, picked.currentNow);
          } else {
            clearRetryTimer();
          }
          break;
        }
        clearRetryTimer();
        const target = picked.target;
        const attemptGeneration = envGeneration.get(target.ref.environmentId) ?? 0;
        let outcome: MailboxPrefetchOutcome;
        try {
          outcome = await options.prefetch(target);
        } catch {
          outcome = "retry";
        }
        if (disposed) break;
        if (outcome === "completed") {
          setBoundedLru(completedFreshness, target.key, target.freshness, maxTrackedEntries);
          retryBackoff.delete(target.key);
          unsupportedFreshness.delete(target.key);
        } else if (outcome === "unsupported") {
          // Only cache unsupported when the environment did not reconnect mid-flight.
          if ((envGeneration.get(target.ref.environmentId) ?? 0) === attemptGeneration) {
            setBoundedLru(
              unsupportedFreshness,
              target.key,
              { environmentId: target.ref.environmentId, freshness: target.freshness },
              maxTrackedEntries,
            );
          }
          retryBackoff.delete(target.key);
        } else {
          // If the environment reconnected while this request was failing, retry immediately.
          if ((envGeneration.get(target.ref.environmentId) ?? 0) !== attemptGeneration) {
            continue;
          }
          const previous = retryBackoff.get(target.key);
          const attempts =
            previous !== undefined && previous.freshness === target.freshness
              ? previous.attempts + 1
              : 1;
          const delayMs = Math.min(
            maxRetryDelayMs,
            initialRetryDelayMs * 2 ** Math.min(attempts - 1, 10),
          );
          setBoundedLru(
            retryBackoff,
            target.key,
            {
              environmentId: target.ref.environmentId,
              freshness: target.freshness,
              attempts,
              nextRetryAt: now() + delayMs,
            },
            maxTrackedEntries,
          );
        }
      }
    } finally {
      running = false;
    }
    if (!disposed) {
      const recheck = pickNextTarget();
      if (recheck.target !== undefined) {
        void drain();
      } else if (recheck.earliestRetryAt !== null) {
        scheduleRetryTimer(recheck.earliestRetryAt, recheck.currentNow);
      }
    }
  };

  const pump = () => {
    if (disposed || running) return;
    const picked = pickNextTarget();
    if (picked.target !== undefined) {
      void drain();
    } else if (picked.earliestRetryAt !== null) {
      scheduleRetryTimer(picked.earliestRetryAt, picked.currentNow);
    } else {
      clearRetryTimer();
    }
  };

  return {
    update: (targets) => {
      if (disposed) return;
      desiredTargets = targets;
      pump();
    },
    invalidateEnvironment: (environmentId) => {
      if (disposed) return;
      envGeneration.set(environmentId, (envGeneration.get(environmentId) ?? 0) + 1);
      for (const [key, entry] of retryBackoff) {
        if (entry.environmentId === environmentId) {
          retryBackoff.delete(key);
        }
      }
      for (const [key, entry] of unsupportedFreshness) {
        if (entry.environmentId === environmentId) {
          unsupportedFreshness.delete(key);
        }
      }
      clearRetryTimer();
      pump();
    },
    dispose: () => {
      disposed = true;
      desiredTargets = [];
      clearRetryTimer();
      completedFreshness.clear();
      unsupportedFreshness.clear();
      retryBackoff.clear();
      envGeneration.clear();
    },
  };
}
