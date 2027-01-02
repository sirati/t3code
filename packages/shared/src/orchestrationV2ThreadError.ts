import type {
  OrchestrationV2LimitRecovery,
  OrchestrationV2ProviderFailure,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
  OrchestrationV2UsageLimitInfo,
  OrchestrationV2UsageLimitSource,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import { antigravityBudgetBucketForModel } from "./usageLimits.ts";

type ErrorTurnItem = Extract<OrchestrationV2TurnItem, { type: "error" }>;
/** Only error items are read, so callers may pass items stripped of other fields. */
type FailureScanTurnItem =
  | ErrorTurnItem
  | { readonly type: Exclude<OrchestrationV2TurnItem["type"], "error"> };

export function latestRootProviderFailure(
  run: OrchestrationV2Run | null,
  turnItems: ReadonlyArray<FailureScanTurnItem>,
): OrchestrationV2ProviderFailure | null {
  return latestRootProviderFailureItem(run, turnItems)?.failure ?? null;
}

export function latestRootProviderFailureItem(
  run: OrchestrationV2Run | null,
  turnItems: ReadonlyArray<FailureScanTurnItem>,
): ErrorTurnItem | null {
  if (run?.status !== "failed") return null;
  let latest: ErrorTurnItem | null = null;
  for (const item of turnItems) {
    if (
      item.type !== "error" ||
      item.status !== "failed" ||
      item.runId !== run.id ||
      item.nodeId !== run.rootNodeId
    )
      continue;
    if (
      latest === null ||
      DateTime.toEpochMillis(item.updatedAt) > DateTime.toEpochMillis(latest.updatedAt) ||
      (DateTime.toEpochMillis(item.updatedAt) === DateTime.toEpochMillis(latest.updatedAt) &&
        (item.ordinal > latest.ordinal || (item.ordinal === latest.ordinal && item.id > latest.id)))
    ) {
      latest = item;
    }
  }
  return latest;
}

export function threadErrorSummary(
  failure: OrchestrationV2ProviderFailure | null,
  sessionError: string | null,
) {
  const currentFailure =
    sessionError !== null && sessionError !== failure?.message ? null : failure;
  return {
    usageLimitResetAt:
      currentFailure?.class === "usage_limit" ? (currentFailure.resetAt ?? null) : null,
    proxyRecoveryId: currentFailure?.proxyRecoveryId ?? null,
    lastError: sessionError ?? failure?.message ?? null,
    lastErrorClass: currentFailure?.class ?? null,
    lastErrorCode: currentFailure?.code ?? null,
  };
}

export function latestExecutedRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
): OrchestrationV2Run | null {
  let latest: OrchestrationV2Run | null = null;
  for (const run of runs) {
    if (run.status === "queued") continue;
    if (run.status === "cancelled" && run.startedAt === null) continue;
    if (latest === null || runRanAfter(run, latest)) latest = run;
  }
  return latest;
}

/**
 * Work started now would run in the project checkout, not the worktree the thread asked for. A
 * failed or interrupted setup leaves the request standing until a worktree exists or later work
 * has run past it.
 */
export function orchestrationV2WorktreePending(
  worktreePath: string | null,
  runs: ReadonlyArray<OrchestrationV2Run>,
): boolean {
  const latest = latestExecutedRun(runs);
  return (
    worktreePath === null &&
    (latest?.status === "preparing" ||
      latest?.status === "failed" ||
      latest?.status === "interrupted") &&
    latest.startedAt === null &&
    latest.workspacePreparation?.type === "worktree"
  );
}

/** Held queues can execute out of ordinal order; unfinished runs count as latest. */
export function runRanAfter(
  run: Pick<OrchestrationV2Run, "ordinal" | "completedAt">,
  other: Pick<OrchestrationV2Run, "ordinal" | "completedAt">,
): boolean {
  const end = (candidate: typeof run) =>
    !candidate.completedAt
      ? Number.POSITIVE_INFINITY
      : DateTime.toEpochMillis(candidate.completedAt);
  return end(run) === end(other) ? run.ordinal > other.ordinal : end(run) > end(other);
}

export function usageLimitBlockedRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
  turnItems: ReadonlyArray<FailureScanTurnItem>,
  sessionError: string | null,
): OrchestrationV2Run | null {
  const executed = latestExecutedRun(runs);
  if (executed?.status !== "failed") return null;
  const summary = threadErrorSummary(latestRootProviderFailure(executed, turnItems), sessionError);
  return summary.lastErrorClass === "usage_limit" ? executed : null;
}

export const REFUSED_CONTINUATION_BACKOFF_MINUTES = [2, 5, 15] as const;

/** A usage-limit failure's reset when it is after the run ended; null when not limited. */
function laterUsageLimitReset(
  run: OrchestrationV2Run,
  turnItems: ReadonlyArray<FailureScanTurnItem>,
): { readonly resetAt: string | null } | null {
  const failure = latestRootProviderFailure(run, turnItems);
  if (failure?.class !== "usage_limit") return null;
  const endedMs = DateTime.toEpochMillis(run.completedAt ?? run.requestedAt);
  return {
    resetAt: failure.resetAt && Date.parse(failure.resetAt) > endedMs ? failure.resetAt : null,
  };
}

/**
 * When usage-limit recovery may resume `run`: the provider's reset when it is after the run
 * ended. A continuation sent ahead of its source's reset and refused with none of its own keeps
 * waiting for that reset. Any other continuation refused with no later reset retries after a
 * backoff, giving up after the last step; any other limited run without one has nothing to wait for.
 */
export function usageLimitRecoveryResetAt(
  run: OrchestrationV2Run | null,
  runs: ReadonlyArray<OrchestrationV2Run>,
  turnItems: ReadonlyArray<FailureScanTurnItem>,
): string | null {
  const limit = run === null ? null : laterUsageLimitReset(run, turnItems);
  if (run === null || limit === null) return null;
  if (limit.resetAt !== null) return limit.resetAt;
  let refusals = 0;
  const chain = usageLimitContinuationChain(run, runs);
  for (const [index, current] of chain.entries()) {
    if (current.usageLimitContinuationOfRunId === undefined) break;
    const refused = laterUsageLimitReset(current, turnItems);
    if (refused === null || refused.resetAt !== null) break;
    const source = chain[index + 1];
    const sourceResetAt = source ? laterUsageLimitReset(source, turnItems)?.resetAt : null;
    if (
      sourceResetAt != null &&
      Date.parse(sourceResetAt) > DateTime.toEpochMillis(current.completedAt ?? current.requestedAt)
    ) {
      if (refusals === 0) return sourceResetAt;
      break;
    }
    refusals += 1;
  }
  return refusedContinuationRetryAt(run.completedAt ?? run.requestedAt, refusals);
}

/** When recovery retries a continuation refused `refusals` times in a row; null once it gives up. */
export function refusedContinuationRetryAt(endedAt: DateTime.Utc, refusals: number): string | null {
  const minutes = REFUSED_CONTINUATION_BACKOFF_MINUTES[refusals - 1];
  return minutes === undefined ? null : DateTime.formatIso(DateTime.add(endedAt, { minutes }));
}

/** Whether `resetAt` is a backoff after the provider refused `run`, not a reset it reported. */
export function isRefusedContinuationRetry(run: OrchestrationV2Run, resetAt: string): boolean {
  return (
    run.usageLimitContinuationOfRunId !== undefined &&
    REFUSED_CONTINUATION_BACKOFF_MINUTES.some(
      (_, index) =>
        refusedContinuationRetryAt(run.completedAt ?? run.requestedAt, index + 1) === resetAt,
    )
  );
}

/**
 * `run` and the runs its continuation chain retries, as far as the backoff can count plus the
 * source of the last one, so a long or cyclic chain stays bounded.
 */
export function usageLimitContinuationChain(
  run: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
): ReadonlyArray<OrchestrationV2Run> {
  const chain = [run];
  let current: OrchestrationV2Run | undefined = run;
  while (
    chain.length <= REFUSED_CONTINUATION_BACKOFF_MINUTES.length + 1 &&
    current.usageLimitContinuationOfRunId !== undefined
  ) {
    const sourceRunId: string = current.usageLimitContinuationOfRunId;
    current = runs.find((candidate) => candidate.id === sourceRunId);
    if (current === undefined) break;
    chain.push(current);
  }
  return chain;
}

/**
 * The reset a usage-limit notice offers for `runId`, which stopped at `stoppedAtMs`: the
 * provider's reset when it is later. Otherwise a recovery still armed for the run (auto-resume
 * on, or its snooze still ahead) carries the server's retry time; else the provider's reset.
 */
export function usageLimitNoticeResetAt(input: {
  readonly runId: string | null | undefined;
  readonly resetAt: string | null | undefined;
  readonly stoppedAtMs: number;
  readonly recovery: OrchestrationV2LimitRecovery | null | undefined;
  readonly snoozedUntilMs: number | null;
  readonly nowMs: number;
}): string | null {
  const { runId, resetAt, stoppedAtMs, recovery, snoozedUntilMs, nowMs } = input;
  if (runId != null && recovery?.runId === runId && recovery.resetAt !== null) {
    const retryMs = Date.parse(recovery.resetAt);
    if (recovery.source === "provider_error" && recovery.autoResume && Number.isFinite(retryMs)) {
      return recovery.resetAt;
    }
    const armed =
      recovery.autoResume ||
      (recovery.snooze === true && snoozedUntilMs === retryMs && retryMs > nowMs);
    if (armed && recovery.source === "cliproxy" && retryMs > stoppedAtMs) {
      return recovery.resetAt;
    }
  }
  if (resetAt != null && Date.parse(resetAt) > stoppedAtMs) return resetAt;
  if (runId == null || recovery?.runId !== runId || recovery.resetAt === null) {
    return resetAt ?? null;
  }
  const retryMs = Date.parse(recovery.resetAt);
  const armed =
    recovery.autoResume ||
    (recovery.snooze === true && snoozedUntilMs === retryMs && retryMs > nowMs);
  return armed && retryMs > stoppedAtMs ? recovery.resetAt : (resetAt ?? null);
}

export function buildUsageLimitInfo(input: {
  readonly runId?: string | null | undefined;
  readonly resetAt: string | null | undefined;
  readonly stoppedAtMs?: number | undefined;
  readonly recovery: OrchestrationV2LimitRecovery | null | undefined;
  readonly snoozedUntilMs?: number | null | undefined;
  readonly nowMs?: number | undefined;
  readonly autoResumeEnabled?: boolean | undefined;
  readonly reason: string | null | undefined;
  readonly providerInstanceId: ProviderInstanceId;
  readonly model: string | null | undefined;
  readonly driver?: ProviderDriverKind | null | undefined;
  readonly proxyRecoveryId?: string | null | undefined;
}): OrchestrationV2UsageLimitInfo {
  const matchedRecovery =
    input.recovery != null && (input.runId == null || input.recovery.runId === input.runId)
      ? input.recovery
      : null;
  const effectiveResetAt =
    matchedRecovery?.source === "cliproxy" &&
    matchedRecovery.resetAt !== null &&
    matchedRecovery.autoResume
      ? matchedRecovery.resetAt
      : input.stoppedAtMs !== undefined && input.nowMs !== undefined
        ? usageLimitNoticeResetAt({
            runId: input.runId,
            resetAt: input.resetAt,
            stoppedAtMs: input.stoppedAtMs,
            recovery: matchedRecovery,
            snoozedUntilMs: input.snoozedUntilMs ?? null,
            nowMs: input.nowMs,
          })
        : (matchedRecovery?.resetAt ?? input.resetAt ?? null);
  const autoResumeArmed =
    matchedRecovery !== null
      ? matchedRecovery.autoResume
      : input.autoResumeEnabled === true &&
        (effectiveResetAt !== null || input.proxyRecoveryId != null);
  const source: OrchestrationV2UsageLimitSource =
    matchedRecovery?.source ??
    (matchedRecovery?.proxyRecoveryId !== undefined || input.proxyRecoveryId != null
      ? "cliproxy"
      : effectiveResetAt !== null && effectiveResetAt !== input.resetAt
        ? "backoff"
        : "provider");
  const budgetBucket =
    matchedRecovery?.budgetBucket ??
    (input.driver === "antigravity"
      ? (antigravityBudgetBucketForModel(input.model) ?? null)
      : undefined);
  return {
    resumeAt: autoResumeArmed ? effectiveResetAt : null,
    resetsAt: effectiveResetAt,
    source,
    reason: input.reason?.trim() || "Usage limit reached.",
    providerInstanceId: input.providerInstanceId,
    model: input.model ?? null,
    ...(budgetBucket !== undefined ? { budgetBucket } : {}),
  };
}

export function sameUsageLimitInfo(
  left: OrchestrationV2UsageLimitInfo | null | undefined,
  right: OrchestrationV2UsageLimitInfo | null | undefined,
): boolean {
  if (left == null && right == null) return true;
  if (left == null || right == null) return false;
  return (
    left.resumeAt === right.resumeAt &&
    left.resetsAt === right.resetsAt &&
    left.source === right.source &&
    left.reason === right.reason &&
    left.providerInstanceId === right.providerInstanceId &&
    left.model === right.model &&
    (left.budgetBucket ?? null) === (right.budgetBucket ?? null)
  );
}

/** Retains a limited run's outcome when higher-ordinal runs never started. */
export function usageLimitRunPresentedAsLatest(
  runs: ReadonlyArray<OrchestrationV2Run>,
  turnItems: ReadonlyArray<FailureScanTurnItem>,
  sessionError: string | null,
): OrchestrationV2Run | null {
  const blocked = usageLimitBlockedRun(runs, turnItems, sessionError);
  return blocked !== null && runs.some((run) => run.ordinal > blocked.ordinal) ? blocked : null;
}

export function latestUnheldRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
): OrchestrationV2Run | null {
  // Newest first, since each skipped run is checked against every other run.
  return (
    [...runs]
      .sort((left, right) => right.ordinal - left.ordinal)
      .find(
        (run) =>
          !(run.status === "queued" && run.queueHeld === true) && !outlivedBeforeStart(run, runs),
      ) ?? null
  );
}

// Steering a queued message cancels its run before it starts and hands the message to the
// earlier run, which outlives the cancellation; that earlier run then presents as latest.
function outlivedBeforeStart(
  run: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
): boolean {
  if (run.status !== "cancelled" || run.startedAt !== null || !run.completedAt) return false;
  const cancelledAt = DateTime.toEpochMillis(run.completedAt);
  return runs.some(
    (earlier) =>
      earlier.ordinal < run.ordinal &&
      earlier.status !== "queued" &&
      (!earlier.completedAt || DateTime.toEpochMillis(earlier.completedAt) >= cancelledAt),
  );
}
