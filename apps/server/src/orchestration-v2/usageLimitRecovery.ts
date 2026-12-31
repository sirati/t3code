import { CommandId, MessageId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import type * as ProjectionStore from "./ProjectionStore.ts";

export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;

export function recoveryMatchesLatestRun(
  thread: Pick<
    ProjectionStore.ProjectionLimitRecoveryCandidate,
    "latestRunId" | "usageLimitResetAt" | "proxyRecoveryId" | "limitRecovery"
  >,
): boolean {
  const recovery = thread.limitRecovery;
  if (!thread.latestRunId || recovery?.runId !== thread.latestRunId) return false;
  if (recovery.source === "provider_error") return true;
  if ((recovery.proxyRecoveryId ?? null) !== (thread.proxyRecoveryId ?? null)) return false;
  if (recovery.source === "cliproxy") return true;
  return recovery.resetAt === (thread.usageLimitResetAt ?? null);
}

export function limitRecoveryCommand(
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
  proxyAvailable = false,
): OrchestrationV2Command | null {
  if (
    thread.status !== "failed" ||
    thread.lastErrorClass !== "usage_limit" ||
    thread.limitRecovery?.source === "provider_error" ||
    !thread.latestRunId ||
    thread.archivedAt !== null ||
    thread.settledOverride === "settled" ||
    thread.pendingRuntimeRequest !== null
  )
    return null;
  const recovery = thread.limitRecovery;
  const matchedRecovery = recoveryMatchesLatestRun(thread) ? recovery : null;
  const resetAt =
    matchedRecovery?.source === "cliproxy"
      ? matchedRecovery.resetAt
      : (thread.usageLimitResetAt ?? null);
  const proxyManaged = Boolean(thread.proxyRecoveryId || matchedRecovery?.source === "cliproxy");
  if (!resetAt && !proxyManaged) return null;
  const reportedResetMs = resetAt === null ? Number.POSITIVE_INFINITY : Date.parse(resetAt);
  const completedMs = DateTime.toEpochMillis(
    thread.latestRunCompletedAt ?? thread.latestRunRequestedAt ?? thread.updatedAt,
  );
  const resetMs =
    proxyManaged && reportedResetMs <= completedMs ? Number.POSITIVE_INFINITY : reportedResetMs;
  // An already-expired window reported with a fresh failure cannot start a retry loop.
  if (!proxyManaged && (!Number.isFinite(resetMs) || resetMs <= completedMs)) return null;
  const identity = `${thread.id}:${thread.latestRunId}:${thread.proxyRecoveryId ?? resetMs}`;
  if (!matchedRecovery) {
    if (!thread.proxyRecoveryId && nowMs - resetMs > MAX_OVERDUE_ARM_MS) return null;
    // A per-thread resume of the run a refused continuation retries still applies.
    const resumes =
      autoResume ||
      (recovery?.autoResume === true && recovery.runId === thread.refusedContinuationOfRunId);
    if (!resumes && (!snooze || resetMs <= nowMs)) return null;
    return {
      type: "thread.metadata.update",
      commandId: CommandId.make(`limit-arm:${identity}`),
      threadId: thread.id,
      limitRecovery: {
        runId: thread.latestRunId,
        resetAt,
        autoResume: resumes,
        snooze: snooze && Number.isFinite(resetMs) && resetMs > nowMs,
        ...(thread.proxyRecoveryId ? { proxyRecoveryId: thread.proxyRecoveryId } : {}),
      },
    };
  }
  const snoozedUntilMs =
    thread.snoozedUntil != null ? DateTime.toEpochMillis(thread.snoozedUntil) : null;
  const recoveryOwnsSnooze =
    matchedRecovery.snooze === true &&
    snoozedUntilMs !== null &&
    matchedRecovery.resetAt !== null &&
    snoozedUntilMs === Date.parse(matchedRecovery.resetAt);
  const blockedBySnooze =
    snoozedUntilMs !== null && snoozedUntilMs > nowMs && !(proxyAvailable && recoveryOwnsSnooze);
  if (!matchedRecovery.autoResume || (!proxyAvailable && resetMs > nowMs) || blockedBySnooze)
    return null;
  const deliveryIdentity = `${thread.id}:${thread.latestRunId}:${thread.proxyRecoveryId ?? (matchedRecovery.source === "cliproxy" ? "cliproxy" : resetMs)}:${matchedRecovery.requestId ?? "legacy"}`;
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`limit-resume:${deliveryIdentity}`),
    messageId: MessageId.make(`limit-resume:${deliveryIdentity}`),
    threadId: thread.id,
    usageLimitContinuationOfRunId: thread.latestRunId,
    ...(proxyAvailable && thread.proxyRecoveryId
      ? { proxyRecoveryAvailableId: thread.proxyRecoveryId }
      : {}),
    ...(proxyAvailable ? { proxyRouteAvailable: true } : {}),
    ...(matchedRecovery.requestId === undefined
      ? {}
      : { usageLimitRecoveryRequestId: matchedRecovery.requestId }),
    text: "Continue where you left off.",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}
