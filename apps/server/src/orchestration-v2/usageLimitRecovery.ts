import { CommandId, MessageId, type OrchestrationV2Command } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import type * as ProjectionStore from "./ProjectionStore.ts";

export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;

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
    !thread.latestRunId ||
    (!thread.usageLimitResetAt && !thread.proxyRecoveryId) ||
    thread.archivedAt !== null ||
    thread.settledOverride === "settled" ||
    thread.pendingRuntimeRequest !== null
  )
    return null;
  const resetAt = thread.usageLimitResetAt ?? null;
  const reportedResetMs = resetAt === null ? Number.POSITIVE_INFINITY : Date.parse(resetAt);
  const completedMs = DateTime.toEpochMillis(
    thread.latestRunCompletedAt ?? thread.latestRunRequestedAt ?? thread.updatedAt,
  );
  const resetMs =
    thread.proxyRecoveryId && reportedResetMs <= completedMs
      ? Number.POSITIVE_INFINITY
      : reportedResetMs;
  // An already-expired window reported with a fresh failure cannot start a retry loop.
  if (!thread.proxyRecoveryId && (!Number.isFinite(resetMs) || resetMs <= completedMs)) return null;
  const identity = `${thread.id}:${thread.latestRunId}:${thread.proxyRecoveryId ?? resetMs}`;
  const recovery = thread.limitRecovery;
  if (
    recovery?.runId !== thread.latestRunId ||
    recovery.resetAt !== resetAt ||
    (recovery.proxyRecoveryId ?? null) !== (thread.proxyRecoveryId ?? null)
  ) {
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
  if (
    !recovery.autoResume ||
    (!proxyAvailable && resetMs > nowMs) ||
    (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs)
  )
    return null;
  const deliveryIdentity = `${identity}:${recovery.requestId ?? "legacy"}`;
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`limit-resume:${deliveryIdentity}`),
    messageId: MessageId.make(`limit-resume:${deliveryIdentity}`),
    threadId: thread.id,
    usageLimitContinuationOfRunId: thread.latestRunId,
    ...(proxyAvailable && thread.proxyRecoveryId
      ? { proxyRecoveryAvailableId: thread.proxyRecoveryId }
      : {}),
    ...(recovery.requestId === undefined
      ? {}
      : { usageLimitRecoveryRequestId: recovery.requestId }),
    text: "Continue where you left off.",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}
