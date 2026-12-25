import {
  isForkLoopThreadId,
  isForkSendThreadId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ContextHandoff,
  type OrchestrationV2TurnItem,
  type OrchestratorMcpChildForkKind,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import type * as DateTime from "effect/DateTime";

import { isSideChatContextHandoff } from "./ContextHandoffService.ts";

export interface CompactedForkPrefixPointerStub {
  readonly compactedPrefixPointer: true;
  readonly sourceThreadId: ThreadId | null;
  readonly sourceRunId: RunId | null;
}

/** True for any thread created by forking a parent thread (excludes delegated subagents). */
export function isForkedThread(
  thread: Pick<OrchestrationV2AppThread, "forkedFrom" | "lineage">,
): boolean {
  return thread.lineage.relationshipToParent === "fork" || thread.forkedFrom?.type === "run";
}

export function forkParentThreadId(
  thread: Pick<OrchestrationV2AppThread, "forkedFrom" | "lineage">,
): ThreadId | null {
  if (thread.forkedFrom?.type === "run") return thread.forkedFrom.threadId;
  return thread.lineage.relationshipToParent === "fork" ? thread.lineage.parentThreadId : null;
}

export function forkSourceRunId(
  thread: Pick<OrchestrationV2AppThread, "forkedFrom">,
): RunId | null {
  return thread.forkedFrom?.type === "run" ? thread.forkedFrom.runId : null;
}

export function classifyChildForkKind(input: {
  readonly threadId: ThreadId;
  readonly title: string;
  readonly sideChat: boolean;
  readonly hasScheduledTaskMessage: boolean;
}): OrchestratorMcpChildForkKind {
  const idLower = input.threadId.toLowerCase();
  const titleLower = input.title.toLowerCase();
  if (
    idLower.startsWith("postbox-triage:") ||
    idLower.includes("postbox-triage") ||
    titleLower.includes("[postbox triage]")
  ) {
    return "postbox_triage";
  }
  if (idLower.startsWith("t3-verifier:") || titleLower.includes("[verifier]")) {
    return "verifier";
  }
  if (
    input.hasScheduledTaskMessage ||
    idLower.startsWith("scheduled-reminder:") ||
    idLower.startsWith("reminder:") ||
    titleLower.includes("[reminder]") ||
    titleLower.includes("[scheduled reminder]")
  ) {
    return "scheduled_reminder";
  }
  if (input.sideChat) {
    return "side_chat";
  }
  return "fork";
}

/**
 * Ephemeral forks whose copied prefix handoff text can be stripped to a compact source pointer
 * once settled or archived without losing any fork-local conversation or tool records.
 */
export function isEphemeralForkThread(
  thread: Pick<OrchestrationV2AppThread, "id" | "title" | "forkedFrom" | "lineage">,
  hasScheduledTaskMessage = false,
): boolean {
  if (!isForkedThread(thread)) return false;
  if (thread.lineage.sideChat === true) return true;
  const kind = classifyChildForkKind({
    threadId: thread.id,
    title: thread.title,
    sideChat: false,
    hasScheduledTaskMessage,
  });
  if (kind !== "fork") return true;
  const idLower = thread.id.toLowerCase();
  return (
    isForkLoopThreadId(thread.id) ||
    isForkSendThreadId(thread.id) ||
    idLower.startsWith("postbox-escalation:")
  );
}

export function isSettledOrArchivedThread(
  thread: Pick<OrchestrationV2AppThread, "archivedAt" | "settledOverride" | "settledAt">,
): boolean {
  return (
    thread.archivedAt !== null || thread.settledOverride === "settled" || thread.settledAt !== null
  );
}

/** True for context handoffs that carry copied parent prefix text/history eligible for compaction. */
export function isRedundantForkPrefixHandoff(handoff: OrchestrationV2ContextHandoff): boolean {
  if (handoff.compactedPrefixPointer === true) return false;
  return handoff.strategy === "full_thread_summary" || isSideChatContextHandoff(handoff);
}

export function makeCompactedPrefixPointerStub(
  sourceThreadId: ThreadId | null,
  sourceRunId: RunId | null,
): CompactedForkPrefixPointerStub {
  return {
    compactedPrefixPointer: true,
    sourceThreadId,
    sourceRunId,
  };
}

export function compactForkPrefixHandoff(
  handoff: OrchestrationV2ContextHandoff,
  input: {
    readonly sourceThreadId: ThreadId | null;
    readonly sourceRunId: RunId | null;
    readonly updatedAt: DateTime.Utc;
  },
): OrchestrationV2ContextHandoff {
  const stub = makeCompactedPrefixPointerStub(input.sourceThreadId, input.sourceRunId);
  const { history: _history, delivery: _delivery, ...rest } = handoff;
  return {
    ...rest,
    summaryText: JSON.stringify(stub),
    compactedPrefixPointer: true,
    sourceThreadId: input.sourceThreadId,
    sourceRunId: input.sourceRunId,
    updatedAt: input.updatedAt,
  };
}

export function compactForkPrefixHandoffTurnItem(
  item: Extract<OrchestrationV2TurnItem, { readonly type: "handoff" }>,
  input: {
    readonly sourceThreadId: ThreadId | null;
    readonly sourceRunId: RunId | null;
    readonly updatedAt: DateTime.Utc;
  },
): Extract<OrchestrationV2TurnItem, { readonly type: "handoff" }> {
  const stub = makeCompactedPrefixPointerStub(input.sourceThreadId, input.sourceRunId);
  return {
    ...item,
    summary: JSON.stringify(stub),
    updatedAt: input.updatedAt,
  };
}
