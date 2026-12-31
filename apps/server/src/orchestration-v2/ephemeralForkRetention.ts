import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ContextHandoff,
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadShell,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  isImplicitJobForkThreadId,
  type OrchestratorMcpChildForkKind,
  type OrchestratorMcpFailure,
  type OrchestratorMcpThreadChildFork,
  type OrchestratorMcpThreadForkPrefix,
  type OrchestratorMcpThreadListItem,
  type OrchestratorMcpThreadReadInput,
} from "@t3tools/contracts/orchestratorMcp";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { type McpInvocationScope, threadLinkFor } from "../mcp/McpInvocationContext.ts";
import { isSideChatContextHandoff } from "./ContextHandoffService.ts";
import type { ProjectionStoreV2 } from "./ProjectionStore.ts";
import type * as ThreadManagementService from "./ThreadManagementService.ts";

const DEFAULT_CHILD_FORKS_LIMIT = 25;

interface CompactedForkPrefixPointerStub {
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
    idLower.startsWith("t3-reminder-fork:") ||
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
  if (isImplicitJobForkThreadId(thread.id)) return true;
  const kind = classifyChildForkKind({
    threadId: thread.id,
    title: thread.title,
    sideChat: false,
    hasScheduledTaskMessage,
  });
  return kind !== "fork";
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

function makeCompactedPrefixPointerStub(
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

function buildForkPrefixInstruction(input: {
  readonly localItemCount: number;
  readonly omittedPrefixItemCount: number;
  readonly parentThreadId: ThreadId;
  readonly parentDeleted: boolean;
  readonly forkedFromPosition: number | null;
}): string {
  const localLabel = input.localItemCount === 1 ? "local item" : "local items";
  const prefixLabel =
    input.omittedPrefixItemCount === 1 ? "shared prefix item" : "shared prefix items";
  const summary = `Showing only items unique to this fork (${input.localItemCount} ${localLabel}; ${input.omittedPrefixItemCount} ${prefixLabel} omitted).`;
  if (input.parentDeleted) {
    return `${summary} Parent thread ${input.parentThreadId} was deleted; pass includeInheritedPrefix=true to read the retained shared prefix.`;
  }
  if (input.forkedFromPosition !== null) {
    return `${summary} To read the shared prefix, call t3_thread_read on ${input.parentThreadId} with beforePosition=${input.forkedFromPosition + 1} to read upwards from the fork boundary message.`;
  }
  if (input.omittedPrefixItemCount > 0) {
    return `${summary} To read the shared prefix, call t3_thread_read on ${input.parentThreadId} or pass includeInheritedPrefix=true.`;
  }
  return `${summary} To inspect the parent thread, call t3_thread_read on ${input.parentThreadId}.`;
}

export const resolveForkReadMetadata = Effect.fn("ephemeralForkRetention.resolveForkReadMetadata")(
  function* (params: {
    readonly scope: McpInvocationScope;
    readonly shell: OrchestrationV2ThreadShell;
    readonly targetThread: Pick<OrchestrationV2AppThread, "forkedFrom" | "lineage">;
    readonly deltaOnlyFork: boolean;
    readonly firstPage: boolean;
    readonly localItemCount: number;
    readonly input: Pick<
      OrchestratorMcpThreadReadInput,
      "includeForks" | "forksLimit" | "includeArchivedForks"
    >;
    readonly threadManagement: Pick<
      ThreadManagementService.ThreadManagementService["Service"],
      "getForkPrefixInfo" | "getThreadShell" | "listChildForks"
    >;
    readonly threadManagementFailure: (error: unknown) => OrchestratorMcpFailure;
    readonly threadStatus: (
      shell: OrchestrationV2ThreadShell,
    ) => OrchestratorMcpThreadListItem["status"];
  }) {
    let forkPrefix: OrchestratorMcpThreadForkPrefix | undefined;
    if (params.deltaOnlyFork) {
      let prefixInfo =
        params.threadManagement.getForkPrefixInfo !== undefined
          ? yield* params.threadManagement
              .getForkPrefixInfo(params.shell.id)
              .pipe(Effect.mapError(params.threadManagementFailure))
          : null;
      if (params.threadManagement.getForkPrefixInfo === undefined) {
        const parentThreadId = forkParentThreadId(params.targetThread);
        if (parentThreadId !== null) {
          const parentShell = yield* params.threadManagement
            .getThreadShell(parentThreadId)
            .pipe(Effect.orElseSucceed(() => null));
          prefixInfo = {
            parentThreadId,
            parentTitle: parentShell?.title ?? null,
            parentDeleted: parentShell === null || parentShell.deletedAt !== null,
            forkedFromRunId: forkSourceRunId(params.targetThread),
            forkedFromMessageId: null,
            forkedFromPosition: null,
            omittedPrefixItemCount: 0,
          };
        }
      }
      if (prefixInfo !== null) {
        forkPrefix = {
          parentThreadId: prefixInfo.parentThreadId,
          parentLink: threadLinkFor(
            params.scope,
            prefixInfo.parentThreadId,
            prefixInfo.parentTitle ?? undefined,
          ),
          forkedFromRunId: prefixInfo.forkedFromRunId,
          forkedFromMessageId: prefixInfo.forkedFromMessageId,
          forkedFromPosition: prefixInfo.forkedFromPosition,
          omittedPrefixItemCount: prefixInfo.omittedPrefixItemCount,
          instruction: buildForkPrefixInstruction({
            localItemCount: params.localItemCount,
            omittedPrefixItemCount: prefixInfo.omittedPrefixItemCount,
            parentThreadId: prefixInfo.parentThreadId,
            parentDeleted: prefixInfo.parentDeleted,
            forkedFromPosition: prefixInfo.forkedFromPosition,
          }),
        };
      }
    }

    const shouldLoadChildForks =
      params.input.includeForks === true ||
      (params.input.includeForks !== false && params.firstPage);
    const listedForks =
      shouldLoadChildForks && params.threadManagement.listChildForks !== undefined
        ? yield* params.threadManagement
            .listChildForks(params.shell.id, {
              limit: params.input.forksLimit ?? DEFAULT_CHILD_FORKS_LIMIT,
              includeArchived: params.input.includeArchivedForks !== false,
            })
            .pipe(Effect.mapError(params.threadManagementFailure))
        : null;
    const childForksPayload =
      listedForks !== null && (listedForks.totalCount > 0 || params.input.includeForks === true)
        ? {
            childForks: listedForks.forks.map((entry): OrchestratorMcpThreadChildFork => ({
              threadId: entry.shell.id,
              link: threadLinkFor(params.scope, entry.shell.id, entry.shell.title),
              title: entry.shell.title,
              kind: entry.kind,
              forkedFromRunId: entry.forkedFromRunId,
              status: params.threadStatus(entry.shell),
              archived: entry.shell.archivedAt !== null,
              localItemCount: entry.localItemCount,
              createdAt: DateTime.formatIso(entry.shell.createdAt),
              updatedAt: DateTime.formatIso(entry.shell.updatedAt),
            })),
            totalForkCount: listedForks.totalCount,
          }
        : {};

    return { forkPrefix, childForksPayload };
  },
);

// Runs inside dispatchThreadMetadataCommand's span when settling or archiving an ephemeral fork.
export const emitEphemeralForkCompactionEvents = Effect.fnUntraced(function* <E>(input: {
  readonly projectionStore: ProjectionStoreV2["Service"];
  readonly commandType: "thread.archive" | "thread.settle";
  readonly updatedThread: OrchestrationV2AppThread;
  readonly now: DateTime.Utc;
  readonly emitEvent: <Event extends OrchestrationV2DomainEvent>(
    event: Omit<Event, "id">,
  ) => Effect.Effect<Event, E>;
}) {
  const { updatedThread, now } = input;
  if (!isForkedThread(updatedThread)) return;
  const compactionRecords = yield* input.projectionStore
    .getThreadRecords(updatedThread.id, ["runs", "messages", "contextHandoffs", "turnItems"], {
      messageRoles: ["user"],
      turnItemTypes: ["handoff"],
    })
    .pipe(Effect.orElseSucceed(() => null));
  if (compactionRecords === null) return;
  const hasScheduledTask = compactionRecords.messages.some(
    (message) => message.scheduledTaskId !== undefined,
  );
  const hasRemainingActiveRun = compactionRecords.runs.some(
    (run) =>
      run.status === "starting" ||
      run.status === "running" ||
      run.status === "waiting" ||
      (input.commandType !== "thread.archive" &&
        (run.status === "queued" || run.status === "preparing")),
  );
  if (!isEphemeralForkThread(updatedThread, hasScheduledTask) || hasRemainingActiveRun) return;
  const sourceThreadId = forkParentThreadId(updatedThread);
  const sourceRunId = forkSourceRunId(updatedThread);
  for (const handoff of compactionRecords.contextHandoffs) {
    if (!isRedundantForkPrefixHandoff(handoff)) continue;
    const compacted = compactForkPrefixHandoff(handoff, {
      sourceThreadId,
      sourceRunId,
      updatedAt: now,
    });
    yield* input.emitEvent({
      type: "context-handoff.updated",
      threadId: updatedThread.id,
      runId: handoff.targetRunId,
      providerInstanceId: updatedThread.providerInstanceId,
      occurredAt: now,
      cleanup: true,
      payload: compacted,
    });
    for (const item of compactionRecords.turnItems) {
      if (item.type !== "handoff" || item.contextHandoffId !== handoff.id) continue;
      yield* input.emitEvent({
        type: "turn-item.updated",
        threadId: updatedThread.id,
        ...(item.runId === null ? {} : { runId: item.runId }),
        ...(item.nodeId === null ? {} : { nodeId: item.nodeId }),
        providerInstanceId: updatedThread.providerInstanceId,
        occurredAt: now,
        cleanup: true,
        payload: compactForkPrefixHandoffTurnItem(item, {
          sourceThreadId,
          sourceRunId,
          updatedAt: now,
        }),
      });
    }
  }
});
