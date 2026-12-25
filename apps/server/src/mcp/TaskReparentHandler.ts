import {
  isListedThreadLineage,
  OrchestratorMcpFailure,
  type CommandId,
  type NodeId,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadShell,
  type OrchestratorMcpDelegateTaskResult,
  type OrchestratorMcpTaskReparentInput,
  type OrchestratorMcpTaskReparentResult,
  type ThreadId,
} from "@t3tools/contracts";
import { delegatedTaskProgress } from "@t3tools/provider-core/server/subagentProjection";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import type * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { userFacingDispatchErrorMessage } from "../orchestration-v2/UserFacingErrors.ts";
import type * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import { resolveInteractionMode, resolveRuntimeMode } from "./delegatedTaskModes.ts";
import { assertSameLink } from "./linkOrigin.ts";
import {
  type McpInvocationScope,
  type McpThreadInvocationScope,
  requireThreadScope,
  threadLinkFor,
} from "./McpInvocationContext.ts";
import { assertTargetWithinLimits, isLiveCallerShell, threadNotFound } from "./threadAccess.ts";

export interface TaskReparentDeps {
  readonly threadManagement: ThreadManagementService.ThreadManagementService["Service"];
  readonly workspaceProfiles?:
    | WorkspaceProfileService.WorkspaceProfileService["Service"]
    | undefined;
  readonly requireCapability: (
    scope: McpInvocationScope,
  ) => Effect.Effect<void, OrchestratorMcpFailure>;
  readonly requestKey: (clientRequestId: string | undefined) => Effect.Effect<string>;
  readonly stableCommandId: (input: {
    readonly scope: McpInvocationScope;
    readonly requestKey: string;
    readonly operation: string;
  }) => CommandId;
  readonly loadTasks: (
    threadId: ThreadId,
    taskIds: ReadonlyArray<NodeId>,
  ) => Effect.Effect<ReadonlyArray<OrchestrationV2Subagent>, OrchestratorMcpFailure>;
  readonly taskNotFound: (
    scope: McpThreadInvocationScope,
    taskId: NodeId,
  ) => Effect.Effect<never, OrchestratorMcpFailure>;
  readonly readTask: (
    scope: McpThreadInvocationScope,
    taskId: NodeId,
    markDelivered: boolean,
    acknowledgeResult: boolean,
  ) => Effect.Effect<OrchestratorMcpDelegateTaskResult, OrchestratorMcpFailure>;
  readonly taskStatusForRun: (
    run: Pick<OrchestrationV2Run, "status" | "restartCancelledBackgroundWork"> | undefined,
  ) => OrchestratorMcpDelegateTaskResult["status"];
  readonly threadManagementFailure: (error: unknown) => OrchestratorMcpFailure;
}

const failure = (code: OrchestratorMcpFailure["code"], message: string) =>
  new OrchestratorMcpFailure({ code, message });

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export const reparentTask = Effect.fn("TaskReparentHandler.reparentTask")(function* (
  deps: TaskReparentDeps,
  callerScope: McpInvocationScope,
  input: OrchestratorMcpTaskReparentInput,
): Effect.fn.Return<OrchestratorMcpTaskReparentResult, OrchestratorMcpFailure> {
  const scope = yield* requireThreadScope(callerScope, "task_reparent");
  yield* deps.requireCapability(scope);
  if (input.taskId === undefined && input.childThreadId === undefined) {
    return yield* failure(
      "invalid_request",
      "Pass either `taskId` or `childThreadId` to identify the subagent to reparent.",
    );
  }

  const callerShell = yield* deps.threadManagement
    .getThreadShell(scope.thread.threadId)
    .pipe(Effect.mapError(deps.threadManagementFailure));
  if (callerShell === null || callerShell.deletedAt !== null) {
    return yield* failure("thread_not_found", "The calling thread was not found.");
  }
  if (!isLiveCallerShell(callerShell, scope.thread.providerInstanceId)) {
    return yield* failure(
      "parent_not_active",
      "The calling provider no longer owns an active thread run.",
    );
  }
  const callerLimits = {
    runtimeMode: callerShell.runtimeMode,
    interactionMode: callerShell.interactionMode,
  };
  const callerLinkContext = { scope, caller: callerShell };

  // Untraced: called inside reparentTask which already owns the span.
  const getShellOrNull = Effect.fnUntraced(function* (threadId: ThreadId) {
    return yield* deps.threadManagement
      .getThreadShell(threadId)
      .pipe(Effect.mapError(deps.threadManagementFailure));
  });

  // Untraced: lineage walk inside reparentTask.
  const isStrictAncestor = Effect.fnUntraced(function* (
    ancestorId: ThreadId,
    descendantId: ThreadId,
  ) {
    const seen = new Set<ThreadId>();
    let current: ThreadId | null = descendantId;
    while (current !== null && !seen.has(current)) {
      seen.add(current);
      const shell: OrchestrationV2ThreadShell | null = yield* getShellOrNull(current);
      if (shell === null || shell.deletedAt !== null) return false;
      const parent: ThreadId | null = shell.lineage.parentThreadId;
      if (parent === ancestorId) return true;
      current = parent;
    }
    return false;
  });

  // Untraced: lineage walk inside reparentTask.
  const resolveTopLevelWorkspaceOwnerThreadId = Effect.fnUntraced(function* (
    startThreadId: ThreadId,
  ) {
    const seen = new Set<ThreadId>();
    let current: ThreadId = startThreadId;
    while (!seen.has(current)) {
      seen.add(current);
      const shell: OrchestrationV2ThreadShell | null = yield* getShellOrNull(current);
      if (shell === null || shell.deletedAt !== null || isListedThreadLineage(shell.lineage)) {
        return current;
      }
      if (shell.lineage.parentThreadId !== null && !seen.has(shell.lineage.parentThreadId)) {
        current = shell.lineage.parentThreadId;
        continue;
      }
      if (shell.lineage.rootThreadId !== current && !seen.has(shell.lineage.rootThreadId)) {
        current = shell.lineage.rootThreadId;
        continue;
      }
      return current;
    }
    return startThreadId;
  });

  // Untraced: response formatting inside reparentTask.
  const formatResult = Effect.fnUntraced(function* (moved: {
    readonly taskId: NodeId | null;
    readonly previousTaskIds: ReadonlyArray<NodeId>;
    readonly childThreadId: ThreadId;
    readonly previousParentThreadId: ThreadId;
    readonly targetParentThreadId: ThreadId | null;
  }) {
    if (moved.targetParentThreadId === null || moved.taskId === null) {
      const childControls = yield* deps.threadManagement
        .getThreadRecords(
          moved.childThreadId,
          [
            "runs",
            "messages",
            "contextTransfers",
            "subagents",
            "providerThreads",
            "providerTurns",
            "runtimeRequests",
            "nodes",
          ],
          { messageRoles: ["user"], omitSettledLeafNodes: true, omitSettledSubagents: true },
        )
        .pipe(Effect.mapError(deps.threadManagementFailure));
      const progress = delegatedTaskProgress(childControls, { unsettled: true });
      const latestChildRun = childControls.runs.toSorted((a, b) => b.ordinal - a.ordinal)[0];
      const runStatus = deps.taskStatusForRun(progress.resultRun ?? latestChildRun);
      const workState = progress.state;
      const status =
        workState === "result_available"
          ? runStatus
          : runStatus === "queued" || runStatus === "starting"
            ? runStatus
            : "running";
      return {
        taskId: null,
        previousTaskIds: [...moved.previousTaskIds],
        childThreadId: moved.childThreadId,
        link: threadLinkFor(scope, childControls.thread.id, childControls.thread.title),
        previousParentThreadId: moved.previousParentThreadId,
        targetParentThreadId: null,
        status,
        workState,
      } satisfies OrchestratorMcpTaskReparentResult;
    }
    const targetReadScope: McpThreadInvocationScope = {
      ...scope,
      thread: { ...scope.thread, threadId: moved.targetParentThreadId },
    };
    const taskState = yield* deps.readTask(targetReadScope, moved.taskId, false, false);
    const targetShell = yield* getShellOrNull(moved.targetParentThreadId);
    return {
      taskId: moved.taskId,
      previousTaskIds: [...moved.previousTaskIds],
      childThreadId: moved.childThreadId,
      ...(taskState.link === undefined ? {} : { link: taskState.link }),
      previousParentThreadId: moved.previousParentThreadId,
      targetParentThreadId: moved.targetParentThreadId,
      ...(targetShell === null
        ? {}
        : {
            targetParentLink: threadLinkFor(scope, targetShell.id, targetShell.title),
          }),
      status: taskState.status,
      workState: taskState.workState,
    } satisfies OrchestratorMcpTaskReparentResult;
  });

  const key = yield* deps.requestKey(input.clientRequestId);
  const commandId = deps.stableCommandId({ scope, requestKey: key, operation: "reparent-task" });

  let resolvedChildThreadId: ThreadId;
  let resolvedPreviousParentThreadId: ThreadId | undefined;
  if (input.taskId !== undefined) {
    const ownerThreadId = yield* deps.threadManagement
      .findAppOwnedTaskThreadId(input.taskId)
      .pipe(Effect.mapError(deps.threadManagementFailure));
    if (ownerThreadId === null) {
      if (
        input.clientRequestId !== undefined &&
        (yield* deps.threadManagement.hasReceipt(commandId).pipe(Effect.orElseSucceed(() => false)))
      ) {
        const replayed = yield* deps.threadManagement
          .reparentDelegatedTask({
            commandId,
            ...(input.childThreadId === undefined ? {} : { childThreadId: input.childThreadId }),
            targetParentThreadId: input.targetParentThreadId,
            createdBy: "agent",
            creationSource: "mcp",
          })
          .pipe(Effect.option);
        if (Option.isSome(replayed) && replayed.value.replayed === true) {
          return yield* formatResult(replayed.value);
        }
      }
      return yield* deps.taskNotFound(scope, input.taskId);
    }
    const ownerTasks = yield* deps.loadTasks(ownerThreadId, [input.taskId]);
    const task = ownerTasks.find(
      (candidate) => candidate.id === input.taskId && candidate.origin === "app_owned",
    );
    if (task === undefined) {
      return yield* deps.taskNotFound(scope, input.taskId);
    }
    if (task.childThreadId === null) {
      return yield* failure(
        "invalid_request",
        "Remote delegated tasks running on linked environments cannot be reparented.",
      );
    }
    if (input.childThreadId !== undefined && input.childThreadId !== task.childThreadId) {
      return yield* failure(
        "invalid_request",
        `Task ${input.taskId} belongs to child thread ${task.childThreadId}, not ${input.childThreadId}.`,
      );
    }
    resolvedChildThreadId = task.childThreadId;
    resolvedPreviousParentThreadId = ownerThreadId;
  } else {
    resolvedChildThreadId = input.childThreadId!;
  }

  if (
    input.clientRequestId !== undefined &&
    (yield* deps.threadManagement.hasReceipt(commandId).pipe(Effect.orElseSucceed(() => false)))
  ) {
    const existingReplay = yield* deps.threadManagement
      .reparentDelegatedTask({
        commandId,
        childThreadId: resolvedChildThreadId,
        targetParentThreadId: input.targetParentThreadId,
        createdBy: "agent",
        creationSource: "mcp",
      })
      .pipe(Effect.option);
    if (Option.isSome(existingReplay) && existingReplay.value.replayed === true) {
      return yield* formatResult(existingReplay.value);
    }
  }

  const childShell = yield* getShellOrNull(resolvedChildThreadId);
  if (childShell === null || childShell.deletedAt !== null) {
    return yield* threadNotFound(
      deps.threadManagement,
      scope,
      resolvedChildThreadId,
      `Subagent thread ${resolvedChildThreadId} was not found.`,
    );
  }
  if (
    childShell.lineage.relationshipToParent !== "subagent" ||
    childShell.lineage.parentThreadId === null ||
    childShell.forkedFrom?.type !== "node"
  ) {
    return yield* failure(
      "invalid_request",
      `Thread ${resolvedChildThreadId} is not a local delegated subagent and cannot be reparented.`,
    );
  }
  const previousParentThreadId =
    resolvedPreviousParentThreadId ?? childShell.lineage.parentThreadId;

  const callerOwnsSubagent =
    previousParentThreadId === scope.thread.threadId ||
    (yield* isStrictAncestor(scope.thread.threadId, resolvedChildThreadId));
  if (!callerOwnsSubagent) {
    return yield* failure(
      "capability_denied",
      `Subagent ${resolvedChildThreadId} is owned by thread ${previousParentThreadId}, not ${scope.thread.threadId}. Only its owning parent or an ancestor thread can reparent it.`,
    );
  }

  const previousParentShell = yield* getShellOrNull(previousParentThreadId);
  if (previousParentShell === null || previousParentShell.deletedAt !== null) {
    return yield* failure(
      "thread_not_found",
      `Current parent thread ${previousParentThreadId} was not found.`,
    );
  }

  yield* assertTargetWithinLimits(callerLimits, previousParentShell);
  yield* assertSameLink(callerLinkContext, previousParentShell);
  yield* assertTargetWithinLimits(callerLimits, childShell);
  yield* assertSameLink(callerLinkContext, childShell);

  if (input.targetParentThreadId !== null) {
    const targetParentShell = yield* getShellOrNull(input.targetParentThreadId);
    if (targetParentShell === null || targetParentShell.deletedAt !== null) {
      return yield* threadNotFound(
        deps.threadManagement,
        scope,
        input.targetParentThreadId,
        `Target parent thread ${input.targetParentThreadId} was not found.`,
      );
    }

    yield* assertTargetWithinLimits(callerLimits, targetParentShell);
    yield* assertSameLink(callerLinkContext, targetParentShell);

    yield* resolveRuntimeMode(targetParentShell.runtimeMode, childShell.runtimeMode).pipe(
      Effect.andThen(
        resolveInteractionMode(targetParentShell.interactionMode, childShell.interactionMode),
      ),
      Effect.mapError((error) =>
        failure(
          error.code,
          `Target parent thread ${targetParentShell.id} runs in ${targetParentShell.runtimeMode}/${targetParentShell.interactionMode}, narrower than subagent ${childShell.id} (${childShell.runtimeMode}/${childShell.interactionMode}).`,
        ),
      ),
    );
  }

  const formerWorkspaceOwnerThreadId =
    yield* resolveTopLevelWorkspaceOwnerThreadId(previousParentThreadId);

  const moved = yield* deps.threadManagement
    .reparentDelegatedTask({
      commandId,
      childThreadId: resolvedChildThreadId,
      targetParentThreadId: input.targetParentThreadId,
      expectedPreviousParentThreadId: previousParentThreadId,
      createdBy: "agent",
      creationSource: "mcp",
    })
    .pipe(
      Effect.mapError((error) => {
        if (error._tag === "OrchestratorCommandRejectedError") {
          return failure(
            "invalid_request",
            typeof error.cause === "string" ? error.cause : error.message,
          );
        }
        if (error._tag === "OrchestratorCommandPreviouslyRejectedError") {
          return failure("invalid_request", error.detail);
        }
        return failure(
          "orchestration_error",
          `Unable to reparent subagent ${resolvedChildThreadId}: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
        );
      }),
    );

  if (deps.workspaceProfiles !== undefined && moved.replayed !== true) {
    if (moved.targetParentThreadId === null) {
      yield* deps.workspaceProfiles
        .copyThreadWorkspacesOnPromote({
          sourceThreadId: formerWorkspaceOwnerThreadId,
          promotedThreadId: moved.childThreadId,
        })
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Failed to copy workspace affinity onto promoted thread", {
              sourceThreadId: formerWorkspaceOwnerThreadId,
              promotedThreadId: moved.childThreadId,
              cause,
            }),
          ),
        );
    } else {
      yield* deps.workspaceProfiles.clearSubthreadWorkspaceStates(moved.childThreadId).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Failed to clear stale workspace state for reparented subagent", {
            childThreadId: moved.childThreadId,
            cause,
          }),
        ),
      );
    }
  }

  return yield* formatResult(moved);
});
