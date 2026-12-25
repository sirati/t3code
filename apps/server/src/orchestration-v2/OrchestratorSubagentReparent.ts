import {
  type CommandId,
  isOrchestrationV2WorkActive,
  isProviderNativeSubagentThread,
  type NodeId,
  type OrchestrationV2Actor,
  type OrchestrationV2AppThread,
  type OrchestrationV2CreationSource,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2StoredEvent,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2TurnItem,
  type RunId,
  type ThreadId,
  type TurnItemId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { resolveT3McpToolDefinition } from "@t3tools/shared/t3McpToolPresentation";
import { compactDynamicToolOutput } from "@t3tools/shared/toolOutput";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import { followUpOwnerRun } from "./CommandPolicy.ts";
import type { CommandReceiptStoreV2 } from "./CommandReceiptStore.ts";
import {
  DispatchModeLimit,
  exceededDispatchModeLimit,
  narrowToCeiling,
  type RuntimeModeCeiling,
} from "./DispatchModeLimit.ts";
import type { EventSinkV2 } from "./EventSink.ts";
import {
  OrchestratorCommandIdConflictError,
  OrchestratorCommandPreviouslyRejectedError,
  OrchestratorCommandRejectedError,
  OrchestratorDispatchError,
  type OrchestratorProjectionError,
  type OrchestratorV2Error,
} from "./Orchestrator.ts";
import type { ProjectionStoreV2 } from "./ProjectionStore.ts";
import type * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

export interface OrchestratorReparentDelegatedTaskInput {
  readonly commandId: CommandId;
  readonly childThreadId?: ThreadId;
  readonly targetParentThreadId: ThreadId | null;
  readonly expectedPreviousParentThreadId?: ThreadId;
  readonly createdBy: OrchestrationV2Actor;
  readonly creationSource: OrchestrationV2CreationSource;
}

export interface OrchestratorReparentDelegatedTaskResult {
  readonly taskId: NodeId | null;
  readonly previousTaskIds: ReadonlyArray<NodeId>;
  readonly childThreadId: ThreadId;
  readonly previousParentThreadId: ThreadId;
  readonly targetParentThreadId: ThreadId | null;
  readonly replayed?: true;
}

export interface OrchestratorSubagentReparentDeps<SyncError> {
  readonly commandReceipts: CommandReceiptStoreV2["Service"];
  readonly eventSink: EventSinkV2["Service"];
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly projectionStore: ProjectionStoreV2["Service"];
  readonly threadDispatch: ThreadCommandExecutor.ThreadCommandExecutor["Service"];
  readonly runtimeModeCeiling: RuntimeModeCeiling | undefined;
  readonly nextTurnItemOrdinal: (
    projection: Pick<OrchestrationV2ThreadProjection, "thread"> &
      Partial<Pick<OrchestrationV2ThreadProjection, "turnItems">>,
  ) => Effect.Effect<number, OrchestratorProjectionError>;
  readonly providerTurnForRun: (
    projection: Pick<OrchestrationV2ThreadProjection, "providerTurns" | "attempts">,
    run: OrchestrationV2Run,
  ) => OrchestrationV2ProviderTurn | undefined;
  readonly syncDelegatedParentTask: (
    childThreadId: ThreadId,
    options: { readonly syncRunId: RunId | undefined; readonly retry: boolean },
  ) => Effect.Effect<void, SyncError>;
}

export const makeReparentDelegatedTask = <SyncError>(
  deps: OrchestratorSubagentReparentDeps<SyncError>,
): ((
  input: OrchestratorReparentDelegatedTaskInput,
) => Effect.Effect<OrchestratorReparentDelegatedTaskResult, OrchestratorV2Error>) =>
  Effect.fn("Orchestrator.reparentDelegatedTask")(function* (input) {
    const commandType = "delegated_task.reparent";
    const mapError = <A, E>(effect: Effect.Effect<A, E>) =>
      effect.pipe(
        Effect.mapError(
          (cause) =>
            new OrchestratorDispatchError({
              commandId: input.commandId,
              commandType,
              cause,
            }),
        ),
      );
    const reject = (reason: string) =>
      new OrchestratorCommandRejectedError({
        commandId: input.commandId,
        commandType,
        cause: reason,
      });
    // Helper runs inside the reparentDelegatedTask span.
    const replayExistingReceipt = Effect.fnUntraced(function* () {
      const existingReceipt = yield* mapError(deps.commandReceipts.getByCommandId(input.commandId));
      if (Option.isNone(existingReceipt)) return null;
      const receipt = existingReceipt.value;
      if (receipt.status === "rejected") {
        return yield* new OrchestratorCommandPreviouslyRejectedError({
          commandId: input.commandId,
          commandType,
          detail: receipt.error ?? "Previously rejected.",
        });
      }
      if (input.childThreadId !== undefined && receipt.threadId !== input.childThreadId) {
        return yield* new OrchestratorCommandIdConflictError({
          commandId: input.commandId,
          commandType,
          receiptThreadId: receipt.threadId,
          commandThreadId: input.childThreadId,
        });
      }
      const storedEvents = yield* mapError(
        deps.eventSink.readByCommandId({ commandId: input.commandId }).pipe(
          Stream.runCollect,
          Effect.map((events): ReadonlyArray<OrchestrationV2StoredEvent> => Array.from(events)),
        ),
      );
      const isReparentEvent = (
        stored: OrchestrationV2StoredEvent,
      ): stored is OrchestrationV2StoredEvent & {
        readonly event: Extract<
          OrchestrationV2DomainEvent,
          { readonly type: "subagent.reparented" }
        >;
      } => stored.event.type === "subagent.reparented";
      const reparented =
        storedEvents.find(
          (stored) => isReparentEvent(stored) && stored.event.payload.role === "target_parent",
        ) ??
        storedEvents.find(
          (stored) => isReparentEvent(stored) && stored.event.payload.role === "source_parent",
        );
      if (reparented === undefined || !isReparentEvent(reparented)) {
        return yield* new OrchestratorDispatchError({
          commandId: input.commandId,
          commandType,
          cause: `Accepted reparent command ${input.commandId} did not record a reparent event.`,
        });
      }
      return {
        taskId: reparented.event.payload.newTaskId,
        previousTaskIds: reparented.event.payload.previousTaskIds,
        childThreadId: reparented.event.payload.childThreadId,
        previousParentThreadId: reparented.event.payload.previousParentThreadId,
        targetParentThreadId: reparented.event.payload.targetParentThreadId,
        replayed: true as const,
      } satisfies OrchestratorReparentDelegatedTaskResult;
    });

    const earlyReplay = yield* replayExistingReceipt();
    if (earlyReplay !== null) return earlyReplay;
    if (input.childThreadId === undefined) {
      return yield* reject("Subagent thread id is required.");
    }
    const childThreadId = input.childThreadId;

    // Helpers below run inside the reparentDelegatedTask span.
    const getThreadOrNull = Effect.fnUntraced(function* (threadId: ThreadId) {
      return yield* deps.projectionStore.getThread(threadId).pipe(
        Effect.catchTags({
          ProjectionStoreThreadNotFoundError: () => Effect.succeed(null),
        }),
        mapError,
      );
    });

    const ancestorChain = Effect.fnUntraced(function* (startThreadId: ThreadId) {
      const seen = new Set<ThreadId>();
      const ancestors: Array<ThreadId> = [];
      let current: ThreadId | null = startThreadId;
      while (current !== null && !seen.has(current)) {
        seen.add(current);
        const thread: OrchestrationV2AppThread | null = yield* getThreadOrNull(current);
        if (thread === null) break;
        const parent: ThreadId | null = thread.lineage.parentThreadId;
        if (parent !== null && !seen.has(parent)) {
          ancestors.push(parent);
        }
        current = parent;
      }
      return ancestors;
    });

    const subtreeDescendantIds = Effect.fnUntraced(function* (rootId: ThreadId) {
      const edges = yield* mapError(deps.projectionStore.listLiveFamilyEdges(rootId));
      const visited = new Set<ThreadId>([rootId]);
      const queue: Array<ThreadId> = [rootId];
      for (let index = 0; index < queue.length; index += 1) {
        const parentId = queue[index]!;
        for (const edge of edges) {
          if (edge.parentThreadId !== parentId || visited.has(edge.threadId)) continue;
          visited.add(edge.threadId);
          queue.push(edge.threadId);
        }
      }
      return queue.slice(1);
    });

    const callerLimit = narrowToCeiling(yield* DispatchModeLimit, deps.runtimeModeCeiling);
    const checkCallerModeLimit = Effect.fnUntraced(function* (
      thread: Pick<OrchestrationV2AppThread, "id" | "runtimeMode" | "interactionMode">,
    ) {
      if (callerLimit === undefined) return;
      const exceeded = exceededDispatchModeLimit(callerLimit, thread);
      if (exceeded === undefined) return;
      if (callerLimit.refused !== undefined) {
        yield* Ref.set(callerLimit.refused, {
          threadId: thread.id,
          mode: exceeded,
          runtimeMode: thread.runtimeMode,
          interactionMode: thread.interactionMode,
        });
      }
      return yield* reject(
        `Thread ${thread.id} runs in ${thread.runtimeMode}/${thread.interactionMode}, above the caller's ${callerLimit.runtimeMode}/${callerLimit.interactionMode} limit.`,
      );
    });

    const committedOutcome: {
      readonly result: OrchestratorReparentDelegatedTaskResult;
      readonly shouldDeliverToTarget: boolean;
    } = yield* deps.threadDispatch.withDeletionLock(
      Effect.gen(function* () {
        const replayed = yield* replayExistingReceipt();
        if (replayed !== null) {
          return { result: replayed, shouldDeliverToTarget: false };
        }

        const initialChild = yield* getThreadOrNull(childThreadId);
        if (initialChild === null || initialChild.deletedAt !== null) {
          return yield* reject(`Subagent thread ${childThreadId} was not found.`);
        }
        if (initialChild.archivedAt !== null) {
          return yield* reject(`Subagent thread ${childThreadId} is archived.`);
        }
        if (
          initialChild.lineage.relationshipToParent !== "subagent" ||
          initialChild.lineage.parentThreadId === null ||
          initialChild.forkedFrom?.type !== "node" ||
          isProviderNativeSubagentThread(initialChild)
        ) {
          return yield* reject(
            `Thread ${childThreadId} is not a local delegated subagent and cannot be reparented.`,
          );
        }
        const previousParentThreadId = initialChild.lineage.parentThreadId;
        if (
          input.expectedPreviousParentThreadId !== undefined &&
          previousParentThreadId !== input.expectedPreviousParentThreadId
        ) {
          return yield* reject(
            `Subagent ${childThreadId} is now owned by ${previousParentThreadId}, not ${input.expectedPreviousParentThreadId}.`,
          );
        }
        const targetParentThreadId = input.targetParentThreadId;
        if (targetParentThreadId === childThreadId) {
          return yield* reject("Cannot reparent a subagent under itself.");
        }
        if (targetParentThreadId === previousParentThreadId) {
          return yield* reject(
            `Subagent ${childThreadId} is already owned by ${targetParentThreadId}.`,
          );
        }

        const descendantIds = yield* subtreeDescendantIds(childThreadId);
        let parentLockOrder: ReadonlyArray<ThreadId> = [previousParentThreadId];
        if (targetParentThreadId !== null) {
          const initialTarget = yield* getThreadOrNull(targetParentThreadId);
          if (initialTarget === null || initialTarget.deletedAt !== null) {
            return yield* reject(`Target parent thread ${targetParentThreadId} was not found.`);
          }
          if (initialTarget.archivedAt !== null) {
            return yield* reject(`Target parent thread ${targetParentThreadId} is archived.`);
          }
          if (
            initialTarget.handoff?.state === "departing" ||
            initialTarget.handoff?.state === "departed"
          ) {
            return yield* reject(
              `Target parent thread ${targetParentThreadId} is moving to another environment.`,
            );
          }
          if (
            initialTarget.lineage.sideChat === true ||
            initialTarget.lineage.workflowStep === true ||
            isProviderNativeSubagentThread(initialTarget)
          ) {
            return yield* reject(
              `Target thread ${targetParentThreadId} cannot own delegated subagents.`,
            );
          }
          if (descendantIds.includes(targetParentThreadId)) {
            return yield* reject("Cannot reparent a subagent under one of its own descendants.");
          }
          const targetAncestors = yield* ancestorChain(targetParentThreadId);
          if (targetAncestors.includes(childThreadId)) {
            return yield* reject("Cannot reparent a subagent under one of its own descendants.");
          }
          const previousParentAncestors = yield* ancestorChain(previousParentThreadId);

          // Order locks ancestors-first so this never inverts withSubagentParentLock or thread.delete.
          parentLockOrder = targetAncestors.includes(previousParentThreadId)
            ? [previousParentThreadId, targetParentThreadId]
            : previousParentAncestors.includes(targetParentThreadId)
              ? [targetParentThreadId, previousParentThreadId]
              : [previousParentThreadId, targetParentThreadId].toSorted();
        }

        const lockIds: Array<ThreadId> = [];
        for (const id of [...parentLockOrder, childThreadId, ...descendantIds]) {
          if (!lockIds.includes(id)) lockIds.push(id);
        }

        const lockedWork = Effect.gen(function* () {
          const lockedReplay = yield* replayExistingReceipt();
          if (lockedReplay !== null) {
            return { result: lockedReplay, shouldDeliverToTarget: false };
          }

          const previousParent = yield* mapError(
            deps.projectionStore.getThreadRecords(previousParentThreadId, [
              "runs",
              "subagents",
              "nodes",
              "turnItems",
              "messages",
              "providerThreads",
            ]),
          );
          const targetParent =
            targetParentThreadId === null
              ? null
              : yield* mapError(
                  deps.projectionStore.getThreadRecords(targetParentThreadId, [
                    "runs",
                    "subagents",
                    "providerThreads",
                  ]),
                );
          const child = yield* mapError(
            deps.projectionStore.getThreadRecords(childThreadId, [
              "runs",
              "subagents",
              "providerThreads",
              "contextTransfers",
              "messages",
            ]),
          );
          const descendants = yield* Effect.forEach(descendantIds, (id) =>
            getThreadOrNull(id),
          ).pipe(
            Effect.map((threads) =>
              threads.filter((thread): thread is OrchestrationV2AppThread => thread !== null),
            ),
          );

          if (
            previousParent.thread.deletedAt !== null ||
            (targetParent !== null &&
              (targetParent.thread.deletedAt !== null ||
                targetParent.thread.archivedAt !== null)) ||
            child.thread.deletedAt !== null ||
            child.thread.archivedAt !== null
          ) {
            return yield* reject("One of the threads involved in reparenting is no longer active.");
          }
          if (
            targetParent !== null &&
            (targetParent.thread.handoff?.state === "departing" ||
              targetParent.thread.handoff?.state === "departed")
          ) {
            return yield* reject(
              `Target parent thread ${targetParentThreadId} is moving to another environment.`,
            );
          }
          if (
            child.thread.lineage.relationshipToParent !== "subagent" ||
            child.thread.lineage.parentThreadId !== previousParentThreadId ||
            child.thread.forkedFrom?.type !== "node" ||
            isProviderNativeSubagentThread(child.thread)
          ) {
            return yield* reject(
              `Subagent ${childThreadId} changed ownership before reparenting could commit.`,
            );
          }

          yield* checkCallerModeLimit(previousParent.thread);
          if (targetParent !== null) {
            yield* checkCallerModeLimit(targetParent.thread);
          }
          yield* checkCallerModeLimit(child.thread);
          for (const descendant of descendants) {
            yield* checkCallerModeLimit(descendant);
          }
          // Ensure targetParent's modes cover child and its subtree so targetParent can control them.
          if (targetParent !== null) {
            for (const member of [child.thread, ...descendants]) {
              const exceededTarget = exceededDispatchModeLimit(targetParent.thread, member);
              if (exceededTarget !== undefined) {
                return yield* reject(
                  `Target parent thread ${targetParentThreadId} runs in ${targetParent.thread.runtimeMode}/${targetParent.thread.interactionMode}, narrower than subagent ${member.id} (${member.runtimeMode}/${member.interactionMode}).`,
                );
              }
            }
          }

          const previousTasks = previousParent.subagents.filter(
            (task) => task.origin === "app_owned" && task.childThreadId === childThreadId,
          );
          if (previousTasks.length === 0) {
            return yield* reject(
              `No app-owned subagent record for ${childThreadId} exists on ${previousParentThreadId}.`,
            );
          }
          if (previousTasks.some((task) => task.remoteChild !== undefined)) {
            return yield* reject("Remote delegated tasks cannot be reparented.");
          }

          const targetOwnerRun =
            targetParent === null
              ? null
              : (followUpOwnerRun(targetParent.runs) ??
                targetParent.runs
                  .filter((run) => run.status !== "rolled_back" && run.rootNodeId !== null)
                  .toSorted((a, b) => b.ordinal - a.ordinal)[0] ??
                null);
          if (
            targetParent !== null &&
            (targetOwnerRun === null || targetOwnerRun.rootNodeId === null)
          ) {
            return yield* reject(
              `Target parent thread ${targetParentThreadId} has no run yet; start a turn on it before reparenting a subagent to it.`,
            );
          }
          const targetOwnerRecords =
            targetParent !== null && targetOwnerRun !== null && targetOwnerRun.rootNodeId !== null
              ? yield* mapError(
                  deps.projectionStore.getRunProviderRecords(
                    targetParentThreadId!,
                    targetOwnerRun.id,
                    targetOwnerRun.rootNodeId,
                  ),
                )
              : null;

          const latestTask =
            previousTasks.find(
              (task) => isOrchestrationV2WorkActive(task.status) || task.result === null,
            ) ??
            previousTasks.toSorted((left, right) => {
              const leftMs = left.startedAt === null ? 0 : DateTime.toEpochMillis(left.startedAt);
              const rightMs =
                right.startedAt === null ? 0 : DateTime.toEpochMillis(right.startedAt);
              return rightMs - leftMs;
            })[0]!;

          const isTaskActive =
            isOrchestrationV2WorkActive(latestTask.status) || latestTask.result === null;
          const hasLiveChildRun = child.runs.some(
            (run) =>
              run.status === "preparing" ||
              run.status === "starting" ||
              run.status === "running" ||
              run.status === "waiting" ||
              (run.status === "queued" && run.queueHeld !== true),
          );
          const isUndelivered =
            latestTask.completionDelivery?.state === "pending" ||
            latestTask.completionDelivery?.state === "claimed";
          const shouldDeliverToTarget =
            targetParent !== null && (isTaskActive || hasLiveChildRun || isUndelivered);

          const now = yield* DateTime.now;
          const newTaskId =
            targetParent === null
              ? null
              : deps.idAllocator.derive.delegatedTaskNode({ commandId: input.commandId });
          const newTurnItemId =
            targetParent === null
              ? null
              : deps.idAllocator.derive.delegatedTaskTurnItem({
                  commandId: input.commandId,
                });
          const newRootThreadId =
            targetParent === null ? childThreadId : targetParent.thread.lineage.rootThreadId;
          const previousTaskIds = previousTasks.map((task) => task.id);
          const previousTaskIdSet = new Set<NodeId>(previousTaskIds);
          const removedNodeIds = previousParent.nodes
            .filter((node) => previousTaskIdSet.has(node.id))
            .map((node) => node.id);

          const removedTurnItemIdSet = new Set<TurnItemId>();
          for (const item of previousParent.turnItems) {
            if (
              item.type === "subagent" &&
              (previousTaskIdSet.has(item.subagentId) || item.childThreadId === childThreadId)
            ) {
              removedTurnItemIdSet.add(item.id);
              continue;
            }
            if (
              item.type === "dynamic_tool" &&
              resolveT3McpToolDefinition(item.toolName)?.summaryAction === "delegate"
            ) {
              const output = compactDynamicToolOutput(item.output);
              if (output?.taskId !== undefined && previousTaskIdSet.has(output.taskId as NodeId)) {
                removedTurnItemIdSet.add(item.id);
              }
              continue;
            }
            if (
              item.type === "notification" &&
              item.source.kind === "delegated_task" &&
              (item.source.childThreadId === childThreadId ||
                (item.source.taskIds.length > 0 &&
                  item.source.taskIds.every((id) => previousTaskIdSet.has(id))))
            ) {
              removedTurnItemIdSet.add(item.id);
            }
          }
          const removedTurnItemIds = Array.from(removedTurnItemIdSet);

          const pendingEvents: Array<OrchestrationV2DomainEvent> = [];
          // Per-event allocation helper inside the reparentDelegatedTask span.
          const pushEvent = Effect.fnUntraced(function* <Event extends OrchestrationV2DomainEvent>(
            event: Omit<Event, "id">,
          ) {
            const id = yield* mapError(
              deps.idAllocator.allocate.event({
                threadId: event.threadId,
                commandId: input.commandId,
              }),
            );
            pendingEvents.push({ ...event, id } as Event);
          });

          // 1. Clean previous parent's completion cohorts, queued wakes, background tasks, and records.
          for (const run of previousParent.runs) {
            const delivery = run.delegatedCompletion?.delivery;
            if (
              run.delegatedCompletion !== undefined &&
              delivery != null &&
              delivery.taskIds.some((id) => previousTaskIdSet.has(id))
            ) {
              const remaining = delivery.taskIds.filter((id) => !previousTaskIdSet.has(id));
              yield* pushEvent({
                type: "run.updated",
                threadId: previousParentThreadId,
                runId: run.id,
                ...(run.rootNodeId === null ? {} : { nodeId: run.rootNodeId }),
                providerInstanceId: run.providerInstanceId,
                occurredAt: now,
                payload: {
                  ...run,
                  delegatedCompletion: {
                    ...run.delegatedCompletion,
                    delivery: remaining.length === 0 ? null : { ...delivery, taskIds: remaining },
                  },
                },
              });
            }
            if (run.status === "queued" && run.userMessageId !== null) {
              const userMessage = previousParent.messages.find(
                (message) => message.id === run.userMessageId,
              );
              const staleCompletionWake =
                userMessage?.delegatedCompletion !== undefined &&
                userMessage.delegatedCompletion.taskIds.length > 0 &&
                userMessage.delegatedCompletion.taskIds.every((id) => previousTaskIdSet.has(id));
              const staleQuestionWake =
                userMessage?.notification?.source.kind === "delegated_task" &&
                (userMessage.notification.source.childThreadId === childThreadId ||
                  (userMessage.notification.source.taskIds.length > 0 &&
                    userMessage.notification.source.taskIds.every((id) =>
                      previousTaskIdSet.has(id),
                    )));
              if (staleCompletionWake || staleQuestionWake) {
                yield* pushEvent({
                  type: "run.updated",
                  threadId: previousParentThreadId,
                  runId: run.id,
                  ...(run.rootNodeId === null ? {} : { nodeId: run.rootNodeId }),
                  providerInstanceId: run.providerInstanceId,
                  occurredAt: now,
                  payload: {
                    ...run,
                    status: "cancelled",
                    queuePosition: null,
                    completedAt: now,
                  },
                });
              }
            }
          }
          for (const providerThread of previousParent.providerThreads) {
            const pendingTasks = providerThread.pendingBackgroundTasks;
            if (
              pendingTasks !== undefined &&
              pendingTasks.some(
                (task) =>
                  previousTaskIdSet.has(task.taskId as NodeId) ||
                  (task.kind === "subagent" && task.childThreadId === childThreadId),
              )
            ) {
              yield* pushEvent({
                type: "provider-thread.updated",
                threadId: previousParentThreadId,
                providerInstanceId: providerThread.providerInstanceId,
                occurredAt: now,
                payload: {
                  ...providerThread,
                  pendingBackgroundTasks: pendingTasks.filter(
                    (task) =>
                      !previousTaskIdSet.has(task.taskId as NodeId) &&
                      !(task.kind === "subagent" && task.childThreadId === childThreadId),
                  ),
                  updatedAt: now,
                },
              });
            }
          }
          yield* pushEvent({
            type: "subagent.reparented",
            threadId: previousParentThreadId,
            providerInstanceId: previousParent.thread.providerInstanceId,
            occurredAt: now,
            payload: {
              role: "source_parent",
              childThreadId,
              previousParentThreadId,
              targetParentThreadId,
              previousTaskIds,
              newTaskId,
              removedNodeIds,
              removedTurnItemIds,
              updatedAt: now,
            },
          });

          // 2. Insert the reparented subagent record, node, and turn item on target parent (when not promoting to top-level).
          if (
            targetParent !== null &&
            targetParentThreadId !== null &&
            targetOwnerRun !== null &&
            targetOwnerRun.rootNodeId !== null &&
            targetOwnerRecords !== null &&
            newTaskId !== null &&
            newTurnItemId !== null
          ) {
            if (
              shouldDeliverToTarget &&
              targetOwnerRun.delegatedCompletion !== undefined &&
              targetOwnerRun.delegatedCompletion.disposition !== "open"
            ) {
              yield* pushEvent({
                type: "run.updated",
                threadId: targetParentThreadId,
                runId: targetOwnerRun.id,
                nodeId: targetOwnerRun.rootNodeId,
                providerInstanceId: targetOwnerRun.providerInstanceId,
                occurredAt: now,
                payload: {
                  ...targetOwnerRun,
                  delegatedCompletion: {
                    ...targetOwnerRun.delegatedCompletion,
                    disposition: "open",
                    reopenedAfterStop: true,
                  },
                },
              });
            }

            const newTaskStatus: OrchestrationV2Subagent["status"] = shouldDeliverToTarget
              ? isOrchestrationV2WorkActive(latestTask.status)
                ? latestTask.status
                : "running"
              : latestTask.status;
            const newTask: OrchestrationV2Subagent = {
              ...latestTask,
              id: newTaskId,
              threadId: targetParentThreadId,
              runId: targetOwnerRun.id,
              parentNodeId: targetOwnerRun.rootNodeId,
              origin: "app_owned",
              createdBy: input.createdBy,
              childThreadId,
              title: child.thread.title,
              completionWake: "always",
              completionDelivery: shouldDeliverToTarget
                ? { state: "pending", observedByRunId: null }
                : latestTask.completionDelivery,
              cancelledRunId: undefined,
              status: newTaskStatus,
              result: shouldDeliverToTarget ? null : latestTask.result,
              completedAt: shouldDeliverToTarget ? null : latestTask.completedAt,
              updatedAt: now,
            };
            const newNode: OrchestrationV2ExecutionNode = {
              id: newTaskId,
              threadId: targetParentThreadId,
              runId: targetOwnerRun.id,
              parentNodeId: targetOwnerRun.rootNodeId,
              rootNodeId: targetOwnerRun.rootNodeId,
              kind: "subagent",
              status: newTask.status,
              countsForRun: false,
              providerThreadId: newTask.providerThreadId,
              providerTurnId: null,
              nativeItemRef: null,
              runtimeRequestId: null,
              checkpointScopeId: null,
              startedAt: newTask.startedAt,
              completedAt: newTask.completedAt,
            };
            const newTurnItem: OrchestrationV2TurnItem = {
              id: newTurnItemId,
              threadId: targetParentThreadId,
              runId: targetOwnerRun.id,
              nodeId: newTaskId,
              providerThreadId: targetOwnerRun.providerThreadId,
              providerTurnId:
                deps.providerTurnForRun(targetOwnerRecords, targetOwnerRun)?.id ?? null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: yield* deps.nextTurnItemOrdinal(targetParent),
              status: newTask.status,
              title: child.thread.title,
              startedAt: newTask.startedAt ?? now,
              completedAt: newTask.completedAt,
              updatedAt: now,
              type: "subagent",
              subagentId: newTaskId,
              origin: "app_owned",
              driver: newTask.driver,
              providerInstanceId: newTask.providerInstanceId,
              childThreadId,
              prompt: newTask.prompt,
              result: newTask.result,
            };

            yield* pushEvent({
              type: "node.updated",
              threadId: targetParentThreadId,
              runId: targetOwnerRun.id,
              nodeId: newTaskId,
              driver: newTask.driver,
              providerInstanceId: newTask.providerInstanceId,
              occurredAt: now,
              payload: newNode,
            });
            yield* pushEvent({
              type: "subagent.updated",
              threadId: targetParentThreadId,
              runId: targetOwnerRun.id,
              nodeId: newTaskId,
              driver: newTask.driver,
              providerInstanceId: newTask.providerInstanceId,
              occurredAt: now,
              payload: newTask,
            });
            yield* pushEvent({
              type: "turn-item.updated",
              threadId: targetParentThreadId,
              runId: targetOwnerRun.id,
              nodeId: newTaskId,
              driver: newTask.driver,
              providerInstanceId: newTask.providerInstanceId,
              occurredAt: now,
              payload: newTurnItem,
            });
            yield* pushEvent({
              type: "subagent.reparented",
              threadId: targetParentThreadId,
              providerInstanceId: targetParent.thread.providerInstanceId,
              occurredAt: now,
              payload: {
                role: "target_parent",
                childThreadId,
                previousParentThreadId,
                targetParentThreadId,
                previousTaskIds,
                newTaskId,
                removedNodeIds: [],
                removedTurnItemIds: [],
                updatedAt: now,
              },
            });
          }

          // 3. Update child lineage, fork origin, latest task runs, transfers, and subtree rootThreadId.
          if (targetParentThreadId === null || newTaskId === null) {
            const {
              sideChat: _sideChat,
              workflowStep: _workflowStep,
              ...promotedLineage
            } = child.thread.lineage;
            yield* pushEvent({
              type: "thread.metadata-updated",
              threadId: childThreadId,
              providerInstanceId: child.thread.providerInstanceId,
              occurredAt: now,
              payload: {
                ...child.thread,
                lineage: {
                  ...promotedLineage,
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: childThreadId,
                },
                forkedFrom: null,
                updatedAt: now,
              },
            });
            for (const childRun of child.runs) {
              if (childRun.delegatedTaskId !== undefined) {
                const { delegatedTaskId: _delegatedTaskId, ...detachedRun } = childRun;
                yield* pushEvent({
                  type: "run.updated",
                  threadId: childThreadId,
                  runId: childRun.id,
                  ...(childRun.rootNodeId === null ? {} : { nodeId: childRun.rootNodeId }),
                  providerInstanceId: childRun.providerInstanceId,
                  occurredAt: now,
                  payload: detachedRun,
                });
              }
            }
          } else {
            yield* pushEvent({
              type: "thread.metadata-updated",
              threadId: childThreadId,
              providerInstanceId: child.thread.providerInstanceId,
              occurredAt: now,
              payload: {
                ...child.thread,
                lineage: {
                  ...child.thread.lineage,
                  parentThreadId: targetParentThreadId,
                  rootThreadId: newRootThreadId,
                },
                forkedFrom: { type: "node", nodeId: newTaskId },
                updatedAt: now,
              },
            });
            for (const childRun of child.runs) {
              if (childRun.delegatedTaskId === latestTask.id) {
                yield* pushEvent({
                  type: "run.updated",
                  threadId: childThreadId,
                  runId: childRun.id,
                  ...(childRun.rootNodeId === null ? {} : { nodeId: childRun.rootNodeId }),
                  providerInstanceId: childRun.providerInstanceId,
                  occurredAt: now,
                  payload: { ...childRun, delegatedTaskId: newTaskId },
                });
              }
            }
            for (const transfer of child.contextTransfers) {
              if (
                transfer.type === "subagent_spawn" &&
                transfer.sourceThreadId === previousParentThreadId &&
                transfer.targetThreadId === childThreadId &&
                newTurnItemId !== null
              ) {
                yield* pushEvent({
                  type: "context-transfer.updated",
                  threadId: childThreadId,
                  ...(transfer.targetRunId === null ? {} : { runId: transfer.targetRunId }),
                  providerInstanceId: child.thread.providerInstanceId,
                  occurredAt: now,
                  payload: {
                    ...transfer,
                    sourceThreadId: targetParentThreadId,
                    sourcePoint: {
                      ...transfer.sourcePoint,
                      threadId: targetParentThreadId,
                      turnItemId: newTurnItemId,
                    },
                    updatedAt: now,
                  },
                });
              } else if (
                !shouldDeliverToTarget &&
                transfer.type === "subagent_result" &&
                transfer.sourceThreadId === childThreadId &&
                transfer.targetThreadId === previousParentThreadId &&
                targetParent !== null &&
                targetOwnerRun !== null
              ) {
                yield* pushEvent({
                  type: "context-transfer.updated",
                  threadId: targetParentThreadId,
                  runId: targetOwnerRun.id,
                  providerInstanceId: targetParent.thread.providerInstanceId,
                  occurredAt: now,
                  payload: {
                    ...transfer,
                    targetThreadId: targetParentThreadId,
                    targetRunId: targetOwnerRun.id,
                    updatedAt: now,
                  },
                });
              }
            }
          }
          for (const descendant of descendants) {
            if (descendant.lineage.rootThreadId !== newRootThreadId) {
              yield* pushEvent({
                type: "thread.metadata-updated",
                threadId: descendant.id,
                providerInstanceId: descendant.providerInstanceId,
                occurredAt: now,
                payload: {
                  ...descendant,
                  lineage: {
                    ...descendant.lineage,
                    rootThreadId: newRootThreadId,
                  },
                  updatedAt: now,
                },
              });
            }
          }

          yield* mapError(
            deps.eventSink.commitCommand({
              commandId: input.commandId,
              commandType,
              threadId: childThreadId,
              acceptedAt: now,
              events: pendingEvents,
              effects: [],
            }),
          );

          return {
            result: {
              taskId: newTaskId,
              previousTaskIds,
              childThreadId,
              previousParentThreadId,
              targetParentThreadId,
            } satisfies OrchestratorReparentDelegatedTaskResult,
            shouldDeliverToTarget,
          };
        });

        return yield* lockIds.reduceRight(
          (inner, lockId) => deps.threadDispatch.withLock(lockId, inner),
          lockedWork,
        );
      }),
    );

    if (committedOutcome.shouldDeliverToTarget && committedOutcome.result.replayed !== true) {
      yield* deps
        .syncDelegatedParentTask(childThreadId, {
          syncRunId: undefined,
          retry: false,
        })
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Failed to sync reparented subagent with target parent", {
              childThreadId,
              targetParentThreadId: input.targetParentThreadId,
              cause,
            }),
          ),
        );
    }

    return committedOutcome.result;
  });
