import type {
  CommandId,
  IsoDateTime,
  NodeId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DelegatedCompletionDelivery,
  OrchestrationV2DomainEvent,
  OrchestrationV2ExecutionNode,
  OrchestrationV2Run,
  OrchestrationV2ServerCommand,
  OrchestrationV2Subagent,
  OrchestrationV2ThreadProjection,
  OrchestrationV2TurnItem,
  OrchestrationV2UsageLimitInfo,
  OrchestrationV2UsageLimitSource,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ServerSettings as ServerSettingsValue } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { delegatedTaskProgress } from "@t3tools/provider-core/server/subagentProjection";
import {
  buildUsageLimitInfo,
  latestRootProviderFailure,
  sameUsageLimitInfo,
  usageLimitContinuationChain,
  usageLimitRecoveryResetAt,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type * as Ref from "effect/Ref";

import type { CommandReceiptStoreV2 } from "./CommandReceiptStore.ts";
import {
  OrchestratorProjectionError,
  type OrchestratorDispatchError,
  type OrchestratorV2DispatchResult,
  type OrchestratorV2Error,
} from "./Orchestrator.ts";
import { applyToProjection, type ProjectionStoreV2 } from "./ProjectionStore.ts";
import { delegatedTaskResultRun, delegatedTaskRuns, runOutcome } from "./RestartBackgroundNote.ts";
import type * as ServerSettings from "../serverSettings.ts";
import { isEnabledCliproxySource } from "../usage/cliproxyApi.ts";
import type * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import { MAX_OVERDUE_ARM_MS } from "./usageLimitRecovery.ts";

const isCliproxyRoutableDriver = (driver: string | undefined): boolean =>
  driver === "claudeAgent" || driver === "codex" || driver === "antigravity";

export const hasConfiguredCliproxySources = (settings: ServerSettingsValue): boolean =>
  Object.values(settings.usageLimitSources).some(isEnabledCliproxySource);

export function retractSupersededDelegatedCompletionEvents(input: {
  readonly parentThreadId: ThreadId;
  readonly parentRuns: ReadonlyArray<OrchestrationV2Run>;
  readonly task: OrchestrationV2Subagent;
  readonly now: DateTime.Utc;
}): ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">> {
  if (input.task.runId === null) return [];
  const parentRun = input.parentRuns.find((row) => row.id === input.task.runId);
  const delivery = parentRun?.delegatedCompletion?.delivery;
  if (
    parentRun?.delegatedCompletion === undefined ||
    delivery == null ||
    !delivery.taskIds.includes(input.task.id)
  ) {
    return [];
  }
  const remaining = delivery.taskIds.filter((id) => id !== input.task.id);
  return [
    {
      type: "run.updated",
      threadId: input.parentThreadId,
      runId: parentRun.id,
      ...(parentRun.rootNodeId === null ? {} : { nodeId: parentRun.rootNodeId }),
      providerInstanceId: parentRun.providerInstanceId,
      occurredAt: input.now,
      payload: {
        ...parentRun,
        delegatedCompletion: {
          ...parentRun.delegatedCompletion,
          delivery: remaining.length === 0 ? null : { ...delivery, taskIds: remaining },
        },
      },
    },
  ];
}

export interface OrchestratorUsageLimitSubagentsDeps<WriteError> {
  readonly projectionStore: ProjectionStoreV2["Service"];
  readonly serverSettings: ServerSettings.ServerSettingsService["Service"];
  readonly threadDispatch: ThreadCommandExecutor.ThreadCommandExecutor["Service"];
  readonly commandReceipts: CommandReceiptStoreV2["Service"];
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly writeSystemEvents: (
    events: ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">>,
  ) => Effect.Effect<void, WriteError>;
  readonly mapDispatchError: (
    command: Pick<OrchestrationV2ServerCommand, "commandId" | "type">,
  ) => <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, OrchestratorDispatchError, R>;
  readonly dispatchWithReceiptEffect: (
    command:
      | OrchestrationV2ServerCommand
      | (Extract<OrchestrationV2ServerCommand, { readonly type: "thread.metadata.update" }> & {
          readonly automaticLimitRecovery?: true;
        }),
  ) => Effect.Effect<OrchestratorV2DispatchResult, OrchestratorV2Error>;
  readonly delegatedTaskTerminalStatus: (
    status: OrchestrationV2Run["status"],
  ) => OrchestrationV2Subagent["status"] | null;
  readonly readDelegatedWaitState: (
    threadId: ThreadId,
    records: {
      readonly runs: ReadonlyArray<OrchestrationV2Run>;
      readonly subagents: ReadonlyArray<OrchestrationV2Subagent>;
    },
  ) => Effect.Effect<
    {
      readonly limitedRunIds: ReadonlySet<RunId>;
      readonly subagents: ReadonlyArray<OrchestrationV2Subagent>;
    },
    OrchestratorProjectionError
  >;
}

export const makeUsageLimitSubagentHelpers = <WriteError>(
  deps: OrchestratorUsageLimitSubagentsDeps<WriteError>,
) => {
  const childUsageLimitRecoveryState = Effect.fn("Orchestrator.childUsageLimitRecoveryState")(
    function* (input: {
      readonly thread: OrchestrationV2AppThread;
      readonly runs: ReadonlyArray<OrchestrationV2Run>;
      readonly run: OrchestrationV2Run;
      readonly turnItems?: ReadonlyArray<OrchestrationV2TurnItem>;
    }): Effect.fn.Return<OrchestrationV2UsageLimitInfo | null, OrchestratorProjectionError> {
      const { thread, runs, run } = input;
      if (
        run.status !== "failed" ||
        thread.archivedAt !== null ||
        thread.deletedAt !== null ||
        thread.settledOverride === "settled" ||
        thread.providerInstanceId !== run.providerInstanceId
      ) {
        return null;
      }
      const chainRunIds = usageLimitContinuationChain(run, runs).map((candidate) => candidate.id);
      const errorTurnItems =
        input.turnItems !== undefined &&
        chainRunIds.length === 1 &&
        input.turnItems.some((item) => item.type === "error" && item.runId === run.id)
          ? input.turnItems
          : (yield* deps.projectionStore
              .getThreadRecords(thread.id, ["turnItems"], {
                turnItemTypes: ["error"],
                turnItemStatuses: ["failed"],
                turnItemRunIds: chainRunIds,
              })
              .pipe(
                Effect.mapError(
                  (cause) => new OrchestratorProjectionError({ threadId: thread.id, cause }),
                ),
              )).turnItems;
      const failure = latestRootProviderFailure(run, errorTurnItems);
      if (failure?.class !== "usage_limit") return null;
      const settings = yield* deps.serverSettings.getSettings.pipe(Effect.orDie);
      const now = yield* DateTime.now;
      const nowMs = DateTime.toEpochMillis(now);
      const completedMs = DateTime.toEpochMillis(run.completedAt ?? run.requestedAt);
      const driver =
        settings.providerInstances[thread.providerInstanceId]?.driver ??
        (isCliproxyRoutableDriver(thread.providerInstanceId)
          ? ProviderDriverKind.make(thread.providerInstanceId)
          : undefined);
      const recovery = thread.limitRecovery;
      const recoveryForRun = recovery?.runId === run.id ? recovery : null;
      if (recoveryForRun !== null) {
        if (!recoveryForRun.autoResume) return null;
        return buildUsageLimitInfo({
          runId: run.id,
          resetAt:
            failure.proxyRecoveryId !== undefined
              ? (failure.resetAt ?? null)
              : (usageLimitRecoveryResetAt(run, runs, errorTurnItems) ?? failure.resetAt ?? null),
          stoppedAtMs: completedMs,
          recovery: recoveryForRun,
          snoozedUntilMs:
            thread.snoozedUntil != null ? DateTime.toEpochMillis(thread.snoozedUntil) : null,
          nowMs,
          autoResumeEnabled: true,
          reason: failure.message,
          providerInstanceId: thread.providerInstanceId,
          model: run.modelSelection.model ?? thread.modelSelection.model,
          driver,
          proxyRecoveryId: failure.proxyRecoveryId ?? null,
        });
      }
      // Run failure lands before UsageLimitRecoveryWorker ticks; keep the task usage_limited if arming will succeed.
      const resumes =
        settings.autoResumeLimitedThreads ||
        (recovery?.autoResume === true && recovery.runId === run.usageLimitContinuationOfRunId);
      if (!resumes) return null;
      const stopped = yield* deps.projectionStore
        .hasRunInterruptRequest(thread.id, run.id)
        .pipe(
          Effect.mapError(
            (cause) => new OrchestratorProjectionError({ threadId: thread.id, cause }),
          ),
        );
      if (stopped) return null;
      const resetAt =
        failure.proxyRecoveryId !== undefined
          ? (failure.resetAt ?? null)
          : usageLimitRecoveryResetAt(run, runs, errorTurnItems);
      const resetMs = resetAt !== null ? Date.parse(resetAt) : Number.NaN;
      const hasFutureReset =
        Number.isFinite(resetMs) && resetMs > completedMs && nowMs - resetMs <= MAX_OVERDUE_ARM_MS;
      const hasProxyTarget =
        failure.proxyRecoveryId !== undefined ||
        (hasConfiguredCliproxySources(settings) &&
          isCliproxyRoutableDriver(driver) &&
          nowMs - completedMs <= MAX_OVERDUE_ARM_MS);
      if (!hasFutureReset && !hasProxyTarget) return null;
      return buildUsageLimitInfo({
        runId: run.id,
        resetAt,
        stoppedAtMs: completedMs,
        recovery: null,
        snoozedUntilMs:
          thread.snoozedUntil != null ? DateTime.toEpochMillis(thread.snoozedUntil) : null,
        nowMs,
        autoResumeEnabled: true,
        reason: failure.message,
        providerInstanceId: thread.providerInstanceId,
        model: run.modelSelection.model ?? thread.modelSelection.model,
        driver,
        proxyRecoveryId: failure.proxyRecoveryId ?? null,
      });
    },
  );

  // Runs inside dispatchMessageSend's span to guard against stale [failed] wakes for superseded limit failures.
  const filterSupersededUsageLimitDeliveryTasks = Effect.fnUntraced(function* <E>(input: {
    readonly command: Extract<OrchestrationV2ServerCommand, { readonly type: "message.dispatch" }>;
    readonly parentRun: OrchestrationV2Run;
    readonly delivery: OrchestrationV2DelegatedCompletionDelivery;
    readonly projection: OrchestrationV2ThreadProjection;
    readonly events: Ref.Ref<Array<OrchestrationV2DomainEvent>>;
    readonly emit: (
      events: Ref.Ref<Array<OrchestrationV2DomainEvent>>,
      command: OrchestrationV2ServerCommand,
    ) => <Event extends OrchestrationV2DomainEvent>(
      event: Omit<Event, "id">,
    ) => Effect.Effect<Event, E>;
  }) {
    let projection = input.projection;
    const activeTaskIds: Array<NodeId> = [];
    const supersededTasks: Array<{
      readonly task: OrchestrationV2Subagent;
      readonly nextStatus: "running" | "usage_limited";
      readonly usageLimit: OrchestrationV2UsageLimitInfo | null;
    }> = [];
    for (const taskId of input.delivery.taskIds) {
      const task = projection.subagents.find((candidate) => candidate.id === taskId);
      if (task?.origin === "app_owned" && task.childThreadId !== null) {
        if (task.status === "usage_limited") {
          supersededTasks.push({
            task,
            nextStatus: "usage_limited",
            usageLimit: task.usageLimit ?? null,
          });
          continue;
        }
        if (task.status === "failed") {
          const child = yield* deps.projectionStore
            .getThreadRecords(task.childThreadId, ["runs", "turnItems"], {
              turnItemTypes: ["error"],
              turnItemStatuses: ["failed"],
            })
            .pipe(Effect.option);
          if (Option.isSome(child)) {
            const childRuns =
              child.value.thread.forkedFrom?.type === "node" &&
              child.value.thread.forkedFrom.nodeId === task.id
                ? child.value.runs
                : child.value.runs.filter(
                    (run) =>
                      run.delegatedTaskId === task.id ||
                      (run.usageLimitContinuationOfRunId !== undefined &&
                        child.value.runs.some(
                          (prev) =>
                            prev.id === run.usageLimitContinuationOfRunId &&
                            prev.delegatedTaskId === task.id,
                        )),
                  );
            const latestChildRun = childRuns.toSorted((a, b) => b.ordinal - a.ordinal)[0];
            const hasActiveOrResumedRun =
              latestChildRun !== undefined &&
              (deps.delegatedTaskTerminalStatus(runOutcome(latestChildRun)) === null ||
                latestChildRun.usageLimitContinuationOfRunId !== undefined);
            const usageLimit =
              !hasActiveOrResumedRun && latestChildRun?.status === "failed"
                ? yield* childUsageLimitRecoveryState({
                    thread: child.value.thread,
                    runs: child.value.runs,
                    run: latestChildRun,
                    turnItems: child.value.turnItems,
                  }).pipe(Effect.orElseSucceed(() => null))
                : null;
            if (hasActiveOrResumedRun || usageLimit !== null) {
              supersededTasks.push({
                task,
                nextStatus: hasActiveOrResumedRun ? "running" : "usage_limited",
                usageLimit,
              });
              continue;
            }
          }
        }
      }
      activeTaskIds.push(taskId);
    }
    if (supersededTasks.length > 0) {
      const now = yield* DateTime.now;
      const emitEvent = input.emit(input.events, input.command);
      for (const { task: superseded, nextStatus, usageLimit } of supersededTasks) {
        const event = yield* emitEvent({
          type: "subagent.updated",
          threadId: input.command.threadId,
          ...(superseded.runId === null ? {} : { runId: superseded.runId }),
          nodeId: superseded.id,
          driver: superseded.driver,
          providerInstanceId: superseded.providerInstanceId,
          occurredAt: now,
          payload: {
            ...superseded,
            status: nextStatus,
            usageLimit,
            result: null,
            completedAt: null,
            completionDelivery: { state: "pending", observedByRunId: null },
            updatedAt: now,
          },
        });
        projection = applyToProjection(projection, event);
      }
      const nextDelivery =
        activeTaskIds.length === 0 ? null : { ...input.delivery, taskIds: activeTaskIds };
      const runEvent = yield* emitEvent({
        type: "run.updated",
        threadId: input.command.threadId,
        runId: input.parentRun.id,
        ...(input.parentRun.rootNodeId === null ? {} : { nodeId: input.parentRun.rootNodeId }),
        providerInstanceId: input.parentRun.providerInstanceId,
        occurredAt: now,
        payload: {
          ...input.parentRun,
          delegatedCompletion: {
            ...input.parentRun.delegatedCompletion!,
            delivery: nextDelivery,
          },
        },
      });
      projection = applyToProjection(projection, runEvent);
    }
    return {
      projection,
      activeTaskIds,
      abortDelivery: supersededTasks.length > 0 && activeTaskIds.length === 0,
    };
  });

  // Runs inside finalizeAppOwnedSubagentTask's span.
  const maybeWriteChildUsageLimitUpdate = Effect.fnUntraced(function* (input: {
    readonly childControls: {
      readonly thread: OrchestrationV2AppThread;
      readonly runs: ReadonlyArray<OrchestrationV2Run>;
    };
    readonly childRun: OrchestrationV2Run;
    readonly childTurnItems: ReadonlyArray<OrchestrationV2TurnItem>;
    readonly parentThreadId: ThreadId;
    readonly parentTask: {
      readonly nodes: ReadonlyArray<OrchestrationV2ExecutionNode>;
      readonly turnItems: ReadonlyArray<OrchestrationV2TurnItem>;
    };
    readonly task: OrchestrationV2Subagent;
  }) {
    const usageLimit = yield* childUsageLimitRecoveryState({
      thread: input.childControls.thread,
      runs: input.childControls.runs,
      run: input.childRun,
      turnItems: input.childTurnItems,
    }).pipe(Effect.orElseSucceed(() => null));
    if (usageLimit === null) return false;
    const { task, parentThreadId, parentTask, childRun } = input;
    if (
      task.status === "usage_limited" &&
      sameUsageLimitInfo(task.usageLimit, usageLimit) &&
      task.result === null &&
      task.completedAt === null
    ) {
      return true;
    }
    const now = yield* DateTime.now;
    const parentNode = parentTask.nodes.find((candidate) => candidate.id === task.id);
    const parentTurnItem = parentTask.turnItems.find(
      (candidate) => candidate.type === "subagent" && candidate.subagentId === task.id,
    );
    const usageLimitedEvents: ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">> = [
      {
        type: "subagent.updated",
        threadId: parentThreadId,
        ...(task.runId === null ? {} : { runId: task.runId }),
        nodeId: task.id,
        driver: task.driver,
        occurredAt: now,
        payload: {
          ...task,
          providerThreadId: childRun.providerThreadId,
          status: "usage_limited",
          usageLimit,
          result: null,
          completedAt: null,
          updatedAt: now,
        },
      },
      ...(parentNode === undefined
        ? []
        : [
            {
              type: "node.updated" as const,
              threadId: parentThreadId,
              ...(parentNode.runId === null ? {} : { runId: parentNode.runId }),
              nodeId: parentNode.id,
              driver: task.driver,
              occurredAt: now,
              payload: {
                ...parentNode,
                status: "usage_limited" as const,
                providerThreadId: childRun.providerThreadId,
                completedAt: null,
              },
            },
          ]),
      ...(parentTurnItem === undefined
        ? []
        : [
            {
              type: "turn-item.updated" as const,
              threadId: parentThreadId,
              ...(parentTurnItem.runId === null ? {} : { runId: parentTurnItem.runId }),
              ...(parentTurnItem.nodeId === null ? {} : { nodeId: parentTurnItem.nodeId }),
              driver: task.driver,
              occurredAt: now,
              payload: {
                ...parentTurnItem,
                status: "usage_limited" as const,
                usageLimit,
                result: null,
                completedAt: null,
                updatedAt: now,
              },
            },
          ]),
    ];
    yield* deps.writeSystemEvents(usageLimitedEvents);
    return true;
  });

  const delegatedTaskUsageLimit = Effect.fn("Orchestrator.delegatedTaskUsageLimit")(
    function* (childThreadId: ThreadId, taskId?: NodeId) {
      const child = yield* deps.projectionStore.getThreadRecords(
        childThreadId,
        ["runs", "messages", "subagents", "providerThreads", "turnItems"],
        {
          messageRoles: ["user"],
          turnItemTypes: ["error"],
          turnItemStatuses: ["failed"],
        },
      );
      const { limitedRunIds, subagents } = yield* deps.readDelegatedWaitState(childThreadId, child);
      const childWithSubagents = { ...child, subagents };
      const run =
        taskId !== undefined
          ? delegatedTaskResultRun(
              delegatedTaskRuns(childWithSubagents, taskId),
              child.messages,
              limitedRunIds,
            )
          : delegatedTaskProgress(childWithSubagents, { limitedRunIds }).resultRun;
      if (run?.status !== "failed") return null;
      return yield* childUsageLimitRecoveryState({
        thread: child.thread,
        runs: child.runs,
        run,
        turnItems: child.turnItems,
      });
    },
    (effect, childThreadId) =>
      effect.pipe(
        Effect.mapError(
          (cause) => new OrchestratorProjectionError({ threadId: childThreadId, cause }),
        ),
      ),
  );

  const updateLimitRecoveryEta = Effect.fn("OrchestratorV2.updateLimitRecoveryEta")(
    function (input: {
      readonly commandId: CommandId;
      readonly threadId: ThreadId;
      readonly runId: RunId;
      readonly resetAt: IsoDateTime | null;
      readonly source: OrchestrationV2UsageLimitSource;
      readonly budgetBucket?: string | null | undefined;
    }): Effect.Effect<void, OrchestratorV2Error> {
      return deps.threadDispatch.withLock(
        input.threadId,
        Effect.gen(function* () {
          const thread = yield* deps.projectionStore
            .getThread(input.threadId)
            .pipe(
              Effect.mapError(
                (cause) => new OrchestratorProjectionError({ threadId: input.threadId, cause }),
              ),
            );
          const existing = thread.limitRecovery;
          if (existing?.runId !== input.runId || !existing.autoResume) return;
          if (
            existing.resetAt === input.resetAt &&
            existing.source === input.source &&
            (input.budgetBucket === undefined ||
              (existing.budgetBucket ?? null) === input.budgetBucket)
          ) {
            return;
          }
          const now = yield* DateTime.now;
          const nowMs = DateTime.toEpochMillis(now);
          const keepsManualSnooze =
            thread.snoozedUntil != null &&
            input.resetAt !== null &&
            DateTime.toEpochMillis(thread.snoozedUntil) > Date.parse(input.resetAt) &&
            !(
              existing.snooze === true &&
              existing.resetAt !== null &&
              DateTime.toEpochMillis(thread.snoozedUntil) === Date.parse(existing.resetAt)
            );
          const snooze =
            !keepsManualSnooze &&
            existing.snooze === true &&
            input.resetAt !== null &&
            Date.parse(input.resetAt) > nowMs;
          let command: Extract<OrchestrationV2ServerCommand, { type: "thread.metadata.update" }> & {
            readonly automaticLimitRecovery?: true;
          } = {
            type: "thread.metadata.update",
            commandId: input.commandId,
            threadId: input.threadId,
            automaticLimitRecovery: true,
            limitRecovery: {
              runId: input.runId,
              resetAt: input.resetAt,
              source: input.source,
              ...(existing.proxyRecoveryId ? { proxyRecoveryId: existing.proxyRecoveryId } : {}),
              ...(input.budgetBucket !== undefined
                ? { budgetBucket: input.budgetBucket }
                : existing.budgetBucket !== undefined
                  ? { budgetBucket: existing.budgetBucket }
                  : {}),
              autoResume: true,
              snooze,
            },
          };
          const receipt = yield* deps.commandReceipts
            .getByCommandId(command.commandId)
            .pipe(deps.mapDispatchError(command));
          if (Option.isSome(receipt)) {
            command = {
              ...command,
              commandId: yield* deps.idAllocator.allocate
                .command({ fixtureName: "usage-limit-recovery", commandName: "eta-update" })
                .pipe(deps.mapDispatchError(command)),
            };
          }
          yield* deps.dispatchWithReceiptEffect(command);
        }),
      );
    },
  );

  return {
    childUsageLimitRecoveryState,
    filterSupersededUsageLimitDeliveryTasks,
    maybeWriteChildUsageLimitUpdate,
    delegatedTaskUsageLimit,
    updateLimitRecoveryEta,
  };
};
