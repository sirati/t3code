import { CommandId, type PlanId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2PlanArtifact,
  OrchestrationV2PlanStep,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import {
  OrchestratorDispatchError,
  OrchestratorProjectionError,
  type OrchestratorV2Error,
} from "./Orchestrator.ts";
import type { ProjectionStoreV2 } from "./ProjectionStore.ts";
import type { ProviderAdapterRegistryV2 } from "./ProviderAdapterRegistry.ts";
import type * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

export interface OrchestratorTaskListDeps<WriteError> {
  readonly threadDispatch: ThreadCommandExecutor.ThreadCommandExecutor["Service"];
  readonly projectionStore: ProjectionStoreV2["Service"];
  readonly providerAdapters: ProviderAdapterRegistryV2["Service"];
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly writeSystemEvents: (
    events: ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">>,
  ) => Effect.Effect<void, WriteError>;
}

export const makeUpdateThreadTaskList = <WriteError>(deps: OrchestratorTaskListDeps<WriteError>) =>
  Effect.fn("OrchestratorV2.updateThreadTaskList")(function (input: {
    readonly threadId: ThreadId;
    readonly steps: ReadonlyArray<{
      readonly id?: string | undefined;
      readonly text: string;
      readonly status: OrchestrationV2PlanStep["status"];
    }>;
    readonly explanation?: string | undefined;
  }): Effect.Effect<
    {
      readonly planId: PlanId;
      readonly steps: ReadonlyArray<OrchestrationV2PlanStep>;
      readonly status: "active" | "completed";
    },
    OrchestratorV2Error
  > {
    return deps.threadDispatch.withLock(
      input.threadId,
      Effect.gen(function* () {
        const mapError = (cause: unknown) =>
          new OrchestratorProjectionError({ threadId: input.threadId, cause });
        const records = yield* deps.projectionStore
          .getThreadRecords(input.threadId, ["runs", "plans", "providerThreads"])
          .pipe(Effect.mapError(mapError));
        if (records.thread.deletedAt !== null) {
          return yield* new OrchestratorDispatchError({
            commandId: CommandId.make(`system:task-list:${input.threadId}`),
            commandType: "thread.task_list.update",
            cause: `Thread ${input.threadId} was deleted.`,
          });
        }
        const nonRolledBack = records.runs.filter((run) => run.status !== "rolled_back");
        const latestRun = latestExecutedRun(nonRolledBack) ?? nonRolledBack.at(-1) ?? null;
        if (latestRun === null) {
          return yield* new OrchestratorDispatchError({
            commandId: CommandId.make(`system:task-list:${input.threadId}`),
            commandType: "thread.task_list.update",
            cause: `Thread ${input.threadId} has no run to attach a task list to.`,
          });
        }
        const usedStepIds = new Set<string>();
        const normalizedSteps: Array<OrchestrationV2PlanStep> = [];
        for (let index = 0; index < input.steps.length; index += 1) {
          const rawStep = input.steps[index]!;
          const text = rawStep.text.trim();
          if (text.length === 0) continue;
          let stepId = rawStep.id?.trim() || `step-${index + 1}`;
          while (usedStepIds.has(stepId)) {
            stepId = `${stepId}-${index + 1}`;
          }
          usedStepIds.add(stepId);
          normalizedSteps.push({
            id: stepId,
            text,
            status: rawStep.status,
          });
        }
        if (normalizedSteps.length === 0) {
          return yield* new OrchestratorDispatchError({
            commandId: CommandId.make(`system:task-list:${input.threadId}`),
            commandType: "thread.task_list.update",
            cause: "Task list requires at least one non-empty step.",
          });
        }
        const activeTodoLists = records.plans.filter(
          (plan): plan is Extract<OrchestrationV2PlanArtifact, { readonly kind: "todo_list" }> =>
            plan.kind === "todo_list" && plan.status !== "superseded",
        );
        const existingForRun = activeTodoLists.findLast((plan) => plan.runId === latestRun.id);
        const nodeId = existingForRun?.nodeId ?? latestRun.rootNodeId;
        if (nodeId === null) {
          return yield* new OrchestratorDispatchError({
            commandId: CommandId.make(`system:task-list:${input.threadId}`),
            commandType: "thread.task_list.update",
            cause: `Thread ${input.threadId} run ${latestRun.id} has no root node to attach a task list to.`,
          });
        }
        const driver =
          records.providerThreads.find((pt) => pt.id === latestRun.providerThreadId)?.driver ??
          records.providerThreads.at(-1)?.driver ??
          (yield* deps.providerAdapters.get(latestRun.providerInstanceId).pipe(
            Effect.map((adapter) => adapter.driver),
            Effect.orElseSucceed(() => ProviderDriverKind.make("codex")),
          ));
        const planId =
          existingForRun?.id ??
          (yield* deps.idAllocator.allocate
            .plan({
              threadId: input.threadId,
              runId: latestRun.id,
              driver,
            })
            .pipe(Effect.mapError(mapError)));
        const now = yield* DateTime.now;
        const nextStatus: "active" | "completed" = normalizedSteps.every(
          (step) => step.status === "completed",
        )
          ? "completed"
          : "active";
        const nextPlan: Extract<OrchestrationV2PlanArtifact, { readonly kind: "todo_list" }> = {
          id: planId,
          threadId: input.threadId,
          runId: latestRun.id,
          nodeId,
          kind: "todo_list",
          status: nextStatus,
          steps: normalizedSteps,
          ...(input.explanation === undefined ? {} : { explanation: input.explanation }),
          reportedByRunId: latestRun.id,
        };
        const eventsToWrite: Array<Omit<OrchestrationV2DomainEvent, "id">> = [];
        for (const previous of activeTodoLists) {
          if (previous.id === planId) continue;
          eventsToWrite.push({
            type: "plan.updated",
            threadId: input.threadId,
            ...(previous.runId === null ? {} : { runId: previous.runId }),
            nodeId: previous.nodeId,
            providerInstanceId: latestRun.providerInstanceId,
            occurredAt: now,
            payload: { ...previous, status: "superseded" },
          });
        }
        eventsToWrite.push({
          type: "plan.updated",
          threadId: input.threadId,
          runId: latestRun.id,
          nodeId: nextPlan.nodeId,
          providerInstanceId: latestRun.providerInstanceId,
          occurredAt: now,
          payload: nextPlan,
        });
        yield* deps.writeSystemEvents(eventsToWrite).pipe(Effect.mapError(mapError));
        return {
          planId,
          steps: normalizedSteps,
          status: nextStatus,
        };
      }),
    );
  });
