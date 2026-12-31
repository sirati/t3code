import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  AgentCityError,
  type ForkLoopRunInput,
  MailboxMessageId,
  type MailboxSendInput,
  PostboxId,
  type ThreadForkHandoffInput,
} from "@t3tools/contracts/agentCity";
import {
  ContextTransferId,
  EnvironmentId,
  IsoDateTime,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as AgentCityService from "../agentCity/AgentCityService.ts";
import * as ThreadCompactService from "../agentCity/ThreadCompactService.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ThreadIssueService from "../orchestration-v2/ThreadIssueService.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import WorkflowsMigration from "../persistence/Migrations/110_Workflows.ts";
import WorkflowSkippedRunsMigration from "../persistence/Migrations/113_WorkflowSkippedRuns.ts";
import WorkflowRunTagsMigration from "../persistence/Migrations/115_WorkflowRunTags.ts";
import WorkflowMailSenderMigration from "../persistence/Migrations/117_WorkflowMailSender.ts";
import WorkflowPoolsMigration from "../persistence/Migrations/118_WorkflowPools.ts";
import WorkflowRunSubjectMigration from "../persistence/Migrations/119_WorkflowRunSubject.ts";
import WorkflowOpenedRunReceiptsMigration from "../persistence/Migrations/122_WorkflowOpenedRunReceipts.ts";
import WorkflowRunTagIndexMigration from "../persistence/Migrations/123_WorkflowRunTagIndex.ts";
import WorkflowRunResultPreviewsMigration from "../persistence/Migrations/131_WorkflowRunResultPreviews.ts";
import WorkflowStepMessageMigration from "../persistence/Migrations/182_WorkflowStepMessage.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { workflow } from "./workflow.ts";
import { fork, forkLoop, postbox } from "./workflowAgentCity.ts";
import { WorkflowAgentError, WorkflowAgents } from "./WorkflowAgents.ts";
import * as WorkflowAgentThreads from "./WorkflowAgentThreads.ts";
import * as WorkflowEngine from "./WorkflowEngine.ts";
import { unavailable, WorkflowForge } from "./WorkflowForge.ts";
import * as Workflows from "./Workflows.ts";

describe("workflowAgentCity busy fork modes", () => {
  it.live(
    "workflow DSL fork, forkLoop, and postbox forward busyForkStrategy and busyForkPolicy to WorkflowAgents",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-wf-busy-fork-" });
        const database = NodeSqliteClient.layer({ filename: path.join(dir, "state.sqlite") });
        yield* Effect.provide(
          Effect.andThen(WorkflowsMigration, WorkflowSkippedRunsMigration).pipe(
            Effect.andThen(WorkflowRunTagsMigration),
            Effect.andThen(WorkflowMailSenderMigration),
            Effect.andThen(WorkflowPoolsMigration),
            Effect.andThen(WorkflowRunSubjectMigration),
            Effect.andThen(WorkflowOpenedRunReceiptsMigration),
            Effect.andThen(WorkflowRunTagIndexMigration),
            Effect.andThen(WorkflowRunResultPreviewsMigration),
            Effect.andThen(WorkflowStepMessageMigration),
          ),
          database,
        );

        const forkCalls: Array<Record<string, unknown>> = [];
        const loopCalls: Array<Record<string, unknown>> = [];
        const postboxCalls: Array<Record<string, unknown>> = [];

        const notCalled = (op: string) =>
          Effect.fail(new WorkflowAgentError({ reason: `${op} was not expected in this test.` }));

        const agents = WorkflowAgents.of({
          start: () => notCalled("start"),
          result: () => notCalled("result"),
          interrupt: () => Effect.succeed("ended"),
          fork: (input) =>
            Effect.sync(() => {
              forkCalls.push(input as unknown as Record<string, unknown>);
              return { threadId: "thread:forked-1", compacted: false };
            }),
          forkLoop: (input) =>
            Effect.sync(() => {
              loopCalls.push(input as unknown as Record<string, unknown>);
              return {
                baseThreadId: input.baseThreadId,
                forkThreadId: "thread:loop-1",
                taskReply: "Checked.",
                hasNewInfo: false,
                appendedNote: null,
              };
            }),
          postbox: (input) =>
            Effect.sync(() => {
              postboxCalls.push(input as unknown as Record<string, unknown>);
              return {
                messageId: "msg:1",
                delivered: true,
                triageAction: "escalate",
                triageSummary: "Escalated.",
              };
            }),
        });

        const busyForkWorkflow = workflow(
          "busy-fork-modes",
          {
            version: 1,
            payload: Schema.Struct({ source: Schema.String }),
            returns: Schema.String,
          },
          ({ source }) =>
            Effect.gen(function* () {
              const forked = yield* fork("fork-yield", {
                from: source,
                role: "reviewer",
                busyForkStrategy: "yield_current_turn",
                busyForkPolicy: { maxNewTokensForDirectFork: 2_000 },
              });
              yield* forkLoop("loop-last", {
                baseThread: forked.thread,
                brief: "Check status without interrupting.",
                busyForkStrategy: "last_completed_turn",
                busyForkPolicy: { maxActiveTurnAgeMsForDirectFork: 900_000 },
              });
              yield* postbox("postbox-auto", {
                to: source,
                body: "Needs escalation check.",
                busyForkStrategy: "auto",
                busyForkPolicy: { maxNewTokensForDirectFork: 6_000 },
              });
              return forked.thread.threadId;
            }),
        );

        const engineLayer = WorkflowEngine.layer([busyForkWorkflow]).pipe(
          Layer.provide(Layer.succeed(WorkflowAgents, agents)),
          Layer.provide(Layer.succeed(WorkflowForge, unavailable)),
          Layer.provide(database),
          Layer.provide(NodeCrypto.layer),
        );

        yield* Effect.gen(function* () {
          const workflows = yield* Workflows.Workflows;
          const run = yield* workflows.start(
            "busy-fork-modes",
            { source: "thread:main-1" },
            { idempotencyKey: "k1" },
          );
          const done = yield* workflows.waitFor(run.runId, (r) => r.status === "completed");
          expect(done.result).toBe("thread:forked-1");
        }).pipe(Effect.provide(engineLayer));

        expect(forkCalls).toEqual([
          expect.objectContaining({
            sourceThreadId: "thread:main-1",
            role: "reviewer",
            busyForkStrategy: "yield_current_turn",
            busyForkPolicy: { maxNewTokensForDirectFork: 2_000 },
          }),
        ]);
        expect(loopCalls).toEqual([
          expect.objectContaining({
            baseThreadId: "thread:forked-1",
            taskPrompt: "Check status without interrupting.",
            busyForkStrategy: "last_completed_turn",
            busyForkPolicy: { maxActiveTurnAgeMsForDirectFork: 900_000 },
          }),
        ]);
        expect(postboxCalls).toEqual([
          expect.objectContaining({
            toThreadId: "thread:main-1",
            body: "Needs escalation check.",
            busyForkStrategy: "auto",
            busyForkPolicy: { maxNewTokensForDirectFork: 6_000 },
          }),
        ]);
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "WorkflowAgentThreads forwards busyForkStrategy and busyForkPolicy to ThreadCompactService and AgentCityService",
    () =>
      Effect.gen(function* () {
        const handoffCalls: Array<ThreadForkHandoffInput> = [];
        const loopCalls: Array<ForkLoopRunInput> = [];
        const postboxCalls: Array<MailboxSendInput> = [];

        const layer = WorkflowAgentThreads.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(ThreadManagement.ThreadManagementService, {} as never),
              Layer.succeed(ThreadLaunch.ThreadLaunchService, {} as never),
              Layer.succeed(ProjectService.ProjectService, {} as never),
              Layer.succeed(ProviderRegistry.ProviderRegistry, {} as never),
              Layer.succeed(ServerSettings.ServerSettingsService, {} as never),
              Layer.succeed(PeerLinks.PeerLinks, {} as never),
              Layer.succeed(PeerMcpClient.PeerMcpClient, {} as never),
              Layer.succeed(WorkflowForge, {} as never),
              Layer.succeed(ThreadIssueService.ThreadIssueService, {} as never),
              Layer.succeed(ServerEnvironment.ServerEnvironment, {
                getEnvironmentId: Effect.succeed(EnvironmentId.make("env:local")),
              } as never),
              Layer.succeed(ThreadCompactService.ThreadCompactService, {
                compactThread: () =>
                  Effect.fail(
                    new AgentCityError({
                      code: "internal",
                      message: "compactThread was not expected in this test.",
                    }),
                  ),
                forkWithHandoff: (input) =>
                  Effect.sync(() => {
                    handoffCalls.push(input);
                    return {
                      sourceThreadId: input.sourceThreadId,
                      targetThreadId: ThreadId.make("thread:handoff-out"),
                      transferId: ContextTransferId.make("tr:1"),
                      compacted: false,
                    };
                  }),
                runForkLoop: (input) =>
                  Effect.sync(() => {
                    loopCalls.push(input);
                    return {
                      baseThreadId: input.baseThreadId,
                      forkThreadId: ThreadId.make("thread:loop-out"),
                      taskReply: "OK",
                      hasNewInfo: false,
                      appendedNote: null,
                    };
                  }),
              }),
              Layer.succeed(AgentCityService.AgentCityService, {
                sendThroughPostbox: (input: MailboxSendInput) =>
                  Effect.sync(() => {
                    postboxCalls.push(input);
                    return {
                      message: {
                        id: MailboxMessageId.make("msg:1"),
                        postboxId: PostboxId.make("pb:1"),
                        cityId: null,
                        fromThreadId: null,
                        toThreadId: input.toThreadId,
                        subject: null,
                        rawBody: input.body,
                        triageAction: "forward",
                        triageSummary: "Forwarded",
                        triageReason: "OK",
                        deliveredAt: IsoDateTime.make("2026-12-23T10:00:00.000Z"),
                        deliveredRunId: null,
                        createdAt: IsoDateTime.make("2026-12-23T10:00:00.000Z"),
                      },
                      delivered: true,
                    };
                  }),
              } as unknown as AgentCityService.AgentCityService["Service"]),
              NodeCrypto.layer,
            ),
          ),
        );

        yield* Effect.gen(function* () {
          const agents = yield* WorkflowAgents;
          yield* agents.fork!({
            sourceThreadId: "thread:src-1",
            busyForkStrategy: "yield_current_turn",
            busyForkPolicy: { maxNewTokensForDirectFork: 1_500 },
          });
          yield* agents.forkLoop!({
            baseThreadId: "thread:src-1",
            taskPrompt: "Check CI",
            busyForkStrategy: "last_completed_turn",
            busyForkPolicy: { maxActiveTurnAgeMsForDirectFork: 300_000 },
          });
          yield* agents.postbox!({
            toThreadId: "thread:src-1",
            body: "Ping",
            busyForkStrategy: "auto",
            busyForkPolicy: { defaultStrategy: "yield_current_turn" },
          });
        }).pipe(Effect.provide(layer));

        expect(handoffCalls).toEqual([
          expect.objectContaining({
            sourceThreadId: ThreadId.make("thread:src-1"),
            busyForkStrategy: "yield_current_turn",
            busyForkPolicy: { maxNewTokensForDirectFork: 1_500 },
          }),
        ]);
        expect(loopCalls).toEqual([
          expect.objectContaining({
            baseThreadId: ThreadId.make("thread:src-1"),
            busyForkStrategy: "last_completed_turn",
            busyForkPolicy: { maxActiveTurnAgeMsForDirectFork: 300_000 },
          }),
        ]);
        expect(postboxCalls).toEqual([
          expect.objectContaining({
            toThreadId: ThreadId.make("thread:src-1"),
            busyForkStrategy: "auto",
            busyForkPolicy: { defaultStrategy: "yield_current_turn" },
          }),
        ]);
      }),
  );
});
