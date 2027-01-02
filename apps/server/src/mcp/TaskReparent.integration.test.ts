import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  IsoDateTime,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpTaskReparentResult } from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as McpSchema from "effect/ai/McpSchema";
import * as McpServer from "effect/ai/McpServer";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { ClaudeProviderCapabilities } from "../orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as DelegatedTaskQuestionReactor from "../orchestration-v2/DelegatedTaskQuestionReactor.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import * as WorkspaceProfileStore from "../workspaceProfiles/WorkspaceProfileStore.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";

const driver = ProviderDriverKind.make("claudeAgent");
const instanceId = ProviderInstanceId.make("claudeAgent");
const model = "claude-test";
const modelSelection = { instanceId, model };
const testCapabilities = {
  ...ClaudeProviderCapabilities,
  turns: {
    ...ClaudeProviderCapabilities.turns,
    supportsActiveSteering: false,
  },
};
const decodeReparentResult = Schema.decodeUnknownEffect(OrchestratorMcpTaskReparentResult);

const providerSnapshot: ServerProvider = {
  instanceId,
  driver,
  enabled: true,
  installed: true,
  version: "test",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-06-17T00:00:00.000Z",
  models: [{ slug: model, name: model, isCustom: false, capabilities: null }],
  slashCommands: [],
  skills: [],
};

const mcpClient = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "task-reparent-test", version: "1.0.0" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "task-reparent-test", version: "1.0.0" },
  },
  getClient: Effect.die("unused"),
});

type StartedTurn = {
  readonly turn: ProviderAdapter.ProviderAdapterTurnInput;
  readonly events: Queue.Queue<ProviderAdapter.ProviderAdapterEvent>;
  readonly providerTurnId: ProviderTurnId;
};

const makeAdapter = (
  cwd: string,
  turns: Array<StartedTurn>,
  interruptedThreads: Array<ThreadId>,
) => {
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(testCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (input) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        return {
          instanceId,
          driver,
          providerSessionId: input.providerSessionId,
          providerSession: {
            id: input.providerSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "ready",
            cwd,
            model,
            capabilities: testCapabilities,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.fromQueue(events),
          ensureThread: ({ threadId }) =>
            Effect.succeed({
              id: ProviderThreadId.make(`provider-thread:${threadId}`),
              driver,
              providerInstanceId: instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: threadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId: `native:${threadId}`, strength: "strong" },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            }),
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          startTurn: (turn) =>
            Effect.gen(function* () {
              const turnNow = yield* DateTime.now;
              const providerTurnId = ProviderTurnId.make(`provider-turn:${turn.attemptId}`);
              turns.push({ turn, events, providerTurnId });
              yield* Queue.offer(events, {
                type: "provider_turn.updated",
                driver,
                providerTurn: {
                  id: providerTurnId,
                  providerThreadId: turn.providerThread.id,
                  nodeId: turn.rootNodeId,
                  runAttemptId: turn.attemptId,
                  nativeTurnRef: null,
                  ordinal: turn.providerTurnOrdinal,
                  status: "running",
                  startedAt: turnNow,
                  completedAt: null,
                },
              });
            }),
          steerTurn: () => Effect.void,
          interruptTurn: ({ providerThread }) =>
            Effect.sync(() => {
              if (providerThread.appThreadId !== null) {
                interruptedThreads.push(providerThread.appThreadId);
              }
            }),
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: () => Effect.die("unused"),
        };
      }),
  };
  return adapter;
};

const makeTestLayer = (
  adapter: ProviderAdapter.ProviderAdapter["Service"],
  _options?: { readonly runContinuationWorker?: boolean },
) => {
  const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
  const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
  const layerConfig = ServerConfig.layerTest(process.cwd(), {
    prefix: "t3-task-reparent-",
  }).pipe(Layer.provide(NodeServices.layer));
  const layerSettings = ServerSettings.layerTest();
  const environmentId = EnvironmentId.make("environment:task-reparent");
  const layerEnvironment = Layer.succeed(
    ServerEnvironment.ServerEnvironment,
    ServerEnvironment.ServerEnvironment.of({
      getEnvironmentId: Effect.succeed(environmentId),
      getDescriptor: Effect.succeed(descriptorOf(environmentId, "Task Reparent")),
    }),
  );
  const layerEnvironmentIdentity = Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
    getEnvironmentId: Effect.succeed(environmentId),
  });
  const layerWorkspaceProfileStore = WorkspaceProfileStore.layer.pipe(Layer.provide(layerDatabase));
  const layerWorkspaceProfileService = WorkspaceProfileService.layer.pipe(
    Layer.provide(layerWorkspaceProfileStore),
    Layer.provide(layerSettings),
    Layer.provide(layerEnvironmentIdentity),
  );
  const layerSecrets = ServerSecretStore.layer.pipe(
    Layer.provideMerge(layerConfig),
    Layer.provide(layerNode),
  );
  const layerAdapters = ProviderAdapterRegistry.layerSingle(adapter).pipe(
    Layer.provide(McpProviderSessions.layer),
  );
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: "task-reparent-integration" },
    layerAdapters,
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
    },
  );
  const layerProjectionStore = ProjectionStore.layer.pipe(
    Layer.provide(layerDatabase),
    Layer.provide(NodeCrypto.layer),
  );
  const layerReceiptStore = CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase));
  const layerThreadManagement = ThreadManagementService.layer.pipe(
    Layer.provideMerge(layerReceiptStore),
    Layer.provideMerge(layerProjectionStore),
    Layer.provideMerge(Layer.merge(layerOrchestrator, layerSettings)),
    Layer.provideMerge(layerDatabase),
  );
  const layerPeers = PeerMcpClient.layer.pipe(
    Layer.provideMerge(PeerLinks.layer),
    Layer.provide(FetchHttpClient.layer),
  );
  const layerSupport = McpToolkitSupport.layerMcpToolkitSupport.pipe(
    Layer.provideMerge(layerPeers),
    Layer.provideMerge(layerEnvironment),
    Layer.provideMerge(layerSecrets),
    Layer.provideMerge(layerThreadManagement),
    Layer.provide(FetchHttpClient.layer),
    Layer.provideMerge(layerNode),
  );
  const layerQuestionReactor = DelegatedTaskQuestionReactor.layer.pipe(
    Layer.provide(layerThreadManagement),
  );
  const layerProviderRegistry = ProviderRegistryMock.layer([providerSnapshot]);

  return Layer.mergeAll(
    McpHttpServer.layerOrchestratorToolkit.pipe(
      Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    ),
    OrchestratorMcpService.layer,
    layerQuestionReactor,
  ).pipe(
    Layer.provide(layerAdapters),
    Layer.provide(layerProviderRegistry),
    Layer.provideMerge(layerWorkspaceProfileService),
    Layer.provideMerge(layerWorkspaceProfileStore),
    Layer.provideMerge(layerSupport),
  );
};

const scopeFor = (threadId: ThreadId): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment:task-reparent"),
  requestNamespace: `provider-session:${threadId}`,
  afterResponseSent: (work) => work,
  thread: {
    threadId,
    providerSessionId: `provider-session:${threadId}`,
    providerInstanceId: instanceId,
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
});

const completeTurn = (started: StartedTurn, assistantText: string) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    yield* Queue.offer(started.events, {
      type: "message.updated",
      driver,
      message: {
        id: MessageId.make(`message:assistant:${started.turn.attemptId}`),
        threadId: started.turn.threadId,
        runId: started.turn.runId,
        nodeId: started.turn.rootNodeId,
        role: "assistant",
        text: assistantText,
        attachments: [],
        streaming: false,
        createdBy: "agent",
        creationSource: "provider",
        createdAt: now,
        updatedAt: now,
      },
    });
    yield* Queue.offer(started.events, {
      type: "provider_turn.updated",
      driver,
      providerTurn: {
        id: started.providerTurnId,
        providerThreadId: started.turn.providerThread.id,
        nodeId: started.turn.rootNodeId,
        runAttemptId: started.turn.attemptId,
        nativeTurnRef: null,
        ordinal: started.turn.providerTurnOrdinal,
        status: "completed",
        startedAt: now,
        completedAt: now,
      },
    });
    yield* Queue.offer(started.events, {
      type: "turn.terminal",
      driver,
      providerThreadId: started.turn.providerThread.id,
      providerTurnId: started.providerTurnId,
      runOrdinal: started.turn.runOrdinal,
      status: "completed",
      failure: null,
      threadDisposition: "reusable",
    });
  });

const waitForDomainEvent = (
  orchestrator: Orchestrator.OrchestratorV2Shape,
  predicate: (event: OrchestrationV2DomainEvent) => boolean,
) =>
  orchestrator.streamDomainEvents.pipe(
    Stream.filter(predicate),
    Stream.take(1),
    Stream.runDrain,
    Effect.forkScoped,
  );

describe("task_reparent integration", () => {
  it.live(
    "Scenario 1: main thread moves noisy subagent A under handler subagent B, routing questions, completion wakes, follow-ups, and stop cascades to B",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("task-reparent-scenario-1");
        const turns: Array<StartedTurn> = [];
        const interruptedThreads: Array<ThreadId> = [];
        const adapter = makeAdapter(cwd, turns, interruptedThreads);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const threadManagement = yield* ThreadManagementService.ThreadManagementService;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const mcpServer = yield* McpServer.McpServer;
          const mcpService = yield* OrchestratorMcpService.OrchestratorMcpService;
          const questionReactor = yield* DelegatedTaskQuestionReactor.DelegatedTaskQuestionReactor;
          const projectId = ProjectId.make("project:reparent-1");
          const mainThreadId = ThreadId.make("thread:main-1");

          const invokeMcp = (
            name: string,
            args: Record<string, unknown>,
            callerThreadId: ThreadId,
          ) =>
            mcpServer
              .callTool({ name, arguments: args })
              .pipe(
                Effect.provideService(
                  McpInvocationContext.McpInvocationContext,
                  scopeFor(callerThreadId),
                ),
                Effect.provideService(McpSchema.McpServerClient, mcpClient),
              );

          // 1. Start main thread M.
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create-main-1"),
            threadId: mainThreadId,
            projectId,
            title: "Main thread",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const mainRunning = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === mainThreadId &&
              event.type === "provider-turn.updated" &&
              event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:start-main-1"),
            threadId: mainThreadId,
            messageId: MessageId.make("msg:main-1"),
            text: "Delegate A and B, then hand A to B.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(mainRunning);

          const mainRun = (yield* orchestrator.getThreadProjection(mainThreadId)).runs[0]!;

          // 2. Delegate noisy subagent A and handler subagent B from M.
          const aRunning = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId !== mainThreadId &&
              event.type === "provider-turn.updated" &&
              event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "delegated_task.request",
            commandId: CommandId.make("cmd:delegate-a"),
            parentThreadId: mainThreadId,
            parentRunId: mainRun.id,
            parentNodeId: mainRun.rootNodeId!,
            task: "Noisy worker A",
            title: "Noisy worker A",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          yield* Fiber.join(aRunning);

          const taskA = (yield* orchestrator.getThreadProjection(mainThreadId)).subagents[0]!;
          const threadA = taskA.childThreadId!;

          const bRunning = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId !== mainThreadId &&
              event.threadId !== threadA &&
              event.type === "provider-turn.updated" &&
              event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "delegated_task.request",
            commandId: CommandId.make("cmd:delegate-b"),
            parentThreadId: mainThreadId,
            parentRunId: mainRun.id,
            parentNodeId: mainRun.rootNodeId!,
            task: "Handler subagent B",
            title: "Handler subagent B",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          yield* Fiber.join(bRunning);

          const mainProjectionBefore = yield* orchestrator.getThreadProjection(mainThreadId);
          const taskB = mainProjectionBefore.subagents.find((s) => s.id !== taskA.id)!;
          const threadB = taskB.childThreadId!;

          // Record a paired delegate_task dynamic_tool item on M for taskA, plus a pending user_input
          // question on A that queues a question wake on M.
          const now = yield* DateTime.now;
          const delegateToolItemId = TurnItemId.make("item:delegate-tool-a");
          yield* eventSink.write({
            events: [
              {
                id: EventId.make("event:delegate-tool-a"),
                type: "turn-item.updated",
                threadId: mainThreadId,
                runId: mainRun.id,
                nodeId: mainRun.rootNodeId!,
                providerInstanceId: instanceId,
                occurredAt: now,
                payload: {
                  id: delegateToolItemId,
                  threadId: mainThreadId,
                  runId: mainRun.id,
                  nodeId: mainRun.rootNodeId!,
                  providerThreadId: mainRun.providerThreadId,
                  providerTurnId: mainProjectionBefore.providerTurns[0]?.id ?? null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 5,
                  status: "completed",
                  title: "delegate_task",
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                  type: "dynamic_tool",
                  toolName: "mcp__t3-code__delegate_task",
                  input: { task: "Noisy worker A" },
                  output: { taskId: taskA.id, childThreadId: threadA },
                },
              },
            ],
          });

          const aProjectionBefore = yield* orchestrator.getThreadProjection(threadA);
          const aRun = aProjectionBefore.runs[0]!;
          const questionRequestId = RuntimeRequestId.make("req:a-question-1");
          const questionEvent: OrchestrationV2DomainEvent = {
            id: EventId.make("event:a-question-1"),
            type: "runtime-request.updated",
            threadId: threadA,
            runId: aRun.id,
            nodeId: aRun.rootNodeId!,
            providerInstanceId: instanceId,
            occurredAt: now,
            payload: {
              id: questionRequestId,
              nodeId: aRun.rootNodeId!,
              providerTurnId: aProjectionBefore.providerTurns[0]?.id ?? null,
              nativeRequestRef: null,
              kind: "user_input",
              status: "pending",
              responseCapability: {
                type: "live",
                providerSessionId: ProviderSessionId.make(`provider-session:${threadA}`),
              },
              createdAt: now,
              resolvedAt: null,
            },
          };
          yield* eventSink.write({ events: [questionEvent] });
          yield* questionReactor.handle(questionEvent);

          const mainAfterQuestion = yield* orchestrator.getThreadProjection(mainThreadId);
          const mainQueuedBefore = mainAfterQuestion.runs.find(
            (run) =>
              run.status === "queued" &&
              run.userMessageId ===
                MessageId.make(
                  `message:delegated-task-question:${mainThreadId}:${questionRequestId}`,
                ),
          );
          assert.isDefined(
            mainQueuedBefore,
            `M should have a queued question wake before reparent; runs=${JSON.stringify(mainAfterQuestion.runs.map((r) => ({ id: r.id, status: r.status, msg: r.userMessageId })))} messages=${JSON.stringify(mainAfterQuestion.messages.map((m) => m.id))}`,
          );

          // 3. M calls task_reparent via the real MCP server to hand A to B.
          const reparentCall = yield* invokeMcp(
            "task_reparent",
            {
              taskId: taskA.id,
              targetParentThreadId: threadB,
              clientRequestId: "reparent-a-to-b",
            },
            mainThreadId,
          );
          assert.isNotTrue(reparentCall.isError);
          const moved = yield* decodeReparentResult(reparentCall.structuredContent);
          assert.strictEqual(moved.childThreadId, threadA);
          assert.strictEqual(moved.previousParentThreadId, mainThreadId);
          assert.strictEqual(moved.targetParentThreadId, threadB);
          assert.deepStrictEqual(moved.previousTaskIds, [taskA.id]);
          assert.notStrictEqual(moved.taskId, taskA.id);
          assert.strictEqual(moved.status, "running");

          // Trigger the question reactor on the target_parent subagent.reparented event.
          const bEvents = yield* orchestrator
            .streamStoredEventsFrom({ threadId: threadB, afterSequence: 0 })
            .pipe(
              Stream.filter((stored) => stored.event.type === "subagent.reparented"),
              Stream.take(1),
              Stream.runCollect,
            );
          for (const stored of bEvents) {
            yield* questionReactor.handle(stored.event);
          }

          // 4. Verify M dropped A, its node, its subagent turn item, paired delegate_task tool item,
          // and cancelled the stale question wake while keeping B untouched.
          const mainAfter = yield* orchestrator.getThreadProjection(mainThreadId);
          assert.deepStrictEqual(
            mainAfter.subagents.map((s) => s.childThreadId),
            [threadB],
          );
          assert.isUndefined(mainAfter.nodes.find((n) => n.id === taskA.id));
          assert.isUndefined(
            mainAfter.turnItems.find(
              (item) =>
                item.id === delegateToolItemId ||
                (item.type === "subagent" && item.childThreadId === threadA),
            ),
          );
          const cancelledMainQuestionWake = mainAfter.runs.find(
            (run) => run.id === mainQueuedBefore!.id,
          );
          assert.strictEqual(cancelledMainQuestionWake?.status, "cancelled");

          // M can no longer read oldTaskId.
          const oldStatusExit = yield* Effect.exit(
            mcpService.taskStatus(scopeFor(mainThreadId), taskA.id),
          );
          assert.isTrue(Exit.isFailure(oldStatusExit));

          // 5. Verify B now owns A with fresh taskId, turn item at tail, and pending question wake.
          const bAfter = yield* orchestrator.getThreadProjection(threadB);
          const newTaskOnB = bAfter.subagents.find((s) => s.id === moved.taskId);
          assert.isDefined(newTaskOnB);
          assert.strictEqual(newTaskOnB?.childThreadId, threadA);
          assert.strictEqual(newTaskOnB?.status, "running");
          const bSubagentItem = bAfter.turnItems.find(
            (item) => item.type === "subagent" && item.subagentId === moved.taskId,
          );
          assert.isDefined(bSubagentItem);
          const bQuestionWake = bAfter.runs.find(
            (run) =>
              run.status === "queued" &&
              run.userMessageId ===
                MessageId.make(`message:delegated-task-question:${threadB}:${questionRequestId}`),
          );
          assert.isDefined(
            bQuestionWake,
            "B should receive a queued question wake for A's question",
          );

          // B can inspect task_status on newTaskId.
          assert.isNotNull(moved.taskId);
          const movedTaskId = moved.taskId!;
          const statusOnB = yield* mcpService.taskStatus(scopeFor(threadB), movedTaskId);
          assert.strictEqual(statusOnB.childThreadId, threadA);
          assert.strictEqual(statusOnB.status, "running");

          // 6. Verify A kept its exact threadId and transcript, and updated parent + root + forkedFrom + run.delegatedTaskId.
          const aAfter = yield* orchestrator.getThreadProjection(threadA);
          assert.strictEqual(aAfter.thread.id, threadA);
          assert.strictEqual(aAfter.thread.lineage.parentThreadId, threadB);
          assert.strictEqual(aAfter.thread.lineage.rootThreadId, mainThreadId);
          assert.deepStrictEqual(aAfter.thread.forkedFrom, { type: "node", nodeId: movedTaskId });
          assert.strictEqual(aAfter.messages.length, aProjectionBefore.messages.length);

          // 7. Complete A's turn: verify B (NOT M) receives the completion result and wake!
          const aTurn = turns.find((entry) => entry.turn.threadId === threadA)!;
          const bCompletedTask = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === threadB &&
              event.type === "subagent.updated" &&
              event.payload.id === movedTaskId &&
              event.payload.status === "completed",
          );
          yield* completeTurn(aTurn, "Noisy worker A finished cleanly.");
          yield* Fiber.join(bCompletedTask);
          yield* worker.drain();

          const bAfterComplete = yield* orchestrator.getThreadProjection(threadB);
          const completedTaskOnB = bAfterComplete.subagents.find((s) => s.id === movedTaskId)!;
          assert.strictEqual(completedTaskOnB.status, "completed");
          assert.strictEqual(completedTaskOnB.result, "Noisy worker A finished cleanly.");
          assert.isTrue(
            bAfterComplete.runs.some(
              (run) =>
                run.delegatedCompletion?.delivery !== null &&
                run.delegatedCompletion?.delivery !== undefined &&
                run.delegatedCompletion.delivery.taskIds.includes(movedTaskId),
            ),
            "B's owner run should schedule completion delivery for A",
          );

          const mainAfterAComplete = yield* orchestrator.getThreadProjection(mainThreadId);
          assert.isFalse(
            mainAfterAComplete.subagents.some((s) => s.childThreadId === threadA),
            "M must not have any subagent record for A after A completes",
          );
          assert.isFalse(
            mainAfterAComplete.runs.some(
              (run) =>
                run.delegatedCompletion?.delivery?.taskIds.some(
                  (id) => id === taskA.id || id === moved.taskId,
                ) === true,
            ),
            "M must not schedule any completion wake for A",
          );

          // 8. B sends a follow-up to A via t3_thread_send: follow-up task must belong to B (not M).
          const aFollowupRunning = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === threadA &&
              event.type === "provider-turn.updated" &&
              event.payload.status === "running",
          );
          const sendCall = yield* invokeMcp(
            "t3_thread_send",
            {
              threadId: threadA,
              message: "Do one more check under handler B.",
              clientRequestId: "followup-from-b",
            },
            threadB,
          );
          assert.isNotTrue(sendCall.isError);
          yield* worker.drain();
          yield* Fiber.join(aFollowupRunning);

          const bAfterFollowup = yield* orchestrator.getThreadProjection(threadB);
          assert.strictEqual(
            bAfterFollowup.subagents.filter((s) => s.childThreadId === threadA).length,
            2,
            "Follow-up sent by B should create a second subagent task under B",
          );
          assert.isFalse(
            (yield* orchestrator.getThreadProjection(mainThreadId)).subagents.some(
              (s) => s.childThreadId === threadA,
            ),
          );

          // 9. M stops its delegated tasks via ThreadManagementService.stopDelegatedTasks -> cascades through B to interrupt A too!
          yield* threadManagement.stopDelegatedTasks({
            commandId: CommandId.make("cmd:stop-main-cascade"),
            threadId: mainThreadId,
          });
          yield* worker.drain();
          assert.isTrue(
            interruptedThreads.includes(threadB) && interruptedThreads.includes(threadA),
            `Stopping M's delegated tasks must cascade through B to A; interrupted=${JSON.stringify(interruptedThreads)}`,
          );
        }).pipe(Effect.provide(makeTestLayer(adapter, { runContinuationWorker: true })));
      }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "Scenario 2: cross-tree reparent from T1 to T2 migrates grandchild subtree rootThreadId, updates families, and wakes T2 even without prior delegation",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("task-reparent-scenario-2");
        const turns: Array<StartedTurn> = [];
        const adapter = makeAdapter(cwd, turns, []);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const mcpService = yield* OrchestratorMcpService.OrchestratorMcpService;
          const threadManagement = yield* ThreadManagementService.ThreadManagementService;
          const projectId = ProjectId.make("project:reparent-2");
          const t1 = ThreadId.make("thread:t1");
          const t2 = ThreadId.make("thread:t2");

          // Create T1 and T2 and run one turn on each.
          for (const [id, title] of [
            [t1, "Top thread 1"],
            [t2, "Top thread 2"],
          ] as const) {
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`cmd:create-${id}`),
              threadId: id,
              projectId,
              title,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
              createdBy: "user",
              creationSource: "web",
            });
            const running = yield* waitForDomainEvent(
              orchestrator,
              (event) =>
                event.threadId === id &&
                event.type === "provider-turn.updated" &&
                event.payload.status === "running",
            );
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`cmd:start-${id}`),
              threadId: id,
              messageId: MessageId.make(`msg:start-${id}`),
              text: `Run ${title}`,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            yield* worker.drain();
            yield* Fiber.join(running);
          }

          // Finish T2's turn so T2 is idle and has NEVER delegated anything (delegatedCompletion === undefined).
          const t2Turn = turns.find((entry) => entry.turn.threadId === t2)!;
          const t2Done = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === t2 &&
              event.type === "run.updated" &&
              event.payload.status === "completed",
          );
          yield* completeTurn(t2Turn, "T2 initial turn done.");
          yield* Fiber.join(t2Done);
          yield* worker.drain();

          // T1 delegates A, and A delegates grandchild A1.
          const t1Run = (yield* orchestrator.getThreadProjection(t1)).runs[0]!;
          const aRunning = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId !== t1 &&
              event.threadId !== t2 &&
              event.type === "provider-turn.updated" &&
              event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "delegated_task.request",
            commandId: CommandId.make("cmd:t1-delegate-a"),
            parentThreadId: t1,
            parentRunId: t1Run.id,
            parentNodeId: t1Run.rootNodeId!,
            task: "Child A",
            title: "Child A",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          yield* Fiber.join(aRunning);
          const threadA = (yield* orchestrator.getThreadProjection(t1)).subagents[0]!
            .childThreadId!;

          const aRun = (yield* orchestrator.getThreadProjection(threadA)).runs[0]!;
          const a1Running = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId !== t1 &&
              event.threadId !== t2 &&
              event.threadId !== threadA &&
              event.type === "provider-turn.updated" &&
              event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "delegated_task.request",
            commandId: CommandId.make("cmd:a-delegate-a1"),
            parentThreadId: threadA,
            parentRunId: aRun.id,
            parentNodeId: aRun.rootNodeId!,
            task: "Grandchild A1",
            title: "Grandchild A1",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          yield* Fiber.join(a1Running);
          const threadA1 = (yield* orchestrator.getThreadProjection(threadA)).subagents[0]!
            .childThreadId!;

          // T1 reparents A (and implicitly subtree A -> A1) to T2 using childThreadId only.
          const moved = yield* mcpService.reparentTask(scopeFor(t1), {
            childThreadId: threadA,
            targetParentThreadId: t2,
            clientRequestId: "move-a-t1-to-t2",
          });
          assert.strictEqual(moved.previousParentThreadId, t1);
          assert.strictEqual(moved.targetParentThreadId, t2);
          assert.strictEqual(moved.childThreadId, threadA);

          // Verify lineage & rootThreadId migrated for BOTH A and grandchild A1.
          const aProj = yield* orchestrator.getThreadProjection(threadA);
          const a1Proj = yield* orchestrator.getThreadProjection(threadA1);
          assert.strictEqual(aProj.thread.lineage.parentThreadId, t2);
          assert.strictEqual(aProj.thread.lineage.rootThreadId, t2);
          assert.strictEqual(a1Proj.thread.lineage.parentThreadId, threadA);
          assert.strictEqual(a1Proj.thread.lineage.rootThreadId, t2);

          // Verify thread families moved cleanly.
          const familyT1 = yield* Effect.flatten(
            threadManagement.readShellSnapshot({ location: "active", familyOf: t1 }),
          );
          const familyT2 = yield* Effect.flatten(
            threadManagement.readShellSnapshot({ location: "active", familyOf: t2 }),
          );
          assert.deepStrictEqual(
            familyT1.threads.map((t) => t.id),
            [t1],
          );
          assert.sameMembers(
            familyT2.threads.map((t) => t.id),
            [t2, threadA, threadA1],
          );

          // Complete grandchild A1 first and have A acknowledge A1 via task_status (so A has no
          // pending child work or wake), then complete A: T2 (which had never delegated before)
          // receives A's result and wakes!
          const taskA1 = (yield* orchestrator.getThreadProjection(threadA)).subagents[0]!;
          const a1Turn = turns.find((entry) => entry.turn.threadId === threadA1)!;
          const aReceivedA1 = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === threadA &&
              event.type === "subagent.updated" &&
              event.payload.id === taskA1.id &&
              event.payload.status === "completed",
          );
          yield* completeTurn(a1Turn, "Grandchild A1 completed.");
          yield* Fiber.join(aReceivedA1);
          yield* worker.drain();
          const a1Status = yield* mcpService.taskStatus(scopeFor(threadA), taskA1.id);
          assert.strictEqual(a1Status.status, "completed");

          const aTurn = turns.find((entry) => entry.turn.threadId === threadA)!;
          const t2Received = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === t2 &&
              event.type === "subagent.updated" &&
              event.payload.id === moved.taskId &&
              event.payload.status === "completed",
          );
          yield* completeTurn(aTurn, "Child A completed for T2.");
          yield* Fiber.join(t2Received);
          yield* worker.drain();

          assert.isNotNull(moved.taskId);
          const movedTaskId = moved.taskId!;
          const t2After = yield* orchestrator.getThreadProjection(t2);
          assert.strictEqual(t2After.subagents[0]?.result, "Child A completed for T2.");
          assert.isTrue(
            t2After.runs.some(
              (run) => run.delegatedCompletion?.delivery?.taskIds.includes(movedTaskId) === true,
            ),
            "Idle T2 without prior delegation must open a completion delivery cohort and wake",
          );
        }).pipe(Effect.provide(makeTestLayer(adapter, { runContinuationWorker: true })));
      }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "handles terminal acknowledged vs undelivered subagents, round-trip reparent, idempotent retries, strict ancestor moves, error guards, and shared-worktree settlement safety",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("task-reparent-guards");
        const otherCwd = yield* checkpointWorkspace("task-reparent-guards-other");
        const turns: Array<StartedTurn> = [];
        const adapter = makeAdapter(cwd, turns, []);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
          const mcpService = yield* OrchestratorMcpService.OrchestratorMcpService;
          const projectId = ProjectId.make("project:reparent-guards");
          const t1 = ThreadId.make("thread:guards-t1");
          const t2 = ThreadId.make("thread:guards-t2");
          const tNarrow = ThreadId.make("thread:guards-narrow");
          const tEmpty = ThreadId.make("thread:guards-empty");
          const tUnrelated = ThreadId.make("thread:guards-unrelated");

          for (const spec of [
            {
              id: t1,
              title: "T1",
              runtimeMode: "full-access" as const,
              worktreePath: cwd,
              start: true,
            },
            {
              id: t2,
              title: "T2",
              runtimeMode: "full-access" as const,
              worktreePath: otherCwd,
              start: true,
            },
            {
              id: tNarrow,
              title: "Narrow",
              runtimeMode: "approval-required" as const,
              worktreePath: cwd,
              start: true,
            },
            {
              id: tEmpty,
              title: "Empty",
              runtimeMode: "full-access" as const,
              worktreePath: cwd,
              start: false,
            },
            {
              id: tUnrelated,
              title: "Unrelated",
              runtimeMode: "full-access" as const,
              worktreePath: cwd,
              start: true,
            },
          ]) {
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`cmd:create-${spec.id}`),
              threadId: spec.id,
              projectId,
              title: spec.title,
              modelSelection,
              runtimeMode: spec.runtimeMode,
              interactionMode: "default",
              branch: null,
              worktreePath: spec.worktreePath,
              createdBy: "user",
              creationSource: "web",
            });
            if (spec.start) {
              const running = yield* waitForDomainEvent(
                orchestrator,
                (event) =>
                  event.threadId === spec.id &&
                  event.type === "provider-turn.updated" &&
                  event.payload.status === "running",
              );
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`cmd:start-${spec.id}`),
                threadId: spec.id,
                messageId: MessageId.make(`msg:start-${spec.id}`),
                text: `Start ${spec.title}`,
                attachments: [],
                dispatchMode: { type: "start_immediately" },
                createdBy: "user",
                creationSource: "web",
              });
              yield* worker.drain();
              yield* Fiber.join(running);
            }
          }

          // T1 delegates A (active) and AckChild (which finishes and gets acknowledged).
          const t1Run = (yield* orchestrator.getThreadProjection(t1)).runs[0]!;
          const spawnChild = (
            cmdSuffix: string,
            parentId: ThreadId,
            parentRunId: typeof t1Run.id,
            parentNodeId: NodeId,
            label: string,
          ) =>
            Effect.gen(function* () {
              const beforeIds = new Set(
                (yield* orchestrator.getThreadProjection(parentId)).subagents.map((s) => s.id),
              );
              const started = yield* waitForDomainEvent(
                orchestrator,
                (event) =>
                  event.threadId !== parentId &&
                  event.type === "provider-turn.updated" &&
                  event.payload.status === "running",
              );
              yield* orchestrator.dispatch({
                type: "delegated_task.request",
                commandId: CommandId.make(`cmd:delegate-${cmdSuffix}`),
                parentThreadId: parentId,
                parentRunId,
                parentNodeId,
                task: label,
                title: label,
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                completionWake: "always",
                createdBy: "agent",
                creationSource: "mcp",
              });
              yield* worker.drain();
              yield* Fiber.join(started);
              const task = (yield* orchestrator.getThreadProjection(parentId)).subagents.find(
                (s) => !beforeIds.has(s.id),
              )!;
              return task;
            });

          const taskA = yield* spawnChild("a", t1, t1Run.id, t1Run.rootNodeId!, "Worker A");
          const threadA = taskA.childThreadId!;
          const aRun = (yield* orchestrator.getThreadProjection(threadA)).runs[0]!;
          const taskA1 = yield* spawnChild(
            "a1",
            threadA,
            aRun.id,
            aRun.rootNodeId!,
            "Grandchild A1",
          );
          const threadA1 = taskA1.childThreadId!;

          const taskAck = yield* spawnChild("ack", t1, t1Run.id, t1Run.rootNodeId!, "Done Worker");
          const threadAck = taskAck.childThreadId!;

          // Complete AckChild and acknowledge it via task_status on T1.
          const ackTurn = turns.find((entry) => entry.turn.threadId === threadAck)!;
          const ackDone = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === t1 &&
              event.type === "subagent.updated" &&
              event.payload.id === taskAck.id &&
              event.payload.status === "completed",
          );
          yield* completeTurn(ackTurn, "Already acknowledged result.");
          yield* Fiber.join(ackDone);
          yield* worker.drain();
          const ackStatus = yield* mcpService.taskStatus(scopeFor(t1), taskAck.id);
          assert.strictEqual(ackStatus.status, "completed");

          // Guard assertions:
          // 1. Narrow-mode caller cannot reparent a wider-mode thread.
          const callerEscalationExit = yield* Effect.exit(
            mcpService.reparentTask(scopeFor(tNarrow), {
              taskId: taskA.id,
              targetParentThreadId: t2,
            }),
          );
          assert.isTrue(Exit.isFailure(callerEscalationExit));

          // 2. Self-reparent.
          const selfExit = yield* Effect.exit(
            mcpService.reparentTask(scopeFor(t1), {
              taskId: taskA.id,
              targetParentThreadId: threadA,
            }),
          );
          assert.isTrue(Exit.isFailure(selfExit));

          // 3. Cycle (target is descendant A1).
          const cycleExit = yield* Effect.exit(
            mcpService.reparentTask(scopeFor(t1), {
              taskId: taskA.id,
              targetParentThreadId: threadA1,
            }),
          );
          assert.isTrue(Exit.isFailure(cycleExit));

          // 4. Same parent.
          const sameExit = yield* Effect.exit(
            mcpService.reparentTask(scopeFor(t1), {
              taskId: taskA.id,
              targetParentThreadId: t1,
            }),
          );
          assert.isTrue(Exit.isFailure(sameExit));

          // 5. Promoting an already top-level thread fails cleanly.
          const alreadyTopLevelExit = yield* Effect.exit(
            mcpService.reparentTask(scopeFor(t1), {
              childThreadId: tUnrelated,
              targetParentThreadId: null,
            }),
          );
          assert.isTrue(Exit.isFailure(alreadyTopLevelExit));

          // 6. Target with zero runs.
          const emptyTargetExit = yield* Effect.exit(
            mcpService.reparentTask(scopeFor(t1), {
              taskId: taskA.id,
              targetParentThreadId: tEmpty,
            }),
          );
          assert.isTrue(Exit.isFailure(emptyTargetExit));

          // 7. Target with narrower runtimeMode than child.
          const narrowExit = yield* Effect.exit(
            mcpService.reparentTask(scopeFor(t1), {
              taskId: taskA.id,
              targetParentThreadId: tNarrow,
            }),
          );
          assert.isTrue(Exit.isFailure(narrowExit));

          // 8. Strict ancestor move: T1 moves grandchild A1 directly under T1!
          const promotedA1 = yield* mcpService.reparentTask(scopeFor(t1), {
            childThreadId: threadA1,
            targetParentThreadId: t1,
            clientRequestId: "promote-a1-to-t1",
          });
          assert.strictEqual(promotedA1.previousParentThreadId, threadA);
          assert.strictEqual(promotedA1.targetParentThreadId, t1);
          assert.strictEqual(
            (yield* orchestrator.getThreadProjection(threadA1)).thread.lineage.parentThreadId,
            t1,
          );

          // 9. Moving an already-acknowledged completed subagent preserves result WITHOUT waking T2.
          const movedAck = yield* mcpService.reparentTask(scopeFor(t1), {
            taskId: taskAck.id,
            targetParentThreadId: t2,
            clientRequestId: "move-acked-child",
          });
          assert.strictEqual(movedAck.status, "completed");
          const t2AfterAck = yield* orchestrator.getThreadProjection(t2);
          const movedAckSubagent = t2AfterAck.subagents.find((s) => s.id === movedAck.taskId)!;
          assert.strictEqual(movedAckSubagent.result, "Already acknowledged result.");
          assert.strictEqual(movedAckSubagent.completionDelivery?.state, "acknowledged");
          assert.isUndefined(t2AfterAck.runs[0]?.delegatedCompletion?.delivery);

          // 10. Idempotent clientRequestId replay works using BOTH the now-deleted oldTaskId AND childThreadId.
          const replayByOldTaskId = yield* mcpService.reparentTask(scopeFor(t1), {
            taskId: taskAck.id,
            targetParentThreadId: t2,
            clientRequestId: "move-acked-child",
          });
          assert.strictEqual(replayByOldTaskId.taskId, movedAck.taskId);
          const replayByChildId = yield* mcpService.reparentTask(scopeFor(t1), {
            childThreadId: threadAck,
            targetParentThreadId: t2,
            clientRequestId: "move-acked-child",
          });
          assert.strictEqual(replayByChildId.taskId, movedAck.taskId);

          // 11. Undelivered terminal subagent: complete A under T1 (without acknowledging), move T1 -> T2,
          // then round-trip T2 -> T1 while still undelivered; verify both targets finalize properly!
          const aTurn = turns.find((entry) => entry.turn.threadId === threadA)!;
          const aDoneUnderT1 = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === t1 &&
              event.type === "subagent.updated" &&
              event.payload.id === taskA.id &&
              event.payload.status === "completed",
          );
          yield* completeTurn(aTurn, "Undelivered result from A.");
          yield* Fiber.join(aDoneUnderT1);

          const movedUndeliveredToT2 = yield* mcpService.reparentTask(scopeFor(t1), {
            taskId: taskA.id,
            targetParentThreadId: t2,
            clientRequestId: "move-undelivered-to-t2",
          });
          assert.strictEqual(movedUndeliveredToT2.status, "completed");
          const t2TaskA = (yield* orchestrator.getThreadProjection(t2)).subagents.find(
            (s) => s.id === movedUndeliveredToT2.taskId,
          )!;
          assert.strictEqual(t2TaskA.result, "Undelivered result from A.");

          // Shared-worktree safety check: A kept T1's cwd worktree while now owned by T2 (otherCwd).
          assert.isTrue(
            yield* projectionStore.hasOtherLiveThreadUsingWorktree(threadA, cwd),
            "T1 still holds A's shared worktree, so settlement cleanup must skip it",
          );

          // Round-trip T2 -> T1 while still undelivered: T1 must STILL finalize the task!
          assert.isNotNull(movedUndeliveredToT2.taskId);
          const roundTripToT1 = yield* mcpService.reparentTask(scopeFor(t2), {
            taskId: movedUndeliveredToT2.taskId!,
            targetParentThreadId: t1,
            clientRequestId: "roundtrip-a-to-t1",
          });
          assert.strictEqual(roundTripToT1.status, "completed");
          const t1RoundTripTask = (yield* orchestrator.getThreadProjection(t1)).subagents.find(
            (s) => s.id === roundTripToT1.taskId,
          )!;
          assert.strictEqual(t1RoundTripTask.result, "Undelivered result from A.");
        }).pipe(Effect.provide(makeTestLayer(adapter)));
      }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "Scenario 3: promoting a subagent or nested sub-sub-agent to top-level copies all accessible workspaces from its former top-level ancestor and keeps parent-to-parent reparents row-free",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("task-reparent-promote-workspaces");
        const turns: Array<StartedTurn> = [];
        const adapter = makeAdapter(cwd, turns, []);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const mcpServer = yield* McpServer.McpServer;
          const mcpService = yield* OrchestratorMcpService.OrchestratorMcpService;
          const workspaceService = yield* WorkspaceProfileService.WorkspaceProfileService;
          const workspaceStore = yield* WorkspaceProfileStore.WorkspaceProfileStore;
          const projectId = ProjectId.make("project:reparent-workspaces");
          const tMulti = ThreadId.make("thread:ws-multi-parent");
          const tLegacy = ThreadId.make("thread:ws-legacy-parent");
          const tOther = ThreadId.make("thread:ws-other-parent");

          const invokeMcp = (
            name: string,
            args: Record<string, unknown>,
            callerThreadId: ThreadId,
          ) =>
            mcpServer
              .callTool({ name, arguments: args })
              .pipe(
                Effect.provideService(
                  McpInvocationContext.McpInvocationContext,
                  scopeFor(callerThreadId),
                ),
                Effect.provideService(McpSchema.McpServerClient, mcpClient),
              );

          // Create two custom workspaces: Work (shared with tMulti) and Side (NOT shared with tMulti).
          const work = yield* workspaceService.createWorkspace({
            name: "Work",
            includeExistingThreads: false,
          });
          const side = yield* workspaceService.createWorkspace({
            name: "Side",
            includeExistingThreads: false,
          });

          for (const [id, title] of [
            [tMulti, "Multi-workspace parent"],
            [tLegacy, "Legacy unmaterialized parent"],
            [tOther, "Other parent"],
          ] as const) {
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`cmd:create-${id}`),
              threadId: id,
              projectId,
              title,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
              createdBy: "user",
              creationSource: "web",
            });
            const running = yield* waitForDomainEvent(
              orchestrator,
              (event) =>
                event.threadId === id &&
                event.type === "provider-turn.updated" &&
                event.payload.status === "running",
            );
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`cmd:start-${id}`),
              threadId: id,
              messageId: MessageId.make(`msg:start-${id}`),
              text: `Run ${title}`,
              attachments: [],
              dispatchMode: { type: "start_immediately" },
              createdBy: "user",
              creationSource: "web",
            });
            yield* worker.drain();
            yield* Fiber.join(running);
          }

          // tMulti accesses default + Work, and has an archived row in Side (must NOT copy Side).
          yield* workspaceStore.upsertMany([
            {
              threadId: tMulti,
              workspaceId: "default",
              seenAt: IsoDateTime.make("2026-04-12T09:00:00.000Z"),
              lastSentAt: IsoDateTime.make("2026-04-12T09:00:00.000Z"),
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
            {
              threadId: tMulti,
              workspaceId: work.workspace.id,
              seenAt: IsoDateTime.make("2026-04-12T09:05:00.000Z"),
              lastSentAt: null,
              sentFromWorkspaceId: null,
              settledAt: IsoDateTime.make("2026-04-12T09:10:00.000Z"),
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
            {
              threadId: tMulti,
              workspaceId: side.workspace.id,
              seenAt: IsoDateTime.make("2026-04-12T09:05:00.000Z"),
              lastSentAt: null,
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: IsoDateTime.make("2026-04-12T09:15:00.000Z"),
              pinnedAt: null,
              group: null,
            },
          ]);
          // tLegacy intentionally has ZERO rows in thread_workspace_state (legacy default fallback).
          assert.deepStrictEqual(yield* workspaceStore.listByThreadId(tLegacy), []);

          const spawnChild = (cmdSuffix: string, parentId: ThreadId, label: string) =>
            Effect.gen(function* () {
              const parentProj = yield* orchestrator.getThreadProjection(parentId);
              const parentRun = parentProj.runs[0]!;
              const beforeIds = new Set(parentProj.subagents.map((s) => s.id));
              const started = yield* waitForDomainEvent(
                orchestrator,
                (event) =>
                  event.threadId !== parentId &&
                  event.type === "provider-turn.updated" &&
                  event.payload.status === "running",
              );
              yield* orchestrator.dispatch({
                type: "delegated_task.request",
                commandId: CommandId.make(`cmd:delegate-${cmdSuffix}`),
                parentThreadId: parentId,
                parentRunId: parentRun.id,
                parentNodeId: parentRun.rootNodeId!,
                task: label,
                title: label,
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                completionWake: "always",
                createdBy: "agent",
                creationSource: "mcp",
              });
              yield* worker.drain();
              yield* Fiber.join(started);
              return (yield* orchestrator.getThreadProjection(parentId)).subagents.find(
                (s) => !beforeIds.has(s.id),
              )!;
            });

          // Multi-workspace tree: tMulti -> childA -> grandchildA1 (nested sub-sub-agent)
          const taskA = yield* spawnChild("multi-a", tMulti, "Worker A");
          const threadA = taskA.childThreadId!;
          const taskA1 = yield* spawnChild("multi-a1", threadA, "Grandchild A1");
          const threadA1 = taskA1.childThreadId!;

          // Legacy tree: tLegacy -> childB
          const taskB = yield* spawnChild("legacy-b", tLegacy, "Legacy Worker B");
          const threadB = taskB.childThreadId!;

          // Neither subagent nor nested sub-sub-agent has workspace rows while delegated.
          assert.deepStrictEqual(yield* workspaceStore.listByThreadId(threadA), []);
          assert.deepStrictEqual(yield* workspaceStore.listByThreadId(threadA1), []);
          assert.deepStrictEqual(yield* workspaceStore.listByThreadId(threadB), []);

          // Subscribe to workspace state stream before promoting grandchildA1.
          const streamFiber = yield* workspaceService
            .subscribeThreadStates()
            .pipe(Stream.take(2), Stream.runCollect, Effect.forkChild);
          yield* Effect.yieldNow;

          // Promote nested grandchild A1 directly into a standalone top-level T3 thread via MCP!
          const promoteCall = yield* invokeMcp(
            "task_reparent",
            {
              childThreadId: threadA1,
              targetParentThreadId: null,
              clientRequestId: "promote-a1-top",
            },
            tMulti,
          );
          assert.isNotTrue(promoteCall.isError);
          const promotedA1 = yield* decodeReparentResult(promoteCall.structuredContent);
          assert.isNull(promotedA1.taskId);
          assert.isNull(promotedA1.targetParentThreadId);
          assert.strictEqual(promotedA1.childThreadId, threadA1);
          assert.strictEqual(promotedA1.previousParentThreadId, threadA);
          assert.deepStrictEqual(promotedA1.previousTaskIds, [taskA1.id]);

          // Lineage is now standalone top-level and former parent dropped A1 cleanly.
          const a1Proj = yield* orchestrator.getThreadProjection(threadA1);
          assert.strictEqual(a1Proj.thread.lineage.parentThreadId, null);
          assert.strictEqual(a1Proj.thread.lineage.relationshipToParent, null);
          assert.strictEqual(a1Proj.thread.lineage.rootThreadId, threadA1);
          assert.isNull(a1Proj.thread.forkedFrom);
          assert.isTrue(a1Proj.runs.every((run) => run.delegatedTaskId == null));
          assert.isFalse(
            (yield* orchestrator.getThreadProjection(threadA)).subagents.some(
              (s) => s.childThreadId === threadA1,
            ),
          );

          // Idempotent retry works even though A1 is now a top-level thread.
          const replayA1 = yield* mcpService.reparentTask(scopeFor(tMulti), {
            childThreadId: threadA1,
            targetParentThreadId: null,
            clientRequestId: "promote-a1-top",
          });
          assert.isNull(replayA1.taskId);
          assert.isNull(replayA1.targetParentThreadId);
          assert.strictEqual(replayA1.childThreadId, threadA1);

          // A1 copied ALL concrete accessible workspaces from former top-level ancestor tMulti
          // (default + Work), excluding archived Side!
          const a1States = yield* workspaceStore.listByThreadId(threadA1);
          assert.deepStrictEqual(
            a1States.map((entry) => entry.workspaceId).toSorted(),
            ["default", work.workspace.id].toSorted(),
          );
          for (const entry of a1States) {
            assert.isNull(entry.archivedAt);
            assert.isNull(entry.settledAt);
            assert.isNull(entry.pinnedAt);
            assert.isNull(entry.group);
            assert.isNull(entry.sentFromWorkspaceId);
          }

          // Connected subscribers received the live workspace upsert for A1!
          const streamedEvents = Array.from(yield* Fiber.join(streamFiber));
          assert.strictEqual(streamedEvents[1]?.kind, "upsert");
          if (streamedEvents[1]?.kind === "upsert") {
            assert.deepStrictEqual(
              streamedEvents[1].entries.map((entry) => entry.workspaceId).toSorted(),
              ["default", work.workspace.id].toSorted(),
            );
          }

          // Promote childB from legacy unmaterialized parent tLegacy -> receives default workspace.
          const promotedB = yield* mcpService.reparentTask(scopeFor(tLegacy), {
            taskId: taskB.id,
            targetParentThreadId: null,
            clientRequestId: "promote-b-top",
          });
          assert.isNull(promotedB.targetParentThreadId);
          const bStates = yield* workspaceStore.listByThreadId(threadB);
          assert.deepStrictEqual(
            bStates.map((entry) => entry.workspaceId),
            ["default"],
          );

          // Reparenting subagent A under another parent tOther keeps A row-free (cleaning any stray row).
          yield* workspaceStore.upsertMany([
            {
              threadId: threadA,
              workspaceId: work.workspace.id,
              seenAt: IsoDateTime.make("2026-04-12T09:30:00.000Z"),
              lastSentAt: null,
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ]);
          const movedA = yield* mcpService.reparentTask(scopeFor(tMulti), {
            taskId: taskA.id,
            targetParentThreadId: tOther,
            clientRequestId: "move-a-to-other",
          });
          assert.strictEqual(movedA.targetParentThreadId, tOther);
          assert.deepStrictEqual(yield* workspaceStore.listByThreadId(threadA), []);
        }).pipe(Effect.provide(makeTestLayer(adapter)));
      }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "Scenario 4: adopting active and already-completed mcp:launch top-level threads, non-owner reparent, spawnedBy preservation on promote + re-adopt, and structural guards",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("task-reparent-unrestricted");
        const turns: Array<StartedTurn> = [];
        const adapter = makeAdapter(cwd, turns, []);

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const mcpService = yield* OrchestratorMcpService.OrchestratorMcpService;
          const questionReactor = yield* DelegatedTaskQuestionReactor.DelegatedTaskQuestionReactor;
          const workspaceService = yield* WorkspaceProfileService.WorkspaceProfileService;
          const workspaceStore = yield* WorkspaceProfileStore.WorkspaceProfileStore;
          const projectId = ProjectId.make("project:reparent-unrestricted");
          const parentId = ThreadId.make("thread:parent-u");
          const otherCallerId = ThreadId.make("thread:caller-u");
          const activeLaunchId = ThreadId.make("mcp:launch:active-1");
          const doneLaunchId = ThreadId.make("mcp:launch:done-1");
          const archivedLaunchId = ThreadId.make("mcp:launch:archived-1");
          const remoteDelegatedId = ThreadId.make("mcp:launch:remote-1");
          const workflowStepId = ThreadId.make("mcp:launch:workflow-1");

          const work = yield* workspaceService.createWorkspace({
            name: "UnrestrictedWork",
            includeExistingThreads: false,
          });

          const createAndStart = (
            id: ThreadId,
            title: string,
            promptText: string,
            extra: Partial<
              Extract<
                Parameters<typeof orchestrator.dispatch>[0],
                { readonly type: "thread.create" }
              >
            > = {},
          ) =>
            Effect.gen(function* () {
              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make(`cmd:create-${id}`),
                threadId: id,
                projectId,
                title,
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "agent",
                creationSource: "mcp",
                ...extra,
              });
              const running = yield* waitForDomainEvent(
                orchestrator,
                (event) =>
                  event.threadId === id &&
                  event.type === "provider-turn.updated" &&
                  event.payload.status === "running",
              );
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`cmd:start-${id}`),
                threadId: id,
                messageId: MessageId.make(`msg:start-${id}`),
                text: promptText,
                attachments: [],
                dispatchMode: { type: "start_immediately" },
                createdBy: "agent",
                creationSource: "mcp",
              });
              yield* worker.drain();
              yield* Fiber.join(running);
            });

          yield* createAndStart(parentId, "Parent coordinator", "Coordinate work", {
            createdBy: "user",
            creationSource: "web",
          });
          yield* createAndStart(otherCallerId, "Other coordinator", "Help coordinate", {
            createdBy: "user",
            creationSource: "web",
          });
          yield* createAndStart(activeLaunchId, "Active launched task", "Run active check", {
            spawnedBy: { threadId: parentId, title: "Parent coordinator" },
          });
          yield* createAndStart(doneLaunchId, "Completed launched task", "Run done check", {
            spawnedBy: { threadId: parentId, title: "Parent coordinator" },
          });
          yield* createAndStart(archivedLaunchId, "Archived launched task", "Old task");

          // Record standalone workspace affinity on activeLaunchId to verify adoption clears it.
          yield* workspaceStore.upsertMany([
            {
              threadId: activeLaunchId,
              workspaceId: work.workspace.id,
              seenAt: IsoDateTime.make("2026-04-12T10:00:00.000Z"),
              lastSentAt: null,
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ]);

          // Complete doneLaunchId and settle it while still top-level.
          const doneTurn = turns.find((entry) => entry.turn.threadId === doneLaunchId)!;
          const doneCompleted = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === doneLaunchId &&
              event.type === "run.updated" &&
              event.payload.status === "completed",
          );
          yield* completeTurn(doneTurn, "Completed top-level work cleanly.");
          yield* Fiber.join(doneCompleted);
          yield* worker.drain();
          yield* orchestrator.dispatch({
            type: "thread.settle",
            commandId: CommandId.make("cmd:settle-done-launch"),
            threadId: doneLaunchId,
          });

          // Archive archivedLaunchId so we can verify archived threads remain rejected.
          yield* orchestrator.dispatch({
            type: "thread.archive",
            commandId: CommandId.make("cmd:archive-launch"),
            threadId: archivedLaunchId,
          });

          // Create structurally un-reparentable threads: remote delegated, workflow step, side chat, provider-native subagent.
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create-remote-delegated"),
            threadId: remoteDelegatedId,
            projectId,
            title: "Remote delegated",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            linkOrigin: { sessionId: "sess:remote", label: "Laptop", access: "full-access" },
            delegatedFrom: {
              environmentId: EnvironmentId.make("env:laptop"),
              threadId: ThreadId.make("thread:remote-parent"),
              title: "Remote parent",
            },
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create-workflow-step"),
            threadId: workflowStepId,
            projectId,
            title: "Workflow step",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            linkOrigin: { sessionId: "sess:wf", label: "CI", access: "full-access" },
            workflowRun: {
              environmentId: EnvironmentId.make("env:ci"),
              runId: "wf-run-1",
              workflow: "ci",
              step: "test",
            },
            createdBy: "agent",
            creationSource: "mcp",
          });
          const sideChatId = ThreadId.make("thread:side-chat-1");
          yield* orchestrator.dispatch({
            type: "thread.fork",
            commandId: CommandId.make("cmd:create-side-chat"),
            sourceThreadId: parentId,
            targetThreadId: sideChatId,
            title: "Side chat",
            sideChat: true,
            sourcePoint: { type: "latest_stable" },
            createdBy: "user",
            creationSource: "web",
          });
          const nativeSubagentId = ThreadId.make("thread:provider-native-1");
          const now = yield* DateTime.now;
          yield* eventSink.write({
            events: [
              {
                id: EventId.make("event:create-provider-native"),
                type: "thread.created",
                threadId: nativeSubagentId,
                providerInstanceId: instanceId,
                occurredAt: now,
                payload: {
                  ...(yield* orchestrator.getThreadProjection(parentId)).thread,
                  id: nativeSubagentId,
                  title: "Provider native child",
                  createdBy: "agent",
                  creationSource: "provider",
                  lineage: {
                    parentThreadId: parentId,
                    relationshipToParent: "subagent",
                    rootThreadId: parentId,
                  },
                  forkedFrom: { type: "node", nodeId: NodeId.make("node:native-1") },
                },
              },
            ],
          });

          // 1. Structural guards must still reject cleanly.
          for (const blockedId of [
            archivedLaunchId,
            remoteDelegatedId,
            workflowStepId,
            sideChatId,
            nativeSubagentId,
          ]) {
            const exit = yield* Effect.exit(
              mcpService.reparentTask(scopeFor(parentId), {
                childThreadId: blockedId,
                targetParentThreadId: parentId,
              }),
            );
            assert.isTrue(Exit.isFailure(exit), `Thread ${blockedId} must be rejected`);
          }

          // 2. Adopt already-completed + settled mcp:launch top-level thread quietly (NO unsolicited wake).
          const adoptedDone = yield* mcpService.reparentTask(scopeFor(parentId), {
            childThreadId: doneLaunchId,
            targetParentThreadId: parentId,
            clientRequestId: "adopt-done-launch",
          });
          assert.isNull(adoptedDone.previousParentThreadId);
          assert.deepStrictEqual(adoptedDone.previousTaskIds, []);
          assert.strictEqual(adoptedDone.targetParentThreadId, parentId);
          assert.isNotNull(adoptedDone.taskId);
          assert.strictEqual(adoptedDone.status, "completed");
          assert.strictEqual(adoptedDone.workState, "result_available");

          const parentAfterDoneAdopt = yield* orchestrator.getThreadProjection(parentId);
          const doneTask = parentAfterDoneAdopt.subagents.find((s) => s.id === adoptedDone.taskId)!;
          assert.strictEqual(doneTask.status, "completed");
          assert.strictEqual(doneTask.result, "Completed top-level work cleanly.");
          assert.strictEqual(doneTask.completionDelivery?.state, "delivered");
          assert.isUndefined(
            parentAfterDoneAdopt.runs[0]?.delegatedCompletion?.delivery,
            "Adopting an already-completed thread must not wake the target parent",
          );
          const doneChildProj = yield* orchestrator.getThreadProjection(doneLaunchId);
          assert.strictEqual(doneChildProj.thread.lineage.parentThreadId, parentId);
          assert.strictEqual(doneChildProj.thread.lineage.relationshipToParent, "subagent");
          assert.strictEqual(doneChildProj.thread.lineage.rootThreadId, parentId);
          assert.strictEqual(doneChildProj.runs[0]?.delegatedTaskId, adoptedDone.taskId);

          // 3. Adopt active mcp:launch top-level thread with a pending question -> clears workspace rows,
          // re-notifies target parent on pending question, and wakes target parent on completion.
          const activeChildBefore = yield* orchestrator.getThreadProjection(activeLaunchId);
          const activeChildRun = activeChildBefore.runs[0]!;
          const pendingQuestionId = RuntimeRequestId.make("req:adopted-question-1");
          yield* eventSink.write({
            events: [
              {
                id: EventId.make("event:adopted-question-1"),
                type: "runtime-request.updated",
                threadId: activeLaunchId,
                runId: activeChildRun.id,
                nodeId: activeChildRun.rootNodeId!,
                providerInstanceId: instanceId,
                occurredAt: now,
                payload: {
                  id: pendingQuestionId,
                  nodeId: activeChildRun.rootNodeId!,
                  providerTurnId: activeChildBefore.providerTurns[0]?.id ?? null,
                  nativeRequestRef: null,
                  kind: "user_input",
                  status: "pending",
                  responseCapability: {
                    type: "live",
                    providerSessionId: ProviderSessionId.make(`provider-session:${activeLaunchId}`),
                  },
                  createdAt: now,
                  resolvedAt: null,
                },
              },
            ],
          });

          const adoptedActive = yield* mcpService.reparentTask(scopeFor(parentId), {
            childThreadId: activeLaunchId,
            targetParentThreadId: parentId,
            clientRequestId: "adopt-active-launch",
          });
          assert.isNull(adoptedActive.previousParentThreadId);
          assert.deepStrictEqual(adoptedActive.previousTaskIds, []);
          assert.strictEqual(adoptedActive.targetParentThreadId, parentId);
          assert.isNotNull(adoptedActive.taskId);
          assert.strictEqual(adoptedActive.status, "running");
          assert.deepStrictEqual(
            yield* workspaceStore.listByThreadId(activeLaunchId),
            [],
            "Adopting a top-level thread must clear its standalone workspace affinity rows",
          );

          // Trigger question reactor for the emitted target_parent subagent.reparented event.
          const reparentEvents = yield* orchestrator
            .streamStoredEventsFrom({ threadId: parentId, afterSequence: 0 })
            .pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "subagent.reparented" &&
                  stored.event.payload.childThreadId === activeLaunchId,
              ),
              Stream.take(1),
              Stream.runCollect,
            );
          for (const stored of reparentEvents) {
            yield* questionReactor.handle(stored.event);
          }
          const parentAfterQuestion = yield* orchestrator.getThreadProjection(parentId);
          assert.isDefined(
            parentAfterQuestion.runs.find(
              (run) =>
                run.status === "queued" &&
                run.userMessageId ===
                  MessageId.make(
                    `message:delegated-task-question:${parentId}:${pendingQuestionId}`,
                  ),
            ),
            "Target parent must be woken for a pending question on the adopted thread",
          );

          // Complete activeLaunchId -> wakes parentId with its result.
          const activeTurn = turns.find((entry) => entry.turn.threadId === activeLaunchId)!;
          const parentReceivedActive = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId === parentId &&
              event.type === "subagent.updated" &&
              event.payload.id === adoptedActive.taskId &&
              event.payload.status === "completed",
          );
          yield* completeTurn(activeTurn, "Adopted active task finished.");
          yield* Fiber.join(parentReceivedActive);
          yield* worker.drain();
          const parentAfterComplete = yield* orchestrator.getThreadProjection(parentId);
          const completedActiveTask = parentAfterComplete.subagents.find(
            (s) => s.id === adoptedActive.taskId,
          )!;
          assert.strictEqual(completedActiveTask.result, "Adopted active task finished.");
          assert.isTrue(
            parentAfterComplete.runs.some(
              (run) =>
                run.delegatedCompletion?.delivery?.taskIds.includes(adoptedActive.taskId!) === true,
            ),
            "Target parent must receive a completion wake when an adopted active thread finishes",
          );

          // 4. Non-owner caller (otherCallerId) reparents doneLaunchId from parentId to otherCallerId.
          const movedByNonOwner = yield* mcpService.reparentTask(scopeFor(otherCallerId), {
            childThreadId: doneLaunchId,
            targetParentThreadId: otherCallerId,
            clientRequestId: "non-owner-reparent",
          });
          assert.strictEqual(movedByNonOwner.previousParentThreadId, parentId);
          assert.strictEqual(movedByNonOwner.targetParentThreadId, otherCallerId);
          assert.strictEqual(
            (yield* orchestrator.getThreadProjection(doneLaunchId)).thread.lineage.parentThreadId,
            otherCallerId,
          );

          // 5. Promote a delegated subagent (without prior spawnedBy) -> records spawnedBy from previous parent,
          // and re-adopting it back works cleanly!
          const parentRun = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
          const freshChildStarted = yield* waitForDomainEvent(
            orchestrator,
            (event) =>
              event.threadId !== parentId &&
              event.type === "provider-turn.updated" &&
              event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "delegated_task.request",
            commandId: CommandId.make("cmd:delegate-for-promote"),
            parentThreadId: parentId,
            parentRunId: parentRun.id,
            parentNodeId: parentRun.rootNodeId!,
            task: "Promotable child",
            title: "Promotable child",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          yield* Fiber.join(freshChildStarted);
          const promotableTask = (yield* orchestrator.getThreadProjection(parentId)).subagents.find(
            (s) => s.title === "Promotable child",
          )!;
          const promotableThreadId = promotableTask.childThreadId!;

          const promoted = yield* mcpService.reparentTask(scopeFor(parentId), {
            taskId: promotableTask.id,
            targetParentThreadId: null,
            clientRequestId: "promote-with-spawner",
          });
          assert.isNull(promoted.targetParentThreadId);
          assert.strictEqual(promoted.previousParentThreadId, parentId);
          const promotedProj = yield* orchestrator.getThreadProjection(promotableThreadId);
          assert.deepStrictEqual(promotedProj.thread.spawnedBy, {
            threadId: parentId,
            title: "Parent coordinator",
          });

          // Re-adopt the promoted thread back under otherCallerId cleanly.
          const readopted = yield* mcpService.reparentTask(scopeFor(otherCallerId), {
            childThreadId: promotableThreadId,
            targetParentThreadId: otherCallerId,
            clientRequestId: "readopt-promoted",
          });
          assert.isNull(readopted.previousParentThreadId);
          assert.strictEqual(readopted.targetParentThreadId, otherCallerId);
          assert.isNotNull(readopted.taskId);
          assert.strictEqual(
            (yield* orchestrator.getThreadProjection(promotableThreadId)).thread.lineage
              .parentThreadId,
            otherCallerId,
          );
        }).pipe(Effect.provide(makeTestLayer(adapter)));
      }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
  );
});
