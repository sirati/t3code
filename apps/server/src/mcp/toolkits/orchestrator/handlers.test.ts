import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import { PostboxId } from "@t3tools/contracts/agentCity";
import {
  EnvironmentId,
  IsoDateTime,
  MessageId,
  NonNegativeInt,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as AgentCityService from "../../../agentCity/AgentCityService.ts";
import * as AgentCityStore from "../../../agentCity/AgentCityStore.ts";
import * as AsyncInboxService from "../../../agentCity/AsyncInboxService.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";
import * as ThreadMetadataMcpService from "../../ThreadMetadataMcpService.ts";
import * as OrchestratorHandlers from "./handlers.ts";
import { OrchestratorToolkit } from "./tools.ts";

const ENV_ID = EnvironmentId.make("env:orch-async-test");
const PROJECT_ID = ProjectId.make("project:orch-async");
const INSTANCE_ID = ProviderInstanceId.make("antigravity");
const ISSUED_AT_MS = 1_766_487_600_000;

interface MockThreadShell {
  readonly id: ThreadId;
  readonly projectId: ProjectId;
  readonly title: string;
  readonly providerInstanceId: ProviderInstanceId;
  readonly modelSelection: { readonly instanceId: ProviderInstanceId; readonly model: string };
  readonly runtimeMode: "full-access";
  readonly interactionMode: "default";
  readonly branch: null;
  readonly worktreePath: null;
  readonly lineage: {
    readonly parentThreadId: null;
    readonly relationshipToParent: null;
    readonly rootThreadId: ThreadId;
  };
  readonly creationSource: "web";
  readonly latestRunId: RunId | null;
  activeRunId: RunId | null;
  activityRunStatus: "running" | null;
  status: "idle" | "running";
  readonly pendingBackgroundTasks: ReadonlyArray<never>;
  readonly archivedAt: null;
  readonly deletedAt: null;
}

function makeThreadShell(id: ThreadId, title: string, activeRunId: RunId | null): MockThreadShell {
  return {
    id,
    projectId: PROJECT_ID,
    title,
    providerInstanceId: INSTANCE_ID,
    modelSelection: { instanceId: INSTANCE_ID, model: "gemini-4-neon" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: id,
    },
    creationSource: "web",
    latestRunId: activeRunId,
    activeRunId,
    activityRunStatus: activeRunId === null ? null : "running",
    status: activeRunId === null ? "idle" : "running",
    pendingBackgroundTasks: [],
    archivedAt: null,
    deletedAt: null,
  };
}

function makeAgentScope(threadId: ThreadId): McpInvocationContext.McpInvocationScope {
  return {
    environmentId: ENV_ID,
    capabilities: new Set(["orchestration"]),
    issuedAt: ISSUED_AT_MS,
    requestNamespace: `ns:${threadId}`,
    thread: {
      threadId,
      providerSessionId: `session:${threadId}`,
      providerInstanceId: INSTANCE_ID,
    },
    client: undefined,
  };
}

function makeExternalClientScope(label: string): McpInvocationContext.McpInvocationScope {
  return {
    environmentId: ENV_ID,
    capabilities: new Set(["orchestration"]),
    issuedAt: ISSUED_AT_MS,
    requestNamespace: `ext:${label}`,
    thread: undefined,
    client: {
      sessionId: `client:${label}`,
      label,
      access: "full-access",
    },
  };
}

function makeTestSetup() {
  const senderThread = ThreadId.make("thread:sender-agent");
  const targetThread = ThreadId.make("thread:target-agent");
  const idleThread = ThreadId.make("thread:idle-agent");
  const targetRunId = RunId.make("run:target-active");

  const shells = new Map<ThreadId, MockThreadShell>([
    [senderThread, makeThreadShell(senderThread, "Sender Agent", RunId.make("run:sender-active"))],
    [targetThread, makeThreadShell(targetThread, "Target Agent", targetRunId)],
    [idleThread, makeThreadShell(idleThread, "Idle Agent", null)],
  ]);

  const directMcpSendCalls: Array<{
    readonly threadId: ThreadId;
    readonly message: string;
    readonly mode?: string | undefined;
  }> = [];
  const fallbackDispatches: Array<{
    readonly threadId: ThreadId;
    readonly text: string;
    readonly mode: string;
    readonly senderThreadId?: ThreadId | undefined;
  }> = [];

  const threadMgmt = {
    getThreadShell: (id: ThreadId) => Effect.succeed(shells.get(id) ?? null),
    getThreadRecords: () => Effect.succeed({ runs: [], nodes: [], turnItems: [], subagents: [] }),
    sendToThread: (input: {
      readonly threadId: ThreadId;
      readonly text: string;
      readonly mode: string;
      readonly senderThreadId?: ThreadId;
    }) =>
      Effect.sync(() => {
        fallbackDispatches.push({
          threadId: input.threadId,
          text: input.text,
          mode: input.mode,
          ...(input.senderThreadId === undefined ? {} : { senderThreadId: input.senderThreadId }),
        });
        return {
          run: { id: RunId.make("run:fallback"), status: "running" as const },
          delivery: input.mode === "steer" ? ("steered" as const) : ("queued" as const),
          dispatch: { storedEvents: [] },
        };
      }),
  } as unknown as ThreadManagement.ThreadManagementService["Service"];

  const orchestratorMcp = {
    sendToThread: (
      _scope: McpInvocationContext.McpInvocationScope,
      input: {
        readonly threadId: ThreadId;
        readonly message: string;
        readonly mode?: string;
      },
    ) =>
      Effect.sync(() => {
        directMcpSendCalls.push({
          threadId: input.threadId,
          message: input.message,
          mode: input.mode,
        });
        return {
          threadId: input.threadId,
          messageId: MessageId.make("msg:direct"),
          runId: shells.get(input.threadId)?.activeRunId ?? RunId.make("run:started"),
          status: "running" as const,
          delivery: input.mode === "restart" ? ("restarted" as const) : ("started" as const),
        };
      }),
  } as unknown as OrchestratorMcpService.OrchestratorMcpService["Service"];

  const baseLayer = Layer.mergeAll(
    Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt),
    Layer.succeed(OrchestratorMcpService.OrchestratorMcpService, orchestratorMcp),
    Layer.succeed(ThreadMetadataMcpService.ThreadMetadataMcpService, {} as never),
    Layer.succeed(RemoteDelegation.RemoteDelegation, {
      followUp: (_scope: unknown, _env: unknown, _input: unknown, sent: unknown) =>
        Effect.succeed(sent),
    } as unknown as RemoteDelegation.RemoteDelegation["Service"]),
    Layer.succeed(AsyncInboxService.AsyncInboxBaseUrlOverride, "http://127.0.0.1:4999"),
    NodeCrypto.layer,
  );

  const asyncInboxLayer = AsyncInboxService.layer.pipe(Layer.provideMerge(baseLayer));
  const fullLayer = McpToolAccess.HandlersLayer.layer(OrchestratorHandlers.layer).pipe(
    Layer.provideMerge(asyncInboxLayer),
  );

  return {
    senderThread,
    targetThread,
    idleThread,
    targetRunId,
    shells,
    directMcpSendCalls,
    fallbackDispatches,
    fullLayer,
  };
}

describe("Orchestrator t3_thread_send async inbox routing", () => {
  it.effect(
    "routes inter-agent and external MCP tool messages into an active verified async inbox listener and cancels 1-minute fallback on ack",
    () =>
      Effect.gen(function* () {
        const setup = makeTestSetup();

        yield* Effect.gen(function* () {
          const handlers = yield* OrchestratorToolkit;
          const asyncInbox = yield* AsyncInboxService.AsyncInboxService;

          const callSend = (
            params: Parameters<typeof handlers.handle<"t3_thread_send">>[1],
            scope: McpInvocationContext.McpInvocationScope,
          ) =>
            handlers.handle("t3_thread_send", params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          // 1. Target starts a verified background terminal HTTP listener.
          const minted1 = yield* asyncInbox.mintListener({ threadId: setup.targetThread });
          expect(minted1).not.toBeNull();
          const wait1 = yield* Effect.forkChild(
            asyncInbox.handleWaitRequest({
              threadId: setup.targetThread,
              token: minted1!.token,
              listenerId: minted1!.listenerId,
            }),
          );
          yield* Effect.yieldNow;

          // 2. Inter-agent t3_thread_send (mode: "auto") delivers asynchronously without disrupting chat!
          const agentSendRes = yield* callSend(
            {
              threadId: setup.targetThread,
              message: "Please review the migration PR when ready.",
              mode: "auto",
            },
            makeAgentScope(setup.senderThread),
          );
          expect(agentSendRes.isFailure).toBe(false);
          expect(setup.directMcpSendCalls).toHaveLength(0);
          expect(agentSendRes.result).toMatchObject({
            threadId: setup.targetThread,
            runId: setup.targetRunId,
            delivery: "steered",
            read: false,
          });

          const waited1 = yield* Fiber.join(wait1);
          expect(waited1.status).toBe(200);
          expect(waited1.body.status).toBe("messages");
          if (waited1.body.status === "messages") {
            expect(waited1.body.messages).toHaveLength(1);
            expect(waited1.body.messages[0]?.sourceKind).toBe("thread_send");
            expect(waited1.body.messages[0]?.fromThreadId).toBe(setup.senderThread);
            expect(waited1.body.messages[0]?.fromLabel).toBe("Sender Agent");
            expect(waited1.body.messages[0]?.fromLink).toContain(setup.senderThread);
            expect(waited1.body.messages[0]?.body).toBe(
              "Please review the migration PR when ready.",
            );

            // Acknowledge cancels fallback timer.
            const ack = yield* asyncInbox.receiveNonBlocking({
              threadId: setup.targetThread,
              action: "ack",
              ackDeliveryIds: [...waited1.body.ackDeliveryIds],
            });
            expect(ack.acknowledgedCount).toBe(1);
          }

          // 3. External MCP tool calling t3_thread_send (mode: "steer") routes with sourceKind: "external_tool".
          const minted2 = yield* asyncInbox.mintListener({ threadId: setup.targetThread });
          const wait2 = yield* Effect.forkChild(
            asyncInbox.handleWaitRequest({
              threadId: setup.targetThread,
              token: minted2!.token,
              listenerId: minted2!.listenerId,
            }),
          );
          yield* Effect.yieldNow;

          const extSendRes = yield* callSend(
            {
              threadId: setup.targetThread,
              message: "External webhook build succeeded.",
              mode: "steer",
            },
            makeExternalClientScope("github-ci-client"),
          );
          expect(extSendRes.isFailure).toBe(false);
          expect(setup.directMcpSendCalls).toHaveLength(0);

          const waited2 = yield* Fiber.join(wait2);
          expect(waited2.status).toBe(200);
          expect(waited2.body.status).toBe("messages");
          if (waited2.body.status === "messages") {
            expect(waited2.body.messages[0]?.sourceKind).toBe("external_tool");
            expect(waited2.body.messages[0]?.fromThreadId).toBeNull();
            expect(waited2.body.messages[0]?.fromLabel).toBe("github-ci-client");

            yield* asyncInbox.receiveNonBlocking({
              threadId: setup.targetThread,
              action: "ack",
              ackDeliveryIds: [...waited2.body.ackDeliveryIds],
            });
          }

          // Advance past 1 minute: neither acknowledged delivery falls back to chat!
          yield* TestClock.adjust(Duration.seconds(90));
          yield* Effect.yieldNow;
          expect(setup.fallbackDispatches).toHaveLength(0);
        }).pipe(Effect.provide(setup.fullLayer));
      }),
  );

  it.effect(
    "fires the 1-minute steer fallback if a t3_thread_send async inbox delivery is not acknowledged within 60s",
    () =>
      Effect.gen(function* () {
        const setup = makeTestSetup();

        yield* Effect.gen(function* () {
          const handlers = yield* OrchestratorToolkit;
          const asyncInbox = yield* AsyncInboxService.AsyncInboxService;

          const minted = yield* asyncInbox.mintListener({ threadId: setup.targetThread });
          const waitFiber = yield* Effect.forkChild(
            asyncInbox.handleWaitRequest({
              threadId: setup.targetThread,
              token: minted!.token,
              listenerId: minted!.listenerId,
            }),
          );
          yield* Effect.yieldNow;

          const sendRes = yield* handlers
            .handle("t3_thread_send", {
              threadId: setup.targetThread,
              message: "Urgent schema blocker!",
              mode: "steer",
            })
            .pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(
                McpInvocationContext.McpInvocationContext,
                makeAgentScope(setup.senderThread),
              ),
            );
          expect(sendRes.isFailure).toBe(false);
          expect(setup.directMcpSendCalls).toHaveLength(0);

          const waited = yield* Fiber.join(waitFiber);
          expect(waited.status).toBe(200);
          expect(waited.body.status).toBe("messages");

          // At 59s, still not steered into chat.
          yield* TestClock.adjust(Duration.seconds(59));
          yield* Effect.yieldNow;
          expect(setup.fallbackDispatches).toHaveLength(0);

          // At 60s without acknowledgement, original dispatch falls back into chat!
          yield* TestClock.adjust(Duration.seconds(1));
          yield* Effect.yieldNow;
          expect(setup.fallbackDispatches).toHaveLength(1);
          expect(setup.fallbackDispatches[0]).toEqual({
            threadId: setup.targetThread,
            text: "Urgent schema blocker!",
            mode: "steer",
            senderThreadId: setup.senderThread,
          });
        }).pipe(Effect.provide(setup.fullLayer));
      }),
  );

  it.effect(
    "preserves exact existing t3_thread_send behavior when no verified listener is active, target is idle, or mode is restart/freshContext/queue",
    () =>
      Effect.gen(function* () {
        const setup = makeTestSetup();

        yield* Effect.gen(function* () {
          const handlers = yield* OrchestratorToolkit;
          const asyncInbox = yield* AsyncInboxService.AsyncInboxService;

          const callSend = (
            params: Parameters<typeof handlers.handle<"t3_thread_send">>[1],
            scope: McpInvocationContext.McpInvocationScope,
          ) =>
            handlers.handle("t3_thread_send", params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          const senderScope = makeAgentScope(setup.senderThread);

          // 1. Target called receiveNonBlocking (minted token) but NEVER started the background listener -> direct send!
          yield* asyncInbox.receiveNonBlocking({ threadId: setup.targetThread });
          const noListenerRes = yield* callSend(
            { threadId: setup.targetThread, message: "No listener yet", mode: "auto" },
            senderScope,
          );
          expect(noListenerRes.isFailure).toBe(false);
          expect(setup.directMcpSendCalls).toHaveLength(1);

          // 2. Idle target thread -> direct send!
          const idleRes = yield* callSend(
            { threadId: setup.idleThread, message: "Wake idle thread", mode: "auto" },
            senderScope,
          );
          expect(idleRes.isFailure).toBe(false);
          expect(setup.directMcpSendCalls).toHaveLength(2);

          // 3. Even WITH an active verified listener, mode="restart", mode="queue", and freshContext=true bypass async inbox!
          const minted = yield* asyncInbox.mintListener({ threadId: setup.targetThread });
          const waitFiber = yield* Effect.forkChild(
            asyncInbox.handleWaitRequest({
              threadId: setup.targetThread,
              token: minted!.token,
              listenerId: minted!.listenerId,
            }),
          );
          yield* Effect.yieldNow;

          yield* callSend(
            { threadId: setup.targetThread, message: "Restart now", mode: "restart" },
            senderScope,
          );
          yield* callSend(
            { threadId: setup.targetThread, message: "Queue for next turn", mode: "queue" },
            senderScope,
          );
          yield* callSend(
            {
              threadId: setup.targetThread,
              message: "Fresh context turn",
              mode: "auto",
              freshContext: true,
            },
            senderScope,
          );
          expect(setup.directMcpSendCalls).toHaveLength(5);

          // Cleanly close the waiting fiber.
          yield* asyncInbox.unregisterThread(setup.targetThread);
          const closed = yield* Fiber.join(waitFiber);
          expect(closed.body.status).toBe("unregistered");
        }).pipe(Effect.provide(setup.fullLayer));
      }),
  );

  it.effect(
    "rejects direct t3_thread_send to postbox-base and postbox-triage threads even when an active async inbox listener exists",
    () =>
      Effect.gen(function* () {
        const setup = makeTestSetup();
        const postboxBaseThread = ThreadId.make("postbox-base:async-guarded");
        const postboxTriageThread = ThreadId.make("postbox-triage:async-guarded");
        setup.shells.set(
          postboxBaseThread,
          makeThreadShell(postboxBaseThread, "[Postbox] Guarded", RunId.make("run:base-active")),
        );
        setup.shells.set(
          postboxTriageThread,
          makeThreadShell(
            postboxTriageThread,
            "[Postbox Triage] Guarded",
            RunId.make("run:triage-active"),
          ),
        );

        yield* Effect.gen(function* () {
          const handlers = yield* OrchestratorToolkit;
          const asyncInbox = yield* AsyncInboxService.AsyncInboxService;
          const senderScope = makeAgentScope(setup.senderThread);

          const callSend = (params: Parameters<typeof handlers.handle<"t3_thread_send">>[1]) =>
            handlers.handle("t3_thread_send", params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, senderScope),
            );

          const baseMint = yield* asyncInbox.mintListener({ threadId: postboxBaseThread });
          const baseWait = yield* Effect.forkChild(
            asyncInbox.handleWaitRequest({
              threadId: postboxBaseThread,
              token: baseMint!.token,
              listenerId: baseMint!.listenerId,
            }),
          );
          const triageMint = yield* asyncInbox.mintListener({ threadId: postboxTriageThread });
          const triageWait = yield* Effect.forkChild(
            asyncInbox.handleWaitRequest({
              threadId: postboxTriageThread,
              token: triageMint!.token,
              listenerId: triageMint!.listenerId,
            }),
          );
          yield* Effect.yieldNow;

          const baseRes = yield* callSend({
            threadId: postboxBaseThread,
            message: "Direct send to postbox base",
            mode: "auto",
          });
          expect(baseRes.isFailure).toBe(true);
          expect(baseRes.result).toMatchObject({ code: "thread_not_sendable" });
          expect((baseRes.result as { message: string }).message).toContain("t3_thread_send");
          expect((baseRes.result as { message: string }).message).not.toContain(
            "t3_mailbox_instruct",
          );

          const triageRes = yield* callSend({
            threadId: postboxTriageThread,
            message: "Direct send to postbox triage",
            mode: "auto",
          });
          expect(triageRes.isFailure).toBe(true);
          expect(triageRes.result).toMatchObject({ code: "thread_not_sendable" });
          expect((triageRes.result as { message: string }).message).toContain("t3_thread_send");
          expect((triageRes.result as { message: string }).message).not.toContain("t3_mailbox");

          expect(setup.directMcpSendCalls).toHaveLength(0);
          expect(setup.fallbackDispatches).toHaveLength(0);

          yield* asyncInbox.unregisterThread(postboxBaseThread);
          yield* asyncInbox.unregisterThread(postboxTriageThread);
          yield* Fiber.join(baseWait);
          yield* Fiber.join(triageWait);
        }).pipe(Effect.provide(setup.fullLayer));
      }),
  );

  it.effect(
    "does not bypass an enabled Postbox into asyncInbox when the recipient also has an active verified async inbox listener",
    () =>
      Effect.gen(function* () {
        const setup = makeTestSetup();
        const postboxBaseThread = ThreadId.make("postbox-base:owner-with-listener");
        setup.shells.set(postboxBaseThread, makeThreadShell(postboxBaseThread, "[postbox]", null));
        const cityStoreLayer = AgentCityStore.layer.pipe(
          Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" })),
        );
        const stubCityServiceLayer = Layer.succeed(
          AgentCityService.AgentCityService,
          {} as unknown as AgentCityService.AgentCityServiceShape,
        );
        const layerWithPostbox = Layer.mergeAll(
          setup.fullLayer,
          cityStoreLayer,
          stubCityServiceLayer,
        );

        yield* Effect.gen(function* () {
          const handlers = yield* OrchestratorToolkit;
          const asyncInbox = yield* AsyncInboxService.AsyncInboxService;
          const cityStore = yield* AgentCityStore.AgentCityStore;

          yield* cityStore.upsertMailbox({
            postboxId: PostboxId.make("postbox:owner-with-listener"),
            ownerThreadId: setup.targetThread,
            baseThreadId: postboxBaseThread,
            cityId: null,
            harness: null,
            modelSelection: { instanceId: INSTANCE_ID, model: "gemini-4-neon" },
            fallbackChain: [],
            activeFallbackIndex: NonNegativeInt.make(0),
            baseForkRunId: null,
            additionalInstructions: [],
            enabled: true,
            now: IsoDateTime.make("2026-12-25T00:00:00.000Z"),
          });

          const mint = yield* asyncInbox.mintListener({ threadId: setup.targetThread });
          const waitFiber = yield* Effect.forkChild(
            asyncInbox.handleWaitRequest({
              threadId: setup.targetThread,
              token: mint!.token,
              listenerId: mint!.listenerId,
            }),
          );
          yield* Effect.yieldNow;

          const res = yield* handlers
            .handle("t3_thread_send", {
              threadId: setup.targetThread,
              message: "Must go through Postbox triage first",
              mode: "auto",
            })
            .pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(
                McpInvocationContext.McpInvocationContext,
                makeAgentScope(setup.senderThread),
              ),
            );
          expect(res.isFailure).toBe(false);
          // Delegated to OrchestratorMcpService.sendToThread (Postbox routing) instead of bypassing into asyncInbox.
          expect(setup.directMcpSendCalls).toHaveLength(1);
          expect(setup.directMcpSendCalls[0]?.threadId).toBe(setup.targetThread);

          yield* asyncInbox.unregisterThread(setup.targetThread);
          yield* Fiber.join(waitFiber);
        }).pipe(Effect.provide(layerWithPostbox));
      }),
  );
});
