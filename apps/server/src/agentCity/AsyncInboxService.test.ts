// oxlint-disable effecttsgo/node-builtin-import -- Real loopback HTTP integration test uses node:http.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { describe, expect, it } from "@effect/vitest";
import { MailboxDeliveryId } from "@t3tools/contracts/agentCity";
import {
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ExecutionNode,
  OrchestrationV2Run,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import {
  ASYNC_INBOX_LISTENER_ID_PARAM,
  ASYNC_INBOX_WAIT_PATH,
  AsyncInboxBaseUrlOverride,
  AsyncInboxService,
  buildAsyncInboxListenerCommand,
  handleAsyncInboxWaitRequest,
  isCommandExecutionFromSubagent,
  layer as asyncInboxLayer,
  routeLayer as asyncInboxRouteLayer,
  subagentForbiddenMessage,
} from "./AsyncInboxService.ts";
import { DEFAULT_STEER_FALLBACK_TIMEOUT_MS } from "./MailboxInboxBroker.ts";

const NOW = DateTime.makeUnsafe("2026-12-23T11:00:00.000Z");
const INSTANCE_ID = ProviderInstanceId.make("antigravity");
const PROJECT_ID = ProjectId.make("project:async-inbox-test");

interface MockThreadRecords {
  runs: OrchestrationV2Run[];
  nodes: OrchestrationV2ExecutionNode[];
  turnItems: OrchestrationV2TurnItem[];
  subagents: OrchestrationV2Subagent[];
  activeRunId: RunId | null;
}

function makeRun(input: {
  readonly id: RunId;
  readonly threadId: ThreadId;
  readonly rootNodeId: NodeId;
  readonly status?: OrchestrationV2Run["status"];
  readonly providerThreadId?: ProviderThreadId | null;
  readonly ordinal?: number;
}): OrchestrationV2Run {
  return {
    id: input.id,
    threadId: input.threadId,
    ordinal: input.ordinal ?? 1,
    providerInstanceId: INSTANCE_ID,
    modelSelection: { instanceId: INSTANCE_ID, model: "gemini-4-neon" },
    providerThreadId: input.providerThreadId ?? ProviderThreadId.make(`pt:${input.threadId}`),
    userMessageId: MessageId.make(`msg:${input.id}`),
    rootNodeId: input.rootNodeId,
    activeAttemptId: null,
    status: input.status ?? "running",
    requestedAt: NOW,
    startedAt: NOW,
    completedAt: null,
    checkpointId: null,
    contextHandoffId: null,
  };
}

function makeNode(input: {
  readonly id: NodeId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly parentNodeId: NodeId | null;
  readonly rootNodeId: NodeId;
  readonly kind: OrchestrationV2ExecutionNode["kind"];
}): OrchestrationV2ExecutionNode {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    parentNodeId: input.parentNodeId,
    rootNodeId: input.rootNodeId,
    kind: input.kind,
    status: "running",
    countsForRun: input.kind === "root_turn",
    providerThreadId: ProviderThreadId.make(`pt:${input.threadId}`),
    providerTurnId: null,
    nativeItemRef: null,
    runtimeRequestId: null,
    checkpointScopeId: null,
    startedAt: NOW,
    completedAt: null,
  };
}

function makeCommandItem(input: {
  readonly id: string;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly nodeId: NodeId | null;
  readonly command: string;
  readonly providerThreadId?: ProviderThreadId | null;
}): Extract<OrchestrationV2TurnItem, { readonly type: "command_execution" }> {
  return {
    id: TurnItemId.make(input.id),
    threadId: input.threadId,
    runId: input.runId,
    nodeId: input.nodeId,
    providerThreadId: input.providerThreadId ?? ProviderThreadId.make(`pt:${input.threadId}`),
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 1,
    status: "running",
    title: null,
    startedAt: NOW,
    completedAt: null,
    updatedAt: NOW,
    type: "command_execution",
    input: input.command,
  };
}

function makeHarness() {
  const recordsByThread = new Map<ThreadId, MockThreadRecords>();

  const registerThread = (input: {
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly rootNodeId?: NodeId;
    readonly status?: OrchestrationV2Run["status"];
  }) => {
    const rootNodeId = input.rootNodeId ?? NodeId.make(`node:root:${input.runId}`);
    const run = makeRun({
      id: input.runId,
      threadId: input.threadId,
      rootNodeId,
      ...(input.status === undefined ? {} : { status: input.status }),
    });
    const rootNode = makeNode({
      id: rootNodeId,
      threadId: input.threadId,
      runId: input.runId,
      parentNodeId: null,
      rootNodeId,
      kind: "root_turn",
    });
    recordsByThread.set(input.threadId, {
      runs: [run],
      nodes: [rootNode],
      turnItems: [],
      subagents: [],
      activeRunId: input.status === undefined || input.status === "running" ? input.runId : null,
    });
    return { run, rootNodeId };
  };

  const threadMgmt = {
    getThreadShell: (threadId: ThreadId) =>
      Effect.sync(() => {
        const entry = recordsByThread.get(threadId);
        if (entry === undefined) return null;
        return {
          id: threadId,
          projectId: PROJECT_ID,
          title: `Thread ${threadId}`,
          providerInstanceId: INSTANCE_ID,
          modelSelection: { instanceId: INSTANCE_ID, model: "gemini-4-neon" },
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          branch: null,
          worktreePath: null,
          lineage: {
            parentThreadId: null,
            relationshipToParent: null,
            rootThreadId: threadId,
          },
          latestRunId: entry.runs.at(-1)?.id ?? null,
          activeRunId: entry.activeRunId,
          activityRunStatus: entry.activeRunId === null ? null : ("running" as const),
          status: entry.activeRunId === null ? ("idle" as const) : ("running" as const),
          deletedAt: null,
          archivedAt: null,
        };
      }),
    getThreadRecords: (threadId: ThreadId) =>
      Effect.sync(() => {
        const entry = recordsByThread.get(threadId);
        return {
          runs: entry?.runs ?? [],
          nodes: entry?.nodes ?? [],
          turnItems: entry?.turnItems ?? [],
          subagents: entry?.subagents ?? [],
        };
      }),
  } as unknown as ThreadManagement.ThreadManagementService["Service"];

  const layer = asyncInboxLayer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt),
        Layer.succeed(AsyncInboxBaseUrlOverride, "http://127.0.0.1:4321"),
        NodeCrypto.layer,
      ),
    ),
  );

  return { recordsByThread, registerThread, layer, threadManagement: threadMgmt };
}

describe("AsyncInboxService", () => {
  it("classifies root-node vs native-subagent command_execution items accurately", () => {
    const threadId = ThreadId.make("thread:guard-unit");
    const runId = RunId.make("run:guard-unit");
    const rootNodeId = NodeId.make("node:root");
    const rootToolNodeId = NodeId.make("node:root-tool");
    const subagentNodeId = NodeId.make("node:subagent-1");
    const subagentToolNodeId = NodeId.make("node:subagent-tool-1");
    const unknownNodeId = NodeId.make("node:unknown-non-root");
    const run = makeRun({ id: runId, threadId, rootNodeId });

    const nodes: OrchestrationV2ExecutionNode[] = [
      makeNode({
        id: rootNodeId,
        threadId,
        runId,
        parentNodeId: null,
        rootNodeId,
        kind: "root_turn",
      }),
      makeNode({
        id: rootToolNodeId,
        threadId,
        runId,
        parentNodeId: rootNodeId,
        rootNodeId,
        kind: "tool_call",
      }),
      makeNode({
        id: subagentNodeId,
        threadId,
        runId,
        parentNodeId: rootNodeId,
        rootNodeId,
        kind: "subagent",
      }),
      makeNode({
        id: subagentToolNodeId,
        threadId,
        runId,
        parentNodeId: subagentNodeId,
        rootNodeId,
        kind: "tool_call",
      }),
    ];

    expect(
      isCommandExecutionFromSubagent({
        item: makeCommandItem({
          id: "cmd:1",
          threadId,
          runId,
          nodeId: rootNodeId,
          command: "curl",
        }),
        run,
        nodes,
      }),
    ).toBe(false);

    expect(
      isCommandExecutionFromSubagent({
        item: makeCommandItem({
          id: "cmd:2",
          threadId,
          runId,
          nodeId: rootToolNodeId,
          command: "curl",
        }),
        run,
        nodes,
      }),
    ).toBe(false);

    expect(
      isCommandExecutionFromSubagent({
        item: makeCommandItem({
          id: "cmd:3",
          threadId,
          runId,
          nodeId: subagentNodeId,
          command: "curl",
        }),
        run,
        nodes,
      }),
    ).toBe(true);

    expect(
      isCommandExecutionFromSubagent({
        item: makeCommandItem({
          id: "cmd:4",
          threadId,
          runId,
          nodeId: subagentToolNodeId,
          command: "curl",
        }),
        run,
        nodes,
      }),
    ).toBe(true);

    expect(
      isCommandExecutionFromSubagent({
        item: makeCommandItem({
          id: "cmd:5",
          threadId,
          runId,
          nodeId: unknownNodeId,
          command: "curl",
        }),
        run,
        nodes,
      }),
    ).toBe(true);
  });

  it.effect(
    "never blocks synchronously on receiveNonBlocking, mints a run-scoped background command, wakes on messages, and cancels 1-minute fallback on ack",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness();
        const threadId = ThreadId.make("thread:main-listen");
        const runId = RunId.make("run:listen-1");
        const { rootNodeId } = harness.registerThread({ threadId, runId });

        yield* Effect.gen(function* () {
          const service = yield* AsyncInboxService;

          // Calling receiveNonBlocking with a huge waitMs MUST return immediately without sleeping.
          const recv = yield* service.receiveNonBlocking({
            threadId,
            waitMs: 180_000,
          });
          expect(recv.nonBlocking).toBe(true);
          expect(recv.timedOut).toBe(false);
          expect(recv.ignoredWaitMs).toBe(180_000);
          expect(recv.listenerActive).toBe(false);
          expect(recv.warning).toContain("never blocks synchronously");
          expect(recv.listener).not.toBeNull();
          expect(recv.listener?.threadId).toBe(threadId);
          expect(recv.listener?.runId).toBe(runId);
          expect(recv.listener?.command).toContain("curl -sS --no-buffer");
          expect(recv.listener?.command).toContain(ASYNC_INBOX_WAIT_PATH);
          expect(recv.listener?.command).toContain(ASYNC_INBOX_LISTENER_ID_PARAM);
          expect(recv.listener?.instruction).toContain("NEVER block synchronously");
          expect(recv.listener?.isolationNotice).toContain(threadId);
          expect(recv.listener?.isolationNotice).toContain("native subagents");

          const parsedUrl = new URL(recv.listener!.waitUrl);
          const token = parsedUrl.searchParams.get("token")!;
          const listenerId = parsedUrl.searchParams.get(ASYNC_INBOX_LISTENER_ID_PARAM)!;
          expect(token.length).toBeGreaterThanOrEqual(32);
          // Token MUST NOT be placed into process.env.
          expect(Object.values(process.env)).not.toContain(token);

          // Record a legitimate root-node command_execution running this listener.
          harness.recordsByThread.get(threadId)!.turnItems.push(
            makeCommandItem({
              id: "cmd:root-listener",
              threadId,
              runId,
              nodeId: rootNodeId,
              command: recv.listener!.command,
            }),
          );

          // Start long-poll wait.
          const waitFiber = yield* Effect.forkChild(
            service.handleWaitRequest({ threadId, token, listenerId }),
          );
          yield* Effect.yieldNow;
          expect(yield* service.hasActiveVerifiedListener(threadId, runId)).toBe(true);

          // Deliver an inter-agent thread_send message; HTTP wait MUST resolve immediately.
          const fallbacks: string[] = [];
          const enqueued = yield* service.enqueueIncomingMessage({
            deliveryId: MailboxDeliveryId.make("inbx-del:1"),
            sourceKind: "thread_send",
            fromThreadId: ThreadId.make("thread:worker-a"),
            externalSource: null,
            fromLabel: "Worker A",
            fromLink: "[Worker A](t3-thread://env/thread:worker-a)",
            toThreadId: threadId,
            subject: "Schema ready",
            compactSummary: "Worker A finished schema changes.",
            message: "Schema changes are ready for integration.",
            urgent: true,
            requireVerifiedWaiter: true,
            armFallbackForNonUrgent: true,
            fallbackOnDisconnect: true,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                fallbacks.push(delivery.deliveryId);
              }),
          });
          expect(enqueued.mode).toBe("async_inbox");

          const httpResult = yield* Fiber.join(waitFiber);
          expect(httpResult.status).toBe(200);
          expect(httpResult.body.status).toBe("messages");
          if (httpResult.body.status === "messages") {
            expect(httpResult.body.messages).toHaveLength(1);
            expect(httpResult.body.messages[0]?.sourceKind).toBe("thread_send");
            expect(httpResult.body.messages[0]?.fromLink).toBe(
              "[Worker A](t3-thread://env/thread:worker-a)",
            );
            expect(httpResult.body.messages[0]?.body).toBe(
              "Schema changes are ready for integration.",
            );
            expect(httpResult.body.ackDeliveryIds).toEqual([MailboxDeliveryId.make("inbx-del:1")]);
            expect(httpResult.body.ackInstruction).toContain("t3_mailbox_receive");
            expect(httpResult.body.steerFallbackTimeoutMs).toBe(DEFAULT_STEER_FALLBACK_TIMEOUT_MS);
          }

          // Acknowledge via receiveNonBlocking -> cancels the 1-minute steer fallback!
          const ackRes = yield* service.receiveNonBlocking({
            threadId,
            action: "ack",
            ackDeliveryIds: [MailboxDeliveryId.make("inbx-del:1")],
          });
          expect(ackRes.acknowledgedCount).toBe(1);

          yield* TestClock.adjust(Duration.seconds(90));
          yield* Effect.yieldNow;
          expect(fallbacks).toHaveLength(0);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "resolves open long-poll HTTP requests with status turn_ended and revokes token when the bound run terminates",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness();
        const threadId = ThreadId.make("thread:run-lifecycle");
        const runId = RunId.make("run:lifecycle-1");
        const { run } = harness.registerThread({ threadId, runId });

        yield* Effect.gen(function* () {
          const service = yield* AsyncInboxService;
          const minted = yield* service.mintListener({ threadId });
          expect(minted).not.toBeNull();

          const waitFiber = yield* Effect.forkChild(
            service.handleWaitRequest({
              threadId,
              token: minted!.token,
              listenerId: minted!.listenerId,
            }),
          );
          yield* Effect.yieldNow;
          expect(yield* service.hasActiveVerifiedListener(threadId, runId)).toBe(true);

          // Simulate OrchestratorV2 run termination (`completed`).
          const completedRun: OrchestrationV2Run = {
            ...run,
            status: "completed",
            completedAt: NOW,
          };
          harness.recordsByThread.get(threadId)!.runs = [completedRun];
          harness.recordsByThread.get(threadId)!.activeRunId = null;

          const runEndedEvent: OrchestrationV2DomainEvent = {
            type: "run.updated",
            id: EventId.make("evt:run-completed"),
            threadId,
            runId,
            occurredAt: NOW,
            payload: completedRun,
          };
          yield* service.handleOrchestratorEvent(runEndedEvent);

          const res = yield* Fiber.join(waitFiber);
          expect(res.status).toBe(200);
          expect(res.body).toEqual({
            status: "turn_ended",
            threadId,
            runId,
            reason: "completed",
          });
          expect(yield* service.hasActiveVerifiedListener(threadId, runId)).toBe(false);

          // A late shell hitting the revoked token for the same thread exits cleanly with turn_ended.
          const lateSameThread = yield* service.handleWaitRequest({
            threadId,
            token: minted!.token,
            listenerId: minted!.listenerId,
          });
          expect(lateSameThread.status).toBe(200);
          expect(lateSameThread.body.status).toBe("turn_ended");

          // A different thread presenting the ended token is rejected with 403.
          const wrongThread = yield* service.handleWaitRequest({
            threadId: ThreadId.make("thread:other"),
            token: minted!.token,
          });
          expect(wrongThread.status).toBe(403);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "rejects native subagent listeners with 403 (both on arrival and on live turn-item.updated), refuses threadId mismatches, and never delivers parent messages",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness();
        const parentThread = ThreadId.make("thread:parent-root");
        const runId = RunId.make("run:parent-1");
        const { rootNodeId } = harness.registerThread({ threadId: parentThread, runId });
        const subagentNodeId = NodeId.make("node:native-subagent-1");
        const subagentToolNodeId = NodeId.make("node:native-subagent-tool-1");
        harness.recordsByThread.get(parentThread)!.nodes.push(
          makeNode({
            id: subagentNodeId,
            threadId: parentThread,
            runId,
            parentNodeId: rootNodeId,
            rootNodeId,
            kind: "subagent",
          }),
          makeNode({
            id: subagentToolNodeId,
            threadId: parentThread,
            runId,
            parentNodeId: subagentNodeId,
            rootNodeId,
            kind: "tool_call",
          }),
        );

        yield* Effect.gen(function* () {
          const service = yield* AsyncInboxService;

          // 1. Mismatched threadId query param -> 403, listener NOT active.
          const minted1 = yield* service.mintListener({ threadId: parentThread });
          expect(minted1).not.toBeNull();
          const mismatch = yield* service.handleWaitRequest({
            threadId: ThreadId.make("thread:impostor"),
            token: minted1!.token,
            listenerId: minted1!.listenerId,
          });
          expect(mismatch.status).toBe(403);
          expect(mismatch.body.status).toBe("error");
          expect(yield* service.hasActiveVerifiedListener(parentThread)).toBe(false);

          // 2. Native subagent command_execution already recorded on a non-root node -> 403 on arrival!
          harness.recordsByThread.get(parentThread)!.turnItems.push(
            makeCommandItem({
              id: "cmd:subagent-hijack-1",
              threadId: parentThread,
              runId,
              nodeId: subagentToolNodeId,
              command: minted1!.command,
            }),
          );
          const subagentRejected = yield* service.handleWaitRequest({
            threadId: parentThread,
            token: minted1!.token,
            listenerId: minted1!.listenerId,
          });
          expect(subagentRejected.status).toBe(403);
          expect(subagentRejected.body).toEqual({
            status: "error",
            error: "subagent_forbidden",
            message: subagentForbiddenMessage(parentThread),
          });
          expect(yield* service.hasActiveVerifiedListener(parentThread)).toBe(false);

          // Ensure parent messages are NOT delivered when no verified root listener is active.
          const attemptEnqueue = yield* service.enqueueIncomingMessage({
            deliveryId: MailboxDeliveryId.make("inbx-del:parent-secret"),
            sourceKind: "thread_send",
            fromThreadId: ThreadId.make("thread:boss"),
            externalSource: null,
            fromLabel: "Boss",
            fromLink: null,
            toThreadId: parentThread,
            subject: null,
            compactSummary: null,
            message: "Parent-only secret directive",
            urgent: true,
            requireVerifiedWaiter: true,
            onSteerFallback: () => Effect.void,
          });
          expect(attemptEnqueue.mode).toBe("requires_direct_steer");

          // 3. Race-condition guard: subagent's HTTP request arrives BEFORE turn-item.updated is ingested!
          const minted2 = yield* service.mintListener({ threadId: parentThread });
          expect(minted2).not.toBeNull();
          const racingWait = yield* Effect.forkChild(
            service.handleWaitRequest({
              threadId: parentThread,
              token: minted2!.token,
              listenerId: minted2!.listenerId,
            }),
          );
          yield* Effect.yieldNow;

          const lateSubagentCmd = makeCommandItem({
            id: "cmd:subagent-hijack-race",
            threadId: parentThread,
            runId,
            nodeId: subagentNodeId,
            command: `curl -sS --no-buffer 'http://127.0.0.1:4321/api/internal/async-inbox/wait?inbox_listener_id=${minted2!.listenerId}'`,
          });
          harness.recordsByThread.get(parentThread)!.turnItems.push(lateSubagentCmd);
          yield* service.handleOrchestratorEvent({
            type: "turn-item.updated",
            id: EventId.make("evt:subagent-cmd"),
            threadId: parentThread,
            runId,
            nodeId: subagentNodeId,
            occurredAt: NOW,
            payload: lateSubagentCmd,
          });

          const raceRes = yield* Fiber.join(racingWait);
          expect(raceRes.status).toBe(403);
          expect(raceRes.body).toEqual({
            status: "error",
            error: "subagent_forbidden",
            message: subagentForbiddenMessage(parentThread),
          });
          expect(yield* service.hasActiveVerifiedListener(parentThread)).toBe(false);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "fires the 1-minute steer fallback if a message delivered over HTTP long-poll is never acknowledged",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness();
        const threadId = ThreadId.make("thread:unacked-fallback");
        const runId = RunId.make("run:unacked-1");
        harness.registerThread({ threadId, runId });

        yield* Effect.gen(function* () {
          const service = yield* AsyncInboxService;
          const minted = yield* service.mintListener({ threadId });
          expect(minted).not.toBeNull();

          const waitFiber = yield* Effect.forkChild(
            service.handleWaitRequest({
              threadId,
              token: minted!.token,
              listenerId: minted!.listenerId,
            }),
          );
          yield* Effect.yieldNow;

          const fallbacks: string[] = [];
          yield* service.enqueueIncomingMessage({
            deliveryId: MailboxDeliveryId.make("inbx-del:unacked"),
            sourceKind: "external_tool",
            fromThreadId: null,
            externalSource: "pagerduty",
            fromLabel: "pagerduty",
            fromLink: null,
            toThreadId: threadId,
            subject: "Incident",
            compactSummary: null,
            message: "Production latency spike",
            urgent: true,
            requireVerifiedWaiter: true,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                fallbacks.push(delivery.deliveryId);
              }),
          });

          const res = yield* Fiber.join(waitFiber);
          expect(res.status).toBe(200);
          expect(res.body.status).toBe("messages");

          // At 59s, still waiting for explicit ack.
          yield* TestClock.adjust(Duration.seconds(59));
          yield* Effect.yieldNow;
          expect(fallbacks).toHaveLength(0);

          // At 60s without ack, steer fallback fires automatically.
          yield* TestClock.adjust(Duration.seconds(1));
          yield* Effect.yieldNow;
          expect(fallbacks).toEqual([MailboxDeliveryId.make("inbx-del:unacked")]);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.live("serves real HTTP long-poll requests via handleAsyncInboxWaitRequest", () => {
    const harness = makeHarness();
    const threadId = ThreadId.make("thread:http-e2e");
    const runId = RunId.make("run:http-e2e");
    harness.registerThread({ threadId, runId });

    return Effect.scoped(
      Effect.gen(function* () {
        const service = yield* AsyncInboxService;
        const client = yield* HttpClient.HttpClient;
        const server = NodeHttp.createServer((req, res) => {
          void handleAsyncInboxWaitRequest(service, req, res);
        });

        yield* Effect.acquireRelease(
          Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                server.listen(0, "127.0.0.1", () => resolve());
              }),
          ),
          () =>
            Effect.promise(
              () =>
                new Promise<void>((resolve) => {
                  server.close(() => resolve());
                }),
            ),
        );

        const address = server.address() as NodeNet.AddressInfo;
        const baseUrl = `http://127.0.0.1:${address.port}`;
        const minted = yield* service.mintListener({ threadId, baseUrl });
        expect(minted).not.toBeNull();

        // Issue a real HTTP GET request against the listening loopback server.
        const responseFiber = yield* Effect.forkChild(client.get(minted!.waitUrl));
        yield* service.awaitVerifiedListenerState(threadId, true, runId);

        // Push a message and assert the HTTP GET resolves immediately with 200 JSON.
        const enqueued = yield* service.enqueueIncomingMessage({
          deliveryId: MailboxDeliveryId.make("inbx-del:http-1"),
          sourceKind: "mailbox",
          fromThreadId: ThreadId.make("thread:sender-http"),
          externalSource: null,
          fromLabel: "Sender HTTP",
          fromLink: "[Sender HTTP](t3-thread://env/thread:sender-http)",
          toThreadId: threadId,
          subject: "Hello over HTTP",
          compactSummary: "Short summary",
          message: "Full body over loopback HTTP",
          urgent: true,
          requireVerifiedWaiter: true,
          onSteerFallback: () => Effect.void,
        });
        expect(enqueued.mode).toBe("async_inbox");

        const httpRes = yield* Fiber.join(responseFiber);
        expect(httpRes.status).toBe(200);
        const payload = (yield* httpRes.json) as {
          status: string;
          messages: Array<{ deliveryId: string; body: string; sourceKind: string }>;
          ackDeliveryIds: string[];
        };
        expect(payload.status).toBe("messages");
        expect(payload.messages).toHaveLength(1);
        expect(payload.messages[0]?.deliveryId).toBe("inbx-del:http-1");
        expect(payload.messages[0]?.body).toBe("Full body over loopback HTTP");
        expect(payload.ackDeliveryIds).toEqual(["inbx-del:http-1"]);

        // Test client abort/disconnect cleans up the verified waiter cleanly.
        const minted2 = yield* service.mintListener({ threadId, baseUrl });
        expect(minted2).not.toBeNull();
        const abortedFiber = yield* Effect.forkChild(client.get(minted2!.waitUrl));
        yield* service.awaitVerifiedListenerState(threadId, true, runId);
        yield* Fiber.interrupt(abortedFiber);
        yield* service.awaitVerifiedListenerState(threadId, false, runId);
      }).pipe(Effect.provide(Layer.merge(harness.layer, FetchHttpClient.layer))),
    );
  });

  it.live("serves GET /api/internal/async-inbox/wait via Effect HttpRouter routeLayer", () => {
    const harness = makeHarness();
    const threadId = ThreadId.make("thread:router-e2e");
    const runId = RunId.make("run:router-e2e");
    harness.registerThread({ threadId, runId });

    return Effect.scoped(
      Effect.gen(function* () {
        const service = yield* AsyncInboxService;
        const routes = asyncInboxRouteLayer.pipe(
          Layer.provide(Layer.succeed(AsyncInboxService, service)),
        );
        const { handler } = yield* Effect.acquireRelease(
          Effect.sync(() => HttpRouter.toWebHandler(routes, { disableLogger: true })),
          ({ dispose }) => Effect.promise(() => dispose()),
        );

        const minted = yield* service.mintListener({ threadId });
        expect(minted).not.toBeNull();

        // Wrong threadId via HttpRouter returns 403 JSON with no-store header.
        const wrongUrl = new URL(minted!.waitUrl);
        wrongUrl.searchParams.set("threadId", "thread:wrong-router");
        const forbidden = yield* Effect.promise(() => handler(new Request(wrongUrl)));
        expect(forbidden.status).toBe(403);
        expect(forbidden.headers.get("cache-control")).toBe("no-store");

        // Valid request returns 200 with queued message immediately once pushed.
        const reqPromise = handler(new Request(minted!.waitUrl));
        yield* service.awaitVerifiedListenerState(threadId, true, runId);
        yield* service.enqueueIncomingMessage({
          deliveryId: MailboxDeliveryId.make("inbx-del:router-1"),
          sourceKind: "reminder",
          fromThreadId: null,
          externalSource: "scheduler",
          fromLabel: "Scheduler",
          fromLink: null,
          toThreadId: threadId,
          subject: "Check build",
          compactSummary: null,
          message: "Reminder via HttpRouter",
          urgent: true,
          requireVerifiedWaiter: true,
          onSteerFallback: () => Effect.void,
        });
        const ok = yield* Effect.promise(() => reqPromise);
        expect(ok.status).toBe(200);
        const json = (yield* Effect.promise(() => ok.json())) as {
          status: string;
          messages: Array<{ sourceKind: string; body: string }>;
        };
        expect(json.status).toBe("messages");
        expect(json.messages[0]?.sourceKind).toBe("reminder");
        expect(json.messages[0]?.body).toBe("Reminder via HttpRouter");
      }).pipe(Effect.provide(harness.layer)),
    );
  });

  it.live(
    "persists active listener token hashes across smooth reload and replies 503 Retry-After: 1 on shutdown without revoking",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const harness = makeHarness();
          const threadId = ThreadId.make("thread:reload-inbox");
          const runId = RunId.make("run:reload-inbox");
          harness.registerThread({ threadId, runId });

          const configCtx = yield* Layer.build(
            ServerConfig.layerTest(process.cwd(), { prefix: "t3-async-inbox-reload-" }).pipe(
              Layer.provide(NodeServices.layer),
            ),
          );
          const config = Context.get(configCtx, ServerConfig.ServerConfig);
          const layerWithConfig = asyncInboxLayer.pipe(
            Layer.provide(
              Layer.mergeAll(
                NodeCrypto.layer,
                Layer.succeed(ThreadManagement.ThreadManagementService, harness.threadManagement),
                Layer.succeed(ServerConfig.ServerConfig, config),
              ),
            ),
          );

          // Server 1: mint listener, open waiting request, then trigger prepareForReload.
          const server1 = yield* Layer.build(layerWithConfig);
          const service1 = Context.get(server1, AsyncInboxService);
          const minted = yield* service1.mintListener({ threadId, runId });
          expect(minted).not.toBeNull();
          expect(minted!.command).toContain(
            "--retry 15 --retry-delay 1 --retry-max-time 30 --retry-connrefused",
          );
          expect(minted!.command).not.toContain("--retry-all-errors");

          const waitingFiber = yield* Effect.forkChild(
            service1.handleWaitRequest({
              threadId,
              listenerId: minted!.listenerId,
              token: minted!.token,
            }),
          );
          yield* service1.awaitVerifiedListenerState(threadId, true, runId);

          yield* service1.prepareForReload!;
          const shutdownResult = yield* Fiber.join(waitingFiber);
          expect(shutdownResult.status).toBe(503);
          expect(shutdownResult.headers?.["retry-after"]).toBe("1");
          expect(shutdownResult.body.status).toBe("server_reloading");

          // Verify HttpRouter routeLayer serves 503 with Retry-After: 1 and empty body while reloading.
          const routes1 = asyncInboxRouteLayer.pipe(
            Layer.provide(Layer.succeed(AsyncInboxService, service1)),
          );
          const { handler: routeHandler1 } = yield* Effect.acquireRelease(
            Effect.sync(() => HttpRouter.toWebHandler(routes1, { disableLogger: true })),
            ({ dispose }) => Effect.promise(() => dispose()),
          );
          const reloadingResp = yield* Effect.promise(() =>
            routeHandler1(new Request(minted!.waitUrl)),
          );
          expect(reloadingResp.status).toBe(503);
          expect(reloadingResp.headers.get("retry-after")).toBe("1");
          expect(yield* Effect.promise(() => reloadingResp.text())).toBe("");

          // Verify persisted async-inbox.json contains only tokenHash (never the raw token).
          const persistedPath = NodePath.join(config.stateDir, "kept-sessions", "async-inbox.json");
          expect(NodeFS.existsSync(persistedPath)).toBe(true);
          const persistedRaw = NodeFS.readFileSync(persistedPath, "utf8");
          expect(persistedRaw).toContain(minted!.listenerId);
          expect(persistedRaw).not.toContain(minted!.token);

          // Simulate a crashed boot whose run inspection fails/sees no active runs before finalizeStartupKept.
          const emptyHarness = makeHarness();
          const crashedLayer = asyncInboxLayer.pipe(
            Layer.provide(
              Layer.mergeAll(
                NodeCrypto.layer,
                Layer.succeed(
                  ThreadManagement.ThreadManagementService,
                  emptyHarness.threadManagement,
                ),
                Layer.succeed(ServerConfig.ServerConfig, config),
              ),
            ),
          );
          yield* Effect.scoped(Layer.build(crashedLayer));
          expect(NodeFS.existsSync(persistedPath)).toBe(true);

          // Server 2: restores active listener token hash without deleting the file during make,
          // removes async-inbox.json only on finalizeStartupKept, and accepts the pre-restart token.
          const server2 = yield* Layer.build(layerWithConfig);
          const service2 = Context.get(server2, AsyncInboxService);
          expect(NodeFS.existsSync(persistedPath)).toBe(true);
          yield* service2.finalizeStartupKept!;
          expect(NodeFS.existsSync(persistedPath)).toBe(false);

          const waitAfterReload = yield* Effect.forkChild(
            service2.handleWaitRequest({
              threadId,
              listenerId: minted!.listenerId,
              token: minted!.token,
            }),
          );
          yield* service2.awaitVerifiedListenerState(threadId, true, runId);
          yield* service2.enqueueIncomingMessage({
            deliveryId: MailboxDeliveryId.make("inbx-del:after-reload-1"),
            sourceKind: "thread_send",
            fromThreadId: ThreadId.make("thread:sender"),
            externalSource: null,
            fromLabel: "Sender",
            fromLink: null,
            toThreadId: threadId,
            subject: "Survived reload",
            compactSummary: null,
            message: "Delivered after smooth reload",
            urgent: true,
            requireVerifiedWaiter: true,
            onSteerFallback: () => Effect.void,
          });
          const delivered = yield* Fiber.join(waitAfterReload);
          expect(delivered.status).toBe(200);
          expect(delivered.body.status).toBe("messages");
          if (delivered.body.status === "messages") {
            expect(delivered.body.messages[0]?.body).toBe("Delivered after smooth reload");
          }
        }),
      ),
  );

  it.live(
    "buildAsyncInboxListenerCommand retries HTTP 503 with curl and exits immediately on 200 or 401",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          if ((yield* HostProcess.Platform) === "win32") return;
          let transientHits = 0;
          let authFailHits = 0;
          const server = yield* Effect.acquireRelease(
            Effect.promise(
              () =>
                new Promise<NodeHttp.Server>((resolve, reject) => {
                  const s = NodeHttp.createServer((req, res) => {
                    if (req.url?.includes("mode=retry")) {
                      transientHits += 1;
                      if (transientHits === 1) {
                        res.writeHead(503, {
                          "retry-after": "1",
                          "cache-control": "no-store",
                        });
                        res.end();
                        return;
                      }
                      res.writeHead(200, { "content-type": "application/json" });
                      res.end(JSON.stringify({ status: "messages", ok: true }));
                      return;
                    }
                    authFailHits += 1;
                    res.writeHead(401, { "content-type": "application/json" });
                    res.end(JSON.stringify({ status: "error", error: "invalid_token" }));
                  });
                  s.once("error", reject);
                  s.listen(0, "127.0.0.1", () => resolve(s));
                }),
            ),
            (s) => Effect.promise(() => new Promise<void>((resolve) => s.close(() => resolve()))),
          );
          const port = (server.address() as NodeNet.AddressInfo).port;
          const runShell = (cmd: string) =>
            Effect.promise(
              () =>
                new Promise<{ readonly code: number | null; readonly stdout: string }>(
                  (resolve) => {
                    const child = NodeChildProcess.spawn("/bin/sh", ["-c", cmd], {
                      stdio: ["ignore", "pipe", "ignore"],
                    });
                    let stdout = "";
                    child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
                      stdout += chunk;
                    });
                    child.once("exit", (code) => resolve({ code, stdout }));
                  },
                ),
            );

          // 503 -> curl retries and exits 0 with the 200 JSON body.
          const retryCmd = buildAsyncInboxListenerCommand(
            `http://127.0.0.1:${port}/wait?mode=retry`,
          );
          const retryRes = yield* runShell(retryCmd);
          expect(retryRes.code).toBe(0);
          expect(transientHits).toBe(2);
          expect(JSON.parse(retryRes.stdout)).toEqual({ status: "messages", ok: true });

          // 401 -> curl does NOT retry and returns immediately after 1 request.
          const failCmd = buildAsyncInboxListenerCommand(`http://127.0.0.1:${port}/wait?mode=401`);
          const failRes = yield* runShell(failCmd);
          expect(authFailHits).toBe(1);
          expect(JSON.parse(failRes.stdout)).toEqual({ status: "error", error: "invalid_token" });
        }),
      ),
  );
});
