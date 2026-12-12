import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as EffectWorker from "./EffectWorker.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SessionKeeper from "../provider/SessionKeeper.ts";

it.effect(
  "skips kept root threads and their provider-native subagent child threads on shutdown and startup, while reconcileThread recovers them on fallback",
  () => {
    const keptRootThreadId = ThreadId.make("thread_kept_root");
    const keptChildThreadId = ThreadId.make("thread_kept_native_child");
    const unkeptThreadId = ThreadId.make("thread_unkept_sibling");
    const keptSessionId = ProviderSessionId.make("session_kept_shared");
    const unkeptSessionId = ProviderSessionId.make("session_unkept_only");
    const keptRunId = RunId.make("run_kept_root");
    const childRunId = RunId.make("run_kept_child");
    const unkeptRunId = RunId.make("run_unkept");
    const keptProviderThreadId = ProviderThreadId.make("pthread_kept_root");
    const childProviderThreadId = ProviderThreadId.make("pthread_kept_child");
    const unkeptProviderThreadId = ProviderThreadId.make("pthread_unkept");
    const instanceId = ProviderInstanceId.make("antigravity");

    const keptRootProjection = {
      thread: {
        id: keptRootThreadId,
        projectId: "project_1",
        creationSource: "user",
        lineage: {
          parentThreadId: null,
          relationshipToParent: null,
          rootThreadId: keptRootThreadId,
        },
      },
      runtimeRequests: [
        {
          id: RuntimeRequestId.make("req_kept"),
          nodeId: NodeId.make("node_kept_tool"),
          kind: "approval",
          status: "pending",
          responseCapability: { type: "live" },
        },
      ],
      providerSessions: [{ id: keptSessionId, status: "ready" }],
      providerThreads: [
        {
          id: keptProviderThreadId,
          driver: ProviderDriverKind.make("antigravity"),
          providerSessionId: keptSessionId,
          status: "running",
          pendingBackgroundTasks: [
            {
              taskId: "bg_kept",
              label: "Background test watcher",
              startedAt: DateTime.makeUnsafe("2026-12-06T22:00:00.000Z"),
            },
          ],
        },
      ],
      providerTurns: [{ runAttemptId: RunAttemptId.make("attempt_kept"), status: "running" }],
      runs: [
        {
          id: keptRunId,
          ordinal: 1,
          status: "running",
          activeAttemptId: RunAttemptId.make("attempt_kept"),
          providerThreadId: keptProviderThreadId,
          providerInstanceId: instanceId,
        },
      ],
      attempts: [{ id: RunAttemptId.make("attempt_kept"), runId: keptRunId, status: "running" }],
      nodes: [
        { id: NodeId.make("node_kept_root"), runId: keptRunId, status: "running", kind: "root" },
        {
          id: NodeId.make("node_kept_subagent"),
          runId: keptRunId,
          status: "running",
          kind: "subagent",
        },
      ],
      subagents: [
        {
          id: NodeId.make("node_kept_subagent"),
          threadId: keptRootThreadId,
          runId: keptRunId,
          providerThreadId: keptProviderThreadId,
          origin: "provider_native",
          childThreadId: keptChildThreadId,
          status: "running",
          label: "Native child subagent",
        },
      ],
      messages: [
        {
          id: MessageId.make("msg_kept_stream"),
          runId: keptRunId,
          role: "assistant",
          status: "streaming",
          text: "[PR 1A](t3-thread",
        },
      ],
      turnItems: [
        {
          id: TurnItemId.make("item_kept_cmd"),
          runId: keptRunId,
          nodeId: NodeId.make("node_kept_tool"),
          type: "command_execution",
          status: "running",
          title: "Running test",
        },
      ],
    } as unknown as OrchestrationV2ThreadProjection;

    const keptChildProjection = {
      thread: {
        id: keptChildThreadId,
        projectId: "project_1",
        creationSource: "provider",
        lineage: {
          parentThreadId: keptRootThreadId,
          relationshipToParent: "subagent",
          rootThreadId: keptRootThreadId,
        },
      },
      runtimeRequests: [],
      providerSessions: [{ id: keptSessionId, status: "ready" }],
      providerThreads: [
        {
          id: childProviderThreadId,
          driver: ProviderDriverKind.make("antigravity"),
          providerSessionId: keptSessionId,
          status: "running",
        },
      ],
      providerTurns: [{ runAttemptId: RunAttemptId.make("attempt_child"), status: "running" }],
      runs: [
        {
          id: childRunId,
          ordinal: 1,
          status: "running",
          activeAttemptId: RunAttemptId.make("attempt_child"),
          providerThreadId: childProviderThreadId,
          providerInstanceId: instanceId,
        },
      ],
      attempts: [{ id: RunAttemptId.make("attempt_child"), runId: childRunId, status: "running" }],
      nodes: [
        { id: NodeId.make("node_child_root"), runId: childRunId, status: "running", kind: "root" },
      ],
      subagents: [],
      messages: [],
      turnItems: [],
    } as unknown as OrchestrationV2ThreadProjection;

    const unkeptProjection = {
      thread: {
        id: unkeptThreadId,
        projectId: "project_1",
        creationSource: "user",
        lineage: {
          parentThreadId: null,
          relationshipToParent: null,
          rootThreadId: unkeptThreadId,
        },
      },
      runtimeRequests: [],
      providerSessions: [
        { id: keptSessionId, status: "ready" },
        { id: unkeptSessionId, status: "ready" },
      ],
      providerThreads: [
        {
          id: unkeptProviderThreadId,
          driver: ProviderDriverKind.make("antigravity"),
          providerSessionId: unkeptSessionId,
          status: "running",
        },
      ],
      providerTurns: [{ runAttemptId: RunAttemptId.make("attempt_unkept"), status: "running" }],
      runs: [
        {
          id: unkeptRunId,
          ordinal: 1,
          status: "running",
          activeAttemptId: RunAttemptId.make("attempt_unkept"),
          providerThreadId: unkeptProviderThreadId,
          providerInstanceId: instanceId,
        },
      ],
      attempts: [
        { id: RunAttemptId.make("attempt_unkept"), runId: unkeptRunId, status: "running" },
      ],
      nodes: [],
      subagents: [],
      messages: [],
      turnItems: [],
    } as unknown as OrchestrationV2ThreadProjection;

    const projectionsById = new Map<ThreadId, OrchestrationV2ThreadProjection>([
      [keptRootThreadId, keptRootProjection],
      [keptChildThreadId, keptChildProjection],
      [unkeptThreadId, unkeptProjection],
    ]);
    const committedCommands: Array<
      Parameters<EventSink.EventSinkV2["Service"]["commitCommand"]>[0]
    > = [];
    const preservedOutboxCalls: Array<ReadonlySet<ThreadId>> = [];
    const activeKeptThreads = new Set<ThreadId>([keptRootThreadId]);
    const activeKeptSessions = new Set<ProviderSessionId>([keptSessionId]);

    const layer = ProviderRuntimeRecovery.layer.pipe(
      Layer.provide(ServerSettings.layerTest()),
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getRecoveryThreadIds: () =>
              Effect.succeed([keptRootThreadId, keptChildThreadId, unkeptThreadId]),
            getRuntimeRecoveryProjection: (threadId) =>
              Effect.succeed(projectionsById.get(threadId)!),
          }),
          Layer.mock(EventSink.EventSinkV2)({
            commitCommand: (input) => {
              committedCommands.push(input);
              return Effect.succeed({ committed: true, cancelledEffectCount: 0 } as never);
            },
            withProviderBatch: (effect) => effect,
          }),
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
          Layer.mock(EffectWorker.OrchestrationEffectWorkerV2)({
            runRecoveryOnce: Effect.succeed(false),
          }),
          Layer.mock(EffectOutbox.EffectOutboxV2)({
            listByCommandId: () => Effect.succeed([]),
            reconcileAfterProcessLoss: Effect.succeed({ requeued: 0, cancelled: 0 }),
            reconcileAfterProcessLossPreserving: (preserve) => {
              preservedOutboxCalls.push(new Set(preserve));
              return Effect.succeed({ requeued: 0, cancelled: 0 });
            },
          }),
          Layer.mock(SessionKeeper.SessionKeeper)({
            keeperPath: undefined,
            socketFor: () => "unused",
            register: () => () => {},
            takeReattach: () => undefined,
            holdReattached: () => Promise.resolve(),
            whenReattached: () => undefined,
            reattachedTurns: () => undefined,
            keptThreadIds: () => new Set(activeKeptThreads),
            keptProviderSessionIds: () => new Set(activeKeptSessions),
          }),
        ),
      ),
    );

    return Effect.gen(function* () {
      const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;

      // Both shutdown and startup skip kept root + its provider-native child, while reconciling unkept.
      for (const trigger of ["shutdown", "startup"] as const) {
        committedCommands.length = 0;
        preservedOutboxCalls.length = 0;
        yield* recovery.reconcile(trigger);
        const touchedThreads = committedCommands.map((cmd) => cmd.threadId);
        assert.deepEqual(touchedThreads, [unkeptThreadId]);
        const events = committedCommands.flatMap((cmd) => cmd.events);
        assert.isFalse(
          events.some(
            (event) =>
              event.type === "provider-session.updated" && event.payload.id === keptSessionId,
          ),
          `${trigger}: kept shared provider session must not be marked stopped`,
        );
        assert.isTrue(
          events.some(
            (event) =>
              event.type === "provider-session.updated" &&
              event.payload.id === unkeptSessionId &&
              event.payload.status === "stopped",
          ),
        );
        assert.lengthOf(preservedOutboxCalls, 1);
        assert.isTrue(preservedOutboxCalls[0]!.has(keptRootThreadId));
        assert.isTrue(preservedOutboxCalls[0]!.has(keptChildThreadId));
      }

      // Fallback when reattach fails: forgetKeptThread + reconcileThread recovers both root and native child.
      activeKeptThreads.clear();
      activeKeptSessions.clear();
      committedCommands.length = 0;
      yield* recovery.reconcileThread!(keptRootThreadId, "startup");
      const fallbackThreads = committedCommands.map((cmd) => cmd.threadId);
      assert.deepEqual(fallbackThreads, [keptRootThreadId, keptChildThreadId]);
      const fallbackEvents = committedCommands.flatMap((cmd) => cmd.events);
      assert.isTrue(
        fallbackEvents.some(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === keptRunId &&
            event.payload.status === "cancelled",
        ),
      );
      assert.isTrue(
        fallbackEvents.some(
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === childRunId &&
            event.payload.status === "cancelled",
        ),
      );
    }).pipe(Effect.provide(layer));
  },
);
