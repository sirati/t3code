import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as SessionKeeper from "../provider/SessionKeeper.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as ThreadViewers from "./ThreadViewers.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";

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
        creationSource: "web",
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
        creationSource: "web",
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

    const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
    const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
    const layerConfig = ServerConfig.layerTest(process.cwd(), {
      prefix: "t3-provider-runtime-recovery-",
    }).pipe(Layer.provide(NodeServices.layer));
    const layerBaseStores = Layer.mergeAll(
      EventStore.layer,
      CommandReceiptStore.layer,
      ProjectStore.layer,
      TurnItemPositionStore.layer,
      ThreadViewers.layer,
      ProjectionStore.layer,
      EffectOutbox.layer,
    ).pipe(Layer.provide(layerDatabase), Layer.provide(layerNode));
    const layerRealEventSink = EventSink.layerFromStores.pipe(
      Layer.provide(layerBaseStores),
      Layer.provide(layerDatabase),
      Layer.provide(layerNode),
    );

    const layer = Layer.fresh(ProviderRuntimeRecovery.layer).pipe(
      Layer.provide(layerDatabase),
      Layer.provide(ServerSettings.layerTest()),
      Layer.provide(
        Layer.mergeAll(
          Layer.effect(
            ProjectionStore.ProjectionStoreV2,
            Effect.map(ProjectionStore.ProjectionStoreV2, (base) =>
              ProjectionStore.ProjectionStoreV2.of({
                ...base,
                getRecoveryThreadIds: () =>
                  Effect.succeed([keptRootThreadId, keptChildThreadId, unkeptThreadId]),
                getRuntimeRecoveryProjection: (threadId) =>
                  Effect.succeed(projectionsById.get(threadId)!),
              }),
            ),
          ).pipe(Layer.provide(layerBaseStores)),
          Layer.effect(
            EventSink.EventSinkV2,
            Effect.map(EventSink.EventSinkV2, (base) =>
              EventSink.EventSinkV2.of({
                ...base,
                commitCommand: (input) => {
                  committedCommands.push(input);
                  return Effect.succeed({ committed: true, cancelledEffectCount: 0 } as never);
                },
                withProviderBatch: (effect) => effect,
              }),
            ),
          ).pipe(Layer.provide(layerRealEventSink)),
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
          Layer.effect(
            EffectOutbox.EffectOutboxV2,
            Effect.map(EffectOutbox.EffectOutboxV2, (base) =>
              EffectOutbox.EffectOutboxV2.of({
                ...base,
                listByCommandId: () => Effect.succeed([]),
                reconcileAfterProcessLoss: Effect.succeed({ requeued: 0, cancelled: 0 }),
                reconcileAfterProcessLossPreserving: (preserve) => {
                  preservedOutboxCalls.push(new Set(preserve));
                  return Effect.succeed({ requeued: 0, cancelled: 0 });
                },
              }),
            ),
          ).pipe(Layer.provide(layerBaseStores)),
          Layer.effect(
            SessionKeeper.SessionKeeper,
            Effect.map(SessionKeeper.SessionKeeper, (base) =>
              SessionKeeper.SessionKeeper.of({
                ...base,
                keptThreadIds: () => new Set(activeKeptThreads),
                keptProviderSessionIds: () => new Set(activeKeptSessions),
              }),
            ),
          ).pipe(
            Layer.provide(
              SessionKeeper.layer.pipe(Layer.provide(layerConfig), Layer.provide(layerNode)),
            ),
          ),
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

it.effect(
  "reconcileThreads shares stoppedThisPass across failed consumers on a shared session so all receive restart continuations",
  () => {
    const now = DateTime.makeUnsafe("2026-12-26T22:03:32.000Z");
    const startedAt = DateTime.makeUnsafe("2026-12-26T21:48:58.000Z");
    const projectId = ProjectId.make("project_shared_codex_recovery");
    const sharedSessionId = ProviderSessionId.make(
      "provider-session:provider-instance:codex:shared",
    );
    const driver = ProviderDriverKind.make("codex");
    const instanceId = ProviderInstanceId.make("codex");

    const threadA = ThreadId.make("thread_shared_a");
    const threadB = ThreadId.make("thread_shared_b");
    const runA = RunId.make("run_shared_a");
    const runB = RunId.make("run_shared_b");
    let sharedSessionStatus: "ready" | "stopped" = "ready";

    const makeProjection = (
      threadId: ThreadId,
      runId: RunId,
      suffix: string,
    ): OrchestrationV2ThreadProjection => {
      const providerThreadId = ProviderThreadId.make(`pthread_shared_${suffix}`);
      const attemptId = RunAttemptId.make(`attempt_shared_${suffix}`);
      const nodeId = NodeId.make(`node_shared_${suffix}`);
      const providerTurnId = ProviderTurnId.make(`pturn_shared_${suffix}`);
      return {
        thread: {
          id: threadId,
          projectId,
          title: `Shared ${suffix}`,
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: providerThreadId,
          creationSource: "mcp",
          createdBy: "agent",
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: startedAt,
          updatedAt: startedAt,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          snoozedUntil: null,
          snoozedAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
        runs: [
          {
            id: runId,
            threadId,
            ordinal: 1,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "gpt-5.4" },
            providerThreadId,
            userMessageId: MessageId.make(`msg_shared_${suffix}`),
            rootNodeId: nodeId,
            activeAttemptId: attemptId,
            status: "running",
            requestedAt: startedAt,
            startedAt,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        ],
        attempts: [
          {
            id: attemptId,
            runId,
            rootNodeId: nodeId,
            ordinal: 1,
            status: "running",
            providerThreadId,
            providerTurnId,
            startedAt,
            completedAt: null,
          },
        ],
        nodes: [
          {
            id: nodeId,
            threadId,
            runId,
            parentNodeId: null,
            rootNodeId: nodeId,
            kind: "root",
            status: "running",
            startedAt,
            completedAt: null,
          },
        ],
        providerThreads: [
          {
            id: providerThreadId,
            driver,
            providerInstanceId: instanceId,
            providerSessionId: sharedSessionId,
            appThreadId: threadId,
            ownerNodeId: null,
            status: "active",
            nativeThreadRef: {
              driver,
              nativeId: `native_shared_${suffix}`,
              strength: "strong",
            },
            createdAt: startedAt,
            updatedAt: startedAt,
          },
        ],
        providerSessions: [
          {
            id: sharedSessionId,
            driver,
            providerInstanceId: instanceId,
            status: sharedSessionStatus,
            updatedAt: now,
            lastError: null,
          },
        ],
        providerTurns: [
          {
            id: providerTurnId,
            threadId,
            providerThreadId,
            runAttemptId: attemptId,
            nodeId,
            ordinal: 1,
            status: "running",
            startedAt,
            completedAt: null,
          },
        ],
        runtimeRequests: [],
        subagents: [],
        messages: [],
        turnItems: [],
      } as unknown as OrchestrationV2ThreadProjection;
    };

    const committedCommands: Array<
      Parameters<EventSink.EventSinkV2["Service"]["commitCommand"]>[0]
    > = [];
    const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
    const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
    const layerConfig = ServerConfig.layerTest(process.cwd(), {
      prefix: "t3-provider-runtime-recovery-shared-",
    }).pipe(Layer.provide(NodeServices.layer));
    const layerBaseStores = Layer.mergeAll(
      EventStore.layer,
      CommandReceiptStore.layer,
      ProjectStore.layer,
      TurnItemPositionStore.layer,
      ThreadViewers.layer,
      ProjectionStore.layer,
      EffectOutbox.layer,
    ).pipe(Layer.provide(layerDatabase), Layer.provide(layerNode));
    const layerRealEventSink = EventSink.layerFromStores.pipe(
      Layer.provide(layerBaseStores),
      Layer.provide(layerDatabase),
      Layer.provide(layerNode),
    );

    const layer = Layer.fresh(ProviderRuntimeRecovery.layer).pipe(
      Layer.provide(layerDatabase),
      Layer.provide(ServerSettings.layerTest({ continueThreadsAfterServerUpdate: true })),
      Layer.provide(
        Layer.mergeAll(
          Layer.effect(
            ProjectionStore.ProjectionStoreV2,
            Effect.map(ProjectionStore.ProjectionStoreV2, (base) =>
              ProjectionStore.ProjectionStoreV2.of({
                ...base,
                getRuntimeRecoveryProjection: (threadId) =>
                  Effect.succeed(
                    threadId === threadA
                      ? makeProjection(threadA, runA, "a")
                      : makeProjection(threadB, runB, "b"),
                  ),
              }),
            ),
          ).pipe(Layer.provide(layerBaseStores)),
          Layer.effect(
            EventSink.EventSinkV2,
            Effect.map(EventSink.EventSinkV2, (base) =>
              EventSink.EventSinkV2.of({
                ...base,
                commitCommand: (input) => {
                  committedCommands.push(input);
                  for (const event of input.events) {
                    if (
                      event.type === "provider-session.updated" &&
                      event.payload.id === sharedSessionId &&
                      event.payload.status === "stopped"
                    ) {
                      sharedSessionStatus = "stopped";
                    }
                  }
                  return Effect.succeed({ committed: true, cancelledEffectCount: 0 } as never);
                },
                withProviderBatch: (effect) => effect,
              }),
            ),
          ).pipe(Layer.provide(layerRealEventSink)),
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
          Layer.effect(
            EffectOutbox.EffectOutboxV2,
            Effect.map(EffectOutbox.EffectOutboxV2, (base) =>
              EffectOutbox.EffectOutboxV2.of({
                ...base,
                listByCommandId: () => Effect.succeed([]),
                signalCancellations: () => Effect.void,
              }),
            ),
          ).pipe(Layer.provide(layerBaseStores)),
          SessionKeeper.layer.pipe(Layer.provide(layerConfig), Layer.provide(layerNode)),
        ),
      ),
    );

    return Effect.gen(function* () {
      const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
      yield* recovery.reconcileThreads!([threadA, threadB], "startup");

      assert.equal(sharedSessionStatus, "stopped");
      const continuationSourceRuns = committedCommands.flatMap((cmd) =>
        (cmd.effects ?? [])
          .filter((effect) => effect.request.type === "provider-runtime.continue")
          .map((effect) =>
            effect.request.type === "provider-runtime.continue"
              ? effect.request.sourceRunId
              : undefined,
          ),
      );
      assert.deepEqual(continuationSourceRuns, [runA, runB]);
    }).pipe(Effect.provide(layer));
  },
);
