import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ProviderThreadId,
  ProviderTurnId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ShellSnapshot,
  OrchestrationV2ShellStreamItem,
  OrchestrationV2ThreadStreamItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as TestSourceControlHost from "@t3tools/source-control-testing/TestSourceControlHost";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import { applyShellStreamEvents } from "../../../packages/client-runtime/src/state/shellReducer.ts";
import { deriveThreadRelationshipGraph } from "../../../packages/client-runtime/src/state/threadRelationships.ts";
import {
  applyThreadStreamItem,
  initialThreadStreamState,
} from "../../../packages/client-runtime/src/state/threadStream.ts";
import * as CheckpointStore from "./checkpointing/CheckpointStore.ts";
import * as ServerConfig from "./config.ts";
import * as McpSessionRegistryTestkit from "./mcp/McpSessionRegistry.testkit.ts";
import { ClaudeProviderCapabilities } from "./orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import * as EffectOutbox from "./orchestration-v2/EffectOutbox.ts";
import * as EffectWorker from "./orchestration-v2/EffectWorker.ts";
import * as EventSink from "./orchestration-v2/EventSink.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "./orchestration-v2/ProjectStore.ts";
import * as ProviderTurnStartFixtures from "../testkit/ProviderTurnStartFixtures.ts";
import * as RuntimeLayer from "./orchestration-v2/runtimeLayer.ts";
import { makeShellChangeLog } from "./orchestration-v2/ShellChangeLog.ts";
import { planShellResume } from "./orchestration-v2/ShellStream.ts";
import * as ThreadCommandExecutor from "./orchestration-v2/ThreadCommandExecutor.ts";
import * as OrchestrationEventStore from "./persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "./persistence/Sqlite.ts";
import * as ProjectEnrichmentService from "./project/ProjectEnrichmentService.ts";
import * as ProjectService from "./project/ProjectService.ts";
import * as WorktreeSetupTracker from "./project/WorktreeSetupTracker.ts";
import * as ModelManifest from "./provider/ModelManifest.ts";
import * as ProviderInstanceRegistry from "./provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "./serverSettings.ts";
import * as SourceControlProviderRegistry from "./sourceControl/SourceControlProviderRegistry.ts";
import * as VcsDriverRegistry from "./vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "./vcs/VcsProcess.ts";
import * as WorkspacePaths from "./workspace/WorkspacePaths.ts";
import { subscribeOrchestrationV2Shell, subscribeOrchestrationV2Thread } from "./ws.ts";

const driver = ProviderDriverKind.make("claudeAgent");
const instanceId = ProviderInstanceId.make("claudeAgent");
const model = "claude-test";
const modelSelection = { instanceId, model };

const makeAdapter = (cwd: string): ProviderAdapter.ProviderAdapter["Service"] => ({
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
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
          capabilities: ClaudeProviderCapabilities,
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
            yield* Queue.offer(events, {
              type: "provider_turn.updated",
              driver,
              providerTurn: {
                id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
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
        interruptTurn: () => Effect.void,
        respondToRuntimeRequest: () => Effect.void,
        readThreadSnapshot: () => Effect.die("unused"),
        rollbackThread: () => Effect.die("unused"),
        forkThread: () => Effect.die("unused"),
      };
    }),
});

const makeWsReparentLayer = (cwd: string) => {
  const orchestrationAdapter = makeAdapter(cwd);
  const providerInstance = {
    instanceId,
    driverKind: driver,
    continuationIdentity: { driverKind: driver, continuationKey: "claude:ws-reparent" },
    displayName: "Claude test",
    enabled: true,
    snapshot: { getSnapshot: Effect.succeed({}) } as unknown as ProviderInstance["snapshot"],
    orchestrationAdapter,
    textGeneration: {} as ProviderInstance["textGeneration"],
  } satisfies ProviderInstance;

  const layerPlatformBase = Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    FetchHttpClient.layer,
  );
  const layerServerConfig = ServerConfig.layerTest(cwd, { prefix: "t3-ws-reparent-" }).pipe(
    Layer.provide(layerPlatformBase),
  );
  const layerSettings = ServerSettings.layerTest();
  const layerVcsDriverRegistry = VcsDriverRegistry.layer.pipe(
    Layer.provide(VcsProcess.layer),
    Layer.provide(layerServerConfig),
    Layer.provide(layerPlatformBase),
  );
  const layerSourceControl = Layer.effect(
    SourceControlProviderRegistry.SourceControlProviderRegistry,
    SourceControlProviderRegistry.makeWithProviders([]),
  ).pipe(
    Layer.provide(Layer.mergeAll(layerVcsDriverRegistry, TestSourceControlHost.layer())),
    Layer.provide(layerServerConfig),
    Layer.provide(layerSettings),
    Layer.provide(layerPlatformBase),
  );
  const layerPlatform = Layer.merge(layerPlatformBase, layerSourceControl);
  const layerCheckpointStore = CheckpointStore.layer.pipe(Layer.provide(layerVcsDriverRegistry));
  const layerProviderInstanceRegistry = Layer.merge(
    ModelManifest.layerTest,
    Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
      getInstance: (id) => Effect.succeed(id === instanceId ? providerInstance : undefined),
      listInstances: Effect.succeed([providerInstance]),
      listUnavailable: Effect.succeed([]),
      streamChanges: Stream.empty,
      subscribeChanges: Effect.never,
    }),
  );
  const layerProjectEnrichment = Layer.effect(
    ProjectEnrichmentService.ProjectEnrichmentService,
    Effect.gen(function* () {
      const changes = yield* PubSub.unbounded<ProjectEnrichmentService.ProjectEnrichmentChange>();
      return {
        peek: () =>
          Effect.succeed({
            repositoryIdentity: null,
            faviconPath: null,
            repositoryIdentityResolved: true,
          }),
        request: () => Effect.void,
        readRepositoryIdentity: () => Effect.succeed(null),
        getAvailable: () =>
          Effect.succeed({
            repositoryIdentity: null,
            faviconPath: null,
            repositoryIdentityResolved: true,
          }),
        invalidate: () => Effect.void,
        refreshRepositoryIdentity: () => Effect.void,
        subscribeChanges: PubSub.subscribe(changes),
      };
    }),
  );

  // RuntimeLayer shares ONE OrchestrationEventStore PubSub across EventSink, Orchestrator,
  // ThreadManagementService, subscribeOrchestrationV2Thread, and subscribeOrchestrationV2Shell.
  return Layer.mergeAll(
    RuntimeLayer.layer,
    RuntimeLayer.layerEventSink,
    RuntimeLayer.layerEventInfrastructure,
    ThreadCommandExecutor.layer,
    EffectOutbox.layer,
    ProjectStore.layer,
  ).pipe(
    Layer.provideMerge(Layer.merge(RuntimeLayer.layerProjectService, WorktreeSetupTracker.layer)),
    Layer.provideMerge(layerProjectEnrichment),
    Layer.provide(WorkspacePaths.layer),
    Layer.provide(ProviderTurnStartFixtures.layer),
    Layer.provide(McpSessionRegistryTestkit.layer),
    Layer.provide(McpProviderSessions.layer),
    Layer.provideMerge(SqlitePersistence.layerMemory),
    Layer.provide(layerCheckpointStore),
    Layer.provide(layerServerConfig),
    Layer.provide(layerSettings),
    Layer.provide(layerProviderInstanceRegistry),
    Layer.provide(layerPlatform),
  );
};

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

describe("subagent reparent vanilla client stream compatibility", () => {
  it.live(
    "emits standard wire snapshots (never raw subagent.reparented) to live vanilla thread and shell subscribers, and forces snapshot on pre-reparent resume",
    () =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace("ws-reparent-vanilla");
        yield* Effect.gen(function* () {
          const projects = yield* ProjectService.ProjectService;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const eventStore = yield* OrchestrationEventStore.OrchestrationEventStore;
          const projectId = ProjectId.make("project:ws-reparent");
          const mainThreadId = ThreadId.make("thread:ws-main");

          yield* projects.create({
            commandId: CommandId.make("cmd:ws-create-project"),
            projectId,
            title: "WS Reparent Project",
            workspaceRoot: cwd,
          });

          // Set up M -> A and M -> B.
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:ws-create-main"),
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
            commandId: CommandId.make("cmd:ws-start-main"),
            threadId: mainThreadId,
            messageId: MessageId.make("msg:ws-main"),
            text: "Start main",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(mainRunning);

          const mainRun = (yield* orchestrator.getThreadProjection(mainThreadId)).runs[0]!;
          const spawnFromMain = (suffix: string, label: string) =>
            Effect.gen(function* () {
              const existing = new Set(
                (yield* orchestrator.getThreadProjection(mainThreadId)).subagents.map((s) => s.id),
              );
              const running = yield* waitForDomainEvent(
                orchestrator,
                (event) =>
                  event.threadId !== mainThreadId &&
                  event.type === "provider-turn.updated" &&
                  event.payload.status === "running",
              );
              yield* orchestrator.dispatch({
                type: "delegated_task.request",
                commandId: CommandId.make(`cmd:ws-delegate-${suffix}`),
                parentThreadId: mainThreadId,
                parentRunId: mainRun.id,
                parentNodeId: mainRun.rootNodeId!,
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
              yield* Fiber.join(running);
              return (yield* orchestrator.getThreadProjection(mainThreadId)).subagents.find(
                (s) => !existing.has(s.id),
              )!;
            });

          const taskA = yield* spawnFromMain("a", "Subagent A");
          const threadA = taskA.childThreadId!;
          const taskB = yield* spawnFromMain("b", "Handler B");
          const threadB = taskB.childThreadId!;

          // Add a paired delegate_task dynamic_tool turn item on M for taskA.
          const now = yield* DateTime.now;
          const delegateToolItemId = TurnItemId.make("item:ws-delegate-tool-a");
          yield* eventSink.write({
            events: [
              {
                id: EventId.make("event:ws-delegate-tool-a"),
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
                  providerTurnId: null,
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
                  input: { task: "Subagent A" },
                  output: { taskId: taskA.id, childThreadId: threadA },
                },
              },
            ],
          });

          // Record pre-reparent sequences for offline resume checks later.
          const preMainSeq = yield* eventStore.latestAgentSequence(mainThreadId);
          const preBSeq = yield* eventStore.latestAgentSequence(threadB);
          const preShellSeq = yield* eventStore.latestApplicationSequence;

          // Open LIVE vanilla subscriptions on M (bounded + dedupe + textDeltas), B (full), A (bounded), and Shell!
          const mainStream = yield* subscribeOrchestrationV2Thread({
            threadId: mainThreadId,
            requestCompletionMarker: true,
            acceptBoundedSnapshot: true,
            acceptDedupedBodies: true,
            acceptTextDeltas: true,
          });
          const bStream = yield* subscribeOrchestrationV2Thread({
            threadId: threadB,
            requestCompletionMarker: true,
          });
          const aStream = yield* subscribeOrchestrationV2Thread({
            threadId: threadA,
            requestCompletionMarker: true,
            acceptBoundedSnapshot: true,
          });
          const shellStream = yield* subscribeOrchestrationV2Shell({
            requestCompletionMarker: true,
          });

          const mainItems: Array<OrchestrationV2ThreadStreamItem> = [];
          const bItems: Array<OrchestrationV2ThreadStreamItem> = [];
          const aItems: Array<OrchestrationV2ThreadStreamItem> = [];
          const shellItems: Array<OrchestrationV2ShellStreamItem> = [];

          const mainSynced = yield* Deferred.make<void>();
          const bSynced = yield* Deferred.make<void>();
          const aSynced = yield* Deferred.make<void>();
          const shellSynced = yield* Deferred.make<void>();

          const mainMoved = yield* Deferred.make<void>();
          const bMoved = yield* Deferred.make<void>();
          const aMoved = yield* Deferred.make<void>();
          const shellMoved = yield* Deferred.make<void>();

          let mainVanilla = initialThreadStreamState;
          let bVanilla = initialThreadStreamState;
          let aVanilla = initialThreadStreamState;
          let shellVanilla: OrchestrationV2ShellSnapshot = {
            schemaVersion: 2,
            snapshotSequence: 0,
            projects: [],
            threads: [],
            archivedThreads: [],
          };
          let shellMidStreamAuthoritativeSnapshots = 0;

          const mainFiber = yield* mainStream.pipe(
            Stream.runForEach((item) =>
              Effect.gen(function* () {
                mainItems.push(item);
                mainVanilla = applyThreadStreamItem(mainVanilla, item);
                if (item.kind === "synchronized") yield* Deferred.succeed(mainSynced, undefined);
                if (
                  item.kind === "snapshot" &&
                  mainItems.some((seen) => seen.kind === "synchronized")
                ) {
                  yield* Deferred.succeed(mainMoved, undefined);
                }
              }),
            ),
            Effect.forkScoped,
          );
          const bFiber = yield* bStream.pipe(
            Stream.runForEach((item) =>
              Effect.gen(function* () {
                bItems.push(item);
                bVanilla = applyThreadStreamItem(bVanilla, item);
                if (item.kind === "synchronized") yield* Deferred.succeed(bSynced, undefined);
                if (
                  item.kind === "snapshot" &&
                  bItems.some((seen) => seen.kind === "synchronized")
                ) {
                  yield* Deferred.succeed(bMoved, undefined);
                }
              }),
            ),
            Effect.forkScoped,
          );
          const aFiber = yield* aStream.pipe(
            Stream.runForEach((item) =>
              Effect.gen(function* () {
                aItems.push(item);
                aVanilla = applyThreadStreamItem(aVanilla, item);
                if (item.kind === "synchronized") yield* Deferred.succeed(aSynced, undefined);
                if (
                  item.kind === "event" &&
                  item.event.type === "thread.metadata-updated" &&
                  item.event.payload.lineage.parentThreadId === threadB
                ) {
                  yield* Deferred.succeed(aMoved, undefined);
                }
              }),
            ),
            Effect.forkScoped,
          );
          const shellFiber = yield* shellStream.pipe(
            Stream.runForEach((item) =>
              Effect.gen(function* () {
                shellItems.push(item);
                if (item.kind === "synchronized") {
                  yield* Deferred.succeed(shellSynced, undefined);
                  return;
                }
                if (item.kind === "snapshot") {
                  const syncedAlready = shellItems.some((seen) => seen.kind === "synchronized");
                  if (syncedAlready && item.resolvedRepositoryIdentityRoots === undefined) {
                    shellMidStreamAuthoritativeSnapshots += 1;
                    shellVanilla = item.snapshot;
                    yield* Deferred.succeed(shellMoved, undefined);
                  } else if (!syncedAlready) {
                    shellVanilla = item.snapshot;
                  }
                  return;
                }
                if (item.kind !== "snapshot-required") {
                  shellVanilla = applyShellStreamEvents(shellVanilla, [item]);
                }
              }),
            ),
            Effect.forkScoped,
          );

          // Wait until all 4 vanilla clients complete initial sync.
          yield* Effect.all([
            Deferred.await(mainSynced),
            Deferred.await(bSynced),
            Deferred.await(aSynced),
            Deferred.await(shellSynced),
          ]);
          const aMessageCountBefore = aVanilla.projection!.messages.length;
          assert.isTrue(mainVanilla.projection!.subagents.some((s) => s.childThreadId === threadA));
          assert.isTrue(
            mainVanilla.projection!.turnItems.some((item) => item.id === delegateToolItemId),
          );
          assert.isFalse(bVanilla.projection!.subagents.some((s) => s.childThreadId === threadA));

          // Reparent A from M -> B while all 4 vanilla clients are subscribed!
          const moved = yield* orchestrator.reparentDelegatedTask({
            commandId: CommandId.make("cmd:ws-reparent-a-to-b"),
            childThreadId: threadA,
            targetParentThreadId: threadB,
            createdBy: "agent",
            creationSource: "mcp",
          });

          // Wait until all 4 live vanilla streams deliver the reparent updates.
          yield* Effect.all([
            Deferred.await(mainMoved),
            Deferred.await(bMoved),
            Deferred.await(aMoved),
            Deferred.await(shellMoved),
          ]);

          yield* Fiber.interrupt(mainFiber);
          yield* Fiber.interrupt(bFiber);
          yield* Fiber.interrupt(aFiber);
          yield* Fiber.interrupt(shellFiber);

          // Assert ZERO raw subagent.reparented events ever crossed the wire on ANY stream!
          for (const [label, items] of [
            ["main", mainItems],
            ["target B", bItems],
            ["child A", aItems],
          ] as const) {
            assert.isFalse(
              items.some(
                (item) =>
                  item.kind === "event" && (item.event.type as string) === "subagent.reparented",
              ),
              `${label} stream must never emit raw subagent.reparented to vanilla clients`,
            );
          }

          // Verify vanilla M state: A's subagent card AND paired delegate_task dynamic_tool are gone!
          assert.deepStrictEqual(
            mainVanilla.projection!.subagents.map((s) => s.childThreadId),
            [threadB],
          );
          assert.isFalse(
            mainVanilla.projection!.turnItems.some(
              (item) =>
                item.id === delegateToolItemId ||
                (item.type === "subagent" && item.childThreadId === threadA),
            ),
          );

          // Verify vanilla B state: A's subagent card is present with newTaskId!
          assert.isNotNull(moved.taskId);
          const movedTaskId = moved.taskId!;
          assert.deepStrictEqual(
            bVanilla.projection!.subagents.map((s) => ({
              id: s.id,
              childThreadId: s.childThreadId,
            })),
            [{ id: movedTaskId, childThreadId: threadA }],
          );
          assert.isTrue(
            bVanilla.projection!.turnItems.some(
              (item) => item.type === "subagent" && item.subagentId === movedTaskId,
            ),
          );

          // Verify vanilla A state: NEVER deleted, transcript intact, lineage updated to B!
          assert.isFalse(
            aItems.some((item) => item.kind === "event" && item.event.type === "thread.deleted"),
            "Child thread must never be deleted during reparent",
          );
          assert.strictEqual(aVanilla.projection!.thread.id, threadA);
          assert.strictEqual(aVanilla.projection!.thread.lineage.parentThreadId, threadB);
          assert.deepStrictEqual(aVanilla.projection!.thread.forkedFrom, {
            type: "node",
            nodeId: movedTaskId,
          });
          assert.strictEqual(aVanilla.projection!.messages.length, aMessageCountBefore);

          // Verify vanilla shell state: authoritative snapshot without resolvedRepositoryIdentityRoots
          // replaced shell rows (bumping client generation to invalidate threadFamilies).
          assert.isAtLeast(shellMidStreamAuthoritativeSnapshots, 1);
          const shellThreadA = shellVanilla.threads.find((t) => t.id === threadA);
          assert.strictEqual(shellThreadA?.lineage.parentThreadId, threadB);

          // Verify vanilla relationship graph reflects M -> B -> A with NO M -> A edge!
          const mainGraph = deriveThreadRelationshipGraph({
            threads: shellVanilla.threads,
            projection: mainVanilla.projection,
          });
          assert.isFalse(
            mainGraph.edges.some(
              (edge) => edge.sourceThreadId === mainThreadId && edge.targetThreadId === threadA,
            ),
            "M relationship graph must no longer link M -> A",
          );
          assert.isTrue(
            mainGraph.edges.some(
              (edge) => edge.sourceThreadId === threadB && edge.targetThreadId === threadA,
            ),
            "Relationship graph must show B -> A",
          );

          // Offline / cached vanilla client RESUME across reparent must force snapshot (not stale deltas)!
          const takeInitial = <T extends { readonly kind: string }, E>(
            stream: Stream.Stream<T, E>,
          ) =>
            stream.pipe(
              Stream.takeUntil((item) => item.kind === "synchronized"),
              Stream.runCollect,
              Effect.map((items) => Array.from(items)),
            );

          const resumedMain = yield* subscribeOrchestrationV2Thread({
            threadId: mainThreadId,
            afterSequence: preMainSeq,
            requestCompletionMarker: true,
          }).pipe(Effect.flatMap(takeInitial));
          assert.strictEqual(resumedMain[0]?.kind, "snapshot");
          assert.isFalse(
            resumedMain.some(
              (item) =>
                item.kind === "event" && (item.event.type as string) === "subagent.reparented",
            ),
          );

          const resumedB = yield* subscribeOrchestrationV2Thread({
            threadId: threadB,
            afterSequence: preBSeq,
            requestCompletionMarker: true,
          }).pipe(Effect.flatMap(takeInitial));
          assert.strictEqual(resumedB[0]?.kind, "snapshot");

          const resumedShell = yield* subscribeOrchestrationV2Shell({
            afterSequence: preShellSeq,
            requestCompletionMarker: true,
          }).pipe(Effect.flatMap(takeInitial));
          assert.strictEqual(resumedShell[0]?.kind, "snapshot");

          const headShellSeq = yield* eventStore.latestApplicationSequence;
          const resumePlan = yield* planShellResume(
            eventStore,
            preShellSeq,
            headShellSeq,
            Effect.succeed([]),
          );
          assert.strictEqual(resumePlan.kind, "snapshot");

          // Verify ShellChangeLog also forces snapshot across subagent.reparented!
          const changeLog = makeShellChangeLog();
          const allAppEvents = yield* eventStore
            .readApplicationEvents({ afterSequence: 0, throughSequence: headShellSeq })
            .pipe(Stream.runCollect);
          changeLog.record(Array.from(allAppEvents));
          assert.isUndefined(
            changeLog.changesAfter(preShellSeq),
            "ShellChangeLog must refuse incremental changes across subagent.reparented",
          );
        }).pipe(Effect.provide(makeWsReparentLayer(cwd)));
      }).pipe(
        Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer)),
      ),
  );
});
