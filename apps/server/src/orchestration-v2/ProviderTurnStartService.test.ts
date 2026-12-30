import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it as effectIt } from "@effect/vitest";
import {
  CheckpointScopeId,
  CommandId,
  ContextTransferId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProviderThread,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { expect, vi } from "vite-plus/test";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderTurnStartFixtures from "../../testkit/ProviderTurnStartFixtures.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderAuthService from "../provider/ProviderAuthService.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as SessionKeeper from "../provider/SessionKeeper.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
  type CliproxyAccountPinStoreShape,
} from "../provider/antigravityAuthSupport.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  CliproxySessionAffinityLookup,
  type CliproxySessionAffinityLookupShape,
} from "../usage/cliproxyApi.ts";
import { layerThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ProviderTurnStart from "./ProviderTurnStartService.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as ThreadViewers from "./ThreadViewers.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";

const makeTurnStartTestLayer = (options: {
  readonly name: string;
  readonly getThreadRecords: ProjectionStore.ProjectionStoreV2Shape["getThreadRecords"];
  readonly getTurnStartContext?: ProjectionStore.ProjectionStoreV2Shape["getTurnStartContext"];
  readonly getRun?: ProjectionStore.ProjectionStoreV2Shape["getRun"];
  readonly getInheritedBackgroundTurnItems?: ProjectionStore.ProjectionStoreV2Shape["getInheritedBackgroundTurnItems"];
  readonly write: EventSink.EventSinkV2["Service"]["write"];
  readonly open: ProviderSessionManager.ProviderSessionManagerV2["Service"]["open"];
  readonly startRootRun: RunExecutionService.RunExecutionServiceV2Shape["startRootRun"];
  readonly sessionKeeper?: Partial<SessionKeeper.SessionKeeperShape>;
  readonly cliproxyPinStore?: CliproxyAccountPinStoreShape;
  readonly cliproxyLookup?: CliproxySessionAffinityLookupShape;
}) => {
  const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
  const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
  const layerConfig = ServerConfig.layerTest(process.cwd(), {
    prefix: `t3-turn-start-${options.name}-`,
  }).pipe(Layer.provide(NodeServices.layer));
  const layerSettings = ServerSettings.layerTest();
  const layerIdAllocator = IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer));
  const layerEffectOutbox = EffectOutbox.layer.pipe(Layer.provide(layerDatabase));
  const layerBaseStores = Layer.mergeAll(
    EventStore.layer,
    CommandReceiptStore.layer,
    ProjectStore.layer,
    layerEffectOutbox,
    TurnItemPositionStore.layer,
    ThreadViewers.layer,
    ProjectionStore.layer,
  ).pipe(Layer.provide(layerDatabase), Layer.provide(layerNode));
  const layerRealEventSink = EventSink.layerFromStores.pipe(
    Layer.provide(layerBaseStores),
    Layer.provide(layerDatabase),
    Layer.provide(layerNode),
  );
  const layerReplay = ProviderReplayHarness.layerWithRegistry(
    { name: `turn-start-${options.name}` },
    ProviderAdapterRegistry.layerFromAdapters([]),
    { databaseLayer: layerDatabase, runEffectWorker: false },
  );
  const layerSessionManager = Layer.fromBuild((_, scope) =>
    Effect.flatMap(Layer.makeMemoMap, (isolatedMemoMap) =>
      Layer.buildWithMemoMap(
        Layer.effect(
          ProviderSessionManager.ProviderSessionManagerV2,
          Effect.map(ProviderSessionManager.ProviderSessionManagerV2, (base) =>
            ProviderSessionManager.ProviderSessionManagerV2.of({
              ...base,
              open: options.open,
            }),
          ),
        ).pipe(Layer.provide(layerReplay)),
        isolatedMemoMap,
        scope,
      ),
    ),
  );
  const layerProjectStore = Layer.effect(
    ProjectStore.ProjectStoreV2,
    Effect.map(ProjectStore.ProjectStoreV2, (base) =>
      ProjectStore.ProjectStoreV2.of({
        ...base,
        get: () =>
          Effect.succeedSome({
            workspaceRoot: "/tmp/reattach-project",
            trackedFolders: [],
          } as never),
      }),
    ),
  ).pipe(Layer.provide(layerBaseStores));
  const layerProjectService = Layer.effect(
    ProjectService.ProjectService,
    Effect.map(ProjectService.ProjectService, (base) =>
      ProjectService.ProjectService.of({
        ...base,
        getById: () =>
          Effect.succeedSome({
            workspaceRoot: "/tmp/reattach-project",
            trackedFolders: [],
          } as never),
      }),
    ),
  ).pipe(Layer.provide(ProviderTurnStartFixtures.layer));
  const layerProjectionStore = Layer.effect(
    ProjectionStore.ProjectionStoreV2,
    Effect.map(ProjectionStore.ProjectionStoreV2, (base) =>
      ProjectionStore.ProjectionStoreV2.of({
        ...base,
        getThreadRecords: options.getThreadRecords,
        ...(options.getTurnStartContext === undefined
          ? {}
          : { getTurnStartContext: options.getTurnStartContext }),
        ...(options.getRun === undefined ? {} : { getRun: options.getRun }),
        ...(options.getInheritedBackgroundTurnItems === undefined
          ? {}
          : { getInheritedBackgroundTurnItems: options.getInheritedBackgroundTurnItems }),
      }),
    ),
  ).pipe(Layer.provide(layerBaseStores));
  const layerWorktreeRestore = layerThreadWorktreeRestore.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerProjectService,
        ProviderTurnStartFixtures.layer,
        layerProjectionStore,
        layerSettings,
        layerConfig,
        layerNode,
      ),
    ),
  );
  const layerProviderAuth = ProviderAuthService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerSessionManager,
        layerProjectionStore,
        ProviderInstanceRegistry.layerEmpty,
      ),
    ),
  );
  const layerDelegateLaunches = DelegateLaunches.layer.pipe(
    Layer.provide(Layer.mergeAll(layerProjectionStore, ProviderInstanceRegistry.layerEmpty)),
  );
  const layerSessionKeeper =
    options.sessionKeeper === undefined
      ? Layer.empty
      : Layer.effect(
          SessionKeeper.SessionKeeper,
          Effect.map(SessionKeeper.SessionKeeper, (base) =>
            SessionKeeper.SessionKeeper.of({
              ...base,
              ...options.sessionKeeper,
            }),
          ),
        ).pipe(
          Layer.provide(
            SessionKeeper.layer.pipe(Layer.provide(layerConfig), Layer.provide(layerNode)),
          ),
        );

  return Layer.merge(
    layerEffectOutbox,
    Layer.fresh(ProviderTurnStart.layer).pipe(
      Layer.provide(
        Layer.mergeAll(
          layerNode,
          FileSystem.layerNoop({ exists: () => Effect.succeed(true) }),
          layerSettings,
          layerIdAllocator,
          layerDelegateLaunches,
          ContextHandoffService.layer.pipe(Layer.provide(layerIdAllocator)),
          ProviderTurnStartFixtures.layer.pipe(Layer.provide(layerConfig)),
          layerProjectService,
          layerWorktreeRestore,
          TurnItemPositionStore.layer.pipe(Layer.provide(layerDatabase)),
          layerEffectOutbox,
          layerProjectStore,
          Layer.effect(
            EventSink.EventSinkV2,
            Effect.map(EventSink.EventSinkV2, (base) =>
              EventSink.EventSinkV2.of({
                ...base,
                write: options.write,
              }),
            ),
          ).pipe(Layer.provide(layerRealEventSink)),
          layerProjectionStore,
          layerSessionManager,
          layerProviderAuth,
          Layer.succeed(
            RunExecutionService.RunExecutionServiceV2,
            RunExecutionService.RunExecutionServiceV2.of({
              startRootRun: options.startRootRun,
              forkBaseline: () => Effect.succeed(Effect.void),
            }),
          ),
          Layer.succeed(
            RuntimePolicy.RuntimePolicyV2,
            RuntimePolicy.RuntimePolicyV2.of({
              resolve: () =>
                Effect.succeed(
                  ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                    runtimeMode: "full-access",
                    interactionMode: "default",
                    cwd: "/tmp/reattach-project",
                  }),
                ),
            }),
          ),
          layerSessionKeeper,
          ...(options.cliproxyPinStore === undefined
            ? []
            : [Layer.succeed(CliproxyAccountPinStore, options.cliproxyPinStore)]),
          ...(options.cliproxyLookup === undefined
            ? []
            : [Layer.succeed(CliproxySessionAffinityLookup, options.cliproxyLookup)]),
        ).pipe(Layer.provideMerge(layerConfig)),
      ),
    ),
  );
};

effectIt.effect(
  "reattachKept adopts an active running run in place without creating a new run or message",
  () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe("2026-12-06T22:00:00.000Z");
      const threadId = ThreadId.make("thread-reattach-active");
      const projectId = ProjectId.make("project-reattach-active");
      const providerSessionId = ProviderSessionId.make("session-reattach-active");
      const providerThreadId = ProviderThreadId.make("pthread-reattach-active");
      const runId = RunId.make("run-reattach-active");
      const attemptId = RunAttemptId.make("attempt-reattach-active");
      const rootNodeId = NodeId.make("node-reattach-root");
      const checkpointScopeId = CheckpointScopeId.make("scope-reattach-root");
      const providerTurnId = ProviderTurnId.make("pturn-reattach-active");
      const userMessageId = MessageId.make("msg-reattach-user");
      const subagentNodeId = NodeId.make("node-reattach-subagent");
      const toolNodeId = NodeId.make("node-reattach-tool");
      const instanceId = ProviderInstanceId.make("antigravity");
      const driver = ProviderDriverKind.make("antigravity");

      const providerThread = {
        id: providerThreadId,
        driver,
        providerInstanceId: instanceId,
        providerSessionId,
        appThreadId: threadId,
        status: "running" as const,
        nativeThreadRef: {
          driver,
          nativeId: "native-acp-sess-1",
          strength: "strong" as const,
        },
        nativeMetadata: { itemIdentityVersion: 2 as const },
        createdAt: now,
        updatedAt: now,
      };
      const projection = {
        thread: {
          id: threadId,
          projectId,
          title: "MoE",
          branch: null,
          worktreePath: null,
          modelSelection: { instanceId, model: "gemini-3-pro" },
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          creationSource: "web" as const,
          lineage: {
            parentThreadId: null,
            relationshipToParent: null,
            rootThreadId: threadId,
          },
          createdAt: now,
          updatedAt: now,
        },
        runs: [
          {
            id: runId,
            threadId,
            ordinal: 3,
            status: "running" as const,
            userMessageId,
            activeAttemptId: attemptId,
            rootNodeId,
            providerThreadId,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "gemini-3-pro" },
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            createdAt: now,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
          },
        ],
        attempts: [
          {
            id: attemptId,
            runId,
            threadId,
            ordinal: 1,
            status: "running" as const,
            rootNodeId,
            providerThreadId,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
          },
        ],
        nodes: [
          {
            id: rootNodeId,
            threadId,
            runId,
            kind: "root" as const,
            status: "running" as const,
            providerThreadId,
            checkpointScopeId,
            startedAt: now,
            completedAt: null,
          },
          {
            id: toolNodeId,
            threadId,
            runId,
            parentNodeId: rootNodeId,
            rootNodeId,
            kind: "tool_call" as const,
            status: "running" as const,
            providerThreadId,
            providerTurnId,
            startedAt: now,
            completedAt: null,
          },
        ],
        providerThreads: [providerThread],
        providerSessions: [{ id: providerSessionId, status: "ready" as const }],
        providerTurns: [
          {
            id: providerTurnId,
            threadId,
            runId,
            runAttemptId: attemptId,
            providerThreadId,
            ordinal: 106,
            status: "running" as const,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
          },
        ],
        messages: [
          {
            id: userMessageId,
            threadId,
            runId,
            role: "user" as const,
            status: "completed" as const,
            text: "Please check MoE",
            attachments: [],
            createdBy: "user" as const,
            creationSource: "web" as const,
            createdAt: now,
            updatedAt: now,
          },
        ],
        turnItems: [
          {
            id: "item-assistant-5",
            threadId,
            runId,
            nodeId: NodeId.make("node-assistant-5"),
            providerTurnId,
            ordinal: 42,
            type: "assistant_message" as const,
            status: "streaming" as const,
            text: "[PR 1A](t3-thread",
          },
          {
            id: "item-cmd-1",
            threadId,
            runId,
            nodeId: toolNodeId,
            providerTurnId,
            ordinal: 43,
            type: "command_execution" as const,
            status: "running" as const,
            title: "vp test",
            backgrounded: true,
          },
        ],
        subagents: [
          {
            id: subagentNodeId,
            threadId,
            runId,
            providerThreadId,
            origin: "provider_native" as const,
            childThreadId: null,
            status: "running" as const,
            label: "Research subagent",
          },
        ],
        runtimeRequests: [],
        checkpointScopes: [
          {
            id: checkpointScopeId,
            threadId,
            runId,
            rootNodeId,
            workspaceRoot: "/tmp/reattach-project",
            createdAt: now,
          },
        ],
        checkpoints: [],
        contextHandoffs: [],
      } as unknown as OrchestrationV2ThreadProjection;

      const open = vi.fn(() =>
        Effect.succeed({
          driver,
          providerSessionId,
          resumeThread: vi.fn((input: { readonly providerThread: typeof providerThread }) =>
            Effect.succeed(input.providerThread),
          ),
        } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime),
      );
      const startRootRun = vi.fn(() => Effect.void);
      const write = vi.fn(() => Effect.succeed([]));

      const getThreadRecordsCalls: Array<{
        readonly fields: ReadonlyArray<string> | undefined;
        readonly filter: unknown;
      }> = [];
      const layer = makeTurnStartTestLayer({
        name: "active",
        getThreadRecords: (_tid, fields, filter) => {
          getThreadRecordsCalls.push({ fields: fields as ReadonlyArray<string>, filter });
          return Effect.succeed(projection as never);
        },
        getInheritedBackgroundTurnItems: () => Effect.succeed([]),
        write,
        open,
        startRootRun,
      });

      const result = yield* Effect.gen(function* () {
        const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;
        return yield* service.reattachKept!({
          providerSessionId,
          driver,
          threadId,
          providerThreadId,
          socket: "/tmp/kept.sock",
          unit: null,
          pending: [],
          nativeTurnIds: ["native-acp-sess-1:turn:106"],
          consumers: [
            {
              threadId,
              providerThreadId,
              nativeTurnIds: ["native-acp-sess-1:turn:106"],
              runId,
              attemptId,
              providerTurnId,
              providerTurnOrdinal: 106,
            },
          ],
          continueRun: true,
        });
      }).pipe(Effect.provide(layer));

      expect(result.adoptedThreadIds).toEqual([threadId]);
      expect(result.reattachedIdleThreadIds).toEqual([]);
      expect(result.failedThreadIds).toEqual([]);
      expect(result.legacyFallbackConsumers).toEqual([]);
      expect(write).not.toHaveBeenCalled();
      expect(open).toHaveBeenCalledWith(
        expect.objectContaining({
          resumeFromSession: { id: providerSessionId, status: "ready" },
          initialNativeThreadId: "native-acp-sess-1",
          initialProviderItemIdentityVersion: 2,
        }),
      );
      expect(startRootRun).toHaveBeenCalledExactlyOnceWith(
        expect.objectContaining({
          run: expect.objectContaining({ id: runId }),
          attempt: expect.objectContaining({ id: attemptId }),
          rootNode: expect.objectContaining({ id: rootNodeId }),
          providerTurnOrdinal: 106,
          adopted: expect.objectContaining({
            latestTurnItemOrdinal: 10600,
            rootProviderTurn: expect.objectContaining({ id: providerTurnId }),
            openSubagents: [expect.objectContaining({ id: subagentNodeId })],
            openRootToolCallIds: ["item-cmd-1"],
            activeBackgroundTurnItemIds: ["item-cmd-1"],
          }),
        }),
      );
      const turnItemsCall = getThreadRecordsCalls.find((call) =>
        call.fields?.includes("turnItems"),
      );
      expect(turnItemsCall?.filter).toEqual({
        attemptIds: [attemptId],
        messageIds: [userMessageId],
        turnItemRunId: runId,
      });
    }),
);

effectIt.effect(
  "reattachKept reattaches idle between-turns sessions, reports legacy fallback, and releases orphan holds on failure",
  () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe("2026-12-06T22:00:00.000Z");
      const idleThreadId = ThreadId.make("thread-reattach-idle");
      const legacyThreadId = ThreadId.make("thread-reattach-legacy");
      const failedThreadId = ThreadId.make("thread-reattach-failed");
      const projectId = ProjectId.make("project-reattach-misc");
      const idleSessionId = ProviderSessionId.make("session-reattach-idle");
      const legacySessionId = ProviderSessionId.make("session-reattach-legacy");
      const failedSessionId = ProviderSessionId.make("session-reattach-failed");
      const idleProviderThreadId = ProviderThreadId.make("pthread-reattach-idle");
      const legacyProviderThreadId = ProviderThreadId.make("pthread-reattach-legacy");
      const failedProviderThreadId = ProviderThreadId.make("pthread-reattach-failed");
      const instanceId = ProviderInstanceId.make("antigravity");
      const driver = ProviderDriverKind.make("antigravity");

      const makeIdleProjection = (
        tid: ThreadId,
        ptid: ProviderThreadId,
        sid: ProviderSessionId,
        cancelledRun = false,
      ) =>
        ({
          thread: {
            id: tid,
            projectId,
            title: "Idle",
            branch: null,
            worktreePath: null,
            modelSelection: { instanceId, model: "gemini-3-pro" },
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            creationSource: "web" as const,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: tid },
            createdAt: now,
            updatedAt: now,
          },
          runs: cancelledRun
            ? [
                {
                  id: RunId.make(`run-cancelled-${tid}`),
                  threadId: tid,
                  ordinal: 1,
                  status: "cancelled" as const,
                  providerThreadId: ptid,
                  providerInstanceId: instanceId,
                },
              ]
            : [],
          attempts: [],
          nodes: [],
          providerThreads: [
            {
              id: ptid,
              driver,
              providerInstanceId: instanceId,
              providerSessionId: sid,
              appThreadId: tid,
              status: "idle" as const,
              nativeThreadRef: { driver, nativeId: `native-${tid}`, strength: "strong" as const },
              createdAt: now,
              updatedAt: now,
            },
          ],
          providerSessions: [{ id: sid, status: "ready" as const }],
          providerTurns: [],
          messages: [],
          turnItems: [],
          subagents: [],
          runtimeRequests: [],
          checkpoints: [],
          contextHandoffs: [],
        }) as unknown as OrchestrationV2ThreadProjection;

      const projections = new Map<ThreadId, OrchestrationV2ThreadProjection>([
        [idleThreadId, makeIdleProjection(idleThreadId, idleProviderThreadId, idleSessionId)],
        [
          legacyThreadId,
          makeIdleProjection(legacyThreadId, legacyProviderThreadId, legacySessionId, true),
        ],
        [
          failedThreadId,
          makeIdleProjection(failedThreadId, failedProviderThreadId, failedSessionId),
        ],
      ]);

      const resumeThread = vi.fn((input: { readonly providerThread: unknown }) =>
        Effect.succeed(input.providerThread),
      );
      const releaseIdleReattach = vi.fn(() => undefined);
      const releasedOrphanHold = vi.fn();
      const startRootRun = vi.fn(() => Effect.void);

      const idleRecordFields: Array<ReadonlyArray<string>> = [];
      const layer = makeTurnStartTestLayer({
        name: "misc",
        getThreadRecords: (tid, fields) => {
          if (tid === idleThreadId && Array.isArray(fields)) {
            idleRecordFields.push(fields as ReadonlyArray<string>);
          }
          return Effect.succeed(projections.get(tid)! as never);
        },
        write: () => Effect.succeed([]),
        open: (openInput) =>
          openInput.providerSessionId === failedSessionId
            ? Effect.fail(new Error("socket died") as never)
            : Effect.succeed({
                driver,
                providerSessionId: openInput.providerSessionId,
                resumeThread,
              } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime),
        startRootRun,
        sessionKeeper: {
          releaseIdleReattach,
          reattachedTurns: (sid, ptid) =>
            sid === failedSessionId && ptid === failedProviderThreadId
              ? {
                  nativeTurnIds: [],
                  release: Effect.sync(() => releasedOrphanHold()),
                }
              : undefined,
        },
      });

      yield* Effect.gen(function* () {
        const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;

        // 1. Idle between-turns session reattaches via resumeThread + releaseIdleReattach.
        const idleResult = yield* service.reattachKept!({
          providerSessionId: idleSessionId,
          driver,
          threadId: idleThreadId,
          providerThreadId: idleProviderThreadId,
          socket: "/tmp/idle.sock",
          unit: null,
          pending: [],
          nativeTurnIds: [],
          continueRun: false,
        });
        expect(idleResult.reattachedIdleThreadIds).toEqual([idleThreadId]);
        expect(idleResult.failedThreadIds).toEqual([]);
        expect(startRootRun).not.toHaveBeenCalled();
        expect(resumeThread).toHaveBeenCalledWith(
          expect.objectContaining({
            appThread: expect.objectContaining({ id: idleThreadId }),
          }),
        );
        expect(releaseIdleReattach).toHaveBeenCalledWith(idleSessionId);
        expect(idleRecordFields.some((fields) => fields.includes("turnItems"))).toBe(false);

        // 2. Legacy pre-upgrade record (continueRun: true, run already cancelled) falls back cleanly.
        const legacyResult = yield* service.reattachKept!({
          providerSessionId: legacySessionId,
          driver,
          threadId: legacyThreadId,
          providerThreadId: legacyProviderThreadId,
          socket: "/tmp/legacy.sock",
          unit: null,
          pending: [],
          nativeTurnIds: ["turn-old"],
          continueRun: true,
        });
        expect(legacyResult.legacyFallbackConsumers).toEqual([
          {
            driver,
            threadId: legacyThreadId,
            providerThreadId: legacyProviderThreadId,
            providerSessionId: legacySessionId,
          },
        ]);
        expect(legacyResult.failedThreadIds).toEqual([]);

        // 3. Failure reports failedThreadIds and releases any held reattach slot.
        const failedResult = yield* service.reattachKept!({
          providerSessionId: failedSessionId,
          driver,
          threadId: failedThreadId,
          providerThreadId: failedProviderThreadId,
          socket: "/tmp/failed.sock",
          unit: null,
          pending: [],
          nativeTurnIds: [],
          continueRun: false,
        });
        expect(failedResult.failedThreadIds).toEqual([failedThreadId]);
        expect(releasedOrphanHold).toHaveBeenCalledOnce();
      }).pipe(Effect.provide(layer));
    }),
);

effectIt.effect(
  "reattachKept re-enqueues provider-turn.start for an orphaned starting run without duplicating an already pending start",
  () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe("2026-12-06T22:00:00.000Z");
      const projectId = ProjectId.make("project-reattach-starting");
      const orphanedThreadId = ThreadId.make("thread-reattach-orphaned-starting");
      const pendingThreadId = ThreadId.make("thread-reattach-pending-starting");
      const orphanedSessionId = ProviderSessionId.make("session-reattach-orphaned-starting");
      const pendingSessionId = ProviderSessionId.make("session-reattach-pending-starting");
      const orphanedProviderThreadId = ProviderThreadId.make("pthread-reattach-orphaned-starting");
      const pendingProviderThreadId = ProviderThreadId.make("pthread-reattach-pending-starting");
      const orphanedRunId = RunId.make("run-reattach-orphaned-starting");
      const pendingRunId = RunId.make("run-reattach-pending-starting");
      const instanceId = ProviderInstanceId.make("antigravity");
      const driver = ProviderDriverKind.make("antigravity");

      const makeStartingProjection = (
        tid: ThreadId,
        ptid: ProviderThreadId,
        sid: ProviderSessionId,
        runId: RunId,
      ) =>
        ({
          thread: {
            id: tid,
            projectId,
            title: "Starting",
            branch: null,
            worktreePath: null,
            modelSelection: { instanceId, model: "gemini-3-pro" },
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            creationSource: "web" as const,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: tid },
            createdAt: now,
            updatedAt: now,
          },
          runs: [
            {
              id: runId,
              threadId: tid,
              ordinal: 6,
              status: "starting" as const,
              userMessageId: MessageId.make(`msg-${runId}`),
              activeAttemptId: RunAttemptId.make(`attempt-${runId}`),
              rootNodeId: NodeId.make(`node-${runId}`),
              providerThreadId: ptid,
              providerInstanceId: instanceId,
              modelSelection: { instanceId, model: "gemini-3-pro" },
              requestedAt: now,
              startedAt: null,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          ],
          attempts: [],
          nodes: [],
          providerThreads: [
            {
              id: ptid,
              driver,
              providerInstanceId: instanceId,
              providerSessionId: sid,
              appThreadId: tid,
              ownerNodeId: null,
              status: "idle" as const,
              nativeThreadRef: { driver, nativeId: `native-${tid}`, strength: "strong" as const },
              createdAt: now,
              updatedAt: now,
            },
          ],
          providerSessions: [{ id: sid, status: "ready" as const }],
          providerTurns: [],
          messages: [],
          turnItems: [],
          subagents: [],
          runtimeRequests: [],
          checkpoints: [],
          contextHandoffs: [],
        }) as unknown as OrchestrationV2ThreadProjection;

      const projections = new Map<ThreadId, OrchestrationV2ThreadProjection>([
        [
          orphanedThreadId,
          makeStartingProjection(
            orphanedThreadId,
            orphanedProviderThreadId,
            orphanedSessionId,
            orphanedRunId,
          ),
        ],
        [
          pendingThreadId,
          makeStartingProjection(
            pendingThreadId,
            pendingProviderThreadId,
            pendingSessionId,
            pendingRunId,
          ),
        ],
      ]);

      const layer = makeTurnStartTestLayer({
        name: "orphaned-starting",
        getThreadRecords: (tid) => Effect.succeed(projections.get(tid)! as never),
        write: () => Effect.succeed([]),
        open: (openInput) =>
          Effect.succeed({
            driver,
            providerSessionId: openInput.providerSessionId,
            resumeThread: ({ providerThread }: { readonly providerThread: unknown }) =>
              Effect.succeed(providerThread),
          } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime),
        startRootRun: () => Effect.void,
        sessionKeeper: { releaseIdleReattach: () => undefined },
      });

      yield* Effect.gen(function* () {
        const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;
        const outbox = yield* EffectOutbox.EffectOutboxV2;

        // Seed a cancelled start effect for orphanedThreadId (simulating pre-fix shutdown drain).
        yield* outbox.enqueue([
          {
            id: "effect:cancelled-orphaned-start",
            commandId: CommandId.make("command:cancelled-orphaned-start"),
            threadId: orphanedThreadId,
            request: { type: "provider-turn.start", runId: orphanedRunId },
          },
        ]);
        yield* outbox.cancelUnsettled({
          threadId: orphanedThreadId,
          effectTypes: ["provider-turn.start"],
          reason: "Cancelled on shutdown",
        });

        // Seed an already-pending start effect for pendingThreadId (preserved across restart).
        yield* outbox.enqueue([
          {
            id: "effect:preserved-pending-start",
            commandId: CommandId.make("command:preserved-pending-start"),
            threadId: pendingThreadId,
            request: { type: "provider-turn.start", runId: pendingRunId },
          },
        ]);

        const orphanedResult = yield* service.reattachKept!({
          providerSessionId: orphanedSessionId,
          driver,
          threadId: orphanedThreadId,
          providerThreadId: orphanedProviderThreadId,
          socket: "/tmp/orphaned.sock",
          unit: null,
          pending: [],
          nativeTurnIds: [],
          continueRun: false,
        });
        expect(orphanedResult.reattachedIdleThreadIds).toEqual([orphanedThreadId]);
        expect(orphanedResult.failedThreadIds).toEqual([]);

        const pendingResult = yield* service.reattachKept!({
          providerSessionId: pendingSessionId,
          driver,
          threadId: pendingThreadId,
          providerThreadId: pendingProviderThreadId,
          socket: "/tmp/pending.sock",
          unit: null,
          pending: [],
          nativeTurnIds: [],
          continueRun: false,
        });
        expect(pendingResult.reattachedIdleThreadIds).toEqual([pendingThreadId]);
        expect(pendingResult.failedThreadIds).toEqual([]);

        const claimed: Array<EffectOutbox.OrchestrationEffectV2> = [];
        while (true) {
          const next = yield* outbox.claimNext({ workerId: "verify-worker", lane: "turns" });
          if (Option.isNone(next)) break;
          claimed.push(next.value);
          yield* outbox.succeed({ effectId: next.value.id, workerId: "verify-worker" });
        }

        const orphanedStarts = claimed.filter((effect) => effect.threadId === orphanedThreadId);
        expect(orphanedStarts).toHaveLength(1);
        expect(orphanedStarts[0]?.request).toEqual({
          type: "provider-turn.start",
          runId: orphanedRunId,
        });

        const pendingStarts = claimed.filter((effect) => effect.threadId === pendingThreadId);
        expect(pendingStarts).toHaveLength(1);
        expect(pendingStarts[0]?.id).toBe("effect:preserved-pending-start");
      }).pipe(Effect.provide(layer));
    }),
);

effectIt.effect(
  "reattachKept interrupts an orphaned running run on an idle kept session without cancelling live background work and starts the next queued run",
  () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe("2026-12-06T22:00:00.000Z");
      const projectId = ProjectId.make("project-reattach-orphaned-running");
      const threadId = ThreadId.make("thread-reattach-orphaned-running");
      const providerSessionId = ProviderSessionId.make("session-reattach-orphaned-running");
      const providerTurnId = ProviderTurnId.make("pturn-reattach-orphaned-running");
      const bgItemId = TurnItemId.make("item-bg-cmd-kept");
      const subagentNodeId = NodeId.make("node-subagent-kept");
      const subagentItemId = TurnItemId.make("item-subagent-kept");
      const instanceId = ProviderInstanceId.make("codex");
      const driver = ProviderDriverKind.make("codex");

      const adapter = {
        instanceId,
        driver,
        getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
        planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
        openSession: (openInput) =>
          Effect.succeed({
            instanceId,
            driver,
            providerSessionId: openInput.providerSessionId,
            providerSession: {
              id: openInput.providerSessionId,
              driver,
              providerInstanceId: instanceId,
              status: "ready",
              cwd: openInput.runtimePolicy.cwd ?? process.cwd(),
              model: openInput.modelSelection.model,
              capabilities: CodexProviderCapabilities,
              createdAt: now,
              updatedAt: now,
              lastError: null,
            },
            events: Stream.never,
            resumeThread: ({
              providerThread,
            }: {
              readonly providerThread: OrchestrationV2ProviderThread;
            }) => Effect.succeed(providerThread),
            close: Effect.void,
          } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime),
      } as ProviderAdapter.ProviderAdapter["Service"];

      const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
      const layer = ProviderReplayHarness.layerWithRegistry(
        { name: "reattach-orphaned-running" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        { databaseLayer: layerDatabase, runEffectWorker: false },
      );

      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const eventSink = yield* EventSink.EventSinkV2;
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;

        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("cmd:orphaned-running:create"),
          threadId,
          projectId,
          title: "Kept running recovery",
          modelSelection: { instanceId, model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });

        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("cmd:orphaned-running:msg-1"),
          threadId,
          messageId: MessageId.make("msg-orphaned-1"),
          text: "First turn",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });

        const afterFirst = yield* projections.getThreadRecords(threadId, [
          "runs",
          "attempts",
          "nodes",
          "providerThreads",
        ]);
        const orphanedRun = afterFirst.runs[0]!;
        const orphanedAttempt = afterFirst.attempts.find(
          (candidate) => candidate.id === orphanedRun.activeAttemptId,
        )!;
        const orphanedRootNode = afterFirst.nodes.find(
          (candidate) => candidate.id === orphanedRun.rootNodeId,
        )!;
        const providerThread = afterFirst.providerThreads.find(
          (candidate) => candidate.id === orphanedRun.providerThreadId,
        )!;

        // Cancel the initial provider-turn.start and project the run as running with live kept background work.
        yield* outbox.cancelUnsettled({
          threadId,
          effectTypes: ["provider-turn.start"],
          reason: "Simulated process loss after turn started",
        });
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("ev:orphaned-running:session"),
              type: "provider-session.attached",
              threadId,
              driver,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: {
                id: providerSessionId,
                driver,
                providerInstanceId: instanceId,
                status: "running",
                cwd: process.cwd(),
                model: "gpt-5.4",
                capabilities: CodexProviderCapabilities,
                createdAt: now,
                updatedAt: now,
                lastError: null,
              },
            },
            {
              id: EventId.make("ev:orphaned-running:pthread"),
              type: "provider-thread.updated",
              threadId,
              driver,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: {
                ...providerThread,
                providerSessionId,
                status: "active",
                nativeThreadRef: {
                  driver,
                  nativeId: "native-orphaned-running",
                  strength: "strong",
                },
                pendingBackgroundTasks: [
                  {
                    taskId: "bg-shell-1",
                    kind: "command",
                    description: "long build",
                  },
                ],
                updatedAt: now,
              },
            },
            {
              id: EventId.make("ev:orphaned-running:run"),
              type: "run.updated",
              threadId,
              runId: orphanedRun.id,
              nodeId: orphanedRootNode.id,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: { ...orphanedRun, status: "running", startedAt: now },
            },
            {
              id: EventId.make("ev:orphaned-running:attempt"),
              type: "run-attempt.updated",
              threadId,
              runId: orphanedRun.id,
              nodeId: orphanedRootNode.id,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: { ...orphanedAttempt, status: "running", startedAt: now },
            },
            {
              id: EventId.make("ev:orphaned-running:node"),
              type: "node.updated",
              threadId,
              runId: orphanedRun.id,
              nodeId: orphanedRootNode.id,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: { ...orphanedRootNode, status: "running", startedAt: now },
            },
            {
              id: EventId.make("ev:orphaned-running:pturn"),
              type: "provider-turn.updated",
              threadId,
              runId: orphanedRun.id,
              nodeId: orphanedRootNode.id,
              driver,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: {
                id: providerTurnId,
                providerThreadId: providerThread.id,
                nodeId: orphanedRootNode.id,
                runAttemptId: orphanedAttempt.id,
                nativeTurnRef: null,
                ordinal: 1,
                status: "running",
                startedAt: now,
                completedAt: null,
              },
            },
            {
              id: EventId.make("ev:orphaned-running:bg-item"),
              type: "turn-item.updated",
              threadId,
              runId: orphanedRun.id,
              nodeId: orphanedRootNode.id,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: {
                id: bgItemId,
                threadId,
                runId: orphanedRun.id,
                nodeId: orphanedRootNode.id,
                providerThreadId: providerThread.id,
                providerTurnId,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 2,
                type: "command_execution",
                title: "long build",
                input: "cargo build",
                output: "",
                completionWake: "always",
                status: "running",
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            },
            {
              id: EventId.make("ev:orphaned-running:subagent"),
              type: "subagent.updated",
              threadId,
              runId: orphanedRun.id,
              nodeId: subagentNodeId,
              driver,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: {
                id: subagentNodeId,
                threadId,
                runId: orphanedRun.id,
                parentNodeId: orphanedRootNode.id,
                origin: "provider_native",
                createdBy: "agent",
                driver,
                providerInstanceId: instanceId,
                providerThreadId: providerThread.id,
                childThreadId: null,
                nativeTaskRef: { driver, nativeId: "native-subagent-1", strength: "strong" },
                prompt: "Check logs",
                title: "Background reviewer",
                model: null,
                status: "running",
                result: null,
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            },
            {
              id: EventId.make("ev:orphaned-running:subagent-item"),
              type: "turn-item.updated",
              threadId,
              runId: orphanedRun.id,
              nodeId: subagentNodeId,
              providerInstanceId: instanceId,
              occurredAt: now,
              payload: {
                id: subagentItemId,
                threadId,
                runId: orphanedRun.id,
                nodeId: subagentNodeId,
                providerThreadId: providerThread.id,
                providerTurnId,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 3,
                type: "subagent",
                subagentId: subagentNodeId,
                origin: "provider_native",
                driver,
                providerInstanceId: instanceId,
                childThreadId: null,
                title: "Background reviewer",
                prompt: "Check logs",
                result: null,
                status: "running",
                startedAt: now,
                completedAt: null,
                updatedAt: now,
              },
            },
          ],
        });

        // Queue a follow-up message behind the orphaned running run.
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("cmd:orphaned-running:msg-2"),
          threadId,
          messageId: MessageId.make("msg-orphaned-2"),
          text: "Follow-up turn",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
        });

        const beforeReattach = yield* projections.getThreadRecords(threadId, ["runs"]);
        const queuedRun = beforeReattach.runs.find((candidate) => candidate.status === "queued")!;
        expect(queuedRun).toBeDefined();

        const queuedRunStarted = yield* eventSink
          .stream({ threadId, eventType: "run.updated" })
          .pipe(
            Stream.filter(
              (stored) =>
                stored.event.type === "run.updated" &&
                stored.event.payload.id === queuedRun.id &&
                stored.event.payload.status === "starting",
            ),
            Stream.runHead,
            Effect.forkChild,
          );

        const result = yield* service.reattachKept!({
          providerSessionId,
          driver,
          threadId,
          providerThreadId: providerThread.id,
          socket: "/tmp/orphaned-running.sock",
          unit: null,
          pending: [],
          nativeTurnIds: [],
          continueRun: false,
        });
        expect(result.reattachedIdleThreadIds).toEqual([threadId]);
        expect(result.failedThreadIds).toEqual([]);

        // Wait for Orchestrator's run.updated reaction to promote the queued run to starting.
        const promoted = yield* Fiber.join(queuedRunStarted);
        expect(Option.isSome(promoted)).toBe(true);

        const afterReattach = yield* projections.getThreadRecords(threadId, [
          "runs",
          "attempts",
          "nodes",
          "providerTurns",
          "providerThreads",
          "turnItems",
          "subagents",
        ]);
        const recoveredRun = afterReattach.runs.find(
          (candidate) => candidate.id === orphanedRun.id,
        );
        expect(recoveredRun?.status).toBe("interrupted");
        expect(recoveredRun?.completedAt).not.toBeNull();
        expect(
          afterReattach.attempts.find((candidate) => candidate.id === orphanedAttempt.id)?.status,
        ).toBe("interrupted");
        expect(
          afterReattach.nodes.find((candidate) => candidate.id === orphanedRootNode.id)?.status,
        ).toBe("interrupted");
        expect(
          afterReattach.providerTurns.find((candidate) => candidate.id === providerTurnId)?.status,
        ).toBe("interrupted");
        // Live kept background items, native subagents, and background roster stay untouched.
        expect(afterReattach.turnItems.find((candidate) => candidate.id === bgItemId)?.status).toBe(
          "running",
        );
        expect(
          afterReattach.subagents.find((candidate) => candidate.id === subagentNodeId)?.status,
        ).toBe("running");
        expect(
          afterReattach.turnItems.find((candidate) => candidate.id === subagentItemId)?.status,
        ).toBe("running");
        expect(
          afterReattach.providerThreads.find((candidate) => candidate.id === providerThread.id)
            ?.pendingBackgroundTasks,
        ).toHaveLength(1);
        expect(afterReattach.runs.find((candidate) => candidate.id === queuedRun.id)?.status).toBe(
          "starting",
        );

        const nextEffect = yield* outbox.claimNext({ workerId: "verify-worker", lane: "turns" });
        expect(Option.isSome(nextEffect)).toBe(true);
        if (Option.isSome(nextEffect)) {
          expect(nextEffect.value.request).toEqual({
            type: "provider-turn.start",
            runId: queuedRun.id,
          });
        }
      }).pipe(Effect.provide(layer));
    }),
);

effectIt.effect(
  "reattachKept prioritizes active consumers on a shared session and skips eager resumeThread for truly idle completed consumers",
  () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe("2026-12-26T22:03:00.000Z");
      const projectId = ProjectId.make("project-codex-shared");
      const sharedSessionId = ProviderSessionId.make(
        "provider-session:provider-instance:codex:shared",
      );
      const instanceId = ProviderInstanceId.make("codex");
      const driver = ProviderDriverKind.make("codex");

      const makeActiveFixture = (suffix: string) => {
        const threadId = ThreadId.make(`thread-active-${suffix}`);
        const providerThreadId = ProviderThreadId.make(`pthread-active-${suffix}`);
        const runId = RunId.make(`run-active-${suffix}`);
        const attemptId = RunAttemptId.make(`attempt-active-${suffix}`);
        const rootNodeId = NodeId.make(`node-active-${suffix}`);
        const messageId = MessageId.make(`msg-active-${suffix}`);
        const scopeId = CheckpointScopeId.make(`scope-active-${suffix}`);
        const providerTurnId = ProviderTurnId.make(`pturn-active-${suffix}`);
        const projection = {
          thread: {
            id: threadId,
            projectId,
            title: `Active ${suffix}`,
            branch: null,
            worktreePath: null,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "gpt-5.4" },
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            creationSource: "mcp" as const,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
            createdAt: now,
            updatedAt: now,
          },
          runs: [
            {
              id: runId,
              threadId,
              ordinal: 1,
              status: "running" as const,
              providerInstanceId: instanceId,
              modelSelection: { instanceId, model: "gpt-5.4" },
              providerThreadId,
              userMessageId: messageId,
              rootNodeId,
              activeAttemptId: attemptId,
              requestedAt: now,
              startedAt: now,
              completedAt: null,
              checkpointId: null,
              contextHandoffId: null,
            },
          ],
          attempts: [
            {
              id: attemptId,
              runId,
              rootNodeId,
              ordinal: 1,
              status: "running" as const,
              providerThreadId,
              providerTurnId,
              startedAt: now,
              completedAt: null,
            },
          ],
          nodes: [
            {
              id: rootNodeId,
              threadId,
              runId,
              parentNodeId: null,
              rootNodeId,
              kind: "root" as const,
              status: "running" as const,
              checkpointScopeId: scopeId,
              startedAt: now,
              completedAt: null,
            },
          ],
          checkpointScopes: [
            {
              id: scopeId,
              threadId,
              name: "root",
              kind: "workspace" as const,
              cwd: "/tmp/reattach-project",
              createdAt: now,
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
              firstRunOrdinal: 1,
              lastRunOrdinal: 1,
              handoffIds: [],
              forkedFrom: null,
              pendingBackgroundTasks: [],
              status: "active" as const,
              nativeThreadRef: {
                driver,
                nativeId: `native-active-${suffix}`,
                strength: "strong" as const,
              },
              createdAt: now,
              updatedAt: now,
            },
          ],
          providerSessions: [{ id: sharedSessionId, status: "ready" as const }],
          providerTurns: [
            {
              id: providerTurnId,
              threadId,
              providerThreadId,
              runAttemptId: attemptId,
              nodeId: rootNodeId,
              ordinal: 1,
              status: "running" as const,
              startedAt: now,
              completedAt: null,
            },
          ],
          messages: [
            {
              id: messageId,
              threadId,
              runId,
              nodeId: rootNodeId,
              role: "user" as const,
              text: `Work ${suffix}`,
              attachments: [],
              createdBy: "agent" as const,
              creationSource: "mcp" as const,
              streaming: false,
              createdAt: now,
              updatedAt: now,
            },
          ],
          turnItems: [],
          subagents: [],
          runtimeRequests: [],
          checkpoints: [],
          contextHandoffs: [],
        } as unknown as OrchestrationV2ThreadProjection;
        return {
          consumer: {
            threadId,
            providerThreadId,
            nativeTurnIds: [`native-turn-${suffix}`],
            runId,
            attemptId,
            providerTurnId,
            providerTurnOrdinal: 1,
          } satisfies SessionKeeper.KeptConsumer,
          projection,
        };
      };

      const makeIdleFixture = (suffix: string, withBackgroundWork = false) => {
        const threadId = ThreadId.make(`thread-idle-${suffix}`);
        const providerThreadId = ProviderThreadId.make(`pthread-idle-${suffix}`);
        const projection = {
          thread: {
            id: threadId,
            projectId,
            title: `Idle ${suffix}`,
            branch: null,
            worktreePath: null,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "gpt-5.4" },
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            creationSource: "mcp" as const,
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
            createdAt: now,
            updatedAt: now,
          },
          runs: [
            {
              id: RunId.make(`run-idle-${suffix}`),
              threadId,
              ordinal: 1,
              status: "completed" as const,
              providerInstanceId: instanceId,
              modelSelection: { instanceId, model: "gpt-5.4" },
              providerThreadId,
              requestedAt: now,
              startedAt: now,
              completedAt: now,
            },
          ],
          attempts: [],
          nodes: [],
          providerThreads: [
            {
              id: providerThreadId,
              driver,
              providerInstanceId: instanceId,
              providerSessionId: sharedSessionId,
              appThreadId: threadId,
              ownerNodeId: null,
              pendingBackgroundTasks: withBackgroundWork
                ? [{ taskId: `bg-${suffix}`, kind: "command" as const }]
                : [],
              status: "idle" as const,
              nativeThreadRef: {
                driver,
                nativeId: `native-idle-${suffix}`,
                strength: "strong" as const,
              },
              createdAt: now,
              updatedAt: now,
            },
          ],
          providerSessions: [{ id: sharedSessionId, status: "ready" as const }],
          providerTurns: [],
          messages: [],
          turnItems: [],
          subagents: [],
          runtimeRequests: [],
          checkpoints: [],
          contextHandoffs: [],
        } as unknown as OrchestrationV2ThreadProjection;
        return {
          consumer: {
            threadId,
            providerThreadId,
            nativeTurnIds: [],
            continueRun: false,
          } satisfies SessionKeeper.KeptConsumer,
          projection,
        };
      };

      const idleFixtures = Array.from({ length: 29 }, (_, idx) => makeIdleFixture(`${idx + 1}`));
      const bgIdleFixture = makeIdleFixture("bg", true);
      const activeA = makeActiveFixture("a");
      const activeB = makeActiveFixture("b");

      const projections = new Map<ThreadId, OrchestrationV2ThreadProjection>([
        ...idleFixtures.map((fixture) => [fixture.consumer.threadId, fixture.projection] as const),
        [bgIdleFixture.consumer.threadId, bgIdleFixture.projection],
        [activeA.consumer.threadId, activeA.projection],
        [activeB.consumer.threadId, activeB.projection],
      ]);

      const openedThreads: Array<ThreadId> = [];
      const resumedThreads: Array<ThreadId> = [];
      const adoptedOrder: Array<ThreadId> = [];

      const layer = makeTurnStartTestLayer({
        name: "shared-codex-prioritize-active",
        getThreadRecords: (tid) => Effect.succeed(projections.get(tid)! as never),
        getInheritedBackgroundTurnItems: () => Effect.succeed([]),
        write: () => Effect.succeed([]),
        open: (openInput) =>
          Effect.sync(() => {
            openedThreads.push(openInput.threadId);
            return {
              driver,
              providerSessionId: openInput.providerSessionId,
              resumeThread: (resumeInput: {
                readonly providerThread: OrchestrationV2ProviderThread;
                readonly threadId?: ThreadId;
              }) =>
                Effect.sync(() => {
                  const targetThreadId =
                    resumeInput.threadId ?? resumeInput.providerThread.appThreadId;
                  if (targetThreadId !== null) resumedThreads.push(targetThreadId);
                  return resumeInput.providerThread;
                }),
            } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime;
          }),
        startRootRun: (input) =>
          Effect.sync(() => {
            adoptedOrder.push(input.appThread.id);
          }),
        sessionKeeper: {
          releaseIdleReattach: () => undefined,
        },
      });

      yield* Effect.gen(function* () {
        const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;
        // Put the 29 idle consumers and the background-bearing idle consumer BEFORE activeA/activeB.
        const result = yield* service.reattachKept!({
          providerSessionId: sharedSessionId,
          driver,
          threadId: idleFixtures[0]!.consumer.threadId,
          providerThreadId: idleFixtures[0]!.consumer.providerThreadId,
          socket: "/tmp/codex-shared.sock",
          unit: null,
          pending: [],
          nativeTurnIds: ["native-turn-a", "native-turn-b"],
          consumers: [
            ...idleFixtures.map((fixture) => fixture.consumer),
            bgIdleFixture.consumer,
            activeA.consumer,
            activeB.consumer,
          ],
          continueRun: true,
        });

        expect(result.adoptedThreadIds).toEqual([
          activeA.consumer.threadId,
          activeB.consumer.threadId,
        ]);
        expect(result.reattachedIdleThreadIds).toHaveLength(30);
        expect(result.failedThreadIds).toEqual([]);
        expect(adoptedOrder).toEqual([activeA.consumer.threadId, activeB.consumer.threadId]);
        // Only the 2 active consumers + 1 background-bearing idle consumer open and resume eagerly.
        expect(resumedThreads).toEqual([
          activeA.consumer.threadId,
          activeB.consumer.threadId,
          bgIdleFixture.consumer.threadId,
        ]);
        expect(openedThreads).toEqual([
          activeA.consumer.threadId,
          activeB.consumer.threadId,
          bgIdleFixture.consumer.threadId,
        ]);
      }).pipe(Effect.provide(layer));
    }),
);

effectIt.effect(
  "reattachKept bounds per-consumer timeout and preserves already-adopted consumers on partial failure",
  () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe("2026-12-26T22:03:00.000Z");
      const projectId = ProjectId.make("project-codex-partial-timeout");
      const sharedSessionId = ProviderSessionId.make(
        "provider-session:provider-instance:codex:shared",
      );
      const instanceId = ProviderInstanceId.make("codex");
      const driver = ProviderDriverKind.make("codex");

      const makeActive = (suffix: string) => {
        const threadId = ThreadId.make(`thread-partial-${suffix}`);
        const providerThreadId = ProviderThreadId.make(`pthread-partial-${suffix}`);
        const runId = RunId.make(`run-partial-${suffix}`);
        const attemptId = RunAttemptId.make(`attempt-partial-${suffix}`);
        const rootNodeId = NodeId.make(`node-partial-${suffix}`);
        const messageId = MessageId.make(`msg-partial-${suffix}`);
        const scopeId = CheckpointScopeId.make(`scope-partial-${suffix}`);
        const providerTurnId = ProviderTurnId.make(`pturn-partial-${suffix}`);
        return {
          consumer: {
            threadId,
            providerThreadId,
            nativeTurnIds: [`native-turn-${suffix}`],
            runId,
            attemptId,
            providerTurnId,
            providerTurnOrdinal: 1,
          } satisfies SessionKeeper.KeptConsumer,
          projection: {
            thread: {
              id: threadId,
              projectId,
              title: `Partial ${suffix}`,
              branch: null,
              worktreePath: null,
              providerInstanceId: instanceId,
              modelSelection: { instanceId, model: "gpt-5.4" },
              runtimeMode: "full-access" as const,
              interactionMode: "default" as const,
              creationSource: "mcp" as const,
              lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
              createdAt: now,
              updatedAt: now,
            },
            runs: [
              {
                id: runId,
                threadId,
                ordinal: 1,
                status: "running" as const,
                providerInstanceId: instanceId,
                modelSelection: { instanceId, model: "gpt-5.4" },
                providerThreadId,
                userMessageId: messageId,
                rootNodeId,
                activeAttemptId: attemptId,
                requestedAt: now,
                startedAt: now,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            ],
            attempts: [
              {
                id: attemptId,
                runId,
                rootNodeId,
                ordinal: 1,
                status: "running" as const,
                providerThreadId,
                providerTurnId,
                startedAt: now,
                completedAt: null,
              },
            ],
            nodes: [
              {
                id: rootNodeId,
                threadId,
                runId,
                parentNodeId: null,
                rootNodeId,
                kind: "root" as const,
                status: "running" as const,
                checkpointScopeId: scopeId,
                startedAt: now,
                completedAt: null,
              },
            ],
            checkpointScopes: [
              {
                id: scopeId,
                threadId,
                name: "root",
                kind: "workspace" as const,
                cwd: "/tmp/reattach-project",
                createdAt: now,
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
                firstRunOrdinal: 1,
                lastRunOrdinal: 1,
                handoffIds: [],
                forkedFrom: null,
                pendingBackgroundTasks: [],
                status: "active" as const,
                nativeThreadRef: {
                  driver,
                  nativeId: `native-partial-${suffix}`,
                  strength: "strong" as const,
                },
                createdAt: now,
                updatedAt: now,
              },
            ],
            providerSessions: [{ id: sharedSessionId, status: "ready" as const }],
            providerTurns: [
              {
                id: providerTurnId,
                threadId,
                providerThreadId,
                runAttemptId: attemptId,
                nodeId: rootNodeId,
                ordinal: 1,
                status: "running" as const,
                startedAt: now,
                completedAt: null,
              },
            ],
            messages: [
              {
                id: messageId,
                threadId,
                runId,
                nodeId: rootNodeId,
                role: "user" as const,
                text: `Task ${suffix}`,
                attachments: [],
                createdBy: "agent" as const,
                creationSource: "mcp" as const,
                streaming: false,
                createdAt: now,
                updatedAt: now,
              },
            ],
            turnItems: [],
            subagents: [],
            runtimeRequests: [],
            checkpoints: [],
            contextHandoffs: [],
          } as unknown as OrchestrationV2ThreadProjection,
        };
      };

      const activeA = makeActive("a");
      const activeB = makeActive("b");
      const idleThreadId = ThreadId.make("thread-partial-idle");
      const idleProviderThreadId = ProviderThreadId.make("pthread-partial-idle");
      const idleProjection = {
        thread: {
          id: idleThreadId,
          projectId,
          title: "Idle",
          branch: null,
          worktreePath: null,
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "gpt-5.4" },
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          creationSource: "mcp" as const,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: idleThreadId },
          createdAt: now,
          updatedAt: now,
        },
        runs: [],
        attempts: [],
        nodes: [],
        providerThreads: [
          {
            id: idleProviderThreadId,
            driver,
            providerInstanceId: instanceId,
            providerSessionId: sharedSessionId,
            appThreadId: idleThreadId,
            ownerNodeId: null,
            pendingBackgroundTasks: [],
            status: "idle" as const,
            nativeThreadRef: {
              driver,
              nativeId: "native-partial-idle",
              strength: "strong" as const,
            },
            createdAt: now,
            updatedAt: now,
          },
        ],
        providerSessions: [{ id: sharedSessionId, status: "ready" as const }],
        providerTurns: [],
        messages: [],
        turnItems: [],
        subagents: [],
        runtimeRequests: [],
        checkpoints: [],
        contextHandoffs: [],
      } as unknown as OrchestrationV2ThreadProjection;

      const projections = new Map<ThreadId, OrchestrationV2ThreadProjection>([
        [activeA.consumer.threadId, activeA.projection],
        [activeB.consumer.threadId, activeB.projection],
        [idleThreadId, idleProjection],
      ]);

      const hangingStarted = yield* Deferred.make<void>();
      const releasedOrphans: Array<ProviderThreadId> = [];
      const settledEvents: Array<{ readonly threadId: ThreadId; readonly outcome: string }> = [];

      const layer = makeTurnStartTestLayer({
        name: "shared-codex-partial-timeout",
        getThreadRecords: (tid) => Effect.succeed(projections.get(tid)! as never),
        getInheritedBackgroundTurnItems: () => Effect.succeed([]),
        write: () => Effect.succeed([]),
        open: (openInput) =>
          Effect.succeed({
            driver,
            providerSessionId: openInput.providerSessionId,
            resumeThread: (resumeInput: {
              readonly providerThread: OrchestrationV2ProviderThread;
              readonly threadId?: ThreadId;
            }) =>
              resumeInput.providerThread.id === activeB.consumer.providerThreadId
                ? Deferred.succeed(hangingStarted, undefined).pipe(Effect.andThen(Effect.never))
                : Effect.succeed(resumeInput.providerThread),
          } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime),
        startRootRun: () => Effect.void,
        sessionKeeper: {
          reattachedTurns: (_sid, ptid) =>
            ptid === activeB.consumer.providerThreadId
              ? {
                  nativeTurnIds: ["native-turn-b"],
                  release: Effect.sync(() => {
                    releasedOrphans.push(ptid);
                  }),
                }
              : undefined,
        },
      });

      yield* Effect.gen(function* () {
        const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;
        const fiber = yield* service.reattachKept!(
          {
            providerSessionId: sharedSessionId,
            driver,
            threadId: activeA.consumer.threadId,
            providerThreadId: activeA.consumer.providerThreadId,
            socket: "/tmp/codex-shared.sock",
            unit: null,
            pending: [],
            nativeTurnIds: ["native-turn-a", "native-turn-b"],
            consumers: [
              activeA.consumer,
              activeB.consumer,
              {
                threadId: idleThreadId,
                providerThreadId: idleProviderThreadId,
                nativeTurnIds: [],
                continueRun: false,
              },
            ],
            continueRun: true,
          },
          {
            onConsumerSettled: (event) => {
              settledEvents.push(event);
            },
          },
        ).pipe(Effect.forkChild);

        yield* Deferred.await(hangingStarted);
        // activeA is already adopted while activeB is hung.
        expect(settledEvents).toEqual([
          { threadId: activeA.consumer.threadId, outcome: "adopted" },
        ]);

        yield* TestClock.adjust("31 seconds");
        const result = yield* Fiber.join(fiber);

        expect(result.adoptedThreadIds).toEqual([activeA.consumer.threadId]);
        expect(result.failedThreadIds).toEqual([activeB.consumer.threadId]);
        expect(result.reattachedIdleThreadIds).toEqual([idleThreadId]);
        expect(releasedOrphans).toEqual([activeB.consumer.providerThreadId]);
      }).pipe(Effect.provide(layer));
    }),
);

effectIt.effect(
  "start resolves parent CLIProxy soft affinity before opening sessions for pending native forks and forwards initialNativeMetadata on resume",
  () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe("2026-12-06T22:00:00.000Z");
      const projectId = ProjectId.make("project-fork-affinity");
      const pinStore = makeCliproxyAccountPinStore();
      const affinityCalls: Array<{
        readonly sessionId: string;
        readonly provider: string;
      }> = [];

      const cases = [
        {
          label: "antigravity-persisted",
          driver: ProviderDriverKind.make("antigravity"),
          instanceId: ProviderInstanceId.make("antigravity"),
          model: "gemini-4-neon",
          sourceNativeId: "cascade-parent-1",
          sourceNativeMetadata: {
            cliproxyRelayInstanceId: "11111111-1111-4111-8111-111111111111",
            cliproxyServingAccountId: "agy-parent@example.com",
          } satisfies OrchestrationV2ProviderThread["nativeMetadata"],
          expectedAccount: "agy-parent@example.com",
        },
        {
          label: "claude-hub-lookup",
          driver: ProviderDriverKind.make("claudeAgent"),
          instanceId: ProviderInstanceId.make("claudeAgent"),
          model: "claude-sonnet-4-6",
          sourceNativeId: "claude-parent-sess-7",
          sourceNativeMetadata: null,
          expectedAccount: "claude-hub-acct-7@example.com",
        },
        {
          label: "codex-live-resolver",
          driver: ProviderDriverKind.make("codex"),
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-5.4",
          sourceNativeId: "codex-parent-sess-3",
          sourceNativeMetadata: null,
          expectedAccount: "codex-live-acct-3@example.com",
          registerLiveResolver: true,
        },
      ] as const;

      const projections = new Map<ThreadId, OrchestrationV2ThreadProjection>();
      const attemptStatuses = new Map<ThreadId, "starting" | "completed">();

      const makeBaseThread = (
        tid: ThreadId,
        instanceId: ProviderInstanceId,
        model: string,
        activeProviderThreadId: ProviderThreadId | null,
      ) => ({
        id: tid,
        projectId,
        title: `Thread ${tid}`,
        branch: null,
        worktreePath: null,
        providerInstanceId: instanceId,
        modelSelection: { instanceId, model },
        runtimeMode: "full-access" as const,
        interactionMode: "default" as const,
        creationSource: "mcp" as const,
        activeProviderThreadId,
        lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: tid },
        createdAt: now,
        updatedAt: now,
        deletedAt: null,
      });

      const forkTargets: Array<{
        readonly label: string;
        readonly targetThreadId: ThreadId;
        readonly runId: RunId;
        readonly expectedAccount: string;
      }> = [];

      for (const entry of cases) {
        const sourceThreadId = ThreadId.make(`thread-source-${entry.label}`);
        const targetThreadId = ThreadId.make(`thread-fork-${entry.label}`);
        const sourceRunId = RunId.make(`run-source-${entry.label}`);
        const targetRunId = RunId.make(`run-fork-${entry.label}`);
        const sourceProviderThreadId = ProviderThreadId.make(`pthread-source-${entry.label}`);
        const targetProviderThreadId = ProviderThreadId.make(`pthread-fork-${entry.label}`);
        const targetSessionId = ProviderSessionId.make(`session-fork-${entry.label}`);
        const rootNodeId = NodeId.make(`node-fork-${entry.label}`);
        const attemptId = RunAttemptId.make(`attempt-fork-${entry.label}`);
        const checkpointScopeId = CheckpointScopeId.make(`scope-fork-${entry.label}`);
        const userMessageId = MessageId.make(`msg-fork-${entry.label}`);

        if ("registerLiveResolver" in entry && entry.registerLiveResolver) {
          pinStore.registerAccountResolver(sourceThreadId, Effect.succeed(entry.expectedAccount));
        }

        projections.set(sourceThreadId, {
          thread: makeBaseThread(
            sourceThreadId,
            entry.instanceId,
            entry.model,
            sourceProviderThreadId,
          ),
          runs: [
            {
              id: sourceRunId,
              threadId: sourceThreadId,
              ordinal: 1,
              status: "completed" as const,
              providerThreadId: sourceProviderThreadId,
              providerInstanceId: entry.instanceId,
            },
          ],
          attempts: [],
          nodes: [],
          providerThreads: [
            {
              id: sourceProviderThreadId,
              driver: entry.driver,
              providerInstanceId: entry.instanceId,
              providerSessionId: ProviderSessionId.make(`session-source-${entry.label}`),
              appThreadId: sourceThreadId,
              status: "idle" as const,
              nativeThreadRef: {
                driver: entry.driver,
                nativeId: entry.sourceNativeId,
                strength: "strong" as const,
              },
              nativeMetadata: entry.sourceNativeMetadata,
              createdAt: now,
              updatedAt: now,
            },
          ],
          providerSessions: [],
          providerTurns: [],
          messages: [],
          turnItems: [],
          subagents: [],
          runtimeRequests: [],
          checkpointScopes: [],
          checkpoints: [],
          contextHandoffs: [],
          contextTransfers: [],
        } as unknown as OrchestrationV2ThreadProjection);

        projections.set(targetThreadId, {
          thread: makeBaseThread(
            targetThreadId,
            entry.instanceId,
            entry.model,
            targetProviderThreadId,
          ),
          runs: [
            {
              id: targetRunId,
              threadId: targetThreadId,
              ordinal: 1,
              status: "starting" as const,
              userMessageId,
              activeAttemptId: attemptId,
              rootNodeId,
              providerThreadId: targetProviderThreadId,
              providerInstanceId: entry.instanceId,
              modelSelection: { instanceId: entry.instanceId, model: entry.model },
              runtimeMode: "full-access" as const,
              interactionMode: "default" as const,
              createdAt: now,
              startedAt: null,
              completedAt: null,
            },
          ],
          attempts: [
            {
              id: attemptId,
              runId: targetRunId,
              threadId: targetThreadId,
              status: "starting" as const,
              providerThreadId: targetProviderThreadId,
            },
          ],
          nodes: [
            {
              id: rootNodeId,
              threadId: targetThreadId,
              runId: targetRunId,
              checkpointScopeId,
            },
          ],
          providerThreads: [
            {
              id: targetProviderThreadId,
              driver: entry.driver,
              providerInstanceId: entry.instanceId,
              providerSessionId: targetSessionId,
              appThreadId: targetThreadId,
              status: "idle" as const,
              nativeThreadRef: null,
              nativeMetadata: null,
              createdAt: now,
              updatedAt: now,
            },
          ],
          providerSessions: [],
          providerTurns: [],
          messages: [
            {
              id: userMessageId,
              threadId: targetThreadId,
              role: "user" as const,
              text: "continue from fork",
              attachments: [],
              createdAt: now,
            },
          ],
          turnItems: [],
          subagents: [],
          runtimeRequests: [],
          checkpointScopes: [{ id: checkpointScopeId, threadId: targetThreadId }],
          checkpoints: [],
          contextHandoffs: [],
          contextTransfers: [
            {
              id: ContextTransferId.make(`transfer-fork-${entry.label}`),
              type: "fork" as const,
              sourceThreadId,
              sourcePoint: { type: "run" as const, threadId: sourceThreadId, runId: sourceRunId },
              targetThreadId,
              targetRunId,
              status: "pending" as const,
              resolution: null,
              createdAt: now,
              updatedAt: now,
            },
          ],
        } as unknown as OrchestrationV2ThreadProjection);
        attemptStatuses.set(targetThreadId, "starting");
        forkTargets.push({
          label: entry.label,
          targetThreadId,
          runId: targetRunId,
          expectedAccount: entry.expectedAccount,
        });
      }

      // Also verify resumed Antigravity thread forwards persisted initialNativeMetadata (and drops it when broken).
      const resumedThreadId = ThreadId.make("thread-resume-metadata");
      const resumedRunId = RunId.make("run-resume-metadata");
      const resumedProviderThreadId = ProviderThreadId.make("pthread-resume-metadata");
      const resumedSessionId = ProviderSessionId.make("session-resume-metadata");
      const resumedMetadata = {
        cliproxyRelayInstanceId: "22222222-2222-4222-8222-222222222222",
        cliproxyServingAccountId: "resumed-agy@example.com",
      } satisfies OrchestrationV2ProviderThread["nativeMetadata"];
      const agyInstanceId = ProviderInstanceId.make("antigravity");
      const agyDriver = ProviderDriverKind.make("antigravity");
      projections.set(resumedThreadId, {
        thread: makeBaseThread(
          resumedThreadId,
          agyInstanceId,
          "gemini-4-neon",
          resumedProviderThreadId,
        ),
        runs: [
          {
            id: resumedRunId,
            threadId: resumedThreadId,
            ordinal: 2,
            status: "starting" as const,
            userMessageId: MessageId.make("msg-resume-metadata"),
            activeAttemptId: RunAttemptId.make("attempt-resume-metadata"),
            rootNodeId: NodeId.make("node-resume-metadata"),
            providerThreadId: resumedProviderThreadId,
            providerInstanceId: agyInstanceId,
            modelSelection: { instanceId: agyInstanceId, model: "gemini-4-neon" },
            runtimeMode: "full-access" as const,
            interactionMode: "default" as const,
            createdAt: now,
            startedAt: null,
            completedAt: null,
          },
        ],
        attempts: [
          {
            id: RunAttemptId.make("attempt-resume-metadata"),
            runId: resumedRunId,
            threadId: resumedThreadId,
            status: "starting" as const,
            providerThreadId: resumedProviderThreadId,
          },
        ],
        nodes: [
          {
            id: NodeId.make("node-resume-metadata"),
            threadId: resumedThreadId,
            runId: resumedRunId,
            checkpointScopeId: CheckpointScopeId.make("scope-resume-metadata"),
          },
        ],
        providerThreads: [
          {
            id: resumedProviderThreadId,
            driver: agyDriver,
            providerInstanceId: agyInstanceId,
            providerSessionId: resumedSessionId,
            appThreadId: resumedThreadId,
            status: "idle" as const,
            nativeThreadRef: {
              driver: agyDriver,
              nativeId: "cascade-resumed-2",
              strength: "strong" as const,
            },
            nativeMetadata: resumedMetadata,
            createdAt: now,
            updatedAt: now,
          },
        ],
        providerSessions: [],
        providerTurns: [],
        messages: [
          {
            id: MessageId.make("msg-resume-metadata"),
            threadId: resumedThreadId,
            role: "user" as const,
            text: "resume after restart",
            attachments: [],
            createdAt: now,
          },
        ],
        turnItems: [],
        subagents: [],
        runtimeRequests: [],
        checkpointScopes: [
          { id: CheckpointScopeId.make("scope-resume-metadata"), threadId: resumedThreadId },
        ],
        checkpoints: [],
        contextHandoffs: [],
        contextTransfers: [],
      } as unknown as OrchestrationV2ThreadProjection);
      attemptStatuses.set(resumedThreadId, "starting");

      const observedOpens: Array<{
        readonly threadId: ThreadId;
        readonly pinnedAtOpen: string | undefined;
        readonly initialNativeThreadId: string | undefined;
        readonly initialNativeMetadata: OrchestrationV2ProviderThread["nativeMetadata"] | undefined;
      }> = [];

      const readProjection = (tid: ThreadId) => {
        const base = projections.get(tid)!;
        const status = attemptStatuses.get(tid);
        if (status === undefined || status === "starting") return base;
        return {
          ...base,
          runs: base.runs.map((run) => ({ ...run, status })),
          attempts: base.attempts.map((attempt) => ({ ...attempt, status })),
        } as unknown as OrchestrationV2ThreadProjection;
      };

      const layer = makeTurnStartTestLayer({
        name: "fork-affinity",
        getThreadRecords: (tid) => Effect.succeed(readProjection(tid) as never),
        getTurnStartContext: (tid) => Effect.succeed(readProjection(tid) as never),
        getRun: (tid, rid) =>
          Effect.succeed(readProjection(tid).runs.find((candidate) => candidate.id === rid)),
        getInheritedBackgroundTurnItems: () => Effect.succeed([]),
        write: () => Effect.succeed([]),
        open: (openInput) =>
          Effect.sync(() => {
            observedOpens.push({
              threadId: openInput.threadId,
              pinnedAtOpen: pinStore.getPinnedAccount(openInput.threadId),
              initialNativeThreadId: openInput.initialNativeThreadId,
              initialNativeMetadata: openInput.initialNativeMetadata,
            });
            attemptStatuses.set(openInput.threadId, "completed");
            return {
              driver: openInput.expectedDriver ?? agyDriver,
              providerSessionId: openInput.providerSessionId,
            } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime;
          }),
        startRootRun: () => Effect.void,
        cliproxyPinStore: pinStore,
        cliproxyLookup: {
          lookupSessionAffinity: (input) => {
            affinityCalls.push({ sessionId: input.sessionId, provider: input.provider });
            return Effect.succeed(
              input.sessionId === "claude-parent-sess-7" && input.provider === "claude"
                ? "claude-hub-acct-7@example.com"
                : undefined,
            );
          },
        },
      });

      yield* Effect.gen(function* () {
        const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;
        for (const target of forkTargets) {
          yield* service.start({ threadId: target.targetThreadId, runId: target.runId });
        }
        yield* service.start({ threadId: resumedThreadId, runId: resumedRunId });

        expect(observedOpens).toHaveLength(4);
        for (const target of forkTargets) {
          const opened = observedOpens.find((entry) => entry.threadId === target.targetThreadId);
          expect(opened?.pinnedAtOpen).toBe(target.expectedAccount);
          expect(pinStore.getPinnedAccount(target.targetThreadId)).toBe(target.expectedAccount);
        }
        expect(affinityCalls).toEqual([{ sessionId: "claude-parent-sess-7", provider: "claude" }]);

        const resumedOpen = observedOpens.find((entry) => entry.threadId === resumedThreadId);
        expect(resumedOpen?.initialNativeThreadId).toBe("cascade-resumed-2");
        expect(resumedOpen?.initialNativeMetadata).toEqual(resumedMetadata);
      }).pipe(Effect.provide(layer));
    }),
);
