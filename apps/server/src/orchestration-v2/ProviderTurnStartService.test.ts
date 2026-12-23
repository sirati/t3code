import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it as effectIt } from "@effect/vitest";
import {
  CheckpointScopeId,
  ContextTransferId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import { expect, vi } from "vite-plus/test";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderTurnStartFixtures from "../../testkit/ProviderTurnStartFixtures.ts";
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
  const layerBaseStores = Layer.mergeAll(
    EventStore.layer,
    CommandReceiptStore.layer,
    ProjectStore.layer,
    EffectOutbox.layer,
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

  return Layer.fresh(ProviderTurnStart.layer).pipe(
    Layer.provide(
      Layer.mergeAll(
        layerNode,
        FileSystem.layerNoop({ exists: () => Effect.succeed(true) }),
        layerConfig,
        layerSettings,
        layerIdAllocator,
        layerDelegateLaunches,
        ContextHandoffService.layer.pipe(Layer.provide(layerIdAllocator)),
        ProviderTurnStartFixtures.layer,
        layerProjectService,
        layerWorktreeRestore,
        TurnItemPositionStore.layer.pipe(Layer.provide(layerDatabase)),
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
