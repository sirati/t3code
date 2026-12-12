import * as BackgroundCompactionService from "./BackgroundCompactionService.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, vi } from "vite-plus/test";
import { it as effectIt } from "@effect/vitest";
import {
  CheckpointScopeId,
  MessageId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunAttemptId,
  RunId,
  ThreadId,
  ProjectId,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import { ThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import { layerNoTaskFolders } from "./ProviderTurnStartService.testkit.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ProviderAuthService from "../provider/ProviderAuthService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import * as EventSink from "./EventSink.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ProviderTurnStart from "./ProviderTurnStartService.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as SessionKeeper from "../provider/SessionKeeper.ts";
import * as ProviderUsageAnalytics from "../telemetry/ProviderUsageAnalytics.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";

const layerWorktreeLocation = (worktreesDir = "/tmp/provider-turn-start-worktrees") =>
  Layer.mergeAll(
    Path.layer,
    NodeCrypto.layer,
    BackgroundCompactionService.layer,
    Layer.mock(ServerConfig.ServerConfig)({
      worktreesDir,
      stateDir: "/tmp/provider-turn-start-state",
    } as ServerConfig.ServerConfig["Service"]),
    ServerSettings.layerTest(),
  );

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
          creationSource: "user" as const,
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
            creationSource: "user" as const,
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
        } as unknown as ProviderAdapter.ProviderAdapterV2SessionRuntime),
      );
      const startRootRun = vi.fn(() => Effect.void);
      const write = vi.fn(() => Effect.succeed([]));

      const layer = ProviderTurnStart.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(ContextHandoffService.ContextHandoffServiceV2)({}),
            Layer.mock(EventSink.EventSinkV2)({ write }),
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
            Layer.mock(TurnItemPositionStore.TurnItemPositionStoreV2)({}),
            Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({
              runForThread: () => Effect.succeed({ status: "no-script" }),
            }),
            Layer.mock(ThreadWorktreeRestore)({
              markSetupPending: () => Effect.void,
              setupDone: () => Effect.void,
              runSetupOnce: (_path, setup) => setup,
              pendingSetup: () => Effect.undefined,
            }),
            layerWorktreeLocation(),
            layerNoTaskFolders,
            FileSystem.layerNoop({ exists: () => Effect.succeed(true) }),
            Layer.mock(GitWorkflow.GitWorkflowService)({}),
            Layer.mock(ProjectService.ProjectService)({
              getById: () =>
                Effect.succeedSome({ workspaceRoot: "/tmp/reattach-project" } as never),
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getThreadRecords: () => Effect.succeed(projection as never),
              getInheritedBackgroundTurnItems: () => Effect.succeed([]),
            }),
            Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({ open }),
            Layer.mock(ProviderAuthService.ProviderAuthService)({}),
            Layer.mock(RunExecutionService.RunExecutionServiceV2)({ startRootRun }),
            Layer.succeed(ProviderUsageAnalytics.ProviderTurnAnalytics, {
              runStarted: () => Effect.void,
              turnCompleted: () => Effect.void,
              runSettled: () => Effect.void,
            }),
            Layer.mock(RuntimePolicy.RuntimePolicyV2)({
              resolve: () =>
                Effect.succeed(
                  ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
                    runtimeMode: "full-access",
                    interactionMode: "default",
                    cwd: "/tmp/reattach-project",
                  }),
                ),
            }),
          ),
        ),
      );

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
            creationSource: "user" as const,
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

      const layer = ProviderTurnStart.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(ContextHandoffService.ContextHandoffServiceV2)({}),
            Layer.mock(EventSink.EventSinkV2)({ write: () => Effect.succeed([]) }),
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
            Layer.mock(TurnItemPositionStore.TurnItemPositionStoreV2)({}),
            Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({
              runForThread: () => Effect.succeed({ status: "no-script" }),
            }),
            Layer.mock(ThreadWorktreeRestore)({
              markSetupPending: () => Effect.void,
              setupDone: () => Effect.void,
              runSetupOnce: (_path, setup) => setup,
              pendingSetup: () => Effect.undefined,
            }),
            layerWorktreeLocation(),
            layerNoTaskFolders,
            FileSystem.layerNoop({ exists: () => Effect.succeed(true) }),
            Layer.mock(GitWorkflow.GitWorkflowService)({}),
            Layer.mock(ProjectService.ProjectService)({
              getById: () =>
                Effect.succeedSome({ workspaceRoot: "/tmp/reattach-project" } as never),
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getThreadRecords: (tid) => Effect.succeed(projections.get(tid)! as never),
            }),
            Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({
              open: (openInput) =>
                openInput.providerSessionId === failedSessionId
                  ? Effect.fail(new Error("socket died") as never)
                  : Effect.succeed({
                      driver,
                      providerSessionId: openInput.providerSessionId,
                      resumeThread,
                    } as unknown as ProviderAdapter.ProviderAdapterV2SessionRuntime),
            }),
            Layer.mock(ProviderAuthService.ProviderAuthService)({}),
            Layer.mock(RunExecutionService.RunExecutionServiceV2)({ startRootRun }),
            Layer.succeed(ProviderUsageAnalytics.ProviderTurnAnalytics, {
              runStarted: () => Effect.void,
              turnCompleted: () => Effect.void,
              runSettled: () => Effect.void,
            }),
            Layer.mock(RuntimePolicy.RuntimePolicyV2)({
              resolve: () =>
                Effect.succeed(
                  ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
                    runtimeMode: "full-access",
                    interactionMode: "default",
                    cwd: "/tmp/reattach-project",
                  }),
                ),
            }),
            Layer.mock(SessionKeeper.SessionKeeper)({
              keeperPath: undefined,
              socketFor: () => "unused",
              register: () => () => {},
              takeReattach: () => undefined,
              keptThreadIds: () => new Set(),
              holdReattached: () => Promise.resolve(),
              whenReattached: () => undefined,
              releaseIdleReattach,
              reattachedTurns: (sid, ptid) =>
                sid === failedSessionId && ptid === failedProviderThreadId
                  ? {
                      nativeTurnIds: [],
                      release: Effect.sync(() => releasedOrphanHold()),
                    }
                  : undefined,
            }),
          ),
        ),
      );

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
