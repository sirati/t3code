import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
  type BusyForkPolicy,
  ContextTransferId,
  DEFAULT_SERVER_SETTINGS,
  EventId,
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
  TurnItemId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type ServerProvider,
  ThreadId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

class TestThreadStubError extends Schema.TaggedError<TestThreadStubError>()("TestThreadStubError", {
  message: Schema.String,
}) {}

class TestNoSteerableRunError extends Schema.TaggedError<TestNoSteerableRunError>()(
  "ThreadManagementNoSteerableRunError",
  { message: Schema.String },
) {}

import {
  ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
  ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
  CachePreservingForkError,
  DEFAULT_BUSY_FORK_MAX_AGE_MS,
  DEFAULT_BUSY_FORK_MAX_NEW_TOKENS,
  DEFAULT_BUSY_FORK_POLICY,
  RESUME_AFTER_FORK_PROMPT,
  YIELD_TO_FORK_PROMPT,
} from "../../../../packages/contracts/src/forkCacheMonitor.ts";
import { ClaudeProviderCapabilities } from "../orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { AntigravityProviderCapabilities } from "../provider/acp/AntigravityConfig.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import * as CachePreservingForkService from "./CachePreservingForkService.ts";
import * as ForkCacheMonitor from "./ForkCacheMonitor.ts";

const NOW = DateTime.makeUnsafe("2026-12-23T10:20:00.000Z");
const PROJECT_ID = ProjectId.make("project:cache-fork-test");

interface MutableThreadRecord {
  thread: OrchestrationV2AppThread;
  runs: Array<OrchestrationV2Run>;
  providerThreads: Array<OrchestrationV2ProviderThread>;
  providerTurns: Array<OrchestrationV2ProviderTurn>;
  providerSessions: Array<OrchestrationV2ProviderSession>;
  messages: Array<OrchestrationV2ConversationMessage>;
  turnItems: Array<OrchestrationV2TurnItem>;
}

interface RecordedEvent {
  readonly kind: "dispatch" | "send" | "wait";
  readonly detail: Record<string, unknown>;
}

function makeHarness(options: {
  readonly driver: "antigravity" | "codex" | "claudeAgent";
  readonly capabilities?: OrchestrationV2ProviderCapabilities;
  readonly busy?: boolean;
  readonly activeRunStatus?: OrchestrationV2Run["status"];
  readonly onSteer?: (
    record: MutableThreadRecord,
    input: { readonly text: string },
  ) => Effect.Effect<void, TestThreadStubError | TestNoSteerableRunError>;
  readonly onWait?: (
    record: MutableThreadRecord,
    input: { readonly runId?: RunId; readonly timeoutMs: number },
  ) => Effect.Effect<{ readonly run: OrchestrationV2Run | null; readonly timedOut: boolean }>;
  readonly failForkDispatch?: boolean;
  readonly includeMonitor?: boolean;
  readonly activeRunStartedAt?: DateTime.Utc;
  readonly completedTurnTokenUsage?: OrchestrationV2ProviderTurn["tokenUsage"];
  readonly activeTurnTokenUsage?: OrchestrationV2ProviderTurn["tokenUsage"];
  readonly activeTurnItems?: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly busyForkPolicySettings?: Partial<BusyForkPolicy>;
}) {
  const driver = ProviderDriverKind.make(options.driver);
  const instanceId = ProviderInstanceId.make(options.driver);
  const sourceThreadId = ThreadId.make(`thread:${options.driver}-main`);
  const completedRunId = RunId.make("run:1");
  const activeRunId = RunId.make("run:2");
  const providerThreadId = ProviderThreadId.make(`pt:${sourceThreadId}`);
  const providerSessionId = ProviderSessionId.make(`ps:${sourceThreadId}`);

  const defaultCapabilities: OrchestrationV2ProviderCapabilities =
    options.capabilities ??
    (options.driver === "codex"
      ? CodexProviderCapabilities
      : options.driver === "claudeAgent"
        ? ClaudeProviderCapabilities
        : {
            ...AntigravityProviderCapabilities,
            threads: { ...AntigravityProviderCapabilities.threads, canForkThread: true },
          });

  const completedRun: OrchestrationV2Run = {
    id: completedRunId,
    threadId: sourceThreadId,
    ordinal: 1,
    providerInstanceId: instanceId,
    providerThreadId,
    modelSelection: { instanceId, model: "test-model" },
    status: "completed",
    userMessageId: MessageId.make("msg:user-1"),
    rootNodeId: NodeId.make("node:1"),
    activeAttemptId: RunAttemptId.make("attempt:1"),
    queuePosition: null,
    checkpointId: null,
    contextHandoffId: null,
    requestedAt: NOW,
    startedAt: NOW,
    completedAt: NOW,
  };

  const activeRunStartedAt = options.activeRunStartedAt ?? NOW;
  const activeRun: OrchestrationV2Run = {
    id: activeRunId,
    threadId: sourceThreadId,
    ordinal: 2,
    providerInstanceId: instanceId,
    providerThreadId,
    modelSelection: { instanceId, model: "test-model" },
    status: options.activeRunStatus ?? "running",
    userMessageId: MessageId.make("msg:user-2"),
    rootNodeId: NodeId.make("node:2"),
    activeAttemptId: RunAttemptId.make("attempt:2"),
    queuePosition: null,
    checkpointId: null,
    contextHandoffId: null,
    requestedAt: activeRunStartedAt,
    startedAt: activeRunStartedAt,
    completedAt: null,
  };

  const runs = options.busy ? [completedRun, activeRun] : [completedRun];
  const providerTurns: Array<OrchestrationV2ProviderTurn> = [
    {
      id: ProviderTurnId.make("pturn:1"),
      providerThreadId,
      nodeId: NodeId.make("node:1"),
      runAttemptId: RunAttemptId.make("attempt:1"),
      nativeTurnRef: { driver, nativeId: "native-turn-1", strength: "strong" },
      ordinal: 1,
      status: "completed",
      startedAt: NOW,
      completedAt: NOW,
      ...(options.completedTurnTokenUsage === undefined
        ? {}
        : { tokenUsage: options.completedTurnTokenUsage }),
      turnTokenUsage: {
        usageScope: "main_agent",
        usageStatus: "complete",
        hasSubagents: false,
        inputTokens: 22_000,
        cachedInputTokens: 18_000,
        outputTokens: 300,
      },
    },
    ...(options.busy
      ? [
          {
            id: ProviderTurnId.make("pturn:2"),
            providerThreadId,
            nodeId: NodeId.make("node:2"),
            runAttemptId: RunAttemptId.make("attempt:2"),
            nativeTurnRef: { driver, nativeId: "native-turn-2", strength: "strong" as const },
            ordinal: 2,
            status: "running" as const,
            startedAt: activeRunStartedAt,
            completedAt: null,
            ...(options.activeTurnTokenUsage === undefined
              ? {}
              : { tokenUsage: options.activeTurnTokenUsage }),
          },
        ]
      : []),
  ];

  const messages: Array<OrchestrationV2ConversationMessage> = [
    {
      id: MessageId.make("msg:user-1"),
      threadId: sourceThreadId,
      runId: completedRunId,
      nodeId: NodeId.make("node:1"),
      role: "user",
      text: "Initial task",
      attachments: [],
      streaming: false,
      createdBy: "user",
      creationSource: "web",
      createdAt: NOW,
      updatedAt: NOW,
    },
    ...(options.busy
      ? [
          {
            id: MessageId.make("msg:user-2"),
            threadId: sourceThreadId,
            runId: activeRunId,
            nodeId: NodeId.make("node:2"),
            role: "user" as const,
            text: "Long running work",
            attachments: [],
            streaming: false,
            createdBy: "user" as const,
            creationSource: "web" as const,
            createdAt: NOW,
            updatedAt: NOW,
          },
        ]
      : []),
  ];

  const sourceRecord: MutableThreadRecord = {
    thread: {
      id: sourceThreadId,
      projectId: PROJECT_ID,
      title: "Main thread",
      providerInstanceId: instanceId,
      modelSelection: { instanceId, model: "test-model" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      activeProviderThreadId: providerThreadId,
      lineage: {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: sourceThreadId,
      },
      forkedFrom: null,
      createdAt: NOW,
      updatedAt: NOW,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      unsettledAt: null,
      snoozedUntil: null,
      snoozedAt: null,
      lastSnoozeWakeAt: null,
      limitRecovery: null,
      rollbackFailure: null,
      rollbackUnrestored: null,
      pinnedAt: null,
      pinOrderKey: null,
      activeOrderKey: null,
      activeOrderAt: null,
      autoSettleDisabledAt: null,
      guestShare: null,
      lastVisitedAt: null,
      opens: null,
      deletedAt: null,
    },
    runs,
    providerThreads: [
      {
        id: providerThreadId,
        appThreadId: sourceThreadId,
        ownerNodeId: null,
        providerInstanceId: instanceId,
        driver,
        providerSessionId,
        status: options.busy ? "active" : "idle",
        nativeThreadRef: { driver, nativeId: "native-thread-main", strength: "strong" },
        nativeConversationHeadRef: null,
        handoffIds: [],
        forkedFrom: null,
        firstRunOrdinal: 1,
        lastRunOrdinal: runs.length,
        createdAt: NOW,
        updatedAt: NOW,
      },
    ],
    providerTurns,
    providerSessions: [
      {
        id: providerSessionId,
        providerInstanceId: instanceId,
        driver,
        status: "ready",
        capabilities: defaultCapabilities,
        cwd: "/tmp/repo",
        model: "test-model",
        lastError: null,
        createdAt: NOW,
        updatedAt: NOW,
      },
    ],
    messages,
    turnItems: [...(options.activeTurnItems ?? [])],
  };

  const recordsByThread = new Map<ThreadId, MutableThreadRecord>([[sourceThreadId, sourceRecord]]);
  const timeline: Array<RecordedEvent> = [];
  const registeredForks: Array<ForkCacheMonitor.RegisterForkInput> = [];
  const pinStore = makeCliproxyAccountPinStore();
  let runCounter = 10;

  const threadMgmt = {
    getThreadRecords: (threadId: ThreadId) => {
      const record = recordsByThread.get(threadId);
      if (record === undefined) {
        return Effect.fail(new TestThreadStubError({ message: `Thread ${threadId} not found` }));
      }
      return Effect.succeed({
        ...record,
        runs: [...record.runs],
        providerThreads: [...record.providerThreads],
        providerTurns: [...record.providerTurns],
        providerSessions: [...record.providerSessions],
        messages: [...record.messages],
        turnItems: [...record.turnItems],
      });
    },
    dispatch: (command: Record<string, unknown>) =>
      Effect.gen(function* () {
        timeline.push({ kind: "dispatch", detail: command });
        if (command.type === "thread.fork") {
          if (options.failForkDispatch) {
            return yield* new TestThreadStubError({ message: "Simulated fork failure" });
          }
          const targetId = command.targetThreadId as ThreadId;
          const transferId = ContextTransferId.make(`transfer:${targetId}`);
          recordsByThread.set(targetId, {
            ...sourceRecord,
            thread: {
              ...sourceRecord.thread,
              id: targetId,
              title: String(command.title ?? "Forked"),
              lineage: {
                parentThreadId: sourceThreadId,
                relationshipToParent: "fork",
                rootThreadId: sourceThreadId,
                ...(command.sideChat ? { sideChat: true } : {}),
              },
            },
            runs: [],
            messages: [],
            turnItems: [],
          });
          return {
            sequence: timeline.length,
            storedEvents: [
              {
                sequence: timeline.length,
                event: {
                  id: EventId.make(`evt:fork:${timeline.length}`),
                  type: "context-transfer.created",
                  threadId: targetId,
                  providerInstanceId: instanceId,
                  occurredAt: NOW,
                  payload: {
                    id: transferId,
                    type: "fork",
                    sourceThreadId,
                    targetThreadId: targetId,
                    sourcePoint: {
                      threadId: sourceThreadId,
                      ...(command.sourcePoint &&
                      typeof command.sourcePoint === "object" &&
                      "runId" in command.sourcePoint
                        ? { runId: (command.sourcePoint as { runId: RunId }).runId }
                        : {}),
                    },
                  },
                },
              },
            ],
          };
        }
        return { sequence: timeline.length, storedEvents: [] };
      }),
    sendToThread: (input: {
      readonly threadId: ThreadId;
      readonly messageId: MessageId;
      readonly text: string;
      readonly mode: string;
    }) =>
      Effect.gen(function* () {
        timeline.push({ kind: "send", detail: input });
        const record = recordsByThread.get(input.threadId);
        if (input.mode === "steer" && record !== undefined && options.onSteer !== undefined) {
          yield* options.onSteer(record, { text: input.text });
        }
        runCounter += 1;
        const runId = RunId.make(`run:sent-${runCounter}`);
        if (record !== undefined) {
          if (input.mode === "steer") {
            const current = record.runs.at(-1);
            record.messages.push({
              id: input.messageId,
              threadId: input.threadId,
              runId: current?.id ?? runId,
              nodeId: NodeId.make(`node:${runCounter}`),
              role: "user",
              text: input.text,
              attachments: [],
              streaming: false,
              createdBy: "system",
              creationSource: "server",
              createdAt: NOW,
              updatedAt: NOW,
            });
            return { run: current ?? completedRun, delivery: "steered" as const };
          }
          const createdRun: OrchestrationV2Run = {
            ...completedRun,
            id: runId,
            threadId: input.threadId,
            ordinal: record.runs.length + 1,
            status: "starting",
            userMessageId: input.messageId,
          };
          record.runs.push(createdRun);
          record.messages.push({
            id: input.messageId,
            threadId: input.threadId,
            runId,
            nodeId: NodeId.make(`node:${runCounter}`),
            role: "user",
            text: input.text,
            attachments: [],
            streaming: false,
            createdBy: "system",
            creationSource: "server",
            createdAt: NOW,
            updatedAt: NOW,
          });
          return { run: createdRun, delivery: "started" as const };
        }
        return { run: { ...completedRun, id: runId }, delivery: "started" as const };
      }),
    waitForThread: (input: {
      readonly threadId: ThreadId;
      readonly runId?: RunId;
      readonly timeoutMs: number;
    }) =>
      Effect.gen(function* () {
        timeline.push({ kind: "wait", detail: input });
        const record = recordsByThread.get(input.threadId);
        if (record !== undefined && options.onWait !== undefined) {
          return yield* options.onWait(record, input);
        }
        // Default: simulate clean yield completion of the target run.
        if (record !== undefined) {
          const targetIdx = record.runs.findIndex((run) => run.id === input.runId);
          if (targetIdx >= 0) {
            const updated: OrchestrationV2Run = {
              ...record.runs[targetIdx]!,
              status: "completed",
              completedAt: NOW,
            };
            record.runs[targetIdx] = updated;
            return { threadId: input.threadId, run: updated, timedOut: false };
          }
        }
        return { threadId: input.threadId, run: completedRun, timedOut: false };
      }),
  } as unknown as ThreadManagement.ThreadManagementService["Service"];

  const providerRegistry = {
    getProviders: Effect.succeed([
      {
        instanceId,
        driver,
        status: "ready",
        enabled: true,
        models: [],
      } as unknown as ServerProvider,
    ]),
  } as unknown as ProviderRegistry.ProviderRegistry["Service"];

  const monitorStubLayer =
    options.includeMonitor === false
      ? Layer.empty
      : Layer.succeed(ForkCacheMonitor.ForkCacheMonitor, {
          start: () => Effect.void,
          handleEvent: () => Effect.void,
          registerFork: (input) =>
            Effect.sync(() => {
              registeredForks.push(input);
            }),
          evaluateForkRun: () => Effect.succeed(null),
          getDiagnostics: () => Effect.succeed([]),
          getStats: () =>
            Effect.succeed({
              totalEvaluated: 0,
              hits: 0,
              misses: 0,
              sameAccountMisses: 0,
              accountSwitchoverMisses: 0,
              portableFallbackMisses: 0,
              unexpectedMisses: 0,
              skipped: 0,
            }),
          notifications: Stream.empty,
        });

  const settingsLayer =
    options.busyForkPolicySettings === undefined
      ? Layer.empty
      : Layer.succeed(ServerSettings.ServerSettingsService, {
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            busyForkPolicy: {
              ...DEFAULT_BUSY_FORK_POLICY,
              ...options.busyForkPolicySettings,
            },
          }),
        } as unknown as ServerSettings.ServerSettingsService["Service"]);

  const inheritedWorkspaceCalls: Array<{
    readonly sourceThreadId: ThreadId | null | undefined;
    readonly targetThreadId: ThreadId;
  }> = [];

  const workspaceProfilesLayer = Layer.succeed(WorkspaceProfileService.WorkspaceProfileService, {
    inheritThreadWorkspaces: (
      input: Parameters<
        WorkspaceProfileService.WorkspaceProfileService["Service"]["inheritThreadWorkspaces"]
      >[0],
    ) =>
      Effect.sync(() => {
        inheritedWorkspaceCalls.push({
          sourceThreadId: input.sourceThreadId,
          targetThreadId: input.targetThreadId,
        });
        return [];
      }),
  } as unknown as WorkspaceProfileService.WorkspaceProfileService["Service"]);

  const deps = Layer.mergeAll(
    Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt),
    Layer.succeed(ProviderRegistry.ProviderRegistry, providerRegistry),
    Layer.succeed(CliproxyAccountPinStore, pinStore),
    monitorStubLayer,
    settingsLayer,
    workspaceProfilesLayer,
    Layer.succeed(Orchestrator.OrchestratorV2, {} as Orchestrator.OrchestratorV2["Service"]),
    NodeCrypto.layer,
  );

  const layer = CachePreservingForkService.layer.pipe(Layer.provide(deps));

  return {
    layer,
    sourceThreadId,
    completedRunId,
    activeRunId,
    sourceRecord,
    timeline,
    registeredForks,
    inheritedWorkspaceCalls,
    pinStore,
  };
}

describe("CachePreservingForkService", () => {
  it("decideBusyForkExecutionRoute enforces all strategies and freshness thresholds across Antigravity, Claude, and Codex", () => {
    const policy = {
      maxNewTokensForDirectFork: DEFAULT_BUSY_FORK_MAX_NEW_TOKENS,
      maxActiveTurnAgeMsForDirectFork: DEFAULT_BUSY_FORK_MAX_AGE_MS,
    };

    // Idle thread always takes direct_idle regardless of strategy or provider.
    for (const driver of ["antigravity", "claudeAgent", "codex"] as const) {
      for (const strategy of ["auto", "yield_current_turn", "last_completed_turn"] as const) {
        expect(
          CachePreservingForkService.decideBusyForkExecutionRoute({
            providerDriver: driver,
            canForkWhileSourceRunning: driver !== "antigravity",
            sourceBusy: false,
            strategy,
            policy,
            activeTurnAgeMs: 6 * 60 * 60 * 1000,
            estimatedNewTokens: 50_000,
          }),
        ).toBe("direct_idle");
      }
    }

    // Claude / Codex "auto" with < 4k tokens AND < 20m -> direct_busy (instant N-1)
    for (const driver of ["claudeAgent", "codex"] as const) {
      expect(
        CachePreservingForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "auto",
          policy,
          activeTurnAgeMs: 19 * 60 * 1000,
          estimatedNewTokens: 3_999,
        }),
      ).toBe("direct_busy");

      // >= 4k tokens even at 1m -> yield_then_fork
      expect(
        CachePreservingForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "auto",
          policy,
          activeTurnAgeMs: 60 * 1000,
          estimatedNewTokens: 4_000,
        }),
      ).toBe("yield_then_fork");

      // >= 20m age even with < 4k tokens -> yield_then_fork
      expect(
        CachePreservingForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "auto",
          policy,
          activeTurnAgeMs: 20 * 60 * 1000,
          estimatedNewTokens: 250,
        }),
      ).toBe("yield_then_fork");

      // Explicit yield_current_turn -> yield_then_fork even on brand-new turn
      expect(
        CachePreservingForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "yield_current_turn",
          policy,
          activeTurnAgeMs: 0,
          estimatedNewTokens: 0,
        }),
      ).toBe("yield_then_fork");

      // Explicit last_completed_turn -> direct_busy even on 6-hour heavy turn
      expect(
        CachePreservingForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "last_completed_turn",
          policy,
          activeTurnAgeMs: 6 * 60 * 60 * 1000,
          estimatedNewTokens: 80_000,
        }),
      ).toBe("direct_busy");
    }

    // Antigravity (canForkWhileSourceRunning: false)
    expect(
      CachePreservingForkService.decideBusyForkExecutionRoute({
        providerDriver: "antigravity",
        canForkWhileSourceRunning: false,
        sourceBusy: true,
        strategy: "auto",
        policy,
        activeTurnAgeMs: 5_000,
        estimatedNewTokens: 100,
      }),
    ).toBe("yield_then_fork");

    // Antigravity explicit last_completed_turn preserves cache by default unless portable fallback is opted in
    expect(
      CachePreservingForkService.decideBusyForkExecutionRoute({
        providerDriver: "antigravity",
        canForkWhileSourceRunning: false,
        sourceBusy: true,
        strategy: "last_completed_turn",
        policy,
        activeTurnAgeMs: 5_000,
        estimatedNewTokens: 100,
      }),
    ).toBe("yield_then_fork");

    expect(
      CachePreservingForkService.decideBusyForkExecutionRoute({
        providerDriver: "antigravity",
        canForkWhileSourceRunning: false,
        sourceBusy: true,
        strategy: "last_completed_turn",
        policy,
        activeTurnAgeMs: 5_000,
        estimatedNewTokens: 100,
        allowPortableFallback: true,
      }),
    ).toBe("direct_busy_portable_fallback");

    // Future Antigravity with mid-turn fork support resolves to direct_busy when under thresholds
    expect(
      CachePreservingForkService.resolveCanForkWhileSourceRunning({
        driver: "antigravity",
        capabilities: {
          ...AntigravityProviderCapabilities,
          threads: {
            ...AntigravityProviderCapabilities.threads,
            canForkThread: true,
            canForkFromTurn: true,
            canForkWhileSourceRunning: true,
          },
        },
        hasNativeTurnBoundary: true,
        hasForkableSourceRun: true,
      }),
    ).toBe(true);
    expect(
      CachePreservingForkService.resolveCanForkWhileSourceRunning({
        driver: "codex",
        capabilities: CodexProviderCapabilities,
        hasNativeTurnBoundary: true,
        hasForkableSourceRun: true,
      }),
    ).toBe(true);
    expect(
      CachePreservingForkService.resolveCanForkWhileSourceRunning({
        driver: "claudeAgent",
        capabilities: ClaudeProviderCapabilities,
        hasNativeTurnBoundary: false,
        hasForkableSourceRun: true,
      }),
    ).toBe(true);
  });

  it("estimateActiveTurnNewTokens uses live providerTurn tokenUsage delta and falls back to turn-item text length", () => {
    const threadId = ThreadId.make("thread:est");
    const ptId = ProviderThreadId.make("pt:est");
    const run1: OrchestrationV2Run = {
      id: RunId.make("run:1"),
      threadId,
      ordinal: 1,
      providerInstanceId: ProviderInstanceId.make("claudeAgent"),
      providerThreadId: ptId,
      modelSelection: { instanceId: ProviderInstanceId.make("claudeAgent"), model: "claude-opus" },
      status: "completed",
      userMessageId: MessageId.make("msg:1"),
      rootNodeId: NodeId.make("node:1"),
      activeAttemptId: RunAttemptId.make("att:1"),
      queuePosition: null,
      checkpointId: null,
      contextHandoffId: null,
      requestedAt: NOW,
      startedAt: NOW,
      completedAt: NOW,
    };
    const run2: OrchestrationV2Run = {
      ...run1,
      id: RunId.make("run:2"),
      ordinal: 2,
      status: "running",
      userMessageId: MessageId.make("msg:2"),
      rootNodeId: NodeId.make("node:2"),
      activeAttemptId: RunAttemptId.make("att:2"),
      completedAt: null,
    };

    // Case 1: Live tokenUsage delta against prior completed run
    const liveDelta = CachePreservingForkService.estimateActiveTurnNewTokens(
      {
        runs: [run1, run2],
        providerTurns: [
          {
            runAttemptId: RunAttemptId.make("att:1"),
            ordinal: 1,
            tokenUsage: { usedTokens: 20_000, updatedAt: "2026-12-23T10:20:00.000Z" },
          },
          {
            runAttemptId: RunAttemptId.make("att:2"),
            ordinal: 2,
            tokenUsage: { usedTokens: 26_500, updatedAt: "2026-12-23T10:21:00.000Z" },
          },
        ],
      },
      run2,
    );
    expect(liveDelta).toBe(6_500);

    // Case 2: Turn-item + non-duplicate message fallback (Math.ceil(chars / 4))
    const baseItem = {
      threadId,
      runId: run2.id,
      nodeId: NodeId.make("node:2"),
      providerThreadId: ptId,
      providerTurnId: ProviderTurnId.make("pturn:2"),
      nativeItemRef: null,
      parentItemId: null,
      status: "completed" as const,
      title: null,
      startedAt: NOW,
      completedAt: NOW,
      updatedAt: NOW,
    };
    const assistantMsgId = MessageId.make("msg:assistant-2");
    const turnItems: Array<OrchestrationV2TurnItem> = [
      {
        ...baseItem,
        id: TurnItemId.make("item:1"),
        ordinal: 1,
        type: "assistant_message",
        messageId: assistantMsgId,
        text: "a".repeat(400),
        streaming: false,
      },
      {
        ...baseItem,
        id: TurnItemId.make("item:2"),
        ordinal: 2,
        type: "reasoning",
        text: "b".repeat(800),
        streaming: false,
      },
      {
        ...baseItem,
        id: TurnItemId.make("item:3"),
        ordinal: 3,
        type: "command_execution",
        input: "c".repeat(100),
        output: "d".repeat(1_500),
      },
      {
        ...baseItem,
        id: TurnItemId.make("item:4"),
        ordinal: 4,
        type: "dynamic_tool",
        toolName: null,
        input: "e".repeat(200),
        output: "f".repeat(1_000),
      },
    ];
    const fallbackEstimate = CachePreservingForkService.estimateActiveTurnNewTokens(
      {
        runs: [run1, run2],
        providerTurns: [],
        turnItems,
        messages: [
          // Duplicate of item:1 -> must NOT be double-counted
          { id: assistantMsgId, runId: run2.id, text: "a".repeat(400) },
          // Unique user prompt -> IS counted
          { id: MessageId.make("msg:2"), runId: run2.id, text: "u".repeat(40) },
          // Prior run message -> ignored
          { id: MessageId.make("msg:1"), runId: run1.id, text: "z".repeat(4_000) },
        ],
      },
      run2,
    );
    // Total chars = 400 + 800 + 100 + 1500 + 200 + 1000 + 40 = 4040 -> 1010 tokens
    expect(fallbackEstimate).toBe(Math.ceil(4_040 / 4));
  });

  it.effect(
    "idle fork path forks directly from latest stable turn, propagates soft account affinity, and registers with ForkCacheMonitor",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness({ driver: "antigravity", busy: false });
        harness.pinStore.registerAccountResolver(
          harness.sourceThreadId,
          Effect.succeed("acct-parent@example.com"),
        );

        const result = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              forkKind: "verifier",
              sideChat: true,
              initialPrompt: "Verify turn completion.",
            }),
        ).pipe(Effect.provide(harness.layer));

        expect(result.strategy).toBe("idle_direct");
        expect(result.sourceWasBusy).toBe(false);
        expect(result.resumedMainThread).toBe(false);
        expect(result.continueSkippedReason).toBe("not_yielded");
        expect(result.preferredAccount).toBe("acct-parent@example.com");
        expect(harness.pinStore.getPinnedAccount(result.targetThreadId)).toBe(
          "acct-parent@example.com",
        );
        expect(harness.registeredForks).toHaveLength(1);
        expect(harness.registeredForks[0]?.forkKind).toBe("verifier");
        expect(harness.registeredForks[0]?.preferredAccount).toBe("acct-parent@example.com");
        // Zero messages sent to main thread
        const sendsToMain = harness.timeline.filter(
          (entry) => entry.kind === "send" && entry.detail.threadId === harness.sourceThreadId,
        );
        expect(sendsToMain).toHaveLength(0);
      }),
  );

  it.effect(
    "busy Codex and Claude Code threads fork directly from completed turn without disrupting active turn",
    () =>
      Effect.gen(function* () {
        for (const driver of ["codex", "claudeAgent"] as const) {
          const harness = makeHarness({ driver, busy: true });
          const result = yield* Effect.flatMap(
            CachePreservingForkService.CachePreservingForkService,
            (svc) =>
              svc.forkPreservingCache({
                threadId: harness.sourceThreadId,
                forkKind: "escalate",
                initialPrompt: "Investigate escalation.",
              }),
          ).pipe(Effect.provide(harness.layer));

          expect(result.strategy).toBe("busy_native_direct");
          expect(result.sourceWasBusy).toBe(true);
          expect(result.resumedMainThread).toBe(false);
          expect(result.yieldedRunId).toBeNull();
          // Must fork from the completed run (run:1), never send yield or continue to main thread
          const forkDispatch = harness.timeline.find(
            (entry) => entry.kind === "dispatch" && entry.detail.type === "thread.fork",
          );
          expect(forkDispatch?.detail.sourcePoint).toEqual({
            type: "run",
            runId: harness.completedRunId,
          });
          const sendsToMain = harness.timeline.filter(
            (entry) => entry.kind === "send" && entry.detail.threadId === harness.sourceThreadId,
          );
          expect(sendsToMain).toHaveLength(0);
        }
      }),
  );

  it.effect(
    "busy Antigravity thread steers exact yield prompt, waits for settle, forks with account affinity, dispatches fork prompt, and sends 'continue'",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness({ driver: "antigravity", busy: true });
        harness.pinStore.recordBoundAccount(harness.sourceThreadId, "acct-agy-1@example.com");

        const result = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              forkKind: "scheduled_reminder",
              initialPrompt: "Check reminder status.",
            }),
        ).pipe(Effect.provide(harness.layer));

        expect(result.strategy).toBe("antigravity_yield_fork_continue");
        expect(result.sourceWasBusy).toBe(true);
        expect(result.yieldedRunId).toBe(harness.activeRunId);
        expect(result.resumedMainThread).toBe(true);
        expect(result.continueSkippedReason).toBeNull();
        expect(result.preferredAccount).toBe("acct-agy-1@example.com");
        expect(harness.pinStore.getPinnedAccount(result.targetThreadId)).toBe(
          "acct-agy-1@example.com",
        );

        // Verify strict ordering: yield steer -> wait -> thread.fork -> initialPrompt -> "continue"
        expect(harness.timeline.map((e) => e.kind)).toEqual([
          "send",
          "wait",
          "dispatch",
          "send",
          "send",
        ]);
        expect(harness.timeline[0]?.detail).toMatchObject({
          threadId: harness.sourceThreadId,
          mode: "steer",
          text: ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
        });
        expect(harness.timeline[1]?.detail).toMatchObject({
          threadId: harness.sourceThreadId,
          runId: harness.activeRunId,
        });
        expect(harness.timeline[2]?.detail).toMatchObject({
          type: "thread.fork",
          sourceThreadId: harness.sourceThreadId,
          targetThreadId: result.targetThreadId,
          sourcePoint: { type: "run", runId: harness.activeRunId },
        });
        expect(harness.timeline[3]?.detail).toMatchObject({
          threadId: result.targetThreadId,
          text: "Check reminder status.",
        });
        expect(harness.timeline[4]?.detail).toMatchObject({
          threadId: harness.sourceThreadId,
          mode: "queue",
          text: ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
        });
      }),
  );

  it.effect(
    "skips 'continue' when an overriding message was queued on the main thread during Antigravity yield",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness({
          driver: "antigravity",
          busy: true,
          onWait: (record, input) =>
            Effect.sync(() => {
              const idx = record.runs.findIndex((run) => run.id === input.runId);
              const settled: OrchestrationV2Run = {
                ...record.runs[idx]!,
                status: "completed",
                completedAt: NOW,
              };
              record.runs[idx] = settled;
              // Simulate a user queuing an overriding message while the turn was yielding
              record.runs.push({
                ...settled,
                id: RunId.make("run:user-override"),
                ordinal: settled.ordinal + 1,
                status: "queued",
                userMessageId: MessageId.make("msg:user-override"),
                completedAt: null,
              });
              return { run: settled, timedOut: false };
            }),
        });

        const result = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              forkKind: "postbox",
            }),
        ).pipe(Effect.provide(harness.layer));

        expect(result.strategy).toBe("antigravity_yield_fork_override_detected");
        expect(result.resumedMainThread).toBe(false);
        expect(result.continueSkippedReason).toBe("override_message_queued");
        const continueSends = harness.timeline.filter(
          (entry) =>
            entry.kind === "send" && entry.detail.text === ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
        );
        expect(continueSends).toHaveLength(0);
      }),
  );

  it.effect("skips 'continue' when an overriding user steer arrived on the yielding turn", () =>
    Effect.gen(function* () {
      const harness = makeHarness({
        driver: "antigravity",
        busy: true,
        onWait: (record, input) =>
          Effect.sync(() => {
            const idx = record.runs.findIndex((run) => run.id === input.runId);
            const settled: OrchestrationV2Run = {
              ...record.runs[idx]!,
              status: "completed",
              completedAt: NOW,
            };
            record.runs[idx] = settled;
            // Simulate a user steering with a new directive during the yield
            record.messages.push({
              id: MessageId.make("msg:user-steer-override"),
              threadId: record.thread.id,
              runId: settled.id,
              nodeId: NodeId.make("node:override"),
              role: "user",
              text: "Actually switch to Plan B instead.",
              attachments: [],
              streaming: false,
              createdBy: "user",
              creationSource: "web",
              createdAt: NOW,
              updatedAt: NOW,
            });
            return { run: settled, timedOut: false };
          }),
      });

      const result = yield* Effect.flatMap(
        CachePreservingForkService.CachePreservingForkService,
        (svc) =>
          svc.forkPreservingCache({
            threadId: harness.sourceThreadId,
            forkKind: "escalate",
          }),
      ).pipe(Effect.provide(harness.layer));

      expect(result.strategy).toBe("antigravity_yield_fork_override_detected");
      expect(result.resumedMainThread).toBe(false);
      expect(result.continueSkippedReason).toBe("override_steer_received");
    }),
  );

  it.effect(
    "fails safely with yield_timeout without sending 'continue' on timeout, and supports optional timeout fallback",
    () =>
      Effect.gen(function* () {
        const timeoutHarness = makeHarness({
          driver: "antigravity",
          busy: true,
          onWait: () => Effect.succeed({ run: null, timedOut: true }),
        });
        const targetId = ThreadId.make("thread:fork-timeout");
        timeoutHarness.pinStore.recordBoundAccount(
          timeoutHarness.sourceThreadId,
          "acct-agy@example.com",
        );

        const err = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: timeoutHarness.sourceThreadId,
              targetThreadId: targetId,
              yieldTimeoutMs: 5_000,
            }),
        ).pipe(Effect.provide(timeoutHarness.layer), Effect.flip);

        expect(err).toBeInstanceOf(CachePreservingForkError);
        expect(err.code).toBe("yield_timeout");
        expect(timeoutHarness.pinStore.getPinnedAccount(targetId)).toBeUndefined();
        expect(
          timeoutHarness.timeline.some(
            (e) => e.kind === "send" && e.detail.text === ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
          ),
        ).toBe(false);

        // With fallbackOnYieldTimeout: true, forks from last stable run without sending "continue"
        const fallbackHarness = makeHarness({
          driver: "antigravity",
          busy: true,
          onWait: () => Effect.succeed({ run: null, timedOut: true }),
        });
        const fallbackResult = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: fallbackHarness.sourceThreadId,
              yieldTimeoutMs: 5_000,
              fallbackOnYieldTimeout: true,
            }),
        ).pipe(Effect.provide(fallbackHarness.layer));

        expect(fallbackResult.strategy).toBe("antigravity_yield_timeout_fallback");
        expect(fallbackResult.resumedMainThread).toBe(false);
        expect(fallbackResult.continueSkippedReason).toBe("yield_not_completed");
      }),
  );

  it.effect(
    "aborts safely without sending 'continue' if the user stops the yielding Antigravity turn",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness({
          driver: "antigravity",
          busy: true,
          onWait: (record, input) =>
            Effect.sync(() => {
              const idx = record.runs.findIndex((run) => run.id === input.runId);
              const interrupted: OrchestrationV2Run = {
                ...record.runs[idx]!,
                status: "interrupted",
                completedAt: NOW,
              };
              record.runs[idx] = interrupted;
              return { run: interrupted, timedOut: false };
            }),
        });

        const err = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
            }),
        ).pipe(Effect.provide(harness.layer), Effect.flip);

        expect(err.code).toBe("yield_interrupted");
        expect(
          harness.timeline.some(
            (e) => e.kind === "send" && e.detail.text === ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
          ),
        ).toBe(false);
      }),
  );

  it.effect(
    "still sends 'continue' and rolls back target pin if thread.fork fails after Antigravity already yielded cleanly",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness({
          driver: "antigravity",
          busy: true,
          failForkDispatch: true,
        });
        const targetId = ThreadId.make("thread:fork-fail-after-yield");
        harness.pinStore.recordBoundAccount(harness.sourceThreadId, "acct-agy@example.com");

        const err = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              targetThreadId: targetId,
            }),
        ).pipe(Effect.provide(harness.layer), Effect.flip);

        expect(err.code).toBe("fork_failed");
        // Target pin must be cleaned up on failure
        expect(harness.pinStore.getPinnedAccount(targetId)).toBeUndefined();
        // Main thread MUST still receive "continue" so it is never left stranded!
        expect(
          harness.timeline.some(
            (e) =>
              e.kind === "send" &&
              e.detail.threadId === harness.sourceThreadId &&
              e.detail.text === ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
          ),
        ).toBe(true);
      }),
  );

  it.effect(
    "handles fiber cancellation cleanly during Antigravity yield wait without leaking pins or sending 'continue'",
    () =>
      Effect.gen(function* () {
        const waitingStarted = yield* Deferred.make<void>();
        const harness = makeHarness({
          driver: "antigravity",
          busy: true,
          onWait: () =>
            Deferred.succeed(waitingStarted, undefined).pipe(Effect.andThen(Effect.never)),
        });
        const targetId = ThreadId.make("thread:fork-cancelled");
        harness.pinStore.recordBoundAccount(harness.sourceThreadId, "acct-agy@example.com");

        const fiber = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              targetThreadId: targetId,
            }),
        ).pipe(Effect.provide(harness.layer), Effect.forkChild({ startImmediately: true }));

        yield* Deferred.await(waitingStarted);
        yield* Fiber.interrupt(fiber);
        const exit = yield* Fiber.await(fiber);

        expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);
        expect(harness.pinStore.getPinnedAccount(targetId)).toBeUndefined();
        expect(
          harness.timeline.some(
            (e) => e.kind === "send" && e.detail.text === ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
          ),
        ).toBe(false);
      }),
  );

  it.effect(
    "falls back to idle_direct seamlessly if busy Antigravity turn finishes right before yield steer lands",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness({
          driver: "antigravity",
          busy: true,
          onSteer: (record) =>
            Effect.gen(function* () {
              // Simulate the active run finishing on its own just before the steer ran.
              const idx = record.runs.length - 1;
              record.runs[idx] = {
                ...record.runs[idx]!,
                status: "completed",
                completedAt: NOW,
              };
              return yield* new TestNoSteerableRunError({ message: "No steerable run active" });
            }),
        });
        // Also test fallback to parent's pinned account when parent itself has no bound account yet
        harness.pinStore.pinThreadAccount(harness.sourceThreadId, "acct-inherited@example.com");

        const result = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              forkKind: "side_chat",
            }),
        ).pipe(Effect.provide(harness.layer));

        expect(result.strategy).toBe("idle_direct");
        expect(result.sourceWasBusy).toBe(false);
        expect(result.resumedMainThread).toBe(false);
        expect(result.preferredAccount).toBe("acct-inherited@example.com");
        expect(harness.pinStore.getPinnedAccount(result.targetThreadId)).toBe(
          "acct-inherited@example.com",
        );
      }),
  );

  it.effect(
    "executes yield-then-fork on busy Claude and Codex threads when auto policy token or age thresholds trigger, and respects explicit strategy overrides",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(DateTime.toEpochMillis(NOW));

        // 1. Busy Claude & Codex over >= 4k live token delta (even at 1m age) -> yield_fork_continue
        const oneMinuteAgo = DateTime.makeUnsafe("2026-12-23T10:19:00.000Z");
        for (const driver of ["claudeAgent", "codex"] as const) {
          const harness = makeHarness({
            driver,
            busy: true,
            activeRunStartedAt: oneMinuteAgo,
            completedTurnTokenUsage: { usedTokens: 20_000, updatedAt: "2026-12-23T10:18:00.000Z" },
            activeTurnTokenUsage: { usedTokens: 24_500, updatedAt: "2026-12-23T10:19:30.000Z" },
          });
          const result = yield* Effect.flatMap(
            CachePreservingForkService.CachePreservingForkService,
            (svc) =>
              svc.forkPreservingCache({
                threadId: harness.sourceThreadId,
                forkKind: "fork",
                initialPrompt: "Inspect latest mid-turn progress.",
              }),
          ).pipe(Effect.provide(harness.layer));

          expect(result.strategy).toBe("yield_fork_continue");
          expect(result.yieldedRunId).toBe(harness.activeRunId);
          expect(result.resumedMainThread).toBe(true);
          expect(harness.timeline[0]?.detail).toMatchObject({
            threadId: harness.sourceThreadId,
            mode: "steer",
            text: YIELD_TO_FORK_PROMPT,
          });
          expect(harness.timeline[2]?.detail).toMatchObject({
            type: "thread.fork",
            sourcePoint: { type: "run", runId: harness.activeRunId },
          });
          expect(harness.timeline[4]?.detail).toMatchObject({
            threadId: harness.sourceThreadId,
            mode: "queue",
            text: RESUME_AFTER_FORK_PROMPT,
          });
        }

        // 2. Busy Claude turn running for 25 minutes (< 4k tokens) -> auto triggers yield_fork_continue
        const twentyFiveMinutesAgo = DateTime.makeUnsafe("2026-12-23T09:55:00.000Z");
        const oldClaudeHarness = makeHarness({
          driver: "claudeAgent",
          busy: true,
          activeRunStartedAt: twentyFiveMinutesAgo,
        });
        const oldClaudeResult = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: oldClaudeHarness.sourceThreadId,
              forkKind: "escalate",
            }),
        ).pipe(Effect.provide(oldClaudeHarness.layer));
        expect(oldClaudeResult.strategy).toBe("yield_fork_continue");
        expect(oldClaudeResult.yieldedRunId).toBe(oldClaudeHarness.activeRunId);

        // 3. Same 6-hour Codex turn with explicit busyForkStrategy: "last_completed_turn" -> instant busy_native_direct
        const sixHoursAgo = DateTime.makeUnsafe("2026-12-23T04:20:00.000Z");
        const sixHourCodexHarness = makeHarness({
          driver: "codex",
          busy: true,
          activeRunStartedAt: sixHoursAgo,
          completedTurnTokenUsage: { usedTokens: 10_000, updatedAt: "2026-12-23T04:19:00.000Z" },
          activeTurnTokenUsage: { usedTokens: 60_000, updatedAt: "2026-12-23T10:19:00.000Z" },
        });
        const sixHourCodexResult = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: sixHourCodexHarness.sourceThreadId,
              busyForkStrategy: "last_completed_turn",
            }),
        ).pipe(Effect.provide(sixHourCodexHarness.layer));
        expect(sixHourCodexResult.strategy).toBe("busy_native_direct");
        expect(sixHourCodexResult.yieldedRunId).toBeNull();
        expect(
          sixHourCodexHarness.timeline.filter(
            (e) => e.kind === "send" && e.detail.threadId === sixHourCodexHarness.sourceThreadId,
          ),
        ).toHaveLength(0);

        // 4. ServerSettings.busyForkPolicy defaultStrategy: "yield_current_turn" triggers yield on fresh Claude turn
        const settingsYieldHarness = makeHarness({
          driver: "claudeAgent",
          busy: true,
          busyForkPolicySettings: { defaultStrategy: "yield_current_turn" },
        });
        const settingsYieldResult = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: settingsYieldHarness.sourceThreadId,
            }),
        ).pipe(Effect.provide(settingsYieldHarness.layer));
        expect(settingsYieldResult.strategy).toBe("yield_fork_continue");
        expect(settingsYieldResult.resumedMainThread).toBe(true);

        // 5. Antigravity explicit last_completed_turn + allowPortableFallback: true -> busy_portable_fallback (no yield)
        const agyPortableHarness = makeHarness({
          driver: "antigravity",
          busy: true,
        });
        const agyPortableResult = yield* Effect.flatMap(
          CachePreservingForkService.CachePreservingForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: agyPortableHarness.sourceThreadId,
              busyForkStrategy: "last_completed_turn",
              allowPortableFallback: true,
            }),
        ).pipe(Effect.provide(agyPortableHarness.layer));
        expect(agyPortableResult.strategy).toBe("busy_portable_fallback");
        expect(agyPortableResult.yieldedRunId).toBeNull();
        expect(
          agyPortableHarness.timeline.filter(
            (e) => e.kind === "send" && e.detail.threadId === agyPortableHarness.sourceThreadId,
          ),
        ).toHaveLength(0);
      }),
  );

  it.effect(
    "inherits workspace affinity only for listed cache-preserving forks and never for sideChat: true forks",
    () =>
      Effect.gen(function* () {
        const harness = makeHarness({ driver: "claudeAgent", busy: false });
        const listedTarget = ThreadId.make("thread:cache-fork-listed");
        const sideChatTarget = ThreadId.make("thread:cache-fork-sidechat");

        yield* Effect.flatMap(CachePreservingForkService.CachePreservingForkService, (svc) =>
          Effect.gen(function* () {
            yield* svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              targetThreadId: listedTarget,
              forkKind: "fork",
            });
            yield* svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              targetThreadId: sideChatTarget,
              forkKind: "side_chat",
              sideChat: true,
            });
          }),
        ).pipe(Effect.provide(harness.layer));

        expect(harness.inheritedWorkspaceCalls).toEqual([
          { sourceThreadId: harness.sourceThreadId, targetThreadId: listedTarget },
        ]);
      }),
  );
});
