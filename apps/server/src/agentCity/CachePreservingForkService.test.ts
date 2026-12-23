import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
  ContextTransferId,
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
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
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
    requestedAt: NOW,
    startedAt: NOW,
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
            startedAt: NOW,
            completedAt: null,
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

  const deps = Layer.mergeAll(
    Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt),
    Layer.succeed(ProviderRegistry.ProviderRegistry, providerRegistry),
    Layer.succeed(CliproxyAccountPinStore, pinStore),
    monitorStubLayer,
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
    pinStore,
  };
}

describe("CachePreservingForkService", () => {
  it("decideBusyForkExecutionRoute routes Codex/Claude directly and Antigravity through temporary yield workaround", () => {
    expect(
      CachePreservingForkService.decideBusyForkExecutionRoute({
        driver: "codex",
        capabilities: CodexProviderCapabilities,
        hasNativeTurnBoundary: true,
        hasForkableSourceRun: true,
      }),
    ).toBe("direct_native");

    expect(
      CachePreservingForkService.decideBusyForkExecutionRoute({
        driver: "claudeAgent",
        capabilities: ClaudeProviderCapabilities,
        hasNativeTurnBoundary: false,
        hasForkableSourceRun: true,
      }),
    ).toBe("direct_native");

    expect(
      CachePreservingForkService.decideBusyForkExecutionRoute({
        driver: "antigravity",
        capabilities: {
          ...AntigravityProviderCapabilities,
          threads: { ...AntigravityProviderCapabilities.threads, canForkThread: true },
        },
        hasNativeTurnBoundary: true,
        hasForkableSourceRun: true,
      }),
    ).toBe("antigravity_yield_workaround");

    // Once Antigravity/ACP advertises mid-turn native fork capabilities, direct_native wins automatically.
    expect(
      CachePreservingForkService.decideBusyForkExecutionRoute({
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
    ).toBe("direct_native");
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
});
