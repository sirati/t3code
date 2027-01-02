import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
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
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ContextTransfer,
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2RunAttempt,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { TurnTokenUsage } from "@t3tools/contracts/providerRuntime";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

class TestOrchestratorStubError extends Schema.TaggedError<TestOrchestratorStubError>()(
  "TestOrchestratorStubError",
  { message: Schema.String },
) {}

import {
  FORK_CACHE_DIAGNOSTIC_LOG_FILENAME,
  type ForkCacheMissNotificationPayload,
  type ForkCacheMonitorConfig,
} from "../../../../packages/contracts/src/forkCacheMonitor.ts";
const TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX = "t3-verifier:";
import * as ServerConfig from "../config.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ForkCacheMonitor from "./ForkCacheMonitor.ts";

const NOW = DateTime.makeUnsafe("2026-12-23T10:15:00.000Z");
const PROJECT_ID = ProjectId.make("project:cache-monitor-test");
const AGY_INSTANCE = ProviderInstanceId.make("antigravity");
const AGY_DRIVER = ProviderDriverKind.make("antigravity");
const CLAUDE_INSTANCE = ProviderInstanceId.make("claudeAgent");
const CLAUDE_DRIVER = ProviderDriverKind.make("claudeAgent");
const CODEX_INSTANCE = ProviderInstanceId.make("codex");
const CODEX_DRIVER = ProviderDriverKind.make("codex");

function makeThread(
  id: ThreadId,
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread {
  return {
    id,
    projectId: PROJECT_ID,
    title: "Test thread",
    providerInstanceId: AGY_INSTANCE,
    modelSelection: { instanceId: AGY_INSTANCE, model: "gemini-4-neon" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
    activeProviderThreadId: ProviderThreadId.make(`pt:${id}`),
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: id,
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
    ...overrides,
  };
}

function makeForkThread(
  forkThreadId: ThreadId,
  parentThreadId: ThreadId,
  parentRunId: RunId,
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread {
  return makeThread(forkThreadId, {
    title: "Forked thread",
    lineage: {
      parentThreadId,
      relationshipToParent: "fork",
      rootThreadId: parentThreadId,
      ...overrides.lineage,
    },
    forkedFrom: { type: "run", threadId: parentThreadId, runId: parentRunId },
    ...overrides,
  });
}

function makeRun(
  threadId: ThreadId,
  runId: RunId,
  overrides: Partial<OrchestrationV2Run> = {},
): OrchestrationV2Run {
  return {
    id: runId,
    threadId,
    ordinal: 1,
    providerInstanceId: AGY_INSTANCE,
    providerThreadId: ProviderThreadId.make(`pt:${threadId}`),
    modelSelection: { instanceId: AGY_INSTANCE, model: "gemini-4-neon" },
    status: "completed",
    userMessageId: MessageId.make(`msg:${runId}`),
    rootNodeId: NodeId.make(`node:${runId}`),
    activeAttemptId: RunAttemptId.make(`attempt:${runId}`),
    queuePosition: null,
    checkpointId: null,
    contextHandoffId: null,
    requestedAt: NOW,
    startedAt: NOW,
    completedAt: NOW,
    ...overrides,
  };
}

function makeProviderThread(
  threadId: ThreadId,
  driver: ProviderDriverKind = AGY_DRIVER,
  providerInstanceId: ProviderInstanceId = AGY_INSTANCE,
): OrchestrationV2ProviderThread {
  return {
    id: ProviderThreadId.make(`pt:${threadId}`),
    appThreadId: threadId,
    ownerNodeId: null,
    providerInstanceId,
    driver,
    providerSessionId: ProviderSessionId.make(`ps:${threadId}`),
    status: "idle",
    nativeThreadRef: { driver, nativeId: `native:${threadId}`, strength: "strong" },
    nativeConversationHeadRef: null,
    handoffIds: [],
    forkedFrom: null,
    firstRunOrdinal: 1,
    lastRunOrdinal: 1,
    createdAt: NOW,
    updatedAt: NOW,
  };
}

function makeProviderTurn(
  threadId: ThreadId,
  runId: RunId,
  overrides: Partial<OrchestrationV2ProviderTurn> = {},
): OrchestrationV2ProviderTurn {
  return {
    id: ProviderTurnId.make(`pturn:${runId}`),
    providerThreadId: ProviderThreadId.make(`pt:${threadId}`),
    nodeId: NodeId.make(`node:${runId}`),
    runAttemptId: RunAttemptId.make(`attempt:${runId}`),
    nativeTurnRef: { driver: AGY_DRIVER, nativeId: `nturn:${runId}`, strength: "strong" },
    ordinal: 1,
    status: "completed",
    startedAt: NOW,
    completedAt: NOW,
    ...overrides,
  };
}

function makeAttempt(
  runId: RunId,
  threadId: ThreadId,
  providerInstanceId: ProviderInstanceId = AGY_INSTANCE,
): OrchestrationV2RunAttempt {
  return {
    id: RunAttemptId.make(`attempt:${runId}`),
    runId,
    attemptOrdinal: 1,
    rootNodeId: NodeId.make(`node:${runId}`),
    providerInstanceId,
    providerThreadId: ProviderThreadId.make(`pt:${threadId}`),
    providerTurnId: ProviderTurnId.make(`pturn:${runId}`),
    reason: "initial",
    status: "completed",
    startedAt: NOW,
    completedAt: NOW,
  };
}

function makeForkTransfer(
  parentThreadId: ThreadId,
  forkThreadId: ThreadId,
  parentRunId: RunId,
  forkRunId: RunId,
  overrides: Partial<OrchestrationV2ContextTransfer> = {},
): OrchestrationV2ContextTransfer {
  return {
    id: ContextTransferId.make(`transfer:${forkThreadId}`),
    type: "fork",
    sourceThreadId: parentThreadId,
    targetThreadId: forkThreadId,
    sourcePoint: { threadId: parentThreadId, runId: parentRunId },
    basePoint: null,
    sourceProviderInstanceId: AGY_INSTANCE,
    sourceTokenUsage: {
      usedTokens: 25_000,
      maxTokens: 1_000_000,
      inputTokens: 24_000,
      cachedInputTokens: 20_000,
      outputTokens: 1_000,
      updatedAt: "2026-12-23T10:14:00.000Z",
    },
    targetProviderInstanceId: AGY_INSTANCE,
    targetRunId: forkRunId,
    status: "consumed",
    resolution: {
      strategy: "native_fork",
      providerThreadRef: {
        driver: AGY_DRIVER,
        nativeId: `native:${forkThreadId}`,
        strength: "strong",
      },
    },
    createdBy: "system",
    error: null,
    createdAt: NOW,
    updatedAt: NOW,
    consumedAt: NOW,
    ...overrides,
  };
}

interface StoredThreadState {
  readonly thread: OrchestrationV2AppThread;
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly attempts: ReadonlyArray<OrchestrationV2RunAttempt>;
  readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
  readonly providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>;
  readonly contextTransfers: ReadonlyArray<OrchestrationV2ContextTransfer>;
  readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
}

function makeMonitorHarness(
  options: {
    readonly configOverride?: Partial<ForkCacheMonitorConfig>;
    readonly logsDir?: string;
  } = {},
) {
  const threadStates = new Map<ThreadId, StoredThreadState>();
  const notified: Array<ForkCacheMissNotificationPayload> = [];
  const logged: Array<{
    readonly level: string;
    readonly message: unknown;
    readonly extra: unknown;
  }> = [];
  const pinStore = makeCliproxyAccountPinStore();

  const orchestrator = {
    getThreadRecords: (threadId: ThreadId) => {
      const state = threadStates.get(threadId);
      if (state === undefined) {
        return Effect.fail(
          new TestOrchestratorStubError({ message: `Thread ${threadId} not found` }),
        );
      }
      return Effect.succeed(state);
    },
    streamReactorEvents: () => Stream.empty,
  } as unknown as Orchestrator.OrchestratorV2["Service"];

  const providerRegistry = {
    getProviders: Effect.succeed([
      { instanceId: AGY_INSTANCE, driver: AGY_DRIVER, status: "ready", enabled: true, models: [] },
      {
        instanceId: CLAUDE_INSTANCE,
        driver: CLAUDE_DRIVER,
        status: "ready",
        enabled: true,
        models: [],
      },
      {
        instanceId: CODEX_INSTANCE,
        driver: CODEX_DRIVER,
        status: "ready",
        enabled: true,
        models: [],
      },
    ] as unknown as ReadonlyArray<ServerProvider>),
  } as unknown as ProviderRegistry.ProviderRegistry["Service"];

  const notifierLayer = Layer.succeed(ForkCacheMonitor.ForkCacheMissNotifier, {
    notify: (payload) =>
      Effect.sync(() => {
        notified.push(payload);
      }),
  });

  const captureLogger = Logger.make(({ logLevel, message }) => {
    const arr = Array.isArray(message) ? message : [message];
    logged.push({
      level: String(logLevel),
      message: arr[0],
      extra: arr.length > 1 ? arr[1] : undefined,
    });
  });

  const serverConfigLayer =
    options.logsDir === undefined
      ? Layer.empty
      : Layer.succeed(ServerConfig.ServerConfig, {
          logsDir: options.logsDir,
        } as unknown as ServerConfig.ServerConfig["Service"]);

  const baseDeps = Layer.mergeAll(
    Layer.succeed(Orchestrator.OrchestratorV2, orchestrator),
    Layer.succeed(ProviderRegistry.ProviderRegistry, providerRegistry),
    notifierLayer,
    serverConfigLayer,
    Layer.succeed(CliproxyAccountPinStore, pinStore),
    Layer.succeed(ForkCacheMonitor.ForkCacheMonitorConfigOverride, options.configOverride),
    Logger.layer([captureLogger]),
    NodeServices.layer,
  );

  const layer = ForkCacheMonitor.layer.pipe(
    Layer.provide(baseDeps),
    Layer.provideMerge(Logger.layer([captureLogger])),
  );

  return {
    layer,
    threadStates,
    notified,
    logged,
    pinStore,
  };
}

describe("ForkCacheMonitor pure classification and usage extraction", () => {
  it("normalizes canonical and raw provider usage across Antigravity ACP, Claude, and Codex", () => {
    // Antigravity ACP (already normalized by acpPerTurnPromptUsage with geminiPromptUsage=true)
    const agyTurnUsage: TurnTokenUsage = {
      usageScope: "main_agent",
      usageStatus: "complete",
      hasSubagents: false,
      inputTokens: 24_300,
      cachedInputTokens: 21_500,
      cacheCreationTokens: 0,
      outputTokens: 150,
    };
    expect(
      ForkCacheMonitor.extractNormalizedForkTurnUsage({
        turnTokenUsage: agyTurnUsage,
        driver: AGY_DRIVER,
      }),
    ).toEqual({
      inputTokens: 24_300,
      cachedInputTokens: 21_500,
      cacheCreationTokens: 0,
      localCommand: false,
      usageAvailable: true,
      usageSource: "turnTokenUsage",
    });

    // Raw Anthropic/Claude usage: input_tokens excludes cache_read and cache_creation
    expect(
      ForkCacheMonitor.extractRawProviderUsage({
        input_tokens: 400,
        cache_read_input_tokens: 18_000,
        cache_creation_input_tokens: 600,
      }),
    ).toEqual({
      inputTokens: 19_000,
      cachedInputTokens: 18_000,
      cacheCreationTokens: 600,
      localCommand: false,
      usageAvailable: true,
      usageSource: "raw",
    });

    // Raw Antigravity 1.5+ ACP usage: inputTokens excludes cachedReadTokens
    expect(
      ForkCacheMonitor.extractRawProviderUsage(
        {
          inputTokens: 2_181,
          cachedReadTokens: 12_119,
          cachedWriteTokens: 0,
        },
        { driver: AGY_DRIVER },
      ),
    ).toEqual({
      inputTokens: 14_300,
      cachedInputTokens: 12_119,
      cacheCreationTokens: 0,
      localCommand: false,
      usageAvailable: true,
      usageSource: "raw",
    });

    // Raw Codex usage: inputTokens includes cachedInputTokens
    expect(
      ForkCacheMonitor.extractRawProviderUsage(
        {
          inputTokens: 30_000,
          cachedInputTokens: 27_000,
          cacheWriteInputTokens: 0,
        },
        { driver: CODEX_DRIVER },
      ),
    ).toEqual({
      inputTokens: 30_000,
      cachedInputTokens: 27_000,
      cacheCreationTokens: 0,
      localCommand: false,
      usageAvailable: true,
      usageSource: "raw",
    });

    // ACP contextUsage without cachedInputTokens must NOT be treated as 0 cached tokens
    expect(
      ForkCacheMonitor.extractNormalizedForkTurnUsage({
        contextUsage: { usedTokens: 25_000, maxTokens: 1_000_000 },
        driver: AGY_DRIVER,
      }),
    ).toMatchObject({
      usageAvailable: false,
      usageSource: "none",
    });
  });

  it("classifies cache hit, cache miss, small-prompt skip, and soft account switchover vs same-account miss", () => {
    // 1. Clean cache hit
    const hit = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 25_000,
        cachedInputTokens: 23_500,
        cacheCreationTokens: 0,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
      parentContextTokens: 24_000,
      preferredAccount: "acct-a@example.com",
      servedAccount: "acct-a@example.com",
      resolutionStrategy: "native_fork",
    });
    expect(hit.outcome).toBe("cache_hit");
    expect(hit.missCause).toBeNull();
    expect(hit.cacheHitRatio).toBeCloseTo(0.94, 4);

    // 2. Small prompt below minimum cacheable threshold -> skipped
    const smallSkip = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 900,
        cachedInputTokens: 0,
        cacheCreationTokens: 0,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
      resolutionStrategy: "native_fork",
    });
    expect(smallSkip.outcome).toBe("skipped");
    expect(smallSkip.skipReason).toBe("below_min_cacheable_tokens");

    // 3. Small parent context with huge new fork prompt -> skipped (prefix too small to cache)
    const smallParentSkip = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 10_000,
        cachedInputTokens: 0,
        cacheCreationTokens: 0,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
      parentContextTokens: 500,
      resolutionStrategy: "native_fork",
    });
    expect(smallParentSkip.outcome).toBe("skipped");
    expect(smallParentSkip.skipReason).toBe("below_min_cacheable_tokens");

    // 4. Large parent context with large new prompt where parent prefix WAS cached -> hit
    const largeNewPromptHit = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 40_000,
        cachedInputTokens: 9_500,
        cacheCreationTokens: 0,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
      parentContextTokens: 10_000,
      resolutionStrategy: "native_fork",
    });
    expect(largeNewPromptHit.outcome).toBe("cache_hit");
    expect(largeNewPromptHit.expectedPrefixCacheRatio).toBeCloseTo(0.95, 4);

    // 5. Unexpected same-account cache miss (0 cached)
    const sameAccountMiss = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 25_000,
        cachedInputTokens: 0,
        cacheCreationTokens: 25_000,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
      parentContextTokens: 24_000,
      preferredAccount: "acct-a@example.com",
      servedAccount: "acct-a@example.com",
      resolutionStrategy: "native_fork",
    });
    expect(sameAccountMiss.outcome).toBe("cache_miss");
    expect(sameAccountMiss.missCause).toBe("same_account_miss");
    expect(sameAccountMiss.accountSwitched).toBe(false);

    // 6. Expected quota-switchover cache miss (soft CLIProxy affinity routed to another account)
    const switchoverMiss = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 25_000,
        cachedInputTokens: 0,
        cacheCreationTokens: 0,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
      parentContextTokens: 24_000,
      preferredAccount: "acct-a@example.com",
      servedAccount: "acct-b@example.com",
      resolutionStrategy: "native_fork",
    });
    expect(switchoverMiss.outcome).toBe("cache_miss");
    expect(switchoverMiss.missCause).toBe("account_switchover");
    expect(switchoverMiss.accountSwitched).toBe(true);

    // 7. Portable context fallback is ALWAYS classified as portable_context_fallback even with high multi-step cache ratio
    const portableMiss = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 20_000,
        cachedInputTokens: 1_000,
        cacheCreationTokens: 0,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
      parentContextTokens: 20_000,
      resolutionStrategy: "portable_context",
    });
    expect(portableMiss.outcome).toBe("cache_miss");
    expect(portableMiss.missCause).toBe("portable_context_fallback");

    const portableMultiStepSelfHit = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 200_000,
        cachedInputTokens: 190_000,
        cacheCreationTokens: 0,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
      parentContextTokens: 100_000,
      resolutionStrategy: "portable_context",
    });
    expect(portableMultiStepSelfHit.outcome).toBe("cache_miss");
    expect(portableMultiStepSelfHit.missCause).toBe("portable_context_fallback");

    // 8. Local command skipped
    const localSkip = ForkCacheMonitor.evaluateForkCacheTelemetry({
      usage: {
        inputTokens: 15_000,
        cachedInputTokens: 0,
        cacheCreationTokens: 0,
        localCommand: true,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      },
    });
    expect(localSkip.outcome).toBe("skipped");
    expect(localSkip.skipReason).toBe("local_command");
  });
});

describe("ForkCacheMonitor service integration", () => {
  it.effect(
    "detects same-account cache miss on verifier fork, logs full diagnostics, persists NDJSON, and triggers notification",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-fcm-test-" });
          const harness = makeMonitorHarness({ logsDir: tempDir });

          const parentThreadId = ThreadId.make("thread:parent-1");
          const parentRunId = RunId.make("run:parent-1");
          const forkThreadId = ThreadId.make(
            `${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}${parentThreadId}:${parentRunId}`,
          );
          const forkRunId = RunId.make("run:verifier-1");

          harness.pinStore.recordBoundAccount(parentThreadId, "acct-primary@example.com");
          harness.pinStore.pinThreadAccount(forkThreadId, "acct-primary@example.com");
          harness.pinStore.recordBoundAccount(forkThreadId, "acct-primary@example.com");

          const forkThread = makeForkThread(forkThreadId, parentThreadId, parentRunId, {
            title: "Turn completion check",
            lineage: {
              parentThreadId,
              relationshipToParent: "fork",
              rootThreadId: parentThreadId,
              sideChat: true,
            },
          });
          const forkRun = makeRun(forkThreadId, forkRunId);
          const forkTransfer = makeForkTransfer(
            parentThreadId,
            forkThreadId,
            parentRunId,
            forkRunId,
          );
          const forkTurn = makeProviderTurn(forkThreadId, forkRunId, {
            model: "gemini-4-neon",
            turnTokenUsage: {
              usageScope: "main_agent",
              usageStatus: "complete",
              hasSubagents: false,
              inputTokens: 28_000,
              cachedInputTokens: 0,
              cacheCreationTokens: 0,
              outputTokens: 120,
            },
          });

          harness.threadStates.set(forkThreadId, {
            thread: forkThread,
            runs: [forkRun],
            attempts: [makeAttempt(forkRunId, forkThreadId)],
            providerThreads: [makeProviderThread(forkThreadId)],
            providerTurns: [forkTurn],
            contextTransfers: [forkTransfer],
            messages: [],
          });

          yield* Effect.gen(function* () {
            const monitor = yield* ForkCacheMonitor.ForkCacheMonitor;
            const streamFiber = yield* monitor.notifications.pipe(
              Stream.take(1),
              Stream.runCollect,
              Effect.forkScoped({ startImmediately: true }),
            );

            // Feed lifecycle events for fork creation + first run completion
            yield* monitor.handleEvent({
              id: EventId.make("evt:1"),
              type: "thread.created",
              threadId: forkThreadId,
              providerInstanceId: AGY_INSTANCE,
              occurredAt: NOW,
              payload: forkThread,
            } as OrchestrationV2DomainEvent);

            yield* monitor.handleEvent({
              id: EventId.make("evt:2"),
              type: "context-transfer.updated",
              threadId: forkThreadId,
              runId: forkRunId,
              providerInstanceId: AGY_INSTANCE,
              occurredAt: NOW,
              payload: forkTransfer,
            } as OrchestrationV2DomainEvent);

            yield* monitor.handleEvent({
              id: EventId.make("evt:3"),
              type: "run.updated",
              threadId: forkThreadId,
              runId: forkRunId,
              providerInstanceId: AGY_INSTANCE,
              occurredAt: NOW,
              payload: forkRun,
            } as OrchestrationV2DomainEvent);

            const streamed = yield* Fiber.join(streamFiber);
            expect(streamed).toHaveLength(1);
            const alert = streamed[0]!;
            expect(alert.severity).toBe("warning");
            expect(alert.missCause).toBe("same_account_miss");
            expect(alert.forkKind).toBe("verifier");
            expect(alert.preferredAccount).toBe("acct-primary@example.com");
            expect(alert.servedAccount).toBe("acct-primary@example.com");
            expect(alert.accountSwitched).toBe(false);
            expect(alert.inputTokens).toBe(28_000);
            expect(alert.cachedInputTokens).toBe(0);
            expect(alert.cacheHitRatio).toBe(0);
            expect(harness.notified).toHaveLength(1);

            // Check ring buffer diagnostics and stats
            const records = yield* monitor.getDiagnostics({ outcome: "cache_miss" });
            expect(records).toHaveLength(1);
            expect(records[0]?.model).toBe("gemini-4-neon");
            expect(records[0]?.sourcePoint).toEqual({
              threadId: parentThreadId,
              runId: parentRunId,
            });
            const stats = yield* monitor.getStats();
            expect(stats.misses).toBe(1);
            expect(stats.sameAccountMisses).toBe(1);

            // Second turn on the same fork thread must NOT trigger a second evaluation
            const secondRun = makeRun(forkThreadId, RunId.make("run:verifier-2"), { ordinal: 2 });
            yield* monitor.handleEvent({
              id: EventId.make("evt:4"),
              type: "run.updated",
              threadId: forkThreadId,
              runId: secondRun.id,
              providerInstanceId: AGY_INSTANCE,
              occurredAt: NOW,
              payload: secondRun,
            } as OrchestrationV2DomainEvent);
            expect(harness.notified).toHaveLength(1);

            // Structured log includes all diagnostic fields
            const missLog = harness.logged.find(
              (entry) => entry.message === "fork prompt-cache miss detected",
            );
            expect(missLog).toBeDefined();
            expect(missLog?.extra).toMatchObject({
              parentThreadId,
              forkThreadId,
              forkKind: "verifier",
              driver: AGY_DRIVER,
              model: "gemini-4-neon",
              preferredAccount: "acct-primary@example.com",
              servedAccount: "acct-primary@example.com",
              accountPin: "acct-primary@example.com",
              accountSwitched: false,
              inputTokens: 28_000,
              cachedInputTokens: 0,
              cacheHitRatio: 0,
            });
          }).pipe(Effect.provide(harness.layer));

          // Verify NDJSON persistence file
          const logPath = path.join(tempDir, FORK_CACHE_DIAGNOSTIC_LOG_FILENAME);
          const persistedText = yield* fs.readFileString(logPath);
          const parsedLines = persistedText
            .trim()
            .split("\n")
            .map((line) => JSON.parse(line) as Record<string, unknown>);
          expect(parsedLines).toHaveLength(1);
          expect(parsedLines[0]?.forkThreadId).toBe(forkThreadId);
          expect(parsedLines[0]?.preferredAccount).toBe("acct-primary@example.com");
          expect(parsedLines[0]?.servedAccount).toBe("acct-primary@example.com");
        }),
      ).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "distinguishes expected CLIProxy account switchover misses from unexpected same-account misses",
    () =>
      Effect.gen(function* () {
        const harness = makeMonitorHarness();
        const parentThreadId = ThreadId.make("thread:parent-agy");
        const parentRunId = RunId.make("run:parent-agy-1");
        const forkThreadId = ThreadId.make("thread:fork-switchover");
        const forkRunId = RunId.make("run:fork-switchover-1");

        // Parent ran on acct-1; fork requested acct-1 softly, but CLIProxy switched to acct-2 on quota
        harness.pinStore.recordBoundAccount(parentThreadId, "acct-1@example.com");
        harness.pinStore.pinThreadAccount(forkThreadId, "acct-1@example.com");
        harness.pinStore.registerAccountResolver(
          forkThreadId,
          Effect.succeed("acct-2@example.com"),
        );

        const forkThread = makeForkThread(forkThreadId, parentThreadId, parentRunId, {
          title: "[Postbox Triage] msg-1234",
        });
        const forkRun = makeRun(forkThreadId, forkRunId);
        const forkTransfer = makeForkTransfer(parentThreadId, forkThreadId, parentRunId, forkRunId);
        const forkTurn = makeProviderTurn(forkThreadId, forkRunId, {
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            hasSubagents: false,
            inputTokens: 26_000,
            cachedInputTokens: 0,
            outputTokens: 80,
          },
        });
        harness.threadStates.set(forkThreadId, {
          thread: forkThread,
          runs: [forkRun],
          attempts: [makeAttempt(forkRunId, forkThreadId)],
          providerThreads: [makeProviderThread(forkThreadId)],
          providerTurns: [forkTurn],
          contextTransfers: [forkTransfer],
          messages: [],
        });

        const record = yield* Effect.flatMap(ForkCacheMonitor.ForkCacheMonitor, (monitor) =>
          Effect.gen(function* () {
            yield* monitor.registerFork({
              forkThreadId,
              parentThreadId,
              forkKind: "postbox",
            });
            return yield* monitor.evaluateForkRun({
              forkThreadId,
              forkRunId,
              runStatus: "completed",
            });
          }),
        ).pipe(Effect.provide(harness.layer));

        expect(record).not.toBeNull();
        expect(record?.outcome).toBe("cache_miss");
        expect(record?.missCause).toBe("account_switchover");
        expect(record?.preferredAccount).toBe("acct-1@example.com");
        expect(record?.servedAccount).toBe("acct-2@example.com");
        expect(record?.accountSwitched).toBe(true);
        expect(harness.notified).toHaveLength(1);
        expect(harness.notified[0]?.severity).toBe("info");
        expect(harness.notified[0]?.message).toContain("acct-1@example.com");
        expect(harness.notified[0]?.message).toContain("acct-2@example.com");
      }),
  );

  it.effect(
    "suppresses switchover notifications when notifyOnAccountSwitchover is false and does not alert on cache hits",
    () =>
      Effect.gen(function* () {
        const harness = makeMonitorHarness({
          configOverride: {
            notifyOnAccountSwitchover: false,
            maxDiagnosticRecords: 2,
          },
        });

        const parentThreadId = ThreadId.make("thread:parent-2");
        const parentRunId = RunId.make("run:parent-2");

        // Fork 1: cache hit on Claude (using tokenUsage fallback without turnTokenUsage)
        const hitForkId = ThreadId.make("thread:fork-hit");
        const hitRunId = RunId.make("run:fork-hit-1");
        harness.threadStates.set(hitForkId, {
          thread: makeForkThread(hitForkId, parentThreadId, parentRunId, {
            providerInstanceId: CLAUDE_INSTANCE,
            modelSelection: { instanceId: CLAUDE_INSTANCE, model: "claude-opus-4-6" },
          }),
          runs: [
            makeRun(hitForkId, hitRunId, {
              providerInstanceId: CLAUDE_INSTANCE,
              modelSelection: { instanceId: CLAUDE_INSTANCE, model: "claude-opus-4-6" },
            }),
          ],
          attempts: [makeAttempt(hitRunId, hitForkId, CLAUDE_INSTANCE)],
          providerThreads: [makeProviderThread(hitForkId, CLAUDE_DRIVER, CLAUDE_INSTANCE)],
          providerTurns: [
            makeProviderTurn(hitForkId, hitRunId, {
              tokenUsage: {
                usedTokens: 20_500,
                maxTokens: 200_000,
                inputTokens: 20_000,
                cachedInputTokens: 19_200,
                outputTokens: 500,
                updatedAt: "2026-12-23T10:15:00.000Z",
              },
            }),
          ],
          contextTransfers: [makeForkTransfer(parentThreadId, hitForkId, parentRunId, hitRunId)],
          messages: [],
        });

        // Fork 2: account switchover miss (silenced by config)
        const switchForkId = ThreadId.make("thread:fork-sw");
        const switchRunId = RunId.make("run:fork-sw-1");
        harness.pinStore.pinThreadAccount(switchForkId, "acct-a@example.com");
        harness.pinStore.recordBoundAccount(switchForkId, "acct-b@example.com");
        harness.threadStates.set(switchForkId, {
          thread: makeForkThread(switchForkId, parentThreadId, parentRunId),
          runs: [makeRun(switchForkId, switchRunId)],
          attempts: [makeAttempt(switchRunId, switchForkId)],
          providerThreads: [makeProviderThread(switchForkId)],
          providerTurns: [
            makeProviderTurn(switchForkId, switchRunId, {
              turnTokenUsage: {
                usageScope: "main_agent",
                usageStatus: "complete",
                hasSubagents: false,
                inputTokens: 20_000,
                cachedInputTokens: 0,
                outputTokens: 100,
              },
            }),
          ],
          contextTransfers: [
            makeForkTransfer(parentThreadId, switchForkId, parentRunId, switchRunId),
          ],
          messages: [],
        });

        // Fork 3: unexpected miss on Codex (ring buffer maxDiagnosticRecords = 2 evicts Fork 1)
        const codexForkId = ThreadId.make("thread:fork-codex");
        const codexRunId = RunId.make("run:fork-codex-1");
        harness.threadStates.set(codexForkId, {
          thread: makeForkThread(codexForkId, parentThreadId, parentRunId, {
            providerInstanceId: CODEX_INSTANCE,
            modelSelection: { instanceId: CODEX_INSTANCE, model: "gpt-5.4" },
          }),
          runs: [
            makeRun(codexForkId, codexRunId, {
              providerInstanceId: CODEX_INSTANCE,
              modelSelection: { instanceId: CODEX_INSTANCE, model: "gpt-5.4" },
            }),
          ],
          attempts: [makeAttempt(codexRunId, codexForkId, CODEX_INSTANCE)],
          providerThreads: [makeProviderThread(codexForkId, CODEX_DRIVER, CODEX_INSTANCE)],
          providerTurns: [
            makeProviderTurn(codexForkId, codexRunId, {
              turnTokenUsage: {
                usageScope: "main_agent",
                usageStatus: "complete",
                hasSubagents: false,
                inputTokens: 15_000,
                cachedInputTokens: 0,
                outputTokens: 90,
              },
            }),
          ],
          contextTransfers: [
            makeForkTransfer(parentThreadId, codexForkId, parentRunId, codexRunId),
          ],
          messages: [],
        });

        const { diagnostics, stats } = yield* Effect.flatMap(
          ForkCacheMonitor.ForkCacheMonitor,
          (monitor) =>
            Effect.gen(function* () {
              yield* monitor.evaluateForkRun({ forkThreadId: hitForkId, forkRunId: hitRunId });
              yield* monitor.evaluateForkRun({
                forkThreadId: switchForkId,
                forkRunId: switchRunId,
              });
              yield* monitor.evaluateForkRun({ forkThreadId: codexForkId, forkRunId: codexRunId });
              return {
                diagnostics: yield* monitor.getDiagnostics(),
                stats: yield* monitor.getStats(),
              };
            }),
        ).pipe(Effect.provide(harness.layer));

        // Only Fork 3 emitted a notification; Fork 1 was a hit and Fork 2 was silenced switchover.
        expect(harness.notified).toHaveLength(1);
        expect(harness.notified[0]?.forkThreadId).toBe(codexForkId);
        expect(harness.notified[0]?.missCause).toBe("unexpected_cache_miss");

        // Ring buffer bounded to 2 records (Fork 1 evicted)
        expect(diagnostics).toHaveLength(2);
        expect(diagnostics.map((record) => record.forkThreadId)).toEqual([
          switchForkId,
          codexForkId,
        ]);
        expect(stats).toMatchObject({
          totalEvaluated: 3,
          hits: 1,
          misses: 2,
          accountSwitchoverMisses: 1,
          unexpectedMisses: 1,
        });
      }),
  );

  it.effect(
    "upgrades an early usage_unavailable skip cleanly when provider-turn.updated arrives with usage",
    () =>
      Effect.gen(function* () {
        const harness = makeMonitorHarness();
        const parentThreadId = ThreadId.make("thread:parent-late");
        const parentRunId = RunId.make("run:parent-late-1");
        const forkThreadId = ThreadId.make("thread:fork-late");
        const forkRunId = RunId.make("run:fork-late-1");

        const forkThread = makeForkThread(forkThreadId, parentThreadId, parentRunId);
        const forkRun = makeRun(forkThreadId, forkRunId);
        const turnWithoutUsage = makeProviderTurn(forkThreadId, forkRunId);
        const turnWithUsage = makeProviderTurn(forkThreadId, forkRunId, {
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            hasSubagents: false,
            inputTokens: 18_000,
            cachedInputTokens: 0,
            outputTokens: 60,
          },
        });

        harness.threadStates.set(forkThreadId, {
          thread: forkThread,
          runs: [forkRun],
          attempts: [makeAttempt(forkRunId, forkThreadId)],
          providerThreads: [makeProviderThread(forkThreadId)],
          providerTurns: [turnWithoutUsage],
          contextTransfers: [
            makeForkTransfer(parentThreadId, forkThreadId, parentRunId, forkRunId),
          ],
          messages: [],
        });

        const { diagnostics, stats } = yield* Effect.flatMap(
          ForkCacheMonitor.ForkCacheMonitor,
          (monitor) =>
            Effect.gen(function* () {
              yield* monitor.handleEvent({
                id: EventId.make("evt:late-1"),
                type: "run.updated",
                threadId: forkThreadId,
                runId: forkRunId,
                providerInstanceId: AGY_INSTANCE,
                occurredAt: NOW,
                payload: forkRun,
              } as OrchestrationV2DomainEvent);

              expect((yield* monitor.getStats()).skipped).toBe(1);
              expect(harness.notified).toHaveLength(0);

              // Now provider-turn.updated arrives with the completed usage breakdown.
              harness.threadStates.set(forkThreadId, {
                ...harness.threadStates.get(forkThreadId)!,
                providerTurns: [turnWithUsage],
              });
              yield* monitor.handleEvent({
                id: EventId.make("evt:late-2"),
                type: "provider-turn.updated",
                threadId: forkThreadId,
                runId: forkRunId,
                driver: AGY_DRIVER,
                providerInstanceId: AGY_INSTANCE,
                occurredAt: NOW,
                payload: turnWithUsage,
              } as OrchestrationV2DomainEvent);

              return {
                diagnostics: yield* monitor.getDiagnostics(),
                stats: yield* monitor.getStats(),
              };
            }),
        ).pipe(Effect.provide(harness.layer));

        expect(harness.notified).toHaveLength(1);
        expect(diagnostics).toHaveLength(1);
        expect(diagnostics[0]?.outcome).toBe("cache_miss");
        expect(stats.totalEvaluated).toBe(1);
        expect(stats.skipped).toBe(0);
        expect(stats.misses).toBe(1);
      }),
  );

  it.effect(
    "ignores non-fork delegated subagents while still evaluating asSubagent forks with fork transfers",
    () =>
      Effect.gen(function* () {
        const harness = makeMonitorHarness();
        const parentThreadId = ThreadId.make("thread:parent-delegator");
        const delegatedSubagentId = ThreadId.make("thread:delegated-task:sub-1");
        const delegatedRunId = RunId.make("run:delegated-sub-1");

        const delegatedThread = makeThread(delegatedSubagentId, {
          title: "Ordinary delegated subagent",
          lineage: {
            parentThreadId,
            relationshipToParent: "subagent",
            rootThreadId: parentThreadId,
          },
          forkedFrom: null,
        });
        const delegatedRun = makeRun(delegatedSubagentId, delegatedRunId);
        const delegatedTurn = makeProviderTurn(delegatedSubagentId, delegatedRunId, {
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            hasSubagents: false,
            inputTokens: 40_000,
            cachedInputTokens: 0,
            outputTokens: 200,
          },
        });
        harness.threadStates.set(delegatedSubagentId, {
          thread: delegatedThread,
          runs: [delegatedRun],
          attempts: [makeAttempt(delegatedRunId, delegatedSubagentId)],
          providerThreads: [makeProviderThread(delegatedSubagentId)],
          providerTurns: [delegatedTurn],
          contextTransfers: [],
          messages: [],
        });

        const { directRecord, diagnostics, stats } = yield* Effect.flatMap(
          ForkCacheMonitor.ForkCacheMonitor,
          (monitor) =>
            Effect.gen(function* () {
              // Even without a prior thread.created event (e.g. post-restart), run.updated must skip non-fork subagents.
              yield* monitor.handleEvent({
                id: EventId.make("evt:delegated-run-done"),
                type: "run.updated",
                threadId: delegatedSubagentId,
                runId: delegatedRunId,
                providerInstanceId: AGY_INSTANCE,
                occurredAt: NOW,
                payload: delegatedRun,
              } as OrchestrationV2DomainEvent);

              const directRecord = yield* monitor.evaluateForkRun({
                forkThreadId: delegatedSubagentId,
                forkRunId: delegatedRunId,
              });

              return {
                directRecord,
                diagnostics: yield* monitor.getDiagnostics(),
                stats: yield* monitor.getStats(),
              };
            }),
        ).pipe(Effect.provide(harness.layer));

        expect(directRecord).toBeNull();
        expect(diagnostics).toHaveLength(0);
        expect(harness.notified).toHaveLength(0);
        expect(stats.totalEvaluated).toBe(0);
      }),
  );

  it.effect(
    "evaluates multi-step Step-1 cold misses as cache_miss instead of masking them with Steps 2..N self-hits",
    () =>
      Effect.gen(function* () {
        const harness = makeMonitorHarness();
        const parentThreadId = ThreadId.make("thread:parent-multistep");
        const parentRunId = RunId.make("run:parent-multistep-1");

        // 1. Live multi-step stream (Claude/Codex): Step 1 = 0/450k, Step 2 = 450k/455k, Turn total = 2.1M/2.8M (75%)
        const liveForkId = ThreadId.make("thread:fork-live-multistep");
        const liveRunId = RunId.make("run:fork-live-multistep-1");
        const liveThread = makeForkThread(liveForkId, parentThreadId, parentRunId, {
          providerInstanceId: CLAUDE_INSTANCE,
          modelSelection: { instanceId: CLAUDE_INSTANCE, model: "claude-opus-4-6" },
        });
        const liveRun = makeRun(liveForkId, liveRunId, {
          providerInstanceId: CLAUDE_INSTANCE,
          modelSelection: { instanceId: CLAUDE_INSTANCE, model: "claude-opus-4-6" },
        });
        const liveStep1Turn = makeProviderTurn(liveForkId, liveRunId, {
          status: "running",
          completedAt: null,
          tokenUsage: {
            usedTokens: 451_000,
            maxTokens: 1_000_000,
            inputTokens: 450_000,
            cachedInputTokens: 0,
            outputTokens: 1_000,
            updatedAt: "2026-12-23T10:15:01.000Z",
          },
        });
        const liveStep2Turn = makeProviderTurn(liveForkId, liveRunId, {
          status: "running",
          completedAt: null,
          tokenUsage: {
            usedTokens: 456_000,
            maxTokens: 1_000_000,
            inputTokens: 455_000,
            cachedInputTokens: 450_000,
            outputTokens: 1_000,
            updatedAt: "2026-12-23T10:15:02.000Z",
          },
        });
        const liveCompletedTurn = makeProviderTurn(liveForkId, liveRunId, {
          status: "completed",
          tokenUsage: liveStep2Turn.tokenUsage,
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            hasSubagents: false,
            inputTokens: 2_800_000,
            cachedInputTokens: 2_100_000,
            outputTokens: 5_000,
          },
        });
        harness.threadStates.set(liveForkId, {
          thread: liveThread,
          runs: [liveRun],
          attempts: [makeAttempt(liveRunId, liveForkId, CLAUDE_INSTANCE)],
          providerThreads: [makeProviderThread(liveForkId, CLAUDE_DRIVER, CLAUDE_INSTANCE)],
          providerTurns: [liveCompletedTurn],
          contextTransfers: [
            makeForkTransfer(parentThreadId, liveForkId, parentRunId, liveRunId, {
              sourceProviderInstanceId: CLAUDE_INSTANCE,
              targetProviderInstanceId: CLAUDE_INSTANCE,
              sourceTokenUsage: {
                usedTokens: 450_000,
                maxTokens: 1_000_000,
                inputTokens: 448_000,
                cachedInputTokens: 440_000,
                outputTokens: 2_000,
                updatedAt: "2026-12-23T10:14:00.000Z",
              },
            }),
          ],
          messages: [],
        });

        // 2. Antigravity turnTokenUsage carrying persisted Step-1 breakdown (0/454,822) alongside 75% cumulative sum
        const agyForkId = ThreadId.make("thread:fork-agy-multistep");
        const agyRunId = RunId.make("run:fork-agy-multistep-1");
        const agyThread = makeForkThread(agyForkId, parentThreadId, parentRunId);
        const agyRun = makeRun(agyForkId, agyRunId);
        const agyCompletedTurn = makeProviderTurn(agyForkId, agyRunId, {
          turnTokenUsage: {
            usageScope: "main_agent",
            usageStatus: "complete",
            hasSubagents: false,
            inputTokens: 2_800_000,
            cachedInputTokens: 2_100_000,
            firstStepInputTokens: 454_822,
            firstStepCachedInputTokens: 0,
            outputTokens: 4_000,
          },
        });
        harness.threadStates.set(agyForkId, {
          thread: agyThread,
          runs: [agyRun],
          attempts: [makeAttempt(agyRunId, agyForkId)],
          providerThreads: [makeProviderThread(agyForkId)],
          providerTurns: [agyCompletedTurn],
          contextTransfers: [
            makeForkTransfer(parentThreadId, agyForkId, parentRunId, agyRunId, {
              sourceTokenUsage: {
                usedTokens: 455_000,
                maxTokens: 1_000_000,
                inputTokens: 454_000,
                cachedInputTokens: 450_000,
                outputTokens: 1_000,
                updatedAt: "2026-12-23T10:14:00.000Z",
              },
            }),
          ],
          messages: [],
        });

        const diagnostics = yield* Effect.flatMap(ForkCacheMonitor.ForkCacheMonitor, (monitor) =>
          Effect.gen(function* () {
            yield* monitor.handleEvent({
              id: EventId.make("evt:ms-step1"),
              type: "provider-turn.updated",
              threadId: liveForkId,
              runId: liveRunId,
              driver: CLAUDE_DRIVER,
              providerInstanceId: CLAUDE_INSTANCE,
              occurredAt: NOW,
              payload: liveStep1Turn,
            } as OrchestrationV2DomainEvent);
            yield* monitor.handleEvent({
              id: EventId.make("evt:ms-step2"),
              type: "provider-turn.updated",
              threadId: liveForkId,
              runId: liveRunId,
              driver: CLAUDE_DRIVER,
              providerInstanceId: CLAUDE_INSTANCE,
              occurredAt: NOW,
              payload: liveStep2Turn,
            } as OrchestrationV2DomainEvent);
            yield* monitor.handleEvent({
              id: EventId.make("evt:ms-done"),
              type: "provider-turn.updated",
              threadId: liveForkId,
              runId: liveRunId,
              driver: CLAUDE_DRIVER,
              providerInstanceId: CLAUDE_INSTANCE,
              occurredAt: NOW,
              payload: liveCompletedTurn,
            } as OrchestrationV2DomainEvent);

            yield* monitor.handleEvent({
              id: EventId.make("evt:agy-ms-done"),
              type: "provider-turn.updated",
              threadId: agyForkId,
              runId: agyRunId,
              driver: AGY_DRIVER,
              providerInstanceId: AGY_INSTANCE,
              occurredAt: NOW,
              payload: agyCompletedTurn,
            } as OrchestrationV2DomainEvent);

            return yield* monitor.getDiagnostics();
          }),
        ).pipe(Effect.provide(harness.layer));

        expect(diagnostics).toHaveLength(2);
        const liveDiag = diagnostics.find((record) => record.forkThreadId === liveForkId);
        expect(liveDiag?.outcome).toBe("cache_miss");
        expect(liveDiag?.inputTokens).toBe(450_000);
        expect(liveDiag?.cachedInputTokens).toBe(0);
        expect(liveDiag?.cacheHitRatio).toBe(0);

        const agyDiag = diagnostics.find((record) => record.forkThreadId === agyForkId);
        expect(agyDiag?.outcome).toBe("cache_miss");
        expect(agyDiag?.inputTokens).toBe(454_822);
        expect(agyDiag?.cachedInputTokens).toBe(0);
        expect(agyDiag?.cacheHitRatio).toBe(0);
      }),
  );
});
