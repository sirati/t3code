import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
  type BusyForkPolicy,
  CommandId,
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
  type OrchestrationV2ContextTransfer,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2StoredEvent,
  type OrchestrationV2TurnItem,
  type ServerProvider,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
  ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
  DEFAULT_BUSY_FORK_POLICY,
  RESUME_AFTER_FORK_PROMPT,
  YIELD_TO_FORK_PROMPT,
} from "../../../../packages/contracts/src/forkCacheMonitor.ts";
const TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX = "t3-verifier:";
import * as ForkCacheMonitor from "../agentCity/ForkCacheMonitor.ts";
import { AntigravityProviderCapabilities } from "../provider/acp/AntigravityConfig.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as SideChatCacheForkService from "./SideChatCacheForkService.ts";

class TestDispatchFailure extends Schema.TaggedError<TestDispatchFailure>()("TestDispatchFailure", {
  message: Schema.String,
}) {}

const NOW = DateTime.makeUnsafe("2026-12-23T10:30:00.000Z");
const PROJECT_ID = ProjectId.make("project:side-chat-cache-fork-test");

const ANTIGRAVITY_FORK_CAPABILITIES: OrchestrationV2ProviderCapabilities = {
  ...AntigravityProviderCapabilities,
  threads: {
    ...AntigravityProviderCapabilities.threads,
    canForkThread: true,
  },
  turns: {
    ...AntigravityProviderCapabilities.turns,
    supportsActiveSteering: true,
  },
};

interface MutableThreadRecord {
  thread: OrchestrationV2AppThread;
  runs: Array<OrchestrationV2Run>;
  attempts: Array<OrchestrationV2RunAttempt>;
  providerThreads: Array<OrchestrationV2ProviderThread>;
  providerTurns: Array<OrchestrationV2ProviderTurn>;
  providerSessions: Array<OrchestrationV2ProviderSession>;
  messages: Array<OrchestrationV2ConversationMessage>;
  turnItems: Array<OrchestrationV2TurnItem>;
  contextTransfers: Array<OrchestrationV2ContextTransfer>;
  runtimeRequests: Array<OrchestrationV2RuntimeRequest>;
}

interface TimelineEntry {
  readonly kind:
    | "parent_steer"
    | "parent_continue"
    | "reanchor_write"
    | "side_chat_dispatch"
    | "side_chat_native_bind";
  readonly threadId: ThreadId;
  readonly detail: Record<string, unknown>;
}

function makeMessageDispatchCommand(input: {
  readonly threadId: ThreadId;
  readonly commandId?: string;
  readonly messageId?: string;
  readonly text?: string;
  readonly modelSelection?: { readonly instanceId: ProviderInstanceId; readonly model: string };
  readonly freshContext?: boolean;
}): SideChatCacheForkService.SideChatMessageDispatchCommand {
  return {
    type: "message.dispatch",
    commandId: CommandId.make(input.commandId ?? `cmd:${input.threadId}`),
    threadId: input.threadId,
    messageId: MessageId.make(input.messageId ?? `msg:${input.threadId}`),
    text: input.text ?? "What is the current status?",
    attachments: [],
    ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
    ...(input.freshContext === undefined ? {} : { freshContext: input.freshContext }),
    dispatchMode: { type: "start_immediately" },
    createdBy: "user",
    creationSource: "web",
  };
}

function makeHarness(options: {
  readonly driver: "antigravity" | "codex" | "claudeAgent";
  readonly capabilities?: OrchestrationV2ProviderCapabilities;
  readonly busy?: boolean;
  readonly activeRunStatus?: OrchestrationV2Run["status"];
  readonly openedDuringFirstTurn?: boolean;
  readonly idleStaleSourceRun?: boolean;
  readonly sideChatAlreadyStarted?: boolean;
  readonly sideChatThreadId?: ThreadId;
  readonly sideChatIsNonSideChat?: boolean;
  readonly configOverride?: Partial<SideChatCacheForkService.SideChatCacheForkConfig>;
  readonly autoCompleteYield?: boolean;
  readonly yieldCompleteStatus?: "completed" | "waiting";
  readonly autoBindNativeFork?: boolean;
  readonly failParentSteer?: boolean;
  readonly failReanchorWrite?: boolean;
  readonly activeRunStartedAt?: DateTime.Utc;
  readonly completedTurnTokenUsage?: OrchestrationV2ProviderTurn["tokenUsage"];
  readonly activeTurnTokenUsage?: OrchestrationV2ProviderTurn["tokenUsage"];
  readonly sourceTurnItems?: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly busyForkPolicySettings?: Partial<BusyForkPolicy>;
  readonly onParentSteer?: (
    ctx: {
      readonly sourceRecord: MutableThreadRecord;
      readonly emitEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
    },
    command: SideChatCacheForkService.SideChatMessageDispatchCommand,
  ) => Effect.Effect<void, TestDispatchFailure>;
  readonly onSideChatDispatch?: (ctx: {
    readonly targetThreadId: ThreadId;
    readonly sideChatRunId: RunId;
    readonly sideChatProviderThreadId: ProviderThreadId;
    readonly targetRecord: MutableThreadRecord;
    readonly emitEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  }) => Effect.Effect<void, TestDispatchFailure>;
}) {
  const driver = ProviderDriverKind.make(options.driver);
  const instanceId = ProviderInstanceId.make(options.driver);
  const sourceThreadId = ThreadId.make(`thread:${options.driver}-parent`);
  const sideChatThreadId =
    options.sideChatThreadId ?? ThreadId.make(`thread:${options.driver}-side`);
  const providerThreadId = ProviderThreadId.make(`pt:${sourceThreadId}`);
  const providerSessionId = ProviderSessionId.make(`ps:${sourceThreadId}`);
  const completedRunId = RunId.make("run:parent-1");
  const activeRunId = RunId.make(options.openedDuringFirstTurn ? "run:parent-1" : "run:parent-2");

  const capabilities: OrchestrationV2ProviderCapabilities =
    options.capabilities ??
    (options.driver === "codex"
      ? CodexProviderCapabilities
      : options.driver === "claudeAgent"
        ? ClaudeProviderCapabilities
        : ANTIGRAVITY_FORK_CAPABILITIES);

  const completedRun: OrchestrationV2Run = {
    id: completedRunId,
    threadId: sourceThreadId,
    ordinal: 1,
    providerInstanceId: instanceId,
    providerThreadId,
    modelSelection: { instanceId, model: "test-model" },
    status: "completed",
    userMessageId: MessageId.make("msg:parent-1"),
    rootNodeId: NodeId.make("node:parent-1"),
    activeAttemptId: RunAttemptId.make("attempt:parent-1"),
    queuePosition: null,
    checkpointId: null,
    contextHandoffId: null,
    requestedAt: NOW,
    startedAt: NOW,
    completedAt: NOW,
  };

  const secondCompletedRunId = RunId.make("run:parent-2");
  const secondCompletedRun: OrchestrationV2Run = {
    id: secondCompletedRunId,
    threadId: sourceThreadId,
    ordinal: 2,
    providerInstanceId: instanceId,
    providerThreadId,
    modelSelection: { instanceId, model: "test-model" },
    status: "completed",
    userMessageId: MessageId.make("msg:parent-2"),
    rootNodeId: NodeId.make("node:parent-2"),
    activeAttemptId: RunAttemptId.make("attempt:parent-2"),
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
    ordinal: options.openedDuringFirstTurn ? 1 : 2,
    providerInstanceId: instanceId,
    providerThreadId,
    modelSelection: { instanceId, model: "test-model" },
    status: options.activeRunStatus ?? "running",
    userMessageId: MessageId.make(options.openedDuringFirstTurn ? "msg:parent-1" : "msg:parent-2"),
    rootNodeId: NodeId.make(options.openedDuringFirstTurn ? "node:parent-1" : "node:parent-2"),
    activeAttemptId: RunAttemptId.make(
      options.openedDuringFirstTurn ? "attempt:parent-1" : "attempt:parent-2",
    ),
    queuePosition: null,
    checkpointId: null,
    contextHandoffId: null,
    requestedAt: activeRunStartedAt,
    startedAt: activeRunStartedAt,
    completedAt: null,
  };

  const sourceRuns: Array<OrchestrationV2Run> = options.busy
    ? options.openedDuringFirstTurn
      ? [activeRun]
      : [completedRun, activeRun]
    : options.idleStaleSourceRun
      ? [completedRun, secondCompletedRun]
      : [completedRun];

  const sourceAttempts: Array<OrchestrationV2RunAttempt> = sourceRuns.map((run) => ({
    id: run.activeAttemptId!,
    runId: run.id,
    attemptOrdinal: 1,
    rootNodeId: run.rootNodeId!,
    providerInstanceId: instanceId,
    providerThreadId,
    providerTurnId: ProviderTurnId.make(`pturn:${run.id}`),
    reason: "initial",
    status: run.status === "completed" ? "completed" : "running",
    startedAt: run.startedAt ?? NOW,
    completedAt: run.status === "completed" ? NOW : null,
  }));

  const sourceProviderTurns: Array<OrchestrationV2ProviderTurn> = sourceRuns.map((run) => {
    const tokenUsage =
      run.id === activeRunId
        ? options.activeTurnTokenUsage
        : run.id === completedRunId
          ? options.completedTurnTokenUsage
          : undefined;
    return {
      id: ProviderTurnId.make(`pturn:${run.id}`),
      providerThreadId,
      nodeId: run.rootNodeId!,
      runAttemptId: run.activeAttemptId!,
      nativeTurnRef: { driver, nativeId: `native-turn-${run.ordinal}`, strength: "strong" },
      ordinal: run.ordinal,
      status: run.status === "completed" ? "completed" : "running",
      startedAt: run.startedAt ?? NOW,
      completedAt: run.status === "completed" ? NOW : null,
      ...(tokenUsage === undefined ? {} : { tokenUsage }),
      turnTokenUsage: {
        usageScope: "main_agent",
        usageStatus: "complete",
        hasSubagents: false,
        inputTokens: 20_000 + run.ordinal * 4_000,
        cachedInputTokens: 16_000,
        outputTokens: 350,
      },
    };
  });

  const sourceMessages: Array<OrchestrationV2ConversationMessage> = sourceRuns.map((run) => ({
    id: run.userMessageId,
    threadId: sourceThreadId,
    runId: run.id,
    nodeId: run.rootNodeId,
    role: "user",
    text: `Parent prompt ${run.ordinal}`,
    attachments: [],
    streaming: false,
    createdBy: "user",
    creationSource: "web",
    createdAt: NOW,
    updatedAt: NOW,
  }));

  const baseThreadFields: Omit<
    OrchestrationV2AppThread,
    "id" | "title" | "activeProviderThreadId" | "lineage" | "forkedFrom"
  > = {
    projectId: PROJECT_ID,
    providerInstanceId: instanceId,
    modelSelection: { instanceId, model: "test-model" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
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
  };

  const sourceRecord: MutableThreadRecord = {
    thread: {
      ...baseThreadFields,
      id: sourceThreadId,
      title: "Parent thread",
      activeProviderThreadId: providerThreadId,
      lineage: {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: sourceThreadId,
      },
      forkedFrom: null,
    },
    runs: sourceRuns,
    attempts: sourceAttempts,
    providerThreads: [
      {
        id: providerThreadId,
        appThreadId: sourceThreadId,
        ownerNodeId: null,
        providerInstanceId: instanceId,
        driver,
        providerSessionId,
        status: options.busy ? "active" : "idle",
        nativeThreadRef: { driver, nativeId: "native-parent-session", strength: "strong" },
        nativeConversationHeadRef: null,
        handoffIds: [],
        forkedFrom: null,
        firstRunOrdinal: 1,
        lastRunOrdinal: sourceRuns.length,
        createdAt: NOW,
        updatedAt: NOW,
      },
    ],
    providerTurns: sourceProviderTurns,
    providerSessions: [
      {
        id: providerSessionId,
        providerInstanceId: instanceId,
        driver,
        status: "ready",
        capabilities,
        cwd: "/tmp/repo",
        model: "test-model",
        lastError: null,
        createdAt: NOW,
        updatedAt: NOW,
      },
    ],
    messages: sourceMessages,
    turnItems: [...(options.sourceTurnItems ?? [])],
    contextTransfers: [],
    runtimeRequests: [],
  };

  const makeSideChatRecord = (
    targetId: ThreadId,
    opts: {
      readonly openedDuringFirstTurn?: boolean;
      readonly alreadyStarted?: boolean;
      readonly nonSideChat?: boolean;
    } = {},
  ): MutableThreadRecord => {
    const hasInitialSourceRun = !(opts.openedDuringFirstTurn ?? false);
    const pendingTransfer: OrchestrationV2ContextTransfer = {
      id: ContextTransferId.make(`transfer:${targetId}`),
      type: "fork",
      sourceThreadId,
      targetThreadId: targetId,
      sourcePoint: hasInitialSourceRun
        ? {
            threadId: sourceThreadId,
            runId: completedRunId,
            providerThreadRef: { driver, nativeId: "native-parent-session", strength: "strong" },
          }
        : { threadId: sourceThreadId },
      basePoint: null,
      sourceProviderInstanceId: instanceId,
      targetProviderInstanceId: null,
      targetRunId: null,
      status: opts.alreadyStarted ? "consumed" : "pending",
      resolution: opts.alreadyStarted
        ? {
            strategy: "native_fork",
            providerThreadRef: { driver, nativeId: `native-fork:${targetId}`, strength: "strong" },
          }
        : null,
      createdBy: "user",
      error: null,
      createdAt: NOW,
      updatedAt: NOW,
      consumedAt: opts.alreadyStarted ? NOW : null,
    };

    const existingSideRuns: Array<OrchestrationV2Run> = opts.alreadyStarted
      ? [
          {
            id: RunId.make(`run:${targetId}:1`),
            threadId: targetId,
            ordinal: 1,
            providerInstanceId: instanceId,
            providerThreadId: ProviderThreadId.make(`pt:${targetId}`),
            modelSelection: { instanceId, model: "test-model" },
            status: "completed",
            userMessageId: MessageId.make(`msg:${targetId}:1`),
            rootNodeId: NodeId.make(`node:${targetId}:1`),
            activeAttemptId: RunAttemptId.make(`attempt:${targetId}:1`),
            queuePosition: null,
            checkpointId: null,
            contextHandoffId: null,
            requestedAt: NOW,
            startedAt: NOW,
            completedAt: NOW,
          },
        ]
      : [];

    return {
      thread: {
        ...baseThreadFields,
        id: targetId,
        title: opts.nonSideChat ? "Regular thread" : "Side chat",
        activeProviderThreadId: opts.alreadyStarted
          ? ProviderThreadId.make(`pt:${targetId}`)
          : null,
        lineage: opts.nonSideChat
          ? {
              parentThreadId: null,
              relationshipToParent: null,
              rootThreadId: targetId,
            }
          : {
              parentThreadId: sourceThreadId,
              relationshipToParent: "fork",
              rootThreadId: sourceThreadId,
              sideChat: true,
            },
        forkedFrom:
          opts.nonSideChat || !hasInitialSourceRun
            ? null
            : { type: "run", threadId: sourceThreadId, runId: completedRunId },
      },
      runs: existingSideRuns,
      attempts: [],
      providerThreads: [],
      providerTurns: [],
      providerSessions: [],
      messages: [],
      turnItems: [],
      contextTransfers: opts.nonSideChat ? [] : [pendingTransfer],
      runtimeRequests: [],
    };
  };

  const sideChatRecord = makeSideChatRecord(sideChatThreadId, {
    ...(options.openedDuringFirstTurn === undefined
      ? {}
      : { openedDuringFirstTurn: options.openedDuringFirstTurn }),
    ...(options.sideChatAlreadyStarted === undefined
      ? {}
      : { alreadyStarted: options.sideChatAlreadyStarted }),
    ...(options.sideChatIsNonSideChat === undefined
      ? {}
      : { nonSideChat: options.sideChatIsNonSideChat }),
  });

  const recordsByThread = new Map<ThreadId, MutableThreadRecord>([
    [sourceThreadId, sourceRecord],
    [sideChatThreadId, sideChatRecord],
  ]);

  const timeline: Array<TimelineEntry> = [];
  const registeredForks: Array<ForkCacheMonitor.RegisterForkInput> = [];
  const storedEvents: Array<OrchestrationV2StoredEvent> = [];
  const pinStore = makeCliproxyAccountPinStore();
  let sequence = 0;
  let runCounter = 100;

  return Effect.gen(function* () {
    const pubsub = yield* PubSub.unbounded<OrchestrationV2StoredEvent>();

    const applyEventToRecord = (event: OrchestrationV2DomainEvent) => {
      const record = recordsByThread.get(event.threadId);
      if (record === undefined) return;
      switch (event.type) {
        case "context-transfer.created":
        case "context-transfer.updated": {
          const idx = record.contextTransfers.findIndex((t) => t.id === event.payload.id);
          if (idx >= 0) {
            record.contextTransfers[idx] = event.payload;
          } else {
            record.contextTransfers.push(event.payload);
          }
          break;
        }
        case "thread.metadata-updated": {
          record.thread = event.payload;
          break;
        }
        case "run.created":
        case "run.updated": {
          const idx = record.runs.findIndex((r) => r.id === event.payload.id);
          if (idx >= 0) {
            record.runs[idx] = event.payload;
          } else {
            record.runs.push(event.payload);
          }
          break;
        }
        case "provider-thread.updated": {
          const idx = record.providerThreads.findIndex((pt) => pt.id === event.payload.id);
          if (idx >= 0) {
            record.providerThreads[idx] = event.payload;
          } else {
            record.providerThreads.push(event.payload);
          }
          break;
        }
        case "thread.deleted": {
          record.thread = { ...record.thread, deletedAt: NOW };
          break;
        }
        default:
          break;
      }
    };

    const emitEvent = (event: OrchestrationV2DomainEvent) =>
      Effect.gen(function* () {
        sequence += 1;
        applyEventToRecord(event);
        const stored: OrchestrationV2StoredEvent = {
          sequence,
          commandId: null,
          event,
        };
        storedEvents.push(stored);
        yield* PubSub.publish(pubsub, stored);
      });

    const eventSinkStub = {
      write: (input: { readonly events: ReadonlyArray<OrchestrationV2DomainEvent> }) =>
        Effect.gen(function* () {
          if (options.failReanchorWrite) {
            return yield* new TestDispatchFailure({ message: "Simulated EventSink.write failure" });
          }
          const written: Array<OrchestrationV2StoredEvent> = [];
          for (const event of input.events) {
            if (event.type === "context-transfer.updated") {
              timeline.push({
                kind: "reanchor_write",
                threadId: event.threadId,
                detail: {
                  transferId: event.payload.id,
                  sourceRunId: event.payload.sourcePoint.runId ?? null,
                },
              });
            }
            yield* emitEvent(event);
            written.push(storedEvents.at(-1)!);
          }
          return written;
        }),
    } as unknown as EventSink.EventSinkV2["Service"];

    const orchestratorStub = {
      getThreadRecords: (threadId: ThreadId) => {
        const record = recordsByThread.get(threadId);
        if (record === undefined) {
          return Effect.fail(new TestDispatchFailure({ message: `Thread ${threadId} not found` }));
        }
        return Effect.succeed({
          thread: record.thread,
          runs: [...record.runs],
          attempts: [...record.attempts],
          providerThreads: [...record.providerThreads],
          providerTurns: [...record.providerTurns],
          providerSessions: [...record.providerSessions],
          messages: [...record.messages],
          turnItems: [...record.turnItems],
          contextTransfers: [...record.contextTransfers],
          runtimeRequests: [...record.runtimeRequests],
        });
      },
      getThreadEventSequence: (_threadId: ThreadId) => Effect.succeed(sequence),
      streamStoredEventsFrom: (input?: {
        readonly threadId?: ThreadId;
        readonly afterSequence?: number;
        readonly eventType?: OrchestrationV2DomainEvent["type"];
      }) => {
        const after = input?.afterSequence ?? 0;
        const matches = (stored: OrchestrationV2StoredEvent) =>
          stored.sequence > after &&
          (input?.threadId === undefined || stored.event.threadId === input.threadId) &&
          (input?.eventType === undefined || stored.event.type === input.eventType);
        return Stream.unwrap(
          Effect.map(PubSub.subscribe(pubsub), (subscription) => {
            const backlog = storedEvents.filter(matches);
            const maxBacklogSequence = backlog.at(-1)?.sequence ?? after;
            return Stream.concat(
              Stream.fromIterable(backlog),
              Stream.fromSubscription(subscription).pipe(
                Stream.filter((stored) => stored.sequence > maxBacklogSequence && matches(stored)),
              ),
            );
          }),
        );
      },
      dispatch: (command: SideChatCacheForkService.SideChatMessageDispatchCommand) =>
        Effect.gen(function* () {
          const record = recordsByThread.get(command.threadId);
          if (record === undefined) {
            return yield* new TestDispatchFailure({
              message: `Unknown thread ${command.threadId}`,
            });
          }
          if (command.threadId === sourceThreadId && command.dispatchMode.type === "steer_active") {
            timeline.push({
              kind: "parent_steer",
              threadId: sourceThreadId,
              detail: {
                targetRunId: command.dispatchMode.targetRunId,
                text: command.text,
                messageId: command.messageId,
              },
            });
            if (options.failParentSteer) {
              return yield* new TestDispatchFailure({ message: "Simulated parent steer failure" });
            }
            const targetRunId = command.dispatchMode.targetRunId;
            record.messages.push({
              id: command.messageId,
              threadId: sourceThreadId,
              runId: targetRunId,
              nodeId: NodeId.make(`node:steer:${command.messageId}`),
              role: "user",
              text: command.text,
              attachments: [],
              streaming: false,
              createdBy: command.createdBy,
              creationSource: command.creationSource,
              createdAt: NOW,
              updatedAt: NOW,
            });
            if (options.onParentSteer !== undefined) {
              yield* options.onParentSteer({ sourceRecord: record, emitEvent }, command);
            } else if (options.autoCompleteYield !== false) {
              const runIdx = record.runs.findIndex((r) => r.id === targetRunId);
              if (runIdx >= 0) {
                const updatedRun: OrchestrationV2Run = {
                  ...record.runs[runIdx]!,
                  status: options.yieldCompleteStatus ?? "completed",
                  completedAt:
                    (options.yieldCompleteStatus ?? "completed") === "completed" ? NOW : null,
                };
                const turnIdx = record.providerTurns.findIndex(
                  (t) => t.runAttemptId === updatedRun.activeAttemptId,
                );
                if (turnIdx >= 0) {
                  record.providerTurns[turnIdx] = {
                    ...record.providerTurns[turnIdx]!,
                    status: "completed",
                    completedAt: NOW,
                  };
                }
                yield* emitEvent({
                  id: EventId.make(`evt:yield-done:${sequence + 1}`),
                  type: "run.updated",
                  threadId: sourceThreadId,
                  runId: updatedRun.id,
                  providerInstanceId: instanceId,
                  occurredAt: NOW,
                  payload: updatedRun,
                });
              }
            }
            return { sequence, storedEvents: [] };
          }

          if (
            command.threadId === sourceThreadId &&
            command.text === ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT
          ) {
            runCounter += 1;
            const nextRunId = RunId.make(`run:parent-continue-${runCounter}`);
            const nextOrdinal =
              Math.max(0, ...record.runs.map((candidate) => candidate.ordinal)) + 1;
            const nextAttemptId = RunAttemptId.make(`attempt:${nextRunId}`);
            const nextNodeId = NodeId.make(`node:${nextRunId}`);
            const nextRun: OrchestrationV2Run = {
              id: nextRunId,
              threadId: sourceThreadId,
              ordinal: nextOrdinal,
              providerInstanceId: instanceId,
              providerThreadId,
              modelSelection: { instanceId, model: "test-model" },
              status: "running",
              userMessageId: command.messageId,
              rootNodeId: nextNodeId,
              activeAttemptId: nextAttemptId,
              queuePosition: null,
              checkpointId: null,
              contextHandoffId: null,
              requestedAt: NOW,
              startedAt: NOW,
              completedAt: null,
            };
            record.attempts.push({
              id: nextAttemptId,
              runId: nextRunId,
              attemptOrdinal: 1,
              rootNodeId: nextNodeId,
              providerInstanceId: instanceId,
              providerThreadId,
              providerTurnId: ProviderTurnId.make(`pturn:${nextRunId}`),
              reason: "initial",
              status: "running",
              startedAt: NOW,
              completedAt: null,
            });
            record.providerTurns.push({
              id: ProviderTurnId.make(`pturn:${nextRunId}`),
              providerThreadId,
              nodeId: nextNodeId,
              runAttemptId: nextAttemptId,
              nativeTurnRef: { driver, nativeId: `native-turn-${nextOrdinal}`, strength: "strong" },
              ordinal: nextOrdinal,
              status: "running",
              startedAt: NOW,
              completedAt: null,
            });
            record.messages.push({
              id: command.messageId,
              threadId: sourceThreadId,
              runId: nextRunId,
              nodeId: nextNodeId,
              role: "user",
              text: command.text,
              attachments: [],
              streaming: false,
              createdBy: command.createdBy,
              creationSource: command.creationSource,
              createdAt: NOW,
              updatedAt: NOW,
            });
            timeline.push({
              kind: "parent_continue",
              threadId: sourceThreadId,
              detail: {
                runId: nextRunId,
                text: command.text,
              },
            });
            const createdEvent: OrchestrationV2DomainEvent = {
              id: EventId.make(`evt:parent-continue:${sequence + 1}`),
              type: "run.created",
              threadId: sourceThreadId,
              runId: nextRunId,
              providerInstanceId: instanceId,
              occurredAt: NOW,
              payload: nextRun,
            };
            yield* emitEvent(createdEvent);
            return { sequence, storedEvents: [storedEvents.at(-1)!] };
          }

          return { sequence, storedEvents: [] };
        }),
    } as unknown as Orchestrator.OrchestratorV2["Service"];

    const dispatchInnerFor = (
      command: SideChatCacheForkService.SideChatMessageDispatchCommand,
      overrides?: {
        readonly failWith?: TestDispatchFailure;
        readonly portableFallback?: boolean;
      },
    ): Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, TestDispatchFailure> =>
      Effect.gen(function* () {
        if (overrides?.failWith !== undefined) {
          return yield* overrides.failWith;
        }
        const record = recordsByThread.get(command.threadId);
        if (record === undefined) {
          return yield* new TestDispatchFailure({ message: `Unknown thread ${command.threadId}` });
        }
        runCounter += 1;
        const sideChatRunId = RunId.make(`run:side-${runCounter}`);
        const sideChatProviderThreadId = ProviderThreadId.make(`pt:${command.threadId}`);
        const pendingTransfer = record.contextTransfers.find(
          (t) => t.type === "fork" && t.status === "pending",
        );
        const sideChatRun: OrchestrationV2Run = {
          id: sideChatRunId,
          threadId: command.threadId,
          ordinal: record.runs.length + 1,
          providerInstanceId: instanceId,
          providerThreadId: sideChatProviderThreadId,
          modelSelection: command.modelSelection ?? record.thread.modelSelection,
          status: "starting",
          userMessageId: command.messageId,
          rootNodeId: NodeId.make(`node:${sideChatRunId}`),
          activeAttemptId: RunAttemptId.make(`attempt:${sideChatRunId}`),
          queuePosition: null,
          checkpointId: null,
          contextHandoffId: null,
          requestedAt: NOW,
          startedAt: null,
          completedAt: null,
        };
        timeline.push({
          kind: "side_chat_dispatch",
          threadId: command.threadId,
          detail: {
            runId: sideChatRunId,
            transferSourceRunId: pendingTransfer?.sourcePoint.runId ?? null,
            pinnedAccount: pinStore.getPinnedAccount(command.threadId) ?? null,
          },
        });
        const emitted: Array<OrchestrationV2StoredEvent> = [];
        const runCreatedEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`evt:side-run:${sequence + 1}`),
          type: "run.created",
          threadId: command.threadId,
          runId: sideChatRunId,
          providerInstanceId: instanceId,
          occurredAt: NOW,
          payload: sideChatRun,
        };
        yield* emitEvent(runCreatedEvent);
        emitted.push(storedEvents.at(-1)!);

        if (pendingTransfer !== undefined) {
          const transferEvent: OrchestrationV2DomainEvent = {
            id: EventId.make(`evt:side-transfer:${sequence + 1}`),
            type: "context-transfer.updated",
            threadId: command.threadId,
            runId: sideChatRunId,
            providerInstanceId: instanceId,
            occurredAt: NOW,
            payload: overrides?.portableFallback
              ? {
                  ...pendingTransfer,
                  targetProviderInstanceId: instanceId,
                  targetRunId: sideChatRunId,
                  status: "resolved_portable",
                  resolution: null,
                  updatedAt: NOW,
                }
              : {
                  ...pendingTransfer,
                  targetProviderInstanceId: instanceId,
                  targetRunId: sideChatRunId,
                  status: "pending",
                  resolution: null,
                  updatedAt: NOW,
                },
          };
          yield* emitEvent(transferEvent);
          emitted.push(storedEvents.at(-1)!);
        }

        if (options.onSideChatDispatch !== undefined) {
          yield* options.onSideChatDispatch({
            targetThreadId: command.threadId,
            sideChatRunId,
            sideChatProviderThreadId,
            targetRecord: record,
            emitEvent,
          });
        } else if (options.autoBindNativeFork !== false && !overrides?.portableFallback) {
          timeline.push({
            kind: "side_chat_native_bind",
            threadId: command.threadId,
            detail: { runId: sideChatRunId },
          });
          yield* emitEvent({
            id: EventId.make(`evt:side-pt-bind:${sequence + 1}`),
            type: "provider-thread.updated",
            threadId: command.threadId,
            driver,
            providerInstanceId: instanceId,
            occurredAt: NOW,
            payload: {
              id: sideChatProviderThreadId,
              appThreadId: command.threadId,
              ownerNodeId: null,
              providerInstanceId: instanceId,
              driver,
              providerSessionId: ProviderSessionId.make(`ps:${command.threadId}`),
              status: "active",
              nativeThreadRef: {
                driver,
                nativeId: `native-fork:${command.threadId}`,
                strength: "strong",
              },
              nativeConversationHeadRef: null,
              handoffIds: [],
              forkedFrom: { providerThreadId },
              firstRunOrdinal: 1,
              lastRunOrdinal: 1,
              createdAt: NOW,
              updatedAt: NOW,
            },
          });
          yield* emitEvent({
            id: EventId.make(`evt:side-run-running:${sequence + 1}`),
            type: "run.updated",
            threadId: command.threadId,
            runId: sideChatRunId,
            providerInstanceId: instanceId,
            occurredAt: NOW,
            payload: { ...sideChatRun, status: "running", startedAt: NOW },
          });
        }

        return { sequence, storedEvents: emitted };
      });

    const providerRegistryStub = {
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

    const monitorStub = {
      start: () => Effect.void,
      handleEvent: () => Effect.void,
      registerFork: (input: ForkCacheMonitor.RegisterForkInput) =>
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
    } satisfies ForkCacheMonitor.ForkCacheMonitorShape;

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

    const deps = Layer.mergeAll(
      Layer.succeed(Orchestrator.OrchestratorV2, orchestratorStub),
      Layer.succeed(EventSink.EventSinkV2, eventSinkStub),
      IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
      Layer.succeed(ProviderRegistry.ProviderRegistry, providerRegistryStub),
      Layer.succeed(ForkCacheMonitor.ForkCacheMonitor, monitorStub),
      Layer.succeed(CliproxyAccountPinStore, pinStore),
      settingsLayer,
      Layer.succeed(
        SideChatCacheForkService.SideChatCacheForkConfigOverride,
        options.configOverride,
      ),
      NodeCrypto.layer,
    );

    const layer = SideChatCacheForkService.layer.pipe(Layer.provide(deps));

    return {
      layer,
      driver,
      instanceId,
      sourceThreadId,
      sideChatThreadId,
      completedRunId,
      secondCompletedRunId,
      activeRunId,
      sourceRecord,
      sideChatRecord,
      recordsByThread,
      makeSideChatRecord,
      timeline,
      registeredForks,
      pinStore,
      emitEvent,
      dispatchInnerFor,
    };
  });
}

describe("SideChatCacheForkService", () => {
  it("evaluateSideChatCacheForkNeed classifies busy/idle Antigravity, Claude, Codex, and non-eligible threads accurately", () => {
    const parentId = ThreadId.make("thread:eval-parent");
    const sideId = ThreadId.make("thread:eval-side");
    const agyInstance = ProviderInstanceId.make("antigravity");
    const claudeInstance = ProviderInstanceId.make("claudeAgent");
    const codexInstance = ProviderInstanceId.make("codex");
    const ptId = ProviderThreadId.make("pt:eval");
    const psId = ProviderSessionId.make("ps:eval");
    const run1Id = RunId.make("run:1");
    const run2Id = RunId.make("run:2");

    const baseSideThread = {
      id: sideId,
      providerInstanceId: agyInstance,
      modelSelection: { instanceId: agyInstance, model: "gemini-3" },
      lineage: {
        parentThreadId: parentId,
        relationshipToParent: "fork" as const,
        rootThreadId: parentId,
        sideChat: true as const,
      },
    };
    const baseSourceThread = {
      id: parentId,
      providerInstanceId: agyInstance,
      activeProviderThreadId: ptId,
      deletedAt: null,
      archivedAt: null,
    };
    const run1: OrchestrationV2Run = {
      id: run1Id,
      threadId: parentId,
      ordinal: 1,
      providerInstanceId: agyInstance,
      providerThreadId: ptId,
      modelSelection: { instanceId: agyInstance, model: "gemini-3" },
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
    const run2Running: OrchestrationV2Run = {
      ...run1,
      id: run2Id,
      ordinal: 2,
      status: "running",
      userMessageId: MessageId.make("msg:2"),
      rootNodeId: NodeId.make("node:2"),
      activeAttemptId: RunAttemptId.make("att:2"),
      completedAt: null,
    };
    const transfer: OrchestrationV2ContextTransfer = {
      id: ContextTransferId.make("tr:1"),
      type: "fork",
      sourceThreadId: parentId,
      targetThreadId: sideId,
      sourcePoint: { threadId: parentId, runId: run1Id },
      basePoint: null,
      sourceProviderInstanceId: agyInstance,
      targetProviderInstanceId: null,
      targetRunId: null,
      status: "pending",
      resolution: null,
      createdBy: "user",
      error: null,
      createdAt: NOW,
      updatedAt: NOW,
      consumedAt: null,
    };
    const agyProviderThread: OrchestrationV2ProviderThread = {
      id: ptId,
      appThreadId: parentId,
      ownerNodeId: null,
      providerInstanceId: agyInstance,
      driver: ProviderDriverKind.make("antigravity"),
      providerSessionId: psId,
      status: "active",
      nativeThreadRef: {
        driver: ProviderDriverKind.make("antigravity"),
        nativeId: "native-1",
        strength: "strong",
      },
      nativeConversationHeadRef: null,
      handoffIds: [],
      forkedFrom: null,
      firstRunOrdinal: 1,
      lastRunOrdinal: 2,
      createdAt: NOW,
      updatedAt: NOW,
    };
    const agySession: OrchestrationV2ProviderSession = {
      id: psId,
      providerInstanceId: agyInstance,
      driver: ProviderDriverKind.make("antigravity"),
      status: "ready",
      capabilities: ANTIGRAVITY_FORK_CAPABILITIES,
      cwd: "/tmp/repo",
      model: "gemini-3",
      lastError: null,
      createdAt: NOW,
      updatedAt: NOW,
    };

    // Busy Antigravity -> yield_and_fork
    const busyAgy = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
      thread: baseSideThread,
      targetRuns: [],
      contextTransfers: [transfer],
      targetModelSelection: baseSideThread.modelSelection,
      sourceThread: baseSourceThread,
      sourceRuns: [run1, run2Running],
      sourceProviderThreads: [agyProviderThread],
      sourceProviderTurns: [],
      sourceAttempts: [],
      sourceProviderSessions: [agySession],
      sourceDriver: ProviderDriverKind.make("antigravity"),
    });
    expect(busyAgy.action).toBe("yield_and_fork");

    // Busy Antigravity with future native mid-turn fork -> direct_affinity_only (no yield!)
    const futureAgy = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
      thread: baseSideThread,
      targetRuns: [],
      contextTransfers: [transfer],
      targetModelSelection: baseSideThread.modelSelection,
      sourceThread: baseSourceThread,
      sourceRuns: [run1, run2Running],
      sourceProviderThreads: [agyProviderThread],
      sourceProviderTurns: [],
      sourceAttempts: [],
      sourceProviderSessions: [
        {
          ...agySession,
          capabilities: {
            ...ANTIGRAVITY_FORK_CAPABILITIES,
            threads: {
              ...ANTIGRAVITY_FORK_CAPABILITIES.threads,
              canForkFromTurn: true,
              canForkWhileSourceRunning: true,
            },
          },
        },
      ],
      sourceDriver: ProviderDriverKind.make("antigravity"),
    });
    expect(futureAgy.action).toBe("direct_affinity_only");

    // Parent waiting on a live approval request -> passthrough (never stall /side waiting on user!)
    const pendingApproval = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
      thread: baseSideThread,
      targetRuns: [],
      contextTransfers: [transfer],
      targetModelSelection: baseSideThread.modelSelection,
      sourceThread: baseSourceThread,
      sourceRuns: [run1, run2Running],
      sourceProviderThreads: [agyProviderThread],
      sourceProviderTurns: [],
      sourceAttempts: [],
      sourceProviderSessions: [agySession],
      sourceRuntimeRequests: [{ status: "pending" }],
      sourceDriver: ProviderDriverKind.make("antigravity"),
    });
    expect(pendingApproval).toEqual({
      action: "passthrough",
      reason: "parent_pending_runtime_request",
    });

    // Busy Claude -> passthrough (busy_native_supported)
    const busyClaude = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
      thread: {
        ...baseSideThread,
        providerInstanceId: claudeInstance,
        modelSelection: { instanceId: claudeInstance, model: "claude-sonnet" },
      },
      targetRuns: [],
      contextTransfers: [{ ...transfer, sourceProviderInstanceId: claudeInstance }],
      targetModelSelection: { instanceId: claudeInstance, model: "claude-sonnet" },
      sourceThread: { ...baseSourceThread, providerInstanceId: claudeInstance },
      sourceRuns: [
        { ...run1, providerInstanceId: claudeInstance },
        { ...run2Running, providerInstanceId: claudeInstance },
      ],
      sourceProviderThreads: [
        {
          ...agyProviderThread,
          providerInstanceId: claudeInstance,
          driver: ProviderDriverKind.make("claudeAgent"),
        },
      ],
      sourceProviderTurns: [],
      sourceAttempts: [],
      sourceProviderSessions: [
        {
          ...agySession,
          providerInstanceId: claudeInstance,
          driver: ProviderDriverKind.make("claudeAgent"),
          capabilities: ClaudeProviderCapabilities,
        },
      ],
      sourceDriver: ProviderDriverKind.make("claudeAgent"),
    });
    expect(busyClaude).toEqual({ action: "passthrough", reason: "busy_native_supported" });

    // Busy Codex -> passthrough (busy_native_supported)
    const busyCodex = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
      thread: {
        ...baseSideThread,
        providerInstanceId: codexInstance,
        modelSelection: { instanceId: codexInstance, model: "gpt-5" },
      },
      targetRuns: [],
      contextTransfers: [{ ...transfer, sourceProviderInstanceId: codexInstance }],
      targetModelSelection: { instanceId: codexInstance, model: "gpt-5" },
      sourceThread: { ...baseSourceThread, providerInstanceId: codexInstance },
      sourceRuns: [
        { ...run1, providerInstanceId: codexInstance },
        { ...run2Running, providerInstanceId: codexInstance },
      ],
      sourceProviderThreads: [
        {
          ...agyProviderThread,
          providerInstanceId: codexInstance,
          driver: ProviderDriverKind.make("codex"),
        },
      ],
      sourceProviderTurns: [
        {
          id: ProviderTurnId.make("pturn:1"),
          providerThreadId: ptId,
          nodeId: NodeId.make("node:1"),
          runAttemptId: RunAttemptId.make("att:1"),
          nativeTurnRef: {
            driver: ProviderDriverKind.make("codex"),
            nativeId: "turn-1",
            strength: "strong",
          },
          ordinal: 1,
          status: "completed",
          startedAt: NOW,
          completedAt: NOW,
        },
      ],
      sourceAttempts: [],
      sourceProviderSessions: [
        {
          ...agySession,
          providerInstanceId: codexInstance,
          driver: ProviderDriverKind.make("codex"),
          capabilities: CodexProviderCapabilities,
        },
      ],
      sourceDriver: ProviderDriverKind.make("codex"),
    });
    expect(busyCodex).toEqual({ action: "passthrough", reason: "busy_native_supported" });

    // Busy Claude over >= 20m age -> yield_and_fork under default "auto" policy
    const agedClaude = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
      thread: {
        ...baseSideThread,
        providerInstanceId: claudeInstance,
        modelSelection: { instanceId: claudeInstance, model: "claude-sonnet" },
      },
      targetRuns: [],
      contextTransfers: [{ ...transfer, sourceProviderInstanceId: claudeInstance }],
      targetModelSelection: { instanceId: claudeInstance, model: "claude-sonnet" },
      sourceThread: { ...baseSourceThread, providerInstanceId: claudeInstance },
      sourceRuns: [
        { ...run1, providerInstanceId: claudeInstance },
        { ...run2Running, providerInstanceId: claudeInstance },
      ],
      sourceProviderThreads: [
        {
          ...agyProviderThread,
          providerInstanceId: claudeInstance,
          driver: ProviderDriverKind.make("claudeAgent"),
        },
      ],
      sourceProviderTurns: [],
      sourceAttempts: [],
      sourceProviderSessions: [
        {
          ...agySession,
          providerInstanceId: claudeInstance,
          driver: ProviderDriverKind.make("claudeAgent"),
          capabilities: ClaudeProviderCapabilities,
        },
      ],
      sourceDriver: ProviderDriverKind.make("claudeAgent"),
      nowMs: DateTime.toEpochMillis(NOW) + 25 * 60 * 1000,
    });
    expect(agedClaude.action).toBe("yield_and_fork");

    // Busy Codex over >= 4k live token delta (even at 1m) -> yield_and_fork under "auto",
    // but explicit "last_completed_turn" stays instant passthrough (busy_native_supported).
    const heavyCodexBase = {
      thread: {
        ...baseSideThread,
        providerInstanceId: codexInstance,
        modelSelection: { instanceId: codexInstance, model: "gpt-5" },
      },
      targetRuns: [],
      contextTransfers: [{ ...transfer, sourceProviderInstanceId: codexInstance }],
      targetModelSelection: { instanceId: codexInstance, model: "gpt-5" },
      sourceThread: { ...baseSourceThread, providerInstanceId: codexInstance },
      sourceRuns: [
        { ...run1, providerInstanceId: codexInstance },
        { ...run2Running, providerInstanceId: codexInstance },
      ],
      sourceProviderThreads: [
        {
          ...agyProviderThread,
          providerInstanceId: codexInstance,
          driver: ProviderDriverKind.make("codex"),
        },
      ],
      sourceProviderTurns: [
        {
          id: ProviderTurnId.make("pturn:1"),
          providerThreadId: ptId,
          nodeId: NodeId.make("node:1"),
          runAttemptId: RunAttemptId.make("att:1"),
          nativeTurnRef: {
            driver: ProviderDriverKind.make("codex"),
            nativeId: "turn-1",
            strength: "strong" as const,
          },
          ordinal: 1,
          status: "completed" as const,
          startedAt: NOW,
          completedAt: NOW,
          tokenUsage: { usedTokens: 12_000, updatedAt: "2026-12-23T10:28:00.000Z" },
        },
        {
          id: ProviderTurnId.make("pturn:2"),
          providerThreadId: ptId,
          nodeId: NodeId.make("node:2"),
          runAttemptId: RunAttemptId.make("att:2"),
          nativeTurnRef: {
            driver: ProviderDriverKind.make("codex"),
            nativeId: "turn-2",
            strength: "strong" as const,
          },
          ordinal: 2,
          status: "running" as const,
          startedAt: NOW,
          completedAt: null,
          tokenUsage: { usedTokens: 16_500, updatedAt: "2026-12-23T10:31:00.000Z" },
        },
      ],
      sourceAttempts: [],
      sourceProviderSessions: [
        {
          ...agySession,
          providerInstanceId: codexInstance,
          driver: ProviderDriverKind.make("codex"),
          capabilities: CodexProviderCapabilities,
        },
      ],
      sourceDriver: ProviderDriverKind.make("codex"),
      nowMs: DateTime.toEpochMillis(NOW) + 60 * 1000,
    };
    expect(SideChatCacheForkService.evaluateSideChatCacheForkNeed(heavyCodexBase).action).toBe(
      "yield_and_fork",
    );
    expect(
      SideChatCacheForkService.evaluateSideChatCacheForkNeed({
        ...heavyCodexBase,
        busyForkStrategy: "last_completed_turn",
      }),
    ).toEqual({ action: "passthrough", reason: "busy_native_supported" });

    // Verifier thread -> passthrough
    const verifier = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
      thread: {
        ...baseSideThread,
        id: ThreadId.make(`${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}abc`),
      },
      targetRuns: [],
      contextTransfers: [transfer],
      targetModelSelection: baseSideThread.modelSelection,
      sourceThread: baseSourceThread,
      sourceRuns: [run1, run2Running],
      sourceProviderThreads: [agyProviderThread],
      sourceProviderTurns: [],
      sourceAttempts: [],
      sourceProviderSessions: [agySession],
      sourceDriver: ProviderDriverKind.make("antigravity"),
    });
    expect(verifier).toEqual({ action: "passthrough", reason: "verifier_thread" });
  });

  it.effect(
    "busy Antigravity /side yields parent, copies soft CLIProxy affinity, re-anchors pending transfer, dispatches side chat, waits for native session bind, and resumes parent with 'continue'",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({ driver: "antigravity", busy: true });
        harness.pinStore.registerAccountResolver(
          harness.sourceThreadId,
          Effect.succeed("acct-agy-parent@example.com"),
        );

        const command = makeMessageDispatchCommand({ threadId: harness.sideChatThreadId });
        const outcome = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.dispatchMessageWithOutcome(command, () => harness.dispatchInnerFor(command)),
        ).pipe(Effect.provide(harness.layer));

        expect(outcome.strategy).toBe("antigravity_yield_fork_continue");
        expect(outcome.yieldedRunId).toBe(harness.activeRunId);
        expect(outcome.reanchoredSourceRunId).toBe(harness.activeRunId);
        expect(outcome.preferredAccount).toBe("acct-agy-parent@example.com");
        expect(outcome.waitedForNativeBind).toBe(true);
        expect(outcome.nativeBindTimedOut).toBe(false);
        expect(outcome.resumedMainThread).toBe(true);
        expect(outcome.continueSkippedReason).toBeNull();

        expect(harness.pinStore.getPinnedAccount(harness.sideChatThreadId)).toBe(
          "acct-agy-parent@example.com",
        );
        expect(harness.sideChatRecord.contextTransfers[0]?.sourcePoint.runId).toBe(
          harness.activeRunId,
        );
        expect(harness.sideChatRecord.thread.forkedFrom).toEqual({
          type: "run",
          threadId: harness.sourceThreadId,
          runId: harness.activeRunId,
        });

        expect(harness.registeredForks).toHaveLength(1);
        expect(harness.registeredForks[0]).toMatchObject({
          forkThreadId: harness.sideChatThreadId,
          parentThreadId: harness.sourceThreadId,
          forkKind: "side_chat",
          preferredAccount: "acct-agy-parent@example.com",
          driver: "antigravity",
        });
        expect(harness.registeredForks[0]?.sourcePoint?.runId).toBe(harness.activeRunId);

        // Strict ordering: steer -> re-anchor -> side chat dispatch (with re-anchored runId + pin) -> native bind -> parent continue
        expect(harness.timeline.map((entry) => entry.kind)).toEqual([
          "parent_steer",
          "reanchor_write",
          "side_chat_dispatch",
          "side_chat_native_bind",
          "parent_continue",
        ]);
        expect(harness.timeline[0]?.detail).toMatchObject({
          targetRunId: harness.activeRunId,
          text: ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
        });
        expect(harness.timeline[2]?.detail).toMatchObject({
          transferSourceRunId: harness.activeRunId,
          pinnedAccount: "acct-agy-parent@example.com",
        });
        expect(harness.timeline[4]?.detail).toMatchObject({
          text: ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
        });
      }),
  );

  it.effect(
    "busy Antigravity /side opened during parent's first turn (sourcePoint.runId undefined) re-anchors onto yielded Turn 1",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          openedDuringFirstTurn: true,
          yieldCompleteStatus: "waiting",
        });
        expect(harness.sideChatRecord.contextTransfers[0]?.sourcePoint.runId).toBeUndefined();
        expect(harness.sideChatRecord.thread.forkedFrom).toBeNull();

        const command = makeMessageDispatchCommand({ threadId: harness.sideChatThreadId });
        const outcome = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.dispatchMessageWithOutcome(command, () => harness.dispatchInnerFor(command)),
        ).pipe(Effect.provide(harness.layer));

        expect(outcome.strategy).toBe("antigravity_yield_fork_continue");
        expect(outcome.reanchoredSourceRunId).toBe(harness.activeRunId);
        expect(outcome.resumedMainThread).toBe(true);
        expect(harness.sideChatRecord.contextTransfers[0]?.sourcePoint.runId).toBe(
          harness.activeRunId,
        );
        expect(harness.sideChatRecord.thread.forkedFrom).toEqual({
          type: "run",
          threadId: harness.sourceThreadId,
          runId: harness.activeRunId,
        });
      }),
  );

  it.effect(
    "ordering guarantee: parent 'continue' is NOT sent until after side chat binds its native session/fork",
    () =>
      Effect.gen(function* () {
        const dispatchReached = yield* Deferred.make<{
          readonly sideChatRunId: RunId;
          readonly sideChatProviderThreadId: ProviderThreadId;
        }>();
        const harness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoBindNativeFork: false,
          configOverride: { nativeBindTimeoutMs: 5_000 },
          onSideChatDispatch: ({ sideChatRunId, sideChatProviderThreadId }) =>
            Deferred.succeed(dispatchReached, {
              sideChatRunId,
              sideChatProviderThreadId,
            }).pipe(Effect.asVoid),
        });

        const command = makeMessageDispatchCommand({ threadId: harness.sideChatThreadId });
        const fiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.dispatchMessageWithOutcome(command, () => harness.dispatchInnerFor(command)),
        ).pipe(Effect.provide(harness.layer), Effect.forkChild({ startImmediately: true }));

        const { sideChatRunId, sideChatProviderThreadId } = yield* Deferred.await(dispatchReached);

        // Emit non-binding events first (nativeThreadRef: null, run status: starting).
        yield* harness.emitEvent({
          id: EventId.make("evt:non-binding-pt"),
          type: "provider-thread.updated",
          threadId: harness.sideChatThreadId,
          driver: harness.driver,
          providerInstanceId: harness.instanceId,
          occurredAt: NOW,
          payload: {
            id: sideChatProviderThreadId,
            appThreadId: harness.sideChatThreadId,
            ownerNodeId: null,
            providerInstanceId: harness.instanceId,
            driver: harness.driver,
            providerSessionId: ProviderSessionId.make("ps:side"),
            status: "not_loaded",
            nativeThreadRef: null,
            nativeConversationHeadRef: null,
            handoffIds: [],
            forkedFrom: null,
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            createdAt: NOW,
            updatedAt: NOW,
          },
        });
        yield* TestClock.adjust("50 millis");

        // Parent MUST NOT have received "continue" yet!
        expect(harness.timeline.some((entry) => entry.kind === "parent_continue")).toBe(false);

        // Now ProviderTurnStartService finishes session/fork and emits nativeThreadRef !== null.
        harness.timeline.push({
          kind: "side_chat_native_bind",
          threadId: harness.sideChatThreadId,
          detail: { runId: sideChatRunId },
        });
        yield* harness.emitEvent({
          id: EventId.make("evt:binding-pt"),
          type: "provider-thread.updated",
          threadId: harness.sideChatThreadId,
          driver: harness.driver,
          providerInstanceId: harness.instanceId,
          occurredAt: NOW,
          payload: {
            id: sideChatProviderThreadId,
            appThreadId: harness.sideChatThreadId,
            ownerNodeId: null,
            providerInstanceId: harness.instanceId,
            driver: harness.driver,
            providerSessionId: ProviderSessionId.make("ps:side"),
            status: "active",
            nativeThreadRef: {
              driver: harness.driver,
              nativeId: "native-fork-bound-1",
              strength: "strong",
            },
            nativeConversationHeadRef: null,
            handoffIds: [],
            forkedFrom: null,
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            createdAt: NOW,
            updatedAt: NOW,
          },
        });

        const outcome = yield* Fiber.join(fiber);
        expect(outcome.strategy).toBe("antigravity_yield_fork_continue");
        expect(outcome.waitedForNativeBind).toBe(true);
        expect(outcome.nativeBindTimedOut).toBe(false);
        expect(outcome.resumedMainThread).toBe(true);

        const bindIndex = harness.timeline.findIndex((e) => e.kind === "side_chat_native_bind");
        const continueIndex = harness.timeline.findIndex((e) => e.kind === "parent_continue");
        expect(bindIndex).toBeGreaterThan(-1);
        expect(continueIndex).toBeGreaterThan(bindIndex);
      }),
  );

  it.effect(
    "idle Antigravity /side performs zero yield and still propagates soft CLIProxy account affinity",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({ driver: "antigravity", busy: false });
        harness.pinStore.recordBoundAccount(harness.sourceThreadId, "acct-idle-agy@example.com");

        const command = makeMessageDispatchCommand({ threadId: harness.sideChatThreadId });
        const outcome = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.dispatchMessageWithOutcome(command, () => harness.dispatchInnerFor(command)),
        ).pipe(Effect.provide(harness.layer));

        expect(outcome.strategy).toBe("direct_affinity_only");
        expect(outcome.yieldedRunId).toBeNull();
        expect(outcome.reanchoredSourceRunId).toBeNull();
        expect(outcome.resumedMainThread).toBe(false);
        expect(outcome.continueSkippedReason).toBe("not_yielded");
        expect(outcome.preferredAccount).toBe("acct-idle-agy@example.com");
        expect(harness.pinStore.getPinnedAccount(harness.sideChatThreadId)).toBe(
          "acct-idle-agy@example.com",
        );
        expect(harness.registeredForks).toHaveLength(1);
        expect(harness.registeredForks[0]?.forkKind).toBe("side_chat");
        expect(
          harness.timeline.some((e) => e.kind === "parent_steer" || e.kind === "parent_continue"),
        ).toBe(false);
      }),
  );

  it.effect(
    "idle Antigravity /side draft re-anchors stale transfer to parent's latest completed run without yielding",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({
          driver: "antigravity",
          busy: false,
          idleStaleSourceRun: true,
        });
        harness.pinStore.pinThreadAccount(harness.sourceThreadId, "acct-inherited@example.com");

        const command = makeMessageDispatchCommand({ threadId: harness.sideChatThreadId });
        const outcome = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.dispatchMessageWithOutcome(command, () => harness.dispatchInnerFor(command)),
        ).pipe(Effect.provide(harness.layer));

        expect(outcome.strategy).toBe("direct_affinity_only");
        expect(outcome.reanchoredSourceRunId).toBe(harness.secondCompletedRunId);
        expect(outcome.preferredAccount).toBe("acct-inherited@example.com");
        expect(harness.sideChatRecord.contextTransfers[0]?.sourcePoint.runId).toBe(
          harness.secondCompletedRunId,
        );
        expect(
          harness.timeline.some((e) => e.kind === "parent_steer" || e.kind === "parent_continue"),
        ).toBe(false);
      }),
  );

  it.effect("busy Claude and Codex /side bypass yielding and pass straight through", () =>
    Effect.gen(function* () {
      for (const driver of ["claudeAgent", "codex"] as const) {
        const harness = yield* makeHarness({ driver, busy: true });
        const command = makeMessageDispatchCommand({ threadId: harness.sideChatThreadId });
        const outcome = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.dispatchMessageWithOutcome(command, () => harness.dispatchInnerFor(command)),
        ).pipe(Effect.provide(harness.layer));

        expect(outcome.strategy).toBe("passthrough");
        expect(outcome.skipReason).toBe("busy_native_supported");
        expect(outcome.yieldedRunId).toBeNull();
        expect(outcome.resumedMainThread).toBe(false);
        expect(
          harness.timeline.some(
            (e) =>
              e.kind === "parent_steer" ||
              e.kind === "parent_continue" ||
              e.kind === "reanchor_write",
          ),
        ).toBe(false);
      }
    }),
  );

  it.effect(
    "non-side-chat thread, already-started side chat (Turn 2+), and t3-verifier thread pass straight through with zero yield",
    () =>
      Effect.gen(function* () {
        // Non-side-chat thread
        const nonSideHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          sideChatIsNonSideChat: true,
        });
        const nonSideCmd = makeMessageDispatchCommand({
          threadId: nonSideHarness.sideChatThreadId,
        });
        const nonSideOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(nonSideCmd, () =>
              nonSideHarness.dispatchInnerFor(nonSideCmd),
            ),
        ).pipe(Effect.provide(nonSideHarness.layer));
        expect(nonSideOut.strategy).toBe("passthrough");
        expect(nonSideOut.skipReason).toBe("not_side_chat");
        expect(nonSideHarness.timeline.some((e) => e.kind === "parent_steer")).toBe(false);

        // Already-started side chat (Turn 2+)
        const turn2Harness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          sideChatAlreadyStarted: true,
        });
        const turn2Cmd = makeMessageDispatchCommand({ threadId: turn2Harness.sideChatThreadId });
        const turn2Out = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(turn2Cmd, () => turn2Harness.dispatchInnerFor(turn2Cmd)),
        ).pipe(Effect.provide(turn2Harness.layer));
        expect(turn2Out.strategy).toBe("passthrough");
        expect(turn2Out.skipReason).toBe("already_started");
        expect(turn2Harness.timeline.some((e) => e.kind === "parent_steer")).toBe(false);

        // t3-verifier thread
        const verifierId = ThreadId.make(`${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}run-1`);
        const verifierHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          sideChatThreadId: verifierId,
        });
        const verifierCmd = makeMessageDispatchCommand({ threadId: verifierId });
        const verifierOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(verifierCmd, () =>
              verifierHarness.dispatchInnerFor(verifierCmd),
            ),
        ).pipe(Effect.provide(verifierHarness.layer));
        expect(verifierOut.strategy).toBe("passthrough");
        expect(verifierOut.skipReason).toBe("verifier_thread");
        expect(verifierHarness.timeline.some((e) => e.kind === "parent_steer")).toBe(false);
      }),
  );

  it.effect(
    "skips 'continue' when user steers, queues a message, or stops the parent during yield",
    () =>
      Effect.gen(function* () {
        // Case 1: User queues an overriding message during yield
        const queuedOverrideHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onParentSteer: ({ sourceRecord, emitEvent }, cmd) =>
            Effect.gen(function* () {
              const targetRunId =
                cmd.dispatchMode.type === "steer_active"
                  ? cmd.dispatchMode.targetRunId
                  : sourceRecord.runs.at(-1)!.id;
              const run = sourceRecord.runs.find((r) => r.id === targetRunId)!;
              sourceRecord.runs.push({
                ...run,
                id: RunId.make("run:user-queued-override"),
                ordinal: run.ordinal + 1,
                status: "queued",
                userMessageId: MessageId.make("msg:user-queued-override"),
                completedAt: null,
              });
              yield* emitEvent({
                id: EventId.make("evt:yield-done-override-queue"),
                type: "run.updated",
                threadId: sourceRecord.thread.id,
                runId: run.id,
                providerInstanceId: run.providerInstanceId,
                occurredAt: NOW,
                payload: { ...run, status: "completed", completedAt: NOW },
              });
            }),
        });
        const cmd1 = makeMessageDispatchCommand({
          threadId: queuedOverrideHarness.sideChatThreadId,
        });
        const out1 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd1, () =>
              queuedOverrideHarness.dispatchInnerFor(cmd1),
            ),
        ).pipe(Effect.provide(queuedOverrideHarness.layer));
        expect(out1.strategy).toBe("antigravity_yield_fork_override_detected");
        expect(out1.resumedMainThread).toBe(false);
        expect(out1.continueSkippedReason).toBe("override_message_queued");
        expect(queuedOverrideHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(
          false,
        );

        // Case 2: User sends an overriding steer on the yielding turn
        const steerOverrideHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onParentSteer: ({ sourceRecord, emitEvent }, cmd) =>
            Effect.gen(function* () {
              const targetRunId =
                cmd.dispatchMode.type === "steer_active"
                  ? cmd.dispatchMode.targetRunId
                  : sourceRecord.runs.at(-1)!.id;
              const run = sourceRecord.runs.find((r) => r.id === targetRunId)!;
              sourceRecord.messages.push({
                id: MessageId.make("msg:user-steer-override"),
                threadId: sourceRecord.thread.id,
                runId: run.id,
                nodeId: NodeId.make("node:override"),
                role: "user",
                text: "Actually switch plans.",
                attachments: [],
                streaming: false,
                createdBy: "user",
                creationSource: "web",
                createdAt: NOW,
                updatedAt: NOW,
              });
              yield* emitEvent({
                id: EventId.make("evt:yield-done-override-steer"),
                type: "run.updated",
                threadId: sourceRecord.thread.id,
                runId: run.id,
                providerInstanceId: run.providerInstanceId,
                occurredAt: NOW,
                payload: { ...run, status: "completed", completedAt: NOW },
              });
            }),
        });
        const cmd2 = makeMessageDispatchCommand({
          threadId: steerOverrideHarness.sideChatThreadId,
        });
        const out2 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd2, () => steerOverrideHarness.dispatchInnerFor(cmd2)),
        ).pipe(Effect.provide(steerOverrideHarness.layer));
        expect(out2.strategy).toBe("antigravity_yield_fork_override_detected");
        expect(out2.resumedMainThread).toBe(false);
        expect(out2.continueSkippedReason).toBe("override_steer_received");
        expect(steerOverrideHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(false);

        // Case 3: User stops parent (run becomes interrupted) -> skips continue AND still runs /side
        const stoppedHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onParentSteer: ({ sourceRecord, emitEvent }, cmd) =>
            Effect.gen(function* () {
              const targetRunId =
                cmd.dispatchMode.type === "steer_active"
                  ? cmd.dispatchMode.targetRunId
                  : sourceRecord.runs.at(-1)!.id;
              const run = sourceRecord.runs.find((r) => r.id === targetRunId)!;
              yield* emitEvent({
                id: EventId.make("evt:yield-interrupted"),
                type: "run.updated",
                threadId: sourceRecord.thread.id,
                runId: run.id,
                providerInstanceId: run.providerInstanceId,
                occurredAt: NOW,
                payload: { ...run, status: "interrupted", completedAt: NOW },
              });
            }),
        });
        const cmd3 = makeMessageDispatchCommand({ threadId: stoppedHarness.sideChatThreadId });
        const out3 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd3, () => stoppedHarness.dispatchInnerFor(cmd3)),
        ).pipe(Effect.provide(stoppedHarness.layer));
        expect(out3.strategy).toBe("antigravity_yield_fallback");
        expect(out3.resumedMainThread).toBe(false);
        expect(out3.continueSkippedReason).toBe("yield_not_completed");
        expect(stoppedHarness.timeline.some((e) => e.kind === "side_chat_dispatch")).toBe(true);
        expect(stoppedHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(false);
      }),
  );

  it.effect(
    "gracefully falls back to normal dispatch on yield timeout or steer failure, and always resumes parent if an error occurs after a clean yield",
    () =>
      Effect.gen(function* () {
        // Case 1: Yield times out -> falls back to normal dispatch, no "continue"
        const timeoutHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoCompleteYield: false,
          configOverride: { yieldTimeoutMs: 40 },
        });
        const cmd1 = makeMessageDispatchCommand({ threadId: timeoutHarness.sideChatThreadId });
        const timeoutFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd1, () => timeoutHarness.dispatchInnerFor(cmd1)),
        ).pipe(Effect.provide(timeoutHarness.layer), Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("50 millis");
        const out1 = yield* Fiber.join(timeoutFiber);
        expect(out1.strategy).toBe("antigravity_yield_fallback");
        expect(out1.resumedMainThread).toBe(false);
        expect(out1.continueSkippedReason).toBe("yield_not_completed");
        expect(timeoutHarness.timeline.some((e) => e.kind === "side_chat_dispatch")).toBe(true);
        expect(timeoutHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(false);

        // Case 2: Steer fails -> falls back to normal dispatch, no "continue"
        const steerFailHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          failParentSteer: true,
        });
        const cmd2 = makeMessageDispatchCommand({ threadId: steerFailHarness.sideChatThreadId });
        const out2 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd2, () => steerFailHarness.dispatchInnerFor(cmd2)),
        ).pipe(Effect.provide(steerFailHarness.layer));
        expect(out2.strategy).toBe("antigravity_yield_fallback");
        expect(out2.resumedMainThread).toBe(false);
        expect(steerFailHarness.timeline.some((e) => e.kind === "side_chat_dispatch")).toBe(true);
        expect(steerFailHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(false);

        // Case 3: Re-anchor write fails AFTER clean yield -> /side still dispatches AND parent still gets "continue"
        const reanchorFailHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          failReanchorWrite: true,
        });
        const cmd3 = makeMessageDispatchCommand({ threadId: reanchorFailHarness.sideChatThreadId });
        const out3 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd3, () => reanchorFailHarness.dispatchInnerFor(cmd3)),
        ).pipe(Effect.provide(reanchorFailHarness.layer));
        expect(out3.strategy).toBe("antigravity_yield_fork_continue");
        expect(out3.reanchoredSourceRunId).toBeNull();
        expect(out3.resumedMainThread).toBe(true);
        expect(reanchorFailHarness.timeline.some((e) => e.kind === "side_chat_dispatch")).toBe(
          true,
        );
        expect(reanchorFailHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(true);

        // Case 4: dispatchInner fails AFTER clean yield -> rolls back pin AND still resumes parent with "continue"
        const dispatchFailHarness = yield* makeHarness({ driver: "antigravity", busy: true });
        dispatchFailHarness.pinStore.recordBoundAccount(
          dispatchFailHarness.sourceThreadId,
          "acct-agy@example.com",
        );
        const cmd4 = makeMessageDispatchCommand({ threadId: dispatchFailHarness.sideChatThreadId });
        const failedError = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessage(cmd4, () =>
              dispatchFailHarness.dispatchInnerFor(cmd4, {
                failWith: new TestDispatchFailure({ message: "Side chat dispatch rejected" }),
              }),
            ),
        ).pipe(Effect.provide(dispatchFailHarness.layer), Effect.flip);
        expect(failedError).toBeInstanceOf(TestDispatchFailure);
        expect(
          dispatchFailHarness.pinStore.getPinnedAccount(dispatchFailHarness.sideChatThreadId),
        ).toBeUndefined();
        expect(dispatchFailHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(true);

        // Case 5: Fiber interrupted AFTER clean yield (while waiting for native bind) -> STILL resumes parent
        const bindWaitStarted = yield* Deferred.make<void>();
        const interruptAfterYieldHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoBindNativeFork: false,
          configOverride: { nativeBindTimeoutMs: 10_000 },
          onSideChatDispatch: () =>
            Deferred.succeed(bindWaitStarted, undefined).pipe(Effect.asVoid),
        });
        const cmd5 = makeMessageDispatchCommand({
          threadId: interruptAfterYieldHarness.sideChatThreadId,
        });
        const fiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd5, () =>
              interruptAfterYieldHarness.dispatchInnerFor(cmd5),
            ),
        ).pipe(
          Effect.provide(interruptAfterYieldHarness.layer),
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(bindWaitStarted);
        yield* Fiber.interrupt(fiber);
        const exit = yield* Fiber.await(fiber);
        expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);
        expect(interruptAfterYieldHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(
          true,
        );
      }),
  );

  it.effect(
    "resumes yielded parent after native bind timeout and waits cleanly when parent is already in 'waiting' status",
    () =>
      Effect.gen(function* () {
        // Case 1: Native bind times out -> parent STILL receives "continue" and /side succeeds
        const bindTimeoutHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoBindNativeFork: false,
          configOverride: { nativeBindTimeoutMs: 40 },
        });
        const cmd1 = makeMessageDispatchCommand({ threadId: bindTimeoutHarness.sideChatThreadId });
        const bindTimeoutFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd1, () => bindTimeoutHarness.dispatchInnerFor(cmd1)),
        ).pipe(
          Effect.provide(bindTimeoutHarness.layer),
          Effect.forkChild({ startImmediately: true }),
        );
        yield* TestClock.adjust("50 millis");
        const out1 = yield* Fiber.join(bindTimeoutFiber);
        expect(out1.strategy).toBe("antigravity_yield_fork_continue");
        expect(out1.waitedForNativeBind).toBe(true);
        expect(out1.nativeBindTimedOut).toBe(true);
        expect(out1.resumedMainThread).toBe(true);
        expect(bindTimeoutHarness.timeline.some((e) => e.kind === "parent_continue")).toBe(true);

        // Case 2: Parent active run is already "waiting" (provider turn finished, checkpoint pending)
        const waitingHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          activeRunStatus: "waiting",
          configOverride: { yieldTimeoutMs: 500 },
        });
        waitingHarness.pinStore.recordBoundAccount(
          waitingHarness.sourceThreadId,
          "acct-waiting@example.com",
        );
        const cmd2 = makeMessageDispatchCommand({ threadId: waitingHarness.sideChatThreadId });
        const waitingFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd2, () => waitingHarness.dispatchInnerFor(cmd2)),
        ).pipe(Effect.provide(waitingHarness.layer), Effect.forkChild({ startImmediately: true }));

        yield* TestClock.adjust("10 millis");
        const active = waitingHarness.sourceRecord.runs.find(
          (run) => run.id === waitingHarness.activeRunId,
        )!;
        yield* waitingHarness.emitEvent({
          id: EventId.make("evt:waiting-completed"),
          type: "run.updated",
          threadId: waitingHarness.sourceThreadId,
          runId: active.id,
          providerInstanceId: active.providerInstanceId,
          occurredAt: NOW,
          payload: { ...active, status: "completed", completedAt: NOW },
        });

        const out2 = yield* Fiber.join(waitingFiber);
        expect(out2.strategy).toBe("settling_parent_reanchor");
        expect(out2.reanchoredSourceRunId).toBe(waitingHarness.activeRunId);
        expect(out2.preferredAccount).toBe("acct-waiting@example.com");
        expect(out2.resumedMainThread).toBe(false);
        expect(
          waitingHarness.timeline.some(
            (e) => e.kind === "parent_steer" || e.kind === "parent_continue",
          ),
        ).toBe(false);
      }),
  );

  it.effect(
    "serializes concurrent /side requests on the same parent thread without double-yielding",
    () =>
      Effect.gen(function* () {
        const firstSteerLanded = yield* Deferred.make<RunId>();
        const releaseFirstYield = yield* Deferred.make<void>();
        let steerCount = 0;

        const harness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onParentSteer: ({ sourceRecord, emitEvent }, cmd) =>
            Effect.gen(function* () {
              steerCount += 1;
              const targetRunId =
                cmd.dispatchMode.type === "steer_active"
                  ? cmd.dispatchMode.targetRunId
                  : sourceRecord.runs.at(-1)!.id;
              const run = sourceRecord.runs.find((r) => r.id === targetRunId)!;
              if (steerCount === 1) {
                yield* Deferred.succeed(firstSteerLanded, targetRunId);
                yield* Effect.forkDetach(
                  Deferred.await(releaseFirstYield).pipe(
                    Effect.andThen(
                      emitEvent({
                        id: EventId.make("evt:concurrent-yield-1"),
                        type: "run.updated",
                        threadId: sourceRecord.thread.id,
                        runId: run.id,
                        providerInstanceId: run.providerInstanceId,
                        occurredAt: NOW,
                        payload: { ...run, status: "completed", completedAt: NOW },
                      }),
                    ),
                  ),
                );
                return;
              }
              // Second serialized side chat steers the parent's resumed "continue" run.
              yield* emitEvent({
                id: EventId.make(`evt:concurrent-yield-${steerCount}`),
                type: "run.updated",
                threadId: sourceRecord.thread.id,
                runId: run.id,
                providerInstanceId: run.providerInstanceId,
                occurredAt: NOW,
                payload: { ...run, status: "completed", completedAt: NOW },
              });
            }),
        });

        const secondSideChatId = ThreadId.make("thread:antigravity-side-2");
        harness.recordsByThread.set(secondSideChatId, harness.makeSideChatRecord(secondSideChatId));

        const cmd1 = makeMessageDispatchCommand({
          threadId: harness.sideChatThreadId,
          commandId: "cmd:side-1",
          messageId: "msg:side-1",
        });
        const cmd2 = makeMessageDispatchCommand({
          threadId: secondSideChatId,
          commandId: "cmd:side-2",
          messageId: "msg:side-2",
        });

        const [fiber1, fiber2] = yield* Effect.gen(function* () {
          const svc = yield* SideChatCacheForkService.SideChatCacheForkService;
          const f1 = yield* Effect.forkChild(
            svc.dispatchMessageWithOutcome(cmd1, () => harness.dispatchInnerFor(cmd1)),
            { startImmediately: true },
          );
          const yieldedRun1 = yield* Deferred.await(firstSteerLanded);
          expect(yieldedRun1).toBe(harness.activeRunId);

          // Launch second /side while first /side is still mid-yield on the same parent.
          const f2 = yield* Effect.forkChild(
            svc.dispatchMessageWithOutcome(cmd2, () => harness.dispatchInnerFor(cmd2)),
            { startImmediately: true },
          );
          yield* TestClock.adjust("50 millis");
          // Must NOT have double-yielded while f1 holds the parent lock!
          expect(steerCount).toBe(1);

          yield* Deferred.succeed(releaseFirstYield, undefined);
          return [f1, f2] as const;
        }).pipe(Effect.provide(harness.layer));

        const [out1, out2] = yield* Effect.all([Fiber.join(fiber1), Fiber.join(fiber2)]);

        expect(out1.strategy).toBe("antigravity_yield_fork_continue");
        expect(out1.yieldedRunId).toBe(harness.activeRunId);
        expect(out1.reanchoredSourceRunId).toBe(harness.activeRunId);
        expect(out1.resumedMainThread).toBe(true);

        expect(out2.strategy).toBe("antigravity_yield_fork_continue");
        expect(out2.yieldedRunId).not.toBeNull();
        expect(out2.yieldedRunId).not.toBe(harness.activeRunId);
        expect(out2.reanchoredSourceRunId).toBe(out2.yieldedRunId);
        expect(out2.resumedMainThread).toBe(true);

        // Verify the two full cycles did not interleave.
        expect(harness.timeline.map((e) => e.kind)).toEqual([
          "parent_steer",
          "reanchor_write",
          "side_chat_dispatch",
          "side_chat_native_bind",
          "parent_continue",
          "parent_steer",
          "reanchor_write",
          "side_chat_dispatch",
          "side_chat_native_bind",
          "parent_continue",
        ]);
      }),
  );

  it.effect(
    "retries steering briefly when busy Antigravity parent is still in 'starting' before transitioning to 'running'",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          activeRunStatus: "starting",
          configOverride: { steerRetryDelayMs: 15, maxSteerStartRetries: 4 },
        });
        const activeTurnIdx = harness.sourceRecord.providerTurns.findIndex(
          (t) => t.runAttemptId === harness.sourceRecord.runs.at(-1)?.activeAttemptId,
        );
        if (activeTurnIdx >= 0) {
          harness.sourceRecord.providerTurns[activeTurnIdx] = {
            ...harness.sourceRecord.providerTurns[activeTurnIdx]!,
            status: "pending",
          };
        }

        const command = makeMessageDispatchCommand({ threadId: harness.sideChatThreadId });
        const fiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.dispatchMessageWithOutcome(command, () => harness.dispatchInnerFor(command)),
        ).pipe(Effect.provide(harness.layer), Effect.forkChild({ startImmediately: true }));

        yield* TestClock.adjust("5 millis");
        const activeRun = harness.sourceRecord.runs.find((r) => r.id === harness.activeRunId)!;
        if (activeTurnIdx >= 0) {
          harness.sourceRecord.providerTurns[activeTurnIdx] = {
            ...harness.sourceRecord.providerTurns[activeTurnIdx]!,
            status: "running",
          };
        }
        yield* harness.emitEvent({
          id: EventId.make("evt:parent-now-running"),
          type: "run.updated",
          threadId: harness.sourceThreadId,
          runId: activeRun.id,
          providerInstanceId: activeRun.providerInstanceId,
          occurredAt: NOW,
          payload: { ...activeRun, status: "running", startedAt: NOW },
        });
        yield* TestClock.adjust("20 millis");

        const outcome = yield* Fiber.join(fiber);
        expect(outcome.strategy).toBe("antigravity_yield_fork_continue");
        expect(outcome.yieldedRunId).toBe(harness.activeRunId);
        expect(outcome.reanchoredSourceRunId).toBe(harness.activeRunId);
        expect(outcome.resumedMainThread).toBe(true);
      }),
  );

  it.effect(
    "honors ServerSettings.busyForkPolicy on busy Claude and Codex /side threads (yields over 20m or 4k tokens, stays instant for short turns or last_completed_turn)",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(DateTime.toEpochMillis(NOW));

        // 1. Busy 6-hour Claude turn under default "auto" -> yields, re-anchors to yielded turn, binds, and sends "continue"
        const sixHoursAgo = DateTime.makeUnsafe("2026-12-23T04:30:00.000Z");
        const longClaudeHarness = yield* makeHarness({
          driver: "claudeAgent",
          busy: true,
          activeRunStartedAt: sixHoursAgo,
          busyForkPolicySettings: { defaultStrategy: "auto" },
        });
        const cmd1 = makeMessageDispatchCommand({ threadId: longClaudeHarness.sideChatThreadId });
        const out1 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd1, () => longClaudeHarness.dispatchInnerFor(cmd1)),
        ).pipe(Effect.provide(longClaudeHarness.layer));

        expect(out1.strategy).toBe("yield_fork_continue");
        expect(out1.yieldedRunId).toBe(longClaudeHarness.activeRunId);
        expect(out1.reanchoredSourceRunId).toBe(longClaudeHarness.activeRunId);
        expect(out1.resumedMainThread).toBe(true);
        expect(longClaudeHarness.timeline.map((e) => e.kind)).toEqual([
          "parent_steer",
          "reanchor_write",
          "side_chat_dispatch",
          "side_chat_native_bind",
          "parent_continue",
        ]);
        expect(longClaudeHarness.timeline[0]?.detail).toMatchObject({
          text: YIELD_TO_FORK_PROMPT,
        });
        expect(longClaudeHarness.timeline[4]?.detail).toMatchObject({
          text: RESUME_AFTER_FORK_PROMPT,
        });

        // 2. Busy Codex turn at 1m age with >= 4k estimated tokens via turnItems fallback -> yields under "auto"
        const oneMinuteAgo = DateTime.makeUnsafe("2026-12-23T10:29:00.000Z");
        const heavyCodexHarness = yield* makeHarness({
          driver: "codex",
          busy: true,
          activeRunStartedAt: oneMinuteAgo,
          busyForkPolicySettings: { defaultStrategy: "auto" },
          sourceTurnItems: [
            {
              id: TurnItemId.make("item:heavy-codex"),
              threadId: ThreadId.make("thread:codex-parent"),
              runId: RunId.make("run:parent-2"),
              nodeId: NodeId.make("node:parent-2"),
              providerThreadId: ProviderThreadId.make("pt:thread:codex-parent"),
              providerTurnId: ProviderTurnId.make("pturn:run:parent-2"),
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "completed",
              title: null,
              type: "command_execution",
              input: "pnpm test",
              output: "x".repeat(16_400),
              startedAt: oneMinuteAgo,
              completedAt: NOW,
              updatedAt: NOW,
            },
          ],
        });
        const cmd2 = makeMessageDispatchCommand({ threadId: heavyCodexHarness.sideChatThreadId });
        const out2 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd2, () => heavyCodexHarness.dispatchInnerFor(cmd2)),
        ).pipe(Effect.provide(heavyCodexHarness.layer));

        expect(out2.strategy).toBe("yield_fork_continue");
        expect(out2.yieldedRunId).toBe(heavyCodexHarness.activeRunId);
        expect(out2.resumedMainThread).toBe(true);

        // 3. Same 6-hour Claude turn with busyForkPolicy.defaultStrategy = "last_completed_turn" -> instant passthrough
        const lastCompletedHarness = yield* makeHarness({
          driver: "claudeAgent",
          busy: true,
          activeRunStartedAt: sixHoursAgo,
          busyForkPolicySettings: { defaultStrategy: "last_completed_turn" },
        });
        const cmd3 = makeMessageDispatchCommand({
          threadId: lastCompletedHarness.sideChatThreadId,
        });
        const out3 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd3, () => lastCompletedHarness.dispatchInnerFor(cmd3)),
        ).pipe(Effect.provide(lastCompletedHarness.layer));

        expect(out3.strategy).toBe("passthrough");
        expect(out3.skipReason).toBe("busy_native_supported");
        expect(lastCompletedHarness.timeline.some((e) => e.kind === "parent_steer")).toBe(false);

        // 4. Brand-new short Codex turn with busyForkPolicy.defaultStrategy = "yield_current_turn" -> yields
        const forceYieldCodexHarness = yield* makeHarness({
          driver: "codex",
          busy: true,
          activeRunStartedAt: NOW,
          busyForkPolicySettings: { defaultStrategy: "yield_current_turn" },
        });
        const cmd4 = makeMessageDispatchCommand({
          threadId: forceYieldCodexHarness.sideChatThreadId,
        });
        const out4 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmd4, () =>
              forceYieldCodexHarness.dispatchInnerFor(cmd4),
            ),
        ).pipe(Effect.provide(forceYieldCodexHarness.layer));

        expect(out4.strategy).toBe("yield_fork_continue");
        expect(out4.yieldedRunId).toBe(forceYieldCodexHarness.activeRunId);
        expect(out4.resumedMainThread).toBe(true);
      }),
  );
});
