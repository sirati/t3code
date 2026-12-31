import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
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
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX } from "@t3tools/contracts/turnCompletionVerifier";
import {
  ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
  ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
  type BusyForkPolicy,
  CachePreservingForkError,
  DEFAULT_BUSY_FORK_MAX_AGE_MS,
  DEFAULT_BUSY_FORK_MAX_NEW_TOKENS,
  RESUME_AFTER_FORK_PROMPT,
  YIELD_TO_FORK_PROMPT,
} from "@t3tools/contracts/forkCacheMonitor";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ContextTransfer,
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderCapabilities,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2RunAttempt,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2ServerCommand,
  OrchestrationV2StoredEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ForkCacheMonitor from "../agentCity/ForkCacheMonitor.ts";
import { AntigravityProviderCapabilities } from "../provider/acp/AntigravityConfig.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as SideChatCacheForkService from "./SideChatCacheForkService.ts";
import { ForkAttachParentOverride } from "./ThreadForkService.ts";

class TestDispatchFailure extends Schema.TaggedError<TestDispatchFailure>()("TestDispatchFailure", {
  message: Schema.String,
}) {}

const NOW = DateTime.makeUnsafe("2026-12-23T10:30:00.000Z");
const PROJECT_ID = ProjectId.make("project:unified-cache-fork-test");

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

interface RecordedDispatch {
  readonly command: OrchestrationV2ServerCommand;
  readonly attachParentOverride: ThreadId | undefined;
}

function makeMessageDispatchCommand(input: {
  readonly threadId: ThreadId;
  readonly commandId?: string;
  readonly messageId?: string;
  readonly text?: string;
  readonly freshContext?: boolean;
}): SideChatCacheForkService.SideChatMessageDispatchCommand {
  return {
    type: "message.dispatch",
    commandId: CommandId.make(input.commandId ?? `cmd:${input.threadId}`),
    threadId: input.threadId,
    messageId: MessageId.make(input.messageId ?? `msg:${input.threadId}`),
    text: input.text ?? "What is the current status?",
    attachments: [],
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
  readonly activeRunStartedAt?: DateTime.Utc;
  readonly activeTurnTokenUsageUsed?: number;
  readonly completedTurnTokenUsageUsed?: number;
  readonly openedDuringFirstTurn?: boolean;
  readonly idleStaleSourceRun?: boolean;
  readonly sideChatAlreadyStarted?: boolean;
  readonly sideChatThreadId?: ThreadId;
  readonly sideChatIsNonSideChat?: boolean;
  readonly failForkDispatch?: boolean;
  readonly failSteerDispatch?: boolean;
  readonly failContinueSteerDispatch?: boolean;
  readonly autoCompleteYieldStatus?: OrchestrationV2Run["status"] | "never";
  readonly autoBindSideChat?: boolean;
  readonly pendingForkProviderThread?: boolean;
  readonly failBindStream?: boolean;
  readonly busyForkPolicySetting?: Partial<BusyForkPolicy>;
  readonly configOverride?: Partial<SideChatCacheForkService.SideChatCacheForkConfig>;
  readonly sqlClient?: SqlClient.SqlClient;
  readonly onSteer?: (input: {
    readonly command: Extract<OrchestrationV2ServerCommand, { readonly type: "message.dispatch" }>;
    readonly sourceRecord: MutableThreadRecord;
    readonly emitEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  }) => Effect.Effect<void>;
  readonly onForkMessageDispatched?: (input: {
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly emitEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
    readonly timeline: Array<string>;
  }) => Effect.Effect<void>;
}) {
  const driver = ProviderDriverKind.make(options.driver);
  const instanceId = ProviderInstanceId.make(options.driver);
  const sourceThreadId = ThreadId.make(`thread:${options.driver}-parent`);
  const sideChatThreadId =
    options.sideChatThreadId ?? ThreadId.make(`thread:${options.driver}-side`);
  const providerThreadId = ProviderThreadId.make(`pt:${sourceThreadId}`);
  const providerSessionId = ProviderSessionId.make(`ps:${sourceThreadId}`);
  const completedRunId = RunId.make("run:parent-1");
  const secondCompletedRunId = RunId.make("run:parent-2");
  const activeRunId = RunId.make(options.openedDuringFirstTurn ? "run:parent-1" : "run:parent-2");

  const capabilities: OrchestrationV2ProviderCapabilities =
    options.capabilities ??
    (options.driver === "codex"
      ? CodexProviderCapabilities
      : options.driver === "claudeAgent"
        ? ClaudeProviderCapabilities
        : ANTIGRAVITY_FORK_CAPABILITIES);

  const makeRunRecord = (
    id: RunId,
    ordinal: number,
    status: OrchestrationV2Run["status"],
    startedAt: DateTime.Utc = NOW,
  ): OrchestrationV2Run => ({
    id,
    threadId: sourceThreadId,
    ordinal,
    providerInstanceId: instanceId,
    providerThreadId,
    modelSelection: { instanceId, model: "test-model" },
    status,
    userMessageId: MessageId.make(`msg:parent-${ordinal}`),
    rootNodeId: NodeId.make(`node:parent-${ordinal}`),
    activeAttemptId: RunAttemptId.make(`attempt:parent-${ordinal}`),
    queuePosition: null,
    checkpointId: null,
    contextHandoffId: null,
    requestedAt: startedAt,
    startedAt,
    completedAt: status === "completed" ? NOW : null,
  });

  const activeStartedAt = options.activeRunStartedAt ?? NOW;
  const sourceRuns: Array<OrchestrationV2Run> = options.busy
    ? options.openedDuringFirstTurn
      ? [makeRunRecord(activeRunId, 1, options.activeRunStatus ?? "running", activeStartedAt)]
      : [
          makeRunRecord(completedRunId, 1, "completed"),
          makeRunRecord(activeRunId, 2, options.activeRunStatus ?? "running", activeStartedAt),
        ]
    : options.idleStaleSourceRun
      ? [
          makeRunRecord(completedRunId, 1, "completed"),
          makeRunRecord(secondCompletedRunId, 2, "completed"),
        ]
      : [makeRunRecord(completedRunId, 1, "completed")];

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
    const isCurrentActive = options.busy && run.id === activeRunId;
    const turnStatus =
      run.status === "completed"
        ? "completed"
        : run.status === "starting" || run.status === "preparing"
          ? "pending"
          : "running";
    const usedTokens = isCurrentActive
      ? options.activeTurnTokenUsageUsed
      : options.completedTurnTokenUsageUsed;
    return {
      id: ProviderTurnId.make(`pturn:${run.id}`),
      providerThreadId,
      nodeId: run.rootNodeId!,
      runAttemptId: run.activeAttemptId!,
      nativeTurnRef: { driver, nativeId: `native-turn-${run.ordinal}`, strength: "strong" },
      ordinal: run.ordinal,
      status: turnStatus,
      startedAt: run.startedAt ?? NOW,
      completedAt: run.status === "completed" ? NOW : null,
      ...(usedTokens === undefined
        ? {}
        : {
            tokenUsage: {
              usedTokens,
              updatedAt: "2026-12-23T10:30:00.000Z",
            },
          }),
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
    messages: [],
    turnItems: [],
    contextTransfers: [],
    runtimeRequests: [],
  };

  const hasInitialSourceRun = !(options.openedDuringFirstTurn ?? false);
  const pendingTransfer: OrchestrationV2ContextTransfer = {
    id: ContextTransferId.make(`transfer:${sideChatThreadId}`),
    type: "fork",
    sourceThreadId,
    targetThreadId: sideChatThreadId,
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
    status: options.sideChatAlreadyStarted ? "consumed" : "pending",
    resolution: options.sideChatAlreadyStarted
      ? {
          strategy: "native_fork",
          providerThreadRef: {
            driver,
            nativeId: `native-fork:${sideChatThreadId}`,
            strength: "strong",
          },
        }
      : null,
    createdBy: "user",
    error: null,
    createdAt: NOW,
    updatedAt: NOW,
    consumedAt: options.sideChatAlreadyStarted ? NOW : null,
  };

  const sideChatRecord: MutableThreadRecord = {
    thread: {
      ...baseThreadFields,
      id: sideChatThreadId,
      title: options.sideChatIsNonSideChat ? "Regular thread" : "Side chat",
      activeProviderThreadId: options.sideChatAlreadyStarted
        ? ProviderThreadId.make(`pt:${sideChatThreadId}`)
        : null,
      lineage: options.sideChatIsNonSideChat
        ? {
            parentThreadId: null,
            relationshipToParent: null,
            rootThreadId: sideChatThreadId,
          }
        : {
            parentThreadId: sourceThreadId,
            relationshipToParent: "fork",
            rootThreadId: sourceThreadId,
            sideChat: true,
          },
      forkedFrom:
        options.sideChatIsNonSideChat || !hasInitialSourceRun
          ? null
          : { type: "run", threadId: sourceThreadId, runId: completedRunId },
    },
    runs: options.sideChatAlreadyStarted
      ? [
          {
            ...makeRunRecord(RunId.make(`run:${sideChatThreadId}:1`), 1, "completed"),
            threadId: sideChatThreadId,
          },
        ]
      : [],
    attempts: [],
    providerThreads: [],
    providerTurns: [],
    providerSessions: [],
    messages: [],
    turnItems: [],
    contextTransfers: options.sideChatIsNonSideChat ? [] : [pendingTransfer],
    runtimeRequests: [],
  };

  const recordsByThread = new Map<ThreadId, MutableThreadRecord>([
    [sourceThreadId, sourceRecord],
    [sideChatThreadId, sideChatRecord],
  ]);

  const dispatchedCommands: Array<RecordedDispatch> = [];
  const timeline: Array<string> = [];
  const registeredForks: Array<ForkCacheMonitor.RegisterForkInput> = [];
  const inheritedWorkspaceCalls: Array<{
    readonly sourceThreadId: ThreadId | null | undefined;
    readonly targetThreadId: ThreadId;
  }> = [];
  const storedEvents: Array<OrchestrationV2StoredEvent> = [];
  const pinStore = makeCliproxyAccountPinStore();
  let sequence = 0;
  let runCounter = 100;

  return Effect.gen(function* () {
    const pubsub = yield* PubSub.unbounded<OrchestrationV2StoredEvent>();

    const applyEvent = (event: OrchestrationV2DomainEvent) => {
      const record = recordsByThread.get(event.threadId);
      if (record === undefined) return;
      if (event.type === "context-transfer.created" || event.type === "context-transfer.updated") {
        const idx = record.contextTransfers.findIndex((t) => t.id === event.payload.id);
        if (idx >= 0) record.contextTransfers[idx] = event.payload;
        else record.contextTransfers.push(event.payload);
      } else if (event.type === "thread.metadata-updated") {
        record.thread = event.payload;
      } else if (event.type === "run.created" || event.type === "run.updated") {
        const idx = record.runs.findIndex((r) => r.id === event.payload.id);
        if (idx >= 0) record.runs[idx] = event.payload;
        else record.runs.push(event.payload);
      } else if (event.type === "provider-thread.updated") {
        const idx = record.providerThreads.findIndex((pt) => pt.id === event.payload.id);
        if (idx >= 0) record.providerThreads[idx] = event.payload;
        else record.providerThreads.push(event.payload);
      }
    };

    const emitEvent = (event: OrchestrationV2DomainEvent) =>
      Effect.gen(function* () {
        sequence += 1;
        applyEvent(event);
        const stored: OrchestrationV2StoredEvent = { sequence, commandId: null, event };
        storedEvents.push(stored);
        yield* PubSub.publish(pubsub, stored);
      });

    const eventSinkStub = {
      write: (input: { readonly events: ReadonlyArray<OrchestrationV2DomainEvent> }) =>
        Effect.gen(function* () {
          const written: Array<OrchestrationV2StoredEvent> = [];
          for (const event of input.events) {
            if (event.type === "context-transfer.updated") {
              timeline.push(`reanchor:${event.payload.sourcePoint.runId ?? "none"}`);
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
      getThreadEventSequence: () => Effect.succeed(sequence),
      streamStoredEventsFrom: (input?: {
        readonly threadId?: ThreadId;
        readonly afterSequence?: number;
        readonly eventType?: OrchestrationV2DomainEvent["type"];
      }) => {
        if (options.failBindStream === true && input?.threadId !== sourceThreadId) {
          return Stream.fail(new TestDispatchFailure({ message: "Simulated bind stream error" }));
        }
        const after = input?.afterSequence ?? 0;
        const matches = (stored: OrchestrationV2StoredEvent) =>
          stored.sequence > after &&
          (input?.threadId === undefined || stored.event.threadId === input.threadId) &&
          (input?.eventType === undefined || stored.event.type === input.eventType);
        return Stream.unwrap(
          Effect.map(PubSub.subscribe(pubsub), (subscription) => {
            const backlog = storedEvents.filter(matches);
            const maxBacklog = backlog.at(-1)?.sequence ?? after;
            return Stream.concat(
              Stream.fromIterable(backlog),
              Stream.fromSubscription(subscription).pipe(
                Stream.filter((stored) => stored.sequence > maxBacklog && matches(stored)),
              ),
            );
          }),
        );
      },
      dispatch: (command: OrchestrationV2ServerCommand) =>
        Effect.gen(function* () {
          const attachParentOverride = yield* ForkAttachParentOverride;
          dispatchedCommands.push({ command, attachParentOverride });
          if (command.type === "thread.fork") {
            timeline.push(`fork:${command.targetThreadId}`);
            if (options.failForkDispatch) {
              return yield* new TestDispatchFailure({ message: "Simulated fork failure" });
            }
            const targetId = command.targetThreadId;
            const transferId = ContextTransferId.make(`transfer:${targetId}`);
            const sourcePointRunId =
              command.sourcePoint.type === "run" ? command.sourcePoint.runId : completedRunId;
            const pendingForkProviderThreadId = ProviderThreadId.make(`pt:pending:${targetId}`);
            recordsByThread.set(targetId, {
              ...sourceRecord,
              thread: {
                ...sourceRecord.thread,
                id: targetId,
                title: command.title ?? "Forked",
                activeProviderThreadId:
                  options.pendingForkProviderThread === true
                    ? pendingForkProviderThreadId
                    : sourceRecord.thread.activeProviderThreadId,
                lineage: {
                  parentThreadId: attachParentOverride ?? command.sourceThreadId,
                  relationshipToParent: command.asSubagent ? "subagent" : "fork",
                  rootThreadId: sourceRecord.thread.lineage.rootThreadId,
                  ...(command.sideChat ? { sideChat: true } : {}),
                },
                forkedFrom: {
                  type: "run",
                  threadId: command.sourceThreadId,
                  runId: sourcePointRunId,
                },
              },
              ...(options.pendingForkProviderThread === true
                ? {
                    providerThreads: [
                      {
                        ...sourceRecord.providerThreads[0]!,
                        id: pendingForkProviderThreadId,
                        appThreadId: targetId,
                        nativeThreadRef: null,
                        status: "not_loaded",
                      },
                    ],
                  }
                : {}),
              runs: [],
              messages: [],
              turnItems: [],
              contextTransfers: [],
            });
            const event: OrchestrationV2DomainEvent = {
              id: EventId.make(`evt:fork:${sequence + 1}`),
              type: "context-transfer.created",
              threadId: targetId,
              providerInstanceId: instanceId,
              occurredAt: NOW,
              payload: {
                id: transferId,
                type: "fork",
                sourceThreadId: command.sourceThreadId,
                targetThreadId: targetId,
                sourcePoint: { threadId: command.sourceThreadId, runId: sourcePointRunId },
                basePoint: null,
                sourceProviderInstanceId: instanceId,
                targetProviderInstanceId: null,
                targetRunId: null,
                status: "pending",
                resolution: null,
                createdBy: command.createdBy,
                error: null,
                createdAt: NOW,
                updatedAt: NOW,
                consumedAt: null,
              },
            };
            yield* emitEvent(event);
            return { sequence, storedEvents: [storedEvents.at(-1)!] };
          }
          if (command.type === "message.dispatch") {
            const record = recordsByThread.get(command.threadId);
            if (record === undefined) {
              return yield* new TestDispatchFailure({
                message: `Unknown thread ${command.threadId}`,
              });
            }
            if (command.dispatchMode.type === "steer_active") {
              const steerTargetRunId = command.dispatchMode.targetRunId;
              const isContinueSteer = command.text === RESUME_AFTER_FORK_PROMPT;
              timeline.push(
                isContinueSteer
                  ? `continue-steer:${command.threadId}`
                  : `steer:${command.threadId}`,
              );
              if (isContinueSteer && options.failContinueSteerDispatch) {
                return yield* new TestDispatchFailure({
                  message: "Simulated continue steer failure",
                });
              }
              if (!isContinueSteer && options.failSteerDispatch) {
                return yield* new TestDispatchFailure({ message: "Simulated steer failure" });
              }
              record.messages.push({
                id: command.messageId,
                threadId: command.threadId,
                runId: steerTargetRunId,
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
              if (isContinueSteer) {
                return { sequence, storedEvents: [] };
              }
              if (options.onSteer !== undefined) {
                yield* options.onSteer({ command, sourceRecord: record, emitEvent });
              } else if (options.autoCompleteYieldStatus !== "never") {
                const targetRun = record.runs.find((run) => run.id === steerTargetRunId);
                if (targetRun !== undefined) {
                  const nextStatus = options.autoCompleteYieldStatus ?? "completed";
                  timeline.push(`yield-settled:${targetRun.id}:${nextStatus}`);
                  yield* emitEvent({
                    id: EventId.make(`evt:yield-settled:${sequence + 1}`),
                    type: "run.updated",
                    threadId: command.threadId,
                    runId: targetRun.id,
                    providerInstanceId: instanceId,
                    occurredAt: NOW,
                    payload: {
                      ...targetRun,
                      status: nextStatus,
                      completedAt: nextStatus === "completed" ? NOW : null,
                    },
                  });
                }
              }
              return { sequence, storedEvents: [] };
            }

            if (command.text === RESUME_AFTER_FORK_PROMPT) {
              timeline.push(`continue:${command.threadId}`);
            } else {
              timeline.push(`message:${command.threadId}`);
            }
            runCounter += 1;
            const runId = RunId.make(`run:sent-${runCounter}`);
            const createdRun: OrchestrationV2Run = {
              ...makeRunRecord(runId, record.runs.length + 1, "starting"),
              threadId: command.threadId,
              providerThreadId: record.thread.activeProviderThreadId,
              userMessageId: command.messageId,
            };
            record.messages.push({
              id: command.messageId,
              threadId: command.threadId,
              runId,
              nodeId: NodeId.make(`node:msg:${command.messageId}`),
              role: "user",
              text: command.text,
              attachments: [],
              streaming: false,
              createdBy: command.createdBy,
              creationSource: command.creationSource,
              createdAt: NOW,
              updatedAt: NOW,
            });
            const event: OrchestrationV2DomainEvent = {
              id: EventId.make(`evt:msg-run:${sequence + 1}`),
              type: "run.created",
              threadId: command.threadId,
              runId,
              providerInstanceId: instanceId,
              occurredAt: NOW,
              payload: createdRun,
            };
            yield* emitEvent(event);
            const createdStored = storedEvents.at(-1)!;
            if (
              command.text !== RESUME_AFTER_FORK_PROMPT &&
              command.threadId !== sourceThreadId &&
              options.onForkMessageDispatched !== undefined
            ) {
              yield* options.onForkMessageDispatched({
                threadId: command.threadId,
                runId,
                emitEvent,
                timeline,
              });
            }
            return { sequence, storedEvents: [createdStored] };
          }
          return { sequence, storedEvents: [] };
        }),
    } as unknown as Orchestrator.OrchestratorV2["Service"];

    const dispatchInnerFor = (
      command: SideChatCacheForkService.SideChatMessageDispatchCommand,
      overrides?: {
        readonly failWith?: TestDispatchFailure;
        readonly emitBind?: boolean;
      },
    ): Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, TestDispatchFailure> =>
      Effect.gen(function* () {
        timeline.push(`side-dispatch:${command.threadId}`);
        if (overrides?.failWith !== undefined) {
          return yield* overrides.failWith;
        }
        runCounter += 1;
        const sideChatRunId = RunId.make(`run:side-${runCounter}`);
        const sideChatRun: OrchestrationV2Run = {
          ...makeRunRecord(sideChatRunId, 1, "starting"),
          threadId: command.threadId,
          userMessageId: command.messageId,
        };
        yield* emitEvent({
          id: EventId.make(`evt:side-run:${sequence + 1}`),
          type: "run.created",
          threadId: command.threadId,
          runId: sideChatRunId,
          providerInstanceId: instanceId,
          occurredAt: NOW,
          payload: sideChatRun,
        });
        const createdStored = storedEvents.at(-1)!;
        if (overrides?.emitBind ?? options.autoBindSideChat ?? true) {
          timeline.push(`side-bound:${command.threadId}`);
          yield* emitEvent({
            id: EventId.make(`evt:side-bound:${sequence + 1}`),
            type: "run.updated",
            threadId: command.threadId,
            runId: sideChatRunId,
            providerInstanceId: instanceId,
            occurredAt: NOW,
            payload: { ...sideChatRun, status: "running" },
          });
        }
        return { sequence, storedEvents: [createdStored] };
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

    const workspaceProfilesStub = {
      inheritThreadWorkspaces: (input: {
        readonly sourceThreadId?: ThreadId | null;
        readonly targetThreadId: ThreadId;
      }) =>
        Effect.sync(() => {
          inheritedWorkspaceCalls.push({
            sourceThreadId: input.sourceThreadId,
            targetThreadId: input.targetThreadId,
          });
          return [];
        }),
    } as unknown as WorkspaceProfileService.WorkspaceProfileService["Service"];

    const serverSettingsStub = {
      getSettings: Effect.succeed({
        ...DEFAULT_SERVER_SETTINGS,
        busyForkPolicy: {
          ...DEFAULT_SERVER_SETTINGS.busyForkPolicy,
          ...options.busyForkPolicySetting,
        },
      }),
    } as unknown as ServerSettings.ServerSettingsService["Service"];

    const deps = Layer.mergeAll(
      Layer.succeed(Orchestrator.OrchestratorV2, orchestratorStub),
      Layer.succeed(EventSink.EventSinkV2, eventSinkStub),
      IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
      Layer.succeed(ProviderRegistry.ProviderRegistry, providerRegistryStub),
      Layer.succeed(ForkCacheMonitor.ForkCacheMonitor, monitorStub),
      Layer.succeed(WorkspaceProfileService.WorkspaceProfileService, workspaceProfilesStub),
      Layer.succeed(ServerSettings.ServerSettingsService, serverSettingsStub),
      Layer.succeed(CliproxyAccountPinStore, pinStore),
      Layer.succeed(
        SideChatCacheForkService.SideChatCacheForkConfigOverride,
        options.configOverride,
      ),
      NodeCrypto.layer,
      ...(options.sqlClient === undefined
        ? []
        : [Layer.succeed(SqlClient.SqlClient, options.sqlClient)]),
    );

    const makeLayer = (overrideSqlClient?: SqlClient.SqlClient) =>
      SideChatCacheForkService.layer.pipe(
        Layer.provide(
          overrideSqlClient === undefined
            ? deps
            : Layer.merge(deps, Layer.succeed(SqlClient.SqlClient, overrideSqlClient)),
        ),
      );

    const layer = makeLayer();

    return {
      layer,
      makeLayer,
      sourceThreadId,
      sideChatThreadId,
      completedRunId,
      secondCompletedRunId,
      activeRunId,
      sourceRecord,
      sideChatRecord,
      recordsByThread,
      dispatchedCommands,
      timeline,
      registeredForks,
      inheritedWorkspaceCalls,
      pinStore,
      emitEvent,
      dispatchInnerFor,
    };
  });
}

describe("SideChatCacheForkService (unified cache-preserving fork)", () => {
  it("decideBusyForkExecutionRoute enforces strategies and freshness thresholds across Antigravity, Claude, and Codex", () => {
    const policy = {
      maxNewTokensForDirectFork: DEFAULT_BUSY_FORK_MAX_NEW_TOKENS,
      maxActiveTurnAgeMsForDirectFork: DEFAULT_BUSY_FORK_MAX_AGE_MS,
    };

    // Idle always forks directly regardless of driver/strategy.
    for (const driver of ["antigravity", "claudeAgent", "codex"] as const) {
      expect(
        SideChatCacheForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: driver !== "antigravity",
          sourceBusy: false,
          strategy: "yield_current_turn",
          policy,
          activeTurnAgeMs: 60 * 60 * 1000,
          estimatedNewTokens: 50_000,
        }),
      ).toBe("direct_idle");
    }

    // Claude & Codex under auto: direct when fresh (<4k tokens AND <20m), yield once stale/heavy.
    for (const driver of ["claudeAgent", "codex"] as const) {
      expect(
        SideChatCacheForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "auto",
          policy,
          activeTurnAgeMs: 5 * 60 * 1000,
          estimatedNewTokens: 1_500,
        }),
      ).toBe("direct_busy");

      expect(
        SideChatCacheForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "auto",
          policy,
          activeTurnAgeMs: 5 * 60 * 1000,
          estimatedNewTokens: 4_000,
        }),
      ).toBe("yield_then_fork");

      expect(
        SideChatCacheForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "auto",
          policy,
          activeTurnAgeMs: 20 * 60 * 1000,
          estimatedNewTokens: 100,
        }),
      ).toBe("yield_then_fork");

      expect(
        SideChatCacheForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "last_completed_turn",
          policy,
          activeTurnAgeMs: 60 * 60 * 1000,
          estimatedNewTokens: 50_000,
        }),
      ).toBe("direct_busy");

      expect(
        SideChatCacheForkService.decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning: true,
          sourceBusy: true,
          strategy: "yield_current_turn",
          policy,
          activeTurnAgeMs: 1_000,
          estimatedNewTokens: 10,
        }),
      ).toBe("yield_then_fork");
    }

    // Antigravity (no mid-turn native fork): yields by default; portable fallback only when opted in.
    expect(
      SideChatCacheForkService.decideBusyForkExecutionRoute({
        providerDriver: "antigravity",
        canForkWhileSourceRunning: false,
        sourceBusy: true,
        strategy: "auto",
        policy,
      }),
    ).toBe("yield_then_fork");
    expect(
      SideChatCacheForkService.decideBusyForkExecutionRoute({
        providerDriver: "antigravity",
        canForkWhileSourceRunning: false,
        sourceBusy: true,
        strategy: "last_completed_turn",
        policy,
        allowPortableFallback: false,
      }),
    ).toBe("yield_then_fork");
    expect(
      SideChatCacheForkService.decideBusyForkExecutionRoute({
        providerDriver: "antigravity",
        canForkWhileSourceRunning: false,
        sourceBusy: true,
        strategy: "last_completed_turn",
        policy,
        allowPortableFallback: true,
      }),
    ).toBe("direct_busy_portable_fallback");

    expect(
      SideChatCacheForkService.resolveCanForkWhileSourceRunning({
        driver: "codex",
        capabilities: CodexProviderCapabilities,
        hasNativeTurnBoundary: true,
        hasForkableSourceRun: true,
      }),
    ).toBe(true);
    expect(
      SideChatCacheForkService.resolveCanForkWhileSourceRunning({
        driver: "claudeAgent",
        capabilities: ClaudeProviderCapabilities,
        hasNativeTurnBoundary: false,
        hasForkableSourceRun: true,
      }),
    ).toBe(true);
    expect(
      SideChatCacheForkService.resolveCanForkWhileSourceRunning({
        driver: "antigravity",
        capabilities: ANTIGRAVITY_FORK_CAPABILITIES,
        hasNativeTurnBoundary: true,
        hasForkableSourceRun: true,
      }),
    ).toBe(false);
  });

  it("estimateActiveTurnNewTokens uses live providerTurn tokenUsage delta and falls back to turn-item text", () => {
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

    expect(
      SideChatCacheForkService.estimateActiveTurnNewTokens(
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
      ),
    ).toBe(6_500);

    const assistantMsgId = MessageId.make("msg:assistant-2");
    const turnItems: Array<OrchestrationV2TurnItem> = [
      {
        id: TurnItemId.make("item:1"),
        threadId,
        runId: run2.id,
        nodeId: NodeId.make("node:2"),
        providerThreadId: ptId,
        providerTurnId: ProviderTurnId.make("pturn:2"),
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        title: null,
        startedAt: NOW,
        completedAt: NOW,
        updatedAt: NOW,
        type: "assistant_message",
        messageId: assistantMsgId,
        text: "a".repeat(400),
        streaming: false,
      },
      {
        id: TurnItemId.make("item:2"),
        threadId,
        runId: run2.id,
        nodeId: NodeId.make("node:2"),
        providerThreadId: ptId,
        providerTurnId: ProviderTurnId.make("pturn:2"),
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 2,
        status: "completed",
        title: null,
        startedAt: NOW,
        completedAt: NOW,
        updatedAt: NOW,
        type: "command_execution",
        input: "pnpm test",
        output: "x".repeat(1_591),
      },
    ];
    expect(
      SideChatCacheForkService.estimateActiveTurnNewTokens(
        {
          runs: [run1, run2],
          providerTurns: [],
          turnItems,
          messages: [
            { id: assistantMsgId, runId: run2.id, text: "a".repeat(400) },
            { id: MessageId.make("msg:2"), runId: run2.id, text: "u".repeat(40) },
          ],
        },
        run2,
      ),
    ).toBe(Math.ceil((400 + 9 + 1_591 + 40) / 4));
  });

  it.effect(
    "evaluateSideChatCacheForkNeed classifies busy/idle Antigravity, Claude, Codex, and guardrails",
    () =>
      Effect.gen(function* () {
        const busyAgy = yield* makeHarness({ driver: "antigravity", busy: true });
        const agyEval = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
          thread: busyAgy.sideChatRecord.thread,
          targetRuns: busyAgy.sideChatRecord.runs,
          contextTransfers: busyAgy.sideChatRecord.contextTransfers,
          targetModelSelection: busyAgy.sideChatRecord.thread.modelSelection,
          sourceThread: busyAgy.sourceRecord.thread,
          sourceRuns: busyAgy.sourceRecord.runs,
          sourceProviderThreads: busyAgy.sourceRecord.providerThreads,
          sourceProviderTurns: busyAgy.sourceRecord.providerTurns,
          sourceAttempts: busyAgy.sourceRecord.attempts,
          sourceProviderSessions: busyAgy.sourceRecord.providerSessions,
          sourceDriver: ProviderDriverKind.make("antigravity"),
        });
        expect(agyEval.action).toBe("yield_and_fork");

        const pendingApprovalEval = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
          thread: busyAgy.sideChatRecord.thread,
          targetRuns: busyAgy.sideChatRecord.runs,
          contextTransfers: busyAgy.sideChatRecord.contextTransfers,
          targetModelSelection: busyAgy.sideChatRecord.thread.modelSelection,
          sourceThread: busyAgy.sourceRecord.thread,
          sourceRuns: busyAgy.sourceRecord.runs,
          sourceProviderThreads: busyAgy.sourceRecord.providerThreads,
          sourceProviderTurns: busyAgy.sourceRecord.providerTurns,
          sourceAttempts: busyAgy.sourceRecord.attempts,
          sourceProviderSessions: busyAgy.sourceRecord.providerSessions,
          sourceRuntimeRequests: [{ status: "pending" }],
          sourceDriver: ProviderDriverKind.make("antigravity"),
        });
        expect(pendingApprovalEval).toEqual({
          action: "passthrough",
          reason: "parent_pending_runtime_request",
        });

        const busyClaude = yield* makeHarness({ driver: "claudeAgent", busy: true });
        const freshClaude = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
          thread: busyClaude.sideChatRecord.thread,
          targetRuns: busyClaude.sideChatRecord.runs,
          contextTransfers: busyClaude.sideChatRecord.contextTransfers,
          targetModelSelection: busyClaude.sideChatRecord.thread.modelSelection,
          sourceThread: busyClaude.sourceRecord.thread,
          sourceRuns: busyClaude.sourceRecord.runs,
          sourceProviderThreads: busyClaude.sourceRecord.providerThreads,
          sourceProviderTurns: busyClaude.sourceRecord.providerTurns,
          sourceAttempts: busyClaude.sourceRecord.attempts,
          sourceProviderSessions: busyClaude.sourceRecord.providerSessions,
          sourceDriver: ProviderDriverKind.make("claudeAgent"),
          activeTurnAgeMs: 60_000,
          estimatedNewTokens: 500,
        });
        expect(freshClaude).toEqual({ action: "passthrough", reason: "busy_native_supported" });

        const heavyClaude = SideChatCacheForkService.evaluateSideChatCacheForkNeed({
          thread: busyClaude.sideChatRecord.thread,
          targetRuns: busyClaude.sideChatRecord.runs,
          contextTransfers: busyClaude.sideChatRecord.contextTransfers,
          targetModelSelection: busyClaude.sideChatRecord.thread.modelSelection,
          sourceThread: busyClaude.sourceRecord.thread,
          sourceRuns: busyClaude.sourceRecord.runs,
          sourceProviderThreads: busyClaude.sourceRecord.providerThreads,
          sourceProviderTurns: busyClaude.sourceRecord.providerTurns,
          sourceAttempts: busyClaude.sourceRecord.attempts,
          sourceProviderSessions: busyClaude.sourceRecord.providerSessions,
          sourceDriver: ProviderDriverKind.make("claudeAgent"),
          activeTurnAgeMs: 60_000,
          estimatedNewTokens: 8_000,
        });
        expect(heavyClaude.action).toBe("yield_and_fork");
      }),
  );

  it.effect(
    "forkPreservingCache forks idle threads directly with soft CLIProxy account affinity and monitor registration",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({ driver: "antigravity", busy: false });
        harness.pinStore.registerAccountResolver(
          harness.sourceThreadId,
          Effect.succeed("acct-parent@example.com"),
        );

        const result = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              forkKind: "verifier",
              asSubagent: true,
              initialPrompt: "Verify turn completion.",
            }),
        ).pipe(Effect.provide(harness.layer));

        expect(result.strategy).toBe("idle_direct");
        expect(result.sourceWasBusy).toBe(false);
        expect(result.yieldedRunId).toBeNull();
        expect(result.resumedMainThread).toBe(false);
        expect(result.continueSkippedReason).toBe("not_yielded");
        expect(result.preferredAccount).toBe("acct-parent@example.com");
        expect(harness.pinStore.getPinnedAccount(result.targetThreadId)).toBe(
          "acct-parent@example.com",
        );
        expect(harness.registeredForks).toHaveLength(1);
        expect(harness.registeredForks[0]).toMatchObject({
          forkThreadId: result.targetThreadId,
          parentThreadId: harness.sourceThreadId,
          forkKind: "verifier",
          preferredAccount: "acct-parent@example.com",
        });
      }),
  );

  it.effect(
    "forkPreservingCache yields busy Antigravity parent, forks at yielded run, starts initialPrompt, and sends 'continue' in strict order",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({ driver: "antigravity", busy: true });
        harness.pinStore.recordBoundAccount(harness.sourceThreadId, "acct-agy@example.com");
        const targetThreadId = ThreadId.make("thread:agy-yield-fork");

        const result = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              targetThreadId,
              forkKind: "escalate",
              asSubagent: true,
              initialPrompt: "Handle incoming task.",
            }),
        ).pipe(Effect.provide(harness.layer));

        expect(result.strategy).toBe("antigravity_yield_fork_continue");
        expect(result.sourceWasBusy).toBe(true);
        expect(result.yieldedRunId).toBe(harness.activeRunId);
        expect(result.resumedMainThread).toBe(true);
        expect(result.continueSkippedReason).toBeNull();
        expect(result.preferredAccount).toBe("acct-agy@example.com");
        expect(harness.pinStore.getPinnedAccount(targetThreadId)).toBe("acct-agy@example.com");

        expect(harness.timeline).toEqual([
          `steer:${harness.sourceThreadId}`,
          `yield-settled:${harness.activeRunId}:completed`,
          `fork:${targetThreadId}`,
          `message:${targetThreadId}`,
          `continue:${harness.sourceThreadId}`,
        ]);

        const steerCmd = harness.dispatchedCommands.find(
          ({ command }) =>
            command.type === "message.dispatch" && command.dispatchMode.type === "steer_active",
        );
        expect(steerCmd?.command).toMatchObject({
          type: "message.dispatch",
          threadId: harness.sourceThreadId,
          text: ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
        });

        const continueCmd = harness.dispatchedCommands.find(
          ({ command }) =>
            command.type === "message.dispatch" &&
            command.threadId === harness.sourceThreadId &&
            command.text === ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
        );
        expect(continueCmd).toBeDefined();
      }),
  );

  it.effect(
    "forkPreservingCache forks busy Claude/Codex directly under threshold and yields when over threshold or explicit yield_current_turn",
    () =>
      Effect.gen(function* () {
        // Under threshold (500 tokens, 0ms age) -> direct busy fork, zero parent steer.
        const freshClaude = yield* makeHarness({
          driver: "claudeAgent",
          busy: true,
          completedTurnTokenUsageUsed: 20_000,
          activeTurnTokenUsageUsed: 20_500,
          activeRunStartedAt: NOW,
        });
        const freshOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: freshClaude.sourceThreadId,
              forkKind: "fork",
            }),
        ).pipe(Effect.provide(freshClaude.layer));
        expect(freshOut.strategy).toBe("busy_native_direct");
        expect(freshOut.yieldedRunId).toBeNull();
        expect(freshOut.resumedMainThread).toBe(false);

        // Over token threshold (6_500 new tokens >= 4_000) -> yield_fork_continue!
        const heavyClaude = yield* makeHarness({
          driver: "claudeAgent",
          busy: true,
          completedTurnTokenUsageUsed: 20_000,
          activeTurnTokenUsageUsed: 26_500,
        });
        const heavyOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: heavyClaude.sourceThreadId,
              forkKind: "fork",
            }),
        ).pipe(Effect.provide(heavyClaude.layer));
        expect(heavyOut.strategy).toBe("yield_fork_continue");
        expect(heavyOut.yieldedRunId).toBe(heavyClaude.activeRunId);
        expect(heavyOut.resumedMainThread).toBe(true);

        // Explicit yield_current_turn on fresh Codex -> yield_fork_continue!
        const codexYield = yield* makeHarness({
          driver: "codex",
          busy: true,
          completedTurnTokenUsageUsed: 10_000,
          activeTurnTokenUsageUsed: 10_100,
        });
        const codexOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: codexYield.sourceThreadId,
              forkKind: "fork",
              busyForkStrategy: "yield_current_turn",
            }),
        ).pipe(Effect.provide(codexYield.layer));
        expect(codexOut.strategy).toBe("yield_fork_continue");
        expect(codexOut.resumedMainThread).toBe(true);
      }),
  );

  it.effect(
    "forkPreservingCache skips 'continue' on override, supports timeout fallback, aborts on interrupt, and still resumes parent if fork dispatch fails",
    () =>
      Effect.gen(function* () {
        // 1. Overriding user steer during yield -> skip 'continue'
        const overrideHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onSteer: ({ sourceRecord, emitEvent }) =>
            Effect.gen(function* () {
              sourceRecord.messages.push({
                id: MessageId.make("msg:user-override"),
                threadId: sourceRecord.thread.id,
                runId: sourceRecord.runs.at(-1)!.id,
                nodeId: NodeId.make("node:user-override"),
                role: "user",
                text: "Actually stop and do X instead",
                attachments: [],
                streaming: false,
                createdBy: "user",
                creationSource: "web",
                createdAt: NOW,
                updatedAt: NOW,
              });
              const active = sourceRecord.runs.at(-1)!;
              yield* emitEvent({
                id: EventId.make("evt:override-done"),
                type: "run.updated",
                threadId: sourceRecord.thread.id,
                runId: active.id,
                providerInstanceId: active.providerInstanceId,
                occurredAt: NOW,
                payload: { ...active, status: "completed", completedAt: NOW },
              });
            }),
        });
        const overrideOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: overrideHarness.sourceThreadId }),
        ).pipe(Effect.provide(overrideHarness.layer));
        expect(overrideOut.strategy).toBe("antigravity_yield_fork_override_detected");
        expect(overrideOut.resumedMainThread).toBe(false);
        expect(overrideOut.continueSkippedReason).toBe("override_steer_received");

        // 2. Yield timeout with fallbackOnYieldTimeout -> falls back AND resumes parent via steer_or_queue
        const timeoutHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoCompleteYieldStatus: "never",
          configOverride: { yieldTimeoutMs: 50 },
        });
        const timeoutFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: timeoutHarness.sourceThreadId,
              yieldTimeoutMs: 50,
              fallbackOnYieldTimeout: true,
            }),
        ).pipe(Effect.provide(timeoutHarness.layer), Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("100 millis");
        const timeoutOut = yield* Fiber.join(timeoutFiber);
        expect(timeoutOut.strategy).toBe("antigravity_yield_timeout_fallback");
        expect(timeoutOut.resumedMainThread).toBe(true);
        expect(timeoutOut.continueSkippedReason).toBeNull();
        expect(timeoutHarness.timeline).toContain(
          `continue-steer:${timeoutHarness.sourceThreadId}`,
        );

        // 3. Yield interrupted by user -> aborts fork and skips 'continue'
        const interruptHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoCompleteYieldStatus: "interrupted",
        });
        const interruptErr = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: interruptHarness.sourceThreadId }),
        ).pipe(Effect.provide(interruptHarness.layer), Effect.flip);
        expect(interruptErr).toBeInstanceOf(CachePreservingForkError);
        expect(interruptErr.code).toBe("yield_interrupted");
        expect(interruptHarness.timeline.some((entry) => entry.startsWith("continue:"))).toBe(
          false,
        );

        // 4. Fork dispatch fails AFTER yield -> rolls back pin AND still sends 'continue'
        const failAfterYield = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          failForkDispatch: true,
        });
        const failedTarget = ThreadId.make("thread:fail-after-yield");
        failAfterYield.pinStore.recordBoundAccount(
          failAfterYield.sourceThreadId,
          "acct-fail@example.com",
        );
        const failErr = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: failAfterYield.sourceThreadId,
              targetThreadId: failedTarget,
            }),
        ).pipe(Effect.provide(failAfterYield.layer), Effect.flip);
        expect(failErr.code).toBe("fork_failed");
        expect(failAfterYield.pinStore.getPinnedAccount(failedTarget)).toBeUndefined();
        expect(failAfterYield.timeline).toContain(`continue:${failAfterYield.sourceThreadId}`);
      }),
  );

  it.effect(
    "forkPreservingCache forwards attachParentThreadId via ForkAttachParentOverride and inherits workspace affinity only for listed forks",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({ driver: "claudeAgent", busy: false });
        const postboxBaseId = ThreadId.make("postbox-base:owner");
        const listedTarget = ThreadId.make("thread:listed-fork");
        const sideChatTarget = ThreadId.make("thread:sidechat-fork");
        const escalationTarget = ThreadId.make("postbox-escalation:1");

        yield* Effect.flatMap(SideChatCacheForkService.SideChatCacheForkService, (svc) =>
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
            yield* svc.forkPreservingCache({
              threadId: harness.sourceThreadId,
              targetThreadId: escalationTarget,
              forkKind: "escalate",
              asSubagent: true,
              attachParentThreadId: postboxBaseId,
            });
          }),
        ).pipe(Effect.provide(harness.layer));

        expect(harness.inheritedWorkspaceCalls).toEqual([
          { sourceThreadId: harness.sourceThreadId, targetThreadId: listedTarget },
        ]);
        const escalationDispatch = harness.dispatchedCommands.find(
          ({ command }) =>
            command.type === "thread.fork" && command.targetThreadId === escalationTarget,
        );
        expect(escalationDispatch?.attachParentOverride).toBe(postboxBaseId);
        expect(harness.recordsByThread.get(escalationTarget)?.thread.lineage).toEqual({
          parentThreadId: postboxBaseId,
          relationshipToParent: "subagent",
          rootThreadId: harness.sourceThreadId,
        });
      }),
  );

  it.effect(
    "dispatchMessageWithOutcome yields busy Antigravity /side, re-anchors, waits for native bind, and resumes parent in strict order",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          openedDuringFirstTurn: true,
        });
        harness.pinStore.recordBoundAccount(harness.sourceThreadId, "acct-side-agy@example.com");
        const cmd = makeMessageDispatchCommand({ threadId: harness.sideChatThreadId });

        const out = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.dispatchMessageWithOutcome(cmd, () => harness.dispatchInnerFor(cmd)),
        ).pipe(Effect.provide(harness.layer));

        expect(out.strategy).toBe("antigravity_yield_fork_continue");
        expect(out.preferredAccount).toBe("acct-side-agy@example.com");
        expect(out.yieldedRunId).toBe(harness.activeRunId);
        expect(out.reanchoredSourceRunId).toBe(harness.activeRunId);
        expect(out.waitedForNativeBind).toBe(true);
        expect(out.nativeBindTimedOut).toBe(false);
        expect(out.resumedMainThread).toBe(true);
        expect(out.continueSkippedReason).toBeNull();
        expect(harness.pinStore.getPinnedAccount(harness.sideChatThreadId)).toBe(
          "acct-side-agy@example.com",
        );

        // Strict ordering: steer -> yield settled -> re-anchor -> side dispatch -> native bind -> continue
        expect(harness.timeline).toEqual([
          `steer:${harness.sourceThreadId}`,
          `yield-settled:${harness.activeRunId}:completed`,
          `reanchor:${harness.activeRunId}`,
          `side-dispatch:${harness.sideChatThreadId}`,
          `side-bound:${harness.sideChatThreadId}`,
          `continue:${harness.sourceThreadId}`,
        ]);
      }),
  );

  it.effect(
    "dispatchMessageWithOutcome handles idle stale re-anchor, busy Claude/Codex passthrough vs heavy yield via settings, and steer start retries",
    () =>
      Effect.gen(function* () {
        // 1. Idle Antigravity /side draft with stale sourceRun -> re-anchors to latest completed run
        const staleIdle = yield* makeHarness({
          driver: "antigravity",
          busy: false,
          idleStaleSourceRun: true,
        });
        staleIdle.pinStore.pinThreadAccount(staleIdle.sourceThreadId, "acct-inherited@example.com");
        const cmdIdle = makeMessageDispatchCommand({ threadId: staleIdle.sideChatThreadId });
        const outIdle = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmdIdle, () => staleIdle.dispatchInnerFor(cmdIdle)),
        ).pipe(Effect.provide(staleIdle.layer));
        expect(outIdle.strategy).toBe("direct_affinity_only");
        expect(outIdle.reanchoredSourceRunId).toBe(staleIdle.secondCompletedRunId);
        expect(staleIdle.dispatchedCommands).toHaveLength(0);

        // 2. Busy Claude under threshold -> passthrough
        const freshClaude = yield* makeHarness({
          driver: "claudeAgent",
          busy: true,
          completedTurnTokenUsageUsed: 20_000,
          activeTurnTokenUsageUsed: 20_500,
        });
        const cmdFresh = makeMessageDispatchCommand({ threadId: freshClaude.sideChatThreadId });
        const outFresh = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmdFresh, () => freshClaude.dispatchInnerFor(cmdFresh)),
        ).pipe(Effect.provide(freshClaude.layer));
        expect(outFresh.strategy).toBe("passthrough");
        expect(outFresh.skipReason).toBe("busy_native_supported");

        // 3. Busy Codex over ServerSettings busyForkPolicy threshold -> yields & continues
        const heavyCodex = yield* makeHarness({
          driver: "codex",
          busy: true,
          completedTurnTokenUsageUsed: 20_000,
          activeTurnTokenUsageUsed: 23_000,
          busyForkPolicySetting: { defaultStrategy: "auto", maxNewTokensForDirectFork: 2_000 },
        });
        const cmdHeavy = makeMessageDispatchCommand({ threadId: heavyCodex.sideChatThreadId });
        const outHeavy = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmdHeavy, () => heavyCodex.dispatchInnerFor(cmdHeavy)),
        ).pipe(Effect.provide(heavyCodex.layer));
        expect(outHeavy.strategy).toBe("yield_fork_continue");
        expect(outHeavy.resumedMainThread).toBe(true);

        // 4. Steer retry when active run starts as 'starting' and transitions to 'running'
        const startingHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          activeRunStatus: "starting",
          configOverride: { steerRetryDelayMs: 10, maxSteerStartRetries: 3 },
        });
        const cmdRetry = makeMessageDispatchCommand({ threadId: startingHarness.sideChatThreadId });
        const retryFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(cmdRetry, () =>
              startingHarness.dispatchInnerFor(cmdRetry),
            ),
        ).pipe(Effect.provide(startingHarness.layer), Effect.forkChild({ startImmediately: true }));

        yield* TestClock.adjust("5 millis");
        const runIdx = startingHarness.sourceRecord.runs.findIndex(
          (run) => run.id === startingHarness.activeRunId,
        );
        const activeRun = startingHarness.sourceRecord.runs[runIdx]!;
        const turnIdx = startingHarness.sourceRecord.providerTurns.findIndex(
          (turn) => turn.runAttemptId === activeRun.activeAttemptId,
        );
        startingHarness.sourceRecord.runs[runIdx] = { ...activeRun, status: "running" };
        startingHarness.sourceRecord.providerTurns[turnIdx] = {
          ...startingHarness.sourceRecord.providerTurns[turnIdx]!,
          status: "running",
        };
        yield* TestClock.adjust("20 millis");
        const retryOut = yield* Fiber.join(retryFiber);
        expect(retryOut.strategy).toBe("antigravity_yield_fork_continue");
        expect(retryOut.resumedMainThread).toBe(true);
      }),
  );

  it.effect(
    "dispatchMessageWithOutcome serializes concurrent /side dispatches on the same parent, waits for waiting parent, and handles non-side/Turn2+/verifier/errors",
    () =>
      Effect.gen(function* () {
        // 1. Concurrent /side + forkPreservingCache on same parent serialize via shared yieldLocks
        const firstSteerHit = yield* Deferred.make<void>();
        const releaseFirstYield = yield* Deferred.make<void>();
        let steerCount = 0;
        const concurrentHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onSteer: ({ sourceRecord, emitEvent }) =>
            Effect.gen(function* () {
              steerCount += 1;
              if (steerCount === 1) {
                yield* Deferred.succeed(firstSteerHit, undefined);
                yield* Effect.forkDetach(
                  Effect.gen(function* () {
                    yield* Deferred.await(releaseFirstYield);
                    const active = sourceRecord.runs.at(-1)!;
                    yield* emitEvent({
                      id: EventId.make("evt:concurrent-yield-done"),
                      type: "run.updated",
                      threadId: sourceRecord.thread.id,
                      runId: active.id,
                      providerInstanceId: active.providerInstanceId,
                      occurredAt: NOW,
                      payload: { ...active, status: "completed", completedAt: NOW },
                    });
                  }),
                );
              }
            }),
        });
        const sideCmd = makeMessageDispatchCommand({
          threadId: concurrentHarness.sideChatThreadId,
        });
        const fiber1 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(sideCmd, () =>
              concurrentHarness.dispatchInnerFor(sideCmd),
            ),
        ).pipe(
          Effect.provide(concurrentHarness.layer),
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(firstSteerHit);
        // Second concurrent forkPreservingCache waits for yieldLock instead of double-steering.
        const fiber2 = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: concurrentHarness.sourceThreadId,
              targetThreadId: ThreadId.make("thread:concurrent-fork-2"),
              busyForkStrategy: "last_completed_turn",
              allowPortableFallback: true,
            }),
        ).pipe(
          Effect.provide(concurrentHarness.layer),
          Effect.forkChild({ startImmediately: true }),
        );
        expect(steerCount).toBe(1);
        yield* Deferred.succeed(releaseFirstYield, undefined);
        const [out1, out2] = yield* Effect.all([Fiber.join(fiber1), Fiber.join(fiber2)]);
        expect(out1.strategy).toBe("antigravity_yield_fork_continue");
        expect(out2.strategy).toBe("busy_portable_fallback");
        expect(steerCount).toBe(1);

        // 2. Waiting parent -> read-only settle & re-anchor
        const waitingHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          activeRunStatus: "waiting",
          configOverride: { yieldTimeoutMs: 500 },
        });
        const waitCmd = makeMessageDispatchCommand({ threadId: waitingHarness.sideChatThreadId });
        const waitFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(waitCmd, () => waitingHarness.dispatchInnerFor(waitCmd)),
        ).pipe(Effect.provide(waitingHarness.layer), Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("10 millis");
        const active = waitingHarness.sourceRecord.runs.find(
          (run) => run.id === waitingHarness.activeRunId,
        )!;
        yield* waitingHarness.emitEvent({
          id: EventId.make("evt:side-waiting-completed"),
          type: "run.updated",
          threadId: waitingHarness.sourceThreadId,
          runId: active.id,
          providerInstanceId: active.providerInstanceId,
          occurredAt: NOW,
          payload: { ...active, status: "completed", completedAt: NOW },
        });
        const waitOut = yield* Fiber.join(waitFiber);
        expect(waitOut.strategy).toBe("settling_parent_reanchor");
        expect(waitOut.reanchoredSourceRunId).toBe(waitingHarness.activeRunId);
        expect(waitOut.resumedMainThread).toBe(false);

        // 3. Non-side-chat, Turn 2+, verifier -> passthrough
        const nonSide = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          sideChatIsNonSideChat: true,
        });
        const nonSideCmd = makeMessageDispatchCommand({ threadId: nonSide.sideChatThreadId });
        expect(
          (yield* Effect.flatMap(SideChatCacheForkService.SideChatCacheForkService, (svc) =>
            svc.dispatchMessageWithOutcome(nonSideCmd, () => nonSide.dispatchInnerFor(nonSideCmd)),
          ).pipe(Effect.provide(nonSide.layer))).skipReason,
        ).toBe("not_side_chat");

        const turn2 = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          sideChatAlreadyStarted: true,
        });
        const turn2Cmd = makeMessageDispatchCommand({ threadId: turn2.sideChatThreadId });
        expect(
          (yield* Effect.flatMap(SideChatCacheForkService.SideChatCacheForkService, (svc) =>
            svc.dispatchMessageWithOutcome(turn2Cmd, () => turn2.dispatchInnerFor(turn2Cmd)),
          ).pipe(Effect.provide(turn2.layer))).skipReason,
        ).toBe("already_started");

        const verifierId = ThreadId.make(`${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}run-1`);
        const verifier = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          sideChatThreadId: verifierId,
        });
        const verifierCmd = makeMessageDispatchCommand({ threadId: verifierId });
        expect(
          (yield* Effect.flatMap(SideChatCacheForkService.SideChatCacheForkService, (svc) =>
            svc.dispatchMessageWithOutcome(verifierCmd, () =>
              verifier.dispatchInnerFor(verifierCmd),
            ),
          ).pipe(Effect.provide(verifier.layer))).skipReason,
        ).toBe("verifier_thread");

        // 4. dispatchInner error AFTER yield -> rolls back pin AND still resumes parent!
        const failAfterYieldSide = yield* makeHarness({ driver: "antigravity", busy: true });
        failAfterYieldSide.pinStore.recordBoundAccount(
          failAfterYieldSide.sourceThreadId,
          "acct-rollback@example.com",
        );
        const failCmd = makeMessageDispatchCommand({
          threadId: failAfterYieldSide.sideChatThreadId,
        });
        const err = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessage(failCmd, () =>
              failAfterYieldSide.dispatchInnerFor(failCmd, {
                failWith: new TestDispatchFailure({ message: "Rejected" }),
              }),
            ),
        ).pipe(Effect.provide(failAfterYieldSide.layer), Effect.flip);
        expect(err).toBeInstanceOf(TestDispatchFailure);
        expect(
          failAfterYieldSide.pinStore.getPinnedAccount(failAfterYieldSide.sideChatThreadId),
        ).toBeUndefined();
        expect(failAfterYieldSide.timeline).toContain(
          `continue:${failAfterYieldSide.sourceThreadId}`,
        );
        expect(YIELD_TO_FORK_PROMPT).toBe(ANTIGRAVITY_YIELD_TO_FORK_PROMPT);
      }),
  );

  it.effect(
    "detectMainThreadOverride ignores pre-existing queued runs and inter-agent/system/scheduled traffic, but still skips on new human overrides or newly settled/closed threads",
    () =>
      Effect.gen(function* () {
        // 1. Exact reproduction of thread 0bf0efdd: inter-agent run queued BEFORE yield steer arrives
        const preQueuedHarness = yield* makeHarness({ driver: "antigravity", busy: true });
        const preQueuedMsgId = MessageId.make("message:mcp:checkin-10");
        const preQueuedRunId = RunId.make("run:parent-prequeued-10");
        preQueuedHarness.sourceRecord.messages.push({
          id: preQueuedMsgId,
          threadId: preQueuedHarness.sourceThreadId,
          runId: preQueuedRunId,
          nodeId: NodeId.make("node:prequeued-10"),
          role: "user",
          text: "Inter-agent check-in queued before yield",
          attachments: [],
          streaming: false,
          createdBy: "agent",
          creationSource: "mcp",
          createdAt: NOW,
          updatedAt: NOW,
        });
        preQueuedHarness.sourceRecord.runs.push({
          ...preQueuedHarness.sourceRecord.runs[0]!,
          id: preQueuedRunId,
          ordinal: 3,
          status: "queued",
          userMessageId: preQueuedMsgId,
          rootNodeId: null,
          activeAttemptId: null,
          queuePosition: 1,
          startedAt: null,
          completedAt: null,
        });
        const preQueuedOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: preQueuedHarness.sourceThreadId }),
        ).pipe(Effect.provide(preQueuedHarness.layer));
        expect(preQueuedOut.strategy).toBe("antigravity_yield_fork_continue");
        expect(preQueuedOut.resumedMainThread).toBe(true);
        expect(preQueuedOut.continueSkippedReason).toBeNull();
        expect(preQueuedHarness.timeline).toContain(`continue:${preQueuedHarness.sourceThreadId}`);

        // 2. Inter-agent steer, system message, and scheduled-task queued run arriving DURING yield do NOT suppress continue
        const nonHumanDuringYield = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onSteer: ({ sourceRecord, emitEvent }) =>
            Effect.gen(function* () {
              const active = sourceRecord.runs.at(-1)!;
              sourceRecord.messages.push(
                {
                  id: MessageId.make("message:mcp:agent-steer"),
                  threadId: sourceRecord.thread.id,
                  runId: active.id,
                  nodeId: NodeId.make("node:agent-steer"),
                  role: "user",
                  text: "Agent check-in steer",
                  attachments: [],
                  streaming: false,
                  createdBy: "agent",
                  creationSource: "mcp",
                  createdAt: NOW,
                  updatedAt: NOW,
                },
                {
                  id: MessageId.make("msg:system-note"),
                  threadId: sourceRecord.thread.id,
                  runId: active.id,
                  nodeId: NodeId.make("node:system-note"),
                  role: "user",
                  text: "System notice",
                  attachments: [],
                  streaming: false,
                  createdBy: "system",
                  creationSource: "server",
                  createdAt: NOW,
                  updatedAt: NOW,
                },
                {
                  id: MessageId.make("msg:scheduled-run"),
                  threadId: sourceRecord.thread.id,
                  runId: RunId.make("run:scheduled-3"),
                  nodeId: null,
                  role: "user",
                  text: "Scheduled prompt",
                  attachments: [],
                  streaming: false,
                  createdBy: "user",
                  creationSource: "server",
                  scheduledTaskId: ScheduledTaskId.make("task:nightly"),
                  createdAt: NOW,
                  updatedAt: NOW,
                },
              );
              sourceRecord.runs.push({
                ...active,
                id: RunId.make("run:scheduled-3"),
                ordinal: active.ordinal + 1,
                status: "queued",
                userMessageId: MessageId.make("msg:scheduled-run"),
                rootNodeId: null,
                activeAttemptId: null,
                queuePosition: 1,
                startedAt: null,
                completedAt: null,
              });
              // Auto-settlement timestamp without manual override also does not suppress continue.
              sourceRecord.thread = { ...sourceRecord.thread, settledAt: NOW };
              yield* emitEvent({
                id: EventId.make("evt:non-human-yield-done"),
                type: "run.updated",
                threadId: sourceRecord.thread.id,
                runId: active.id,
                providerInstanceId: active.providerInstanceId,
                occurredAt: NOW,
                payload: { ...active, status: "completed", completedAt: NOW },
              });
            }),
        });
        const nonHumanOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: nonHumanDuringYield.sourceThreadId }),
        ).pipe(Effect.provide(nonHumanDuringYield.layer));
        expect(nonHumanOut.strategy).toBe("antigravity_yield_fork_continue");
        expect(nonHumanOut.resumedMainThread).toBe(true);
        expect(nonHumanOut.continueSkippedReason).toBeNull();

        // 3. New human-queued run arriving during yield DOES suppress continue with override_message_queued
        const humanQueuedHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onSteer: ({ sourceRecord, emitEvent }) =>
            Effect.gen(function* () {
              const active = sourceRecord.runs.at(-1)!;
              const humanMsgId = MessageId.make("msg:human-queued");
              const humanRunId = RunId.make("run:human-queued-3");
              sourceRecord.messages.push({
                id: humanMsgId,
                threadId: sourceRecord.thread.id,
                runId: humanRunId,
                nodeId: null,
                role: "user",
                text: "Do something else next",
                attachments: [],
                streaming: false,
                createdBy: "user",
                creationSource: "web",
                createdAt: NOW,
                updatedAt: NOW,
              });
              sourceRecord.runs.push({
                ...active,
                id: humanRunId,
                ordinal: active.ordinal + 1,
                status: "queued",
                userMessageId: humanMsgId,
                rootNodeId: null,
                activeAttemptId: null,
                queuePosition: 1,
                startedAt: null,
                completedAt: null,
              });
              yield* emitEvent({
                id: EventId.make("evt:human-queued-yield-done"),
                type: "run.updated",
                threadId: sourceRecord.thread.id,
                runId: active.id,
                providerInstanceId: active.providerInstanceId,
                occurredAt: NOW,
                payload: { ...active, status: "completed", completedAt: NOW },
              });
            }),
        });
        const humanQueuedOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: humanQueuedHarness.sourceThreadId }),
        ).pipe(Effect.provide(humanQueuedHarness.layer));
        expect(humanQueuedOut.strategy).toBe("antigravity_yield_fork_override_detected");
        expect(humanQueuedOut.resumedMainThread).toBe(false);
        expect(humanQueuedOut.continueSkippedReason).toBe("override_message_queued");
        expect(
          humanQueuedHarness.timeline.some(
            (entry) => entry.startsWith("continue:") || entry.startsWith("continue-steer:"),
          ),
        ).toBe(false);

        // 4. Thread already settled before yield still resumes; newly manually settled during yield skips
        const alreadySettledHarness = yield* makeHarness({ driver: "antigravity", busy: true });
        alreadySettledHarness.sourceRecord.thread = {
          ...alreadySettledHarness.sourceRecord.thread,
          settledOverride: "settled",
          settledAt: NOW,
        };
        const alreadySettledOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: alreadySettledHarness.sourceThreadId }),
        ).pipe(Effect.provide(alreadySettledHarness.layer));
        expect(alreadySettledOut.resumedMainThread).toBe(true);
        expect(alreadySettledOut.continueSkippedReason).toBeNull();

        const newlySettledHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onSteer: ({ sourceRecord, emitEvent }) =>
            Effect.gen(function* () {
              sourceRecord.thread = {
                ...sourceRecord.thread,
                settledOverride: "settled",
                settledAt: NOW,
              };
              const active = sourceRecord.runs.at(-1)!;
              yield* emitEvent({
                id: EventId.make("evt:newly-settled-yield-done"),
                type: "run.updated",
                threadId: sourceRecord.thread.id,
                runId: active.id,
                providerInstanceId: active.providerInstanceId,
                occurredAt: NOW,
                payload: { ...active, status: "completed", completedAt: NOW },
              });
            }),
        });
        const newlySettledOut = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: newlySettledHarness.sourceThreadId }),
        ).pipe(Effect.provide(newlySettledHarness.layer));
        expect(newlySettledOut.resumedMainThread).toBe(false);
        expect(newlySettledOut.continueSkippedReason).toBe("source_thread_closed");
      }),
  );

  it.effect(
    "yield timeout and caller fiber interruption always send 'continue' via steer_or_queue (with queue fallback) across both forkPreservingCache and side-chat dispatch",
    () =>
      Effect.gen(function* () {
        // 1. forkPreservingCache timeout with fallbackOnYieldTimeout: false -> throws yield_timeout AND still sends continue via steer_active
        const timeoutFailHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoCompleteYieldStatus: "never",
          configOverride: { yieldTimeoutMs: 50 },
        });
        const timeoutFailFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: timeoutFailHarness.sourceThreadId,
              yieldTimeoutMs: 50,
              fallbackOnYieldTimeout: false,
            }),
        ).pipe(
          Effect.provide(timeoutFailHarness.layer),
          Effect.flip,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* TestClock.adjust("100 millis");
        const timeoutErr = yield* Fiber.join(timeoutFailFiber);
        expect(timeoutErr).toBeInstanceOf(CachePreservingForkError);
        expect(timeoutErr.code).toBe("yield_timeout");
        expect(timeoutFailHarness.timeline).toContain(
          `continue-steer:${timeoutFailHarness.sourceThreadId}`,
        );

        // 2. When steer_active continue fails in a race, steer_or_queue immediately falls back to queue_after_active with explicitQueue: true
        const raceFallbackHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoCompleteYieldStatus: "never",
          failContinueSteerDispatch: true,
          configOverride: { yieldTimeoutMs: 50 },
        });
        const raceFallbackFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: raceFallbackHarness.sourceThreadId,
              yieldTimeoutMs: 50,
              fallbackOnYieldTimeout: false,
            }),
        ).pipe(
          Effect.provide(raceFallbackHarness.layer),
          Effect.flip,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* TestClock.adjust("100 millis");
        const raceErr = yield* Fiber.join(raceFallbackFiber);
        expect(raceErr.code).toBe("yield_timeout");
        expect(raceFallbackHarness.timeline).toContain(
          `continue-steer:${raceFallbackHarness.sourceThreadId}`,
        );
        expect(raceFallbackHarness.timeline).toContain(
          `continue:${raceFallbackHarness.sourceThreadId}`,
        );
        const queuedContinue = raceFallbackHarness.dispatchedCommands.find(
          ({ command }) =>
            command.type === "message.dispatch" &&
            command.threadId === raceFallbackHarness.sourceThreadId &&
            command.text === RESUME_AFTER_FORK_PROMPT &&
            command.dispatchMode.type === "queue_after_active",
        );
        expect(queuedContinue?.command).toMatchObject({
          dispatchMode: { type: "queue_after_active" },
          explicitQueue: true,
        });

        // 3. dispatchMessageWithOutcome (side-chat) timeout -> falls back AND still resumes parent via steer_or_queue
        const sideTimeoutHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          autoCompleteYieldStatus: "never",
          configOverride: { yieldTimeoutMs: 50 },
        });
        const sideCmd = makeMessageDispatchCommand({
          threadId: sideTimeoutHarness.sideChatThreadId,
        });
        const sideTimeoutFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.dispatchMessageWithOutcome(sideCmd, () =>
              sideTimeoutHarness.dispatchInnerFor(sideCmd),
            ),
        ).pipe(
          Effect.provide(sideTimeoutHarness.layer),
          Effect.forkChild({ startImmediately: true }),
        );
        yield* TestClock.adjust("100 millis");
        const sideTimeoutOut = yield* Fiber.join(sideTimeoutFiber);
        expect(sideTimeoutOut.strategy).toBe("antigravity_yield_fallback");
        expect(sideTimeoutOut.resumedMainThread).toBe(true);
        expect(sideTimeoutOut.continueSkippedReason).toBeNull();
        expect(sideTimeoutHarness.timeline).toContain(
          `continue-steer:${sideTimeoutHarness.sourceThreadId}`,
        );

        // 4. Caller fiber interruption during waitForParentRunToSettle -> onInterrupt sends continue via steer_or_queue
        const steerSentDeferred = yield* Deferred.make<void>();
        const interruptWaitHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          onSteer: () => Deferred.succeed(steerSentDeferred, undefined).pipe(Effect.asVoid),
          configOverride: { yieldTimeoutMs: 60_000 },
        });
        const callerFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: interruptWaitHarness.sourceThreadId }),
        ).pipe(
          Effect.provide(interruptWaitHarness.layer),
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Deferred.await(steerSentDeferred);
        yield* Fiber.interrupt(callerFiber);
        expect(interruptWaitHarness.timeline).toContain(
          `continue-steer:${interruptWaitHarness.sourceThreadId}`,
        );
        const continueSteerCommands = interruptWaitHarness.dispatchedCommands.filter(
          ({ command }) =>
            command.type === "message.dispatch" &&
            command.threadId === interruptWaitHarness.sourceThreadId &&
            command.text === RESUME_AFTER_FORK_PROMPT,
        );
        expect(continueSteerCommands).toHaveLength(1);
        expect(continueSteerCommands[0]?.command).toMatchObject({
          dispatchMode: { type: "steer_active", targetRunId: interruptWaitHarness.activeRunId },
        });
      }),
  );

  it.effect(
    "SQLite pending_fork_yields persists mid-yield, recovers unclosed yields once on startup, and stays idempotent when continue-msg already exists",
    () =>
      Effect.gen(function* () {
        const realSql = yield* SqlClient.SqlClient;
        const insertQueue = yield* Queue.unbounded<string>();
        const deleteQueue = yield* Queue.unbounded<string>();
        const wrapSql = (sql: SqlClient.SqlClient): SqlClient.SqlClient =>
          new Proxy(sql, {
            apply(target, thisArg, argArray) {
              const result = Reflect.apply(target, thisArg, argArray) as Effect.Effect<
                ReadonlyArray<unknown>,
                SqlError.SqlError
              >;
              const strings = argArray[0];
              const queryText = Array.isArray(strings) ? strings.join("") : "";
              if (queryText.includes("INSERT OR REPLACE INTO pending_fork_yields")) {
                const insertedId = typeof argArray[1] === "string" ? argArray[1] : "";
                return Effect.tap(result, () => Queue.offer(insertQueue, insertedId));
              }
              if (queryText.includes("DELETE FROM pending_fork_yields")) {
                const deletedId = typeof argArray[1] === "string" ? argArray[1] : "";
                return Effect.tap(result, () => Queue.offer(deleteQueue, deletedId));
              }
              return result;
            },
          });
        const trackedSql = wrapSql(realSql);

        // 1. Live yield persists row while waiting and deletes it once continue finishes
        const releaseLiveYield = yield* Deferred.make<void>();
        const liveHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          sqlClient: trackedSql,
          onSteer: ({ sourceRecord, emitEvent }) =>
            Effect.forkDetach(
              Effect.gen(function* () {
                yield* Deferred.await(releaseLiveYield);
                const active = sourceRecord.runs.at(-1)!;
                yield* emitEvent({
                  id: EventId.make("evt:live-sqlite-yield-done"),
                  type: "run.updated",
                  threadId: sourceRecord.thread.id,
                  runId: active.id,
                  providerInstanceId: active.providerInstanceId,
                  occurredAt: NOW,
                  payload: { ...active, status: "completed", completedAt: NOW },
                });
              }),
            ).pipe(Effect.asVoid),
        });
        const liveFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) => svc.forkPreservingCache({ threadId: liveHarness.sourceThreadId }),
        ).pipe(Effect.provide(liveHarness.layer), Effect.forkChild({ startImmediately: true }));
        const persistedId = yield* Queue.take(insertQueue);
        expect(persistedId).toContain("cache-fork:yield-msg:");
        const duringYield = yield* realSql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM pending_fork_yields WHERE yield_message_id = ${persistedId}
        `;
        expect(duringYield[0]?.count).toBe(1);
        yield* Deferred.succeed(releaseLiveYield, undefined);
        const liveOut = yield* Fiber.join(liveFiber);
        expect(liveOut.resumedMainThread).toBe(true);
        const deletedLiveId = yield* Queue.take(deleteQueue);
        expect(deletedLiveId).toBe(persistedId);
        const remainingAfterLive = yield* realSql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM pending_fork_yields
        `;
        expect(remainingAfterLive[0]?.count).toBe(0);

        // 2. Crash recovery (idle parent): seed unclosed pending_fork_yields row, boot fresh service layer -> dispatches continue once via queue & deletes row
        const recoveryHarness = yield* makeHarness({
          driver: "antigravity",
          busy: false,
          sqlClient: trackedSql,
        });
        const crashedYieldMsgId = MessageId.make("cache-fork:yield-msg:crashed-1");
        recoveryHarness.sourceRecord.messages.push({
          id: crashedYieldMsgId,
          threadId: recoveryHarness.sourceThreadId,
          runId: recoveryHarness.completedRunId,
          nodeId: NodeId.make("node:crashed-yield-1"),
          role: "user",
          text: YIELD_TO_FORK_PROMPT,
          attachments: [],
          streaming: false,
          createdBy: "system",
          creationSource: "server",
          createdAt: NOW,
          updatedAt: NOW,
        });
        yield* realSql`
          INSERT INTO pending_fork_yields (
            yield_message_id,
            source_thread_id,
            yielded_run_id,
            yielded_run_ordinal,
            token_prefix,
            baseline_run_ids_json,
            baseline_user_message_ids_json,
            created_at
          ) VALUES (
            ${crashedYieldMsgId},
            ${recoveryHarness.sourceThreadId},
            ${recoveryHarness.completedRunId},
            1,
            'cache-fork',
            ${JSON.stringify([recoveryHarness.completedRunId])},
            ${JSON.stringify([])},
            '2026-12-23T10:30:00.000Z'
          )
        `;
        yield* Effect.scoped(
          Effect.gen(function* () {
            yield* Layer.build(recoveryHarness.makeLayer(trackedSql));
            const deletedId = yield* Queue.take(deleteQueue);
            expect(deletedId).toBe(crashedYieldMsgId);
          }),
        );
        const recoveredContinues = recoveryHarness.dispatchedCommands.filter(
          ({ command }) =>
            command.type === "message.dispatch" &&
            command.threadId === recoveryHarness.sourceThreadId &&
            command.text === RESUME_AFTER_FORK_PROMPT,
        );
        expect(recoveredContinues).toHaveLength(1);
        expect(recoveredContinues[0]?.command).toMatchObject({
          dispatchMode: { type: "queue_after_active" },
          explicitQueue: true,
        });
        const remainingAfterRecovery = yield* realSql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM pending_fork_yields
        `;
        expect(remainingAfterRecovery[0]?.count).toBe(0);

        // 3. Crash recovery (still-running kept session): dispatches continue via steer_active & deletes row
        const busyRecoveryHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          sqlClient: trackedSql,
        });
        const crashedBusyYieldMsgId = MessageId.make("side-chat-fork:yield-msg:crashed-busy");
        busyRecoveryHarness.sourceRecord.messages.push({
          id: crashedBusyYieldMsgId,
          threadId: busyRecoveryHarness.sourceThreadId,
          runId: busyRecoveryHarness.activeRunId,
          nodeId: NodeId.make("node:crashed-yield-busy"),
          role: "user",
          text: YIELD_TO_FORK_PROMPT,
          attachments: [],
          streaming: false,
          createdBy: "system",
          creationSource: "server",
          createdAt: NOW,
          updatedAt: NOW,
        });
        yield* realSql`
          INSERT INTO pending_fork_yields (
            yield_message_id,
            source_thread_id,
            yielded_run_id,
            yielded_run_ordinal,
            token_prefix,
            baseline_run_ids_json,
            baseline_user_message_ids_json,
            created_at
          ) VALUES (
            ${crashedBusyYieldMsgId},
            ${busyRecoveryHarness.sourceThreadId},
            ${busyRecoveryHarness.activeRunId},
            2,
            'side-chat-fork',
            ${JSON.stringify([busyRecoveryHarness.completedRunId, busyRecoveryHarness.activeRunId])},
            ${JSON.stringify([])},
            '2026-12-23T10:30:00.000Z'
          )
        `;
        yield* Effect.scoped(
          Effect.gen(function* () {
            yield* Layer.build(busyRecoveryHarness.makeLayer(trackedSql));
            const deletedId = yield* Queue.take(deleteQueue);
            expect(deletedId).toBe(crashedBusyYieldMsgId);
          }),
        );
        const busyRecoveredContinues = busyRecoveryHarness.dispatchedCommands.filter(
          ({ command }) =>
            command.type === "message.dispatch" &&
            command.threadId === busyRecoveryHarness.sourceThreadId &&
            command.text === RESUME_AFTER_FORK_PROMPT,
        );
        expect(busyRecoveredContinues).toHaveLength(1);
        expect(busyRecoveredContinues[0]?.command).toMatchObject({
          dispatchMode: { type: "steer_active", targetRunId: busyRecoveryHarness.activeRunId },
        });
        const remainingAfterBusyRecovery = yield* realSql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM pending_fork_yields
        `;
        expect(remainingAfterBusyRecovery[0]?.count).toBe(0);

        // 4. Idempotent crash recovery: if a continue-msg ALREADY exists after yield_message_id, skip dispatch & delete row
        const idempotentHarness = yield* makeHarness({
          driver: "antigravity",
          busy: false,
          sqlClient: trackedSql,
        });
        const idempotentYieldMsgId = MessageId.make("cache-fork:yield-msg:already-continued");
        const existingContinueMsgId = MessageId.make("cache-fork:continue-msg:prior-boot");
        idempotentHarness.sourceRecord.messages.push(
          {
            id: idempotentYieldMsgId,
            threadId: idempotentHarness.sourceThreadId,
            runId: idempotentHarness.completedRunId,
            nodeId: NodeId.make("node:idem-yield"),
            role: "user",
            text: YIELD_TO_FORK_PROMPT,
            attachments: [],
            streaming: false,
            createdBy: "system",
            creationSource: "server",
            createdAt: NOW,
            updatedAt: NOW,
          },
          {
            id: existingContinueMsgId,
            threadId: idempotentHarness.sourceThreadId,
            runId: RunId.make("run:already-continued"),
            nodeId: NodeId.make("node:idem-continue"),
            role: "user",
            text: RESUME_AFTER_FORK_PROMPT,
            attachments: [],
            streaming: false,
            createdBy: "system",
            creationSource: "server",
            createdAt: NOW,
            updatedAt: NOW,
          },
        );
        yield* realSql`
          INSERT INTO pending_fork_yields (
            yield_message_id,
            source_thread_id,
            yielded_run_id,
            yielded_run_ordinal,
            token_prefix,
            baseline_run_ids_json,
            baseline_user_message_ids_json,
            created_at
          ) VALUES (
            ${idempotentYieldMsgId},
            ${idempotentHarness.sourceThreadId},
            ${idempotentHarness.completedRunId},
            1,
            'cache-fork',
            ${JSON.stringify([idempotentHarness.completedRunId])},
            ${JSON.stringify([])},
            '2026-12-23T10:30:00.000Z'
          )
        `;
        yield* Effect.scoped(
          Effect.gen(function* () {
            yield* Layer.build(idempotentHarness.makeLayer(trackedSql));
            const deletedId = yield* Queue.take(deleteQueue);
            expect(deletedId).toBe(idempotentYieldMsgId);
          }),
        );
        expect(idempotentHarness.dispatchedCommands).toHaveLength(0);
        const remainingAfterIdempotent = yield* realSql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM pending_fork_yields
        `;
        expect(remainingAfterIdempotent[0]?.count).toBe(0);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "forkPreservingCache awaits native fork bind before sending post-yield 'continue' and still resumes on bind timeout or stream error",
    () =>
      Effect.gen(function* () {
        // 1. Holds 'continue' until the forked thread binds its native session/fork, then resumes in strict order.
        const forkDispatched = yield* Deferred.make<{
          readonly threadId: ThreadId;
          readonly runId: RunId;
          readonly emitEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
        }>();
        const waitHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          pendingForkProviderThread: true,
          configOverride: { nativeBindTimeoutMs: 5_000 },
          onForkMessageDispatched: ({ threadId, runId, emitEvent }) =>
            Deferred.succeed(forkDispatched, { threadId, runId, emitEvent }).pipe(Effect.asVoid),
        });
        const targetId = ThreadId.make("thread:agy-bind-wait");
        const fiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: waitHarness.sourceThreadId,
              targetThreadId: targetId,
              forkKind: "postbox",
              initialPrompt: "Triage incoming message",
            }),
        ).pipe(Effect.provide(waitHarness.layer), Effect.forkChild({ startImmediately: true }));

        const started = yield* Deferred.await(forkDispatched);
        // Before the fork binds, parent 'continue' MUST NOT have been sent yet.
        expect(waitHarness.timeline).toEqual([
          `steer:${waitHarness.sourceThreadId}`,
          `yield-settled:${waitHarness.activeRunId}:completed`,
          `fork:${targetId}`,
          `message:${targetId}`,
        ]);

        // Emit native fork bind (provider-thread.updated with nativeThreadRef).
        const pendingPt = waitHarness.recordsByThread.get(targetId)!.providerThreads[0]!;
        waitHarness.timeline.push(`fork-bound:${targetId}`);
        yield* started.emitEvent({
          id: EventId.make("evt:fork-bound-native"),
          type: "provider-thread.updated",
          threadId: targetId,
          runId: started.runId,
          providerInstanceId: pendingPt.providerInstanceId,
          occurredAt: NOW,
          payload: {
            ...pendingPt,
            status: "active",
            nativeThreadRef: {
              driver: ProviderDriverKind.make("antigravity"),
              nativeId: "cascade-fork-bound-1",
              strength: "strong",
            },
          },
        });

        const boundOutcome = yield* Fiber.join(fiber);
        expect(boundOutcome.waitedForNativeBind).toBe(true);
        expect(boundOutcome.nativeBindTimedOut).toBe(false);
        expect(boundOutcome.resumedMainThread).toBe(true);
        expect(waitHarness.timeline).toEqual([
          `steer:${waitHarness.sourceThreadId}`,
          `yield-settled:${waitHarness.activeRunId}:completed`,
          `fork:${targetId}`,
          `message:${targetId}`,
          `fork-bound:${targetId}`,
          `continue:${waitHarness.sourceThreadId}`,
        ]);

        // 2. Native bind timeout still sends 'continue' to the parent.
        const timeoutHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          pendingForkProviderThread: true,
          configOverride: { nativeBindTimeoutMs: 50 },
        });
        const timeoutFiber = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: timeoutHarness.sourceThreadId,
              targetThreadId: ThreadId.make("thread:agy-bind-timeout"),
              forkKind: "postbox",
              initialPrompt: "Triage with bind timeout",
            }),
        ).pipe(Effect.provide(timeoutHarness.layer), Effect.forkChild({ startImmediately: true }));
        yield* TestClock.adjust("100 millis");
        const timeoutOutcome = yield* Fiber.join(timeoutFiber);
        expect(timeoutOutcome.waitedForNativeBind).toBe(true);
        expect(timeoutOutcome.nativeBindTimedOut).toBe(true);
        expect(timeoutOutcome.resumedMainThread).toBe(true);
        expect(timeoutHarness.timeline).toContain(`continue:${timeoutHarness.sourceThreadId}`);

        // 3. Bind stream failure still sends 'continue' to the parent.
        const errorHarness = yield* makeHarness({
          driver: "antigravity",
          busy: true,
          pendingForkProviderThread: true,
          failBindStream: true,
        });
        const errorOutcome = yield* Effect.flatMap(
          SideChatCacheForkService.SideChatCacheForkService,
          (svc) =>
            svc.forkPreservingCache({
              threadId: errorHarness.sourceThreadId,
              targetThreadId: ThreadId.make("thread:agy-bind-stream-err"),
              forkKind: "postbox",
              initialPrompt: "Triage with stream failure",
            }),
        ).pipe(Effect.provide(errorHarness.layer));
        expect(errorOutcome.waitedForNativeBind).toBe(true);
        expect(errorOutcome.nativeBindTimedOut).toBe(true);
        expect(errorOutcome.resumedMainThread).toBe(true);
        expect(errorHarness.timeline).toContain(`continue:${errorHarness.sourceThreadId}`);
      }),
  );
});
