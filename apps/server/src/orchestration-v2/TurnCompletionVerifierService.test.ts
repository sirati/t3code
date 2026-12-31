import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  ContextTransferId,
  EventId,
  MessageId,
  NodeId,
  PlanId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ANTIGRAVITY_YIELD_TO_FORK_PROMPT } from "@t3tools/contracts/forkCacheMonitor";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2ConversationMessage,
  OrchestrationV2ProviderThread,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2Subagent,
  OrchestrationV2ThreadProjection,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";

import {
  buildTurnCompletionVerifierInitialPrompt,
  TURN_COMPLETION_VERIFIER_DONE_TOOL,
  TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL,
  TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL,
  TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX,
} from "../../../../packages/contracts/src/turnCompletionVerifier.ts";
import {
  ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV,
  buildCliproxyPinHeaders,
  CLIPROXY_AUTH_ID_HEADER,
  CLIPROXY_PARENT_SESSION_ID_HEADER,
  CLIPROXY_PREFERRED_ACCOUNT_HEADER,
  readCliproxyAuthIdFromHeaders,
  sanitizeCliproxyPinAccount,
} from "../usage/cliproxyAccountAffinity.ts";
import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import {
  ANTIGRAVITY_RELAY_ACCOUNT_ENV,
  ANTIGRAVITY_RELAY_INSTANCE_ENV,
  ANTIGRAVITY_RELAY_TARGET_MODEL_ENV,
  appendAntigravityRelayPinAccountToUrl,
  appendAntigravityRelayTargetModelToUrl,
  buildAntigravityAcpSpawnInput,
  CliproxyAccountPinStore,
  extractAntigravityRelayAccountFromLog,
  extractAntigravityRelayAccountFromStatus,
  makeCliproxyAccountPinStore,
  probeAntigravityRelayStatusAccount,
  rewriteAntigravityRelayUrl,
  type AntigravityProfile,
} from "../provider/antigravityAuthSupport.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as SelfForkService from "./SelfForkService.ts";
import * as TurnCompletionVerifierService from "./TurnCompletionVerifierService.ts";

const NOW = DateTime.makeUnsafe("2026-12-23T10:00:00.000Z");
const NOW_MS = DateTime.toEpochMillis(NOW);
const PROVIDER_INSTANCE_ID = ProviderInstanceId.make("antigravity");
const DRIVER_KIND = ProviderDriverKind.make("antigravity");
const PROJECT_ID = ProjectId.make("project:verifier-test");

function makeThread(
  id: ThreadId,
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread {
  return {
    id,
    projectId: PROJECT_ID,
    title: "Main thread",
    providerInstanceId: PROVIDER_INSTANCE_ID,
    modelSelection: { instanceId: PROVIDER_INSTANCE_ID, model: "gemini-3-pro" },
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

function makeRun(
  threadId: ThreadId,
  runId: RunId,
  overrides: Partial<OrchestrationV2Run> = {},
): OrchestrationV2Run {
  return {
    id: runId,
    threadId,
    ordinal: 1,
    providerInstanceId: PROVIDER_INSTANCE_ID,
    providerThreadId: ProviderThreadId.make(`pt:${threadId}`),
    modelSelection: { instanceId: PROVIDER_INSTANCE_ID, model: "gemini-3-pro" },
    status: "completed",
    userMessageId: MessageId.make(`msg:${runId}`),
    rootNodeId: NodeId.make(`node:${runId}`),
    activeAttemptId: null,
    queuePosition: null,
    checkpointId: null,
    contextHandoffId: null,
    requestedAt: NOW,
    startedAt: NOW,
    completedAt: NOW,
    ...overrides,
  };
}

function makeUserMessage(
  threadId: ThreadId,
  runId: RunId,
  overrides: Partial<OrchestrationV2ConversationMessage> = {},
): OrchestrationV2ConversationMessage {
  return {
    id: MessageId.make(`msg:${runId}`),
    threadId,
    runId,
    nodeId: NodeId.make(`node:${runId}`),
    role: "user",
    text: "Finish implementing the feature and tests.",
    attachments: [],
    streaming: false,
    createdBy: "user",
    creationSource: "web",
    createdAt: NOW,
    updatedAt: NOW,
    ...overrides,
  };
}

function makeTriggerInput(
  overrides: Partial<TurnCompletionVerifierService.TurnCompletionVerifierTriggerInput> = {},
): TurnCompletionVerifierService.TurnCompletionVerifierTriggerInput {
  const threadId = ThreadId.make("thread:parent");
  const runId = RunId.make("run:1");
  const thread = makeThread(threadId);
  const completedRun = makeRun(threadId, runId);
  return {
    thread,
    completedRun,
    runs: [completedRun],
    messages: [makeUserMessage(threadId, runId)],
    providerThreads: [
      {
        id: ProviderThreadId.make(`pt:${threadId}`),
        appThreadId: threadId,
        ownerNodeId: null,
        providerInstanceId: PROVIDER_INSTANCE_ID,
        driver: DRIVER_KIND,
        providerSessionId: ProviderSessionId.make("ps:1"),
        status: "idle",
        nativeThreadRef: { driver: DRIVER_KIND, nativeId: "native-1", strength: "strong" },
        nativeConversationHeadRef: null,
        handoffIds: [],
        forkedFrom: null,
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        createdAt: NOW,
        updatedAt: NOW,
      },
    ],
    runtimeRequests: [],
    subagents: [],
    turnItems: [],
    contextTransfers: [],
    scheduledTasks: [],
    restartContinuationPending: false,
    hasUnsettledCheckpointCapture: false,
    isKnownVerifierThread: false,
    hasActiveVerifier: false,
    alreadyVerifiedRun: false,
    maxContinuationsPerUserTurn: 5,
    nowMs: NOW_MS,
    ...overrides,
  };
}

it.layer(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))(
  "TurnCompletionVerifierService",
  (it) => {
    it.effect(
      "trigger gate allows clean idle completed turns and blocks every waiting/recursion state",
      () =>
        Effect.sync(() => {
          const base = makeTriggerInput();
          expect(TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(base)).toEqual(
            {
              eligible: true,
            },
          );

          // Prevent recursion on verifier fork threads and side chats.
          const verifierId = ThreadId.make(
            `${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}parent:run1`,
          );
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({
                thread: makeThread(verifierId),
                completedRun: makeRun(verifierId, RunId.make("run:v1")),
              }),
            ),
          ).toEqual({ eligible: false, reason: "verifier_thread" });

          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({
                thread: makeThread(ThreadId.make("thread:side"), {
                  lineage: {
                    parentThreadId: ThreadId.make("thread:parent"),
                    relationshipToParent: "fork",
                    rootThreadId: ThreadId.make("thread:parent"),
                    sideChat: true,
                  },
                }),
              }),
            ),
          ).toEqual({ eligible: false, reason: "side_chat" });

          // Stopped by user (interrupted) or usage-limit failure never triggers.
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({
                completedRun: makeRun(base.thread.id, base.completedRun.id, {
                  status: "interrupted",
                }),
              }),
            ),
          ).toEqual({ eligible: false, reason: "run_not_completed" });

          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({
                thread: makeThread(base.thread.id, {
                  limitRecovery: {
                    runId: base.completedRun.id,
                    resetAt: "2026-12-23T11:00:00.000Z",
                    autoResume: true,
                  },
                }),
              }),
            ),
          ).toEqual({ eligible: false, reason: "usage_limit" });

          // Active delegated subagents block verification.
          const activeSubagent: OrchestrationV2Subagent = {
            id: NodeId.make("node:sub1"),
            threadId: base.thread.id,
            runId: base.completedRun.id,
            parentNodeId: base.completedRun.rootNodeId!,
            origin: "app_owned",
            createdBy: "agent",
            driver: DRIVER_KIND,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            providerThreadId: null,
            childThreadId: ThreadId.make("thread:child-1"),
            nativeTaskRef: null,
            title: "Child worker",
            model: null,
            prompt: "Audit files",
            result: null,
            status: "running",
            startedAt: NOW,
            completedAt: null,
            updatedAt: NOW,
          };
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({ subagents: [activeSubagent] }),
            ),
          ).toEqual({ eligible: false, reason: "active_subagents" });

          // Pending user questions / approvals block verification.
          const pendingRequest: OrchestrationV2RuntimeRequest = {
            id: RuntimeRequestId.make("req:1"),
            nodeId: base.completedRun.rootNodeId!,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "user_input",
            status: "pending",
            responseCapability: {
              type: "live",
              providerSessionId: ProviderSessionId.make("ps:1"),
            },
            createdAt: NOW,
            resolvedAt: null,
          };
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({ runtimeRequests: [pendingRequest] }),
            ),
          ).toEqual({ eligible: false, reason: "pending_runtime_request" });

          // Running background commands / tasks / monitors block verification.
          const bgProviderThread: OrchestrationV2ProviderThread = {
            ...base.providerThreads[0]!,
            pendingBackgroundTasks: [
              {
                taskId: "bg-cmd-1",
                kind: "command",
                description: "pnpm test",
                awaited: true,
              },
            ],
          };
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({ providerThreads: [bgProviderThread] }),
            ),
          ).toEqual({ eligible: false, reason: "pending_background_work" });

          // Active one-shot continue scheduled timer blocks verification.
          const scheduledTimer: ScheduledTask = {
            id: ScheduledTaskId.make("task:timer-1"),
            projectId: PROJECT_ID,
            threadId: base.thread.id,
            title: "Check deploy",
            prompt: "Check deploy status",
            schedule: { type: "once", runAt: "2026-12-23T10:15:00.000Z" },
            threadMode: "continue",
            sendMode: "queue",
            workspaceStrategy: { type: "root" },
            modelSelection: { instanceId: PROVIDER_INSTANCE_ID, model: "gemini-3-pro" },
            runtimeMode: "full-access",
            interactionMode: "default",
            createdBy: "agent",
            creationSource: "server",
            enabled: true,
            nextRunAt: "2026-12-23T10:15:00.000Z",
            lastRunAt: null,
            lastRunStatus: "never",
            lastRunError: null,
            runCount: 0,
            createdAt: "2026-12-23T09:59:00.000Z",
            updatedAt: "2026-12-23T09:59:00.000Z",
          };
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({ scheduledTasks: [scheduledTimer] }),
            ),
          ).toEqual({ eligible: false, reason: "pending_scheduled_timer" });

          // Queued follow-up run blocks verification.
          const queuedRun = makeRun(base.thread.id, RunId.make("run:2"), {
            ordinal: 2,
            status: "queued",
            startedAt: null,
            completedAt: null,
          });
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({ runs: [base.completedRun, queuedRun] }),
            ),
          ).toEqual({ eligible: false, reason: "active_or_queued_runs" });

          // Pending merge-back blocks verification.
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({
                contextTransfers: [
                  {
                    id: ContextTransferId.make("ct:1"),
                    type: "merge_back",
                    sourceThreadId: ThreadId.make("thread:fork"),
                    targetThreadId: base.thread.id,
                    sourcePoint: { threadId: ThreadId.make("thread:fork") },
                    basePoint: null,
                    sourceProviderInstanceId: PROVIDER_INSTANCE_ID,
                    targetProviderInstanceId: null,
                    targetRunId: null,
                    status: "pending",
                    resolution: null,
                    createdBy: "user",
                    error: null,
                    createdAt: NOW,
                    updatedAt: NOW,
                    consumedAt: null,
                  },
                ],
              }),
            ),
          ).toEqual({ eligible: false, reason: "pending_merge_back" });

          // Continuation cap prevents infinite loops and resets after a fresh user message.
          const continuationMsg = makeUserMessage(base.thread.id, base.completedRun.id, {
            id: MessageId.make("t3-verifier-continue:v1"),
            createdBy: "agent",
            createdAt: DateTime.makeUnsafe("2026-12-23T10:01:00.000Z"),
          });
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({
                messages: [makeUserMessage(base.thread.id, base.completedRun.id), continuationMsg],
                maxContinuationsPerUserTurn: 1,
              }),
            ),
          ).toEqual({ eligible: false, reason: "continuation_cap_reached" });

          // Antigravity yield-to-fork steer skips verification so the parent thread yields cleanly.
          const yieldMsg = makeUserMessage(base.thread.id, base.completedRun.id, {
            id: MessageId.make("cache-fork:yield-msg:1"),
            text: ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
            createdBy: "system",
            creationSource: "server",
          });
          expect(
            TurnCompletionVerifierService.evaluateTurnCompletionVerifierTrigger(
              makeTriggerInput({
                messages: [makeUserMessage(base.thread.id, base.completedRun.id), yieldMsg],
              }),
            ),
          ).toEqual({ eligible: false, reason: "yielded_for_fork" });
        }),
    );

    it.effect("skips verification when SelfForkService has a pending self-fork for the run", () =>
      Effect.gen(function* () {
        const parentThreadId = ThreadId.make("thread:parent-self-fork");
        const parentRun = makeRun(parentThreadId, RunId.make("run:sf-1"), { ordinal: 1 });
        let dispatchedCount = 0;

        const fakeOrchestrator = Orchestrator.OrchestratorV2.of({
          dispatch: () =>
            Effect.sync(() => {
              dispatchedCount += 1;
              return { sequence: dispatchedCount, storedEvents: [] };
            }),
          getThreadRecords: (() =>
            Effect.succeed({
              thread: makeThread(parentThreadId),
              runs: [parentRun],
              messages: [makeUserMessage(parentThreadId, parentRun.id)],
              providerThreads: [],
              runtimeRequests: [],
              subagents: [],
              turnItems: [],
              contextTransfers: [],
            } as unknown as OrchestrationV2ThreadProjection)) as Orchestrator.OrchestratorV2Shape["getThreadRecords"],
          hasUnsettledCheckpointCapture: () => Effect.succeed(false),
          restartContinuationPending: () => Effect.succeed(false),
          streamReactorEvents: () => Stream.empty,
        } as unknown as Orchestrator.OrchestratorV2Shape);

        const fakeSelfFork = SelfForkService.SelfForkService.of({
          start: () => Effect.void,
          handleEvent: () => Effect.void,
          requestSelfFork: () => Effect.die("unused"),
          hasPendingSelfFork: (threadId, runId) =>
            Effect.succeed(threadId === parentThreadId && runId === parentRun.id),
          getPendingSelfForks: () => Effect.succeed([]),
        });

        const service = yield* TurnCompletionVerifierService.TurnCompletionVerifierService.pipe(
          Effect.provide(
            TurnCompletionVerifierService.layer.pipe(
              Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, fakeOrchestrator)),
              Layer.provide(Layer.succeed(SelfForkService.SelfForkService, fakeSelfFork)),
              Layer.provide(
                Layer.succeed(TurnCompletionVerifierService.TurnCompletionVerifierConfigOverride, {
                  enabled: true,
                }),
              ),
            ),
          ),
        );

        yield* service.handleEvent({
          id: EventId.make("evt:sf-complete"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: parentRun.id,
          providerInstanceId: PROVIDER_INSTANCE_ID,
          occurredAt: NOW,
          payload: parentRun,
        });

        expect(dispatchedCount).toBe(0);
      }),
    );

    it.effect(
      "forks with CLIProxy account pin, handles done path, continue path, reminders, cap, and usage-limit recovery",
      () =>
        Effect.gen(function* () {
          const parentThreadId = ThreadId.make("thread:parent-e2e");
          const parentRun1 = makeRun(parentThreadId, RunId.make("run:p1"), { ordinal: 1 });
          const parentRun2 = makeRun(parentThreadId, RunId.make("run:p2"), { ordinal: 2 });
          const parentRun3 = makeRun(parentThreadId, RunId.make("run:p3"), { ordinal: 3 });

          const threads = new Map<
            ThreadId,
            {
              thread: OrchestrationV2AppThread;
              runs: Array<OrchestrationV2Run>;
              messages: Array<OrchestrationV2ConversationMessage>;
              turnItems: Array<OrchestrationV2TurnItem>;
            }
          >();
          threads.set(parentThreadId, {
            thread: makeThread(parentThreadId),
            runs: [parentRun1],
            messages: [makeUserMessage(parentThreadId, parentRun1.id)],
            turnItems: [],
          });

          const dispatched: Array<OrchestrationV2Command> = [];
          const taskListUpdates: Array<{
            readonly threadId: ThreadId;
            readonly steps: ReadonlyArray<{ readonly text: string; readonly status: string }>;
          }> = [];
          let nextPlanIndex = 0;

          const fakeOrchestratorOverrides: Partial<Orchestrator.OrchestratorV2Shape> = {
            dispatch: (command) =>
              Effect.sync(() => {
                dispatched.push(command as OrchestrationV2Command);
                if (command.type === "thread.fork") {
                  threads.set(command.targetThreadId, {
                    thread: makeThread(command.targetThreadId, {
                      lineage: {
                        parentThreadId: command.sourceThreadId,
                        relationshipToParent: "fork",
                        rootThreadId: command.sourceThreadId,
                        sideChat: command.sideChat === true,
                      },
                    }),
                    runs: [],
                    messages: [],
                    turnItems: [],
                  });
                }
                if (command.type === "message.dispatch") {
                  const state = threads.get(command.threadId);
                  if (state !== undefined) {
                    const nextOrdinal = state.runs.length + 1;
                    const createdRun = makeRun(
                      command.threadId,
                      RunId.make(`run:${command.threadId}:${nextOrdinal}`),
                      {
                        ordinal: nextOrdinal,
                        status: "running",
                        userMessageId: command.messageId,
                        completedAt: null,
                      },
                    );
                    state.runs.push(createdRun);
                    state.messages.push(
                      makeUserMessage(command.threadId, createdRun.id, {
                        id: command.messageId,
                        text: command.text,
                        createdBy: command.createdBy,
                      }),
                    );
                    return {
                      sequence: dispatched.length,
                      storedEvents: [
                        {
                          sequence: dispatched.length,
                          commandId: command.commandId,
                          event: {
                            id: EventId.make(`evt:${dispatched.length}`),
                            type: "run.created",
                            threadId: command.threadId,
                            runId: createdRun.id,
                            providerInstanceId: PROVIDER_INSTANCE_ID,
                            occurredAt: NOW,
                            payload: createdRun,
                          },
                        },
                      ],
                    };
                  }
                }
                return { sequence: dispatched.length, storedEvents: [] };
              }),
            getThreadRecords: ((threadId: ThreadId) =>
              Effect.sync(() => {
                const state = threads.get(threadId)!;
                return {
                  thread: state.thread,
                  runs: state.runs,
                  messages: state.messages,
                  providerThreads: [
                    {
                      id: ProviderThreadId.make(`pt:${threadId}`),
                      appThreadId: threadId,
                      ownerNodeId: null,
                      providerInstanceId: PROVIDER_INSTANCE_ID,
                      driver: DRIVER_KIND,
                      providerSessionId: ProviderSessionId.make("ps:1"),
                      status: "idle",
                      nativeThreadRef: {
                        driver: DRIVER_KIND,
                        nativeId: "native-1",
                        strength: "strong",
                      },
                      nativeConversationHeadRef: null,
                      handoffIds: [],
                      forkedFrom: null,
                      firstRunOrdinal: 1,
                      lastRunOrdinal: state.runs.length,
                      createdAt: NOW,
                      updatedAt: NOW,
                    },
                  ],
                  runtimeRequests: [],
                  subagents: [],
                  turnItems: state.turnItems,
                  contextTransfers: [],
                } as unknown as OrchestrationV2ThreadProjection;
              })) as Orchestrator.OrchestratorV2Shape["getThreadRecords"],
            hasUnsettledCheckpointCapture: () => Effect.succeed(false),
            restartContinuationPending: () => Effect.succeed(false),
            updateThreadTaskList: (input) =>
              Effect.sync(() => {
                nextPlanIndex += 1;
                taskListUpdates.push({ threadId: input.threadId, steps: input.steps });
                return {
                  planId: PlanId.make(`plan:${nextPlanIndex}`),
                  steps: input.steps.map((step, index) => ({
                    id: step.id ?? `step-${index + 1}`,
                    text: step.text,
                    status: step.status,
                  })),
                  status: input.steps.every((s) => s.status === "completed")
                    ? ("completed" as const)
                    : ("active" as const),
                };
              }),
            streamReactorEvents: () => Stream.empty,
          };
          const fakeOrchestrator = Orchestrator.OrchestratorV2.of(
            fakeOrchestratorOverrides as Orchestrator.OrchestratorV2Shape,
          );

          const pinStore = makeCliproxyAccountPinStore();
          pinStore.recordBoundAccount(parentThreadId, "auth-acct-primary");

          const service = yield* TurnCompletionVerifierService.TurnCompletionVerifierService.pipe(
            Effect.provide(
              TurnCompletionVerifierService.layer.pipe(
                Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, fakeOrchestrator)),
                Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
                Layer.provide(
                  Layer.succeed(
                    TurnCompletionVerifierService.TurnCompletionVerifierConfigOverride,
                    {
                      enabled: true,
                      maxFollowUps: 2,
                      maxContinuationsPerUserTurn: 5,
                    },
                  ),
                ),
              ),
            ),
          );

          // 1) Parent run 1 completes -> verifier forks, pins same CLIProxy account, sends exact initial prompt.
          yield* service.handleEvent({
            id: EventId.make("evt:p1-complete"),
            type: "run.updated",
            threadId: parentThreadId,
            runId: parentRun1.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: parentRun1,
          });

          const fork1 = dispatched.find((cmd) => cmd.type === "thread.fork");
          expect(fork1?.type).toBe("thread.fork");
          if (fork1?.type !== "thread.fork") return;
          expect(fork1.asSubagent).toBe(true);
          expect(fork1.sideChat).toBeUndefined();
          expect(pinStore.getPinnedAccount(fork1.targetThreadId)).toBe("auth-acct-primary");

          const initialDispatch = dispatched.find(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === fork1.targetThreadId,
          );
          expect(initialDispatch?.type).toBe("message.dispatch");
          if (initialDispatch?.type === "message.dispatch") {
            expect(initialDispatch.text).toBe(buildTurnCompletionVerifierInitialPrompt());
            expect(initialDispatch.text).toContain(TURN_COMPLETION_VERIFIER_DONE_TOOL);
            expect(initialDispatch.text).toContain(TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL);
            expect(initialDispatch.text).toContain(TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL);
          }

          // Calling messageParent before updateParentTaskList fails cleanly.
          const prematureMessageError = yield* service
            .messageParent({
              verifierThreadId: fork1.targetThreadId,
              message: "Missing test file",
            })
            .pipe(Effect.flip);
          expect(prematureMessageError.code).toBe("invalid_request");

          // Verifier hits usage_limit on run 1 -> NO reminder, NOT archived, pin preserved!
          const verifierState1 = threads.get(fork1.targetThreadId)!;
          const v1Run1 = verifierState1.runs[0]!;
          const failedV1Run1: OrchestrationV2Run = {
            ...v1Run1,
            status: "failed",
            completedAt: NOW,
          };
          verifierState1.runs[0] = failedV1Run1;
          verifierState1.turnItems.push({
            id: TurnItemId.make("item:usage-limit"),
            threadId: fork1.targetThreadId,
            runId: v1Run1.id,
            nodeId: v1Run1.rootNodeId!,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            type: "error",
            status: "failed",
            title: "Rate limited",
            failure: {
              class: "usage_limit",
              message: "Quota exhausted",
              code: "429",
              retryable: true,
              resetAt: "2026-12-23T10:05:00.000Z",
            },
            startedAt: NOW,
            updatedAt: NOW,
            completedAt: NOW,
          });
          const dispatchCountBeforeLimit = dispatched.length;
          yield* service.handleEvent({
            id: EventId.make("evt:v1-usage-limit"),
            type: "run.updated",
            threadId: fork1.targetThreadId,
            runId: v1Run1.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: failedV1Run1,
          });
          expect(dispatched.length).toBe(dispatchCountBeforeLimit);
          expect(pinStore.getPinnedAccount(fork1.targetThreadId)).toBe("auth-acct-primary");
          expect((yield* service.getVerifierSession(fork1.targetThreadId))?.followUpCount).toBe(0);

          // Normal limit recovery resumes verifier with a new run; verifier ends without calling any tool -> reminder #1.
          const v1Run2 = makeRun(fork1.targetThreadId, RunId.make("run:v1:recovered"), {
            ordinal: 2,
            status: "completed",
          });
          verifierState1.runs.push(v1Run2);
          yield* service.handleEvent({
            id: EventId.make("evt:v1-recovered-complete"),
            type: "run.updated",
            threadId: fork1.targetThreadId,
            runId: v1Run2.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: v1Run2,
          });
          const reminder1 = dispatched.at(-1);
          expect(reminder1?.type).toBe("message.dispatch");
          if (reminder1?.type === "message.dispatch") {
            expect(reminder1.threadId).toBe(fork1.targetThreadId);
            expect(reminder1.text).toContain(TURN_COMPLETION_VERIFIER_DONE_TOOL);
          }

          // Now verifier updates parent task list and messages parent with concise continuation note.
          const updatedList = yield* service.updateParentTaskList({
            verifierThreadId: fork1.targetThreadId,
            steps: [
              { text: "Implement handler", status: "completed" },
              { text: "Run targeted unit tests", status: "pending" },
            ],
          });
          expect(updatedList.status).toBe("updated");
          expect(taskListUpdates).toHaveLength(1);
          expect(taskListUpdates[0]?.threadId).toBe(parentThreadId);

          const sentParent = yield* service.messageParent({
            verifierThreadId: fork1.targetThreadId,
            message: "Unit tests were skipped after reading the config file.",
          });
          expect(sentParent.status).toBe("sent");
          const parentContinuationCmd = dispatched.findLast(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === parentThreadId,
          );
          expect(parentContinuationCmd?.type).toBe("message.dispatch");
          if (parentContinuationCmd?.type === "message.dispatch") {
            expect(parentContinuationCmd.text).toBe(
              "Unit tests were skipped after reading the config file.",
            );
          }

          // Verifier reminder run finishes -> verifier is settled, archived, and pin is cleared.
          const v1Run3 = makeRun(fork1.targetThreadId, verifierState1.runs.at(-1)!.id, {
            ordinal: 3,
            status: "completed",
          });
          yield* service.handleEvent({
            id: EventId.make("evt:v1-done"),
            type: "run.updated",
            threadId: fork1.targetThreadId,
            runId: v1Run3.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: v1Run3,
          });
          expect(pinStore.getPinnedAccount(fork1.targetThreadId)).toBeUndefined();
          expect(yield* service.getVerifierSession(fork1.targetThreadId)).toBeUndefined();
          expect(
            dispatched.some(
              (cmd) => cmd.type === "thread.settle" && cmd.threadId === fork1.targetThreadId,
            ),
          ).toBe(true);
          expect(
            dispatched.some(
              (cmd) => cmd.type === "thread.archive" && cmd.threadId === fork1.targetThreadId,
            ),
          ).toBe(false);

          // 2) Parent finishes run 2 -> new verifier fork calls markDone -> no extra parent message!
          const parentState = threads.get(parentThreadId)!;
          parentState.runs = [parentRun1, parentRun2];
          parentState.messages.push(makeUserMessage(parentThreadId, parentRun2.id));
          yield* service.handleEvent({
            id: EventId.make("evt:p2-complete"),
            type: "run.updated",
            threadId: parentThreadId,
            runId: parentRun2.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: parentRun2,
          });
          const fork2 = dispatched.findLast((cmd) => cmd.type === "thread.fork");
          expect(fork2?.type).toBe("thread.fork");
          if (fork2?.type !== "thread.fork") return;
          const doneRes = yield* service.markDone({
            verifierThreadId: fork2.targetThreadId,
            summary: "All tests pass",
          });
          expect(doneRes.status).toBe("done");
          const v2Run1 = makeRun(
            fork2.targetThreadId,
            threads.get(fork2.targetThreadId)!.runs[0]!.id,
            {
              ordinal: 1,
              status: "completed",
            },
          );
          const parentMsgsBefore = dispatched.filter(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === parentThreadId,
          ).length;
          yield* service.handleEvent({
            id: EventId.make("evt:v2-complete"),
            type: "run.updated",
            threadId: fork2.targetThreadId,
            runId: v2Run1.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: v2Run1,
          });
          expect(
            dispatched.filter(
              (cmd) => cmd.type === "message.dispatch" && cmd.threadId === parentThreadId,
            ).length,
          ).toBe(parentMsgsBefore);
          expect(yield* service.getVerifierSession(fork2.targetThreadId)).toBeUndefined();

          // 3) Parent finishes run 3 -> verifier ignores reminders past maxFollowUps (2) -> exhausts & archives.
          parentState.runs = [parentRun1, parentRun2, parentRun3];
          parentState.messages.push(makeUserMessage(parentThreadId, parentRun3.id));
          yield* service.handleEvent({
            id: EventId.make("evt:p3-complete"),
            type: "run.updated",
            threadId: parentThreadId,
            runId: parentRun3.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: parentRun3,
          });
          const fork3 = dispatched.findLast((cmd) => cmd.type === "thread.fork");
          if (fork3?.type !== "thread.fork") return;
          for (let attempt = 0; attempt < 3; attempt += 1) {
            const state3 = threads.get(fork3.targetThreadId)!;
            const latest = state3.runs.at(-1)!;
            const completed = { ...latest, status: "completed" as const, completedAt: NOW };
            state3.runs[state3.runs.length - 1] = completed;
            yield* service.handleEvent({
              id: EventId.make(`evt:v3-attempt-${attempt}`),
              type: "run.updated",
              threadId: fork3.targetThreadId,
              runId: completed.id,
              providerInstanceId: PROVIDER_INSTANCE_ID,
              occurredAt: NOW,
              payload: completed,
            });
          }
          expect(yield* service.getVerifierSession(fork3.targetThreadId)).toBeUndefined();
          const remindersForFork3 = dispatched.filter(
            (cmd) =>
              cmd.type === "message.dispatch" &&
              cmd.threadId === fork3.targetThreadId &&
              cmd.messageId.startsWith("t3-verifier-reminder:"),
          );
          expect(remindersForFork3).toHaveLength(2);

          // 4) Parent starts a new user run while verifier is active -> verifier is stopped & superseded.
          const parentRun4 = makeRun(parentThreadId, RunId.make("run:p4"), { ordinal: 4 });
          parentState.runs = [parentRun1, parentRun2, parentRun3, parentRun4];
          parentState.messages.push(makeUserMessage(parentThreadId, parentRun4.id));
          yield* service.handleEvent({
            id: EventId.make("evt:p4-complete"),
            type: "run.updated",
            threadId: parentThreadId,
            runId: parentRun4.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: parentRun4,
          });
          const fork4 = dispatched.findLast((cmd) => cmd.type === "thread.fork");
          if (fork4?.type !== "thread.fork") return;
          expect(yield* service.getVerifierSession(fork4.targetThreadId)).toBeDefined();

          const parentRun5 = makeRun(parentThreadId, RunId.make("run:p5"), {
            ordinal: 5,
            status: "running",
            userMessageId: MessageId.make("msg:human-interrupt"),
            completedAt: null,
          });
          parentState.runs.push(parentRun5);
          yield* service.handleEvent({
            id: EventId.make("evt:p5-created"),
            type: "run.created",
            threadId: parentThreadId,
            runId: parentRun5.id,
            providerInstanceId: PROVIDER_INSTANCE_ID,
            occurredAt: NOW,
            payload: parentRun5,
          });
          expect(yield* service.getVerifierSession(fork4.targetThreadId)).toBeUndefined();
          expect(pinStore.getPinnedAccount(fork4.targetThreadId)).toBeUndefined();
          expect(
            dispatched.some(
              (cmd) => cmd.type === "thread.stop" && cmd.threadId === fork4.targetThreadId,
            ),
          ).toBe(true);
        }),
    );

    it.effect(
      "rewrites AGY CLIProxy relay URLs with account pinning, sets env/headers, and discovers bound accounts",
      () =>
        Effect.gen(function* () {
          // Direct relay URL pinning with and without model, including userinfo suffix.
          expect(
            appendAntigravityRelayPinAccountToUrl(
              "http://127.0.0.1:8317/agy/test-inst",
              "alice@example.com",
            ),
          ).toBe("http://127.0.0.1:8317/agy/test-inst/account/alice@example.com");

          expect(
            rewriteAntigravityRelayUrl("http://127.0.0.1:8317/agy/test-inst", {
              pinAccount: "auth-42",
              targetModel: "gemini-3-pro",
            }),
          ).toBe("http://127.0.0.1:8317/agy/test-inst/account/auth-42/model/gemini-3-pro");

          expect(
            rewriteAntigravityRelayUrl(
              "http://127.0.0.1:8317/agy/test-inst/oauth2/v2/userinfo?alt=json",
              {
                pinAccount: "auth-42",
                targetModel: "gemini-3-pro",
              },
            ),
          ).toBe(
            "http://127.0.0.1:8317/agy/test-inst/account/auth-42/model/gemini-3-pro/oauth2/v2/userinfo?alt=json",
          );

          // Order is canonical even when applied in two steps.
          const withModelFirst = appendAntigravityRelayTargetModelToUrl(
            "http://127.0.0.1:8317/agy/test-inst",
            "gemini-3-pro",
          );
          expect(appendAntigravityRelayPinAccountToUrl(withModelFirst, "auth-42")).toBe(
            "http://127.0.0.1:8317/agy/test-inst/account/auth-42/model/gemini-3-pro",
          );
          expect(
            appendAntigravityRelayPinAccountToUrl(
              "http://127.0.0.1:8317/agy/test-inst",
              "../invalid/path",
            ),
          ).toBe("http://127.0.0.1:8317/agy/test-inst");

          // Spawn env mirrors AGY_RELAY_TARGET_MODEL and strips ambient AGY_RELAY_PIN_ACCOUNT when unpinned.
          const profile: AntigravityProfile = {
            platform: "linux",
            geminiHome: "/tmp/test-gemini",
            acpDirectory: "/tmp/test-gemini/antigravity-acp",
            tokenPath: "/tmp/test-gemini/antigravity-acp/acp_token.json",
            browserCommand: "node -e ''",
          };
          const pinnedSpawn = buildAntigravityAcpSpawnInput({
            installation: { executablePath: "/usr/bin/agy" },
            profile,
            cwd: "/tmp/work",
            baseEnv: {
              CLOUD_CODE_URL: "http://127.0.0.1:8317/agy/inst-1",
              USER_INFO_OVERRIDE_URL: "http://127.0.0.1:8317/agy/inst-1/oauth2/v2/userinfo",
            },
            targetModel: "gemini-3-pro",
            pinAccount: "auth-42",
          });
          expect(pinnedSpawn.env?.[ANTIGRAVITY_RELAY_TARGET_MODEL_ENV]).toBe("gemini-3-pro");
          expect(pinnedSpawn.env?.[ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV]).toBe("auth-42");
          expect(pinnedSpawn.env?.CLOUD_CODE_URL).toBe(
            "http://127.0.0.1:8317/agy/inst-1/account/auth-42/model/gemini-3-pro",
          );
          expect(pinnedSpawn.env?.USER_INFO_OVERRIDE_URL).toBe(
            "http://127.0.0.1:8317/agy/inst-1/account/auth-42/model/gemini-3-pro/oauth2/v2/userinfo",
          );

          const unpinnedSpawn = buildAntigravityAcpSpawnInput({
            installation: { executablePath: "/usr/bin/agy" },
            profile,
            cwd: "/tmp/work",
            baseEnv: {
              CLOUD_CODE_URL: "http://127.0.0.1:8317/agy/inst-1",
              AGY_RELAY_PIN_ACCOUNT: "ambient-leaked-account",
              AGY_RELAY_ACCOUNT: "ambient-leaked-account-2",
              AGY_RELAY_INSTANCE: "ambient-leaked-instance",
            },
          });
          expect(unpinnedSpawn.env?.[ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV]).toBeUndefined();
          expect(unpinnedSpawn.env?.[ANTIGRAVITY_RELAY_ACCOUNT_ENV]).toBeUndefined();
          expect(unpinnedSpawn.env?.[ANTIGRAVITY_RELAY_INSTANCE_ENV]).toBeUndefined();
          expect(unpinnedSpawn.env?.CLOUD_CODE_URL).toBe("http://127.0.0.1:8317/agy/inst-1");

          // RFC 2606 *.invalid placeholder emails are rejected everywhere.
          expect(sanitizeCliproxyPinAccount("account@local.invalid")).toBeUndefined();
          expect(sanitizeCliproxyPinAccount("foo@bar.invalid")).toBeUndefined();
          expect(sanitizeCliproxyPinAccount("foo@INVALID")).toBeUndefined();
          expect(sanitizeCliproxyPinAccount("auth-42")).toBe("auth-42");
          expect(sanitizeCliproxyPinAccount("alice@example.com")).toBe("alice@example.com");

          // Non-AGY header contract & discovery helpers.
          expect(buildCliproxyPinHeaders("auth-42")).toEqual({
            [CLIPROXY_PREFERRED_ACCOUNT_HEADER]: "auth-42",
          });
          expect(
            buildCliproxyPinHeaders("auth-42", { parentSessionId: "parent-session-9" }),
          ).toEqual({
            [CLIPROXY_PREFERRED_ACCOUNT_HEADER]: "auth-42",
            [CLIPROXY_PARENT_SESSION_ID_HEADER]: "parent-session-9",
          });
          expect(
            buildCliproxyPinHeaders("account@local.invalid", { parentSessionId: "parent-9" }),
          ).toEqual({
            [CLIPROXY_PARENT_SESSION_ID_HEADER]: "parent-9",
          });
          expect(readCliproxyAuthIdFromHeaders({ "x-cliproxy-auth-id": "auth-99" })).toBe(
            "auth-99",
          );
          expect(
            extractAntigravityRelayAccountFromStatus({
              headers: new Headers({ [CLIPROXY_AUTH_ID_HEADER]: "auth-hdr-1" }),
              body: { bound: true, email: "fallback@example.com" },
            }),
          ).toBe("auth-hdr-1");
          expect(
            extractAntigravityRelayAccountFromStatus({
              body: { bound: true, email: "alice@example.com" },
            }),
          ).toBe("alice@example.com");
          expect(
            extractAntigravityRelayAccountFromStatus({
              body: { bound: false, email: "alice@example.com" },
            }),
          ).toBeUndefined();
          expect(
            extractAntigravityRelayAccountFromStatus({
              body: { bound: true, email: "account@local.invalid" },
            }),
          ).toBeUndefined();
          expect(
            extractAntigravityRelayAccountFromLog(
              "I0101 server_oauth.go:92] applyAuthResult: email=bob@example.com, authMethod=oauth-personal",
            ),
          ).toBe("bob@example.com");
          expect(
            extractAntigravityRelayAccountFromLog(
              "I0101 server_oauth.go:92] applyAuthResult: email=account@local.invalid, authMethod=oauth-personal",
            ),
          ).toBeUndefined();

          // Live probe hits zero-upstream /agy/<instance>/status (never /oauth2/v2/userinfo).
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-verifier-relay-" });
          const acpDir = path.join(tempDir, "antigravity-acp");
          yield* fs.makeDirectory(acpDir, { recursive: true });
          yield* fs.writeFileString(
            path.join(acpDir, "antigravity-oauth-token"),
            JSON.stringify({
              token: { access_token: "relay-tok" },
              id_token_email: "account@local.invalid",
            }),
          );
          const requestedUrls: string[] = [];
          const discovered = yield* probeAntigravityRelayStatusAccount({
            env: {
              CLOUD_CODE_URL: "http://127.0.0.1:8317/agy/inst-1",
            },
            profileDirectory: tempDir,
            acpSessionId: "cascade-77",
            fetchFn: async (url, init) => {
              requestedUrls.push(String(url));
              expect(String(url)).toBe(
                "http://127.0.0.1:8317/agy/inst-1/status?cascade_id=cascade-77",
              );
              expect((init?.headers as Record<string, string>)?.Authorization).toBe(
                "Bearer relay-tok",
              );
              return new Response(
                JSON.stringify({
                  instance: "inst-1",
                  bound: true,
                  auth_id: "auth-from-status-body",
                  email: "body@example.com",
                }),
                {
                  status: 200,
                  headers: { [CLIPROXY_AUTH_ID_HEADER]: "auth-from-status-header" },
                },
              );
            },
          });
          expect(discovered).toBe("auth-from-status-header");
          expect(requestedUrls.some((url) => url.includes("/oauth2/v2/userinfo"))).toBe(false);
        }),
    );
  },
);

it.layer(McpToolkitSupport.makeMcpTestBaseLayer({ name: "verifier-task-list-sqlite" }))(
  "OrchestratorV2.updateThreadTaskList",
  (it) => {
    it.effect("supersedes older todo_list plans and updates the latest run's plan in place", () =>
      Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;

        const threadId = ThreadId.make("thread:sqlite-task-list");
        const run1 = makeRun(threadId, RunId.make("run:sq-1"), { ordinal: 1 });
        const run2 = makeRun(threadId, RunId.make("run:sq-2"), { ordinal: 2 });
        const oldPlanId = PlanId.make("plan:old-run-1");

        yield* eventSink.write({
          events: [
            {
              id: EventId.make("evt:sq-thread"),
              type: "thread.created",
              threadId,
              providerInstanceId: PROVIDER_INSTANCE_ID,
              occurredAt: NOW,
              payload: makeThread(threadId),
            },
            {
              id: EventId.make("evt:sq-run-1"),
              type: "run.created",
              threadId,
              runId: run1.id,
              providerInstanceId: PROVIDER_INSTANCE_ID,
              occurredAt: NOW,
              payload: run1,
            },
            {
              id: EventId.make("evt:sq-old-plan"),
              type: "plan.updated",
              threadId,
              runId: run1.id,
              nodeId: run1.rootNodeId!,
              providerInstanceId: PROVIDER_INSTANCE_ID,
              occurredAt: NOW,
              payload: {
                id: oldPlanId,
                threadId,
                runId: run1.id,
                nodeId: run1.rootNodeId!,
                kind: "todo_list",
                status: "active",
                steps: [{ id: "old-1", text: "Stale item", status: "pending" }],
                reportedByRunId: run1.id,
              },
            },
            {
              id: EventId.make("evt:sq-run-2"),
              type: "run.created",
              threadId,
              runId: run2.id,
              providerInstanceId: PROVIDER_INSTANCE_ID,
              occurredAt: NOW,
              payload: run2,
            },
          ],
        });

        const firstUpdate = yield* orchestrator.updateThreadTaskList({
          threadId,
          steps: [
            { text: "Write contracts", status: "completed" },
            { text: "Run tests", status: "pending" },
          ],
          explanation: "Remaining work identified by verifier",
        });
        expect(firstUpdate.status).toBe("active");
        expect(firstUpdate.planId).not.toBe(oldPlanId);

        const afterFirst = yield* projections.getThreadRecords(threadId, ["plans"]);
        const oldPlan = afterFirst.plans.find((plan) => plan.id === oldPlanId);
        const newPlan = afterFirst.plans.find((plan) => plan.id === firstUpdate.planId);
        expect(oldPlan?.status).toBe("superseded");
        expect(newPlan?.kind).toBe("todo_list");
        expect(newPlan?.runId).toBe(run2.id);
        expect(newPlan?.status).toBe("active");

        // Second update on the same run updates the plan in place.
        const secondUpdate = yield* orchestrator.updateThreadTaskList({
          threadId,
          steps: [
            { text: "Write contracts", status: "completed" },
            { text: "Run tests", status: "completed" },
          ],
        });
        expect(secondUpdate.planId).toBe(firstUpdate.planId);
        expect(secondUpdate.status).toBe("completed");

        const afterSecond = yield* projections.getThreadRecords(threadId, ["plans"]);
        const latestPlan = afterSecond.plans.find((plan) => plan.id === secondUpdate.planId);
        expect(latestPlan?.status).toBe("completed");
        if (latestPlan?.kind === "todo_list") {
          expect(latestPlan.steps).toHaveLength(2);
          expect(latestPlan.steps.every((step) => step.status === "completed")).toBe(true);
        }
      }),
    );
  },
);
