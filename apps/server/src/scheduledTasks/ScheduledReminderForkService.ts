import {
  CommandId,
  EventId,
  MessageId,
  type ProjectId,
  type RunId,
  type ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2AppThread,
  type OrchestrationV2Command,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  orchestrationV2SubagentDisplayStatus,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  buildScheduledReminderForkPrompt,
  DEFAULT_FORK_SCHEDULED_REMINDERS,
  FORK_SCHEDULED_REMINDERS_ENV,
  formatScheduledReminderHumanNoticeTitle,
  isScheduledReminderForkThreadId,
  SCHEDULED_REMINDER_AGENT_WAKE_MESSAGE_PREFIX,
  SCHEDULED_REMINDER_FORK_THREAD_ID_PREFIX,
  SCHEDULED_REMINDER_HUMAN_NOTICE_ID_PREFIX,
  type ScheduledReminderForkConfig,
  type ScheduledReminderHumanNoticeUrgency,
  type ScheduledReminderMessageHumanResult,
  type ScheduledReminderNotifyAgentResult,
} from "@t3tools/contracts/scheduledReminderFork";
import {
  type ScheduledTask,
  scheduledTaskEffectiveSendMode,
  type ScheduledTaskSendMode,
  scheduledTaskThreadMode,
} from "@t3tools/contracts/scheduledTask";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import {
  latestRootProviderFailure,
  orchestrationV2WorktreePending,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import {
  clearThreadAccountPin,
  latestForkableRun,
  providerThreadForRun,
  settleEphemeralFork,
} from "../orchestration-v2/forkHelpers.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { parseEnvBoolean, rememberBoundedSet, setBoundedMap } from "../util/boundedCollection.ts";

const MAX_REMEMBERED_FORK_OUTCOMES = 1_024;
const MAX_KNOWN_FORK_THREADS = 4_096;

export class ScheduledReminderForkConfigOverride extends Context.Reference<
  Partial<ScheduledReminderForkConfig> | undefined
>("t3/scheduledTasks/ScheduledReminderForkConfigOverride", {
  defaultValue: () => undefined,
}) {}

export type ScheduledReminderForkOutcome =
  | "active"
  | "silent_noop"
  | "notified_agent"
  | "messaged_human"
  | "notified_both"
  | "failed"
  | "abandoned"
  | "parent_closed"
  | "cancelled";

export interface ScheduledReminderForkSessionInfo {
  readonly forkThreadId: ThreadId;
  readonly parentThreadId: ThreadId;
  readonly projectId: ProjectId;
  readonly taskId: ScheduledTaskId;
  readonly taskTitle: string;
  readonly fireKey: string;
  readonly pinnedAccount: string | undefined;
  readonly agentNotified: boolean;
  readonly notifiedAgentMessageId: MessageId | null;
  readonly notifiedAgentRunId: RunId | null;
  readonly humanMessageCount: number;
  readonly postedHumanMessageIds: ReadonlyArray<MessageId>;
  readonly outcome: ScheduledReminderForkOutcome;
}

interface MutableReminderForkSession {
  readonly forkThreadId: ThreadId;
  readonly parentThreadId: ThreadId;
  readonly projectId: ProjectId;
  readonly taskId: ScheduledTaskId;
  readonly taskTitle: string;
  readonly sendMode: ScheduledTaskSendMode;
  readonly fireKey: string;
  readonly pinnedAccount: string | undefined;
  agentNotified: boolean;
  notifiedAgentMessageId: MessageId | null;
  notifiedAgentRunId: RunId | null;
  humanMessageCount: number;
  readonly postedHumanMessageIds: Array<MessageId>;
  outcome: ScheduledReminderForkOutcome;
  readonly handledForkRunIds: Set<RunId>;
}

export type ScheduledReminderForkSkipReason =
  | "disabled"
  | "unbound_task"
  | "thread_mode_not_continue"
  | "send_mode_not_fork_rejoin"
  | "webhook_task"
  | "target_is_reminder_fork"
  | "target_is_verifier_thread"
  | "parent_not_found"
  | "parent_closed"
  | "parent_moved"
  | "parent_side_chat"
  | "parent_subagent"
  | "parent_worktree_pending";

export interface ScheduledReminderForkEligibilityInput {
  readonly enabled: boolean;
  readonly task: Pick<ScheduledTask, "threadId" | "threadMode" | "sendMode" | "schedule">;
  readonly parentThread: OrchestrationV2AppThread | null;
  readonly parentWorktreePending: boolean;
}

export type ScheduledReminderForkEligibilityDecision =
  | { readonly eligible: true }
  | { readonly eligible: false; readonly reason: ScheduledReminderForkSkipReason };

export function evaluateScheduledReminderForkEligibility(
  input: ScheduledReminderForkEligibilityInput,
): ScheduledReminderForkEligibilityDecision {
  if (!input.enabled) {
    return { eligible: false, reason: "disabled" };
  }
  if (input.task.threadId === null) {
    return { eligible: false, reason: "unbound_task" };
  }
  if (scheduledTaskThreadMode(input.task) !== "continue") {
    return { eligible: false, reason: "thread_mode_not_continue" };
  }
  if (scheduledTaskEffectiveSendMode(input.task) !== "fork_rejoin") {
    return { eligible: false, reason: "send_mode_not_fork_rejoin" };
  }
  if (input.task.schedule.type === "webhook") {
    return { eligible: false, reason: "webhook_task" };
  }
  if (isScheduledReminderForkThreadId(input.task.threadId)) {
    return { eligible: false, reason: "target_is_reminder_fork" };
  }
  if (input.task.threadId.startsWith("t3-verifier:")) {
    return { eligible: false, reason: "target_is_verifier_thread" };
  }
  const parent = input.parentThread;
  if (parent === null) {
    return { eligible: false, reason: "parent_not_found" };
  }
  if (parent.deletedAt !== null || parent.archivedAt !== null) {
    return { eligible: false, reason: "parent_closed" };
  }
  if (parent.handoff?.state === "departing" || parent.handoff?.state === "departed") {
    return { eligible: false, reason: "parent_moved" };
  }
  if (parent.lineage.sideChat === true) {
    return { eligible: false, reason: "parent_side_chat" };
  }
  if (parent.lineage.relationshipToParent === "subagent" || parent.delegatedFrom !== undefined) {
    return { eligible: false, reason: "parent_subagent" };
  }
  if (input.parentWorktreePending) {
    return { eligible: false, reason: "parent_worktree_pending" };
  }
  return { eligible: true };
}

export function resolveForkScheduledRemindersEnabled(input: {
  readonly override?: boolean | undefined;
  readonly envValue?: string | undefined;
  readonly settingsValue?: boolean | undefined;
}): boolean {
  if (input.override !== undefined) return input.override;
  const fromEnv = parseEnvBoolean(input.envValue);
  if (fromEnv !== undefined) return fromEnv;
  if (typeof input.settingsValue === "boolean") return input.settingsValue;
  return DEFAULT_FORK_SCHEDULED_REMINDERS;
}

export interface BuildHumanOnlyReminderNoticeEventsInput {
  readonly parentThreadId: ThreadId;
  readonly forkThreadId: ThreadId;
  readonly taskId: ScheduledTaskId;
  readonly reminderTitle: string;
  readonly noticeKey: string;
  readonly text: string;
  readonly anchorRunId: RunId | null;
  readonly urgency?: ScheduledReminderHumanNoticeUrgency | undefined;
  readonly occurredAt: DateTime.Utc;
}

export interface BuiltHumanOnlyReminderNotice {
  readonly messageId: MessageId;
  readonly turnItemId: TurnItemId;
  readonly message: OrchestrationV2ConversationMessage;
  readonly turnItem: Extract<OrchestrationV2TurnItem, { readonly type: "assistant_message" }>;
  readonly events: readonly [OrchestrationV2DomainEvent, OrchestrationV2DomainEvent];
}

/**
 * Builds the `(message.updated, turn-item.updated)` pair for a human-only reminder notice.
 * Uses `assistant_message` + `delivery: "async"` with `t3-reminder-human:` IDs and no provider
 * refs so vanilla clients render it while handoff/recovery excludes it from provider context.
 */
export function buildHumanOnlyReminderNoticeEvents(
  input: BuildHumanOnlyReminderNoticeEventsInput,
): BuiltHumanOnlyReminderNotice {
  const messageId = MessageId.make(
    `${SCHEDULED_REMINDER_HUMAN_NOTICE_ID_PREFIX}${input.noticeKey}`,
  );
  const turnItemId = TurnItemId.make(
    `${SCHEDULED_REMINDER_HUMAN_NOTICE_ID_PREFIX}${input.noticeKey}`,
  );
  const title = formatScheduledReminderHumanNoticeTitle(input.reminderTitle, input.urgency);
  const message: OrchestrationV2ConversationMessage = {
    id: messageId,
    threadId: input.parentThreadId,
    runId: input.anchorRunId,
    nodeId: null,
    role: "assistant",
    text: input.text,
    attachments: [],
    streaming: false,
    createdBy: "system",
    creationSource: "server",
    scheduledTaskId: input.taskId,
    senderThreadId: input.forkThreadId,
    createdAt: input.occurredAt,
    updatedAt: input.occurredAt,
  };
  const turnItem: Extract<OrchestrationV2TurnItem, { readonly type: "assistant_message" }> = {
    id: turnItemId,
    threadId: input.parentThreadId,
    runId: input.anchorRunId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    // EventSink + TurnItemPositionStore allocates the real tail position within anchorRunId's range.
    ordinal: 0,
    status: "completed",
    title,
    startedAt: input.occurredAt,
    completedAt: input.occurredAt,
    updatedAt: input.occurredAt,
    type: "assistant_message",
    delivery: "async",
    messageId,
    text: input.text,
    streaming: false,
  };
  const runField = input.anchorRunId === null ? {} : { runId: input.anchorRunId };
  const events: readonly [OrchestrationV2DomainEvent, OrchestrationV2DomainEvent] = [
    {
      id: EventId.make(`event:reminder-human:message:${input.noticeKey}`),
      type: "message.updated",
      threadId: input.parentThreadId,
      ...runField,
      occurredAt: input.occurredAt,
      payload: message,
    },
    {
      id: EventId.make(`event:reminder-human:item:${input.noticeKey}`),
      type: "turn-item.updated",
      threadId: input.parentThreadId,
      ...runField,
      occurredAt: input.occurredAt,
      payload: turnItem,
    },
  ];
  return { messageId, turnItemId, message, turnItem, events };
}

function toSessionInfo(session: MutableReminderForkSession): ScheduledReminderForkSessionInfo {
  return {
    forkThreadId: session.forkThreadId,
    parentThreadId: session.parentThreadId,
    projectId: session.projectId,
    taskId: session.taskId,
    taskTitle: session.taskTitle,
    fireKey: session.fireKey,
    pinnedAccount: session.pinnedAccount,
    agentNotified: session.agentNotified,
    notifiedAgentMessageId: session.notifiedAgentMessageId,
    notifiedAgentRunId: session.notifiedAgentRunId,
    humanMessageCount: session.humanMessageCount,
    postedHumanMessageIds: [...session.postedHumanMessageIds],
    outcome: session.outcome,
  };
}

function deliveryFromStoredEvents(
  dispatched: Orchestrator.OrchestratorV2DispatchResult,
  messageId: MessageId,
): {
  readonly runId: RunId | null;
  readonly delivery: ScheduledReminderNotifyAgentResult["delivery"];
} {
  let createdRun: OrchestrationV2Run | undefined;
  let userMessageItem:
    | Extract<OrchestrationV2TurnItem, { readonly type: "user_message" }>
    | undefined;
  for (const stored of dispatched.storedEvents) {
    if (stored.event.type === "run.created") {
      createdRun = stored.event.payload;
    } else if (
      stored.event.type === "turn-item.updated" &&
      stored.event.payload.type === "user_message" &&
      stored.event.payload.messageId === messageId
    ) {
      userMessageItem = stored.event.payload;
    }
  }
  const runId = createdRun?.id ?? userMessageItem?.runId ?? null;
  if (userMessageItem?.inputIntent === "turn_start") {
    return { runId, delivery: "started" };
  }
  if (userMessageItem?.inputIntent === "steer") {
    return { runId, delivery: "steered" };
  }
  if (userMessageItem?.inputIntent === "queued_turn" || createdRun?.status === "queued") {
    return { runId, delivery: "queued" };
  }
  return { runId, delivery: createdRun === undefined ? null : "started" };
}

export interface DispatchForkedReminderInput {
  readonly task: ScheduledTask;
  readonly parentThreadId: ThreadId;
  readonly prompt: string;
  readonly fireKey: string;
  readonly commandId: CommandId;
  readonly messageId: MessageId;
}

export type DispatchForkedReminderResult =
  | {
      readonly _tag: "forked";
      readonly forkThreadId: ThreadId;
      readonly parentThreadId: ThreadId;
      readonly pinnedAccount: string | undefined;
    }
  | {
      readonly _tag: "fallback";
      readonly reason: ScheduledReminderForkSkipReason;
    };

export interface ScheduledReminderForkServiceShape {
  readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  readonly handleEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  readonly isEnabled: () => Effect.Effect<boolean>;
  readonly hasActiveForkForTask: (taskId: ScheduledTaskId) => Effect.Effect<boolean>;
  readonly getForkSession: (
    forkThreadId: ThreadId,
  ) => Effect.Effect<ScheduledReminderForkSessionInfo | undefined>;
  readonly getForkOutcome: (
    forkThreadId: ThreadId,
  ) => Effect.Effect<ScheduledReminderForkOutcome | undefined>;
  readonly isReminderForkThread: (threadId: ThreadId) => Effect.Effect<boolean>;
  readonly dispatchForkedReminder: (
    input: DispatchForkedReminderInput,
  ) => Effect.Effect<DispatchForkedReminderResult, Orchestrator.OrchestratorV2Error>;
  readonly notifyAgent: (input: {
    readonly forkThreadId: ThreadId;
    readonly message: string;
    readonly urgency?: "normal" | "urgent" | undefined;
  }) => Effect.Effect<ScheduledReminderNotifyAgentResult, OrchestratorMcpFailure>;
  readonly messageHuman: (input: {
    readonly forkThreadId: ThreadId;
    readonly message: string;
    readonly title?: string | undefined;
    readonly urgency?: ScheduledReminderHumanNoticeUrgency | undefined;
  }) => Effect.Effect<ScheduledReminderMessageHumanResult, OrchestratorMcpFailure>;
  readonly cancelForksForTask: (taskId: ScheduledTaskId) => Effect.Effect<void>;
  readonly cancelForksForParentThread: (parentThreadId: ThreadId) => Effect.Effect<void>;
}

export class ScheduledReminderForkService extends Context.Service<
  ScheduledReminderForkService,
  ScheduledReminderForkServiceShape
>()("t3/scheduledTasks/ScheduledReminderForkService") {}

const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const settingsService = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const pinStore = yield* CliproxyAccountPinStore;
  const configOverride = yield* ScheduledReminderForkConfigOverride;

  const activeSessionsByFork = new Map<ThreadId, MutableReminderForkSession>();
  const activeForksByTask = new Map<ScheduledTaskId, Set<ThreadId>>();
  const activeForksByParent = new Map<ThreadId, Set<ThreadId>>();
  const knownForkThreads = new Set<ThreadId>();
  const recentOutcomesByFork = new Map<ThreadId, ScheduledReminderForkOutcome>();

  const registerActiveSession = (session: MutableReminderForkSession) => {
    rememberBoundedSet(knownForkThreads, session.forkThreadId, MAX_KNOWN_FORK_THREADS);
    activeSessionsByFork.set(session.forkThreadId, session);
    let taskForks = activeForksByTask.get(session.taskId);
    if (taskForks === undefined) {
      taskForks = new Set();
      activeForksByTask.set(session.taskId, taskForks);
    }
    taskForks.add(session.forkThreadId);
    let parentForks = activeForksByParent.get(session.parentThreadId);
    if (parentForks === undefined) {
      parentForks = new Set();
      activeForksByParent.set(session.parentThreadId, parentForks);
    }
    parentForks.add(session.forkThreadId);
  };

  const unregisterActiveSession = (session: MutableReminderForkSession) => {
    activeSessionsByFork.delete(session.forkThreadId);
    const taskForks = activeForksByTask.get(session.taskId);
    if (taskForks !== undefined) {
      taskForks.delete(session.forkThreadId);
      if (taskForks.size === 0) activeForksByTask.delete(session.taskId);
    }
    const parentForks = activeForksByParent.get(session.parentThreadId);
    if (parentForks !== undefined) {
      parentForks.delete(session.forkThreadId);
      if (parentForks.size === 0) activeForksByParent.delete(session.parentThreadId);
    }
  };

  const isEnabled = Effect.fn("ScheduledReminderForkService.isEnabled")(function* () {
    const env = yield* HostProcess.Environment;
    const settingsValue = Option.isSome(settingsService)
      ? yield* settingsService.value.getSettings.pipe(
          Effect.map(
            (settings) =>
              (settings as { readonly forkScheduledReminders?: boolean }).forkScheduledReminders,
          ),
          Effect.orElseSucceed(() => undefined),
        )
      : undefined;
    return resolveForkScheduledRemindersEnabled({
      override: configOverride?.enabled,
      envValue: env[FORK_SCHEDULED_REMINDERS_ENV],
      settingsValue,
    });
  });

  const requireActiveSession = (forkThreadId: ThreadId) => {
    const session = activeSessionsByFork.get(forkThreadId);
    if (session === undefined) {
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "This tool is only available to an active forked scheduled reminder session.",
        }),
      );
    }
    return Effect.succeed(session);
  };

  const finalizeForkSession = Effect.fn("ScheduledReminderForkService.finalizeForkSession")(
    function* (
      session: MutableReminderForkSession,
      options: { readonly stopIfActive?: boolean; readonly stopReason?: string } = {},
    ) {
      unregisterActiveSession(session);
      setBoundedMap(
        recentOutcomesByFork,
        session.forkThreadId,
        session.outcome,
        MAX_REMEMBERED_FORK_OUTCOMES,
      );
      yield* settleEphemeralFork({
        dispatch: orchestrator.dispatch,
        pinStore,
        forkThreadId: session.forkThreadId,
        commandPrefix: `server:reminder-fork:${session.forkThreadId}`,
        stopIfActive: options.stopIfActive,
        stopReason: options.stopReason ?? "Forked scheduled reminder cancelled.",
        stopCommandId: CommandId.make(
          `server:reminder-fork-stop:${session.forkThreadId}:${session.outcome}`,
        ),
        settleCommandId: CommandId.make(`server:reminder-fork-settle:${session.forkThreadId}`),
      });
    },
  );

  const handleForkRunUpdated = Effect.fn("ScheduledReminderForkService.handleForkRunUpdated")(
    function* (session: MutableReminderForkSession, run: OrchestrationV2Run) {
      if (
        run.status === "preparing" ||
        run.status === "queued" ||
        run.status === "starting" ||
        run.status === "running" ||
        run.status === "waiting"
      ) {
        return;
      }

      if (run.status === "failed") {
        const records = yield* orchestrator
          .getThreadRecords(session.forkThreadId, ["turnItems"], {
            turnItemRunId: run.id,
            turnItemTypes: ["error"],
          })
          .pipe(Effect.orElseSucceed(() => undefined));
        const failure =
          records === undefined ? null : latestRootProviderFailure(run, records.turnItems);
        const isUsageLimit =
          failure?.class === "usage_limit" || records?.thread.limitRecovery?.runId === run.id;
        if (isUsageLimit) {
          // Leave the forked reminder active, unarchived, and pinned so T3's normal limitRecovery
          // resumes it when quota or CLIProxy route availability returns.
          yield* Effect.logDebug(
            "forked scheduled reminder hit usage limit; deferring to limit recovery",
            {
              forkThreadId: session.forkThreadId,
              parentThreadId: session.parentThreadId,
              taskId: session.taskId,
              runId: run.id,
            },
          );
          return;
        }
        session.outcome = "failed";
        yield* finalizeForkSession(session);
        return;
      }

      if (
        run.status === "interrupted" ||
        run.status === "cancelled" ||
        run.status === "rolled_back"
      ) {
        if (session.outcome === "active") {
          session.outcome = "abandoned";
        }
        yield* finalizeForkSession(session);
        return;
      }

      // status === "completed"
      if (
        !run.checkpointId &&
        (yield* orchestrator
          .hasUnsettledCheckpointCapture(session.forkThreadId)
          .pipe(Effect.orElseSucceed(() => false)))
      ) {
        return;
      }
      if (session.handledForkRunIds.has(run.id)) return;
      session.handledForkRunIds.add(run.id);

      const records = yield* orchestrator
        .getThreadRecords(session.forkThreadId, ["runs", "runtimeRequests", "subagents"])
        .pipe(Effect.orElseSucceed(() => undefined));
      if (records !== undefined) {
        const hasMoreWork =
          records.runs.some(
            (candidate) =>
              candidate.id !== run.id &&
              (candidate.status === "preparing" ||
                candidate.status === "queued" ||
                candidate.status === "starting" ||
                candidate.status === "running" ||
                candidate.status === "waiting"),
          ) ||
          records.runtimeRequests.some((request) => request.status === "pending") ||
          records.subagents.some(
            (subagent) =>
              isOrchestrationV2WorkActive(orchestrationV2SubagentDisplayStatus(subagent)) ||
              subagent.completionDelivery?.state === "pending",
          );
        if (hasMoreWork) {
          return;
        }
      }

      if (session.agentNotified && session.humanMessageCount > 0) {
        session.outcome = "notified_both";
      } else if (session.agentNotified) {
        session.outcome = "notified_agent";
      } else if (session.humanMessageCount > 0) {
        session.outcome = "messaged_human";
      } else {
        // Everything is green: silent no-op, notify neither main agent nor human.
        session.outcome = "silent_noop";
      }
      yield* finalizeForkSession(session);
    },
  );

  const cancelForksForParentThread: ScheduledReminderForkServiceShape["cancelForksForParentThread"] =
    Effect.fn("ScheduledReminderForkService.cancelForksForParentThread")(
      function* (parentThreadId) {
        const forkIds = [...(activeForksByParent.get(parentThreadId) ?? [])];
        for (const forkThreadId of forkIds) {
          const session = activeSessionsByFork.get(forkThreadId);
          if (session === undefined) continue;
          session.outcome = "parent_closed";
          yield* finalizeForkSession(session, {
            stopIfActive: true,
            stopReason: "Parent thread was archived or deleted.",
          });
        }
      },
    );

  const cancelForksForTask: ScheduledReminderForkServiceShape["cancelForksForTask"] = Effect.fn(
    "ScheduledReminderForkService.cancelForksForTask",
  )(function* (taskId) {
    const forkIds = [...(activeForksByTask.get(taskId) ?? [])];
    for (const forkThreadId of forkIds) {
      const session = activeSessionsByFork.get(forkThreadId);
      if (session === undefined) continue;
      session.outcome = "cancelled";
      yield* finalizeForkSession(session, {
        stopIfActive: true,
        stopReason: "Scheduled task was deleted.",
      });
    }
  });

  const handleEvent: ScheduledReminderForkServiceShape["handleEvent"] = Effect.fn(
    "ScheduledReminderForkService.handleEvent",
  )(
    function* (event) {
      if (event.type === "thread.archived" || event.type === "thread.deleted") {
        if (activeForksByParent.has(event.threadId)) {
          yield* cancelForksForParentThread(event.threadId);
        }
        return;
      }
      if (event.type !== "run.updated") return;
      const activeSession = activeSessionsByFork.get(event.threadId);
      if (activeSession === undefined) return;
      yield* handleForkRunUpdated(activeSession, event.payload);
    },
    (effect, event) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("forked scheduled reminder event handling failed", {
            threadId: event.threadId,
            eventType: event.type,
            cause,
          }),
        ),
      ),
  );

  const reactionKeyFor = (event: OrchestrationV2DomainEvent): ThreadId | null => {
    if (
      event.type !== "run.updated" &&
      event.type !== "thread.archived" &&
      event.type !== "thread.deleted"
    ) {
      return null;
    }
    const activeFork = activeSessionsByFork.get(event.threadId);
    if (activeFork !== undefined) return activeFork.parentThreadId;
    if (
      (event.type === "thread.archived" || event.type === "thread.deleted") &&
      activeForksByParent.has(event.threadId)
    ) {
      return event.threadId;
    }
    return null;
  };

  const start: ScheduledReminderForkServiceShape["start"] = Effect.fn(
    "ScheduledReminderForkService.start",
  )(function* () {
    const reactions = yield* KeyedLock.makeRunner<ThreadId>();
    yield* forkParked(
      Stream.runForEach(orchestrator.streamReactorEvents("lifecycle"), (event) => {
        const key = reactionKeyFor(event);
        return key === null ? Effect.void : reactions.run(key, handleEvent(event));
      }),
    );
  });

  const dispatchForkedReminder: ScheduledReminderForkServiceShape["dispatchForkedReminder"] =
    Effect.fn("ScheduledReminderForkService.dispatchForkedReminder")(function* (input) {
      const enabled = yield* isEnabled();
      if (!enabled) {
        return { _tag: "fallback", reason: "disabled" } as const;
      }
      const parentRecords = yield* orchestrator
        .getThreadRecords(input.parentThreadId, ["runs", "providerThreads", "attempts"])
        .pipe(Effect.orElseSucceed(() => undefined));
      const parentThread = parentRecords?.thread ?? null;
      const parentWorktreePending =
        parentRecords === undefined
          ? false
          : orchestrationV2WorktreePending(parentRecords.thread.worktreePath, parentRecords.runs);
      const decision = evaluateScheduledReminderForkEligibility({
        enabled,
        task: input.task,
        parentThread,
        parentWorktreePending,
      });
      if (!decision.eligible) {
        return { _tag: "fallback", reason: decision.reason } as const;
      }
      const liveParent = parentThread!;
      const forkThreadId = ThreadId.make(
        `${SCHEDULED_REMINDER_FORK_THREAD_ID_PREFIX}${input.fireKey}`,
      );
      const pinnedAccount = yield* pinStore
        .resolveBoundAccount(input.parentThreadId)
        .pipe(Effect.orElseSucceed(() => undefined));

      const session: MutableReminderForkSession = {
        forkThreadId,
        parentThreadId: input.parentThreadId,
        projectId: liveParent.projectId,
        taskId: input.task.id,
        taskTitle: input.task.title,
        sendMode: scheduledTaskEffectiveSendMode(input.task),
        fireKey: input.fireKey,
        pinnedAccount,
        agentNotified: false,
        notifiedAgentMessageId: null,
        notifiedAgentRunId: null,
        humanMessageCount: 0,
        postedHumanMessageIds: [],
        outcome: "active",
        handledForkRunIds: new Set(),
      };
      registerActiveSession(session);
      if (pinnedAccount !== undefined) {
        pinStore.pinThreadAccount(forkThreadId, pinnedAccount);
      }

      const rollbackFork = Effect.sync(() => {
        unregisterActiveSession(session);
        clearThreadAccountPin(pinStore, forkThreadId);
      });

      const forkableRun =
        parentRecords === undefined ? undefined : latestForkableRun(parentRecords.runs);
      const hasProviderBackedForkSource =
        parentRecords !== undefined &&
        forkableRun !== undefined &&
        providerThreadForRun(parentRecords, forkableRun) !== undefined;
      const forkSourcePoint = hasProviderBackedForkSource
        ? forkableRun.checkpointId !== null
          ? ({ type: "latest_stable" } as const)
          : ({ type: "run", runId: forkableRun.id } as const)
        : ({ type: "latest_stable" } as const);

      const forkExit = yield* Effect.exit(
        orchestrator.dispatch({
          type: "thread.fork",
          commandId: CommandId.make(`server:reminder-fork:${input.fireKey}`),
          sourceThreadId: input.parentThreadId,
          targetThreadId: forkThreadId,
          sourcePoint: forkSourcePoint,
          title: `[Reminder] ${input.task.title}`,
          asSubagent: true,
          // Orchestrator requires sideChat alongside latest_stable when no provider-backed source
          // run exists yet (digest fallback on Turn 1 / 0-run threads).
          ...(hasProviderBackedForkSource ? {} : { sideChat: true }),
          createdBy: "system",
          creationSource: "server",
        }),
      );
      if (forkExit._tag === "Failure") {
        yield* rollbackFork;
        return yield* Effect.failCause(forkExit.cause);
      }

      const promptText = buildScheduledReminderForkPrompt({
        taskTitle: input.task.title,
        parentThreadId: input.parentThreadId,
        reminderPrompt: input.prompt,
      });
      const promptExit = yield* Effect.exit(
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: input.commandId,
          messageId: input.messageId,
          scheduledTaskId: input.task.id,
          threadId: forkThreadId,
          text: promptText,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: input.task.createdBy,
          creationSource: input.task.creationSource,
        }),
      );
      if (promptExit._tag === "Failure") {
        session.outcome = "abandoned";
        yield* finalizeForkSession(session);
        return yield* Effect.failCause(promptExit.cause);
      }

      return {
        _tag: "forked",
        forkThreadId,
        parentThreadId: input.parentThreadId,
        pinnedAccount,
      } as const;
    });

  const notifyAgent: ScheduledReminderForkServiceShape["notifyAgent"] = Effect.fn(
    "ScheduledReminderForkService.notifyAgent",
  )(function* (input) {
    const session = yield* requireActiveSession(input.forkThreadId);
    if (session.agentNotified) {
      return {
        status: "already_sent",
        parentThreadId: session.parentThreadId,
        messageId: session.notifiedAgentMessageId,
        runId: session.notifiedAgentRunId,
        delivery: null,
      } satisfies ScheduledReminderNotifyAgentResult;
    }
    const parentRecords = yield* orchestrator
      .getThreadRecords(session.parentThreadId, ["runs"])
      .pipe(Effect.orElseSucceed(() => undefined));
    if (
      parentRecords === undefined ||
      parentRecords.thread.deletedAt !== null ||
      parentRecords.thread.archivedAt !== null ||
      parentRecords.thread.handoff?.state === "departed"
    ) {
      return {
        status: "parent_unavailable",
        parentThreadId: session.parentThreadId,
        messageId: null,
        runId: null,
        delivery: null,
      } satisfies ScheduledReminderNotifyAgentResult;
    }

    const messageId = MessageId.make(
      `${SCHEDULED_REMINDER_AGENT_WAKE_MESSAGE_PREFIX}${session.fireKey}`,
    );
    const wantsAutoSteer = input.urgency === "urgent" || session.sendMode === "auto";
    const runningRun = wantsAutoSteer
      ? parentRecords.runs.findLast((candidate) => candidate.status === "running")
      : undefined;

    const buildCommand = (
      commandId: CommandId,
      dispatchMode: Extract<
        OrchestrationV2Command,
        { readonly type: "message.dispatch" }
      >["dispatchMode"],
      withAutoIntent: boolean,
    ): Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }> => ({
      type: "message.dispatch",
      commandId,
      messageId,
      threadId: session.parentThreadId,
      scheduledTaskId: session.taskId,
      senderThreadId: session.forkThreadId,
      text: input.message.trim(),
      attachments: [],
      ...(withAutoIntent ? { deliveryIntent: "auto" as const } : {}),
      dispatchMode,
      createdBy: "agent",
      creationSource: "server",
    });

    const queueCommandId = CommandId.make(`server:reminder-notify-agent:${session.fireKey}`);
    const steerCommandId = CommandId.make(`server:reminder-notify-agent:${session.fireKey}:steer`);

    const dispatched = yield* (
      runningRun === undefined
        ? orchestrator.dispatch(buildCommand(queueCommandId, { type: "queue_after_active" }, false))
        : orchestrator
            .dispatch(
              buildCommand(
                steerCommandId,
                { type: "steer_active", targetRunId: runningRun.id },
                true,
              ),
            )
            .pipe(
              Effect.catchTags({
                OrchestratorDispatchError: () =>
                  orchestrator.dispatch(
                    buildCommand(queueCommandId, { type: "queue_after_active" }, false),
                  ),
              }),
            )
    ).pipe(
      Effect.mapError(
        (error) =>
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: `Could not notify main thread: ${error.message}`,
          }),
      ),
    );

    const { runId, delivery } = deliveryFromStoredEvents(dispatched, messageId);
    session.agentNotified = true;
    session.notifiedAgentMessageId = messageId;
    session.notifiedAgentRunId = runId;
    return {
      status: "sent",
      parentThreadId: session.parentThreadId,
      messageId,
      runId,
      delivery,
    } satisfies ScheduledReminderNotifyAgentResult;
  });

  const messageHuman: ScheduledReminderForkServiceShape["messageHuman"] = Effect.fn(
    "ScheduledReminderForkService.messageHuman",
  )(function* (input) {
    const session = yield* requireActiveSession(input.forkThreadId);
    const parentRecords = yield* orchestrator
      .getThreadRecords(session.parentThreadId, ["runs"])
      .pipe(Effect.orElseSucceed(() => undefined));
    if (
      parentRecords === undefined ||
      parentRecords.thread.deletedAt !== null ||
      parentRecords.thread.archivedAt !== null ||
      parentRecords.thread.handoff?.state === "departed"
    ) {
      return {
        status: "parent_unavailable",
        parentThreadId: session.parentThreadId,
        messageId: null,
        turnItemId: null,
        humanOnly: true,
        excludeFromProviderContext: true,
      } satisfies ScheduledReminderMessageHumanResult;
    }

    const anchorRun = parentRecords.runs
      .filter((run) => run.status !== "rolled_back" && run.startedAt !== null)
      .toSorted((left, right) => left.ordinal - right.ordinal)
      .at(-1);
    const now = yield* DateTime.now;
    const sequence = session.humanMessageCount + 1;
    const built = buildHumanOnlyReminderNoticeEvents({
      parentThreadId: session.parentThreadId,
      forkThreadId: session.forkThreadId,
      taskId: session.taskId,
      reminderTitle: input.title?.trim() || session.taskTitle,
      noticeKey: `${session.fireKey}:${sequence}`,
      text: input.message.trim(),
      anchorRunId: anchorRun?.id ?? null,
      urgency: input.urgency,
      occurredAt: now,
    });

    yield* eventSink.write({ events: built.events }).pipe(
      Effect.mapError(
        (error) =>
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: `Could not post human-only reminder message: ${error.message}`,
          }),
      ),
    );

    session.humanMessageCount = sequence;
    session.postedHumanMessageIds.push(built.messageId);
    return {
      status: "posted",
      parentThreadId: session.parentThreadId,
      messageId: built.messageId,
      turnItemId: built.turnItemId,
      humanOnly: true,
      excludeFromProviderContext: true,
    } satisfies ScheduledReminderMessageHumanResult;
  });

  const hasActiveForkForTask: ScheduledReminderForkServiceShape["hasActiveForkForTask"] = (
    taskId,
  ) => Effect.sync(() => (activeForksByTask.get(taskId)?.size ?? 0) > 0);

  const getForkSession: ScheduledReminderForkServiceShape["getForkSession"] = (forkThreadId) =>
    Effect.sync(() => {
      const session = activeSessionsByFork.get(forkThreadId);
      return session === undefined ? undefined : toSessionInfo(session);
    });

  const getForkOutcome: ScheduledReminderForkServiceShape["getForkOutcome"] = (forkThreadId) =>
    Effect.sync(
      () =>
        activeSessionsByFork.get(forkThreadId)?.outcome ?? recentOutcomesByFork.get(forkThreadId),
    );

  const isReminderForkThread: ScheduledReminderForkServiceShape["isReminderForkThread"] = (
    threadId,
  ) =>
    Effect.sync(
      () =>
        isScheduledReminderForkThreadId(threadId) ||
        knownForkThreads.has(threadId) ||
        activeSessionsByFork.has(threadId),
    );

  return ScheduledReminderForkService.of({
    start,
    handleEvent,
    isEnabled,
    hasActiveForkForTask,
    getForkSession,
    getForkOutcome,
    isReminderForkThread,
    dispatchForkedReminder,
    notifyAgent,
    messageHuman,
    cancelForksForTask,
    cancelForksForParentThread,
  });
});

export const layer = Layer.effect(ScheduledReminderForkService, make);
