import {
  ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
  buildTurnCompletionVerifierInitialPrompt,
  buildTurnCompletionVerifierReminderPrompt,
  CommandId,
  DEFAULT_TURN_COMPLETION_VERIFIER_CONFIG,
  isCompactionCommandMessage,
  isOrchestrationV2WorkActive,
  isTurnCompletionVerifierThreadId,
  MessageId,
  orchestrationV2SubagentDisplayStatus,
  OrchestratorMcpFailure,
  scheduledTaskThreadMode,
  ThreadId,
  TURN_COMPLETION_VERIFIER_ENABLED_ENV,
  TURN_COMPLETION_VERIFIER_MAX_CONTINUATIONS_ENV,
  TURN_COMPLETION_VERIFIER_MAX_FOLLOWUPS_ENV,
  TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL,
  TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX,
  type OrchestrationV2AppThread,
  type OrchestrationV2ContextTransfer,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
  type RunId,
  type ScheduledTask,
  type TurnCompletionVerifierConfig,
  type TurnCompletionVerifierDoneResult,
  type TurnCompletionVerifierMessageParentResult,
  type TurnCompletionVerifierTaskStepInput,
  type TurnCompletionVerifierUpdateTaskListResult,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import {
  backgroundWorkNeedsUserAction,
  derivePendingBackgroundWork,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import {
  latestExecutedRun,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as SelfForkService from "./SelfForkService.ts";

const VERIFIER_CONTINUATION_MESSAGE_PREFIX = "t3-verifier-continue:";
const MAX_REMEMBERED_VERIFIED_RUNS = 4_096;

export class TurnCompletionVerifierConfigOverride extends Context.Reference<
  Partial<TurnCompletionVerifierConfig> | undefined
>("t3/orchestration-v2/TurnCompletionVerifierConfigOverride", {
  defaultValue: () => undefined,
}) {}

export interface TurnCompletionVerifierSessionInfo {
  readonly verifierThreadId: ThreadId;
  readonly parentThreadId: ThreadId;
  readonly parentRunId: RunId;
  readonly pinnedAccount: string | undefined;
  readonly taskListUpdated: boolean;
  readonly parentMessaged: boolean;
  readonly followUpCount: number;
  readonly outcome: "active" | "done" | "continued" | "superseded" | "exhausted" | "abandoned";
}

interface MutableVerifierSession {
  readonly verifierThreadId: ThreadId;
  readonly parentThreadId: ThreadId;
  readonly parentRunId: RunId;
  readonly pinnedAccount: string | undefined;
  taskListUpdated: boolean;
  parentMessaged: boolean;
  dispatchedParentMessageId: MessageId | undefined;
  dispatchedParentRunId: RunId | null;
  followUpCount: number;
  outcome: TurnCompletionVerifierSessionInfo["outcome"];
  readonly handledVerifierRunIds: Set<RunId>;
}

export type TurnCompletionVerifierSkipReason =
  | "verifier_thread"
  | "side_chat"
  | "subagent_or_workflow"
  | "thread_closed"
  | "already_verified"
  | "verifier_already_active"
  | "run_not_completed"
  | "usage_limit"
  | "active_or_queued_runs"
  | "not_latest_run"
  | "checkpoint_pending"
  | "restart_continuation_pending"
  | "compaction_run"
  | "yielded_for_fork"
  | "pending_runtime_request"
  | "active_subagents"
  | "pending_background_work"
  | "pending_scheduled_timer"
  | "pending_merge_back"
  | "continuation_cap_reached";

export interface TurnCompletionVerifierTriggerInput {
  readonly thread: OrchestrationV2AppThread;
  readonly completedRun: OrchestrationV2Run;
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
  readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
  readonly runtimeRequests: ReadonlyArray<OrchestrationV2RuntimeRequest>;
  readonly subagents: ReadonlyArray<OrchestrationV2Subagent>;
  readonly turnItems: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly contextTransfers: ReadonlyArray<OrchestrationV2ContextTransfer>;
  readonly scheduledTasks: ReadonlyArray<ScheduledTask>;
  readonly restartContinuationPending: boolean;
  readonly hasUnsettledCheckpointCapture: boolean;
  readonly isKnownVerifierThread: boolean;
  readonly hasActiveVerifier: boolean;
  readonly alreadyVerifiedRun: boolean;
  readonly maxContinuationsPerUserTurn: number;
  readonly nowMs: number;
}

export type TurnCompletionVerifierTriggerDecision =
  | { readonly eligible: true }
  | { readonly eligible: false; readonly reason: TurnCompletionVerifierSkipReason };

export function countVerifierContinuationsSinceLastUserMessage(
  messages: ReadonlyArray<
    Pick<OrchestrationV2ConversationMessage, "id" | "role" | "createdBy" | "createdAt">
  >,
): number {
  const ordered = messages
    .filter((message) => message.role === "user")
    .toSorted((left, right) => {
      const diff = DateTime.toEpochMillis(left.createdAt) - DateTime.toEpochMillis(right.createdAt);
      return diff !== 0 ? diff : left.id.localeCompare(right.id);
    });
  let count = 0;
  for (let index = ordered.length - 1; index >= 0; index -= 1) {
    const message = ordered[index]!;
    if (message.id.startsWith(VERIFIER_CONTINUATION_MESSAGE_PREFIX)) {
      count += 1;
      continue;
    }
    if (message.createdBy === "user") {
      break;
    }
  }
  return count;
}

export function evaluateTurnCompletionVerifierTrigger(
  input: TurnCompletionVerifierTriggerInput,
): TurnCompletionVerifierTriggerDecision {
  const { thread, completedRun } = input;
  if (isTurnCompletionVerifierThreadId(thread.id) || input.isKnownVerifierThread) {
    return { eligible: false, reason: "verifier_thread" };
  }
  if (thread.lineage.sideChat === true) {
    return { eligible: false, reason: "side_chat" };
  }
  if (
    thread.lineage.relationshipToParent === "subagent" ||
    thread.delegatedFrom !== undefined ||
    thread.lineage.workflowStep === true
  ) {
    return { eligible: false, reason: "subagent_or_workflow" };
  }
  if (
    thread.deletedAt !== null ||
    thread.archivedAt !== null ||
    thread.settledAt !== null ||
    thread.settledOverride === "settled"
  ) {
    return { eligible: false, reason: "thread_closed" };
  }
  if (input.alreadyVerifiedRun) {
    return { eligible: false, reason: "already_verified" };
  }
  if (input.hasActiveVerifier) {
    return { eligible: false, reason: "verifier_already_active" };
  }
  if (completedRun.status !== "completed") {
    return { eligible: false, reason: "run_not_completed" };
  }
  if (
    thread.limitRecovery?.runId === completedRun.id ||
    latestRootProviderFailure(completedRun, input.turnItems)?.class === "usage_limit"
  ) {
    return { eligible: false, reason: "usage_limit" };
  }
  if (
    input.runs.some(
      (run) =>
        run.status === "preparing" ||
        run.status === "queued" ||
        run.status === "starting" ||
        run.status === "running" ||
        run.status === "waiting",
    )
  ) {
    return { eligible: false, reason: "active_or_queued_runs" };
  }
  const nonRolledBack = input.runs.filter((run) => run.status !== "rolled_back");
  const latest = latestExecutedRun(nonRolledBack);
  if (latest?.id !== completedRun.id) {
    return { eligible: false, reason: "not_latest_run" };
  }
  if (!completedRun.checkpointId && input.hasUnsettledCheckpointCapture) {
    return { eligible: false, reason: "checkpoint_pending" };
  }
  if (input.restartContinuationPending) {
    return { eligible: false, reason: "restart_continuation_pending" };
  }
  const triggerMessage = input.messages.find(
    (message) => message.id === completedRun.userMessageId,
  );
  if (triggerMessage !== undefined && isCompactionCommandMessage(triggerMessage)) {
    return { eligible: false, reason: "compaction_run" };
  }
  const yieldedForFork =
    input.messages.some(
      (message) =>
        message.role === "user" &&
        message.runId === completedRun.id &&
        message.text.trim() === ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
    ) ||
    input.turnItems.some(
      (item) =>
        item.type === "user_message" &&
        item.runId === completedRun.id &&
        item.text.trim() === ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
    );
  if (yieldedForFork) {
    return { eligible: false, reason: "yielded_for_fork" };
  }
  if (input.runtimeRequests.some((request) => request.status === "pending")) {
    return { eligible: false, reason: "pending_runtime_request" };
  }
  if (
    input.subagents.some(
      (subagent) =>
        isOrchestrationV2WorkActive(orchestrationV2SubagentDisplayStatus(subagent)) ||
        subagent.completionDelivery?.state === "pending",
    )
  ) {
    return { eligible: false, reason: "active_subagents" };
  }
  const pendingBackground = derivePendingBackgroundWork({
    latestRun: completedRun,
    runs: nonRolledBack,
    providerThreads: input.providerThreads,
    turnItems: input.turnItems,
    activeProviderThreadId: thread.activeProviderThreadId,
    pullRequests: thread.pullRequests,
  });
  if (pendingBackground.length > 0 || backgroundWorkNeedsUserAction(pendingBackground)) {
    return { eligible: false, reason: "pending_background_work" };
  }
  if (
    input.scheduledTasks.some(
      (task) =>
        task.enabled &&
        task.threadId === thread.id &&
        scheduledTaskThreadMode(task) === "continue" &&
        task.schedule.type === "once" &&
        task.nextRunAt !== null &&
        Date.parse(task.nextRunAt) >= input.nowMs,
    )
  ) {
    return { eligible: false, reason: "pending_scheduled_timer" };
  }
  if (
    input.contextTransfers.some(
      (transfer) =>
        transfer.type === "merge_back" &&
        transfer.targetThreadId === thread.id &&
        transfer.status === "pending",
    )
  ) {
    return { eligible: false, reason: "pending_merge_back" };
  }
  const continuations = countVerifierContinuationsSinceLastUserMessage(input.messages);
  if (continuations >= input.maxContinuationsPerUserTurn) {
    return { eligible: false, reason: "continuation_cap_reached" };
  }
  return { eligible: true };
}

function parseEnvBoolean(value: string | undefined): boolean | undefined {
  if (value === undefined) return undefined;
  const normalized = value.trim().toLowerCase();
  if (normalized === "1" || normalized === "true" || normalized === "on") return true;
  if (normalized === "0" || normalized === "false" || normalized === "off") return false;
  return undefined;
}

function parseEnvInt(value: string | undefined, min: number): number | undefined {
  if (value === undefined) return undefined;
  const parsed = Number.parseInt(value.trim(), 10);
  return Number.isSafeInteger(parsed) && parsed >= min ? parsed : undefined;
}

function toSessionInfo(session: MutableVerifierSession): TurnCompletionVerifierSessionInfo {
  return {
    verifierThreadId: session.verifierThreadId,
    parentThreadId: session.parentThreadId,
    parentRunId: session.parentRunId,
    pinnedAccount: session.pinnedAccount,
    taskListUpdated: session.taskListUpdated,
    parentMessaged: session.parentMessaged,
    followUpCount: session.followUpCount,
    outcome: session.outcome,
  };
}

function rememberBoundedSet(set: Set<string>, key: string, maxSize: number): void {
  set.delete(key);
  set.add(key);
  for (const oldest of set) {
    if (set.size <= maxSize) break;
    set.delete(oldest);
  }
}

export interface TurnCompletionVerifierServiceShape {
  readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  readonly handleEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  readonly getVerifierSession: (
    verifierThreadId: ThreadId,
  ) => Effect.Effect<TurnCompletionVerifierSessionInfo | undefined>;
  readonly isVerifierThread: (threadId: ThreadId) => Effect.Effect<boolean>;
  readonly markDone: (input: {
    readonly verifierThreadId: ThreadId;
    readonly summary?: string | undefined;
  }) => Effect.Effect<TurnCompletionVerifierDoneResult, OrchestratorMcpFailure>;
  readonly updateParentTaskList: (input: {
    readonly verifierThreadId: ThreadId;
    readonly steps: ReadonlyArray<TurnCompletionVerifierTaskStepInput>;
    readonly explanation?: string | undefined;
  }) => Effect.Effect<TurnCompletionVerifierUpdateTaskListResult, OrchestratorMcpFailure>;
  readonly messageParent: (input: {
    readonly verifierThreadId: ThreadId;
    readonly message: string;
  }) => Effect.Effect<TurnCompletionVerifierMessageParentResult, OrchestratorMcpFailure>;
}

export class TurnCompletionVerifierService extends Context.Service<
  TurnCompletionVerifierService,
  TurnCompletionVerifierServiceShape
>()("t3/orchestration-v2/TurnCompletionVerifierService") {}

const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settingsService = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const scheduledTaskService = yield* Effect.serviceOption(
    ScheduledTaskService.ScheduledTaskService,
  );
  const selfForkService = yield* Effect.serviceOption(SelfForkService.SelfForkService);
  const pinStore = yield* CliproxyAccountPinStore;
  const configOverride = yield* TurnCompletionVerifierConfigOverride;

  const activeSessionsByVerifier = new Map<ThreadId, MutableVerifierSession>();
  const activeVerifierByParent = new Map<ThreadId, ThreadId>();
  const knownVerifierThreads = new Set<ThreadId>();
  const verifiedRuns = new Set<string>();

  const resolveConfig = Effect.fn("TurnCompletionVerifierService.resolveConfig")(function* () {
    const env = yield* HostProcess.Environment;
    const envEnabled = parseEnvBoolean(env[TURN_COMPLETION_VERIFIER_ENABLED_ENV]);
    const envMaxFollowUps = parseEnvInt(env[TURN_COMPLETION_VERIFIER_MAX_FOLLOWUPS_ENV], 0);
    const envMaxContinuations = parseEnvInt(env[TURN_COMPLETION_VERIFIER_MAX_CONTINUATIONS_ENV], 1);
    const settingsConfig = Option.isSome(settingsService)
      ? yield* settingsService.value.getSettings.pipe(
          Effect.map(
            (settings) =>
              (
                settings as {
                  readonly turnCompletionVerifier?: Partial<TurnCompletionVerifierConfig>;
                }
              ).turnCompletionVerifier,
          ),
          Effect.orElseSucceed(() => undefined),
        )
      : undefined;
    return {
      enabled:
        configOverride?.enabled ??
        settingsConfig?.enabled ??
        envEnabled ??
        DEFAULT_TURN_COMPLETION_VERIFIER_CONFIG.enabled,
      maxFollowUps:
        configOverride?.maxFollowUps ??
        settingsConfig?.maxFollowUps ??
        envMaxFollowUps ??
        DEFAULT_TURN_COMPLETION_VERIFIER_CONFIG.maxFollowUps,
      maxContinuationsPerUserTurn:
        configOverride?.maxContinuationsPerUserTurn ??
        settingsConfig?.maxContinuationsPerUserTurn ??
        envMaxContinuations ??
        DEFAULT_TURN_COMPLETION_VERIFIER_CONFIG.maxContinuationsPerUserTurn,
    } satisfies TurnCompletionVerifierConfig;
  });

  const requireActiveSession = (verifierThreadId: ThreadId) => {
    const session = activeSessionsByVerifier.get(verifierThreadId);
    if (session === undefined) {
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "This tool is only available to an active turn-completion verifier session.",
        }),
      );
    }
    return Effect.succeed(session);
  };

  const parentMovedOn = Effect.fn("TurnCompletionVerifierService.parentMovedOn")(function* (
    session: MutableVerifierSession,
  ) {
    const records = yield* orchestrator
      .getThreadRecords(session.parentThreadId, ["runs"])
      .pipe(Effect.orElseSucceed(() => undefined));
    if (records === undefined) return true;
    const { thread, runs } = records;
    if (
      thread.deletedAt !== null ||
      thread.archivedAt !== null ||
      thread.settledAt !== null ||
      thread.settledOverride === "settled"
    ) {
      return true;
    }
    const parentRun = runs.find((run) => run.id === session.parentRunId);
    if (parentRun === undefined) return true;
    return runs.some(
      (run) =>
        run.id !== session.parentRunId &&
        run.userMessageId !== session.dispatchedParentMessageId &&
        !(run.status === "cancelled" && run.startedAt === null) &&
        run.ordinal > parentRun.ordinal,
    );
  });

  const finalizeVerifierSession = Effect.fn(
    "TurnCompletionVerifierService.finalizeVerifierSession",
  )(function* (session: MutableVerifierSession, options: { readonly stopIfActive?: boolean } = {}) {
    activeSessionsByVerifier.delete(session.verifierThreadId);
    if (activeVerifierByParent.get(session.parentThreadId) === session.verifierThreadId) {
      activeVerifierByParent.delete(session.parentThreadId);
    }
    pinStore.clearPinnedAccount(session.verifierThreadId);
    pinStore.forgetThread(session.verifierThreadId);

    if (options.stopIfActive === true) {
      yield* orchestrator
        .dispatch({
          type: "thread.stop",
          commandId: CommandId.make(
            `server:verifier-stop:${session.verifierThreadId}:${session.outcome}`,
          ),
          threadId: session.verifierThreadId,
          reason: "Turn completion verification superseded.",
        })
        .pipe(Effect.ignore);
    }
    yield* orchestrator
      .dispatch({
        type: "thread.settle",
        commandId: CommandId.make(`server:verifier-settle:${session.verifierThreadId}`),
        threadId: session.verifierThreadId,
      })
      .pipe(Effect.ignore);
    yield* orchestrator
      .dispatch({
        type: "thread.archive",
        commandId: CommandId.make(`server:verifier-archive:${session.verifierThreadId}`),
        threadId: session.verifierThreadId,
      })
      .pipe(Effect.ignore);
  });

  const handleVerifierRunUpdated = Effect.fn(
    "TurnCompletionVerifierService.handleVerifierRunUpdated",
  )(function* (session: MutableVerifierSession, run: OrchestrationV2Run) {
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
        .getThreadRecords(session.verifierThreadId, ["turnItems"], {
          turnItemRunId: run.id,
          turnItemTypes: ["error"],
        })
        .pipe(Effect.orElseSucceed(() => undefined));
      const failure =
        records === undefined ? null : latestRootProviderFailure(run, records.turnItems);
      const isUsageLimit =
        failure?.class === "usage_limit" || records?.thread.limitRecovery?.runId === run.id;
      if (isUsageLimit) {
        // Leave the verifier fork active, unarchived, and pinned so T3's normal limitRecovery
        // resumes it when quota or CLIProxy route availability returns.
        yield* Effect.logDebug(
          "turn completion verifier hit usage limit; deferring to limit recovery",
          {
            verifierThreadId: session.verifierThreadId,
            parentThreadId: session.parentThreadId,
            runId: run.id,
          },
        );
        return;
      }
      session.outcome = "abandoned";
      yield* finalizeVerifierSession(session);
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
      yield* finalizeVerifierSession(session);
      return;
    }

    // status === "completed"
    if (
      !run.checkpointId &&
      (yield* orchestrator
        .hasUnsettledCheckpointCapture(session.verifierThreadId)
        .pipe(Effect.orElseSucceed(() => false)))
    ) {
      return;
    }
    if (session.handledVerifierRunIds.has(run.id)) return;
    session.handledVerifierRunIds.add(run.id);

    const resolved =
      session.outcome === "done" ||
      session.outcome === "superseded" ||
      (session.taskListUpdated && session.parentMessaged);
    if (resolved) {
      yield* finalizeVerifierSession(session);
      return;
    }

    if (yield* parentMovedOn(session)) {
      session.outcome = "superseded";
      yield* finalizeVerifierSession(session);
      return;
    }

    const config = yield* resolveConfig();
    if (session.followUpCount >= config.maxFollowUps) {
      yield* Effect.logWarning(
        "turn completion verifier ended without calling a completion tool and hit follow-up cap",
        {
          verifierThreadId: session.verifierThreadId,
          parentThreadId: session.parentThreadId,
          followUpCount: session.followUpCount,
          maxFollowUps: config.maxFollowUps,
        },
      );
      session.outcome = "exhausted";
      yield* finalizeVerifierSession(session);
      return;
    }

    session.followUpCount += 1;
    const followUpIndex = session.followUpCount;
    const reminder = buildTurnCompletionVerifierReminderPrompt({
      taskListUpdated: session.taskListUpdated,
    });
    yield* orchestrator
      .dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(
          `server:verifier-reminder:${session.verifierThreadId}:${followUpIndex}`,
        ),
        messageId: MessageId.make(
          `t3-verifier-reminder:${session.verifierThreadId}:${followUpIndex}`,
        ),
        threadId: session.verifierThreadId,
        text: reminder,
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "system",
        creationSource: "server",
      })
      .pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("turn completion verifier reminder dispatch failed", {
            verifierThreadId: session.verifierThreadId,
            cause,
          }).pipe(
            Effect.andThen(
              Effect.suspend(() => {
                session.outcome = "abandoned";
                return finalizeVerifierSession(session);
              }),
            ),
          ),
        ),
      );
  });

  const handleParentSuperseded = Effect.fn("TurnCompletionVerifierService.handleParentSuperseded")(
    function* (parentThreadId: ThreadId, run?: OrchestrationV2Run) {
      const verifierThreadId = activeVerifierByParent.get(parentThreadId);
      if (verifierThreadId === undefined) return;
      const session = activeSessionsByVerifier.get(verifierThreadId);
      if (session === undefined) {
        activeVerifierByParent.delete(parentThreadId);
        return;
      }
      if (
        run !== undefined &&
        (run.id === session.parentRunId ||
          (session.dispatchedParentMessageId !== undefined &&
            run.userMessageId === session.dispatchedParentMessageId))
      ) {
        return;
      }
      if (session.outcome === "done" || session.outcome === "continued") {
        return;
      }
      session.outcome = "superseded";
      yield* finalizeVerifierSession(session, { stopIfActive: true });
    },
  );

  const maybeStartVerificationForParentRun = Effect.fn(
    "TurnCompletionVerifierService.maybeStartVerificationForParentRun",
  )(function* (parentThreadId: ThreadId, run: OrchestrationV2Run) {
    if (run.status !== "completed") return;
    const config = yield* resolveConfig();
    if (!config.enabled) return;
    if (
      isTurnCompletionVerifierThreadId(parentThreadId) ||
      knownVerifierThreads.has(parentThreadId) ||
      activeSessionsByVerifier.has(parentThreadId)
    ) {
      return;
    }
    const runKey = `${parentThreadId}:${run.id}`;
    if (verifiedRuns.has(runKey) || activeVerifierByParent.has(parentThreadId)) {
      return;
    }
    if (
      Option.isSome(selfForkService) &&
      (yield* selfForkService.value
        .hasPendingSelfFork(parentThreadId, run.id)
        .pipe(Effect.orElseSucceed(() => false)))
    ) {
      return;
    }

    const records = yield* orchestrator
      .getThreadRecords(parentThreadId, [
        "runs",
        "messages",
        "providerThreads",
        "runtimeRequests",
        "subagents",
        "turnItems",
        "contextTransfers",
      ])
      .pipe(Effect.orElseSucceed(() => undefined));
    if (records === undefined) return;

    const latestRun = records.runs.find((candidate) => candidate.id === run.id) ?? run;
    const [hasUnsettledCheckpointCapture, restartContinuationPending, scheduledTasks, now] =
      yield* Effect.all([
        orchestrator
          .hasUnsettledCheckpointCapture(parentThreadId)
          .pipe(Effect.orElseSucceed(() => false)),
        orchestrator.restartContinuationPending(latestRun).pipe(Effect.orElseSucceed(() => false)),
        Option.isSome(scheduledTaskService)
          ? scheduledTaskService.value.list().pipe(
              Effect.map((result) => result.tasks),
              Effect.orElseSucceed((): ReadonlyArray<ScheduledTask> => []),
            )
          : Effect.succeed<ReadonlyArray<ScheduledTask>>([]),
        DateTime.now,
      ]);

    const decision = evaluateTurnCompletionVerifierTrigger({
      thread: records.thread,
      completedRun: latestRun,
      runs: records.runs,
      messages: records.messages,
      providerThreads: records.providerThreads,
      runtimeRequests: records.runtimeRequests,
      subagents: records.subagents,
      turnItems: records.turnItems,
      contextTransfers: records.contextTransfers,
      scheduledTasks,
      restartContinuationPending,
      hasUnsettledCheckpointCapture,
      isKnownVerifierThread: knownVerifierThreads.has(parentThreadId),
      hasActiveVerifier: activeVerifierByParent.has(parentThreadId),
      alreadyVerifiedRun: verifiedRuns.has(runKey),
      maxContinuationsPerUserTurn: config.maxContinuationsPerUserTurn,
      nowMs: DateTime.toEpochMillis(now),
    });
    if (!decision.eligible) return;

    rememberBoundedSet(verifiedRuns, runKey, MAX_REMEMBERED_VERIFIED_RUNS);
    const verifierThreadId = ThreadId.make(
      `${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}${parentThreadId}:${latestRun.id}`,
    );
    const pinnedAccount = yield* pinStore
      .resolveBoundAccount(parentThreadId)
      .pipe(Effect.orElseSucceed(() => undefined));

    const session: MutableVerifierSession = {
      verifierThreadId,
      parentThreadId,
      parentRunId: latestRun.id,
      pinnedAccount,
      taskListUpdated: false,
      parentMessaged: false,
      dispatchedParentMessageId: undefined,
      dispatchedParentRunId: null,
      followUpCount: 0,
      outcome: "active",
      handledVerifierRunIds: new Set(),
    };
    knownVerifierThreads.add(verifierThreadId);
    activeSessionsByVerifier.set(verifierThreadId, session);
    activeVerifierByParent.set(parentThreadId, verifierThreadId);
    if (pinnedAccount !== undefined) {
      pinStore.pinThreadAccount(verifierThreadId, pinnedAccount);
    }

    const rollback = Effect.sync(() => {
      activeSessionsByVerifier.delete(verifierThreadId);
      if (activeVerifierByParent.get(parentThreadId) === verifierThreadId) {
        activeVerifierByParent.delete(parentThreadId);
      }
      pinStore.clearPinnedAccount(verifierThreadId);
      pinStore.forgetThread(verifierThreadId);
    });

    const forkExit = yield* Effect.exit(
      orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make(`server:verifier-fork:${verifierThreadId}`),
        sourceThreadId: parentThreadId,
        targetThreadId: verifierThreadId,
        sourcePoint: { type: "run", runId: latestRun.id },
        title: "Turn completion check",
        sideChat: true,
        createdBy: "system",
        creationSource: "server",
      }),
    );
    if (forkExit._tag === "Failure") {
      yield* rollback;
      yield* Effect.logWarning("turn completion verifier fork failed", {
        parentThreadId,
        parentRunId: latestRun.id,
        cause: forkExit.cause,
      });
      return;
    }

    const promptExit = yield* Effect.exit(
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`server:verifier-start:${verifierThreadId}`),
        messageId: MessageId.make(`t3-verifier-start:${verifierThreadId}`),
        threadId: verifierThreadId,
        text: buildTurnCompletionVerifierInitialPrompt(),
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "system",
        creationSource: "server",
      }),
    );
    if (promptExit._tag === "Failure") {
      yield* Effect.logWarning("turn completion verifier initial prompt failed", {
        parentThreadId,
        verifierThreadId,
        cause: promptExit.cause,
      });
      session.outcome = "abandoned";
      yield* finalizeVerifierSession(session);
    }
  });

  const handleEvent: TurnCompletionVerifierServiceShape["handleEvent"] = Effect.fn(
    "TurnCompletionVerifierService.handleEvent",
  )(
    function* (event) {
      if (
        event.type === "thread.archived" ||
        event.type === "thread.deleted" ||
        event.type === "thread.settled"
      ) {
        yield* handleParentSuperseded(event.threadId);
        return;
      }
      if (event.type === "run.created") {
        if (activeVerifierByParent.has(event.threadId)) {
          yield* handleParentSuperseded(event.threadId, event.payload);
        }
        return;
      }
      if (event.type !== "run.updated") return;

      const activeVerifier = activeSessionsByVerifier.get(event.threadId);
      if (activeVerifier !== undefined) {
        yield* handleVerifierRunUpdated(activeVerifier, event.payload);
        return;
      }
      if (activeVerifierByParent.has(event.threadId)) {
        if (
          event.payload.status === "preparing" ||
          event.payload.status === "starting" ||
          event.payload.status === "running" ||
          event.payload.status === "queued"
        ) {
          yield* handleParentSuperseded(event.threadId, event.payload);
        }
        return;
      }
      if (event.payload.status === "completed") {
        yield* maybeStartVerificationForParentRun(event.threadId, event.payload);
      }
    },
    (effect, event) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("turn completion verifier event handling failed", {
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
      event.type !== "run.created" &&
      event.type !== "thread.archived" &&
      event.type !== "thread.deleted" &&
      event.type !== "thread.settled"
    ) {
      return null;
    }
    const verifierSession = activeSessionsByVerifier.get(event.threadId);
    return verifierSession?.parentThreadId ?? event.threadId;
  };

  const start: TurnCompletionVerifierServiceShape["start"] = Effect.fn(
    "TurnCompletionVerifierService.start",
  )(function* () {
    const reactions = yield* KeyedLock.makeRunner<ThreadId>();
    yield* forkParked(
      Stream.runForEach(orchestrator.streamReactorEvents("lifecycle"), (event) => {
        const key = reactionKeyFor(event);
        return key === null ? Effect.void : reactions.run(key, handleEvent(event));
      }),
    );
  });

  const markDone: TurnCompletionVerifierServiceShape["markDone"] = Effect.fn(
    "TurnCompletionVerifierService.markDone",
  )(function* (input) {
    const session = yield* requireActiveSession(input.verifierThreadId);
    if (session.outcome !== "active") {
      return {
        status: "already_resolved",
        parentThreadId: session.parentThreadId,
        verifierThreadId: session.verifierThreadId,
      } satisfies TurnCompletionVerifierDoneResult;
    }
    session.outcome = "done";
    if (activeVerifierByParent.get(session.parentThreadId) === session.verifierThreadId) {
      activeVerifierByParent.delete(session.parentThreadId);
    }
    return {
      status: "done",
      parentThreadId: session.parentThreadId,
      verifierThreadId: session.verifierThreadId,
    } satisfies TurnCompletionVerifierDoneResult;
  });

  const updateParentTaskList: TurnCompletionVerifierServiceShape["updateParentTaskList"] =
    Effect.fn("TurnCompletionVerifierService.updateParentTaskList")(function* (input) {
      const session = yield* requireActiveSession(input.verifierThreadId);
      const updated = yield* orchestrator
        .updateThreadTaskList({
          threadId: session.parentThreadId,
          steps: input.steps,
          ...(input.explanation === undefined ? {} : { explanation: input.explanation }),
        })
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: `Could not update parent thread task list: ${error.message}`,
              }),
          ),
        );
      session.taskListUpdated = true;
      return {
        status: "updated",
        parentThreadId: session.parentThreadId,
        planId: updated.planId,
        stepCount: updated.steps.length,
      } satisfies TurnCompletionVerifierUpdateTaskListResult;
    });

  const messageParent: TurnCompletionVerifierServiceShape["messageParent"] = Effect.fn(
    "TurnCompletionVerifierService.messageParent",
  )(function* (input) {
    const session = yield* requireActiveSession(input.verifierThreadId);
    if (session.parentMessaged) {
      return {
        status: "already_sent",
        parentThreadId: session.parentThreadId,
        parentRunId: session.dispatchedParentRunId,
      } satisfies TurnCompletionVerifierMessageParentResult;
    }
    if (!session.taskListUpdated) {
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `Call ${TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL} to update the parent task list before calling this tool.`,
      });
    }
    if (yield* parentMovedOn(session)) {
      session.outcome = "superseded";
      if (activeVerifierByParent.get(session.parentThreadId) === session.verifierThreadId) {
        activeVerifierByParent.delete(session.parentThreadId);
      }
      return {
        status: "superseded",
        parentThreadId: session.parentThreadId,
        parentRunId: null,
      } satisfies TurnCompletionVerifierMessageParentResult;
    }
    const messageId = MessageId.make(
      `${VERIFIER_CONTINUATION_MESSAGE_PREFIX}${session.verifierThreadId}`,
    );
    session.dispatchedParentMessageId = messageId;
    const dispatched = yield* orchestrator
      .dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`server:verifier-continue:${session.verifierThreadId}`),
        messageId,
        threadId: session.parentThreadId,
        text: input.message.trim(),
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      })
      .pipe(
        Effect.tapError(() =>
          Effect.sync(() => {
            session.dispatchedParentMessageId = undefined;
          }),
        ),
        Effect.mapError(
          (error) =>
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: `Could not wake parent thread: ${error.message}`,
            }),
        ),
      );
    const createdRun = dispatched.storedEvents.find(
      (stored) => stored.event.type === "run.created",
    );
    const dispatchedRunId =
      createdRun?.event.type === "run.created" ? createdRun.event.payload.id : null;
    session.parentMessaged = true;
    session.dispatchedParentRunId = dispatchedRunId;
    session.outcome = "continued";
    if (activeVerifierByParent.get(session.parentThreadId) === session.verifierThreadId) {
      activeVerifierByParent.delete(session.parentThreadId);
    }
    return {
      status: "sent",
      parentThreadId: session.parentThreadId,
      parentRunId: dispatchedRunId,
    } satisfies TurnCompletionVerifierMessageParentResult;
  });

  const getVerifierSession: TurnCompletionVerifierServiceShape["getVerifierSession"] = Effect.fn(
    "TurnCompletionVerifierService.getVerifierSession",
  )((verifierThreadId) =>
    Effect.sync(() => {
      const session = activeSessionsByVerifier.get(verifierThreadId);
      return session === undefined ? undefined : toSessionInfo(session);
    }),
  );

  const isVerifierThread: TurnCompletionVerifierServiceShape["isVerifierThread"] = Effect.fn(
    "TurnCompletionVerifierService.isVerifierThread",
  )((threadId) =>
    Effect.sync(
      () =>
        isTurnCompletionVerifierThreadId(threadId) ||
        knownVerifierThreads.has(threadId) ||
        activeSessionsByVerifier.has(threadId),
    ),
  );

  return TurnCompletionVerifierService.of({
    start,
    handleEvent,
    getVerifierSession,
    isVerifierThread,
    markDone,
    updateParentTaskList,
    messageParent,
  });
});

export const layer = Layer.effect(TurnCompletionVerifierService, make);
