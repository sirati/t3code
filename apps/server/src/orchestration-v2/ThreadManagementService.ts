import type {
  OrchestrationV2SearchThreadInput,
  OrchestrationV2SearchThreadResult,
} from "@t3tools/contracts";
import type {
  ActiveThreadListEntry,
  ProjectionRecordField,
  ProjectionRecordFilter,
  ProjectionRecords,
  ShellSnapshotOptions,
} from "./ProjectionStore.ts";
import {
  canonicalJsonDigest,
  type ChatAttachment,
  CommandId,
  EventId,
  isCompactionCommandMessage,
  isDelegatedAppThread,
  isListedThreadLineage,
  isOrchestrationV2WorkActive,
  MessageId,
  type OrchestrationMessageContext,
  type OrchestrationV2ProjectedTurnItem,
  OrchestrationV2StopWorkflowError,
  type OrchestrationV2StopWorkflowInput,
  OrchestrationV2ForceStopThreadError,
  type OrchestrationV2ForceStopThreadInput,
  type OrchestrationV2ForceStopThreadResult,
  type ModelSelection,
  type OrchestrationV2Actor,
  type OrchestrationV2Command,
  type OrchestrationV2GetTurnItemResult,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2CreationSource,
  type OrchestrationV2LinkedSender,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadShellSnapshot,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadTranscript,
  type OrchestrationV2TurnItem,
  ProjectId,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
  ProviderInstanceId,
  type ProviderSessionId,
  resolveProjectProviderInstanceEnabled,
  RunId,
  type RuntimeRequestId,
  type ScheduledTaskId,
  ThreadId,
  type TurnItemId,
} from "@t3tools/contracts";
import { delegatedTaskProgress } from "@t3tools/provider-core/server/subagentProjection";
import { derivePendingBackgroundWork } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { latestUnheldRun, runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";
import { threadTranscriptHeader } from "@t3tools/shared/threadTranscript";
import { AgentScope } from "@t3tools/shared/AgentScope";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as CommandOutputHub from "./CommandOutputHub.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import { providerTurnCapabilities } from "./CommandPolicy.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  buildPendingProjectChangeApprovalEvents,
  buildResolvedProjectChangeApprovalEvents,
  isApprovedDecision,
  isProjectChangeApprovalRequestId,
  projectChangeApprovalNodeId,
  projectChangeApprovalRequestId,
  projectChangeApprovalTurnItemId,
  projectChangeApprovedWakeText,
  projectChangeDeclinedWakeText,
  projectChangeFailedWakeText,
  ThreadProjectChangeError,
  validateThreadEligibleForProjectChange,
  type PendingProjectChangeApproval,
  type ThreadManagementRequestProjectChangeApprovalInput,
  type ThreadManagementRequestProjectChangeApprovalResult,
  type ThreadManagementSetProjectInput,
  type ThreadManagementSetProjectResult,
} from "./ThreadProjectChange.ts";
import * as SideChatCacheForkService from "./SideChatCacheForkService.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as HistoryReads from "../diagnostics/HistoryReads.ts";
import { projectedRowEncodedBytes } from "./threadHistoryPaging.ts";
import { threadPullRequestsOf } from "../sourceControl/threadPullRequests.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import { DispatchModeLimit, exceededDispatchModeLimit } from "./DispatchModeLimit.ts";
import { projectTurnItemForDetail } from "./WireProjection.ts";
import {
  cancelledBeforeStart,
  latestRestartContinuation,
  neverStarted,
} from "./RestartBackgroundNote.ts";
import { contextBoundaryOrdinal } from "./contextBoundary.ts";
import * as LegacyV1ThreadImporter from "./legacy/LegacyV1ThreadImporter.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import { checkOutput, outputRequestProblem } from "./runOutput.ts";
import { routineSpan } from "@t3tools/shared/observability";

export type ThreadManagementSendMode = "auto" | "queue" | "steer" | "restart";

export interface ThreadManagementProvenance {
  readonly createdBy: OrchestrationV2Actor;
  readonly creationSource: OrchestrationV2CreationSource;
}

export function withCreationProvenance(
  command: OrchestrationV2Command,
  provenance: ThreadManagementProvenance,
): OrchestrationV2Command {
  switch (command.type) {
    case "thread.create": {
      // Only the server can supply these fields when launching a thread.
      const {
        linkOrigin: _linkOrigin,
        delegatedFrom: _delegatedFrom,
        initialMessage: _initialMessage,
        reviewPullRequest: _reviewPullRequest,
        workflowRun: _workflowRun,
        subagentParent: _subagentParent,
        ...rest
      } = command;
      return { ...rest, ...provenance };
    }
    case "message.dispatch":
    case "runtime-request.respond":
    case "thread.fork":
    case "thread.merge_back":
    case "delegated_task.request":
      return { ...command, ...provenance };
    default:
      return command;
  }
}

function existingThreadIdsForCommand(
  command: OrchestrationV2ServerCommand,
): ReadonlyArray<ThreadId> {
  switch (command.type) {
    case "thread.create":
      return [];
    // Read-state commands only rewrite the thread payload's visited/unread
    // watermark and open stats; they never touch messages, so they do not need the imported
    // v1 transcript hydrated first. Visits fire on every thread-activity bump
    // while a thread is open, so keeping them off the import path matters.
    case "thread.visit":
    case "thread.mark-unread":
      return [];
    case "thread.fork":
      return [command.sourceThreadId];
    case "thread.merge_back":
      return command.sourceThreadId === command.targetThreadId
        ? [command.sourceThreadId]
        : [command.sourceThreadId, command.targetThreadId];
    case "delegated_task.request":
    case "delegated_task.wake-policy":
    case "delegated_task.completion-delivery.acknowledge":
    case "delegated_task.completion-delivery.dispose":
    case "delegated_task.remote.request":
    case "delegated_task.remote.complete":
    case "delegated_task.remote.start":
    case "delegated_task.remote.stop":
      return [command.parentThreadId];
    case "thread.created.record":
      return command.parentThreadId === command.targetThreadId
        ? [command.parentThreadId]
        : [command.parentThreadId, command.targetThreadId];
    default:
      return [command.threadId];
  }
}

export type ThreadManagementTerminalRunStatus = Extract<
  OrchestrationV2Run["status"],
  "completed" | "failed" | "cancelled" | "interrupted" | "rolled_back"
>;

export interface ThreadManagementSendInput {
  readonly projectId: ProjectId;
  readonly commandId: CommandId;
  readonly threadId: ThreadId;
  readonly messageId: MessageId;
  readonly scheduledTaskId?: ScheduledTaskId;
  readonly senderThreadId?: ThreadId;
  readonly linkedSender?: OrchestrationV2LinkedSender;
  readonly text: string;
  readonly context?: OrchestrationMessageContext | undefined;
  readonly attachments: ReadonlyArray<ChatAttachment>;
  readonly modelSelection?: ModelSelection;
  readonly mode: ThreadManagementSendMode;
  /** Start a new provider session; the orchestrator queues it instead of steering. */
  readonly freshContext?: boolean;
  /** Ask the run for a result as data matching this JSON Schema; it is queued, never steered. */
  readonly outputSchema?: Readonly<Record<string, Schema.Json>>;
  readonly createdBy: OrchestrationV2Actor;
  readonly creationSource: OrchestrationV2CreationSource;
}

export interface ThreadManagementSendResult {
  readonly dispatch: Orchestrator.OrchestratorV2DispatchResult;
  readonly message: OrchestrationV2ConversationMessage;
  readonly run: OrchestrationV2Run;
  readonly turnItem: Extract<OrchestrationV2TurnItem, { readonly type: "user_message" }> | null;
  readonly delivery: "started" | "queued" | "steered" | "restarted";
  /** With `steered`: whether the provider has read the message yet. */
  readonly read?: boolean;
}

export interface ThreadManagementWaitInput {
  readonly questionCursor?: string;
  readonly projectId: ProjectId;
  readonly threadId: ThreadId;
  readonly runId?: RunId;
  readonly timeoutMs: number;
  /**
   * Also wait until the thread's own delegated work settles: an ended run
   * still owes the thread's answer while a child, a background task or a
   * completion delivery will wake it again, as a delegated task's result does.
   */
  readonly untilDelegatedWorkSettled?: boolean;
  /**
   * Also wait until the run has the result it was asked for. A turn may end without one while
   * its agent waits to be woken, and submit it from a later turn.
   */
  readonly untilOutput?: boolean;
  /** Return as soon as the run leaves the queue: it started, or Send now moved its message. */
  readonly untilStarted?: boolean;
}

export interface ThreadManagementWaitResult {
  readonly pendingQuestionRequestIds?: ReadonlyArray<RuntimeRequestId>;
  readonly threadId: ThreadId;
  readonly run: OrchestrationV2Run | null;
  readonly timedOut: boolean;
  /** With `untilDelegatedWorkSettled`, once settled: the run with the thread's final answer. */
  readonly resultRun?: OrchestrationV2Run;
}

export interface ThreadManagementInterruptInput {
  readonly projectId: ProjectId;
  readonly commandId: CommandId;
  readonly threadId: ThreadId;
  readonly runId?: RunId;
  /** Target the current restart continuation of the named run. */
  readonly followRestart?: boolean;
  readonly reason?: string;
}

export type ThreadManagementInterruptResult =
  | {
      readonly type: "interrupt_requested";
      readonly run: OrchestrationV2Run;
      readonly dispatch: Orchestrator.OrchestratorV2DispatchResult;
    }
  | { readonly type: "no_active_run" }
  | {
      readonly type: "already_terminal";
      readonly run: OrchestrationV2Run & { readonly status: ThreadManagementTerminalRunStatus };
    };

export class ThreadManagementThreadNotFoundError extends Schema.TaggedError<ThreadManagementThreadNotFoundError>()(
  "ThreadManagementThreadNotFoundError",
  {
    projectId: ProjectId,
    threadId: ThreadId,
  },
) {
  override get message(): string {
    return `Thread ${this.threadId} was not found in project ${this.projectId}.`;
  }
}

export class ThreadTranscriptTooLargeError extends Schema.TaggedError<ThreadTranscriptTooLargeError>()(
  "ThreadTranscriptTooLargeError",
  { threadId: ThreadId },
) {
  override get message(): string {
    return "The thread transcript exceeds the file attachment limit.";
  }
}

export class ThreadManagementRunNotFoundError extends Schema.TaggedError<ThreadManagementRunNotFoundError>()(
  "ThreadManagementRunNotFoundError",
  {
    threadId: ThreadId,
    runId: RunId,
  },
) {
  override get message(): string {
    return `Run ${this.runId} does not belong to thread ${this.threadId}.`;
  }
}

export class ThreadManagementThreadArchivedError extends Schema.TaggedError<ThreadManagementThreadArchivedError>()(
  "ThreadManagementThreadArchivedError",
  {
    threadId: ThreadId,
  },
) {
  override get message(): string {
    return `Thread ${this.threadId} is archived and cannot receive messages.`;
  }
}

export class ThreadManagementNoSteerableRunError extends Schema.TaggedError<ThreadManagementNoSteerableRunError>()(
  "ThreadManagementNoSteerableRunError",
  {
    threadId: ThreadId,
    mode: Schema.Literals(["steer", "restart"]),
  },
) {
  override get message(): string {
    return `Thread ${this.threadId} has no running turn that can be ${this.mode === "steer" ? "steered" : "restarted"}.`;
  }
}

export class ThreadManagementRunOutputRejectedError extends Schema.TaggedError<ThreadManagementRunOutputRejectedError>()(
  "ThreadManagementRunOutputRejectedError",
  {
    threadId: ThreadId,
    /** One of a few fixed sentences. What a submission got wrong is in `cause`. */
    problem: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.problem;
  }
}

export class ThreadManagementThreadNotInterruptibleError extends Schema.TaggedError<ThreadManagementThreadNotInterruptibleError>()(
  "ThreadManagementThreadNotInterruptibleError",
  {
    threadId: ThreadId,
    runId: RunId,
  },
) {
  override get message(): string {
    return `Run ${this.runId} is not currently interruptible.`;
  }
}

export class ThreadManagementProjectionLoadError extends Schema.TaggedError<ThreadManagementProjectionLoadError>()(
  "ThreadManagementProjectionLoadError",
  {
    projectId: ProjectId,
    threadId: ThreadId,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Unable to load thread ${this.threadId} in project ${this.projectId}.`;
  }
}

export class ThreadManagementProjectThreadsListError extends Schema.TaggedError<ThreadManagementProjectThreadsListError>()(
  "ThreadManagementProjectThreadsListError",
  {
    projectId: Schema.optional(ProjectId),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return this.projectId === undefined
      ? "Unable to list threads."
      : `Unable to list threads in project ${this.projectId}.`;
  }
}

export class ThreadManagementDurableRunProjectionError extends Schema.TaggedError<ThreadManagementDurableRunProjectionError>()(
  "ThreadManagementDurableRunProjectionError",
  {
    threadId: ThreadId,
    messageId: MessageId,
  },
) {
  override get message(): string {
    return `Message ${this.messageId} was accepted on thread ${this.threadId} without a durable run projection.`;
  }
}

export class ThreadManagementWorktreeRestoreError extends Schema.TaggedError<ThreadManagementWorktreeRestoreError>()(
  "ThreadManagementWorktreeRestoreError",
  {
    threadId: ThreadId,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    const detail = this.cause instanceof Error ? ` ${this.cause.message}` : "";
    return `Couldn't recreate the missing workspace of thread ${this.threadId}, so the message was not sent.${detail}`;
  }
}

export class ThreadManagementProviderInstanceDisabledError extends Schema.TaggedError<ThreadManagementProviderInstanceDisabledError>()(
  "ThreadManagementProviderInstanceDisabledError",
  {
    projectId: ProjectId,
    instanceId: ProviderInstanceId,
  },
) {
  override get message(): string {
    return `Provider instance "${this.instanceId}" is disabled for project ${this.projectId}.`;
  }
}

export class ThreadManagementBackgroundWaitError extends Schema.TaggedError<ThreadManagementBackgroundWaitError>()(
  "ThreadManagementBackgroundWaitError",
  {
    threadId: ThreadId,
    reason: Schema.Literals([
      "unsupported",
      "user_action_unsupported",
      "unavailable",
      "failed",
      "unmatched",
    ]),
    unmatchedKind: Schema.optional(Schema.Literals(["finished", "never_listed"])),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    switch (this.reason) {
      case "unsupported":
        return "This provider cannot mark background work as awaited.";
      case "user_action_unsupported":
        return "This provider keeps the thread Working while it waits, so it cannot show that the wait needs the user. Nothing was marked. Tell the user in your message what they must do, then call again without `needsUserAction`.";
      case "unavailable":
        return "This thread has no live provider session.";
      case "failed":
        return "Failed to update the awaited background work.";
      case "unmatched":
        return "None of these IDs is running background work on this thread, so this request registers no wait for them. If the task already finished, read its output now. Otherwise pass the task ID of a background command or Monitor you started. Subagent, Agent tool, and Workflow runs already keep the thread working until they finish, and delegate_task IDs don't go here either.";
    }
  }
}

export const ThreadManagementError = Schema.Union([
  ThreadManagementThreadNotFoundError,
  ThreadManagementRunNotFoundError,
  ThreadManagementThreadArchivedError,
  ThreadManagementNoSteerableRunError,
  ThreadManagementRunOutputRejectedError,
  ThreadManagementThreadNotInterruptibleError,
  ThreadManagementProjectionLoadError,
  ThreadManagementProjectThreadsListError,
  ThreadManagementDurableRunProjectionError,
  ThreadManagementProviderInstanceDisabledError,
  ThreadManagementWorktreeRestoreError,
]);
export type ThreadManagementError = typeof ThreadManagementError.Type;

type ThreadManagementFailure = ThreadManagementError | Orchestrator.OrchestratorV2Error;

export interface ThreadManagementServiceShape {
  readonly searchThreadStream: (
    input: OrchestrationV2SearchThreadInput,
  ) => Stream.Stream<OrchestrationV2SearchThreadResult, Orchestrator.OrchestratorV2Error>;
  readonly searchThread: (
    input: OrchestrationV2SearchThreadInput,
  ) => Effect.Effect<OrchestrationV2SearchThreadResult, Orchestrator.OrchestratorV2Error>;
  readonly ensureLegacyTranscript: (
    threadId: ThreadId,
  ) => Effect.Effect<void, LegacyV1ThreadImporter.LegacyV1ThreadImportError>;
  readonly dispatch: (
    command: OrchestrationV2ServerCommand,
  ) => Effect.Effect<
    Orchestrator.OrchestratorV2DispatchResult,
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  readonly getThreadHistoryPage: (
    ...args: [
      ...Parameters<Orchestrator.OrchestratorV2["Service"]["getThreadHistoryPage"]>,
      throughStart?: boolean,
    ]
  ) => ReturnType<Orchestrator.OrchestratorV2["Service"]["getThreadHistoryPage"]>;
  readonly getTimelinePage: Orchestrator.OrchestratorV2["Service"]["getTimelinePage"];
  readonly getForkPrefixInfo?: Orchestrator.OrchestratorV2["Service"]["getForkPrefixInfo"];
  readonly listChildForks?: Orchestrator.OrchestratorV2["Service"]["listChildForks"];
  readonly compactEphemeralForkHandoffs?: Orchestrator.OrchestratorV2["Service"]["compactEphemeralForkHandoffs"];
  readonly getMessageCount: Orchestrator.OrchestratorV2["Service"]["getMessageCount"];
  readonly getRunCount: Orchestrator.OrchestratorV2["Service"]["getRunCount"];
  readonly getMessagesById: Orchestrator.OrchestratorV2["Service"]["getMessagesById"];
  readonly getTurnItem: (input: {
    readonly threadId: ThreadId;
    readonly itemId: TurnItemId;
  }) => Effect.Effect<OrchestrationV2GetTurnItemResult, Orchestrator.OrchestratorV2Error>;
  readonly getThreadRecords: Orchestrator.OrchestratorV2["Service"]["getThreadRecords"];
  readonly getWorkspaceMoveBlocker: Orchestrator.OrchestratorV2["Service"]["getWorkspaceMoveBlocker"];
  readonly hasUnsettledCheckpointCapture: Orchestrator.OrchestratorV2["Service"]["hasUnsettledCheckpointCapture"];
  readonly hasUnreadSteer: Orchestrator.OrchestratorV2["Service"]["hasUnreadSteer"];
  readonly awaitActiveSteerDelivery: Orchestrator.OrchestratorV2["Service"]["awaitActiveSteerDelivery"];
  readonly getThreadProjection: (
    threadId: ThreadId,
  ) => Effect.Effect<OrchestrationV2ThreadProjection, Orchestrator.OrchestratorV2Error>;
  readonly getCheckpointContext: Orchestrator.OrchestratorV2["Service"]["getCheckpointContext"];
  readonly getThreadSnapshot: Orchestrator.OrchestratorV2["Service"]["getThreadSnapshot"];
  readonly getThreadTranscript: (
    threadId: ThreadId,
  ) => Effect.Effect<
    OrchestrationV2ThreadTranscript,
    Orchestrator.OrchestratorV2Error | ThreadTranscriptTooLargeError,
    ServerEnvironment.ServerEnvironmentIdentity
  >;
  readonly getThreadSnapshotWindow: Orchestrator.OrchestratorV2["Service"]["getThreadSnapshotWindow"];
  readonly getProjectThreadRecords: <K extends ProjectionRecordField>(
    input: { readonly projectId: ProjectId; readonly threadId: ThreadId },
    fields: ReadonlyArray<K>,
    filter?: ProjectionRecordFilter,
  ) => Effect.Effect<
    ProjectionRecords<K>,
    ThreadManagementProjectionLoadError | ThreadManagementThreadNotFoundError
  >;
  readonly getAgentAwarenessSnapshot: Orchestrator.OrchestratorV2["Service"]["getAgentAwarenessSnapshot"];
  readonly getShellSnapshot: (
    options?: Pick<
      ShellSnapshotOptions,
      | "location"
      | "projectId"
      | "unsettledOnly"
      | "activityCandidatesOnly"
      | "worktreePath"
      | "threadIds"
    >,
  ) => Effect.Effect<OrchestrationV2ThreadShellSnapshot, Orchestrator.OrchestratorV2Error>;
  readonly listActiveSubagentThreadIds: Orchestrator.OrchestratorV2["Service"]["listActiveSubagentThreadIds"];
  readonly countThreads: Orchestrator.OrchestratorV2["Service"]["countThreads"];
  readonly listActiveShellIndex: Orchestrator.OrchestratorV2["Service"]["listActiveShellIndex"];
  readonly listOlderSettledThreads: Orchestrator.OrchestratorV2["Service"]["listOlderSettledThreads"];
  readonly readShellSnapshot: (
    options?: Pick<ShellSnapshotOptions, "location" | "familyOf" | "worktreePath" | "threadIds">,
  ) => Effect.Effect<
    Effect.Effect<OrchestrationV2ThreadShellSnapshot, Orchestrator.OrchestratorV2Error>,
    Orchestrator.OrchestratorV2Error
  >;
  readonly getThreadShell: Orchestrator.OrchestratorV2["Service"]["getThreadShell"];
  readonly listAppOwnedChildThreadIds: Orchestrator.OrchestratorV2["Service"]["listAppOwnedChildThreadIds"];
  readonly findAppOwnedTaskThreadId: Orchestrator.OrchestratorV2["Service"]["findAppOwnedTaskThreadId"];
  readonly getThreadLinkMetadata: Orchestrator.OrchestratorV2["Service"]["getThreadLinkMetadata"];
  readonly getThreadTitles: Orchestrator.OrchestratorV2["Service"]["getThreadTitles"];
  /** Omit `projectId` to list every project's threads. Side chats are never listed. */
  readonly listProjectThreads: (input: {
    readonly threadId?: ThreadId | undefined;
    readonly projectId?: ProjectId | undefined;
    readonly includeSubagents: boolean;
    readonly liveCandidatesOnly?: boolean;
    /** Lists archived threads instead of active ones. */
    readonly archived?: boolean;
  }) => Effect.Effect<ReadonlyArray<ActiveThreadListEntry>, ThreadManagementError>;
  readonly sendToThread: (
    input: ThreadManagementSendInput,
  ) => Effect.Effect<ThreadManagementSendResult, ThreadManagementFailure>;
  /**
   * Send now for a scheduled task's queued run: moves its message into the running turn only
   * when it steers that turn as is. False, or a refused dispatch, leaves the message queued.
   */
  readonly steerQueuedRun: (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly queuedRunId: RunId;
  }) => Effect.Effect<
    boolean,
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  /** Stores what the thread's running turn returns, once it fits the schema that turn declared. */
  readonly submitRunOutput: (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly json: string;
  }) => Effect.Effect<{ readonly runId: RunId }, ThreadManagementFailure>;
  readonly assertProviderInstanceEnabled: (input: {
    readonly projectId: ProjectId;
    readonly commandId: CommandId;
    readonly instanceId: ProviderInstanceId;
  }) => Effect.Effect<void, ThreadManagementProviderInstanceDisabledError>;
  readonly isProviderInstanceEnabledForProject: (input: {
    readonly projectId: ProjectId;
    readonly instanceId: ProviderInstanceId;
  }) => Effect.Effect<boolean>;
  /** Receipt replays start no work; skip enablement checks with the same command id so settings cannot reject accepted retries. */
  readonly hasReceipt: (commandId: CommandId) => Effect.Effect<boolean>;
  /** Only accepted commands made a message and a run; dispatch replays a rejected one. */
  readonly hasAcceptedReceipt: (commandId: CommandId) => Effect.Effect<boolean>;
  readonly waitForThread: (
    input: ThreadManagementWaitInput,
  ) => Effect.Effect<ThreadManagementWaitResult, ThreadManagementError>;
  /** Waits for the agent's run and automatic follow-ups before settling.
   * A new user turn or an unsuccessful ending leaves the thread active. */
  readonly settleAfterRun: (input: {
    readonly projectId: ProjectId;
    readonly threadId: ThreadId;
    readonly runId: RunId;
  }) => Effect.Effect<void, ThreadManagementFailure>;
  readonly settleThread: (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly byOwnAgent: boolean;
  }) => Effect.Effect<
    { readonly sequence: number } | { readonly settlesWhenTurnEnds: true },
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  readonly interruptThread: (
    input: ThreadManagementInterruptInput,
  ) => Effect.Effect<ThreadManagementInterruptResult, ThreadManagementFailure>;
  readonly stopWorkflow: (
    input: OrchestrationV2StopWorkflowInput,
  ) => Effect.Effect<void, OrchestrationV2StopWorkflowError>;
  /**
   * Kills the thread's agent for a provider that no longer responds, then ends
   * its turn as interrupted. Never kills a process other working threads share.
   */
  readonly forceStopThread: (
    input: OrchestrationV2ForceStopThreadInput,
  ) => Effect.Effect<OrchestrationV2ForceStopThreadResult, OrchestrationV2ForceStopThreadError>;
  readonly awaitBackgroundTasks: (input: {
    readonly threadId: ThreadId;
    readonly taskIds: ReadonlyArray<string>;
    readonly awaited: boolean;
    /** Only a person can end the awaited work; ignored when unmarking. */
    readonly needsUserAction?: boolean;
  }) => Effect.Effect<
    { readonly matched: ReadonlyArray<string>; readonly unmatched: ReadonlyArray<string> },
    ThreadManagementBackgroundWaitError
  >;
  readonly stopDelegatedTasks: (input: {
    readonly remoteDispatch?: Orchestrator.OrchestratorV2["Service"]["dispatch"];
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly reason?: string | undefined;
  }) => Effect.Effect<
    void,
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  readonly setThreadProject: (
    input: ThreadManagementSetProjectInput,
  ) => Effect.Effect<ThreadManagementSetProjectResult, ThreadProjectChangeError>;
  readonly requestProjectChangeApproval: (
    input: ThreadManagementRequestProjectChangeApprovalInput,
  ) => Effect.Effect<ThreadManagementRequestProjectChangeApprovalResult, ThreadProjectChangeError>;
  readonly respondToProjectChangeApproval: (
    command: Extract<OrchestrationV2Command, { readonly type: "runtime-request.respond" }>,
  ) => Effect.Effect<
    Orchestrator.OrchestratorV2DispatchResult,
    Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
  >;
  readonly getPendingProjectChangeApproval: (
    requestId: RuntimeRequestId,
  ) => Effect.Effect<PendingProjectChangeApproval | undefined>;
  readonly getThreadEventSequence: Orchestrator.OrchestratorV2["Service"]["getThreadEventSequence"];
  readonly recoverDelegatedTask: Orchestrator.OrchestratorV2["Service"]["recoverDelegatedTask"];
  readonly cancelDelegatedTask: Orchestrator.OrchestratorV2["Service"]["cancelDelegatedTask"];
  readonly reparentDelegatedTask: Orchestrator.OrchestratorV2["Service"]["reparentDelegatedTask"];
  readonly delegatedTaskResultPending: Orchestrator.OrchestratorV2["Service"]["delegatedTaskResultPending"];
  readonly delegatedTaskUsageLimit: Orchestrator.OrchestratorV2["Service"]["delegatedTaskUsageLimit"];
  readonly streamStoredEvents: Orchestrator.OrchestratorV2["Service"]["streamStoredEvents"];
  readonly streamStoredEventsFrom: Orchestrator.OrchestratorV2["Service"]["streamStoredEventsFrom"];
  readonly streamDomainEvents: Orchestrator.OrchestratorV2["Service"]["streamDomainEvents"];
  readonly streamDomainEventsFrom: Orchestrator.OrchestratorV2["Service"]["streamDomainEventsFrom"];
  readonly streamReactorEvents: Orchestrator.OrchestratorV2["Service"]["streamReactorEvents"];
}

export class ThreadManagementService extends Context.Service<
  ThreadManagementService,
  ThreadManagementServiceShape
>()("t3/orchestration-v2/ThreadManagementService") {}

export const ACTIVE_RUN_STATUSES = [
  "preparing",
  "starting",
  "running",
  "waiting",
] as const satisfies ReadonlyArray<OrchestrationV2Run["status"]>;

export function isActiveRun(run: OrchestrationV2Run): boolean {
  return (ACTIVE_RUN_STATUSES as ReadonlyArray<OrchestrationV2Run["status"]>).includes(run.status);
}

export function isTerminalRunStatus(
  status: OrchestrationV2Run["status"],
): status is ThreadManagementTerminalRunStatus {
  return (
    status === "completed" ||
    status === "failed" ||
    status === "cancelled" ||
    status === "interrupted" ||
    status === "rolled_back"
  );
}

function latestRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): OrchestrationV2Run | undefined {
  return projection.runs.toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

export function latestActiveRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): OrchestrationV2Run | undefined {
  return projection.runs
    .filter(isActiveRun)
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

function latestSteerableRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "providerTurns">,
): OrchestrationV2Run | undefined {
  return projection.runs
    .filter(
      (run) =>
        run.status === "running" &&
        run.activeAttemptId !== null &&
        projection.providerTurns.some(
          (turn) => turn.runAttemptId === run.activeAttemptId && turn.status === "running",
        ),
    )
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

const SETTLE_AFTER_RUN_WAIT_MS = 24 * 60 * 60 * 1_000;
const FORCE_STOP_REASON = "Force stopped by user";
const FORCE_STOP_RELEASE_WAIT = "10 seconds";
const isForceStopThreadError = Schema.is(OrchestrationV2ForceStopThreadError);

const make = Effect.gen(function* () {
  const observe = yield* HistoryReads.HistoryReads;
  const threadDispatch = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const commandOutput = yield* CommandOutputHub.CommandOutputHub;
  const withLiveRows = (rows: ReadonlyArray<OrchestrationV2ProjectedTurnItem>) =>
    Effect.forEach(rows, (row) =>
      commandOutput
        .withLiveOutput(row.item)
        .pipe(Effect.map((item) => (item === row.item ? row : { ...row, item }))),
    );
  const layerScope = yield* Effect.scope;
  const agentScope = yield* AgentScope;
  const legacyImporter = yield* LegacyV1ThreadImporter.LegacyV1ThreadImporter;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
  const worktreeRestore = yield* ThreadWorktreeRestore;
  const defaultEventSink = yield* Effect.serviceOption(EventSink.EventSinkV2);
  const defaultProjectionStore = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);
  const defaultFileSystem = yield* Effect.serviceOption(FileSystem.FileSystem);
  const defaultRandom = yield* Effect.serviceOption(SecureRandom.SecureRandom);
  const projectChangeLocks = yield* KeyedLock.make<ThreadId>();
  const pendingProjectChangeApprovals = new Map<RuntimeRequestId, PendingProjectChangeApproval>();
  const projectChangeResponseReceipts = new Map<
    CommandId,
    Orchestrator.OrchestratorV2DispatchResult
  >();
  let projectChangeRequestCounter = 0;
  const sideChatCacheFork = yield* Effect.serviceOption(
    SideChatCacheForkService.SideChatCacheForkService,
  );
  const pinStore = yield* CliproxyAccountPinStore;

  const assertProviderInstanceEnabled: ThreadManagementServiceShape["assertProviderInstanceEnabled"] =
    (input) =>
      receipts.getByCommandId(input.commandId).pipe(
        Effect.orElseSucceed(() => Option.none()),
        Effect.flatMap((receipt) =>
          Option.isSome(receipt)
            ? Effect.void
            : serverSettings.getSettings.pipe(
                Effect.orDie,
                Effect.flatMap((current) =>
                  resolveProjectProviderInstanceEnabled(current, input.projectId, input.instanceId)
                    ? Effect.void
                    : new ThreadManagementProviderInstanceDisabledError({
                        projectId: input.projectId,
                        instanceId: input.instanceId,
                      }),
                ),
              ),
        ),
      );

  const isProviderInstanceEnabledForProject: ThreadManagementServiceShape["isProviderInstanceEnabledForProject"] =
    (input) =>
      serverSettings.getSettings.pipe(
        Effect.orDie,
        Effect.map((current) =>
          resolveProjectProviderInstanceEnabled(current, input.projectId, input.instanceId),
        ),
      );

  const hasReceipt: ThreadManagementServiceShape["hasReceipt"] = (commandId) =>
    receipts.getByCommandId(commandId).pipe(
      Effect.orElseSucceed(() => Option.none()),
      Effect.map(Option.isSome),
    );

  const hasAcceptedReceipt: ThreadManagementServiceShape["hasAcceptedReceipt"] = (commandId) =>
    receipts.getByCommandId(commandId).pipe(
      Effect.map((receipt) => Option.isSome(receipt) && receipt.value.status === "accepted"),
      Effect.orElseSucceed(() => false),
    );

  const ensureLegacyTranscript = Effect.fn(
    "orchestrationV2.threadManagement.ensureLegacyTranscript",
    { attributes: routineSpan },
  )(function* (threadId: ThreadId) {
    yield* legacyImporter.ensureTranscript(threadId).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("Unable to hydrate migrated v1 thread transcript", {
          threadId,
          cause,
        }),
      ),
    );
  });

  const ensureProjectionTranscript = (threadId: ThreadId) =>
    ensureLegacyTranscript(threadId).pipe(
      Effect.mapError(
        (cause) =>
          new Orchestrator.OrchestratorProjectionError({
            threadId,
            cause,
          }),
      ),
    );

  const ensureCommandTranscripts = Effect.fn(
    "orchestrationV2.threadManagement.ensureCommandTranscripts",
  )(function* (command: OrchestrationV2ServerCommand) {
    yield* Effect.forEach(
      existingThreadIdsForCommand(command),
      (threadId) => ensureLegacyTranscript(threadId),
      { discard: true },
    ).pipe(
      Effect.mapError(
        (cause) =>
          new Orchestrator.OrchestratorDispatchError({
            commandId: command.commandId,
            commandType: command.type,
            cause,
          }),
      ),
    );
  });

  const getThreadProjection: ThreadManagementServiceShape["getThreadProjection"] = (threadId) =>
    ensureProjectionTranscript(threadId).pipe(
      Effect.andThen(orchestrator.getThreadProjection(threadId)),
    );

  const getCheckpointContext: ThreadManagementServiceShape["getCheckpointContext"] = (threadId) =>
    ensureProjectionTranscript(threadId).pipe(
      Effect.andThen(orchestrator.getCheckpointContext(threadId)),
    );

  const getThreadSnapshot: ThreadManagementServiceShape["getThreadSnapshot"] = (threadId) =>
    ensureProjectionTranscript(threadId).pipe(
      Effect.andThen(orchestrator.getThreadSnapshot(threadId)),
      Effect.map((snapshot) => {
        observe?.("snapshot", snapshot.projection.visibleTurnItems);
        return snapshot;
      }),
    );
  // Full-thread exports can otherwise hold every SQLite reader and stall ordinary thread opens.
  const transcriptExportPermits = yield* Semaphore.make(2);
  const getThreadTranscript = Effect.fn("orchestrationV2.threadManagement.getThreadTranscript")(
    function* (threadId: ThreadId) {
      yield* ensureProjectionTranscript(threadId);
      const byteFloor = yield* orchestrator.getTranscriptByteFloor(
        threadId,
        PROVIDER_SEND_TURN_MAX_FILE_BYTES,
      );
      if (byteFloor > PROVIDER_SEND_TURN_MAX_FILE_BYTES) {
        return yield* new ThreadTranscriptTooLargeError({ threadId });
      }
      const { projection } = yield* orchestrator.getThreadSnapshot(threadId);
      const environment = yield* ServerEnvironment.ServerEnvironmentIdentity;
      const transcript = {
        threadId: projection.thread.id,
        title: projection.thread.title,
        updatedAt: projection.updatedAt,
        items: yield* withLiveRows(projection.visibleTurnItems),
      };
      let sizeBytes = Buffer.byteLength(
        threadTranscriptHeader(yield* environment.getEnvironmentId, transcript),
        "utf8",
      );
      if (sizeBytes > PROVIDER_SEND_TURN_MAX_FILE_BYTES) {
        return yield* new ThreadTranscriptTooLargeError({ threadId });
      }
      for (const row of transcript.items) {
        sizeBytes += projectedRowEncodedBytes(row) + 1;
        if (sizeBytes > PROVIDER_SEND_TURN_MAX_FILE_BYTES) {
          return yield* new ThreadTranscriptTooLargeError({ threadId });
        }
      }
      observe?.("export", transcript.items);
      return transcript;
    },
    transcriptExportPermits.withPermits(1),
  );
  const getThreadSnapshotWindow: ThreadManagementServiceShape["getThreadSnapshotWindow"] = (
    threadId,
    options,
  ) =>
    ensureProjectionTranscript(threadId).pipe(
      Effect.andThen(orchestrator.getThreadSnapshotWindow(threadId, options)),
      Effect.map((snapshot) => {
        observe?.("window", snapshot.projection.visibleTurnItems);
        return snapshot;
      }),
    );

  const assertDispatchTargetEnabled = (command: OrchestrationV2ServerCommand) => {
    switch (command.type) {
      case "thread.metadata.update":
        return command.continuation === undefined
          ? Effect.void
          : orchestrator.getThreadRecords(command.threadId, []).pipe(
              Effect.flatMap((projection) =>
                assertProviderInstanceEnabled({
                  projectId: projection.thread.projectId,
                  commandId: command.commandId,
                  instanceId: projection.thread.modelSelection.instanceId,
                }),
              ),
            );
      case "message.dispatch":
        return orchestrator.getThreadRecords(command.threadId, []).pipe(
          Effect.flatMap((projection) =>
            assertProviderInstanceEnabled({
              projectId: projection.thread.projectId,
              commandId: command.commandId,
              instanceId: (command.modelSelection ?? projection.thread.modelSelection).instanceId,
            }),
          ),
        );
      case "delegated_task.request":
        return orchestrator.getThreadRecords(command.parentThreadId, []).pipe(
          Effect.flatMap((parent) =>
            assertProviderInstanceEnabled({
              projectId: parent.thread.projectId,
              commandId: command.commandId,
              instanceId: command.modelSelection.instanceId,
            }),
          ),
        );
      case "prepared-run.release":
      case "prepared-run.retry":
        return orchestrator
          .getThreadRecords(command.threadId, ["runs"], { runIds: [command.runId] })
          .pipe(
            Effect.flatMap((projection) => {
              const run = projection.runs.find((candidate) => candidate.id === command.runId);
              return run === undefined
                ? Effect.void
                : assertProviderInstanceEnabled({
                    projectId: projection.thread.projectId,
                    commandId: command.commandId,
                    instanceId: run.providerInstanceId,
                  });
            }),
          );
      default:
        return Effect.void;
    }
  };

  const dispatchWithForkAffinity = Effect.fn("ThreadManagementService.dispatchWithForkAffinity")(
    function* <E, R>(
      command: Extract<OrchestrationV2ServerCommand, { readonly type: "thread.fork" }>,
      runDispatch: () => Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, E, R>,
    ) {
      const alreadyPinned = pinStore.getPinnedAccount(command.targetThreadId) !== undefined;
      let pinnedByDispatch = false;
      if (!alreadyPinned) {
        const sourceAccount =
          (yield* pinStore
            .resolveBoundAccount(command.sourceThreadId)
            .pipe(Effect.orElseSucceed(() => undefined))) ??
          pinStore.getPinnedAccount(command.sourceThreadId);
        if (sourceAccount !== undefined) {
          pinStore.pinThreadAccount(command.targetThreadId, sourceAccount);
          pinnedByDispatch = true;
        }
      }
      const resultExit = yield* Effect.exit(runDispatch());
      if (Exit.isFailure(resultExit)) {
        if (pinnedByDispatch) {
          pinStore.clearPinnedAccount(command.targetThreadId);
          pinStore.forgetThread(command.targetThreadId);
        }
        return yield* Effect.failCause(resultExit.cause);
      }
      return resultExit.value;
    },
  );

  const dispatch: ThreadManagementServiceShape["dispatch"] = (command) => {
    if (
      command.type === "runtime-request.respond" &&
      isProjectChangeApprovalRequestId(command.requestId)
    ) {
      return respondToProjectChangeApproval(command);
    }
    const result = ensureCommandTranscripts(command).pipe(
      Effect.andThen(assertDispatchTargetEnabled(command)),
      Effect.andThen(
        command.type === "message.dispatch" && Option.isSome(sideChatCacheFork)
          ? sideChatCacheFork.value.dispatchMessage(command, () => orchestrator.dispatch(command))
          : command.type === "thread.fork"
            ? dispatchWithForkAffinity(command, () => orchestrator.dispatch(command))
            : orchestrator.dispatch(command),
      ),
    );
    if (!observe || command.type !== "thread.visit" || !command.opened) return result;
    return result.pipe(
      Effect.map((response) => {
        if (!response.replayed) observe("open", command.threadId);
        return response;
      }),
    );
  };

  const getProjectThreadRecords: ThreadManagementServiceShape["getProjectThreadRecords"] = (
    input,
    fields,
    filter,
  ) =>
    ensureProjectionTranscript(input.threadId).pipe(
      Effect.andThen(orchestrator.getThreadRecords(input.threadId, fields, filter)),
      Effect.mapError(
        (cause) =>
          new ThreadManagementProjectionLoadError({
            projectId: input.projectId,
            threadId: input.threadId,
            cause,
          }),
      ),
      Effect.filterOrFail(
        (projection) =>
          projection.thread.projectId === input.projectId && projection.thread.deletedAt === null,
        (_projection) =>
          new ThreadManagementThreadNotFoundError({
            projectId: input.projectId,
            threadId: input.threadId,
          }),
      ),
    );

  const listProjectThreads: ThreadManagementServiceShape["listProjectThreads"] = (input) =>
    orchestrator
      .listActiveThreads(input.projectId, input.liveCandidatesOnly, input.threadId, input.archived)
      .pipe(
        Effect.mapError(
          (cause) =>
            new ThreadManagementProjectThreadsListError({
              projectId: input.projectId,
              cause,
            }),
        ),
        Effect.map((threads) =>
          threads
            .filter((thread) =>
              input.includeSubagents
                ? thread.lineage.sideChat !== true
                : isListedThreadLineage(thread.lineage) && !isDelegatedAppThread(thread),
            )
            .toSorted(
              (left, right) =>
                DateTime.toEpochMillis(right.updatedAt) - DateTime.toEpochMillis(left.updatedAt) ||
                right.id.localeCompare(left.id),
            ),
        ),
      );

  const sendToThread: ThreadManagementServiceShape["sendToThread"] = Effect.fn(
    "ThreadManagementService.sendToThread",
  )(function* (input) {
    // A fresh send, or one that asks for a result, never joins a running turn.
    const startsNewTurn = input.freshContext === true || input.outputSchema !== undefined;
    const mode =
      startsNewTurn && (input.mode === "steer" || input.mode === "restart") ? "queue" : input.mode;
    const target =
      mode === "queue"
        ? { ...(yield* getProjectThreadRecords(input, [])), runs: [], providerTurns: [] }
        : yield* getProjectThreadRecords(input, ["runs", "providerTurns"], {
            runStatuses: ["running"],
            runningProviderTurnsOnly: true,
          });
    if (target.thread.archivedAt !== null) {
      return yield* new ThreadManagementThreadArchivedError({
        threadId: input.threadId,
      });
    }
    const schemaProblem =
      input.outputSchema === undefined ? null : outputRequestProblem(input.outputSchema, input);
    if (schemaProblem !== null) {
      return yield* new ThreadManagementRunOutputRejectedError({
        threadId: input.threadId,
        problem: schemaProblem,
      });
    }
    const steerableRun = mode === "queue" ? undefined : latestSteerableRun(target);
    const explicitSteer = mode === "steer" || mode === "restart";
    const missingSteeringTarget = explicitSteer && steerableRun === undefined;
    // A command receipt outlives its target turn. Dispatch validates and replays it.
    if (missingSteeringTarget && !(yield* hasReceipt(input.commandId))) {
      return yield* new ThreadManagementNoSteerableRunError({
        threadId: input.threadId,
        mode,
      });
    }

    let dispatchMode: Extract<
      OrchestrationV2Command,
      { readonly type: "message.dispatch" }
    >["dispatchMode"];
    if (!startsNewTurn && (explicitSteer || mode === "auto") && steerableRun !== undefined) {
      dispatchMode = {
        type: mode === "restart" ? "restart_active" : "steer_active",
        targetRunId: steerableRun.id,
      };
    } else {
      dispatchMode = {
        type:
          mode === "queue" || (startsNewTurn && steerableRun !== undefined)
            ? "queue_after_active"
            : "start_immediately",
      };
    }

    // Turn start would fail on its own after the send reported success; a replay keeps its answer.
    // A live steer, a receipt replay without a target turn and a compaction need no workspace.
    if (
      !missingSteeringTarget &&
      dispatchMode.type !== "steer_active" &&
      !isCompactionCommandMessage({
        role: "user",
        text: input.text,
        attachments: input.attachments,
      })
    ) {
      yield* worktreeRestore
        .restore(target.thread)
        .pipe(
          Effect.catch((cause) =>
            hasReceipt(input.commandId).pipe(
              Effect.flatMap((replay) =>
                replay
                  ? Effect.void
                  : Effect.fail(
                      new ThreadManagementWorktreeRestoreError({ threadId: input.threadId, cause }),
                    ),
              ),
            ),
          ),
        );
    }

    const dispatched = yield* dispatch({
      type: "message.dispatch",
      commandId: input.commandId,
      threadId: input.threadId,
      messageId: input.messageId,
      ...(input.scheduledTaskId === undefined ? {} : { scheduledTaskId: input.scheduledTaskId }),
      ...(input.senderThreadId === undefined ? {} : { senderThreadId: input.senderThreadId }),
      ...(input.linkedSender === undefined ? {} : { linkedSender: input.linkedSender }),
      text: input.text,
      ...(input.context === undefined ? {} : { context: input.context }),
      attachments: input.attachments,
      ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
      ...(input.freshContext ? { freshContext: true } : {}),
      ...(input.outputSchema === undefined ? {} : { outputSchema: input.outputSchema }),
      dispatchMode,
      ...(mode === "auto" ? { deliveryIntent: "auto" } : {}),
      ...(mode === "queue" ? { explicitQueue: true as const } : {}),
      createdBy: input.createdBy,
      creationSource: input.creationSource,
    });
    const projection = yield* getProjectThreadRecords(input, ["runs", "messages", "turnItems"], {
      messageIds: [input.messageId],
      runForMessageId: input.messageId,
      firstUserMessageItemForMessageId: input.messageId,
    });
    const message = projection.messages.find((candidate) => candidate.id === input.messageId);
    const run =
      message?.runId === null || message?.runId === undefined
        ? undefined
        : projection.runs.find((candidate) => candidate.id === message.runId);
    const turnItem =
      projection.turnItems.find(
        (
          candidate,
        ): candidate is Extract<OrchestrationV2TurnItem, { readonly type: "user_message" }> =>
          candidate.type === "user_message" && candidate.messageId === input.messageId,
      ) ?? null;
    if (
      message === undefined ||
      run === undefined ||
      (turnItem === null && run.status !== "queued")
    ) {
      return yield* new ThreadManagementDurableRunProjectionError({
        threadId: input.threadId,
        messageId: input.messageId,
      });
    }
    // A provider without interrupt-and-restart stops the turn and runs the
    // restart as the next turn. Read from this command's own events, so a replay agrees.
    const restartedAsNextTurn =
      mode === "restart" &&
      dispatched.storedEvents.some(
        ({ event }) =>
          event.type === "turn-item.updated" &&
          event.payload.type === "run_interrupt_request" &&
          event.payload.runId !== run.id,
      );
    const delivery: ThreadManagementSendResult["delivery"] = restartedAsNextTurn
      ? "restarted"
      : turnItem === null || turnItem.inputIntent === "queued_turn"
        ? "queued"
        : turnItem.inputIntent === "turn_start"
          ? "started"
          : mode === "restart"
            ? "restarted"
            : "steered";
    // Dispatch writes a steer as completed at once; only a provider's later completion is a read.
    const read =
      delivery !== "steered" || turnItem === null
        ? undefined
        : turnItem.status === "completed" &&
          turnItem.startedAt !== null &&
          turnItem.completedAt !== null &&
          DateTime.toEpochMillis(turnItem.completedAt) > DateTime.toEpochMillis(turnItem.startedAt);
    return {
      dispatch: dispatched,
      message,
      run,
      turnItem,
      delivery,
      ...(read === undefined ? {} : { read }),
    };
  });

  const steerQueuedRun: ThreadManagementServiceShape["steerQueuedRun"] = Effect.fn(
    "ThreadManagementService.steerQueuedRun",
  )(function* (input) {
    const target = yield* orchestrator.getThreadRecords(input.threadId, [
      "runs",
      "providerTurns",
      "runtimeRequests",
      "providerThreads",
      "providerSessions",
    ]);
    const steerableRun = latestSteerableRun(target);
    // Early exits only; the orchestrator decides again under the thread lock.
    if (steerableRun === undefined) return false;
    const turns = providerTurnCapabilities(target, steerableRun);
    if (
      turns?.supportsActiveSteering !== true ||
      turns.activeSteeringInterruptsTools === true ||
      target.runtimeRequests.some((request) => request.status === "pending") ||
      !(yield* isProviderInstanceEnabledForProject({
        projectId: target.thread.projectId,
        instanceId: steerableRun.providerInstanceId,
      }))
    ) {
      return false;
    }
    yield* dispatch({
      type: "queued-message.promote-to-steer",
      commandId: input.commandId,
      threadId: input.threadId,
      queuedRunId: input.queuedRunId,
      targetRunId: steerableRun.id,
      unattended: true,
    });
    return true;
  });

  const submitRunOutput: ThreadManagementServiceShape["submitRunOutput"] = Effect.fn(
    "ThreadManagementService.submitRunOutput",
  )(function* (input) {
    const records = yield* orchestrator.getThreadRecords(input.threadId, ["runs"]);
    // A retry of a submission already taken answers for the run it went to, which a run asked for
    // a result since may have followed. Replaying the receipt ignores the command's run and value.
    const receipt = yield* receipts
      .getByCommandId(input.commandId)
      .pipe(Effect.orElseSucceed(() => Option.none()));
    const anyRun = records.runs[0];
    if (Option.isSome(receipt) && receipt.value.status === "accepted" && anyRun !== undefined) {
      const replayed = yield* orchestrator.dispatch({
        type: "run.output.submit",
        commandId: input.commandId,
        threadId: input.threadId,
        runId: anyRun.id,
        value: null,
      });
      const runId = replayed.storedEvents.find(({ event }) => event.type === "run.output-submitted")
        ?.event.runId;
      if (runId !== undefined) return { runId };
    }
    const active = latestActiveRun(records);
    // A turn that ended without its result still owes it: the agent may have ended it to wait
    // for something, and answer from the turn that woke it. Only the newest started run asked for
    // one can owe it, and only while the agent's conversation still reaches it.
    const asked = records.runs
      .filter(
        (candidate) =>
          candidate.outputSchema !== undefined &&
          candidate.status !== "queued" &&
          !cancelledBeforeStart(candidate),
      )
      .toSorted((left, right) => right.ordinal - left.ordinal)[0];
    const owing = asked?.status === "completed" && asked.output === undefined ? asked : undefined;
    const forgotten =
      owing !== undefined &&
      records.runs.some((later) => later.freshContext === true && later.ordinal > owing.ordinal) &&
      contextBoundaryOrdinal(
        yield* orchestrator.getThreadRecords(input.threadId, ["runs", "turnItems"]),
      ) > owing.ordinal;
    const owed = forgotten ? undefined : owing;
    const run = active?.outputSchema !== undefined ? active : owed;
    if (active === undefined || run?.outputSchema === undefined) {
      return yield* new ThreadManagementRunOutputRejectedError({
        threadId: input.threadId,
        problem: "This turn was not asked for a result. Reply in your message instead.",
      });
    }
    const checked = yield* checkOutput(run.outputSchema, input.json);
    if (Result.isFailure(checked)) {
      return yield* new ThreadManagementRunOutputRejectedError({
        threadId: input.threadId,
        problem: checked.failure.problem,
        ...(checked.failure.cause === undefined ? {} : { cause: checked.failure.cause }),
      });
    }
    yield* dispatch({
      type: "run.output.submit",
      commandId: input.commandId,
      threadId: input.threadId,
      runId: run.id,
      value: checked.success,
    });
    return { runId: run.id };
  });

  const waitForThread: ThreadManagementServiceShape["waitForThread"] = Effect.fn(
    "ThreadManagementService.waitForThread",
  )(function* (input) {
    const loadError = (cause: unknown) =>
      new ThreadManagementProjectionLoadError({
        projectId: input.projectId,
        threadId: input.threadId,
        cause,
      });
    // Taken before the first read, so a run update between that read and
    // the subscription below still replays.
    const afterSequence = yield* orchestrator
      .getThreadEventSequence(input.threadId)
      .pipe(Effect.mapError(loadError));
    const readRunsWith = (runIds: ReadonlyArray<RunId> | undefined) =>
      getProjectThreadRecords(
        input,
        ["runs"],
        runIds === undefined ? undefined : { runIds, includeRestartContinuations: true },
      ).pipe(Effect.map(({ runs }) => runs));
    const messageRunId = (messageId: MessageId) =>
      getProjectThreadRecords(input, ["messages"], { messageIds: [messageId] }).pipe(
        Effect.map(({ messages }) => messages[0]?.runId),
      );
    const readRuns = readRunsWith(input.runId === undefined ? undefined : [input.runId]);
    const runs = yield* readRuns;
    const selectedRun =
      input.runId === undefined
        ? (latestUnheldRun(runs) ?? undefined)
        : runs.find((candidate) => candidate.id === input.runId);
    if (input.runId !== undefined && selectedRun === undefined) {
      return yield* new ThreadManagementRunNotFoundError({
        threadId: input.threadId,
        runId: input.runId,
      });
    }
    if (selectedRun === undefined) {
      return { threadId: input.threadId, run: null, timedOut: false };
    }
    // A declined continuation emits no event. When one blocker settles we
    // recheck all the work and subscribe to the next one.
    const continuations = yield* Queue.sliding<OrchestrationV2Run>(1);
    const watchContinuation = (run: OrchestrationV2Run) => {
      Queue.offerUnsafe(continuations, run);
    };
    // Stop discards an unread steer after its run ended, and a delivery effect settles without an
    // event. Watched only while a steer blocks the wait, as turn items stream constantly.
    const steerDeliveries = yield* Queue.sliding<{
      readonly runId: RunId;
      readonly afterSequence: number;
    }>(1);
    let watchedSteerRunId: RunId | undefined;
    // A restart cuts a run and continues it as a new run. Follow that chain,
    // so a cut run is not the answer while its continuation is pending.
    // Runs per matching event and is already covered by the waitForThread span.
    let targetRunId = selectedRun.id;
    // Work counts from the run that answers, so sends queued after it are left out.
    let anchorRun = selectedRun;
    const outcome = Effect.fnUntraced(function* (runs: ReadonlyArray<OrchestrationV2Run>) {
      const requestedId = input.runId ?? targetRunId;
      const found = runs.find((candidate) => candidate.id === requestedId);
      if (found === undefined) {
        return yield* new ThreadManagementRunNotFoundError({
          threadId: input.threadId,
          runId: requestedId,
        });
      }
      let current = found;
      let chain = runs;
      if (input.runId === undefined && found.status === "cancelled") {
        current = latestUnheldRun(runs.filter((run) => run.ordinal <= found.ordinal)) ?? found;
      } else if (found.status === "cancelled") {
        // Send now cancels the queued run. Its message can move again if the turn
        // declines it or ends without reading it, so follow the message on each read.
        const movedTo = yield* messageRunId(found.userMessageId);
        if (movedTo != null && movedTo !== found.id) {
          chain = yield* readRunsWith([movedTo]);
          current = chain.find((run) => run.id === movedTo) ?? found;
        }
        anchorRun = current;
      }
      targetRunId = current.id;
      const run = latestRestartContinuation(chain, current);
      const pending =
        isTerminalRunStatus(run.status) && (yield* orchestrator.restartContinuationPending(run));
      if (pending) watchContinuation(run);
      const owesOutput =
        input.untilOutput === true &&
        run.status === "completed" &&
        run.outputSchema !== undefined &&
        run.output === undefined;
      return {
        run,
        settled:
          (isTerminalRunStatus(run.status) && !pending && !owesOutput) ||
          (input.untilStarted === true && run.status !== "queued"),
      };
    });
    const untilDelegatedWorkSettled = input.untilDelegatedWorkSettled === true;
    const delegatedWorkResult = Effect.fnUntraced(function* (run: OrchestrationV2Run) {
      // A named run removed before it started has no work; another run's reply is not its answer.
      if (input.runId !== undefined && neverStarted(run)) return { resultRun: run, runs: [] };
      // The turn can end before an unread steer is requeued. Check ownership last so
      // a requeue committed during the delivery check cannot pass for a read steer.
      if (input.runId !== undefined && anchorRun.userMessageId !== selectedRun.userMessageId) {
        const messageId = selectedRun.userMessageId;
        const afterSequence = yield* orchestrator
          .getThreadEventSequence(input.threadId)
          .pipe(Effect.mapError(loadError));
        const unread = yield* orchestrator
          .hasUnreadSteer(input.threadId, messageId)
          .pipe(Effect.mapError(loadError));
        if (unread && watchedSteerRunId !== anchorRun.id) {
          watchedSteerRunId = anchorRun.id;
          Queue.offerUnsafe(steerDeliveries, { runId: anchorRun.id, afterSequence });
        }
        if (unread || (yield* messageRunId(messageId)) !== anchorRun.id) {
          return { resultRun: undefined, runs: [] };
        }
      }
      const all = yield* getProjectThreadRecords(
        input,
        ["runs", "messages", "subagents", "providerThreads"],
        { messageRoles: ["user"], monitorNotificationsOnly: true },
      );
      // A run's work is its own tasks and the wakes they lead to, not what a message sent to the
      // thread after it started: that would hold it until the whole queue drains. A later run
      // counts when it continues a counted run or wakes for one. Notifications without a source
      // run still count when they start a run on their own.
      const laterRuns = all.runs
        .filter((run) => input.runId !== undefined && run.ordinal > anchorRun.ordinal)
        .toSorted((a, b) => a.ordinal - b.ordinal);
      const laterMessages =
        laterRuns.length === 0
          ? []
          : (yield* getProjectThreadRecords(input, ["messages"], {
              messageRoles: ["user"],
              messageRunIds: laterRuns.map((run) => run.id),
            })).messages;
      const messagesByRun = Map.groupBy(laterMessages, (message) => message.runId);
      const dropped = new Set<RunId>();
      // Work an earlier run left open is that run's, unless the answering run continues it.
      if (input.runId !== undefined) {
        const runsById = new Map(all.runs.map((run) => [run.id, run]));
        const continued = new Set<RunId>();
        for (
          let ancestor = anchorRun.restartContinuationOfRunId;
          ancestor !== undefined && !continued.has(ancestor);
          ancestor = runsById.get(ancestor)?.restartContinuationOfRunId
        ) {
          continued.add(ancestor);
        }
        for (const run of all.runs) {
          if (run.ordinal < anchorRun.ordinal && !continued.has(run.id)) dropped.add(run.id);
        }
      }
      for (const run of laterRuns) {
        if (run.restartContinuationOfRunId !== undefined) {
          if (dropped.has(run.restartContinuationOfRunId)) dropped.add(run.id);
          continue;
        }
        const own = messagesByRun.get(run.id) ?? [];
        const wakes = own.flatMap((message) => {
          if (message.delegatedCompletion !== undefined) {
            return [message.delegatedCompletion.parentRunId];
          }
          const sourceRunId = message.notification?.sourceRunId;
          return sourceRunId === undefined ? [] : [sourceRunId];
        });
        if (wakes.some((parentRunId) => !dropped.has(parentRunId))) continue;
        if (wakes.length > 0 || own.some((message) => message.notification === undefined))
          dropped.add(run.id);
      }
      const kept = (runId: RunId | null | undefined) => runId == null || !dropped.has(runId);
      const records = {
        ...all,
        runs: all.runs.filter((run) => kept(run.id)),
        messages: all.messages.filter((message) => kept(message.runId)),
        subagents: all.subagents.filter((task) => kept(task.runId)),
        providerThreads: all.providerThreads.map((thread) => ({
          ...thread,
          pendingBackgroundTasks: thread.pendingBackgroundTasks?.filter((task) => kept(task.runId)),
        })),
      };
      const progress = delegatedTaskProgress(records);
      // A thread rolled back past all its work, with nothing left running, has no answer to wait for.
      if (
        progress.resultRun === undefined &&
        records.runs.every((run) => isTerminalRunStatus(run.status))
      ) {
        return { resultRun: latestRun(records), runs: records.runs };
      }
      if (progress.state !== "result_available" || progress.resultRun === undefined)
        return { resultRun: undefined, runs: records.runs };
      // The thread-wide check would count the runs left out above, so check the kept runs from
      // the result on, as that check does.
      const resultRun = progress.resultRun;
      if (dropped.size === 0) {
        const pending = yield* orchestrator
          .delegatedTaskResultPending(input.threadId, undefined, watchContinuation)
          .pipe(Effect.mapError(loadError));
        return { resultRun: pending ? undefined : resultRun, runs: records.runs };
      }
      const pending = yield* Effect.findFirst(
        records.runs.filter((run) => run.id === resultRun.id || runRanAfter(run, resultRun)),
        orchestrator.restartContinuationPending,
      );
      if (Option.isSome(pending)) watchContinuation(pending.value);
      return { resultRun: Option.isSome(pending) ? undefined : resultRun, runs: records.runs };
    });
    const blockingQuestions = Effect.fnUntraced(function* (
      runs: ReadonlyArray<OrchestrationV2Run>,
    ) {
      const active = runs.filter(
        (run) => !isTerminalRunStatus(run.status) && run.status !== "queued",
      );
      if (active.length === 0) return [];
      const { runtimeRequests } = yield* getProjectThreadRecords(input, ["runtimeRequests"], {
        runtimeRequestStatuses: ["pending"],
      });
      const questions = runtimeRequests.filter(
        (request) => request.kind === "user_input" && request.responseCapability.type === "live",
      );
      const ids: RuntimeRequestId[] = [];
      if (questions.length > 0) {
        const { nodes } = yield* getProjectThreadRecords(input, ["nodes"], {
          nodeIds: questions.map((question) => question.nodeId),
        });
        const activeNodes = new Set(
          nodes
            .filter((node) => active.some((run) => run.id === node.runId))
            .map((node) => node.id),
        );
        for (const question of questions) {
          if (activeNodes.has(question.nodeId)) ids.push(question.id);
        }
      }
      return ids.toSorted();
    });
    const evaluate = Effect.fn("orchestrationV2.threadManagement.evaluate")(function* (
      runs: ReadonlyArray<OrchestrationV2Run>,
    ) {
      const current = yield* outcome(runs);
      // Only the runs whose work holds this wait open can ask its caller a question.
      const delegated =
        current.settled && untilDelegatedWorkSettled
          ? yield* delegatedWorkResult(current.run)
          : undefined;
      if (input.questionCursor !== undefined) {
        const pendingQuestionRequestIds = yield* blockingQuestions(
          delegated?.runs ?? [current.run],
        );
        if (canonicalJsonDigest(pendingQuestionRequestIds) !== input.questionCursor) {
          return { ...current, settled: true, resultRun: undefined, pendingQuestionRequestIds };
        }
      }
      if (!delegated) return { ...current, resultRun: undefined };
      return {
        ...current,
        settled: delegated.resultRun !== undefined,
        resultRun: delegated.resultRun,
      };
    });
    const settledResult = (current: Effect.Success<ReturnType<typeof evaluate>>) => ({
      threadId: input.threadId,
      run: current.run,
      timedOut: !current.settled,
      ...("pendingQuestionRequestIds" in current
        ? { pendingQuestionRequestIds: current.pendingQuestionRequestIds }
        : {}),
      ...(current.resultRun === undefined ? {} : { resultRun: current.resultRun }),
    });
    const initial = yield* evaluate(runs);
    if (initial.settled) return settledResult(initial);

    const steerDeliverySettled = Stream.fromQueue(steerDeliveries).pipe(
      Stream.switchMap(({ runId, afterSequence }) => {
        const messageId = selectedRun.userMessageId;
        return Stream.merge(
          Stream.fromEffect(
            orchestrator.awaitActiveSteerDelivery(input.threadId, { messageId, runId }),
          ),
          orchestrator
            .streamStoredEventsFrom({
              threadId: input.threadId,
              afterSequence,
              eventType: "turn-item.updated",
            })
            .pipe(
              Stream.mapError(loadError),
              Stream.filter(
                ({ event }) =>
                  event.type === "turn-item.updated" &&
                  event.payload.type === "user_message" &&
                  event.payload.messageId === messageId,
              ),
            ),
        );
      }),
    );
    const wait = Stream.merge(
      Stream.mergeAll(
        (
          [
            "run.updated",
            "thread.deleted",
            ...(input.questionCursor === undefined ? [] : (["runtime-request.updated"] as const)),
            ...(input.untilOutput === true ? (["run.output-submitted"] as const) : []),
            // What delegated work reads besides runs: tasks and their
            // deliveries, and a provider thread's background tasks.
            ...(untilDelegatedWorkSettled
              ? (["subagent.updated", "provider-thread.updated"] as const)
              : []),
          ] as const
        ).map((eventType) =>
          orchestrator.streamStoredEventsFrom({
            threadId: input.threadId,
            afterSequence,
            eventType,
          }),
        ),
        { concurrency: "unbounded" },
      ).pipe(
        Stream.mapError(loadError),
        Stream.filter(
          (stored) =>
            untilDelegatedWorkSettled ||
            stored.event.type !== "run.updated" ||
            stored.event.payload.id === targetRunId ||
            (input.runId === undefined && stored.event.payload.ordinal < selectedRun.ordinal) ||
            stored.event.payload.restartContinuationOfRunId !== undefined,
        ),
      ),
      Stream.fromQueue(continuations).pipe(
        Stream.switchMap((run) => Stream.fromEffect(orchestrator.awaitRestartContinuation(run))),
      ),
    ).pipe(
      Stream.merge(steerDeliverySettled),
      Stream.mapEffect(() => readRuns.pipe(Effect.flatMap(evaluate))),
      Stream.filter((current) => current.settled),
      Stream.runHead,
      Effect.timeoutOption(Duration.millis(Math.max(1, input.timeoutMs))),
    );
    const waited = Option.flatten(yield* wait);
    if (Option.isSome(waited)) return settledResult(waited.value);
    // The run may have reached a terminal status while the timeout was
    // winning the race; the final projection read decides what actually
    // happened, so only a still-active run counts as timed out.
    return settledResult(yield* readRuns.pipe(Effect.flatMap(evaluate)));
  });

  const settleAfterRun: ThreadManagementServiceShape["settleAfterRun"] = Effect.fn(
    "orchestrationV2.threadManagement.settleAfterRun",
  )(function* (input) {
    const requestedAt = yield* DateTime.now;
    const requestedSequence = yield* orchestrator.getThreadEventSequence(input.threadId);
    const { run } = yield* waitForThread({ ...input, timeoutMs: SETTLE_AFTER_RUN_WAIT_MS });
    if (run?.status !== "completed") return;
    // A message steered into this run and read after the request supersedes it.
    const { turnItems } = yield* getProjectThreadRecords(input, ["turnItems"], {
      turnItemRunIds: [run.id],
      turnItemTypes: ["user_message"],
    });
    if (
      turnItems.some(
        (item) =>
          item.type === "user_message" &&
          (item.inputIntent === "steer" || item.inputIntent === "promoted_queued_to_steer") &&
          item.completedAt !== null &&
          !DateTime.isLessThan(DateTime.makeUnsafe(item.completedAt), requestedAt),
      )
    )
      return;
    const afterSequence = yield* orchestrator.getThreadEventSequence(input.threadId);
    const trySettle = Effect.gen(function* () {
      const sequence = yield* orchestrator.getThreadEventSequence(input.threadId);
      const records = yield* getProjectThreadRecords(input, ["runs"]);
      // An explicit unsettle after the request cancels it, even on an active thread. A new run's
      // dispatch also emits thread.unsettled, but clears the override instead of pinning it active.
      const unsettled = yield* orchestrator
        .streamStoredEventsFrom({
          threadId: input.threadId,
          afterSequence: requestedSequence,
          throughSequence: sequence,
          eventType: "thread.unsettled",
        })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "thread.unsettled" &&
              stored.event.payload.settledOverride === "active",
          ),
          Stream.runHead,
        );
      if (Option.isSome(unsettled)) return true;
      // Settling ends every watch; one the agent started after asking to settle must outlive it.
      if (
        threadPullRequestsOf(records.thread).some(
          (link) =>
            link.watch !== undefined &&
            !DateTime.isLessThan(DateTime.makeUnsafe(link.watch.startedAt), requestedAt),
        )
      )
        return true;
      const later = records.runs.filter((candidate) => candidate.ordinal > run.ordinal);
      const cancelledMessageIds = later
        .filter((candidate) => candidate.status === "cancelled")
        .map((candidate) => candidate.userMessageId);
      // Send now cancels a queued run and moves its message into the running turn.
      const steeredMessageIds =
        cancelledMessageIds.length === 0
          ? new Set()
          : new Set(
              (yield* getProjectThreadRecords(input, ["messages"], {
                messageIds: cancelledMessageIds,
              })).messages
                .filter((message) => message.runId === run.id)
                .map((message) => message.id),
            );
      const following = later.filter(
        (candidate) =>
          candidate.status !== "cancelled" || !steeredMessageIds.has(candidate.userMessageId),
      );
      if (following.length > 0) {
        const { messages } = yield* getProjectThreadRecords(input, ["messages"], {
          messageRunIds: following.map((candidate) => candidate.id),
          messageRoles: ["user"],
        });
        const automaticMessageIds = new Set(
          messages
            .filter(
              (message) =>
                message.role === "user" &&
                (message.notification !== undefined || message.delegatedCompletion !== undefined),
            )
            .map((message) => message.id),
        );
        if (
          messages.some((message) => !automaticMessageIds.has(message.id)) ||
          following.some((candidate) => !automaticMessageIds.has(candidate.userMessageId))
        ) {
          return true;
        }
        if (
          following.some(
            (candidate) => candidate.status !== "queued" && !isTerminalRunStatus(candidate.status),
          )
        )
          return false;
        // A wake cancelled before it started (its result was already read in-turn) did nothing.
        if (
          following.some(
            (candidate) =>
              candidate.status !== "queued" &&
              candidate.status !== "completed" &&
              !cancelledBeforeStart(candidate),
          )
        )
          return true;
      }
      const latest = latestRun(records);
      if (latest === undefined) return true;
      return yield* orchestrator
        .settleThreadIfUnchanged({
          commandId: CommandId.make(`server:settle-after-run:${input.runId}:${sequence}`),
          threadId: input.threadId,
          expectedLatestRunId: latest.id,
          requestedAt,
          requestedSequence,
        })
        .pipe(
          Effect.as(true),
          // A notification can start between the projection read and the guarded dispatch.
          Effect.catchTags({
            OrchestratorDispatchError: () => Effect.succeed(false),
            OrchestratorCommandPreviouslyRejectedError: () => Effect.succeed(false),
          }),
        );
    });
    yield* Stream.fromEffect(trySettle).pipe(
      Stream.concat(
        orchestrator
          .streamStoredEventsFrom({
            threadId: input.threadId,
            afterSequence,
            eventType: "run.updated",
          })
          .pipe(Stream.mapEffect(() => trySettle)),
      ),
      Stream.filter((done) => done),
      Stream.runHead,
      Effect.timeoutOption(Duration.millis(SETTLE_AFTER_RUN_WAIT_MS)),
    );
  });

  const settleThread: ThreadManagementServiceShape["settleThread"] = Effect.fn(
    "orchestrationV2.threadManagement.settleThread",
  )(function* (input) {
    const shell = input.byOwnAgent ? yield* orchestrator.getThreadShell(input.threadId) : null;
    if (shell != null && shell.activeRunId !== null) {
      yield* settleAfterRun({
        projectId: shell.projectId,
        threadId: shell.id,
        runId: shell.activeRunId,
      }).pipe(Effect.ignoreCause({ log: true }), Effect.forkIn(layerScope));
      return { settlesWhenTurnEnds: true } as const;
    }
    const result = yield* dispatch({
      type: "thread.settle",
      commandId: input.commandId,
      threadId: input.threadId,
    });
    return { sequence: result.sequence };
  });

  const interruptThread: ThreadManagementServiceShape["interruptThread"] = Effect.fn(
    "ThreadManagementService.interruptThread",
  )(function* (input) {
    const target = yield* getProjectThreadRecords(input, ["runs", "providerTurns"]);
    const explicitRun =
      input.runId === undefined
        ? undefined
        : target.runs.find((candidate) => candidate.id === input.runId);
    if (input.runId !== undefined && explicitRun === undefined) {
      return yield* new ThreadManagementRunNotFoundError({
        threadId: input.threadId,
        runId: input.runId,
      });
    }
    if (input.followRestart === true && explicitRun !== undefined) {
      const result = yield* orchestrator.interruptRunFollowingRestart({
        type: "run.interrupt",
        threadId: input.threadId,
        commandId: input.commandId,
        runId: explicitRun.id,
        ...(input.reason === undefined ? {} : { reason: input.reason }),
      });
      if (result.dispatch !== undefined) {
        return { type: "interrupt_requested", run: result.run, dispatch: result.dispatch } as const;
      }
      if (!isTerminalRunStatus(result.run.status)) {
        return yield* new ThreadManagementThreadNotInterruptibleError({
          threadId: input.threadId,
          runId: result.run.id,
        });
      }
      return {
        type: "already_terminal",
        run: { ...result.run, status: result.run.status },
      } as const;
    }
    if (explicitRun !== undefined && isTerminalRunStatus(explicitRun.status)) {
      return {
        type: "already_terminal",
        run: explicitRun as OrchestrationV2Run & {
          readonly status: ThreadManagementTerminalRunStatus;
        },
      } as const;
    }
    if (explicitRun?.status === "queued") {
      const dispatch = yield* orchestrator.dispatch({
        type: "queued-run.cancel",
        commandId: input.commandId,
        threadId: input.threadId,
        runId: explicitRun.id,
      });
      return { type: "interrupt_requested", run: explicitRun, dispatch } as const;
    }
    const interruptibleRun = latestActiveRun(target);
    if (interruptibleRun === undefined) {
      if (input.runId === undefined) {
        return { type: "no_active_run" } as const;
      }
      return yield* new ThreadManagementThreadNotInterruptibleError({
        threadId: input.threadId,
        runId: input.runId,
      });
    }
    if (explicitRun !== undefined && interruptibleRun.id !== explicitRun.id) {
      return yield* new ThreadManagementThreadNotInterruptibleError({
        threadId: input.threadId,
        runId: explicitRun.id,
      });
    }
    const dispatch = yield* orchestrator.dispatch({
      type: "run.interrupt",
      commandId: input.commandId,
      threadId: input.threadId,
      runId: interruptibleRun.id,
      ...(input.reason === undefined ? {} : { reason: input.reason }),
    });
    return { type: "interrupt_requested", run: interruptibleRun, dispatch } as const;
  });

  const forceStopThread: ThreadManagementServiceShape["forceStopThread"] = Effect.fn(
    "ThreadManagementService.forceStopThread",
  )(
    function* (input) {
      // Under the thread lock no new run can be created between the check and the kill. The
      // settlement below dispatches, which takes that lock itself, so it runs after release.
      const { providerThreads, providerTurn, target, killed } = yield* threadDispatch.withLock(
        input.threadId,
        Effect.gen(function* () {
          const records = yield* orchestrator.getThreadRecords(
            input.threadId,
            ["runs", "providerThreads"],
            { stopRunIds: [] },
          );
          const limit = yield* DispatchModeLimit;
          const exceeded =
            limit === undefined ? undefined : exceededDispatchModeLimit(limit, records.thread);
          if (limit !== undefined && exceeded !== undefined) {
            if (limit.refused !== undefined) {
              yield* Ref.set(limit.refused, {
                threadId: input.threadId,
                runtimeMode: records.thread.runtimeMode,
                interactionMode: records.thread.interactionMode,
                mode: exceeded,
              });
            }
            return yield* new OrchestrationV2ForceStopThreadError({ threadId: input.threadId });
          }
          // The run Force stop acts on: the active one, else the latest that started. Queued
          // follow-ups never ran, so they neither count as targets nor supersede the request.
          const target =
            latestActiveRun(records) ??
            records.runs
              .filter((run) => run.status !== "queued")
              .reduce<OrchestrationV2Run | undefined>(
                (current, run) =>
                  current === undefined || run.ordinal > current.ordinal ? run : current,
                undefined,
              );
          if (input.runId !== undefined && input.runId !== target?.id) {
            return yield* new OrchestrationV2ForceStopThreadError({
              threadId: input.threadId,
              reason: "superseded",
            });
          }
          const providerTurn =
            target === undefined
              ? undefined
              : (yield* orchestrator.getThreadRecords(input.threadId, ["providerTurns"], {
                  providerTurnAttemptId: target.activeAttemptId,
                })).providerTurns.findLast(
                  (turn) => !isActiveRun(target) || turn.status === "running",
                );
          // Shared scopes are never tracked per thread, so this only kills the thread's own agent.
          const killed = yield* agentScope.kill(input.threadId);
          return { providerThreads: records.providerThreads, providerTurn, target, killed };
        }),
      );
      const sessionIds = new Set(
        providerThreads.flatMap((providerThread) =>
          providerThread.appThreadId === input.threadId && providerThread.providerSessionId !== null
            ? [providerThread.providerSessionId]
            : [],
        ),
      );
      // A run that already ended may still hold background work; settling it is a no-op otherwise.
      const run = target;
      if (run !== undefined) {
        const active = isActiveRun(run);
        const commandId = CommandId.make(
          `server:force-stop:${run.id}:${yield* Clock.currentTimeMillis}`,
        );
        yield* providerTurn === undefined && !active
          ? Effect.void
          : providerTurn === undefined
            ? orchestrator.dispatch({
                type: "run.interrupt",
                commandId,
                threadId: input.threadId,
                runId: run.id,
                reason: FORCE_STOP_REASON,
                allowAlreadySettled: true,
              })
            : orchestrator.dispatch({
                type: "thread.background-work.settle",
                commandId,
                threadId: input.threadId,
                providerThreadId: providerTurn.providerThreadId,
                providerTurnId: providerTurn.id,
                reason: FORCE_STOP_REASON,
              });
      }
      const ownProviderThreadIds = providerThreads.flatMap((providerThread) =>
        providerThread.appThreadId === input.threadId ? [providerThread.id] : [],
      );
      // Settling the target can promote a queued follow-up onto the same session; that run is
      // not Force stop's to end. Only a newer run bound to a provider thread on this session
      // counts. An unreadable thread counts as one, so its sessions are kept.
      const throughRunOrdinal = target?.ordinal ?? 0;
      const laterRunActive = (providerSessionId: ProviderSessionId) =>
        orchestrator
          .getThreadRecords(input.threadId, ["runs", "providerThreads"], {
            runStatuses: ACTIVE_RUN_STATUSES,
          })
          .pipe(
            Effect.map(({ runs, providerThreads }) => {
              const onSession = new Set(
                providerThreads.flatMap((providerThread) =>
                  providerThread.providerSessionId === providerSessionId ? [providerThread.id] : [],
                ),
              );
              return runs.some(
                (run) =>
                  run.ordinal > throughRunOrdinal &&
                  isActiveRun(run) &&
                  run.providerThreadId !== null &&
                  onSession.has(run.providerThreadId),
              );
            }),
            Effect.orElseSucceed(() => true),
          );
      const detach = (providerSessionId: ProviderSessionId) =>
        sessions
          .detach({ providerSessionId, threadId: input.threadId, detail: FORCE_STOP_REASON })
          .pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("orchestration-v2.force-stop-detach-failed", {
                threadId: input.threadId,
                cause,
              }),
            ),
            Effect.forkIn(layerScope),
          );
      let shared = false;
      const sharedWith = new Set<ThreadId>();
      const releases: Array<{
        readonly providerSessionId: ProviderSessionId;
        readonly fiber: Fiber.Fiber<boolean, ProviderSessionManager.ProviderSessionManagerV2Error>;
      }> = [];
      for (const providerSessionId of sessionIds) {
        if (!(yield* sessions.isLive(providerSessionId))) continue;
        // Decided just before teardown, so the reply matches what happens to the process.
        const others = yield* sessions.otherWorkingThreads({
          providerSessionId,
          threadId: input.threadId,
        });
        for (const threadId of others) sharedWith.add(threadId);
        if (others.length > 0) {
          shared = true;
          yield* detach(providerSessionId);
          continue;
        }
        // The session manager re-checks atomically with turn starts and keeps a session a
        // sibling began using in the meantime.
        const fiber = yield* sessions
          .releaseUnlessBusy({
            providerSessionId,
            ownProviderThreadIds,
            throughRunOrdinal,
            // A promoted follow-up may not have marked its turn busy yet.
            keepIf: laterRunActive(providerSessionId),
            reason: "manual_shutdown",
            detail: FORCE_STOP_REASON,
          })
          .pipe(Effect.forkIn(layerScope));
        releases.push({ providerSessionId, fiber });
      }
      // Teardown waits on the provider's own exit paths; past this bound it keeps going on its own.
      let releasing = false;
      for (const release of releases) {
        const released = yield* Fiber.join(release.fiber).pipe(
          Effect.timeoutOption(FORCE_STOP_RELEASE_WAIT),
        );
        if (Option.isNone(released)) {
          releasing = true;
        } else if (!released.value && !(yield* laterRunActive(release.providerSessionId))) {
          shared = true;
          yield* detach(release.providerSessionId);
        }
      }
      return {
        outcome: killed ? "killed" : shared ? "shared" : releasing ? "releasing" : "released",
        sharedWithThreadIds: [...sharedWith],
      } as const;
    },
    (effect, input) =>
      effect.pipe(
        Effect.mapError((cause) =>
          isForceStopThreadError(cause)
            ? cause
            : new OrchestrationV2ForceStopThreadError({ threadId: input.threadId, cause }),
        ),
      ),
  );

  const stopWorkflow: ThreadManagementServiceShape["stopWorkflow"] = Effect.fn(
    "ThreadManagementService.stopWorkflow",
  )(
    function* (input) {
      const records = yield* orchestrator
        .getThreadRecords(input.threadId, ["subagents", "runs", "providerThreads"])
        .pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable", cause }),
          ),
        );
      if (records.thread.deletedAt !== null) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable" });
      }
      // Check mode limits under the lock so users cannot raise modes between validation and Stop.
      const limit = yield* DispatchModeLimit;
      const exceeded =
        limit === undefined ? undefined : exceededDispatchModeLimit(limit, records.thread);
      if (limit !== undefined && exceeded !== undefined) {
        if (limit.refused !== undefined) {
          yield* Ref.set(limit.refused, {
            threadId: input.threadId,
            runtimeMode: records.thread.runtimeMode,
            interactionMode: records.thread.interactionMode,
            mode: exceeded,
          });
        }
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable" });
      }
      const task = records.subagents.find((candidate) => candidate.id === input.subagentId);
      if (
        task === undefined ||
        task.threadId !== input.threadId ||
        task.workflow === undefined ||
        task.status !== "running"
      ) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "not-running" });
      }
      if (task.origin !== "provider_native" || task.driver !== "claudeAgent") {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unsupported" });
      }
      const providerThreadId =
        task.providerThreadId ??
        records.runs.find((run) => run.id === task.runId)?.providerThreadId;
      const providerThread = records.providerThreads.find(
        (candidate) =>
          candidate.id === providerThreadId &&
          candidate.appThreadId === input.threadId &&
          candidate.providerInstanceId === task.providerInstanceId &&
          candidate.driver === task.driver,
      );
      const taskId = task.nativeTaskRef?.nativeId;
      if (providerThread?.providerSessionId == null || taskId == null || taskId.length === 0) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable" });
      }
      const runtime = yield* sessions
        .get(providerThread.providerSessionId)
        .pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable", cause }),
          ),
        );
      if (Option.isNone(runtime)) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unavailable" });
      }
      if (runtime.value.stopTask === undefined) {
        return yield* new OrchestrationV2StopWorkflowError({ ...input, reason: "unsupported" });
      }
      // Bounded so a provider that never answers cannot hold the thread lock.
      yield* runtime.value.stopTask({ providerThread, taskId }).pipe(
        Effect.timeout("15 seconds"),
        Effect.mapError(
          (cause) =>
            new OrchestrationV2StopWorkflowError({
              ...input,
              reason: "stop-failed",
              cause,
            }),
        ),
      );
    },
    (effect, input) => effect.pipe((effect) => threadDispatch.withLock(input.threadId, effect)),
  );

  const awaitBackgroundTasks: ThreadManagementServiceShape["awaitBackgroundTasks"] = Effect.fn(
    "ThreadManagementService.awaitBackgroundTasks",
  )(function* (input) {
    const unavailable = (cause?: unknown) =>
      new ThreadManagementBackgroundWaitError({
        threadId: input.threadId,
        reason: "unavailable",
        ...(cause === undefined ? {} : { cause }),
      });
    const records = yield* orchestrator
      .getThreadRecords(input.threadId, ["providerThreads"])
      .pipe(Effect.mapError(unavailable));
    const providerThread = records.providerThreads.find(
      (candidate) =>
        candidate.id === records.thread.activeProviderThreadId &&
        candidate.appThreadId === input.threadId,
    );
    if (records.thread.deletedAt !== null || providerThread?.providerSessionId == null) {
      return yield* unavailable();
    }
    const runtime = yield* sessions
      .get(providerThread.providerSessionId)
      .pipe(Effect.mapError(unavailable));
    if (Option.isNone(runtime)) {
      return yield* unavailable();
    }
    if (runtime.value.awaitBackgroundTasks === undefined) {
      return yield* new ThreadManagementBackgroundWaitError({
        threadId: input.threadId,
        reason: "unsupported",
      });
    }
    const needsUserAction = input.awaited && input.needsUserAction === true;
    if (needsUserAction && runtime.value.holdsTurnForBackgroundWait === true) {
      return yield* new ThreadManagementBackgroundWaitError({
        threadId: input.threadId,
        reason: "user_action_unsupported",
      });
    }
    const { matched, unmatchedKind } = yield* runtime.value
      .awaitBackgroundTasks({
        providerThread,
        taskIds: input.taskIds,
        awaited: input.awaited,
        needsUserAction,
      })
      .pipe(
        Effect.timeout("15 seconds"),
        Effect.mapError(
          (cause) =>
            new ThreadManagementBackgroundWaitError({
              threadId: input.threadId,
              reason: "failed",
              cause,
            }),
        ),
      );
    if (input.awaited && matched.length === 0) {
      return yield* new ThreadManagementBackgroundWaitError({
        threadId: input.threadId,
        reason: "unmatched",
        ...(unmatchedKind === undefined ? {} : { unmatchedKind }),
      });
    }
    const matchedIds = new Set(matched);
    return { matched, unmatched: input.taskIds.filter((taskId) => !matchedIds.has(taskId)) };
  });

  // Mirrors what Orchestrator's thread.stop would change; a clause missing here leaves that work running.
  const childNeedsStop = (
    child: ProjectionRecords<"runs" | "providerThreads" | "turnItems" | "subagents">,
  ): boolean => {
    if (child.thread.deletedAt !== null) return false;
    const latestRun = child.runs.findLast((run) => run.status !== "queued");
    const hasStoppableRun = child.runs.some(
      (run) =>
        run.status === "preparing" ||
        run.status === "starting" ||
        run.status === "running" ||
        run.status === "queued" ||
        run.delegatedCompletion?.delivery != null,
    );
    const hasPendingRecovery =
      latestRun !== undefined &&
      (latestRun.status === "cancelled" ||
        (latestRun.status === "failed" &&
          (latestRun.restartContinuationOfRunId !== undefined ||
            child.thread.limitRecovery?.runId !== latestRun.id ||
            child.thread.limitRecovery.autoResume !== false)));
    const hasPendingSubagent = child.subagents.some(
      (task) =>
        (task.origin === "provider_native" &&
          task.runId !== null &&
          isOrchestrationV2WorkActive(task.status)) ||
        (task.origin === "app_owned" &&
          (isOrchestrationV2WorkActive(task.status) ||
            (task.runId !== null &&
              task.completionDelivery?.state !== "acknowledged" &&
              task.completionDelivery?.state !== "delivered" &&
              task.completionDelivery?.state !== "disposed"))),
    );
    return (
      hasStoppableRun ||
      hasPendingRecovery ||
      child.thread.limitRecovery?.autoResume === true ||
      (child.thread.pullRequests ?? []).some((link) => link.watch !== undefined) ||
      derivePendingBackgroundWork({
        latestRun,
        providerThreads: child.providerThreads,
        turnItems: child.turnItems,
        activeProviderThreadId: child.thread.activeProviderThreadId,
        runs: child.runs,
      }).length > 0 ||
      child.turnItems.some(
        (item) => item.type === "link_request" && item.linkStatus === "pending",
      ) ||
      hasPendingSubagent
    );
  };

  const stopDelegatedTasksInner: (
    input: Parameters<ThreadManagementServiceShape["stopDelegatedTasks"]>[0],
    visited: Set<ThreadId>,
  ) => ReturnType<ThreadManagementServiceShape["stopDelegatedTasks"]> = Effect.fn(
    "ThreadManagementService.stopDelegatedTasks",
  )(function* (input, visited) {
    visited.add(input.threadId);
    const { subagents } = yield* orchestrator.getThreadRecords(input.threadId, ["subagents"]);
    const failures: Array<
      Orchestrator.OrchestratorV2Error | ThreadManagementProviderInstanceDisabledError
    > = [];
    const activeChildThreadIds = new Set(
      subagents.flatMap((task) =>
        task.origin === "app_owned" &&
        task.childThreadId !== null &&
        isOrchestrationV2WorkActive(task.status)
          ? [task.childThreadId]
          : [],
      ),
    );
    for (const task of subagents) {
      if (task.origin !== "app_owned") continue;
      if (task.childThreadId === null) {
        // A task in a linked environment ends here; its follower then stops it there.
        // One with its result keeps it, but its thread there may run follow-up work.
        if (task.remoteChild === undefined) continue;
        const commandId = CommandId.make(`${input.commandId}:stop:${task.id}`);
        yield* (input.remoteDispatch ?? dispatch)(
          task.result === null
            ? {
                type: "delegated_task.remote.complete",
                commandId,
                parentThreadId: input.threadId,
                taskId: task.id,
                status: "interrupted",
                result:
                  input.reason === undefined
                    ? "Stopped with its parent."
                    : `Stopped with its parent: ${input.reason}`,
              }
            : {
                type: "delegated_task.remote.stop",
                commandId,
                parentThreadId: input.threadId,
                taskId: task.id,
              },
        ).pipe(
          Effect.catch((error) =>
            Effect.logWarning("Unable to stop a delegated task", {
              parentThreadId: input.threadId,
              taskId: task.id,
              error,
            }).pipe(Effect.andThen(Effect.sync(() => failures.push(error)))),
          ),
        );
        continue;
      }
      const threadId = task.childThreadId;
      // Follow-up tasks reuse a child thread; walk each thread in the subtree at most once.
      if (visited.has(threadId)) continue;
      visited.add(threadId);
      yield* Effect.gen(function* () {
        let shouldStop = activeChildThreadIds.has(threadId);
        let hasAppOwnedChildren = true;
        if (!shouldStop) {
          const child = yield* orchestrator.getThreadRecords(
            threadId,
            ["runs", "providerThreads", "turnItems", "subagents"],
            {
              turnItemTypes: ["command_execution", "dynamic_tool", "subagent", "link_request"],
              turnItemStatuses: ["pending", "running", "waiting"],
            },
          );
          shouldStop = childNeedsStop(child);
          hasAppOwnedChildren = child.subagents.some(
            (childTask) => childTask.origin === "app_owned",
          );
        }
        if (shouldStop) {
          yield* dispatch({
            type: "thread.stop",
            commandId: CommandId.make(`${input.commandId}:stop:${threadId}`),
            threadId,
            stopDelegatedTasks: false,
            ...(input.reason === undefined ? {} : { reason: input.reason }),
          });
        }
        if (hasAppOwnedChildren) {
          yield* stopDelegatedTasksInner(
            { threadId, commandId: input.commandId, reason: input.reason },
            visited,
          );
        }
      }).pipe(
        Effect.catch((error) =>
          Effect.logWarning("Unable to stop a delegated task", {
            parentThreadId: input.threadId,
            threadId,
            error,
          }).pipe(Effect.andThen(Effect.sync(() => failures.push(error)))),
        ),
      );
    }
    if (failures[0] !== undefined) return yield* failures[0];
  });

  const stopDelegatedTasks: ThreadManagementServiceShape["stopDelegatedTasks"] = (input) =>
    stopDelegatedTasksInner(input, new Set<ThreadId>());

  const resolveEventSink = Effect.map(Effect.serviceOption(EventSink.EventSinkV2), (current) =>
    Option.orElse(current, () => defaultEventSink),
  );
  const resolveProjectionStore = Effect.map(
    Effect.serviceOption(ProjectionStore.ProjectionStoreV2),
    (current) => Option.orElse(current, () => defaultProjectionStore),
  );
  const resolveFileSystem = Effect.map(Effect.serviceOption(FileSystem.FileSystem), (current) =>
    Option.orElse(current, () => defaultFileSystem),
  );
  const nextProjectChangeKey = Effect.gen(function* () {
    const random = Option.orElse(
      yield* Effect.serviceOption(SecureRandom.SecureRandom),
      () => defaultRandom,
    );
    if (Option.isSome(random)) {
      const uuid = yield* random.value.uuidV4().pipe(Effect.orElseSucceed(() => ""));
      if (uuid.length > 0) return uuid;
    }
    const nowMs = yield* Clock.currentTimeMillis;
    return `${nowMs}-${(projectChangeRequestCounter += 1)}`;
  });

  const enqueueWorkspaceMigration = Effect.fn("ThreadManagementService.enqueueWorkspaceMigration")(
    function* (input: {
      readonly commandId: CommandId;
      readonly threadId: ThreadId;
      readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
      readonly fromCwd: string | undefined;
      readonly toCwd: string;
    }) {
      const migrationEffects = EffectOutbox.makeWorkspaceMigrationEffects(input);
      if (migrationEffects.length === 0) return;
      const eventSink = yield* resolveEventSink;
      if (Option.isSome(eventSink)) {
        yield* eventSink.value
          .writeWithEffects({ events: [], effects: migrationEffects })
          .pipe(Effect.ignoreCause({ log: true }));
        return;
      }
      yield* Effect.forEach(
        migrationEffects,
        (effect) =>
          effect.request.type === "provider-session.migrate-workspace"
            ? sessions.migrateSessionWorkspace(effect.request)
            : Effect.void,
        { concurrency: 1, discard: true },
      );
    },
  );

  const scheduleStaleSessionDetachAfterRun = (input: {
    readonly threadId: ThreadId;
    readonly projectId: ProjectId;
    readonly runId: RunId;
    readonly staleSessionIds: ReadonlyArray<ProviderSessionId>;
    readonly fromCwd: string | undefined;
    readonly toCwd: string;
  }) => {
    const needsMigration = input.fromCwd !== undefined && input.fromCwd !== input.toCwd;
    if (input.staleSessionIds.length === 0 && !needsMigration) return Effect.void;
    const staleIds = new Set(input.staleSessionIds);
    return Effect.gen(function* () {
      let settled = false;
      for (let attempt = 0; attempt < 24 && !settled; attempt += 1) {
        const result = yield* waitForThread({
          projectId: input.projectId,
          threadId: input.threadId,
          runId: input.runId,
          timeoutMs: 3_600_000,
        });
        settled = !result.timedOut;
      }
      if (!settled) return;
      const projection = yield* orchestrator.getThreadRecords(input.threadId, [
        "runs",
        "providerSessions",
        "providerThreads",
      ]);
      if (projection.runs.some(isActiveRun)) return;
      const effectiveFromCwd =
        input.fromCwd ??
        projection.providerSessions.findLast(
          (session) =>
            !session.capabilities.sessions.supportsMultipleProviderThreadsPerSession &&
            session.cwd !== input.toCwd,
        )?.cwd;
      for (const session of projection.providerSessions) {
        const isStaleSingleThreadSession =
          !session.capabilities.sessions.supportsMultipleProviderThreadsPerSession &&
          session.cwd !== input.toCwd;
        if (
          (!staleIds.has(session.id) && !isStaleSingleThreadSession) ||
          session.status === "stopped" ||
          session.status === "error"
        ) {
          continue;
        }
        yield* orchestrator
          .dispatch({
            type: "provider-session.detach",
            commandId: CommandId.make(`project-change-detach:${input.runId}:${session.id}`),
            threadId: input.threadId,
            providerSessionId: session.id,
            reason: "Project changed.",
          })
          .pipe(Effect.ignoreCause({ log: true }));
      }
      yield* enqueueWorkspaceMigration({
        commandId: CommandId.make(`project-change-migrate:${input.runId}`),
        threadId: input.threadId,
        providerThreads: projection.providerThreads,
        fromCwd: effectiveFromCwd,
        toCwd: input.toCwd,
      });
    }).pipe(Effect.ignoreCause({ log: true }), Effect.forkIn(layerScope), Effect.asVoid);
  };

  const setThreadProjectUnlocked = Effect.fn("ThreadManagementService.setThreadProjectUnlocked")(
    function* (
      input: ThreadManagementSetProjectInput,
    ): Effect.fn.Return<ThreadManagementSetProjectResult, ThreadProjectChangeError> {
      yield* ensureLegacyTranscript(input.threadId).pipe(
        Effect.mapError(
          (cause) =>
            new ThreadProjectChangeError({
              code: "orchestration_error",
              reason: "Could not load the thread transcript.",
              cause,
            }),
        ),
      );
      const projection = yield* orchestrator
        .getThreadRecords(
          input.threadId,
          ["runs", "runtimeRequests", "providerSessions", "providerThreads"],
          {
            turnItemTypes: [],
          },
        )
        .pipe(
          Effect.mapError(
            (cause) =>
              new ThreadProjectChangeError({
                code:
                  cause._tag === "OrchestratorProjectionError"
                    ? "thread_not_found"
                    : "orchestration_error",
                reason:
                  cause._tag === "OrchestratorProjectionError"
                    ? "The thread was not found."
                    : "Could not read the thread.",
                cause,
              }),
          ),
        );
      const thread = projection.thread;
      const ineligible = validateThreadEligibleForProjectChange(thread);
      if (ineligible !== null) {
        return yield* new ThreadProjectChangeError({
          code: thread.deletedAt !== null ? "thread_not_found" : "invalid_request",
          reason: ineligible,
        });
      }
      if (thread.projectId === input.targetProjectId) {
        return {
          threadId: thread.id,
          previousProjectId: thread.projectId,
          projectId: thread.projectId,
          projectTitle: input.targetProjectTitle,
          cwd: thread.worktreePath ?? input.targetWorkspaceRoot,
          worktreePath: thread.worktreePath,
          changed: false,
          sessionReattachPending: false,
        };
      }
      if (thread.projectId !== input.expectedProjectId) {
        return yield* new ThreadProjectChangeError({
          code: "invalid_request",
          reason: "The thread's project changed before this move could be applied. Try again.",
        });
      }
      if (
        input.expectedWorktreePath !== undefined &&
        thread.worktreePath !== input.expectedWorktreePath
      ) {
        return yield* new ThreadProjectChangeError({
          code: "invalid_request",
          reason: "The thread's workspace changed before this move could be applied. Try again.",
        });
      }
      const fileSystem = yield* resolveFileSystem;
      if (Option.isSome(fileSystem)) {
        const directoryExists = yield* fileSystem.value.stat(input.targetWorkspaceRoot).pipe(
          Effect.map((stat) => stat.type === "Directory"),
          Effect.orElseSucceed(() => false),
        );
        if (!directoryExists) {
          return yield* new ThreadProjectChangeError({
            code: "invalid_request",
            reason: `The destination directory is unavailable: ${input.targetWorkspaceRoot}`,
          });
        }
      }

      const blocker = yield* orchestrator.getWorkspaceMoveBlocker(projection).pipe(
        Effect.mapError(
          (cause) =>
            new ThreadProjectChangeError({
              code: "orchestration_error",
              reason: "Could not check whether the thread can move projects.",
              cause,
            }),
        ),
      );
      if (blocker === null) {
        yield* orchestrator
          .dispatch({
            type: "thread.workspace.move",
            commandId: input.commandId,
            threadId: input.threadId,
            projectId: input.targetProjectId,
            worktreePath: null,
            expectedProjectId: thread.projectId,
            expectedWorktreePath: thread.worktreePath,
          })
          .pipe(
            Effect.mapError((cause) => {
              const detail =
                cause._tag === "OrchestratorDispatchError" && typeof cause.cause === "string"
                  ? cause.cause
                  : "Could not move the thread to the target project.";
              return new ThreadProjectChangeError({
                code:
                  cause._tag === "OrchestratorDispatchError" && typeof cause.cause === "string"
                    ? "invalid_request"
                    : "orchestration_error",
                reason: detail,
                cause,
              });
            }),
          );
        if (input.onMoved !== undefined) {
          yield* input.onMoved().pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("Thread project move post-hook failed", {
                threadId: input.threadId,
                projectId: input.targetProjectId,
                cause,
              }),
            ),
          );
        }
        if (input.continuationPrompt !== undefined) {
          const messageId = MessageId.make(`message:${input.commandId}:continuation`);
          yield* dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`${input.commandId}:continuation`),
            threadId: input.threadId,
            messageId,
            text: input.continuationPrompt,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "mcp",
          }).pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("Thread project move continuation failed", {
                threadId: input.threadId,
                projectId: input.targetProjectId,
                cause,
              }),
            ),
          );
        }
        return {
          threadId: thread.id,
          previousProjectId: thread.projectId,
          projectId: input.targetProjectId,
          projectTitle: input.targetProjectTitle,
          cwd: input.targetWorkspaceRoot,
          worktreePath: null,
          changed: true,
          sessionReattachPending: false,
        };
      }

      if (blocker === "checkpoint-capture") {
        return yield* new ThreadProjectChangeError({
          code: "invalid_request",
          reason: "This thread is still saving a checkpoint. Try again after it finishes.",
        });
      }
      const allowActiveRunId = input.allowActiveRunId ?? null;
      if (allowActiveRunId === null) {
        return yield* new ThreadProjectChangeError({
          code: "invalid_request",
          reason: "Finish or stop the thread's current work before moving it.",
        });
      }
      const pendingRequests = projection.runtimeRequests.filter(
        (request) => request.status === "pending",
      );
      if (pendingRequests.length > 0) {
        return yield* new ThreadProjectChangeError({
          code: "invalid_request",
          reason: "Resolve the thread's pending requests before moving it to another project.",
        });
      }
      const unfinishedRuns = projection.runs.filter((run) => !isTerminalRunStatus(run.status));
      if (
        unfinishedRuns.length !== 1 ||
        unfinishedRuns[0]!.id !== allowActiveRunId ||
        !isActiveRun(unfinishedRuns[0]!)
      ) {
        return yield* new ThreadProjectChangeError({
          code: "invalid_request",
          reason:
            "Another run is active or queued on this thread. Finish or stop it before moving.",
        });
      }
      const unsettledCapture = yield* orchestrator
        .hasUnsettledCheckpointCapture(input.threadId)
        .pipe(Effect.orElseSucceed(() => false));
      if (unsettledCapture) {
        return yield* new ThreadProjectChangeError({
          code: "invalid_request",
          reason: "This thread is still saving a checkpoint. Try again after it finishes.",
        });
      }

      const eventSink = yield* resolveEventSink;
      if (Option.isNone(eventSink)) {
        return yield* new ThreadProjectChangeError({
          code: "orchestration_error",
          reason: "Event sink is unavailable to update the thread's project mid-turn.",
        });
      }
      const liveSessionIds = projection.providerSessions
        .filter((session) => session.status !== "stopped" && session.status !== "error")
        .map((session) => session.id);
      const fromCwd =
        thread.worktreePath ??
        input.expectedWorkspaceRoot ??
        projection.providerSessions.findLast(
          (session) =>
            !session.capabilities.sessions.supportsMultipleProviderThreadsPerSession &&
            session.cwd !== input.targetWorkspaceRoot,
        )?.cwd;

      yield* threadDispatch.withLock(
        input.threadId,
        Effect.gen(function* () {
          const latest = yield* orchestrator.getThreadRecords(input.threadId, []).pipe(
            Effect.mapError(
              (cause) =>
                new ThreadProjectChangeError({
                  code: "orchestration_error",
                  reason: "Could not re-read the thread before updating its project.",
                  cause,
                }),
            ),
          );
          const current = latest.thread;
          if (current.projectId !== input.expectedProjectId) {
            return yield* new ThreadProjectChangeError({
              code: "invalid_request",
              reason: "The thread's project changed before this move could be applied. Try again.",
            });
          }
          if (
            input.expectedWorktreePath !== undefined &&
            current.worktreePath !== input.expectedWorktreePath
          ) {
            return yield* new ThreadProjectChangeError({
              code: "invalid_request",
              reason:
                "The thread's workspace changed before this move could be applied. Try again.",
            });
          }
          const now = yield* DateTime.now;
          yield* eventSink.value
            .write({
              commandId: input.commandId,
              events: [
                {
                  id: EventId.make(`event:${input.commandId}:thread-project-move`),
                  type: "thread.metadata-updated",
                  threadId: input.threadId,
                  providerInstanceId: current.providerInstanceId,
                  occurredAt: now,
                  payload: {
                    ...current,
                    projectId: input.targetProjectId,
                    worktreePath: null,
                    branch: null,
                    branchPullRequest: null,
                    updatedAt: now,
                  },
                },
              ],
            })
            .pipe(
              Effect.mapError(
                (cause) =>
                  new ThreadProjectChangeError({
                    code: "orchestration_error",
                    reason: "Could not record the thread's project change.",
                    cause,
                  }),
              ),
            );
        }),
      );

      if (input.onMoved !== undefined) {
        yield* input.onMoved().pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Thread project move post-hook failed", {
              threadId: input.threadId,
              projectId: input.targetProjectId,
              cause,
            }),
          ),
        );
      }

      if (input.continuationPrompt !== undefined || input.detachLiveSessionsImmediately === true) {
        for (const providerSessionId of liveSessionIds) {
          yield* orchestrator
            .dispatch({
              type: "provider-session.detach",
              commandId: CommandId.make(`${input.commandId}:detach:${providerSessionId}`),
              threadId: input.threadId,
              providerSessionId,
              reason: "Project changed.",
            })
            .pipe(Effect.ignoreCause({ log: true }));
        }
        const latestProviderThreads = yield* orchestrator
          .getThreadRecords(input.threadId, ["providerThreads"])
          .pipe(
            Effect.map((records) => records.providerThreads),
            Effect.orElseSucceed(() => projection.providerThreads),
          );
        yield* enqueueWorkspaceMigration({
          commandId: input.commandId,
          threadId: input.threadId,
          providerThreads: latestProviderThreads,
          fromCwd,
          toCwd: input.targetWorkspaceRoot,
        });
        if (input.continuationPrompt !== undefined) {
          yield* dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`${input.commandId}:continuation`),
            threadId: input.threadId,
            messageId: MessageId.make(`message:${input.commandId}:continuation`),
            text: input.continuationPrompt,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "mcp",
          }).pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("Thread project move continuation failed", {
                threadId: input.threadId,
                projectId: input.targetProjectId,
                cause,
              }),
            ),
          );
        }
        return {
          threadId: thread.id,
          previousProjectId: thread.projectId,
          projectId: input.targetProjectId,
          projectTitle: input.targetProjectTitle,
          cwd: input.targetWorkspaceRoot,
          worktreePath: null,
          changed: true,
          sessionReattachPending: false,
        };
      }

      yield* scheduleStaleSessionDetachAfterRun({
        threadId: input.threadId,
        projectId: input.targetProjectId,
        runId: allowActiveRunId,
        staleSessionIds: liveSessionIds,
        fromCwd,
        toCwd: input.targetWorkspaceRoot,
      });
      return {
        threadId: thread.id,
        previousProjectId: thread.projectId,
        projectId: input.targetProjectId,
        projectTitle: input.targetProjectTitle,
        cwd: input.targetWorkspaceRoot,
        worktreePath: null,
        changed: true,
        sessionReattachPending: liveSessionIds.length > 0,
      };
    },
  );

  const setThreadProject: ThreadManagementServiceShape["setThreadProject"] = (input) =>
    projectChangeLocks.withLock(input.threadId, setThreadProjectUnlocked(input));

  const requestProjectChangeApproval: ThreadManagementServiceShape["requestProjectChangeApproval"] =
    Effect.fn("ThreadManagementService.requestProjectChangeApproval")(
      function* (input) {
        const existingByKey =
          input.clientRequestId === undefined
            ? undefined
            : pendingProjectChangeApprovals.get(
                projectChangeApprovalRequestId(
                  input.threadId,
                  input.requestNamespace,
                  input.clientRequestId,
                ),
              );
        if (existingByKey !== undefined) {
          if (existingByKey.status === "pending") {
            return {
              status: "awaiting_user_approval" as const,
              requestId: existingByKey.requestId,
              threadId: existingByKey.threadId,
              previousProjectId: existingByKey.fromProjectId,
              previousProjectTitle: existingByKey.fromProjectTitle,
              projectId: existingByKey.toProjectId,
              projectTitle: existingByKey.toProjectTitle,
              message: `Waiting for user approval to move this thread from "${existingByKey.fromProjectTitle}" to "${existingByKey.toProjectTitle}". You will be notified once the user allows or disallows this request.`,
            };
          }
          if (existingByKey.status === "approved") {
            return {
              status: "changed" as const,
              threadId: existingByKey.threadId,
              previousProjectId: existingByKey.fromProjectId,
              projectId: existingByKey.toProjectId,
              projectTitle: existingByKey.toProjectTitle,
              cwd: existingByKey.toWorkspaceRoot,
              worktreePath: null,
              changed: true,
              note: `User approved moving this thread to "${existingByKey.toProjectTitle}" (${existingByKey.toWorkspaceRoot}).`,
            };
          }
          return {
            status: "declined" as const,
            requestId: existingByKey.requestId,
            threadId: existingByKey.threadId,
            previousProjectId: existingByKey.fromProjectId,
            projectId: existingByKey.toProjectId,
            projectTitle: existingByKey.toProjectTitle,
            message:
              existingByKey.failureReason ??
              `The user disallowed moving this thread from "${existingByKey.fromProjectTitle}" to "${existingByKey.toProjectTitle}".`,
          };
        }

        for (const candidate of pendingProjectChangeApprovals.values()) {
          if (
            candidate.status === "pending" &&
            candidate.threadId === input.threadId &&
            candidate.toProjectId === input.toProjectId
          ) {
            return {
              status: "awaiting_user_approval" as const,
              requestId: candidate.requestId,
              threadId: candidate.threadId,
              previousProjectId: candidate.fromProjectId,
              previousProjectTitle: candidate.fromProjectTitle,
              projectId: candidate.toProjectId,
              projectTitle: candidate.toProjectTitle,
              message: `Waiting for user approval to move this thread from "${candidate.fromProjectTitle}" to "${candidate.toProjectTitle}". You will be notified once the user allows or disallows this request.`,
            };
          }
        }

        const projection = yield* orchestrator
          .getThreadRecords(input.threadId, ["runs", "turnItems"], { turnItemTypes: [] })
          .pipe(
            Effect.mapError(
              (cause) =>
                new ThreadProjectChangeError({
                  code:
                    cause._tag === "OrchestratorProjectionError"
                      ? "thread_not_found"
                      : "orchestration_error",
                  reason:
                    cause._tag === "OrchestratorProjectionError"
                      ? "The thread was not found."
                      : "Could not read the thread.",
                  cause,
                }),
            ),
          );
        const ineligible = validateThreadEligibleForProjectChange(projection.thread);
        if (ineligible !== null) {
          return yield* new ThreadProjectChangeError({
            code: projection.thread.deletedAt !== null ? "thread_not_found" : "invalid_request",
            reason: ineligible,
          });
        }

        const eventSink = yield* resolveEventSink;
        if (Option.isNone(eventSink)) {
          return yield* new ThreadProjectChangeError({
            code: "orchestration_error",
            reason: "Event sink is unavailable to create a project-change approval request.",
          });
        }
        const key = input.clientRequestId ?? (yield* nextProjectChangeKey);
        const requestId = projectChangeApprovalRequestId(
          input.threadId,
          input.requestNamespace,
          key,
        );
        const nodeId = projectChangeApprovalNodeId(requestId);
        const turnItemId = projectChangeApprovalTurnItemId(requestId);
        const activeRun =
          (input.activeRunId === null
            ? undefined
            : projection.runs.find((run) => run.id === input.activeRunId)) ??
          latestActiveRun(projection);
        const runId = activeRun?.id ?? input.activeRunId;
        const parentNodeId = activeRun?.rootNodeId ?? null;
        const rootNodeId = activeRun?.rootNodeId ?? nodeId;
        const projectionStore = yield* resolveProjectionStore;
        const ordinal = Option.isSome(projectionStore)
          ? yield* projectionStore.value
              .getNextTurnItemOrdinal(input.threadId)
              .pipe(Effect.orElseSucceed(() => projection.turnItems.length + 1))
          : projection.turnItems.reduce((max, item) => Math.max(max, item.ordinal), 0) + 1;
        const now = yield* DateTime.now;
        const events = buildPendingProjectChangeApprovalEvents({
          requestId,
          nodeId,
          turnItemId,
          thread: projection.thread,
          runId,
          parentNodeId,
          rootNodeId,
          providerSessionId: input.providerSessionId,
          fromProjectTitle: input.fromProjectTitle,
          toProjectTitle: input.toProjectTitle,
          reason: input.reason,
          ordinal,
          now,
        });

        yield* threadDispatch.withLock(
          input.threadId,
          eventSink.value.write({ events }).pipe(
            Effect.mapError(
              (cause) =>
                new ThreadProjectChangeError({
                  code: "orchestration_error",
                  reason: "Could not record the project-change approval request.",
                  cause,
                }),
            ),
          ),
        );

        pendingProjectChangeApprovals.set(requestId, {
          requestId,
          threadId: input.threadId,
          nodeId,
          turnItemId,
          runId,
          providerSessionId: input.providerSessionId,
          fromProjectId: input.fromProjectId,
          fromProjectTitle: input.fromProjectTitle,
          ...(input.fromWorkspaceRoot === undefined
            ? {}
            : { fromWorkspaceRoot: input.fromWorkspaceRoot }),
          expectedWorktreePath: input.expectedWorktreePath,
          toProjectId: input.toProjectId,
          toProjectTitle: input.toProjectTitle,
          toWorkspaceRoot: input.toWorkspaceRoot,
          reason: input.reason,
          continuationPrompt: input.continuationPrompt,
          validateTarget: input.validateTarget,
          onApproved: input.onApproved,
          status: "pending",
        });

        return {
          status: "awaiting_user_approval" as const,
          requestId,
          threadId: input.threadId,
          previousProjectId: input.fromProjectId,
          previousProjectTitle: input.fromProjectTitle,
          projectId: input.toProjectId,
          projectTitle: input.toProjectTitle,
          message: `Waiting for user approval to move this thread from "${input.fromProjectTitle}" to "${input.toProjectTitle}". You will be notified once the user allows or disallows this request.`,
        };
      },
      (effect, input) => projectChangeLocks.withLock(input.threadId, effect),
    );

  const respondToProjectChangeApproval: ThreadManagementServiceShape["respondToProjectChangeApproval"] =
    Effect.fn("ThreadManagementService.respondToProjectChangeApproval")(
      function* (command) {
        const replayed = projectChangeResponseReceipts.get(command.commandId);
        if (replayed !== undefined) {
          return { ...replayed, replayed: true as const };
        }
        const reject = (cause: string) =>
          new Orchestrator.OrchestratorDispatchError({
            commandId: command.commandId,
            commandType: command.type,
            cause,
          });
        const projection = yield* orchestrator.getThreadRecords(command.threadId, [
          "runs",
          "runtimeRequests",
          "nodes",
          "turnItems",
        ]);
        const runtimeRequest = projection.runtimeRequests.find(
          (candidate) => candidate.id === command.requestId,
        );
        if (runtimeRequest === undefined) {
          return yield* reject(`Runtime request ${command.requestId} was not found.`);
        }
        if (runtimeRequest.status !== "pending") {
          return yield* reject(`Runtime request ${command.requestId} is ${runtimeRequest.status}.`);
        }
        const eventSink = yield* resolveEventSink;
        if (Option.isNone(eventSink)) {
          return yield* reject("Event sink is unavailable to resolve project-change approval.");
        }
        const node = projection.nodes.find((candidate) => candidate.id === runtimeRequest.nodeId);
        const turnItem = projection.turnItems.find(
          (candidate) =>
            candidate.type === "approval_request" && candidate.requestId === command.requestId,
        );
        const pending = pendingProjectChangeApprovals.get(command.requestId);
        const now = yield* DateTime.now;
        if (pending === undefined || pending.threadId !== command.threadId) {
          const expiredEvents = buildResolvedProjectChangeApprovalEvents({
            requestId: command.requestId,
            thread: projection.thread,
            runtimeRequest,
            node,
            turnItem,
            decision: "cancel",
            status: "expired",
            nodeStatus: "cancelled",
            now,
          });
          yield* threadDispatch.withLock(
            command.threadId,
            eventSink.value.write({ commandId: command.commandId, events: expiredEvents }).pipe(
              Effect.mapError(
                (cause) =>
                  new Orchestrator.OrchestratorDispatchError({
                    commandId: command.commandId,
                    commandType: command.type,
                    cause,
                  }),
              ),
            ),
          );
          return yield* reject(
            `Project change approval request ${command.requestId} is no longer active. Ask the agent to request the move again.`,
          );
        }

        const approved = isApprovedDecision(command.decision);
        if (!approved) {
          const declinedEvents = buildResolvedProjectChangeApprovalEvents({
            requestId: command.requestId,
            thread: projection.thread,
            runtimeRequest,
            node,
            turnItem,
            decision: command.decision ?? "decline",
            feedback: command.feedback,
            status: "resolved",
            nodeStatus: "cancelled",
            now,
          });
          const storedEvents = yield* threadDispatch.withLock(
            command.threadId,
            eventSink.value.write({ commandId: command.commandId, events: declinedEvents }).pipe(
              Effect.mapError(
                (cause) =>
                  new Orchestrator.OrchestratorDispatchError({
                    commandId: command.commandId,
                    commandType: command.type,
                    cause,
                  }),
              ),
            ),
          );
          pendingProjectChangeApprovals.set(command.requestId, {
            ...pending,
            status: "declined",
          });
          yield* dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`project-change-wake:${command.requestId}:declined`),
            threadId: command.threadId,
            messageId: MessageId.make(`message:project-change-wake:${command.requestId}:declined`),
            text: projectChangeDeclinedWakeText({
              fromProjectTitle: pending.fromProjectTitle,
              toProjectTitle: pending.toProjectTitle,
              feedback: command.feedback,
            }),
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
            notification: {
              source: { kind: "system" },
              outcome: "cancelled",
              summary: `Declined moving thread to "${pending.toProjectTitle}"`,
            },
          }).pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("Failed to deliver project-change denial wake", {
                threadId: command.threadId,
                requestId: command.requestId,
                cause,
              }),
            ),
          );
          const sequence =
            storedEvents.at(-1)?.sequence ??
            (yield* orchestrator.getThreadEventSequence(command.threadId));
          const result: Orchestrator.OrchestratorV2DispatchResult = { sequence, storedEvents };
          projectChangeResponseReceipts.set(command.commandId, result);
          return result;
        }

        const validated = yield* Effect.result(pending.validateTarget());
        if (validated._tag === "Failure") {
          const reason = validated.failure.message;
          const cancelledEvents = buildResolvedProjectChangeApprovalEvents({
            requestId: command.requestId,
            thread: projection.thread,
            runtimeRequest,
            node,
            turnItem,
            decision: "cancel",
            status: "resolved",
            nodeStatus: "cancelled",
            now,
          });
          yield* threadDispatch.withLock(
            command.threadId,
            eventSink.value.write({ commandId: command.commandId, events: cancelledEvents }).pipe(
              Effect.mapError(
                (cause) =>
                  new Orchestrator.OrchestratorDispatchError({
                    commandId: command.commandId,
                    commandType: command.type,
                    cause,
                  }),
              ),
            ),
          );
          pendingProjectChangeApprovals.set(command.requestId, {
            ...pending,
            status: "failed",
            failureReason: reason,
          });
          yield* dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`project-change-wake:${command.requestId}:failed`),
            threadId: command.threadId,
            messageId: MessageId.make(`message:project-change-wake:${command.requestId}:failed`),
            text: projectChangeFailedWakeText({
              fromProjectTitle: pending.fromProjectTitle,
              toProjectTitle: pending.toProjectTitle,
              reason,
            }),
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
            notification: {
              source: { kind: "system" },
              outcome: "failed",
              summary: `Could not move thread to "${pending.toProjectTitle}"`,
            },
          }).pipe(Effect.ignoreCause({ log: true }));
          return yield* reject(reason);
        }

        const unsettledCapture = yield* orchestrator
          .hasUnsettledCheckpointCapture(command.threadId)
          .pipe(Effect.orElseSucceed(() => false));
        if (unsettledCapture) {
          return yield* reject(
            "This thread is still saving a checkpoint. Try again after it finishes.",
          );
        }

        const approvedEvents = buildResolvedProjectChangeApprovalEvents({
          requestId: command.requestId,
          thread: projection.thread,
          runtimeRequest,
          node,
          turnItem,
          decision: command.decision ?? "accept",
          status: "resolved",
          nodeStatus: "completed",
          now,
        });
        const storedEvents = yield* threadDispatch.withLock(
          command.threadId,
          eventSink.value.write({ commandId: command.commandId, events: approvedEvents }).pipe(
            Effect.mapError(
              (cause) =>
                new Orchestrator.OrchestratorDispatchError({
                  commandId: command.commandId,
                  commandType: command.type,
                  cause,
                }),
            ),
          ),
        );

        const moveResult = yield* Effect.result(
          setThreadProjectUnlocked({
            commandId: CommandId.make(`${command.commandId}:project-move`),
            threadId: command.threadId,
            expectedProjectId: pending.fromProjectId,
            ...(pending.fromWorkspaceRoot === undefined
              ? {}
              : { expectedWorkspaceRoot: pending.fromWorkspaceRoot }),
            targetProjectId: validated.success.projectId,
            targetProjectTitle: validated.success.projectTitle,
            targetWorkspaceRoot: validated.success.workspaceRoot,
            allowActiveRunId: latestActiveRun(projection)?.id ?? null,
            detachLiveSessionsImmediately: true,
            onMoved: pending.onApproved,
          }),
        );
        if (moveResult._tag === "Failure") {
          const reason = moveResult.failure.message;
          pendingProjectChangeApprovals.set(command.requestId, {
            ...pending,
            status: "failed",
            failureReason: reason,
          });
          yield* dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`project-change-wake:${command.requestId}:failed`),
            threadId: command.threadId,
            messageId: MessageId.make(`message:project-change-wake:${command.requestId}:failed`),
            text: projectChangeFailedWakeText({
              fromProjectTitle: pending.fromProjectTitle,
              toProjectTitle: validated.success.projectTitle,
              reason,
            }),
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
            notification: {
              source: { kind: "system" },
              outcome: "failed",
              summary: `Could not move thread to "${validated.success.projectTitle}"`,
            },
          }).pipe(Effect.ignoreCause({ log: true }));
          return yield* reject(reason);
        }

        pendingProjectChangeApprovals.set(command.requestId, {
          ...pending,
          toProjectTitle: validated.success.projectTitle,
          toWorkspaceRoot: validated.success.workspaceRoot,
          status: "approved",
        });

        yield* dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`project-change-wake:${command.requestId}:approved`),
          threadId: command.threadId,
          messageId: MessageId.make(`message:project-change-wake:${command.requestId}:approved`),
          text: projectChangeApprovedWakeText({
            fromProjectTitle: pending.fromProjectTitle,
            toProjectTitle: validated.success.projectTitle,
            toWorkspaceRoot: validated.success.workspaceRoot,
            continuationPrompt: pending.continuationPrompt,
          }),
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
          notification: {
            source: { kind: "system" },
            outcome: "completed",
            summary: `Moved thread to "${validated.success.projectTitle}"`,
          },
        }).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Failed to deliver project-change approval wake", {
              threadId: command.threadId,
              requestId: command.requestId,
              cause,
            }),
          ),
        );

        const sequence =
          storedEvents.at(-1)?.sequence ??
          (yield* orchestrator.getThreadEventSequence(command.threadId));
        const result: Orchestrator.OrchestratorV2DispatchResult = { sequence, storedEvents };
        projectChangeResponseReceipts.set(command.commandId, result);
        return result;
      },
      (effect, command) => projectChangeLocks.withLock(command.threadId, effect),
    );

  const getPendingProjectChangeApproval: ThreadManagementServiceShape["getPendingProjectChangeApproval"] =
    (requestId) => Effect.sync(() => pendingProjectChangeApprovals.get(requestId));

  return ThreadManagementService.of({
    ensureLegacyTranscript,
    searchThreadStream: (input) =>
      Stream.unwrap(
        ensureProjectionTranscript(input.threadId).pipe(
          Effect.as(orchestrator.searchThreadStream(input)),
        ),
      ),
    searchThread: Effect.fn("ThreadManagementService.searchThread")(function (input) {
      return ensureProjectionTranscript(input.threadId).pipe(
        Effect.andThen(orchestrator.searchThread(input)),
      );
    }),
    dispatch,
    getThreadHistoryPage: Effect.fn("ThreadManagementService.getThreadHistoryPage")(
      function* (threadId, cursor, throughEntryId, conversationOnly, workMode, throughStart) {
        yield* ensureProjectionTranscript(threadId);
        const firstItemId =
          throughStart && workMode !== "work"
            ? (yield* orchestrator.getTimelinePage(threadId, {
                limit: 1,
                view: conversationOnly ? "messages" : "activity",
              })).items[0]?.sourceItemId
            : undefined;
        const page = yield* orchestrator.getThreadHistoryPage(
          threadId,
          cursor,
          firstItemId ?? throughEntryId,
          conversationOnly,
          workMode,
        );
        observe?.(workMode === "work" ? "work" : "history", page.items);
        return page;
      },
    ),
    getTimelinePage: Effect.fn("ThreadManagementService.getTimelinePage")(
      function (threadId, options) {
        return ensureProjectionTranscript(threadId).pipe(
          Effect.andThen(orchestrator.getTimelinePage(threadId, options)),
          Effect.flatMap((page) =>
            withLiveRows(page.items).pipe(Effect.map((items) => ({ ...page, items }))),
          ),
        );
      },
    ),
    getForkPrefixInfo: Effect.fn("ThreadManagementService.getForkPrefixInfo")(function (threadId) {
      if (orchestrator.getForkPrefixInfo === undefined) return Effect.succeed(null);
      return orchestrator.getForkPrefixInfo(threadId);
    }),
    listChildForks: Effect.fn("ThreadManagementService.listChildForks")(
      function (parentThreadId, options) {
        if (orchestrator.listChildForks === undefined) {
          return Effect.succeed({ forks: [], totalCount: 0 });
        }
        return orchestrator.listChildForks(parentThreadId, options);
      },
    ),
    compactEphemeralForkHandoffs: Effect.fn("ThreadManagementService.compactEphemeralForkHandoffs")(
      function (options) {
        if (orchestrator.compactEphemeralForkHandoffs === undefined) {
          return Effect.succeed({
            compactedHandoffCount: 0,
            compactedTurnItemCount: 0,
            compactedThreadCount: 0,
            bytesSaved: 0,
          });
        }
        return orchestrator.compactEphemeralForkHandoffs(options);
      },
    ),
    getMessageCount: Effect.fn("ThreadManagementService.getMessageCount")(function (threadId) {
      return ensureProjectionTranscript(threadId).pipe(
        Effect.andThen(orchestrator.getMessageCount(threadId)),
      );
    }),
    getRunCount: Effect.fn("ThreadManagementService.getRunCount")(function (threadId) {
      return ensureProjectionTranscript(threadId).pipe(
        Effect.andThen(orchestrator.getRunCount(threadId)),
      );
    }),
    getMessagesById: Effect.fn("ThreadManagementService.getMessagesById")(
      function (threadId, messageIds) {
        return ensureProjectionTranscript(threadId).pipe(
          Effect.andThen(orchestrator.getMessagesById(threadId, messageIds)),
        );
      },
    ),
    getTurnItem: Effect.fn("ThreadManagementService.getTurnItem")(function (input) {
      return ensureProjectionTranscript(input.threadId).pipe(
        Effect.andThen(orchestrator.getTurnItem(input)),
        Effect.flatMap((item) =>
          item === null ? Effect.succeed(null) : commandOutput.withLiveOutput(item),
        ),
        Effect.map((item) => {
          const detail = item === null ? null : projectTurnItemForDetail(item);
          observe?.("detail", detail === null ? [] : [detail]);
          return { item: detail };
        }),
      );
    }),
    getThreadRecords: Effect.fn("ThreadManagementService.getThreadRecords")(
      function (threadId, fields, filter) {
        return ensureProjectionTranscript(threadId).pipe(
          Effect.andThen(orchestrator.getThreadRecords(threadId, fields, filter)),
        );
      },
    ),
    getWorkspaceMoveBlocker: orchestrator.getWorkspaceMoveBlocker,
    hasUnsettledCheckpointCapture: orchestrator.hasUnsettledCheckpointCapture,
    hasUnreadSteer: orchestrator.hasUnreadSteer,
    awaitActiveSteerDelivery: orchestrator.awaitActiveSteerDelivery,
    getThreadProjection,
    getCheckpointContext,
    getThreadSnapshot,
    getThreadTranscript,
    getThreadSnapshotWindow,
    getProjectThreadRecords,
    getAgentAwarenessSnapshot: orchestrator.getAgentAwarenessSnapshot,
    getShellSnapshot: orchestrator.getShellSnapshot,
    listActiveSubagentThreadIds: orchestrator.listActiveSubagentThreadIds,
    countThreads: orchestrator.countThreads,
    listActiveShellIndex: orchestrator.listActiveShellIndex,
    listOlderSettledThreads: orchestrator.listOlderSettledThreads,
    readShellSnapshot: orchestrator.readShellSnapshot,
    getThreadShell: orchestrator.getThreadShell,
    findAppOwnedTaskThreadId: orchestrator.findAppOwnedTaskThreadId,
    listAppOwnedChildThreadIds: Effect.fn("ThreadManagementService.listAppOwnedChildThreadIds")(
      function (threadId) {
        return ensureProjectionTranscript(threadId).pipe(
          Effect.andThen(orchestrator.listAppOwnedChildThreadIds(threadId)),
        );
      },
    ),
    getThreadTitles: orchestrator.getThreadTitles,
    getThreadLinkMetadata: orchestrator.getThreadLinkMetadata,
    listProjectThreads,
    sendToThread,
    steerQueuedRun,
    submitRunOutput,
    assertProviderInstanceEnabled,
    isProviderInstanceEnabledForProject,
    hasReceipt,
    hasAcceptedReceipt,
    waitForThread,
    settleAfterRun,
    settleThread,
    interruptThread,
    stopDelegatedTasks,
    setThreadProject,
    requestProjectChangeApproval,
    respondToProjectChangeApproval,
    getPendingProjectChangeApproval,
    stopWorkflow,
    forceStopThread,
    awaitBackgroundTasks,
    getThreadEventSequence: orchestrator.getThreadEventSequence,
    recoverDelegatedTask: orchestrator.recoverDelegatedTask,
    cancelDelegatedTask: orchestrator.cancelDelegatedTask,
    reparentDelegatedTask: orchestrator.reparentDelegatedTask,
    delegatedTaskResultPending: orchestrator.delegatedTaskResultPending,
    delegatedTaskUsageLimit: orchestrator.delegatedTaskUsageLimit,
    streamStoredEvents: orchestrator.streamStoredEvents,
    streamStoredEventsFrom: orchestrator.streamStoredEventsFrom,
    streamDomainEvents: orchestrator.streamDomainEvents,
    streamDomainEventsFrom: orchestrator.streamDomainEventsFrom,
    streamReactorEvents: orchestrator.streamReactorEvents,
  });
});

const layerThreadWorktreeRestoreNoop = Layer.succeed(ThreadWorktreeRestore, {
  restore: Effect.fn("ThreadWorktreeRestore.restore")(function () {
    return Effect.void;
  }),
  restoreLeased: Effect.fn("ThreadWorktreeRestore.restoreLeased")(function () {
    return Effect.void;
  }),
  markSetupPending: Effect.fn("ThreadWorktreeRestore.markSetupPending")(function () {
    return Effect.void;
  }),
  pendingSetup: Effect.fn("ThreadWorktreeRestore.pendingSetup")(function () {
    return Effect.undefined;
  }),
  setupDone: Effect.fn("ThreadWorktreeRestore.setupDone")(function () {
    return Effect.void;
  }),
  runSetupOnce: Effect.fn("ThreadWorktreeRestore.runSetupOnce")(function* <A, E, R>(
    _worktreePath: string,
    setup: Effect.Effect<A, E, R>,
    _options: { readonly recreated: boolean },
  ) {
    return yield* setup;
  }),
});

const layerCommandOutputPassThrough = Layer.mock(CommandOutputHub.CommandOutputHub)({
  withLiveOutput: Effect.succeed,
});

const layerLegacyV1ThreadImporterNoop = Layer.succeed(
  LegacyV1ThreadImporter.LegacyV1ThreadImporter,
  LegacyV1ThreadImporter.LegacyV1ThreadImporter.of({
    pendingThreadCount: Effect.succeed(0),
    reconcileShells: Effect.succeed({ importedThreadCount: 0, importedMessageCount: 0 }),
    ensureTranscript: Effect.fn("LegacyV1ThreadImporter.ensureTranscript")(function () {
      return Effect.succeed({ importedThreadCount: 0, importedMessageCount: 0 });
    }),
    importPendingTranscripts: Effect.succeed({ importedThreadCount: 0, importedMessageCount: 0 }),
  }),
);

export const layer: Layer.Layer<
  ThreadManagementService,
  never,
  | Orchestrator.OrchestratorV2
  | ProviderSessionManager.ProviderSessionManagerV2
  | ServerSettings.ServerSettingsService
  | CommandReceiptStore.CommandReceiptStoreV2
> = Layer.effect(ThreadManagementService, make).pipe(
  Layer.provide(layerCommandOutputPassThrough),
  Layer.provide(layerLegacyV1ThreadImporterNoop),
  Layer.provide(layerThreadWorktreeRestoreNoop),
  Layer.provide(ThreadCommandExecutor.layer),
);

export const layerWithLegacyImporter: Layer.Layer<
  ThreadManagementService,
  never,
  | LegacyV1ThreadImporter.LegacyV1ThreadImporter
  | ThreadWorktreeRestore
  | Orchestrator.OrchestratorV2
  | ProviderSessionManager.ProviderSessionManagerV2
  | ServerSettings.ServerSettingsService
  | CommandReceiptStore.CommandReceiptStoreV2
  | CommandOutputHub.CommandOutputHub
> = Layer.effect(ThreadManagementService, make).pipe(Layer.provide(ThreadCommandExecutor.layer));
