import {
  EventId,
  NodeId,
  ProjectId,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2TurnItem,
  type ProviderApprovalDecision,
  type ProviderApprovalOption,
  type ProviderSessionId,
  type RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import type * as DateTime from "effect/DateTime";
import type * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const PROJECT_CHANGE_APPROVAL_PREFIX = "project-change:";

export const isProjectChangeApprovalRequestId = (requestId: string): boolean =>
  requestId.startsWith(PROJECT_CHANGE_APPROVAL_PREFIX);

export const projectChangeApprovalRequestId = (
  threadId: ThreadId,
  requestNamespace: string,
  key: string,
): RuntimeRequestId =>
  RuntimeRequestId.make(
    `${PROJECT_CHANGE_APPROVAL_PREFIX}${encodeURIComponent(threadId)}:${encodeURIComponent(requestNamespace)}:${encodeURIComponent(key)}`,
  );

export const projectChangeApprovalNodeId = (requestId: RuntimeRequestId): NodeId =>
  NodeId.make(`node:${requestId}`);

export const projectChangeApprovalTurnItemId = (requestId: RuntimeRequestId): TurnItemId =>
  TurnItemId.make(`turn-item:${requestId}`);

export const projectChangeApprovalPrompt = (
  fromProjectTitle: string,
  toProjectTitle: string,
): string => `Move this thread from "${fromProjectTitle}" to "${toProjectTitle}"?`;

export const PROJECT_CHANGE_APPROVAL_OPTIONS: ReadonlyArray<ProviderApprovalOption> = [
  { decision: "decline", label: "Disallow" },
  { decision: "accept", label: "Allow" },
];

export const projectChangeApprovedWakeText = (input: {
  readonly fromProjectTitle: string;
  readonly toProjectTitle: string;
  readonly toWorkspaceRoot: string;
  readonly continuationPrompt?: string | undefined;
}): string => {
  const base = `The user allowed moving this thread from "${input.fromProjectTitle}" to "${input.toProjectTitle}" (${input.toWorkspaceRoot}). The thread now belongs to "${input.toProjectTitle}" and its workspace root is ${input.toWorkspaceRoot}.`;
  return input.continuationPrompt === undefined
    ? `${base} Continue your work in this project.`
    : `${base}\n\n${input.continuationPrompt}`;
};

export const projectChangeDeclinedWakeText = (input: {
  readonly fromProjectTitle: string;
  readonly toProjectTitle: string;
  readonly feedback?: string | undefined;
}): string => {
  const base = `The user disallowed moving this thread from "${input.fromProjectTitle}" to "${input.toProjectTitle}". The thread remains in "${input.fromProjectTitle}".`;
  const note = input.feedback?.trim();
  return note ? `${base} User feedback: ${note}` : base;
};

export const projectChangeFailedWakeText = (input: {
  readonly fromProjectTitle: string;
  readonly toProjectTitle: string;
  readonly reason: string;
}): string =>
  `The user allowed moving this thread from "${input.fromProjectTitle}" to "${input.toProjectTitle}", but the move could not be applied: ${input.reason} The thread remains in "${input.fromProjectTitle}".`;

export class ThreadProjectChangeError extends Schema.TaggedError<ThreadProjectChangeError>()(
  "ThreadProjectChangeError",
  {
    code: Schema.Literals(["invalid_request", "thread_not_found", "orchestration_error"]),
    reason: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.reason;
  }
}

export interface ThreadProjectChangeTargetValidation {
  readonly projectId: ProjectId;
  readonly projectTitle: string;
  readonly workspaceRoot: string;
}

export interface ThreadManagementSetProjectInput {
  readonly commandId: import("@t3tools/contracts").CommandId;
  readonly threadId: ThreadId;
  readonly expectedProjectId: ProjectId;
  readonly expectedWorktreePath?: string | null | undefined;
  readonly expectedWorkspaceRoot?: string | undefined;
  readonly targetProjectId: ProjectId;
  readonly targetProjectTitle: string;
  readonly targetWorkspaceRoot: string;
  readonly allowActiveRunId?: RunId | null | undefined;
  readonly continuationPrompt?: string | undefined;
  readonly detachLiveSessionsImmediately?: boolean | undefined;
  readonly onMoved?: (() => Effect.Effect<void>) | undefined;
}

export interface ThreadManagementSetProjectResult {
  readonly threadId: ThreadId;
  readonly previousProjectId: ProjectId;
  readonly projectId: ProjectId;
  readonly projectTitle: string;
  readonly cwd: string;
  readonly worktreePath: string | null;
  readonly changed: boolean;
  readonly sessionReattachPending: boolean;
}

export interface ThreadManagementRequestProjectChangeApprovalInput {
  readonly threadId: ThreadId;
  readonly providerSessionId: ProviderSessionId;
  readonly requestNamespace: string;
  readonly clientRequestId?: string | undefined;
  readonly activeRunId: RunId | null;
  readonly fromProjectId: ProjectId;
  readonly fromProjectTitle: string;
  readonly fromWorkspaceRoot?: string | undefined;
  readonly expectedWorktreePath: string | null;
  readonly toProjectId: ProjectId;
  readonly toProjectTitle: string;
  readonly toWorkspaceRoot: string;
  readonly reason?: string | undefined;
  readonly continuationPrompt?: string | undefined;
  readonly validateTarget: () => Effect.Effect<
    ThreadProjectChangeTargetValidation,
    ThreadProjectChangeError
  >;
  readonly onApproved?: (() => Effect.Effect<void>) | undefined;
}

export type ThreadManagementRequestProjectChangeApprovalResult =
  | {
      readonly status: "awaiting_user_approval";
      readonly requestId: RuntimeRequestId;
      readonly threadId: ThreadId;
      readonly previousProjectId: ProjectId;
      readonly previousProjectTitle: string;
      readonly projectId: ProjectId;
      readonly projectTitle: string;
      readonly message: string;
    }
  | {
      readonly status: "changed";
      readonly threadId: ThreadId;
      readonly previousProjectId: ProjectId;
      readonly projectId: ProjectId;
      readonly projectTitle: string;
      readonly cwd: string;
      readonly worktreePath: string | null;
      readonly changed: boolean;
      readonly note: string;
    }
  | {
      readonly status: "declined";
      readonly requestId: RuntimeRequestId;
      readonly threadId: ThreadId;
      readonly previousProjectId: ProjectId;
      readonly projectId: ProjectId;
      readonly projectTitle: string;
      readonly message: string;
    };

export interface PendingProjectChangeApproval {
  readonly requestId: RuntimeRequestId;
  readonly threadId: ThreadId;
  readonly nodeId: NodeId;
  readonly turnItemId: TurnItemId;
  readonly runId: RunId | null;
  readonly providerSessionId: ProviderSessionId;
  readonly fromProjectId: ProjectId;
  readonly fromProjectTitle: string;
  readonly fromWorkspaceRoot?: string | undefined;
  readonly expectedWorktreePath: string | null;
  readonly toProjectId: ProjectId;
  readonly toProjectTitle: string;
  readonly toWorkspaceRoot: string;
  readonly reason?: string | undefined;
  readonly continuationPrompt?: string | undefined;
  readonly validateTarget: () => Effect.Effect<
    ThreadProjectChangeTargetValidation,
    ThreadProjectChangeError
  >;
  readonly onApproved?: (() => Effect.Effect<void>) | undefined;
  readonly status: "pending" | "approved" | "declined" | "failed";
  readonly failureReason?: string | undefined;
}

export const isApprovedDecision = (decision: ProviderApprovalDecision | undefined): boolean =>
  decision === "accept" || decision === "acceptForSession" || decision === "acceptAlways";

export function validateThreadEligibleForProjectChange(
  thread: Pick<
    OrchestrationV2AppThread,
    "deletedAt" | "archivedAt" | "lineage" | "handoff" | "projectId" | "worktreePath"
  > | null,
): string | null {
  if (thread === null || thread.deletedAt !== null) {
    return "The thread was not found.";
  }
  if (thread.archivedAt !== null) {
    return "Archived threads cannot change projects.";
  }
  if (thread.lineage.sideChat) {
    return "Side chats cannot change projects.";
  }
  if (thread.lineage.relationshipToParent === "subagent") {
    return "Subagent threads cannot change projects.";
  }
  if (
    thread.handoff?.state === "pending" ||
    thread.handoff?.state === "departing" ||
    thread.handoff?.state === "departed"
  ) {
    return "This thread cannot change projects while a machine handoff is active.";
  }
  return null;
}

export function buildPendingProjectChangeApprovalEvents(input: {
  readonly requestId: RuntimeRequestId;
  readonly nodeId: NodeId;
  readonly turnItemId: TurnItemId;
  readonly thread: OrchestrationV2AppThread;
  readonly runId: RunId | null;
  readonly parentNodeId: NodeId | null;
  readonly rootNodeId: NodeId;
  readonly providerSessionId: ProviderSessionId;
  readonly fromProjectTitle: string;
  readonly toProjectTitle: string;
  readonly reason?: string | undefined;
  readonly ordinal: number;
  readonly now: DateTime.Utc;
}): ReadonlyArray<OrchestrationV2DomainEvent> {
  const prompt = projectChangeApprovalPrompt(input.fromProjectTitle, input.toProjectTitle);
  const node: OrchestrationV2ExecutionNode = {
    id: input.nodeId,
    threadId: input.thread.id,
    runId: input.runId,
    parentNodeId: input.parentNodeId,
    rootNodeId: input.rootNodeId,
    kind: "approval_request",
    status: "waiting",
    countsForRun: false,
    providerThreadId: input.thread.activeProviderThreadId,
    providerTurnId: null,
    nativeItemRef: null,
    runtimeRequestId: input.requestId,
    checkpointScopeId: null,
    startedAt: input.now,
    completedAt: null,
  };
  const runtimeRequest: OrchestrationV2RuntimeRequest = {
    id: input.requestId,
    nodeId: input.nodeId,
    providerTurnId: null,
    nativeRequestRef: null,
    kind: "mcp-elicitation",
    status: "pending",
    responseCapability: {
      type: "live",
      providerSessionId: input.providerSessionId,
      supportsFeedback: false,
    },
    createdAt: input.now,
    resolvedAt: null,
  };
  const turnItem: Extract<OrchestrationV2TurnItem, { readonly type: "approval_request" }> = {
    id: input.turnItemId,
    threadId: input.thread.id,
    runId: input.runId,
    nodeId: input.nodeId,
    providerThreadId: input.thread.activeProviderThreadId,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    status: "waiting",
    title: "Project change approval",
    startedAt: input.now,
    completedAt: null,
    updatedAt: input.now,
    type: "approval_request",
    requestId: input.requestId,
    requestKind: "mcp-elicitation",
    prompt,
    ...(input.reason === undefined ? {} : { reason: input.reason }),
    appName: "T3 Code",
    options: PROJECT_CHANGE_APPROVAL_OPTIONS,
  };
  return [
    {
      id: EventId.make(`event:${input.requestId}:node:pending`),
      type: "node.updated",
      threadId: input.thread.id,
      ...(input.runId === null ? {} : { runId: input.runId }),
      nodeId: input.nodeId,
      providerInstanceId: input.thread.providerInstanceId,
      occurredAt: input.now,
      payload: node,
    },
    {
      id: EventId.make(`event:${input.requestId}:runtime-request:pending`),
      type: "runtime-request.updated",
      threadId: input.thread.id,
      ...(input.runId === null ? {} : { runId: input.runId }),
      nodeId: input.nodeId,
      providerInstanceId: input.thread.providerInstanceId,
      occurredAt: input.now,
      payload: runtimeRequest,
    },
    {
      id: EventId.make(`event:${input.requestId}:turn-item:pending`),
      type: "turn-item.updated",
      threadId: input.thread.id,
      ...(input.runId === null ? {} : { runId: input.runId }),
      nodeId: input.nodeId,
      providerInstanceId: input.thread.providerInstanceId,
      occurredAt: input.now,
      payload: turnItem,
    },
  ];
}

export function buildResolvedProjectChangeApprovalEvents(input: {
  readonly requestId: RuntimeRequestId;
  readonly thread: OrchestrationV2AppThread;
  readonly runtimeRequest: OrchestrationV2RuntimeRequest;
  readonly node: OrchestrationV2ExecutionNode | undefined;
  readonly turnItem: OrchestrationV2TurnItem | undefined;
  readonly decision: ProviderApprovalDecision | undefined;
  readonly feedback?: string | undefined;
  readonly status: "resolved" | "expired" | "cancelled";
  readonly nodeStatus: "completed" | "cancelled";
  readonly now: DateTime.Utc;
}): ReadonlyArray<OrchestrationV2DomainEvent> {
  const events: Array<OrchestrationV2DomainEvent> = [
    {
      id: EventId.make(`event:${input.requestId}:runtime-request:${input.status}`),
      type: "runtime-request.updated",
      threadId: input.thread.id,
      ...(input.node?.runId == null ? {} : { runId: input.node.runId }),
      nodeId: input.runtimeRequest.nodeId,
      providerInstanceId: input.thread.providerInstanceId,
      occurredAt: input.now,
      payload: {
        ...input.runtimeRequest,
        status: input.status,
        resolvedAt: input.now,
        ...(input.decision === undefined ? {} : { decision: input.decision }),
        ...(input.feedback === undefined ? {} : { feedback: input.feedback }),
      },
    },
  ];
  if (input.node !== undefined) {
    events.push({
      id: EventId.make(`event:${input.requestId}:node:${input.nodeStatus}`),
      type: "node.updated",
      threadId: input.thread.id,
      ...(input.node.runId === null ? {} : { runId: input.node.runId }),
      nodeId: input.node.id,
      providerInstanceId: input.thread.providerInstanceId,
      occurredAt: input.now,
      payload: {
        ...input.node,
        status: input.nodeStatus,
        completedAt: input.now,
      },
    });
  }
  if (input.turnItem !== undefined) {
    events.push({
      id: EventId.make(`event:${input.requestId}:turn-item:${input.nodeStatus}`),
      type: "turn-item.updated",
      threadId: input.thread.id,
      ...(input.turnItem.runId === null ? {} : { runId: input.turnItem.runId }),
      ...(input.turnItem.nodeId === null ? {} : { nodeId: input.turnItem.nodeId }),
      providerInstanceId: input.thread.providerInstanceId,
      occurredAt: input.now,
      payload: {
        ...input.turnItem,
        status: input.nodeStatus,
        completedAt: input.now,
        updatedAt: input.now,
      },
    });
  }
  return events;
}
