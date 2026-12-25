import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2AppThread,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Run,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2TurnItem,
  type ProjectId,
  type ProviderApprovalDecision,
  type ProviderApprovalOption,
  type ProviderSessionId,
  type RunId,
  RuntimeRequestId,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import { isActiveRun } from "./CommandPolicy.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import type * as ProjectStore from "./ProjectStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import type * as ProviderSessionManager from "./ProviderSessionManager.ts";
import type * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

const PROJECT_CHANGE_APPROVAL_PREFIX = "project-change:";

export const isProjectChangeApprovalRequestId = (requestId: string): boolean =>
  requestId.startsWith(PROJECT_CHANGE_APPROVAL_PREFIX);

const projectChangeApprovalRequestId = (
  threadId: ThreadId,
  requestNamespace: string,
  key: string,
): RuntimeRequestId =>
  RuntimeRequestId.make(
    `${PROJECT_CHANGE_APPROVAL_PREFIX}${encodeURIComponent(threadId)}:${encodeURIComponent(requestNamespace)}:${encodeURIComponent(key)}`,
  );

const projectChangeApprovalNodeId = (requestId: RuntimeRequestId): NodeId =>
  NodeId.make(`node:${requestId}`);

const projectChangeApprovalTurnItemId = (requestId: RuntimeRequestId): TurnItemId =>
  TurnItemId.make(`turn-item:${requestId}`);

const projectChangeApprovalPrompt = (fromProjectTitle: string, toProjectTitle: string): string =>
  `Move this thread from "${fromProjectTitle}" to "${toProjectTitle}"?`;

const PROJECT_CHANGE_APPROVAL_OPTIONS: ReadonlyArray<ProviderApprovalOption> = [
  { decision: "decline", label: "Disallow" },
  { decision: "accept", label: "Allow" },
];

const projectChangeApprovedWakeText = (input: {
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

const projectChangeDeclinedWakeText = (input: {
  readonly fromProjectTitle: string;
  readonly toProjectTitle: string;
  readonly feedback?: string | undefined;
}): string => {
  const base = `The user disallowed moving this thread from "${input.fromProjectTitle}" to "${input.toProjectTitle}". The thread remains in "${input.fromProjectTitle}".`;
  const note = input.feedback?.trim();
  return note ? `${base} User feedback: ${note}` : base;
};

const projectChangeFailedWakeText = (input: {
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

interface ThreadProjectChangeTargetValidation {
  readonly projectId: ProjectId;
  readonly projectTitle: string;
  readonly workspaceRoot: string;
}

export interface ThreadManagementSetProjectInput {
  readonly commandId: CommandId;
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

interface PendingProjectChangeApproval {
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

const isApprovedDecision = (decision: ProviderApprovalDecision | undefined): boolean =>
  decision === "accept" || decision === "acceptForSession" || decision === "acceptAlways";

function isTerminalRunStatus(status: OrchestrationV2Run["status"]): boolean {
  return (
    status === "completed" ||
    status === "failed" ||
    status === "cancelled" ||
    status === "interrupted" ||
    status === "rolled_back"
  );
}

function latestActiveRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): OrchestrationV2Run | undefined {
  return projection.runs
    .filter(isActiveRun)
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

function validateThreadEligibleForProjectChange(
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

function buildPendingProjectChangeApprovalEvents(input: {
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

function buildResolvedProjectChangeApprovalEvents(input: {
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

// Runs inside dispatchThreadMetadataCommand's span when workspaceSessionsDetach triggers migration.
export const collectProjectMoveMigrationEffects = Effect.fnUntraced(function* (input: {
  readonly commandId: CommandId;
  readonly previousThread: OrchestrationV2AppThread;
  readonly updatedThread: OrchestrationV2AppThread;
  readonly providerSessions: ReadonlyArray<OrchestrationV2ProviderSession> | undefined;
  readonly projects: ProjectStore.ProjectStoreV2["Service"];
  readonly projectionStore: ProjectionStore.ProjectionStoreV2["Service"];
}) {
  const oldProject = yield* input.projects
    .get(input.previousThread.projectId)
    .pipe(Effect.orElseSucceed(() => Option.none()));
  const newProject =
    input.updatedThread.projectId === input.previousThread.projectId
      ? oldProject
      : yield* input.projects
          .get(input.updatedThread.projectId)
          .pipe(Effect.orElseSucceed(() => Option.none()));
  const toCwd =
    input.updatedThread.worktreePath ?? Option.getOrUndefined(newProject)?.workspaceRoot;
  let fromCwd =
    input.previousThread.worktreePath ?? Option.getOrUndefined(oldProject)?.workspaceRoot;
  // Project directory repair updates the project root before moving threads; recover the old cwd from the session.
  if ((fromCwd === undefined || fromCwd === toCwd) && toCwd !== undefined) {
    const previousSessionCwd = (input.providerSessions ?? []).findLast(
      (session) =>
        !session.capabilities.sessions.supportsMultipleProviderThreadsPerSession &&
        session.cwd !== toCwd,
    )?.cwd;
    if (previousSessionCwd !== undefined) {
      fromCwd = previousSessionCwd;
    }
  }
  if (fromCwd === undefined || toCwd === undefined || fromCwd === toCwd) {
    return [];
  }
  const { providerThreads } = yield* input.projectionStore
    .getThreadRecords(input.updatedThread.id, ["providerThreads"])
    .pipe(Effect.orElseSucceed(() => ({ providerThreads: [] })));
  return EffectOutbox.makeWorkspaceMigrationEffects({
    commandId: input.commandId,
    threadId: input.updatedThread.id,
    providerThreads,
    fromCwd,
    toCwd,
  });
});

export interface ThreadProjectChangeControllerDeps<DispatchError, LegacyError, WaitError> {
  readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
  readonly sessions: ProviderSessionManager.ProviderSessionManagerV2["Service"];
  readonly threadDispatch: ThreadCommandExecutor.ThreadCommandExecutor["Service"];
  readonly layerScope: Scope.Scope;
  readonly ensureLegacyTranscript: (threadId: ThreadId) => Effect.Effect<unknown, LegacyError>;
  readonly dispatch: (
    command: OrchestrationV2Command,
  ) => Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, DispatchError>;
  readonly waitForThread: (input: {
    readonly projectId: ProjectId;
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly timeoutMs: number;
  }) => Effect.Effect<{ readonly timedOut: boolean }, WaitError>;
}

export const makeThreadProjectChangeController = Effect.fn("ThreadProjectChange.makeController")(
  function* <DispatchError, LegacyError, WaitError>(
    deps: ThreadProjectChangeControllerDeps<DispatchError, LegacyError, WaitError>,
  ) {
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

    const enqueueWorkspaceMigration = Effect.fn(
      "ThreadManagementService.enqueueWorkspaceMigration",
    )(function* (input: {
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
            ? deps.sessions.migrateSessionWorkspace(effect.request)
            : Effect.void,
        { concurrency: 1, discard: true },
      );
    });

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
          const result = yield* deps.waitForThread({
            projectId: input.projectId,
            threadId: input.threadId,
            runId: input.runId,
            timeoutMs: 3_600_000,
          });
          settled = !result.timedOut;
        }
        if (!settled) return;
        const projection = yield* deps.orchestrator.getThreadRecords(input.threadId, [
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
          yield* deps.orchestrator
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
      }).pipe(Effect.ignoreCause({ log: true }), Effect.forkIn(deps.layerScope), Effect.asVoid);
    };

    const setThreadProjectUnlocked = Effect.fn("ThreadManagementService.setThreadProjectUnlocked")(
      function* (
        input: ThreadManagementSetProjectInput,
      ): Effect.fn.Return<ThreadManagementSetProjectResult, ThreadProjectChangeError> {
        yield* deps.ensureLegacyTranscript(input.threadId).pipe(
          Effect.mapError(
            (cause) =>
              new ThreadProjectChangeError({
                code: "orchestration_error",
                reason: "Could not load the thread transcript.",
                cause,
              }),
          ),
        );
        const projection = yield* deps.orchestrator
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

        const blocker = yield* deps.orchestrator.getWorkspaceMoveBlocker(projection).pipe(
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
          yield* deps.orchestrator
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
            yield* deps
              .dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`${input.commandId}:continuation`),
                threadId: input.threadId,
                messageId,
                text: input.continuationPrompt,
                attachments: [],
                dispatchMode: { type: "queue_after_active" },
                createdBy: "agent",
                creationSource: "mcp",
              })
              .pipe(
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
        const unsettledCapture = yield* deps.orchestrator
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

        yield* deps.threadDispatch.withLock(
          input.threadId,
          Effect.gen(function* () {
            const latest = yield* deps.orchestrator.getThreadRecords(input.threadId, []).pipe(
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
                reason:
                  "The thread's project changed before this move could be applied. Try again.",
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

        if (
          input.continuationPrompt !== undefined ||
          input.detachLiveSessionsImmediately === true
        ) {
          for (const providerSessionId of liveSessionIds) {
            yield* deps.orchestrator
              .dispatch({
                type: "provider-session.detach",
                commandId: CommandId.make(`${input.commandId}:detach:${providerSessionId}`),
                threadId: input.threadId,
                providerSessionId,
                reason: "Project changed.",
              })
              .pipe(Effect.ignoreCause({ log: true }));
          }
          const latestProviderThreads = yield* deps.orchestrator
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
            yield* deps
              .dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`${input.commandId}:continuation`),
                threadId: input.threadId,
                messageId: MessageId.make(`message:${input.commandId}:continuation`),
                text: input.continuationPrompt,
                attachments: [],
                dispatchMode: { type: "queue_after_active" },
                createdBy: "agent",
                creationSource: "mcp",
              })
              .pipe(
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

    const setThreadProject = (
      input: ThreadManagementSetProjectInput,
    ): Effect.Effect<ThreadManagementSetProjectResult, ThreadProjectChangeError> =>
      projectChangeLocks.withLock(input.threadId, setThreadProjectUnlocked(input));

    const requestProjectChangeApproval = Effect.fn(
      "ThreadManagementService.requestProjectChangeApproval",
    )(
      function* (
        input: ThreadManagementRequestProjectChangeApprovalInput,
      ): Effect.fn.Return<
        ThreadManagementRequestProjectChangeApprovalResult,
        ThreadProjectChangeError
      > {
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

        const projection = yield* deps.orchestrator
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

        yield* deps.threadDispatch.withLock(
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

    const respondToProjectChangeApproval = Effect.fn(
      "ThreadManagementService.respondToProjectChangeApproval",
    )(
      function* (
        command: Extract<OrchestrationV2Command, { readonly type: "runtime-request.respond" }>,
      ): Effect.fn.Return<
        Orchestrator.OrchestratorV2DispatchResult,
        Orchestrator.OrchestratorV2Error
      > {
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
        const projection = yield* deps.orchestrator.getThreadRecords(command.threadId, [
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
          yield* deps.threadDispatch.withLock(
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
          const storedEvents = yield* deps.threadDispatch.withLock(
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
          yield* deps
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(`project-change-wake:${command.requestId}:declined`),
              threadId: command.threadId,
              messageId: MessageId.make(
                `message:project-change-wake:${command.requestId}:declined`,
              ),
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
            })
            .pipe(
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
            (yield* deps.orchestrator.getThreadEventSequence(command.threadId));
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
          yield* deps.threadDispatch.withLock(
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
          yield* deps
            .dispatch({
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
            })
            .pipe(Effect.ignoreCause({ log: true }));
          return yield* reject(reason);
        }

        const unsettledCapture = yield* deps.orchestrator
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
        const storedEvents = yield* deps.threadDispatch.withLock(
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
          yield* deps
            .dispatch({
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
            })
            .pipe(Effect.ignoreCause({ log: true }));
          return yield* reject(reason);
        }

        pendingProjectChangeApprovals.set(command.requestId, {
          ...pending,
          toProjectTitle: validated.success.projectTitle,
          toWorkspaceRoot: validated.success.workspaceRoot,
          status: "approved",
        });

        yield* deps
          .dispatch({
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
          })
          .pipe(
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
          (yield* deps.orchestrator.getThreadEventSequence(command.threadId));
        const result: Orchestrator.OrchestratorV2DispatchResult = { sequence, storedEvents };
        projectChangeResponseReceipts.set(command.commandId, result);
        return result;
      },
      (effect, command) => projectChangeLocks.withLock(command.threadId, effect),
    );

    return {
      setThreadProject,
      requestProjectChangeApproval,
      respondToProjectChangeApproval,
    };
  },
);
