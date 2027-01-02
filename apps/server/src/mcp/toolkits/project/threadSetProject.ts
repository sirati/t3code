import {
  ProjectId,
  ProviderSessionId,
  RuntimeRequestId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import {
  OrchestratorMcpClientRequestId,
  OrchestratorMcpFailure,
} from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import { ThreadProjectChangeError } from "../../../orchestration-v2/ThreadProjectChange.ts";
import * as ManagedProjectFolders from "../../../project/ManagedProjectFolders.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { newCommandId, readCaller } from "../../threadAccess.ts";

const ThreadSetProjectResult = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("changed"),
    threadId: ThreadId,
    previousProjectId: ProjectId,
    projectId: ProjectId,
    projectTitle: Schema.String,
    cwd: Schema.String,
    worktreePath: Schema.NullOr(Schema.String),
    changed: Schema.Boolean,
    note: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("awaiting_user_approval"),
    requestId: RuntimeRequestId,
    threadId: ThreadId,
    previousProjectId: ProjectId,
    previousProjectTitle: Schema.String,
    projectId: ProjectId,
    projectTitle: Schema.String,
    message: Schema.String,
  }),
  Schema.Struct({
    status: Schema.Literal("declined"),
    requestId: RuntimeRequestId,
    threadId: ThreadId,
    previousProjectId: ProjectId,
    projectId: ProjectId,
    projectTitle: Schema.String,
    message: Schema.String,
  }),
]);

export const ThreadSetProjectTool = Tool.make("t3_thread_set_project", {
  description:
    'Move THIS thread to another project (for example right after `t3_project_create`). Runs immediately without user permission when this thread is in the built-in "No project" scratch project, clearing its scratch folder so `delegate_task` and `t3_worktree_handoff` use the new project. When already in a real project, creates an async approval request (`awaiting_user_approval`) and wakes this thread once the user clicks Allow or Disallow.',
  parameters: Schema.Struct({
    projectId: ProjectId.annotate({
      description: "Target project ID (from `t3_project_create` or `t3_project_list`).",
    }),
    threadId: Schema.optional(
      ThreadId.annotate({
        description:
          "Optional. Must match this thread's own ID if passed; moving another thread is refused.",
      }),
    ),
    reason: Schema.optional(
      TrimmedNonEmptyString.check(Schema.isMaxLength(400)).annotate({
        description:
          "Short reason shown to the user when approval is required (already in a real project).",
      }),
    ),
    continuationPrompt: Schema.optional(
      TrimmedNonEmptyString.check(Schema.isMaxLength(4000)).annotate({
        description:
          "Optional follow-up prompt delivered in the new project after moving or after user approval.",
      }),
    ),
    clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
  }),
  success: ThreadSetProjectResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ProjectService.ProjectService,
    ServerSettings.ServerSettingsService,
    SecureRandom.SecureRandom,
    ManagedProjectFolders.ManagedProjectFolders,
    FileSystem.FileSystem,
  ],
})
  .annotate(Tool.Title, "Change thread project")
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const threadSetProjectHandler = McpToolAccess.actsAsCaller(
  (input: Tool.Parameters<typeof ThreadSetProjectTool>, activeRunId) =>
    Effect.gen(function* () {
      const { scope, threads, caller } = yield* readCaller();
      if (scope.thread === undefined || caller === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "thread_credential_required",
          message:
            "t3_thread_set_project acts as the calling T3 thread, so it needs an agent running inside T3 Code.",
        });
      }
      if (input.threadId !== undefined && input.threadId !== caller.id) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message:
            "t3_thread_set_project can only change the calling thread's own project, not another thread.",
        });
      }
      if (scope.thread.subagent === true || caller.lineage.relationshipToParent === "subagent") {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Subagent threads cannot change projects.",
        });
      }
      if (caller.lineage.sideChat) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Side chats cannot change projects.",
        });
      }
      if (
        caller.handoff?.state === "pending" ||
        caller.handoff?.state === "departing" ||
        caller.handoff?.state === "departed"
      ) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "This thread cannot change projects while a machine handoff is active.",
        });
      }

      const projects = yield* ProjectService.ProjectService;
      const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
      const fileSystem = yield* FileSystem.FileSystem;
      const scheduledTasks = yield* Effect.serviceOption(ScheduledTaskService.ScheduledTaskService);

      const validateTargetProject = Effect.fn("project.validateTargetProject")(function* () {
        const target = yield* projects.getById(input.projectId).pipe(
          Effect.mapError(
            (cause) =>
              new ThreadProjectChangeError({
                code: "orchestration_error",
                reason: "Could not read the target project.",
                cause,
              }),
          ),
        );
        if (Option.isNone(target) || target.value.archivedAt != null) {
          return yield* new ThreadProjectChangeError({
            code: "invalid_request",
            reason: "The target project was not found or is unavailable.",
          });
        }
        if (yield* folders.isScratchProject(target.value.id)) {
          return yield* new ThreadProjectChangeError({
            code: "invalid_request",
            reason: 'Cannot move a thread into the built-in "No project" scratch project via MCP.',
          });
        }
        const directoryExists = yield* fileSystem.stat(target.value.workspaceRoot).pipe(
          Effect.map((stat) => stat.type === "Directory"),
          Effect.orElseSucceed(() => false),
        );
        if (!directoryExists) {
          return yield* new ThreadProjectChangeError({
            code: "invalid_request",
            reason: `The destination directory is unavailable: ${target.value.workspaceRoot}`,
          });
        }
        return {
          projectId: target.value.id,
          projectTitle: target.value.title,
          workspaceRoot: target.value.workspaceRoot,
        };
      });

      const target = yield* validateTargetProject().pipe(
        Effect.mapError(
          (error) => new OrchestratorMcpFailure({ code: error.code, message: error.message }),
        ),
      );

      if (caller.projectId === target.projectId) {
        return {
          status: "changed" as const,
          threadId: caller.id,
          previousProjectId: caller.projectId,
          projectId: target.projectId,
          projectTitle: target.projectTitle,
          cwd: caller.worktreePath ?? target.workspaceRoot,
          worktreePath: caller.worktreePath,
          changed: false,
          note: `This thread is already in project "${target.projectTitle}".`,
        };
      }

      const moveScheduledTasks = Option.isNone(scheduledTasks)
        ? undefined
        : () =>
            scheduledTasks.value
              .moveThreadTasks({ threadIds: [caller.id], projectId: target.projectId })
              .pipe(Effect.ignoreCause({ log: true }));

      const currentProject = yield* projects
        .getById(caller.projectId)
        .pipe(Effect.orElseSucceed(() => Option.none()));
      const fromWorkspaceRoot =
        caller.worktreePath ?? Option.getOrUndefined(currentProject)?.workspaceRoot;
      const fromScratch = yield* folders.isScratchProject(caller.projectId);
      if (fromScratch) {
        const moved = yield* threads
          .setThreadProject({
            commandId: yield* newCommandId(),
            threadId: caller.id,
            expectedProjectId: caller.projectId,
            expectedWorktreePath: caller.worktreePath,
            ...(fromWorkspaceRoot === undefined
              ? {}
              : { expectedWorkspaceRoot: fromWorkspaceRoot }),
            targetProjectId: target.projectId,
            targetProjectTitle: target.projectTitle,
            targetWorkspaceRoot: target.workspaceRoot,
            allowActiveRunId: activeRunId,
            ...(input.continuationPrompt === undefined
              ? {}
              : { continuationPrompt: input.continuationPrompt }),
            ...(moveScheduledTasks === undefined ? {} : { onMoved: moveScheduledTasks }),
          })
          .pipe(
            Effect.mapError(
              (error) => new OrchestratorMcpFailure({ code: error.code, message: error.message }),
            ),
          );
        return {
          status: "changed" as const,
          threadId: moved.threadId,
          previousProjectId: moved.previousProjectId,
          projectId: moved.projectId,
          projectTitle: moved.projectTitle,
          cwd: moved.cwd,
          worktreePath: moved.worktreePath,
          changed: moved.changed,
          note: moved.sessionReattachPending
            ? `Thread moved from "No project" to "${moved.projectTitle}" (${moved.cwd}). Subsequent delegate_task and t3_worktree_handoff calls now use this project immediately; the provider session will reattach in ${moved.cwd} on the next turn.`
            : `Thread moved from "No project" to "${moved.projectTitle}" (${moved.cwd}). Subsequent delegate_task and t3_worktree_handoff calls now use this project.`,
        };
      }

      const fromProjectTitle = Option.isSome(currentProject)
        ? currentProject.value.title
        : caller.projectId;

      return yield* threads
        .requestProjectChangeApproval({
          threadId: caller.id,
          providerSessionId: ProviderSessionId.make(scope.thread.providerSessionId),
          requestNamespace: scope.requestNamespace,
          ...(input.clientRequestId === undefined
            ? {}
            : { clientRequestId: input.clientRequestId }),
          activeRunId,
          fromProjectId: caller.projectId,
          fromProjectTitle,
          ...(fromWorkspaceRoot === undefined ? {} : { fromWorkspaceRoot }),
          expectedWorktreePath: caller.worktreePath,
          toProjectId: target.projectId,
          toProjectTitle: target.projectTitle,
          toWorkspaceRoot: target.workspaceRoot,
          ...(input.reason === undefined ? {} : { reason: input.reason }),
          ...(input.continuationPrompt === undefined
            ? {}
            : { continuationPrompt: input.continuationPrompt }),
          validateTarget: validateTargetProject,
          ...(moveScheduledTasks === undefined ? {} : { onApproved: moveScheduledTasks }),
        })
        .pipe(
          Effect.mapError(
            (error) => new OrchestratorMcpFailure({ code: error.code, message: error.message }),
          ),
        );
    }),
);
