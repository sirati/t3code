import {
  AgentCityError,
  ForkLoopReflectionOutput,
  type ForkLoopRunInput,
  type ForkLoopRunResult,
} from "@t3tools/contracts/agentCity";
import {
  CommandId,
  MessageId,
  type ProjectId,
  type RunAttemptId,
  type RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import {
  FORK_SEND_THREAD_ID_PREFIX,
  OrchestratorMcpFailure,
  type OrchestratorMcpThreadSendInput,
  type OrchestratorMcpThreadSendResult,
} from "@t3tools/contracts/orchestratorMcp";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  SUBAGENT_RESULT_TURN_ITEM_TYPES,
  subagentResultForRun,
} from "@t3tools/provider-core/server/subagentProjection";
import type * as KeyedLock from "@t3tools/shared/KeyedLock";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import { settleEphemeralFork } from "../orchestration-v2/forkHelpers.ts";
import type * as SideChatCacheForkService from "../orchestration-v2/SideChatCacheForkService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { userFacingDispatchErrorMessage } from "../orchestration-v2/UserFacingErrors.ts";
import type { CliproxyAccountPinStoreShape } from "../provider/antigravityAuthSupport.ts";
import { withoutParentSpan } from "../serverActivation.ts";
import { type McpInvocationScope, threadLinkFor } from "../mcp/McpInvocationContext.ts";
import { buildForkSendPrompt, DEFAULT_FORK_SEND_REFLECTION_PROMPT } from "./AgentCityPresets.ts";

export const FORK_TURN_WAIT_TIMEOUT_MS = Duration.toMillis(Duration.minutes(15));
export const FORK_REFLECTION_WAIT_TIMEOUT_MS = Duration.toMillis(Duration.minutes(10));

const REFLECTION_OUTPUT_JSON_SCHEMA: Readonly<Record<string, Schema.Json>> = {
  type: "object",
  additionalProperties: false,
  required: ["hasNewInfo"],
  properties: {
    hasNewInfo: {
      type: "boolean",
      description:
        "True ONLY when there is brief, genuinely new durable information required to do this task better in future runs. False when everything is working fine or nothing new needs to be noted.",
    },
    note: {
      type: "string",
      description:
        "Ultra-brief durable note to append to the pre-fork base context. Must NOT be a diary or action log, and must NOT add new hard rules or targets.",
    },
  },
};

const decodeReflection = Schema.decodeUnknownOption(ForkLoopReflectionOutput);

function parseForkLoopReflection(
  output: unknown,
  reply: string,
): { readonly hasNewInfo: boolean; readonly appendedNote: string | null } {
  const parsedStructured = decodeReflection(output);
  if (parsedStructured._tag === "Some") {
    const candidate = parsedStructured.value.note?.trim() ?? "";
    if (parsedStructured.value.hasNewInfo && candidate.length > 0) {
      return { hasNewInfo: true, appendedNote: candidate };
    }
    return { hasNewInfo: false, appendedNote: null };
  }

  // Fallback if the provider answered in plain text instead of calling t3_submit_output.
  const trimmed = reply.trim();
  const looksNegative =
    trimmed.length === 0 || /^(?:no\b|nothing new\b|none\b|no new information\b)/i.test(trimmed);
  if (!looksNegative) {
    return { hasNewInfo: true, appendedNote: trimmed };
  }
  return { hasNewInfo: false, appendedNote: null };
}

function buildDurableTaskNoteMessage(note: string): string {
  return ["[Durable Task Note: added after a forked run; reply only with OK]", note].join("\n");
}

export const readRunAssistantReply = Effect.fn("ForkSendService.readRunAssistantReply")(function* (
  threads: Pick<ThreadManagement.ThreadManagementService["Service"], "getThreadRecords">,
  threadId: ThreadId,
  run: { readonly id: RunId; readonly activeAttemptId: RunAttemptId | null },
) {
  const records = yield* threads
    .getThreadRecords(threadId, ["messages", "turnItems", "providerTurns"], {
      messageRoles: ["assistant"],
      messageRunIds: [run.id],
      turnItemRunId: run.id,
      turnItemTypes: SUBAGENT_RESULT_TURN_ITEM_TYPES,
      providerTurnAttemptIds: run.activeAttemptId === null ? [] : [run.activeAttemptId],
    })
    .pipe(Effect.orElseSucceed(() => undefined));
  if (records === undefined) return "";
  return subagentResultForRun(records, run as never).text;
});

const mapCityError =
  (code: NonNullable<AgentCityError["code"]>, prefix: string) => (error: unknown) =>
    new AgentCityError({
      code,
      message: `${prefix}: ${error instanceof Error ? error.message : String(error)}`,
    });

const mcpFailure = (code: OrchestratorMcpFailure["code"], message: string) =>
  new OrchestratorMcpFailure({ code, message });

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** Wait for the hidden fork task turn, run structured reflection, rejoin only if `hasNewInfo`, and settle the fork. */
const runForkReflectionAndRejoin = Effect.fn("ForkSendService.runForkReflectionAndRejoin")(
  function* (params: {
    readonly threads: ThreadManagement.ThreadManagementService["Service"];
    readonly pinStore?: CliproxyAccountPinStoreShape | undefined;
    readonly projectId: ProjectId;
    readonly targetThreadId: ThreadId;
    readonly forkThreadId: ThreadId;
    readonly initialRunId: RunId;
    readonly cleanupPrefix: string;
    readonly reflectionPrompt?: string | undefined;
    readonly untilDelegatedWorkSettled?: boolean | undefined;
    readonly waitForRejoin?: boolean | undefined;
    readonly stopReason: string;
    readonly logTag?: string | undefined;
  }) {
    let shouldStopOnCleanup = true;
    return yield* Effect.gen(function* () {
      const taskWaited = yield* params.threads.waitForThread({
        projectId: params.projectId,
        threadId: params.forkThreadId,
        runId: params.initialRunId,
        timeoutMs: FORK_TURN_WAIT_TIMEOUT_MS,
        ...(params.untilDelegatedWorkSettled === true ? { untilDelegatedWorkSettled: true } : {}),
      });
      const taskRun = taskWaited.run;
      if (taskWaited.timedOut || taskRun === null || taskRun.status !== "completed") {
        shouldStopOnCleanup =
          taskWaited.timedOut ||
          (taskRun !== null && !ThreadManagement.isTerminalRunStatus(taskRun.status));
        if (params.logTag !== undefined) {
          yield* Effect.logWarning(`${params.logTag}.task-did-not-complete`, {
            targetThreadId: params.targetThreadId,
            forkThreadId: params.forkThreadId,
            runId: params.initialRunId,
            timedOut: taskWaited.timedOut,
            status: taskRun?.status ?? null,
          });
        }
        return {
          taskReply: "",
          hasNewInfo: false,
          appendedNote: null as string | null,
        };
      }

      const taskReply = yield* readRunAssistantReply(params.threads, params.forkThreadId, taskRun);

      const reflectionPrompt =
        params.reflectionPrompt?.trim() || DEFAULT_FORK_SEND_REFLECTION_PROMPT;
      const reflectionSent = yield* params.threads.sendToThread({
        projectId: params.projectId,
        commandId: CommandId.make(`${params.cleanupPrefix}:reflect`),
        threadId: params.forkThreadId,
        messageId: MessageId.make(`${params.cleanupPrefix}:reflect-msg`),
        text: reflectionPrompt,
        attachments: [],
        mode: "queue",
        outputSchema: REFLECTION_OUTPUT_JSON_SCHEMA,
        createdBy: "system",
        creationSource: "server",
      });
      const reflectionWaited = yield* params.threads.waitForThread({
        projectId: params.projectId,
        threadId: params.forkThreadId,
        runId: reflectionSent.run.id,
        timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
      });
      const reflectionRun = reflectionWaited.run ?? reflectionSent.run;
      shouldStopOnCleanup =
        reflectionWaited.timedOut || !ThreadManagement.isTerminalRunStatus(reflectionRun.status);
      if (reflectionWaited.timedOut || reflectionRun.status !== "completed") {
        if (params.logTag !== undefined) {
          yield* Effect.logWarning(`${params.logTag}.reflection-did-not-complete`, {
            targetThreadId: params.targetThreadId,
            forkThreadId: params.forkThreadId,
            runId: reflectionRun.id,
            timedOut: reflectionWaited.timedOut,
            status: reflectionRun.status,
          });
        }
        return {
          taskReply,
          hasNewInfo: false,
          appendedNote: null as string | null,
        };
      }

      const reflectionReply = yield* readRunAssistantReply(
        params.threads,
        params.forkThreadId,
        reflectionRun,
      );
      const { hasNewInfo, appendedNote } = parseForkLoopReflection(
        reflectionRun.output?.value,
        reflectionReply,
      );

      if (hasNewInfo && appendedNote !== null) {
        const latestTarget = yield* params.threads
          .getThreadShell(params.targetThreadId)
          .pipe(Effect.orElseSucceed(() => null));
        if (
          latestTarget !== null &&
          latestTarget.deletedAt == null &&
          latestTarget.archivedAt == null
        ) {
          const rejoinSent = yield* params.threads.sendToThread({
            projectId: latestTarget.projectId,
            commandId: CommandId.make(`${params.cleanupPrefix}:rejoin`),
            threadId: params.targetThreadId,
            messageId: MessageId.make(`${params.cleanupPrefix}:rejoin-msg`),
            text: buildDurableTaskNoteMessage(appendedNote),
            attachments: [],
            mode: "queue",
            createdBy: "system",
            creationSource: "server",
          });
          if (params.waitForRejoin === true) {
            yield* params.threads.waitForThread({
              projectId: latestTarget.projectId,
              threadId: params.targetThreadId,
              runId: rejoinSent.run.id,
              timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
            });
          }
        }
      }

      return { taskReply, hasNewInfo, appendedNote };
    }).pipe(
      Effect.ensuring(
        Effect.uninterruptible(
          Effect.suspend(() =>
            settleEphemeralFork({
              dispatch: params.threads.dispatch,
              pinStore: params.pinStore,
              forkThreadId: params.forkThreadId,
              commandPrefix: params.cleanupPrefix,
              stopIfActive: shouldStopOnCleanup,
              stopReason: params.stopReason,
            }),
          ),
        ),
      ),
    );
  },
);

export const runForkLoop = Effect.fn("ForkSendService.runForkLoop")(function* (
  deps: {
    readonly threads: ThreadManagement.ThreadManagementService["Service"];
    readonly cachePreservingFork?:
      | SideChatCacheForkService.SideChatCacheForkServiceShape
      | undefined;
    readonly pinStore?: CliproxyAccountPinStoreShape | undefined;
    readonly nextToken: (prefix: string) => Effect.Effect<string>;
  },
  input: ForkLoopRunInput,
): Effect.fn.Return<ForkLoopRunResult, AgentCityError> {
  const baseShell = yield* deps.threads
    .getThreadShell(input.baseThreadId)
    .pipe(Effect.mapError(mapCityError("not_found", "Could not read fork-loop base thread")));
  if (baseShell === null || baseShell.deletedAt !== null) {
    return yield* new AgentCityError({
      code: "not_found",
      message: `Base thread ${input.baseThreadId} was not found.`,
    });
  }

  const forkCommandId = CommandId.make(yield* deps.nextToken("agent-city:fork-loop"));
  const forkThreadId = ThreadId.make(`${forkCommandId}:fork`);
  const loopTitle = input.title ?? `${baseShell.title} (run)`;
  const trimmedLoopTitle = loopTitle.trim();
  let initialRunId: RunId | null = null;
  let modelConfiguredByFork = false;

  if (deps.cachePreservingFork !== undefined) {
    const forkResult = yield* deps.cachePreservingFork
      .forkPreservingCache({
        threadId: input.baseThreadId,
        targetThreadId: forkThreadId,
        forkCommandId,
        forkKind: "compact_loop",
        asSubagent: true,
        ...(trimmedLoopTitle.length > 0
          ? { title: TrimmedNonEmptyString.make(trimmedLoopTitle) }
          : {}),
        ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
        initialPrompt: input.taskPrompt,
        ...(input.busyForkStrategy === undefined
          ? {}
          : { busyForkStrategy: input.busyForkStrategy }),
        ...(input.busyForkPolicy === undefined ? {} : { busyForkPolicy: input.busyForkPolicy }),
        createdBy: "system",
        creationSource: "server",
      })
      .pipe(
        Effect.mapError(mapCityError("fork_failed", "Could not fork base thread for loop run")),
      );
    initialRunId = forkResult.initialRunId;
    modelConfiguredByFork = input.modelSelection !== undefined;
  } else {
    yield* deps.threads
      .dispatch({
        type: "thread.fork",
        commandId: forkCommandId,
        sourceThreadId: input.baseThreadId,
        targetThreadId: forkThreadId,
        sourcePoint: { type: "latest_stable" },
        title: loopTitle,
        asSubagent: true,
        createdBy: "system",
        creationSource: "server",
      })
      .pipe(
        Effect.mapError(mapCityError("fork_failed", "Could not fork base thread for loop run")),
      );
  }

  if (!modelConfiguredByFork && input.modelSelection !== undefined) {
    const modelSelection: ModelSelection = input.modelSelection;
    const providerInstanceId: ProviderInstanceId = baseShell.providerInstanceId;
    yield* deps.threads
      .dispatch({
        type: modelSelectionCommandType(providerInstanceId, modelSelection),
        commandId: CommandId.make(yield* deps.nextToken("agent-city:model")),
        threadId: forkThreadId,
        modelSelection,
      })
      .pipe(
        Effect.tapError(() =>
          settleEphemeralFork({
            dispatch: deps.threads.dispatch,
            pinStore: deps.pinStore,
            forkThreadId,
            commandPrefix: `${forkCommandId}:rollback`,
          }),
        ),
        Effect.mapError(mapCityError("fork_failed", "Could not set model on forked thread")),
      );
  }

  if (initialRunId === null) {
    const sent = yield* deps.threads
      .sendToThread({
        projectId: baseShell.projectId,
        commandId: CommandId.make(yield* deps.nextToken("agent-city:msg")),
        threadId: forkThreadId,
        messageId: MessageId.make(yield* deps.nextToken("agent-city:msg")),
        text: input.taskPrompt,
        attachments: [],
        mode: "queue",
        createdBy: "system",
        creationSource: "server",
      })
      .pipe(
        Effect.tapError(() =>
          settleEphemeralFork({
            dispatch: deps.threads.dispatch,
            pinStore: deps.pinStore,
            forkThreadId,
            commandPrefix: `${forkCommandId}:rollback`,
          }),
        ),
        Effect.mapError(mapCityError("internal", "Could not dispatch message to thread")),
      );
    initialRunId = sent.run.id;
  }

  const outcome = yield* runForkReflectionAndRejoin({
    threads: deps.threads,
    pinStore: deps.pinStore,
    projectId: baseShell.projectId,
    targetThreadId: input.baseThreadId,
    forkThreadId,
    initialRunId,
    cleanupPrefix: forkCommandId,
    reflectionPrompt: input.reflectionPrompt,
    waitForRejoin: true,
    stopReason: "Fork-loop run ended.",
  }).pipe(Effect.mapError(mapCityError("internal", "Fork-loop execution failed")));

  return {
    baseThreadId: input.baseThreadId,
    forkThreadId,
    taskReply: outcome.taskReply,
    hasNewInfo: outcome.hasNewInfo,
    appendedNote: outcome.appendedNote,
  };
});

export interface SendToThreadForkDeps {
  readonly threadManagement: ThreadManagement.ThreadManagementService["Service"];
  readonly cachePreservingFork?: SideChatCacheForkService.SideChatCacheForkServiceShape | undefined;
  readonly pinStore?: CliproxyAccountPinStoreShape | undefined;
  readonly forkSendLocks: KeyedLock.KeyedLock<ThreadId>;
  readonly serviceScope: Scope.Scope;
  readonly requestKey: (clientRequestId: string | undefined) => Effect.Effect<string>;
  readonly stablePart: (value: string) => string;
  readonly stableCommandId: (input: {
    readonly scope: McpInvocationScope;
    readonly requestKey: string;
    readonly operation: string;
  }) => CommandId;
  readonly stableOperationMessageId: (input: {
    readonly scope: McpInvocationScope;
    readonly requestKey: string;
    readonly operation: string;
  }) => MessageId;
  readonly isThreadManagementError: (error: unknown) => boolean;
  readonly threadManagementFailure: (error: unknown) => OrchestratorMcpFailure;
}

export const sendToThreadFork = Effect.fn("ForkSendService.sendToThreadFork")(function* (
  deps: SendToThreadForkDeps,
  scope: McpInvocationScope,
  input: OrchestratorMcpThreadSendInput,
  parent: Pick<OrchestrationV2ThreadProjection, "thread"> | undefined,
  target: Pick<OrchestrationV2ThreadProjection, "thread">,
): Effect.fn.Return<OrchestratorMcpThreadSendResult, OrchestratorMcpFailure> {
  if (target.thread.lineage.sideChat === true) {
    return yield* mcpFailure(
      "thread_not_sendable",
      `Thread ${input.threadId} is a side chat and cannot receive messages with mode: "fork".`,
    );
  }
  if (target.thread.archivedAt !== null) {
    return yield* mcpFailure(
      "thread_not_sendable",
      `Thread ${input.threadId} is archived and cannot receive messages.`,
    );
  }
  if (input.freshContext === true) {
    return yield* mcpFailure(
      "invalid_request",
      'mode: "fork" preserves the target thread\'s context and cannot be combined with freshContext: true.',
    );
  }

  const key = yield* deps.requestKey(input.clientRequestId);
  const forkThreadId = ThreadId.make(
    `${FORK_SEND_THREAD_ID_PREFIX}${deps.stablePart(scope.requestNamespace)}:${deps.stablePart(key)}`,
  );
  const forkCommandId = deps.stableCommandId({
    scope,
    requestKey: key,
    operation: "thread-send-fork",
  });
  const messageCommandId = deps.stableCommandId({
    scope,
    requestKey: key,
    operation: "thread-send",
  });
  const messageId = deps.stableOperationMessageId({
    scope,
    requestKey: key,
    operation: "thread-send",
  });
  const targetLink = threadLinkFor(scope, input.threadId, target.thread.title);
  const senderLink =
    parent !== undefined
      ? threadLinkFor(scope, parent.thread.id, parent.thread.title)
      : scope.client?.senderThread !== undefined
        ? formatThreadLink(
            {
              environmentId: scope.client.senderThread.environmentId,
              threadId: scope.client.senderThread.threadId,
            },
            scope.client.senderThread.title,
          )
        : undefined;
  const framedMessage = buildForkSendPrompt({
    targetThreadLink: targetLink,
    senderLink,
    message: input.message,
  });
  const senderTitle =
    parent?.thread.title.trim() ||
    scope.client?.senderThread?.title.trim() ||
    target.thread.title.trim();
  const forkTitle = `[Task] ${senderTitle}`.trim();

  return yield* deps.forkSendLocks.withLock(
    forkThreadId,
    Effect.gen(function* () {
      const existingFork = yield* deps.threadManagement
        .getThreadShell(forkThreadId)
        .pipe(Effect.mapError(deps.threadManagementFailure));
      if (existingFork !== null && existingFork.deletedAt === null) {
        if (existingFork.lineage.parentThreadId !== input.threadId) {
          return yield* mcpFailure(
            "invalid_request",
            `clientRequestId ${input.clientRequestId} was already used for a different thread, so this message was not sent. Use a new clientRequestId.`,
          );
        }
        const existingRecords = yield* deps.threadManagement
          .getThreadRecords(forkThreadId, ["messages", "runs"], {
            messageIds: [messageId],
            runForMessageId: messageId,
          })
          .pipe(Effect.mapError(deps.threadManagementFailure));
        const existingMessage = existingRecords.messages.find((msg) => msg.id === messageId);
        if (existingMessage !== undefined && existingMessage.text !== framedMessage) {
          return yield* mcpFailure(
            "invalid_request",
            `clientRequestId ${input.clientRequestId} was already used for a different message, so this message was not sent. Use a new clientRequestId.`,
          );
        }
        const existingRun =
          existingMessage?.runId == null
            ? existingRecords.runs[0]
            : existingRecords.runs.find((run) => run.id === existingMessage.runId);
        if (existingRun !== undefined) {
          return {
            threadId: input.threadId,
            link: targetLink,
            forkThreadId,
            forkLink: threadLinkFor(scope, forkThreadId, existingFork.title),
            messageId,
            runId: existingRun.id,
            status: existingRun.status,
            delivery: "forked" as const,
          } satisfies OrchestratorMcpThreadSendResult;
        }
      }

      const targetShell = yield* deps.threadManagement
        .getThreadShell(input.threadId)
        .pipe(Effect.orElseSucceed(() => null));
      const hasPendingRequest = targetShell?.pendingRuntimeRequest != null;
      const initialMessage = {
        commandId: messageCommandId,
        messageId,
        text: framedMessage,
        ...(parent === undefined ? {} : { senderThreadId: parent.thread.id }),
        ...(parent === undefined && scope.client?.senderThread !== undefined
          ? { linkedSender: scope.client.senderThread }
          : {}),
        ...(input.outputSchema === undefined ? {} : { outputSchema: input.outputSchema }),
        createdBy: "agent" as const,
        creationSource: "mcp" as const,
      };

      let initialRunId: RunId | null = null;
      let initialRunStatus: OrchestrationV2Run["status"] | undefined;
      let forkCreated = false;

      if (deps.cachePreservingFork !== undefined) {
        const forkOutcome = yield* deps.cachePreservingFork
          .forkPreservingCache({
            threadId: input.threadId,
            targetThreadId: forkThreadId,
            forkCommandId,
            forkKind: "compact_loop",
            title: TrimmedNonEmptyString.make(forkTitle),
            asSubagent: true,
            createdBy: "system",
            creationSource: "server",
            fallbackOnYieldTimeout: true,
            ...(hasPendingRequest
              ? { busyForkStrategy: "last_completed_turn" as const, allowPortableFallback: true }
              : {}),
            initialMessage,
          })
          .pipe(
            Effect.tapError(() =>
              deps.threadManagement.getThreadShell(forkThreadId).pipe(
                Effect.flatMap((shell) =>
                  shell !== null && shell.deletedAt === null
                    ? settleEphemeralFork({
                        dispatch: deps.threadManagement.dispatch,
                        pinStore: deps.pinStore,
                        forkThreadId,
                        commandPrefix: `${forkCommandId}:rollback`,
                      })
                    : Effect.void,
                ),
                Effect.ignore,
              ),
            ),
            Effect.mapError((error) =>
              mcpFailure(
                error.code === "not_found" || error.code === "source_deleted"
                  ? "thread_not_found"
                  : "orchestration_error",
                `Unable to fork thread ${input.threadId}: ${error.message}`,
              ),
            ),
          );
        forkCreated = true;
        initialRunId = forkOutcome.initialRunId;
        initialRunStatus = forkOutcome.initialRunStatus;
      } else {
        yield* deps.threadManagement
          .dispatch({
            type: "thread.fork",
            commandId: forkCommandId,
            sourceThreadId: input.threadId,
            targetThreadId: forkThreadId,
            sourcePoint: { type: "latest_stable" },
            title: forkTitle,
            asSubagent: true,
            createdBy: "system",
            creationSource: "server",
          })
          .pipe(
            Effect.mapError((error) =>
              deps.isThreadManagementError(error)
                ? deps.threadManagementFailure(error)
                : mcpFailure(
                    "orchestration_error",
                    `Unable to fork thread ${input.threadId}: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
                  ),
            ),
          );
        forkCreated = true;
      }

      if (initialRunId === null || initialRunStatus === undefined) {
        const sent = yield* deps.threadManagement
          .sendToThread({
            projectId: target.thread.projectId,
            commandId: initialMessage.commandId,
            threadId: forkThreadId,
            ...(initialMessage.senderThreadId === undefined
              ? {}
              : { senderThreadId: initialMessage.senderThreadId }),
            ...(initialMessage.linkedSender === undefined
              ? {}
              : { linkedSender: initialMessage.linkedSender }),
            messageId: initialMessage.messageId,
            text: initialMessage.text,
            attachments: [],
            mode: "queue",
            ...(initialMessage.outputSchema === undefined
              ? {}
              : { outputSchema: initialMessage.outputSchema }),
            createdBy: initialMessage.createdBy,
            creationSource: initialMessage.creationSource,
          })
          .pipe(
            Effect.tapError(() =>
              forkCreated
                ? settleEphemeralFork({
                    dispatch: deps.threadManagement.dispatch,
                    pinStore: deps.pinStore,
                    forkThreadId,
                    commandPrefix: `${forkCommandId}:rollback`,
                  })
                : Effect.void,
            ),
            Effect.mapError((error) =>
              deps.isThreadManagementError(error)
                ? deps.threadManagementFailure(error)
                : mcpFailure(
                    "orchestration_error",
                    `Unable to send message to forked thread ${forkThreadId}: ${userFacingDispatchErrorMessage(error) ?? errorMessage(error)}`,
                  ),
            ),
          );
        initialRunId = sent.run.id;
        initialRunStatus = sent.run.status;
      }

      yield* withoutParentSpan(
        runForkReflectionAndRejoin({
          threads: deps.threadManagement,
          pinStore: deps.pinStore,
          projectId: target.thread.projectId,
          targetThreadId: input.threadId,
          forkThreadId,
          initialRunId,
          cleanupPrefix: forkCommandId,
          untilDelegatedWorkSettled: true,
          waitForRejoin: false,
          stopReason: "Fork-and-rejoin task ended.",
          logTag: "orchestrator-mcp.fork-send",
        }).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.void
              : Effect.logWarning("orchestrator-mcp.fork-send.background-failed", {
                  targetThreadId: input.threadId,
                  forkThreadId,
                  cause,
                }),
          ),
        ),
      ).pipe(Effect.forkIn(deps.serviceScope));

      return {
        threadId: input.threadId,
        link: targetLink,
        forkThreadId,
        forkLink: threadLinkFor(scope, forkThreadId, forkTitle),
        messageId,
        runId: initialRunId,
        status: initialRunStatus,
        delivery: "forked" as const,
      } satisfies OrchestratorMcpThreadSendResult;
    }),
  );
});
