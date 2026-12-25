import {
  AgentCityError,
  CommandId,
  ContextTransferId,
  ForkLoopReflectionOutput,
  type ForkLoopRunInput,
  type ForkLoopRunResult,
  IDLE_COMPACTION_TEXT,
  MessageId,
  type ModelSelection,
  type ProjectId,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type RunAttemptId,
  type RunId,
  type ThreadCompactInput,
  type ThreadCompactResult,
  type ThreadForkHandoffInput,
  type ThreadForkHandoffResult,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import {
  SUBAGENT_RESULT_TURN_ITEM_TYPES,
  subagentResultForRun,
} from "@t3tools/provider-core/server/subagentProjection";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Hex from "effect/encoding/Hex";

import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import {
  CliproxyAccountPinStore,
  type CliproxyAccountPinStoreShape,
} from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import {
  buildForkHandoffPrelude,
  DEFAULT_FORK_COMPACT_INSTRUCTIONS,
  DEFAULT_FORK_LOOP_REFLECTION_PROMPT,
} from "./AgentCityPresets.ts";
import * as CachePreservingForkService from "./CachePreservingForkService.ts";

export const FORK_TURN_WAIT_TIMEOUT_MS = Duration.toMillis(Duration.minutes(15));
export const FORK_REFLECTION_WAIT_TIMEOUT_MS = Duration.toMillis(Duration.minutes(10));

export const REFLECTION_OUTPUT_JSON_SCHEMA: Readonly<Record<string, Schema.Json>> = {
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

export function parseForkLoopReflection(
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

export function buildDurableTaskNoteMessage(note: string): string {
  return ["[Durable Task Note: added after a forked run; reply only with OK]", note].join("\n");
}

export const settleAndArchiveEphemeralFork = Effect.fn(
  "ThreadCompactService.settleAndArchiveEphemeralFork",
)(function* (input: {
  readonly threads: Pick<ThreadManagement.ThreadManagementService["Service"], "dispatch">;
  readonly pinStore?:
    | Pick<CliproxyAccountPinStoreShape, "clearPinnedAccount" | "forgetThread">
    | undefined;
  readonly forkThreadId: ThreadId;
  readonly commandPrefix: string;
  readonly stopIfActive?: boolean | undefined;
  readonly stopReason?: string | undefined;
}) {
  if (input.pinStore !== undefined) {
    input.pinStore.clearPinnedAccount(input.forkThreadId);
    input.pinStore.forgetThread(input.forkThreadId);
  }
  if (input.stopIfActive === true) {
    yield* input.threads
      .dispatch({
        type: "thread.stop",
        commandId: CommandId.make(`${input.commandPrefix}:stop`),
        threadId: input.forkThreadId,
        reason: input.stopReason ?? "Ephemeral fork run ended.",
      })
      .pipe(Effect.ignore);
  }
  yield* input.threads
    .dispatch({
      type: "thread.settle",
      commandId: CommandId.make(`${input.commandPrefix}:settle`),
      threadId: input.forkThreadId,
    })
    .pipe(Effect.ignore);
  yield* input.threads
    .dispatch({
      type: "thread.archive",
      commandId: CommandId.make(`${input.commandPrefix}:archive`),
      threadId: input.forkThreadId,
    })
    .pipe(Effect.ignore);
});

/** Drivers whose `startTurn` parses `/compact <instructions>` natively. */
export function supportsNativeCompactInstructions(driver: ProviderDriverKind | null): boolean {
  return (
    driver === "claudeAgent" ||
    driver === "pi" ||
    driver === "opencode2" ||
    driver === "antigravity" ||
    driver === "acpRegistry"
  );
}

const mapError = (code: NonNullable<AgentCityError["code"]>, prefix: string) => (error: unknown) =>
  new AgentCityError({
    code,
    message: `${prefix}: ${error instanceof Error ? error.message : String(error)}`,
  });

export interface ThreadCompactServiceShape {
  readonly compactThread: (
    input: ThreadCompactInput,
  ) => Effect.Effect<ThreadCompactResult, AgentCityError>;
  readonly forkWithHandoff: (
    input: ThreadForkHandoffInput,
  ) => Effect.Effect<ThreadForkHandoffResult, AgentCityError>;
  readonly runForkLoop: (
    input: ForkLoopRunInput,
  ) => Effect.Effect<ForkLoopRunResult, AgentCityError>;
}

export class ThreadCompactService extends Context.Service<
  ThreadCompactService,
  ThreadCompactServiceShape
>()("t3/agentCity/ThreadCompactService") {}

const make = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  const random = yield* SecureRandom.SecureRandom;
  const cachePreservingFork = yield* Effect.serviceOption(
    CachePreservingForkService.CachePreservingForkService,
  );
  const workspaceProfiles = Option.getOrUndefined(
    yield* Effect.serviceOption(WorkspaceProfileService.WorkspaceProfileService),
  );
  const pinStore = Option.getOrUndefined(yield* Effect.serviceOption(CliproxyAccountPinStore));

  const nextToken = (prefix: string) =>
    random.randomBytes(8).pipe(Effect.map((bytes) => `${prefix}:${Hex.encode(bytes)}`));

  const resolveDriverKind = Effect.fn("ThreadCompactService.resolveDriverKind")(function* (
    providerInstanceId: ProviderInstanceId,
  ) {
    const list = yield* providers.getProviders;
    const found = list.find((provider) => provider.instanceId === providerInstanceId);
    return found?.driver ?? null;
  });

  const readRunReply = Effect.fn("ThreadCompactService.readRunReply")(function* (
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
      .pipe(Effect.mapError(mapError("internal", "Could not read run reply")));
    return subagentResultForRun(records, run as never).text;
  });

  const sendAndWait = Effect.fn("ThreadCompactService.sendAndWait")(function* (input: {
    readonly threadId: ThreadId;
    readonly text: string;
    readonly outputSchema?: Readonly<Record<string, Schema.Json>> | undefined;
    readonly timeoutMs?: number | undefined;
    readonly waitForCompletion?: boolean | undefined;
  }) {
    const shell = yield* threads
      .getThreadShell(input.threadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read thread")));
    if (shell === null || shell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Thread ${input.threadId} was not found.`,
      });
    }
    const commandId = CommandId.make(yield* nextToken("agent-city:msg"));
    const messageId = MessageId.make(yield* nextToken("agent-city:msg"));
    const sent = yield* threads
      .sendToThread({
        projectId: shell.projectId,
        commandId,
        threadId: input.threadId,
        messageId,
        text: input.text,
        attachments: [],
        mode: "queue",
        ...(input.outputSchema === undefined ? {} : { outputSchema: input.outputSchema }),
        createdBy: "system",
        creationSource: "server",
      })
      .pipe(Effect.mapError(mapError("internal", "Could not dispatch message to thread")));

    if (input.waitForCompletion === false) {
      return { run: sent.run, reply: "", output: undefined as unknown };
    }

    const waited = yield* threads
      .waitForThread({
        projectId: shell.projectId,
        threadId: input.threadId,
        runId: sent.run.id,
        timeoutMs: input.timeoutMs ?? FORK_TURN_WAIT_TIMEOUT_MS,
      })
      .pipe(Effect.mapError(mapError("internal", "Failed while waiting for thread turn")));
    const finalRun = waited.run ?? sent.run;
    const reply =
      finalRun.status === "completed" ? yield* readRunReply(input.threadId, finalRun) : "";
    return {
      run: finalRun,
      reply,
      output: finalRun.output?.value,
    };
  });

  const waitForRun = Effect.fn("ThreadCompactService.waitForRun")(function* (input: {
    readonly projectId: ProjectId;
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly timeoutMs?: number | undefined;
  }) {
    const waited = yield* threads
      .waitForThread({
        projectId: input.projectId,
        threadId: input.threadId,
        runId: input.runId,
        timeoutMs: input.timeoutMs ?? FORK_TURN_WAIT_TIMEOUT_MS,
      })
      .pipe(Effect.mapError(mapError("internal", "Failed while waiting for thread turn")));
    const finalRun = waited.run;
    const reply =
      finalRun !== null && finalRun.status === "completed"
        ? yield* readRunReply(input.threadId, finalRun)
        : "";
    return {
      run: finalRun,
      reply,
      output: finalRun?.output?.value,
    };
  });

  const compactThread = Effect.fn("ThreadCompactService.compactThread")(function* (
    input: ThreadCompactInput,
  ): Effect.fn.Return<ThreadCompactResult, AgentCityError> {
    const shell = yield* threads
      .getThreadShell(input.threadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read thread")));
    if (shell === null || shell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Thread ${input.threadId} was not found.`,
      });
    }

    const instructions = input.instructions?.trim();
    const waitForCompletion = input.waitForCompletion ?? true;
    const driver = yield* resolveDriverKind(shell.providerInstanceId);

    if (!instructions) {
      const result = yield* sendAndWait({
        threadId: input.threadId,
        text: IDLE_COMPACTION_TEXT,
        timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
        waitForCompletion,
      });
      return {
        threadId: input.threadId,
        runId: result.run.id,
        strategy: "native",
        compacted: waitForCompletion ? result.run.status === "completed" : true,
      };
    }

    if (supportsNativeCompactInstructions(driver)) {
      const result = yield* sendAndWait({
        threadId: input.threadId,
        text: `${IDLE_COMPACTION_TEXT} ${instructions}`,
        timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
        waitForCompletion,
      });
      return {
        threadId: input.threadId,
        runId: result.run.id,
        strategy: "native_with_instructions",
        compacted: waitForCompletion ? result.run.status === "completed" : true,
      };
    }

    // For providers whose compact RPC ignores custom instructions (e.g. Codex, Muse, Kiro),
    // first crystallize the preservation checklist in-context, then invoke native `/compact`.
    const focusPrompt = [
      "[Compaction Preparation]",
      "Before compacting this conversation, write a concise, structured preservation summary following these exact focus instructions so the upcoming compaction retains everything critical:",
      instructions,
      "Do not take any side-effecting tool actions; output only the concise preservation summary.",
    ].join("\n\n");

    yield* sendAndWait({
      threadId: input.threadId,
      text: focusPrompt,
      timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
      waitForCompletion: true,
    });

    const compactResult = yield* sendAndWait({
      threadId: input.threadId,
      text: IDLE_COMPACTION_TEXT,
      timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
      waitForCompletion,
    });

    return {
      threadId: input.threadId,
      runId: compactResult.run.id,
      strategy: "guided_then_native",
      compacted: waitForCompletion ? compactResult.run.status === "completed" : true,
    };
  });

  const maybeConfigureModel = Effect.fn("ThreadCompactService.maybeConfigureModel")(function* (
    threadId: ThreadId,
    currentProviderInstanceId: ProviderInstanceId,
    modelSelection: ModelSelection | undefined,
  ) {
    if (modelSelection === undefined) return;
    const commandId = CommandId.make(yield* nextToken("agent-city:model"));
    const type = modelSelectionCommandType(currentProviderInstanceId, modelSelection);
    yield* threads
      .dispatch({
        type,
        commandId,
        threadId,
        modelSelection,
      })
      .pipe(Effect.mapError(mapError("fork_failed", "Could not set model on forked thread")));
  });

  const forkWithHandoff = Effect.fn("ThreadCompactService.forkWithHandoff")(function* (
    input: ThreadForkHandoffInput,
  ): Effect.fn.Return<ThreadForkHandoffResult, AgentCityError> {
    const sourceShell = yield* threads
      .getThreadShell(input.sourceThreadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read source thread")));
    if (sourceShell === null || sourceShell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Source thread ${input.sourceThreadId} was not found.`,
      });
    }

    let derivedPreservationInstructions = input.compactInstructions?.trim() || "";
    if (input.compact && input.askSourceToListPreserved) {
      const targetRole = input.role?.trim() || "implementation";
      const askPrompt = [
        `This thread is about to be forked and compacted for a ${targetRole} agent.`,
        "Write a concise bullet list of what must be preserved during compaction so the new agent knows the environment, exact files, constraints, and where to look immediately.",
        derivedPreservationInstructions
          ? `Additional focus: ${derivedPreservationInstructions}`
          : "",
      ]
        .filter(Boolean)
        .join("\n\n");
      const preserveTurn = yield* sendAndWait({
        threadId: input.sourceThreadId,
        text: askPrompt,
        timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
        waitForCompletion: true,
      });
      if (preserveTurn.reply.trim().length > 0) {
        derivedPreservationInstructions = [
          derivedPreservationInstructions || DEFAULT_FORK_COMPACT_INSTRUCTIONS,
          "Preserve the following checklist from the source agent:",
          preserveTurn.reply.trim(),
        ].join("\n\n");
      }
    }

    const commandId = CommandId.make(yield* nextToken("agent-city:fork"));
    const targetThreadId = ThreadId.make(`${commandId}:fork`);
    const title =
      input.title ??
      (input.role ? `[${input.role}] ${sourceShell.title}` : `${sourceShell.title} fork`);
    const trimmedTitle = title.trim();

    let transferId: ContextTransferId;
    if (Option.isSome(cachePreservingFork)) {
      const forkResult = yield* cachePreservingFork.value
        .forkPreservingCache({
          threadId: input.sourceThreadId,
          targetThreadId,
          forkKind: input.sideChat ? "side_chat" : "fork",
          ...(trimmedTitle.length > 0 ? { title: TrimmedNonEmptyString.make(trimmedTitle) } : {}),
          ...(input.sideChat ? { sideChat: true } : {}),
          ...(input.busyForkStrategy === undefined
            ? {}
            : { busyForkStrategy: input.busyForkStrategy }),
          ...(input.busyForkPolicy === undefined ? {} : { busyForkPolicy: input.busyForkPolicy }),
          createdBy: "system",
          creationSource: "server",
        })
        .pipe(Effect.mapError(mapError("fork_failed", "Could not fork thread")));
      transferId = forkResult.transferId;
    } else {
      const forkDispatch = yield* threads
        .dispatch({
          type: "thread.fork",
          commandId,
          sourceThreadId: input.sourceThreadId,
          targetThreadId,
          sourcePoint: { type: "latest_stable" },
          title,
          ...(input.sideChat ? { sideChat: true } : {}),
          createdBy: "system",
          creationSource: "server",
        })
        .pipe(Effect.mapError(mapError("fork_failed", "Could not fork thread")));

      if (workspaceProfiles !== undefined && input.sideChat !== true) {
        yield* workspaceProfiles
          .inheritThreadWorkspaces({
            sourceThreadId: input.sourceThreadId,
            targetThreadId,
          })
          .pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.interrupt
                : Effect.logWarning("Failed to inherit workspace affinity onto handoff fork", {
                    sourceThreadId: input.sourceThreadId,
                    targetThreadId,
                    cause,
                  }),
            ),
          );
      }

      const transferEvent = forkDispatch.storedEvents.find(
        (stored) => stored.event.type === "context-transfer.created",
      );
      transferId =
        transferEvent?.event.type === "context-transfer.created"
          ? transferEvent.event.payload.id
          : ContextTransferId.make(`${commandId}:transfer`);
    }

    yield* maybeConfigureModel(
      targetThreadId,
      sourceShell.providerInstanceId,
      input.modelSelection,
    );

    let compacted = false;
    let compactRunId: RunId | null = null;
    if (input.compact) {
      const compactRes = yield* compactThread({
        threadId: targetThreadId,
        instructions: derivedPreservationInstructions || DEFAULT_FORK_COMPACT_INSTRUCTIONS,
        waitForCompletion: true,
      });
      compacted = compactRes.compacted;
      compactRunId = compactRes.runId;
    }

    let runId: RunId | null = null;
    const hasHandoffMessage =
      input.prelude !== undefined || input.role !== undefined || input.message !== undefined;
    if (hasHandoffMessage) {
      const prelude =
        input.prelude !== undefined || input.role !== undefined
          ? buildForkHandoffPrelude({
              role: input.role,
              sourceRole: input.sourceRole,
              prelude: input.prelude,
            })
          : "";
      const body = [prelude, input.message?.trim() ?? ""].filter(Boolean).join("\n\n");
      if (body.length > 0) {
        const sent = yield* sendAndWait({
          threadId: targetThreadId,
          text: body,
          waitForCompletion: false,
        });
        runId = sent.run.id;
      }
    }

    return {
      sourceThreadId: input.sourceThreadId,
      targetThreadId,
      transferId,
      compacted,
      compactRunId,
      runId,
    };
  });

  const runForkLoop = Effect.fn("ThreadCompactService.runForkLoop")(function* (
    input: ForkLoopRunInput,
  ): Effect.fn.Return<ForkLoopRunResult, AgentCityError> {
    const baseShell = yield* threads
      .getThreadShell(input.baseThreadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read fork-loop base thread")));
    if (baseShell === null || baseShell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Base thread ${input.baseThreadId} was not found.`,
      });
    }

    // 1. Fork the base thread as a hidden sideChat so execution history never pollutes
    //    the base context or appears in the sidebar/mailbox.
    const forkCommandId = CommandId.make(yield* nextToken("agent-city:fork-loop"));
    const forkThreadId = ThreadId.make(`${forkCommandId}:fork`);
    const loopTitle = input.title ?? `${baseShell.title} (run)`;
    const trimmedLoopTitle = loopTitle.trim();
    let initialRunId: RunId | null = null;
    let modelConfiguredByFork = false;
    if (Option.isSome(cachePreservingFork)) {
      const forkResult = yield* cachePreservingFork.value
        .forkPreservingCache({
          threadId: input.baseThreadId,
          targetThreadId: forkThreadId,
          forkCommandId,
          forkKind: "compact_loop",
          sideChat: true,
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
        .pipe(Effect.mapError(mapError("fork_failed", "Could not fork base thread for loop run")));
      initialRunId = forkResult.initialRunId;
      modelConfiguredByFork = input.modelSelection !== undefined;
    } else {
      yield* threads
        .dispatch({
          type: "thread.fork",
          commandId: forkCommandId,
          sourceThreadId: input.baseThreadId,
          targetThreadId: forkThreadId,
          sourcePoint: { type: "latest_stable" },
          title: loopTitle,
          sideChat: true,
          createdBy: "system",
          creationSource: "server",
        })
        .pipe(Effect.mapError(mapError("fork_failed", "Could not fork base thread for loop run")));
    }

    let shouldStopOnCleanup = true;
    return yield* Effect.gen(function* () {
      if (!modelConfiguredByFork) {
        yield* maybeConfigureModel(
          forkThreadId,
          baseShell.providerInstanceId,
          input.modelSelection,
        );
      }

      // 2. Run (or await) the actual task on the ephemeral hidden worker fork.
      const taskTurn =
        initialRunId !== null
          ? yield* waitForRun({
              projectId: baseShell.projectId,
              threadId: forkThreadId,
              runId: initialRunId,
              timeoutMs: FORK_TURN_WAIT_TIMEOUT_MS,
            })
          : yield* sendAndWait({
              threadId: forkThreadId,
              text: input.taskPrompt,
              timeoutMs: FORK_TURN_WAIT_TIMEOUT_MS,
              waitForCompletion: true,
            });

      // 3. Ask the worker fork if any genuinely new durable information must be preserved.
      const reflectionPrompt =
        input.reflectionPrompt?.trim() || DEFAULT_FORK_LOOP_REFLECTION_PROMPT;
      const reflectionTurn = yield* sendAndWait({
        threadId: forkThreadId,
        text: reflectionPrompt,
        outputSchema: REFLECTION_OUTPUT_JSON_SCHEMA,
        timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
        waitForCompletion: true,
      });

      shouldStopOnCleanup =
        (taskTurn.run !== null && !ThreadManagement.isTerminalRunStatus(taskTurn.run.status)) ||
        !ThreadManagement.isTerminalRunStatus(reflectionTurn.run.status);

      const { hasNewInfo, appendedNote } = parseForkLoopReflection(
        reflectionTurn.output,
        reflectionTurn.reply,
      );

      // 4. Append ONLY when genuinely new durable info was found; otherwise leave base untouched
      //    so prompt cache stays warm and "no action" runs never poison future iterations.
      if (hasNewInfo && appendedNote !== null) {
        yield* sendAndWait({
          threadId: input.baseThreadId,
          text: buildDurableTaskNoteMessage(appendedNote),
          timeoutMs: FORK_REFLECTION_WAIT_TIMEOUT_MS,
          waitForCompletion: true,
        });
      }

      return {
        baseThreadId: input.baseThreadId,
        forkThreadId,
        taskReply: taskTurn.reply,
        hasNewInfo,
        appendedNote,
      };
    }).pipe(
      Effect.ensuring(
        Effect.uninterruptible(
          Effect.suspend(() =>
            settleAndArchiveEphemeralFork({
              threads,
              pinStore,
              forkThreadId,
              commandPrefix: forkCommandId,
              stopIfActive: shouldStopOnCleanup,
              stopReason: "Fork-loop run ended.",
            }),
          ),
        ),
      ),
    );
  });

  return ThreadCompactService.of({
    compactThread,
    forkWithHandoff,
    runForkLoop,
  });
});

export const layer = Layer.effect(ThreadCompactService, make);
