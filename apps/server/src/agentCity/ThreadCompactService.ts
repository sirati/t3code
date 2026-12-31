import {
  AgentCityError,
  type ForkLoopRunInput,
  type ForkLoopRunResult,
  type ThreadCompactInput,
  type ThreadCompactResult,
  type ThreadForkHandoffInput,
  type ThreadForkHandoffResult,
} from "@t3tools/contracts/agentCity";
import {
  CommandId,
  ContextTransferId,
  MessageId,
  type RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { IDLE_COMPACTION_TEXT } from "@t3tools/contracts/orchestrationV2";
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Hex from "effect/encoding/Hex";

import { resolveDriverKind } from "../orchestration-v2/forkHelpers.ts";
import * as SideChatCacheForkService from "../orchestration-v2/SideChatCacheForkService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import { buildForkHandoffPrelude, DEFAULT_FORK_COMPACT_INSTRUCTIONS } from "./AgentCityPresets.ts";
import * as ForkSendService from "./ForkSendService.ts";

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
  const cachePreservingFork = Option.getOrUndefined(
    yield* Effect.serviceOption(SideChatCacheForkService.SideChatCacheForkService),
  );
  const workspaceProfiles = Option.getOrUndefined(
    yield* Effect.serviceOption(WorkspaceProfileService.WorkspaceProfileService),
  );
  const pinStore = Option.getOrUndefined(yield* Effect.serviceOption(CliproxyAccountPinStore));

  const nextToken = (prefix: string) =>
    random.randomBytes(8).pipe(Effect.map((bytes) => `${prefix}:${Hex.encode(bytes)}`));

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
        timeoutMs: input.timeoutMs ?? ForkSendService.FORK_TURN_WAIT_TIMEOUT_MS,
      })
      .pipe(Effect.mapError(mapError("internal", "Failed while waiting for thread turn")));
    const finalRun = waited.run ?? sent.run;
    const reply =
      finalRun.status === "completed"
        ? yield* ForkSendService.readRunAssistantReply(threads, input.threadId, finalRun)
        : "";
    return {
      run: finalRun,
      reply,
      output: finalRun.output?.value,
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
    const driver = yield* resolveDriverKind(Option.some(providers), shell.providerInstanceId);

    if (!instructions) {
      const result = yield* sendAndWait({
        threadId: input.threadId,
        text: IDLE_COMPACTION_TEXT,
        timeoutMs: ForkSendService.FORK_REFLECTION_WAIT_TIMEOUT_MS,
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
        timeoutMs: ForkSendService.FORK_REFLECTION_WAIT_TIMEOUT_MS,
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
      timeoutMs: ForkSendService.FORK_REFLECTION_WAIT_TIMEOUT_MS,
      waitForCompletion: true,
    });

    const compactResult = yield* sendAndWait({
      threadId: input.threadId,
      text: IDLE_COMPACTION_TEXT,
      timeoutMs: ForkSendService.FORK_REFLECTION_WAIT_TIMEOUT_MS,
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
        timeoutMs: ForkSendService.FORK_REFLECTION_WAIT_TIMEOUT_MS,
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
    if (cachePreservingFork !== undefined) {
      const forkResult = yield* cachePreservingFork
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

  const runForkLoop: ThreadCompactServiceShape["runForkLoop"] = (input) =>
    ForkSendService.runForkLoop({ threads, cachePreservingFork, pinStore, nextToken }, input);

  return ThreadCompactService.of({
    compactThread,
    forkWithHandoff,
    runForkLoop,
  });
});

export const layer = Layer.effect(ThreadCompactService, make);
