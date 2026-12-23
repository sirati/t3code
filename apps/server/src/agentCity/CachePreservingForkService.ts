import {
  ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
  ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
  CachePreservingForkError,
  CommandId,
  ContextTransferId,
  DEFAULT_ANTIGRAVITY_YIELD_TIMEOUT_MS,
  latestProviderTurnForAttempt,
  MessageId,
  type CachePreservingForkContinueSkipReason,
  type CachePreservingForkInput,
  type CachePreservingForkResult,
  type CachePreservingForkStrategy,
  type ForkKind,
  type OrchestrationV2Actor,
  type OrchestrationV2AppThread,
  type OrchestrationV2ContextSourcePoint,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2CreationSource,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadForkSourcePoint,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Hex from "effect/encoding/Hex";

import { canForkBusySourceNatively, isActiveRun } from "../orchestration-v2/CommandPolicy.ts";
import { isForkableSourceRunStatus } from "../orchestration-v2/ThreadForkService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ForkCacheMonitor from "./ForkCacheMonitor.ts";

const ANTIGRAVITY_DRIVER = "antigravity";
const BUSY_NATIVE_FORK_DRIVERS: ReadonlySet<string> = new Set(["codex", "claudeAgent"]);
const STEER_RETRY_DELAY_MS = 250;
const MAX_STEER_START_RETRIES = 4;

export interface BusyForkDecisionInput {
  readonly driver: ProviderDriverKind | string | null;
  readonly capabilities?: OrchestrationV2ProviderCapabilities | undefined;
  readonly hasNativeTurnBoundary: boolean;
  readonly hasForkableSourceRun: boolean;
}

export type BusyForkExecutionRoute =
  | "direct_native"
  | "antigravity_yield_workaround"
  | "direct_fallback";

/**
 * Routes a busy parent fork: Codex (`thread/fork` + `lastTurnId`) and Claude Code
 * (`forkSession` + `upToMessageId`) fork natively without interrupting the active turn;
 * Antigravity/ACP lacks mid-turn `session/fork` and uses the temporary yield workaround.
 */
export function decideBusyForkExecutionRoute(input: BusyForkDecisionInput): BusyForkExecutionRoute {
  if (input.capabilities !== undefined) {
    if (
      input.capabilities.threads.canForkThread &&
      canForkBusySourceNatively(input.capabilities, input.hasNativeTurnBoundary)
    ) {
      return "direct_native";
    }
    if (input.driver === ANTIGRAVITY_DRIVER) {
      return "antigravity_yield_workaround";
    }
    return "direct_fallback";
  }

  if (input.driver !== null && BUSY_NATIVE_FORK_DRIVERS.has(input.driver)) {
    return "direct_native";
  }
  if (input.driver === ANTIGRAVITY_DRIVER) {
    return "antigravity_yield_workaround";
  }
  return "direct_fallback";
}

function isCancelledBeforeStart(run: OrchestrationV2Run): boolean {
  return run.status === "cancelled" && run.startedAt === null;
}

export function detectMainThreadOverride(input: {
  readonly thread: Pick<
    OrchestrationV2AppThread,
    "deletedAt" | "archivedAt" | "settledAt" | "settledOverride"
  >;
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly messages: ReadonlyArray<Pick<OrchestrationV2ConversationMessage, "id" | "role">>;
  readonly yieldedRun: Pick<OrchestrationV2Run, "id" | "ordinal">;
  readonly yieldMessageId: MessageId;
  readonly baselineUserMessageIds: ReadonlySet<string>;
}): CachePreservingForkContinueSkipReason | null {
  if (
    input.thread.deletedAt !== null ||
    input.thread.archivedAt !== null ||
    input.thread.settledAt !== null ||
    input.thread.settledOverride === "settled"
  ) {
    return "source_thread_closed";
  }

  const hasOverridingRun = input.runs.some(
    (run) =>
      run.id !== input.yieldedRun.id &&
      !isCancelledBeforeStart(run) &&
      (run.status === "queued" || run.ordinal > input.yieldedRun.ordinal),
  );
  if (hasOverridingRun) {
    return "override_message_queued";
  }

  const hasOverridingUserMessage = input.messages.some(
    (message) =>
      message.role === "user" &&
      message.id !== input.yieldMessageId &&
      !input.baselineUserMessageIds.has(message.id),
  );
  if (hasOverridingUserMessage) {
    return "override_steer_received";
  }

  return null;
}

function latestForkableRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
): OrchestrationV2Run | undefined {
  return runs
    .filter((run) => isForkableSourceRunStatus(run.status))
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

function parentContextTokensFromTurn(turn: OrchestrationV2ProviderTurn | undefined): number | null {
  if (turn === undefined) return null;
  if (turn.turnTokenUsage !== undefined && turn.turnTokenUsage.inputTokens !== undefined) {
    return turn.turnTokenUsage.inputTokens;
  }
  if (turn.tokenUsage !== undefined) {
    return turn.tokenUsage.inputTokens ?? turn.tokenUsage.usedTokens;
  }
  return null;
}

function isNoSteerableRunError(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "_tag" in error &&
    (error as { readonly _tag?: unknown })._tag === "ThreadManagementNoSteerableRunError"
  );
}

function errorMessage(error: unknown): string {
  if (error instanceof Error && error.message) return error.message;
  if (
    typeof error === "object" &&
    error !== null &&
    "message" in error &&
    typeof (error as { readonly message?: unknown }).message === "string"
  ) {
    return (error as { readonly message: string }).message;
  }
  return String(error);
}

export interface CachePreservingForkServiceShape {
  /**
   * Forks a thread with soft CLIProxy account affinity, taking direct native fork when idle
   * or on Codex/Claude, and using the temporary yield-to-fork workaround on busy Antigravity.
   */
  readonly forkPreservingCache: (
    input: CachePreservingForkInput,
  ) => Effect.Effect<CachePreservingForkResult, CachePreservingForkError>;
}

export class CachePreservingForkService extends Context.Service<
  CachePreservingForkService,
  CachePreservingForkServiceShape
>()("t3/agentCity/CachePreservingForkService") {}

const make = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const providerRegistry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const forkCacheMonitor = yield* Effect.serviceOption(ForkCacheMonitor.ForkCacheMonitor);
  const pinStore = yield* CliproxyAccountPinStore;
  const random = yield* SecureRandom.SecureRandom;
  const yieldLocks = yield* KeyedLock.make<ThreadId>();

  const nextToken = (prefix: string) =>
    random.randomBytes(8).pipe(Effect.map((bytes) => `${prefix}:${Hex.encode(bytes)}`));

  const resolveDriverKind = Effect.fn("CachePreservingForkService.resolveDriverKind")(function* (
    providerInstanceId: ProviderInstanceId,
    fallbackDriver: ProviderDriverKind | undefined,
  ) {
    if (Option.isSome(providerRegistry)) {
      const list = yield* providerRegistry.value.getProviders.pipe(Effect.orElseSucceed(() => []));
      const found = list.find((provider) => provider.instanceId === providerInstanceId);
      if (found !== undefined) return found.driver;
    }
    return fallbackDriver ?? null;
  });

  const loadSourceState = Effect.fn("CachePreservingForkService.loadSourceState")(function* (
    sourceThreadId: ThreadId,
  ) {
    const records = yield* threads
      .getThreadRecords(sourceThreadId, [
        "runs",
        "providerThreads",
        "providerTurns",
        "providerSessions",
        "messages",
      ])
      .pipe(
        Effect.mapError(
          (cause) =>
            new CachePreservingForkError({
              code: "not_found",
              sourceThreadId,
              message: `Could not read source thread ${sourceThreadId}: ${errorMessage(cause)}`,
              cause,
            }),
        ),
      );
    if (records.thread.deletedAt !== null) {
      return yield* new CachePreservingForkError({
        code: "source_deleted",
        sourceThreadId,
        message: `Source thread ${sourceThreadId} has been deleted.`,
      });
    }
    return records;
  });

  const resolvePreferredAccount = Effect.fn("CachePreservingForkService.resolvePreferredAccount")(
    function* (sourceThreadId: ThreadId) {
      const resolved = yield* pinStore
        .resolveBoundAccount(sourceThreadId)
        .pipe(Effect.orElseSucceed(() => undefined));
      return resolved ?? pinStore.getPinnedAccount(sourceThreadId) ?? null;
    },
  );

  const executeForkAndOptionalStart = Effect.fn(
    "CachePreservingForkService.executeForkAndOptionalStart",
  )(function* (params: {
    readonly input: CachePreservingForkInput;
    readonly sourceThread: OrchestrationV2AppThread;
    readonly targetThreadId: ThreadId;
    readonly forkKind: ForkKind;
    readonly driver: ProviderDriverKind | null;
    readonly preferredAccount: string | null;
    readonly sourcePoint: OrchestrationV2ThreadForkSourcePoint;
    readonly parentContextTokens: number | null;
    readonly canonicalSourcePoint: OrchestrationV2ContextSourcePoint | null;
  }) {
    const { input, sourceThread, targetThreadId, preferredAccount } = params;
    const forkCommandId = CommandId.make(yield* nextToken("cache-fork:fork"));
    const createdBy: OrchestrationV2Actor = input.createdBy ?? "system";
    const creationSource: OrchestrationV2CreationSource = input.creationSource ?? "server";

    // Propagate soft CLIProxy preferred-account affinity BEFORE dispatching `thread.fork`
    // and any initial turn so the fork's ACP process starts with the same account hint.
    if (preferredAccount !== null) {
      pinStore.pinThreadAccount(targetThreadId, preferredAccount);
    }

    const rollbackPin = Effect.sync(() => {
      if (preferredAccount !== null) {
        pinStore.clearPinnedAccount(targetThreadId);
        pinStore.forgetThread(targetThreadId);
      }
    });

    const forkDispatchExit = yield* Effect.exit(
      threads.dispatch({
        type: "thread.fork",
        commandId: forkCommandId,
        sourceThreadId: input.threadId,
        targetThreadId,
        sourcePoint: params.sourcePoint,
        ...(input.title === undefined ? {} : { title: input.title }),
        ...(input.sideChat === undefined ? {} : { sideChat: input.sideChat }),
        createdBy,
        creationSource,
      }),
    );

    if (Exit.isFailure(forkDispatchExit)) {
      yield* rollbackPin;
      if (Cause.hasInterruptsOnly(forkDispatchExit.cause)) {
        return yield* Effect.interrupt;
      }
      return yield* new CachePreservingForkError({
        code: "fork_failed",
        sourceThreadId: input.threadId,
        targetThreadId,
        message: `Failed to fork thread ${input.threadId}: ${errorMessage(Cause.squash(forkDispatchExit.cause))}`,
        cause: forkDispatchExit.cause,
      });
    }

    const forkDispatch = forkDispatchExit.value;
    const transferEvent = forkDispatch.storedEvents.find(
      (stored) => stored.event.type === "context-transfer.created",
    );
    const transferId =
      transferEvent?.event.type === "context-transfer.created"
        ? transferEvent.event.payload.id
        : ContextTransferId.make(`${forkCommandId}:transfer`);
    const transferSourcePoint =
      transferEvent?.event.type === "context-transfer.created"
        ? transferEvent.event.payload.sourcePoint
        : params.canonicalSourcePoint;

    if (Option.isSome(forkCacheMonitor)) {
      yield* forkCacheMonitor.value
        .registerFork({
          forkThreadId: targetThreadId,
          parentThreadId: input.threadId,
          forkKind: params.forkKind,
          preferredAccount,
          parentContextTokens: params.parentContextTokens,
          sourcePoint: transferSourcePoint,
          driver: params.driver,
        })
        .pipe(Effect.ignore);
    }

    if (input.modelSelection !== undefined) {
      const modelCommandId = CommandId.make(yield* nextToken("cache-fork:model"));
      const commandType = modelSelectionCommandType(
        sourceThread.providerInstanceId,
        input.modelSelection,
      );
      yield* threads
        .dispatch({
          type: commandType,
          commandId: modelCommandId,
          threadId: targetThreadId,
          modelSelection: input.modelSelection,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new CachePreservingForkError({
                code: "fork_failed",
                sourceThreadId: input.threadId,
                targetThreadId,
                message: `Could not apply model selection on forked thread ${targetThreadId}: ${errorMessage(cause)}`,
                cause,
              }),
          ),
        );
    }

    let initialRunId: RunId | null = null;
    if (input.initialPrompt !== undefined && input.initialPrompt.trim().length > 0) {
      const promptCommandId = CommandId.make(yield* nextToken("cache-fork:start"));
      const promptMessageId = MessageId.make(yield* nextToken("cache-fork:start-msg"));
      const sent = yield* threads
        .sendToThread({
          projectId: sourceThread.projectId,
          commandId: promptCommandId,
          threadId: targetThreadId,
          messageId: promptMessageId,
          text: input.initialPrompt,
          attachments: [],
          mode: "queue",
          createdBy,
          creationSource,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new CachePreservingForkError({
                code: "fork_failed",
                sourceThreadId: input.threadId,
                targetThreadId,
                message: `Could not dispatch initial prompt on forked thread ${targetThreadId}: ${errorMessage(cause)}`,
                cause,
              }),
          ),
        );
      initialRunId = sent.run.id;
    }

    return {
      transferId,
      initialRunId,
    };
  });

  const maybeSendContinueToMainThread = Effect.fn(
    "CachePreservingForkService.maybeSendContinueToMainThread",
  )(function* (params: {
    readonly sourceThreadId: ThreadId;
    readonly projectId: OrchestrationV2AppThread["projectId"];
    readonly yieldedRun: Pick<OrchestrationV2Run, "id" | "ordinal">;
    readonly yieldMessageId: MessageId;
    readonly baselineUserMessageIds: ReadonlySet<string>;
  }): Effect.fn.Return<{
    readonly resumedMainThread: boolean;
    readonly continueSkippedReason: CachePreservingForkContinueSkipReason | null;
  }> {
    const latest = yield* threads
      .getThreadRecords(params.sourceThreadId, ["runs", "messages"])
      .pipe(Effect.orElseSucceed(() => undefined));
    if (latest === undefined) {
      return {
        resumedMainThread: false,
        continueSkippedReason: "source_thread_closed",
      };
    }

    const skipReason = detectMainThreadOverride({
      thread: latest.thread,
      runs: latest.runs,
      messages: latest.messages,
      yieldedRun: params.yieldedRun,
      yieldMessageId: params.yieldMessageId,
      baselineUserMessageIds: params.baselineUserMessageIds,
    });
    if (skipReason !== null) {
      yield* Effect.logInfo("Skipping post-fork continue on main thread due to override/state", {
        sourceThreadId: params.sourceThreadId,
        yieldedRunId: params.yieldedRun.id,
        skipReason,
      });
      return {
        resumedMainThread: false,
        continueSkippedReason: skipReason,
      };
    }

    const continueCommandId = CommandId.make(yield* nextToken("cache-fork:continue"));
    const continueMessageId = MessageId.make(yield* nextToken("cache-fork:continue-msg"));
    const sendExit = yield* Effect.exit(
      threads.sendToThread({
        projectId: params.projectId,
        commandId: continueCommandId,
        threadId: params.sourceThreadId,
        messageId: continueMessageId,
        text: ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT,
        attachments: [],
        mode: "queue",
        createdBy: "system",
        creationSource: "server",
      }),
    );
    if (Exit.isFailure(sendExit)) {
      yield* Effect.logWarning("Failed to send post-fork continue to yielded Antigravity thread", {
        sourceThreadId: params.sourceThreadId,
        yieldedRunId: params.yieldedRun.id,
        cause: sendExit.cause,
      });
      return {
        resumedMainThread: false,
        continueSkippedReason: "source_thread_closed",
      };
    }

    return {
      resumedMainThread: true,
      continueSkippedReason: null,
    };
  });

  // oxlint-disable-next-line t3code/no-low-value-comments -- Required detailed removal criteria and rationale for temporary Antigravity workaround.
  /*
   * TEMPORARY ANTIGRAVITY-ONLY WORKAROUND: YIELD-TO-FORK FOR BUSY THREADS
   *
   * 1. WHY THIS EXISTS:
   *    Antigravity (`agy acp`, routed through `packages/provider-acp/src/server/adapter.ts`)
   *    currently does NOT support mid-turn cache-preserving `session/fork`:
   *    - `AntigravityProviderCapabilities` inherits `AcpProviderCapabilities` with
   *      `canForkFromTurn: false` and `canForkWhileSourceRunning` unset.
   *    - `AcpAdapter.forkThread` only allows head-only `session/fork` on an idle session
   *      ("ACP session/fork can only fork the current session head").
   *    - When the source thread is busy, `CommandPolicy.decideForkExecution` and
   *      `ProviderTurnStartService` fall back to `"portable_context"` (`full_thread_summary`
   *      in a fresh native session), which destroys the upstream prompt cache and forces
   *      full history reprocessing on the fork's first turn.
   *    Steering the busy Antigravity turn to cleanly yield (without stopping or aborting
   *    work), forking at the resulting clean turn boundary with soft CLIProxy account
   *    affinity, and then sending `"continue"` preserves the prompt cache on both threads.
   *
   * 2. STRICTLY TEMPORARY AND ANTIGRAVITY-ONLY:
   *    This workaround MUST ONLY run for Antigravity (`driver === "antigravity"`).
   *    Codex (`codex`) and Claude Code (`claudeAgent`) already support clean mid-turn
   *    native forking from the latest completed turn (`canForkWhileSourceRunning: true`,
   *    `canForkFromTurn: true`) via `thread/fork(lastTurnId)` and `forkSession(upToMessageId)`
   *    without disrupting the active turn or losing prompt cache.
   *
   * 3. EXACT REMOVAL CONDITION & MANDATORY VERIFICATION GATE:
   *    Remove this entire yield-to-fork block once Antigravity/ACP implements mid-turn
   *    cache-preserving `session/fork` and advertises `canForkWhileSourceRunning: true`
   *    (and `canForkFromTurn: true`) in `AntigravityAdapter` / negotiated ACP capabilities.
   *    BEFORE deleting this workaround, you MUST retest against `ForkCacheMonitor`
   *    cache-hit telemetry on a live busy Antigravity turn to empirically confirm that
   *    direct mid-turn forks achieve real prompt-cache hits (`outcome === "cache_hit"`).
   */
  const forkBusyAntigravityViaYieldWorkaround = Effect.fn(
    "CachePreservingForkService.forkBusyAntigravityViaYieldWorkaround",
  )(function* (params: {
    readonly input: CachePreservingForkInput;
    readonly targetThreadId: ThreadId;
    readonly forkKind: ForkKind;
    readonly driver: ProviderDriverKind | null;
    readonly initialActiveRun: OrchestrationV2Run;
    readonly initialRecords: Awaited<Effect.Success<ReturnType<typeof loadSourceState>>>;
  }): Effect.fn.Return<CachePreservingForkResult, CachePreservingForkError> {
    const { input, targetThreadId, forkKind, driver } = params;
    const yieldTimeoutMs = input.yieldTimeoutMs ?? DEFAULT_ANTIGRAVITY_YIELD_TIMEOUT_MS;
    const activeRun = params.initialActiveRun;
    const sourceThread = params.initialRecords.thread;
    const baselineUserMessageIds = new Set<string>(
      params.initialRecords.messages
        .filter((message) => message.role === "user")
        .map((message) => message.id),
    );

    // `waiting` means the provider turn already completed and only checkpoint capture is pending.
    // Wait for checkpoint settlement without sending a yield prompt or "continue".
    if (activeRun.status === "waiting") {
      const waited = yield* threads
        .waitForThread({
          projectId: sourceThread.projectId,
          threadId: input.threadId,
          runId: activeRun.id,
          timeoutMs: yieldTimeoutMs,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new CachePreservingForkError({
                code: "internal",
                sourceThreadId: input.threadId,
                targetThreadId,
                message: `Failed waiting for settling Antigravity run ${activeRun.id}: ${errorMessage(cause)}`,
                cause,
              }),
          ),
        );
      if (waited.timedOut) {
        return yield* new CachePreservingForkError({
          code: "yield_timeout",
          sourceThreadId: input.threadId,
          targetThreadId,
          message: `Timed out after ${yieldTimeoutMs}ms waiting for Antigravity run ${activeRun.id} to settle before fork.`,
        });
      }
      const preferredAccount = yield* resolvePreferredAccount(input.threadId);
      const settledRecords = yield* loadSourceState(input.threadId);
      const settledTurn = latestProviderTurnForAttempt(
        settledRecords.providerTurns,
        activeRun.activeAttemptId,
      );
      const forkResult = yield* executeForkAndOptionalStart({
        input,
        sourceThread: settledRecords.thread,
        targetThreadId,
        forkKind,
        driver,
        preferredAccount,
        sourcePoint: input.sourcePoint ?? { type: "run", runId: activeRun.id },
        parentContextTokens: parentContextTokensFromTurn(settledTurn),
        canonicalSourcePoint: { threadId: input.threadId, runId: activeRun.id },
      });
      return {
        sourceThreadId: input.threadId,
        targetThreadId,
        transferId: forkResult.transferId,
        forkKind,
        driver,
        strategy: "idle_direct",
        sourceWasBusy: false,
        preferredAccount,
        yieldedRunId: null,
        resumedMainThread: false,
        continueSkippedReason: "not_yielded",
        initialRunId: forkResult.initialRunId,
      };
    }

    const yieldCommandId = CommandId.make(yield* nextToken("cache-fork:yield"));
    const yieldMessageId = MessageId.make(yield* nextToken("cache-fork:yield-msg"));

    // Send the exact Antigravity yield steer; retry briefly if the active turn is still in
    // `preparing`/`starting` before transitioning to `running`.
    let steerSent = false;
    for (let attempt = 0; attempt <= MAX_STEER_START_RETRIES; attempt += 1) {
      const steerExit = yield* Effect.exit(
        threads.sendToThread({
          projectId: sourceThread.projectId,
          commandId:
            attempt === 0 ? yieldCommandId : CommandId.make(`${yieldCommandId}:retry-${attempt}`),
          threadId: input.threadId,
          messageId: yieldMessageId,
          text: ANTIGRAVITY_YIELD_TO_FORK_PROMPT,
          attachments: [],
          mode: "steer",
          createdBy: "system",
          creationSource: "server",
        }),
      );

      if (Exit.isSuccess(steerExit)) {
        steerSent = true;
        break;
      }

      const failure = steerExit.cause;
      if (Cause.hasInterruptsOnly(failure)) {
        return yield* Effect.interrupt;
      }
      const squashed = Cause.squash(failure);
      if (!isNoSteerableRunError(squashed)) {
        return yield* new CachePreservingForkError({
          code: "yield_failed",
          sourceThreadId: input.threadId,
          targetThreadId,
          message: `Could not steer busy Antigravity thread ${input.threadId} to yield: ${errorMessage(squashed)}`,
          cause: failure,
        });
      }

      // Check whether the active run finished on its own between our check and steer.
      const rechecked = yield* loadSourceState(input.threadId);
      const stillActive = rechecked.runs.findLast(isActiveRun);
      if (stillActive === undefined) {
        const preferredAccount = yield* resolvePreferredAccount(input.threadId);
        const latestDone = latestForkableRun(rechecked.runs);
        const latestTurn = latestProviderTurnForAttempt(
          rechecked.providerTurns,
          latestDone?.activeAttemptId,
        );
        const forkResult = yield* executeForkAndOptionalStart({
          input,
          sourceThread: rechecked.thread,
          targetThreadId,
          forkKind,
          driver,
          preferredAccount,
          sourcePoint: input.sourcePoint ?? { type: "latest_stable" },
          parentContextTokens: parentContextTokensFromTurn(latestTurn),
          canonicalSourcePoint:
            latestDone === undefined
              ? { threadId: input.threadId }
              : { threadId: input.threadId, runId: latestDone.id },
        });
        return {
          sourceThreadId: input.threadId,
          targetThreadId,
          transferId: forkResult.transferId,
          forkKind,
          driver,
          strategy: "idle_direct",
          sourceWasBusy: false,
          preferredAccount,
          yieldedRunId: null,
          resumedMainThread: false,
          continueSkippedReason: "not_yielded",
          initialRunId: forkResult.initialRunId,
        };
      }

      if (attempt < MAX_STEER_START_RETRIES) {
        yield* Effect.sleep(`${STEER_RETRY_DELAY_MS} millis`);
      }
    }

    if (!steerSent) {
      return yield* new CachePreservingForkError({
        code: "yield_timeout",
        sourceThreadId: input.threadId,
        targetThreadId,
        message: `Busy Antigravity run ${activeRun.id} never became steerable before yield retry limit.`,
      });
    }

    // Wait (with bounded timeout) for the active turn to yield/settle.
    const waited = yield* threads
      .waitForThread({
        projectId: sourceThread.projectId,
        threadId: input.threadId,
        runId: activeRun.id,
        timeoutMs: yieldTimeoutMs,
      })
      .pipe(
        Effect.mapError(
          (cause) =>
            new CachePreservingForkError({
              code: "internal",
              sourceThreadId: input.threadId,
              targetThreadId,
              message: `Failed while waiting for Antigravity turn ${activeRun.id} to yield: ${errorMessage(cause)}`,
              cause,
            }),
        ),
      );

    if (waited.timedOut) {
      yield* Effect.logWarning("Timed out waiting for Antigravity turn to yield for fork", {
        sourceThreadId: input.threadId,
        activeRunId: activeRun.id,
        yieldTimeoutMs,
        fallbackOnYieldTimeout: input.fallbackOnYieldTimeout === true,
      });

      if (input.fallbackOnYieldTimeout === true) {
        const preferredAccount = yield* resolvePreferredAccount(input.threadId);
        const latestRecords = yield* loadSourceState(input.threadId);
        const fallbackSourceRun = latestForkableRun(latestRecords.runs);
        const fallbackTurn = latestProviderTurnForAttempt(
          latestRecords.providerTurns,
          fallbackSourceRun?.activeAttemptId,
        );
        const forkResult = yield* executeForkAndOptionalStart({
          input,
          sourceThread: latestRecords.thread,
          targetThreadId,
          forkKind,
          driver,
          preferredAccount,
          sourcePoint:
            input.sourcePoint ??
            (fallbackSourceRun === undefined
              ? { type: "latest_stable" }
              : { type: "run", runId: fallbackSourceRun.id }),
          parentContextTokens: parentContextTokensFromTurn(fallbackTurn),
          canonicalSourcePoint:
            fallbackSourceRun === undefined
              ? { threadId: input.threadId }
              : { threadId: input.threadId, runId: fallbackSourceRun.id },
        });
        return {
          sourceThreadId: input.threadId,
          targetThreadId,
          transferId: forkResult.transferId,
          forkKind,
          driver,
          strategy: "antigravity_yield_timeout_fallback",
          sourceWasBusy: true,
          preferredAccount,
          yieldedRunId: null,
          resumedMainThread: false,
          continueSkippedReason: "yield_not_completed",
          initialRunId: forkResult.initialRunId,
        };
      }

      return yield* new CachePreservingForkError({
        code: "yield_timeout",
        sourceThreadId: input.threadId,
        targetThreadId,
        message: `Timed out after ${yieldTimeoutMs}ms waiting for Antigravity thread ${input.threadId} (run ${activeRun.id}) to yield before fork.`,
      });
    }

    const settledRun = waited.run ?? activeRun;
    if (settledRun.status === "interrupted" || settledRun.status === "cancelled") {
      return yield* new CachePreservingForkError({
        code: "yield_interrupted",
        sourceThreadId: input.threadId,
        targetThreadId,
        message: `Antigravity run ${settledRun.id} was ${settledRun.status} while yielding for fork; aborting fork and skipping continue.`,
      });
    }
    if (settledRun.status !== "completed" && settledRun.status !== "waiting") {
      return yield* new CachePreservingForkError({
        code: "yield_failed",
        sourceThreadId: input.threadId,
        targetThreadId,
        message: `Antigravity run ${settledRun.id} ended with status "${settledRun.status}" while yielding for fork; skipping continue.`,
      });
    }

    // The agent yielded cleanly at our request. From this point on, even if forking fails or
    // the caller interrupts us, we MUST check for overrides and send "continue" so the user's
    // main thread is never left stranded waiting for resumption.
    let continueHandled = false;
    let resumeResult: {
      readonly resumedMainThread: boolean;
      readonly continueSkippedReason: CachePreservingForkContinueSkipReason | null;
    } = {
      resumedMainThread: false,
      continueSkippedReason: null,
    };

    const ensureResumeIfStillNeeded = Effect.uninterruptible(
      Effect.suspend(() => {
        if (continueHandled) return Effect.void;
        continueHandled = true;
        return maybeSendContinueToMainThread({
          sourceThreadId: input.threadId,
          projectId: sourceThread.projectId,
          yieldedRun: settledRun,
          yieldMessageId,
          baselineUserMessageIds,
        }).pipe(
          Effect.tap((outcome) =>
            Effect.sync(() => {
              resumeResult = outcome;
            }),
          ),
          Effect.asVoid,
        );
      }),
    );

    return yield* Effect.gen(function* () {
      const preferredAccount = yield* resolvePreferredAccount(input.threadId);
      const settledRecords = yield* loadSourceState(input.threadId);
      const settledTurn = latestProviderTurnForAttempt(
        settledRecords.providerTurns,
        settledRun.activeAttemptId,
      );

      // Dispatch `thread.fork` (and optional `initialPrompt`) BEFORE sending "continue" so the
      // fork resolves against the clean idle turn boundary while `sourceBusy` is false.
      const forkResult = yield* executeForkAndOptionalStart({
        input,
        sourceThread: settledRecords.thread,
        targetThreadId,
        forkKind,
        driver,
        preferredAccount,
        sourcePoint: input.sourcePoint ?? { type: "run", runId: settledRun.id },
        parentContextTokens: parentContextTokensFromTurn(settledTurn),
        canonicalSourcePoint: { threadId: input.threadId, runId: settledRun.id },
      });

      yield* ensureResumeIfStillNeeded;

      const strategy: CachePreservingForkStrategy = resumeResult.resumedMainThread
        ? "antigravity_yield_fork_continue"
        : "antigravity_yield_fork_override_detected";

      return {
        sourceThreadId: input.threadId,
        targetThreadId,
        transferId: forkResult.transferId,
        forkKind,
        driver,
        strategy,
        sourceWasBusy: true,
        preferredAccount,
        yieldedRunId: settledRun.id,
        resumedMainThread: resumeResult.resumedMainThread,
        continueSkippedReason: resumeResult.continueSkippedReason,
        initialRunId: forkResult.initialRunId,
      };
    }).pipe(Effect.ensuring(ensureResumeIfStillNeeded));
  });

  const forkPreservingCache: CachePreservingForkServiceShape["forkPreservingCache"] = Effect.fn(
    "CachePreservingForkService.forkPreservingCache",
  )(function* (input) {
    const forkKind: ForkKind = input.forkKind ?? (input.sideChat ? "side_chat" : "fork");
    const targetThreadId =
      input.targetThreadId ?? ThreadId.make(yield* nextToken(`fork:${forkKind}`));

    return yield* yieldLocks.withLock(
      input.threadId,
      Effect.gen(function* () {
        const records = yield* loadSourceState(input.threadId);
        const sourceThread = records.thread;
        const activeProviderThread =
          records.providerThreads.find(
            (candidate) => candidate.id === sourceThread.activeProviderThreadId,
          ) ?? records.providerThreads.at(-1);
        const driver = yield* resolveDriverKind(
          sourceThread.providerInstanceId,
          activeProviderThread?.driver,
        );
        const activeRun = records.runs.findLast(isActiveRun);
        const latestDone = latestForkableRun(records.runs);
        const latestDoneTurn = latestProviderTurnForAttempt(
          records.providerTurns,
          latestDone?.activeAttemptId,
        );

        // Idle path: fork directly from the latest completed turn boundary.
        if (activeRun === undefined) {
          const preferredAccount = yield* resolvePreferredAccount(input.threadId);
          const forkResult = yield* executeForkAndOptionalStart({
            input,
            sourceThread,
            targetThreadId,
            forkKind,
            driver,
            preferredAccount,
            sourcePoint: input.sourcePoint ?? { type: "latest_stable" },
            parentContextTokens: parentContextTokensFromTurn(latestDoneTurn),
            canonicalSourcePoint:
              latestDone === undefined
                ? { threadId: input.threadId }
                : { threadId: input.threadId, runId: latestDone.id },
          });
          return {
            sourceThreadId: input.threadId,
            targetThreadId,
            transferId: forkResult.transferId,
            forkKind,
            driver,
            strategy: "idle_direct" as const,
            sourceWasBusy: false,
            preferredAccount,
            yieldedRunId: null,
            resumedMainThread: false,
            continueSkippedReason: "not_yielded" as const,
            initialRunId: forkResult.initialRunId,
          };
        }

        // Busy path: consult session capabilities and verified harness support.
        const activeSession = records.providerSessions.find(
          (session) =>
            session.id === activeProviderThread?.providerSessionId &&
            session.providerInstanceId === sourceThread.providerInstanceId,
        );
        const route = decideBusyForkExecutionRoute({
          driver,
          capabilities: activeSession?.capabilities,
          hasNativeTurnBoundary: latestDoneTurn?.nativeTurnRef != null,
          hasForkableSourceRun: latestDone !== undefined,
        });

        if (route === "antigravity_yield_workaround") {
          return yield* forkBusyAntigravityViaYieldWorkaround({
            input,
            targetThreadId,
            forkKind,
            driver,
            initialActiveRun: activeRun,
            initialRecords: records,
          });
        }

        // Codex, Claude Code, and any future mid-turn-capable harness fork directly from the
        // latest completed turn boundary without disrupting the running turn.
        const preferredAccount = yield* resolvePreferredAccount(input.threadId);
        const directSourcePoint: OrchestrationV2ThreadForkSourcePoint =
          input.sourcePoint ??
          (latestDone !== undefined
            ? { type: "run", runId: latestDone.id }
            : { type: "latest_stable" });
        const forkResult = yield* executeForkAndOptionalStart({
          input,
          sourceThread,
          targetThreadId,
          forkKind,
          driver,
          preferredAccount,
          sourcePoint: directSourcePoint,
          parentContextTokens: parentContextTokensFromTurn(latestDoneTurn),
          canonicalSourcePoint:
            latestDone === undefined
              ? { threadId: input.threadId }
              : { threadId: input.threadId, runId: latestDone.id },
        });

        return {
          sourceThreadId: input.threadId,
          targetThreadId,
          transferId: forkResult.transferId,
          forkKind,
          driver,
          strategy: "busy_native_direct" as const,
          sourceWasBusy: true,
          preferredAccount,
          yieldedRunId: null,
          resumedMainThread: false,
          continueSkippedReason: "not_yielded" as const,
          initialRunId: forkResult.initialRunId,
        };
      }),
    );
  });

  return CachePreservingForkService.of({
    forkPreservingCache,
  });
});

export const layer = Layer.effect(CachePreservingForkService, make);
