import {
  type BusyForkPolicy,
  type BusyForkStrategy,
  CachePreservingForkError,
  CommandId,
  ContextTransferId,
  DEFAULT_BUSY_FORK_POLICY,
  DEFAULT_BUSY_YIELD_TIMEOUT_MS,
  latestProviderTurnForAttempt,
  MessageId,
  orchestrationV2RunWorkStartedAt,
  RESUME_AFTER_FORK_PROMPT,
  YIELD_TO_FORK_PROMPT,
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
  type OrchestrationV2LinkedSender,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadForkSourcePoint,
  type OrchestrationV2TurnItem,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Hex from "effect/encoding/Hex";

import { canForkBusySourceNatively, isActiveRun } from "../orchestration-v2/CommandPolicy.ts";
import { BypassSideChatCacheFork } from "../orchestration-v2/SideChatCacheForkService.ts";
import { isForkableSourceRunStatus } from "../orchestration-v2/ThreadForkService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import * as ForkCacheMonitor from "./ForkCacheMonitor.ts";

const ANTIGRAVITY_DRIVER = "antigravity";
const BUSY_NATIVE_FORK_DRIVERS: ReadonlySet<string> = new Set(["codex", "claudeAgent"]);
const STEER_RETRY_DELAY_MS = 250;
const MAX_STEER_START_RETRIES = 4;

export interface BusyForkDecisionInput {
  readonly providerDriver: ProviderDriverKind | string | null;
  readonly canForkWhileSourceRunning: boolean;
  readonly sourceBusy: boolean;
  readonly strategy?: BusyForkStrategy | undefined;
  readonly policy?: Partial<BusyForkPolicy> | undefined;
  readonly activeTurnAgeMs?: number | undefined;
  readonly estimatedNewTokens?: number | undefined;
  readonly allowPortableFallback?: boolean | undefined;
}

export type BusyForkExecutionRoute =
  | "direct_idle"
  | "direct_busy"
  | "yield_then_fork"
  | "direct_busy_portable_fallback";

export interface ActiveTurnTokenEstimateProjection {
  readonly runs: ReadonlyArray<
    Pick<OrchestrationV2Run, "id" | "ordinal" | "status" | "activeAttemptId">
  >;
  readonly providerTurns: ReadonlyArray<
    Pick<OrchestrationV2ProviderTurn, "runAttemptId" | "ordinal" | "tokenUsage" | "turnTokenUsage">
  >;
  readonly messages?:
    | ReadonlyArray<
        Pick<OrchestrationV2ConversationMessage, "id" | "text"> & {
          readonly runId?: RunId | null | undefined;
        }
      >
    | undefined;
  readonly turnItems?: ReadonlyArray<OrchestrationV2TurnItem> | undefined;
}

export function resolveBusyForkPolicy(
  base?: Partial<BusyForkPolicy> | undefined,
  override?: Partial<BusyForkPolicy> | undefined,
): BusyForkPolicy {
  return {
    defaultStrategy:
      override?.defaultStrategy ??
      base?.defaultStrategy ??
      DEFAULT_BUSY_FORK_POLICY.defaultStrategy,
    maxNewTokensForDirectFork:
      override?.maxNewTokensForDirectFork ??
      base?.maxNewTokensForDirectFork ??
      DEFAULT_BUSY_FORK_POLICY.maxNewTokensForDirectFork,
    maxActiveTurnAgeMsForDirectFork:
      override?.maxActiveTurnAgeMsForDirectFork ??
      base?.maxActiveTurnAgeMsForDirectFork ??
      DEFAULT_BUSY_FORK_POLICY.maxActiveTurnAgeMsForDirectFork,
  };
}

export function computeActiveTurnAgeMs(
  activeRun: Pick<OrchestrationV2Run, "workStartedAt" | "startedAt" | "requestedAt">,
  nowMs: number,
): number {
  const startedMs = DateTime.toEpochMillis(orchestrationV2RunWorkStartedAt(activeRun));
  return Math.max(0, nowMs - startedMs);
}

function cumulativeTokensFromUsage(
  usage: OrchestrationV2ProviderTurn["tokenUsage"],
): number | null {
  if (usage === undefined) return null;
  if (usage.usedTokens > 0) return usage.usedTokens;
  const sum =
    (usage.inputTokens ?? 0) + (usage.outputTokens ?? 0) + (usage.reasoningOutputTokens ?? 0);
  return sum > 0 ? sum : 0;
}

function cumulativeTokensFromTurnUsage(
  usage: OrchestrationV2ProviderTurn["turnTokenUsage"],
): number | null {
  if (usage === undefined) return null;
  const sum = (usage.inputTokens ?? 0) + (usage.outputTokens ?? 0);
  return sum > 0 ? sum : null;
}

function serializedCharLength(value: unknown): number {
  if (value === null || value === undefined) return 0;
  if (typeof value === "string") return value.length;
  try {
    return JSON.stringify(value)?.length ?? 0;
  } catch {
    return String(value).length;
  }
}

function turnItemCharLength(item: OrchestrationV2TurnItem, seenMessageIds: Set<string>): number {
  switch (item.type) {
    case "user_message":
    case "assistant_message":
      if (item.text.length > 0) {
        seenMessageIds.add(item.messageId);
      }
      return item.text.length;
    case "reasoning":
      return item.text.length;
    case "proposed_plan":
      return item.markdown.length;
    case "todo_list": {
      let chars = item.explanation?.length ?? 0;
      for (const step of item.steps) {
        chars += step.text.length;
      }
      return chars;
    }
    case "file_change":
      return (
        item.fileName.length +
        (item.diffStr?.length ?? 0) +
        (item.oldStr?.length ?? 0) +
        (item.newStr?.length ?? 0)
      );
    case "command_execution":
      return item.input.length + (item.description?.length ?? 0) + (item.output?.length ?? 0);
    case "file_search": {
      let chars = item.pattern?.length ?? 0;
      for (const result of item.results ?? []) {
        chars += result.fileName.length + (result.preview?.length ?? 0);
      }
      return chars;
    }
    case "web_search": {
      let chars = 0;
      for (const pattern of item.patterns ?? []) {
        chars += pattern.length;
      }
      for (const result of item.results ?? []) {
        chars +=
          (result.title?.length ?? 0) + (result.url?.length ?? 0) + (result.snippet?.length ?? 0);
      }
      return chars;
    }
    case "dynamic_tool":
      return (
        (item.toolName?.length ?? 0) +
        serializedCharLength(item.input) +
        serializedCharLength(item.output)
      );
    case "subagent":
      return item.prompt.length + (item.progress?.length ?? 0) + (item.result?.length ?? 0);
    case "compaction":
    case "handoff":
      return item.summary?.length ?? 0;
    case "error":
      return item.failure.message.length;
    case "system_notice":
      return item.message.length;
    case "notification":
      return item.summary.length + (item.detail?.length ?? 0);
    default:
      return 0;
  }
}

/**
 * Estimates tokens produced by the currently running turn since the last completed turn.
 * Prefers live `providerTurn.tokenUsage` delta when available, otherwise falls back to
 * `Math.ceil(chars / 4)` summed across the active run's turn items and non-duplicate messages.
 */
export function estimateActiveTurnNewTokens(
  projection: ActiveTurnTokenEstimateProjection,
  activeRun: Pick<OrchestrationV2Run, "id" | "ordinal" | "activeAttemptId">,
): number {
  const activeTurn = latestProviderTurnForAttempt(
    projection.providerTurns,
    activeRun.activeAttemptId,
  );
  const activeTokens = cumulativeTokensFromUsage(activeTurn?.tokenUsage);
  if (activeTokens !== null) {
    const priorCompletedRun = projection.runs
      .filter(
        (run) =>
          run.id !== activeRun.id &&
          run.ordinal < activeRun.ordinal &&
          isForkableSourceRunStatus(run.status),
      )
      .toSorted((left, right) => right.ordinal - left.ordinal)[0];

    if (priorCompletedRun === undefined) {
      return activeTokens;
    }

    const priorTurn = latestProviderTurnForAttempt(
      projection.providerTurns,
      priorCompletedRun.activeAttemptId,
    );
    const priorTokens =
      cumulativeTokensFromUsage(priorTurn?.tokenUsage) ??
      cumulativeTokensFromTurnUsage(priorTurn?.turnTokenUsage);
    if (priorTokens !== null && activeTokens >= priorTokens) {
      return activeTokens - priorTokens;
    }
  }

  const seenMessageIds = new Set<string>();
  let totalChars = 0;

  for (const item of projection.turnItems ?? []) {
    if (item.runId !== activeRun.id) continue;
    totalChars += turnItemCharLength(item, seenMessageIds);
  }

  for (const message of projection.messages ?? []) {
    if (message.runId !== activeRun.id) continue;
    if (seenMessageIds.has(message.id)) continue;
    totalChars += message.text.length;
  }

  return totalChars <= 0 ? 0 : Math.ceil(totalChars / 4);
}

export function resolveCanForkWhileSourceRunning(input: {
  readonly driver: ProviderDriverKind | string | null;
  readonly capabilities?: OrchestrationV2ProviderCapabilities | undefined;
  readonly hasNativeTurnBoundary: boolean;
  readonly hasForkableSourceRun: boolean;
}): boolean {
  if (!input.hasForkableSourceRun) {
    return false;
  }
  if (input.capabilities !== undefined) {
    return (
      input.capabilities.threads.canForkThread &&
      canForkBusySourceNatively(input.capabilities, input.hasNativeTurnBoundary)
    );
  }
  return input.driver !== null && BUSY_NATIVE_FORK_DRIVERS.has(input.driver);
}

/**
 * Pure policy evaluator deciding how to fork a thread given busyness, provider mid-turn
 * capabilities, chosen strategy, and freshness thresholds (new tokens and active turn age).
 */
export function decideBusyForkExecutionRoute(input: BusyForkDecisionInput): BusyForkExecutionRoute {
  if (!input.sourceBusy) {
    return "direct_idle";
  }

  const effectivePolicy = resolveBusyForkPolicy(input.policy);
  const strategy: BusyForkStrategy = input.strategy ?? effectivePolicy.defaultStrategy;

  if (strategy === "yield_current_turn") {
    return "yield_then_fork";
  }

  if (strategy === "last_completed_turn") {
    if (input.canForkWhileSourceRunning) {
      return "direct_busy";
    }
    return input.allowPortableFallback === true
      ? "direct_busy_portable_fallback"
      : "yield_then_fork";
  }

  if (!input.canForkWhileSourceRunning) {
    return "yield_then_fork";
  }

  const estimatedNewTokens = Math.max(0, input.estimatedNewTokens ?? 0);
  const activeTurnAgeMs = Math.max(0, input.activeTurnAgeMs ?? 0);
  if (
    estimatedNewTokens < effectivePolicy.maxNewTokensForDirectFork &&
    activeTurnAgeMs < effectivePolicy.maxActiveTurnAgeMsForDirectFork
  ) {
    return "direct_busy";
  }

  return "yield_then_fork";
}

function yieldResultStrategy(
  driver: ProviderDriverKind | string | null,
  outcome: "continue" | "override" | "timeout_fallback",
): CachePreservingForkStrategy {
  if (driver === ANTIGRAVITY_DRIVER) {
    if (outcome === "continue") return "antigravity_yield_fork_continue";
    if (outcome === "override") return "antigravity_yield_fork_override_detected";
    return "antigravity_yield_timeout_fallback";
  }
  if (outcome === "continue") return "yield_fork_continue";
  if (outcome === "override") return "yield_fork_override_detected";
  return "yield_timeout_fallback";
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

export interface CachePreservingForkInitialMessage {
  readonly commandId?: CommandId | undefined;
  readonly messageId?: MessageId | undefined;
  readonly text: string;
  readonly senderThreadId?: ThreadId | undefined;
  readonly linkedSender?: OrchestrationV2LinkedSender | undefined;
  readonly outputSchema?: Readonly<Record<string, Schema.Json>> | undefined;
  readonly createdBy?: OrchestrationV2Actor | undefined;
  readonly creationSource?: OrchestrationV2CreationSource | undefined;
}

export type CachePreservingForkRequest = CachePreservingForkInput & {
  readonly forkCommandId?: CommandId | undefined;
  readonly initialMessage?: CachePreservingForkInitialMessage | undefined;
};

export type CachePreservingForkOutcome = CachePreservingForkResult & {
  readonly initialRunStatus?: OrchestrationV2Run["status"] | undefined;
};

export interface CachePreservingForkServiceShape {
  /**
   * Forks a thread with soft CLIProxy account affinity and configurable busy-thread policy
   * (`"auto"`, `"yield_current_turn"`, or `"last_completed_turn"`).
   */
  readonly forkPreservingCache: (
    input: CachePreservingForkRequest,
  ) => Effect.Effect<CachePreservingForkOutcome, CachePreservingForkError>;
}

export class CachePreservingForkService extends Context.Service<
  CachePreservingForkService,
  CachePreservingForkServiceShape
>()("t3/agentCity/CachePreservingForkService") {}

const make = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const providerRegistry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const forkCacheMonitor = yield* Effect.serviceOption(ForkCacheMonitor.ForkCacheMonitor);
  const serverSettings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const workspaceProfiles = Option.getOrUndefined(
    yield* Effect.serviceOption(WorkspaceProfileService.WorkspaceProfileService),
  );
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
        "turnItems",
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
    readonly input: CachePreservingForkRequest;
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
    const forkCommandId =
      input.forkCommandId ?? CommandId.make(yield* nextToken("cache-fork:fork"));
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
    if (workspaceProfiles !== undefined && input.sideChat !== true) {
      yield* workspaceProfiles
        .inheritThreadWorkspaces({
          sourceThreadId: input.threadId,
          targetThreadId,
        })
        .pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning(
                  "Failed to inherit workspace affinity onto cache-preserving fork",
                  {
                    sourceThreadId: input.threadId,
                    targetThreadId,
                    cause,
                  },
                ),
          ),
        );
    }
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
    let initialRunStatus: OrchestrationV2Run["status"] | undefined;
    const initialMsg: CachePreservingForkInitialMessage | undefined =
      input.initialMessage !== undefined
        ? input.initialMessage
        : input.initialPrompt !== undefined && input.initialPrompt.trim().length > 0
          ? { text: input.initialPrompt }
          : undefined;
    if (initialMsg !== undefined && initialMsg.text.trim().length > 0) {
      const promptCommandId =
        initialMsg.commandId ?? CommandId.make(yield* nextToken("cache-fork:start"));
      const promptMessageId =
        initialMsg.messageId ?? MessageId.make(yield* nextToken("cache-fork:start-msg"));
      const sent = yield* threads
        .sendToThread({
          projectId: sourceThread.projectId,
          commandId: promptCommandId,
          threadId: targetThreadId,
          messageId: promptMessageId,
          ...(initialMsg.senderThreadId === undefined
            ? {}
            : { senderThreadId: initialMsg.senderThreadId }),
          ...(initialMsg.linkedSender === undefined
            ? {}
            : { linkedSender: initialMsg.linkedSender }),
          text: initialMsg.text,
          attachments: [],
          mode: "queue",
          ...(initialMsg.outputSchema === undefined
            ? {}
            : { outputSchema: initialMsg.outputSchema }),
          createdBy: initialMsg.createdBy ?? createdBy,
          creationSource: initialMsg.creationSource ?? creationSource,
        })
        .pipe(
          Effect.provideService(BypassSideChatCacheFork, true),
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
      initialRunStatus = sent.run.status;
    }

    return {
      transferId,
      initialRunId,
      initialRunStatus,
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
        text: RESUME_AFTER_FORK_PROMPT,
        attachments: [],
        mode: "queue",
        createdBy: "system",
        creationSource: "server",
      }),
    );
    if (Exit.isFailure(sendExit)) {
      yield* Effect.logWarning("Failed to send post-fork continue to yielded thread", {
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

  const forkBusyThreadViaYield = Effect.fn("CachePreservingForkService.forkBusyThreadViaYield")(
    function* (params: {
      readonly input: CachePreservingForkRequest;
      readonly targetThreadId: ThreadId;
      readonly forkKind: ForkKind;
      readonly driver: ProviderDriverKind | null;
      readonly initialActiveRun: OrchestrationV2Run;
      readonly initialRecords: Awaited<Effect.Success<ReturnType<typeof loadSourceState>>>;
    }): Effect.fn.Return<CachePreservingForkOutcome, CachePreservingForkError> {
      const { input, targetThreadId, forkKind, driver } = params;
      const driverLabel = driver ?? "thread";
      const yieldTimeoutMs = input.yieldTimeoutMs ?? DEFAULT_BUSY_YIELD_TIMEOUT_MS;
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
                  message: `Failed waiting for settling ${driverLabel} run ${activeRun.id}: ${errorMessage(cause)}`,
                  cause,
                }),
            ),
          );
        if (waited.timedOut) {
          return yield* new CachePreservingForkError({
            code: "yield_timeout",
            sourceThreadId: input.threadId,
            targetThreadId,
            message: `Timed out after ${yieldTimeoutMs}ms waiting for ${driverLabel} run ${activeRun.id} to settle before fork.`,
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
          ...(forkResult.initialRunStatus === undefined
            ? {}
            : { initialRunStatus: forkResult.initialRunStatus }),
        };
      }

      const yieldCommandId = CommandId.make(yield* nextToken("cache-fork:yield"));
      const yieldMessageId = MessageId.make(yield* nextToken("cache-fork:yield-msg"));

      // Send the yield steer; retry briefly if the active turn is still in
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
            text: YIELD_TO_FORK_PROMPT,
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
            message: `Could not steer busy ${driverLabel} thread ${input.threadId} to yield: ${errorMessage(squashed)}`,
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
            ...(forkResult.initialRunStatus === undefined
              ? {}
              : { initialRunStatus: forkResult.initialRunStatus }),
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
          message: `Busy ${driverLabel} run ${activeRun.id} never became steerable before yield retry limit.`,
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
                message: `Failed while waiting for ${driverLabel} turn ${activeRun.id} to yield: ${errorMessage(cause)}`,
                cause,
              }),
          ),
        );

      if (waited.timedOut) {
        yield* Effect.logWarning("Timed out waiting for active turn to yield for fork", {
          sourceThreadId: input.threadId,
          driver,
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
            strategy: yieldResultStrategy(driver, "timeout_fallback"),
            sourceWasBusy: true,
            preferredAccount,
            yieldedRunId: null,
            resumedMainThread: false,
            continueSkippedReason: "yield_not_completed",
            initialRunId: forkResult.initialRunId,
            ...(forkResult.initialRunStatus === undefined
              ? {}
              : { initialRunStatus: forkResult.initialRunStatus }),
          };
        }

        return yield* new CachePreservingForkError({
          code: "yield_timeout",
          sourceThreadId: input.threadId,
          targetThreadId,
          message: `Timed out after ${yieldTimeoutMs}ms waiting for ${driverLabel} thread ${input.threadId} (run ${activeRun.id}) to yield before fork.`,
        });
      }

      const settledRun = waited.run ?? activeRun;
      if (settledRun.status === "interrupted" || settledRun.status === "cancelled") {
        return yield* new CachePreservingForkError({
          code: "yield_interrupted",
          sourceThreadId: input.threadId,
          targetThreadId,
          message: `${driverLabel} run ${settledRun.id} was ${settledRun.status} while yielding for fork; aborting fork and skipping continue.`,
        });
      }
      if (settledRun.status !== "completed" && settledRun.status !== "waiting") {
        return yield* new CachePreservingForkError({
          code: "yield_failed",
          sourceThreadId: input.threadId,
          targetThreadId,
          message: `${driverLabel} run ${settledRun.id} ended with status "${settledRun.status}" while yielding for fork; skipping continue.`,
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

        const strategy = yieldResultStrategy(
          driver,
          resumeResult.resumedMainThread ? "continue" : "override",
        );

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
          ...(forkResult.initialRunStatus === undefined
            ? {}
            : { initialRunStatus: forkResult.initialRunStatus }),
        };
      }).pipe(Effect.ensuring(ensureResumeIfStillNeeded));
    },
  );

  const resolveEffectiveBusyForkPolicy = Effect.fn(
    "CachePreservingForkService.resolveEffectiveBusyForkPolicy",
  )(function* (overridePolicy: CachePreservingForkInput["busyForkPolicy"]) {
    const settingsPolicy = Option.isSome(serverSettings)
      ? yield* serverSettings.value.getSettings.pipe(
          Effect.map((current) => current.busyForkPolicy),
          Effect.orElseSucceed(() => DEFAULT_BUSY_FORK_POLICY),
        )
      : DEFAULT_BUSY_FORK_POLICY;
    return resolveBusyForkPolicy(settingsPolicy, overridePolicy);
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
            ...(forkResult.initialRunStatus === undefined
              ? {}
              : { initialRunStatus: forkResult.initialRunStatus }),
          };
        }

        // Busy path: apply ServerSettings busyForkPolicy + per-call overrides and freshness metrics.
        const effectivePolicy = yield* resolveEffectiveBusyForkPolicy(input.busyForkPolicy);
        const activeSession = records.providerSessions.find(
          (session) =>
            session.id === activeProviderThread?.providerSessionId &&
            session.providerInstanceId === sourceThread.providerInstanceId,
        );
        const canForkWhileSourceRunning = resolveCanForkWhileSourceRunning({
          driver,
          capabilities: activeSession?.capabilities,
          hasNativeTurnBoundary: latestDoneTurn?.nativeTurnRef != null,
          hasForkableSourceRun: latestDone !== undefined,
        });
        const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
        const activeTurnAgeMs = computeActiveTurnAgeMs(activeRun, nowMs);
        const estimatedNewTokens = estimateActiveTurnNewTokens(records, activeRun);
        const route = decideBusyForkExecutionRoute({
          providerDriver: driver,
          canForkWhileSourceRunning,
          sourceBusy: true,
          strategy: input.busyForkStrategy ?? effectivePolicy.defaultStrategy,
          policy: effectivePolicy,
          activeTurnAgeMs,
          estimatedNewTokens,
          allowPortableFallback: input.allowPortableFallback,
        });

        if (route === "yield_then_fork") {
          return yield* forkBusyThreadViaYield({
            input,
            targetThreadId,
            forkKind,
            driver,
            initialActiveRun: activeRun,
            initialRecords: records,
          });
        }

        // Direct busy fork (`direct_busy` on mid-turn-capable providers, or explicit
        // `direct_busy_portable_fallback` when opted in).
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
          strategy:
            route === "direct_busy_portable_fallback"
              ? ("busy_portable_fallback" as const)
              : ("busy_native_direct" as const),
          sourceWasBusy: true,
          preferredAccount,
          yieldedRunId: null,
          resumedMainThread: false,
          continueSkippedReason: "not_yielded" as const,
          initialRunId: forkResult.initialRunId,
          ...(forkResult.initialRunStatus === undefined
            ? {}
            : { initialRunStatus: forkResult.initialRunStatus }),
        };
      }),
    );
  });

  return CachePreservingForkService.of({
    forkPreservingCache,
  });
});

export const layer = Layer.effect(CachePreservingForkService, make);
