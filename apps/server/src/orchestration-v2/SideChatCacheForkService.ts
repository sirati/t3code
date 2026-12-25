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
  type ModelSelection,
  type OrchestrationV2Actor,
  type OrchestrationV2AppThread,
  type OrchestrationV2ContextSourcePoint,
  type OrchestrationV2ContextTransfer,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2CreationSource,
  type OrchestrationV2LinkedSender,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadForkSourcePoint,
  type OrchestrationV2TurnItem,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Hex from "effect/encoding/Hex";

import * as ForkCacheMonitor from "../agentCity/ForkCacheMonitor.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { parseEnvPositiveInt } from "../util/boundedCollection.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import {
  canForkBusySourceNatively,
  isActiveRun,
  isNativeMaintenanceCommand,
} from "./CommandPolicy.ts";
import * as EventSink from "./EventSink.ts";
import {
  clearThreadAccountPin,
  latestForkableRun,
  parentContextTokensFromTurn,
  providerThreadForRun,
  providerTurnForRun,
  resolveDriverKind,
} from "./forkHelpers.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import { ForkAttachParentOverride, isForkableSourceRunStatus } from "./ThreadForkService.ts";

const ANTIGRAVITY_DRIVER = "antigravity";
const BUSY_NATIVE_FORK_DRIVERS: ReadonlySet<string> = new Set(["codex", "claudeAgent"]);

const DEFAULT_SIDE_CHAT_YIELD_TIMEOUT_MS = 25_000;
const DEFAULT_SIDE_CHAT_NATIVE_BIND_TIMEOUT_MS = 15_000;
const DEFAULT_SIDE_CHAT_STEER_RETRY_DELAY_MS = 250;
const DEFAULT_SIDE_CHAT_MAX_STEER_START_RETRIES = 4;

const SIDE_CHAT_CACHE_FORK_YIELD_TIMEOUT_MS_ENV = "T3CODE_SIDE_CHAT_YIELD_TIMEOUT_MS";
const SIDE_CHAT_CACHE_FORK_NATIVE_BIND_TIMEOUT_MS_ENV = "T3CODE_SIDE_CHAT_NATIVE_BIND_TIMEOUT_MS";

export interface SideChatCacheForkConfig {
  readonly yieldTimeoutMs: number;
  readonly nativeBindTimeoutMs: number;
  readonly steerRetryDelayMs: number;
  readonly maxSteerStartRetries: number;
  readonly busyForkPolicy?: Partial<BusyForkPolicy> | undefined;
}

const DEFAULT_SIDE_CHAT_CACHE_FORK_CONFIG: SideChatCacheForkConfig = {
  yieldTimeoutMs: DEFAULT_SIDE_CHAT_YIELD_TIMEOUT_MS,
  nativeBindTimeoutMs: DEFAULT_SIDE_CHAT_NATIVE_BIND_TIMEOUT_MS,
  steerRetryDelayMs: DEFAULT_SIDE_CHAT_STEER_RETRY_DELAY_MS,
  maxSteerStartRetries: DEFAULT_SIDE_CHAT_MAX_STEER_START_RETRIES,
};

export class SideChatCacheForkConfigOverride extends Context.Reference<
  Partial<SideChatCacheForkConfig> | undefined
>("t3/orchestration-v2/SideChatCacheForkConfigOverride", {
  defaultValue: () => undefined,
}) {}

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

function resolveBusyForkPolicy(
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

function computeActiveTurnAgeMs(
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

function sideChatYieldStrategy(
  driver: ProviderDriverKind | string | null,
  outcome: "continue" | "override" | "fallback",
): SideChatCacheForkStrategy {
  if (driver === ANTIGRAVITY_DRIVER) {
    if (outcome === "continue") return "antigravity_yield_fork_continue";
    if (outcome === "override") return "antigravity_yield_fork_override_detected";
    return "antigravity_yield_fallback";
  }
  if (outcome === "continue") return "yield_fork_continue";
  if (outcome === "override") return "yield_fork_override_detected";
  return "yield_fallback";
}

function isCancelledBeforeStart(run: OrchestrationV2Run): boolean {
  return run.status === "cancelled" && run.startedAt === null;
}

function detectMainThreadOverride(input: {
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

export type SideChatCacheForkSkipReason =
  | "verifier_thread"
  | "not_side_chat"
  | "fresh_context"
  | "maintenance_command"
  | "steer_or_restart_mode"
  | "already_started"
  | "no_pending_fork_transfer"
  | "provider_mismatch"
  | "source_unavailable"
  | "native_fork_unsupported"
  | "native_fork_direct"
  | "busy_native_supported"
  | "busy_non_yieldable_driver"
  | "parent_maintenance_run"
  | "parent_pending_runtime_request";

export type SideChatCacheForkNeed =
  | {
      readonly action: "passthrough";
      readonly reason: SideChatCacheForkSkipReason;
    }
  | {
      readonly action: "direct_affinity_only";
      readonly sourceThreadId: ThreadId;
      readonly pendingForkTransfer: OrchestrationV2ContextTransfer;
      readonly driver: ProviderDriverKind | null;
      readonly sourceWasBusy: boolean;
      readonly reanchorRun: OrchestrationV2Run | null;
    }
  | {
      readonly action: "wait_for_settling_parent";
      readonly sourceThreadId: ThreadId;
      readonly pendingForkTransfer: OrchestrationV2ContextTransfer;
      readonly activeRun: OrchestrationV2Run;
      readonly driver: ProviderDriverKind | null;
    }
  | {
      readonly action: "yield_and_fork";
      readonly sourceThreadId: ThreadId;
      readonly pendingForkTransfer: OrchestrationV2ContextTransfer;
      readonly activeRun: OrchestrationV2Run;
      readonly driver: ProviderDriverKind | null;
    };

export interface SideChatCacheForkEvaluationInput {
  readonly thread: Pick<
    OrchestrationV2AppThread,
    "id" | "lineage" | "modelSelection" | "providerInstanceId"
  >;
  readonly targetRuns: ReadonlyArray<OrchestrationV2Run>;
  readonly contextTransfers: ReadonlyArray<OrchestrationV2ContextTransfer>;
  readonly targetModelSelection: ModelSelection;
  readonly dispatchModeType?:
    | Extract<
        OrchestrationV2ServerCommand,
        { readonly type: "message.dispatch" }
      >["dispatchMode"]["type"]
    | undefined;
  readonly supersedesForkTransfer?: boolean | undefined;
  readonly isMaintenanceCommand?: boolean | undefined;
  readonly sourceThread: Pick<
    OrchestrationV2AppThread,
    "id" | "providerInstanceId" | "activeProviderThreadId" | "deletedAt" | "archivedAt"
  > | null;
  readonly sourceRuns: ReadonlyArray<OrchestrationV2Run>;
  readonly sourceProviderThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
  readonly sourceProviderTurns: ReadonlyArray<OrchestrationV2ProviderTurn>;
  readonly sourceAttempts: ReadonlyArray<OrchestrationV2RunAttempt>;
  readonly sourceProviderSessions: ReadonlyArray<OrchestrationV2ProviderSession>;
  readonly sourceMessages?:
    | ReadonlyArray<
        Pick<OrchestrationV2ConversationMessage, "id" | "text" | "attachments"> & {
          readonly runId?: RunId | null | undefined;
        }
      >
    | undefined;
  readonly sourceTurnItems?: ReadonlyArray<OrchestrationV2TurnItem> | undefined;
  readonly sourceRuntimeRequests?:
    | ReadonlyArray<Pick<OrchestrationV2RuntimeRequest, "status">>
    | undefined;
  readonly sourceDriver?: ProviderDriverKind | null | undefined;
  readonly fallbackCapabilities?: OrchestrationV2ProviderCapabilities | undefined;
  readonly busyForkStrategy?: BusyForkStrategy | undefined;
  readonly busyForkPolicy?: Partial<BusyForkPolicy> | undefined;
  readonly nowMs?: number | undefined;
  readonly activeTurnAgeMs?: number | undefined;
  readonly estimatedNewTokens?: number | undefined;
  readonly allowPortableFallback?: boolean | undefined;
}

export type SideChatCacheForkStrategy =
  | "passthrough"
  | "direct_affinity_only"
  | "settling_parent_reanchor"
  | "yield_fork_continue"
  | "yield_fork_override_detected"
  | "yield_fallback"
  | "antigravity_yield_fork_continue"
  | "antigravity_yield_fork_override_detected"
  | "antigravity_yield_fallback";

export interface SideChatCacheForkDispatchOutcome {
  readonly dispatch: Orchestrator.OrchestratorV2DispatchResult;
  readonly strategy: SideChatCacheForkStrategy;
  readonly skipReason: SideChatCacheForkSkipReason | null;
  readonly sourceThreadId: ThreadId | null;
  readonly preferredAccount: string | null;
  readonly reanchoredSourceRunId: RunId | null;
  readonly yieldedRunId: RunId | null;
  readonly waitedForNativeBind: boolean;
  readonly nativeBindTimedOut: boolean;
  readonly resumedMainThread: boolean;
  readonly continueSkippedReason: CachePreservingForkContinueSkipReason | null;
}

export type SideChatMessageDispatchCommand = Extract<
  OrchestrationV2ServerCommand,
  { readonly type: "message.dispatch" }
>;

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
  readonly asSubagent?: boolean | undefined;
  readonly attachParentThreadId?: ThreadId | undefined;
  readonly initialMessage?: CachePreservingForkInitialMessage | undefined;
};

export type CachePreservingForkOutcome = CachePreservingForkResult & {
  readonly initialRunStatus?: OrchestrationV2Run["status"] | undefined;
};

function latestExecutedNonRolledBackRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
): OrchestrationV2Run | undefined {
  return runs
    .filter(
      (run) =>
        run.status !== "queued" &&
        run.status !== "rolled_back" &&
        !(run.status === "cancelled" && run.startedAt === null),
    )
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

function latestSteerableRun(records: {
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>;
}): OrchestrationV2Run | undefined {
  return records.runs
    .filter(
      (run) =>
        run.status === "running" &&
        run.activeAttemptId !== null &&
        records.providerTurns.some(
          (turn) => turn.runAttemptId === run.activeAttemptId && turn.status === "running",
        ),
    )
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

function findPendingForkTransfer(
  targetThreadId: ThreadId,
  contextTransfers: ReadonlyArray<OrchestrationV2ContextTransfer>,
): OrchestrationV2ContextTransfer | undefined {
  return contextTransfers.find(
    (transfer) =>
      transfer.type === "fork" &&
      transfer.targetThreadId === targetThreadId &&
      transfer.status === "pending" &&
      transfer.targetRunId === null,
  );
}

function isReanchorableIdleRun(input: {
  readonly run: OrchestrationV2Run;
  readonly targetInstanceId: ProviderInstanceId;
  readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
  readonly attempts: ReadonlyArray<OrchestrationV2RunAttempt>;
}): boolean {
  if (input.run.status !== "completed" && input.run.status !== "waiting") {
    return false;
  }
  if (input.run.providerInstanceId !== input.targetInstanceId) {
    return false;
  }
  const pt = providerThreadForRun(
    { providerThreads: input.providerThreads, attempts: input.attempts },
    input.run,
  );
  return pt?.nativeThreadRef?.strength === "strong";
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

export function evaluateSideChatCacheForkNeed(
  input: SideChatCacheForkEvaluationInput,
): SideChatCacheForkNeed {
  if (input.thread.id.startsWith("t3-verifier:")) {
    return { action: "passthrough", reason: "verifier_thread" };
  }
  if (input.thread.lineage.sideChat !== true) {
    return { action: "passthrough", reason: "not_side_chat" };
  }
  if (input.supersedesForkTransfer === true) {
    return { action: "passthrough", reason: "fresh_context" };
  }
  if (input.isMaintenanceCommand === true) {
    return { action: "passthrough", reason: "maintenance_command" };
  }
  if (input.dispatchModeType === "steer_active" || input.dispatchModeType === "restart_active") {
    return { action: "passthrough", reason: "steer_or_restart_mode" };
  }
  if (input.targetRuns.length > 0) {
    return { action: "passthrough", reason: "already_started" };
  }

  const pendingForkTransfer = findPendingForkTransfer(input.thread.id, input.contextTransfers);
  if (pendingForkTransfer === undefined) {
    return { action: "passthrough", reason: "no_pending_fork_transfer" };
  }

  const targetInstanceId = input.targetModelSelection.instanceId;
  if (
    pendingForkTransfer.sourceProviderInstanceId === null ||
    pendingForkTransfer.sourceProviderInstanceId !== targetInstanceId
  ) {
    return { action: "passthrough", reason: "provider_mismatch" };
  }

  if (input.sourceThread === null || input.sourceThread.deletedAt !== null) {
    return { action: "passthrough", reason: "source_unavailable" };
  }

  const sourceRecords = {
    providerThreads: input.sourceProviderThreads,
    providerTurns: input.sourceProviderTurns,
    attempts: input.sourceAttempts,
  };
  const activeRun = input.sourceRuns.findLast(isActiveRun);
  const sourceRun =
    pendingForkTransfer.sourcePoint.runId === undefined
      ? null
      : (input.sourceRuns.find((run) => run.id === pendingForkTransfer.sourcePoint.runId) ?? null);
  const activeSourceProviderThread =
    (activeRun === undefined ? undefined : providerThreadForRun(sourceRecords, activeRun)) ??
    (sourceRun === null ? undefined : providerThreadForRun(sourceRecords, sourceRun)) ??
    input.sourceProviderThreads.find(
      (pt) => pt.id === input.sourceThread?.activeProviderThreadId,
    ) ??
    input.sourceProviderThreads.at(-1);
  const driver: ProviderDriverKind | null =
    input.sourceDriver ?? activeSourceProviderThread?.driver ?? null;

  const matchedSession = input.sourceProviderSessions.find(
    (session) =>
      session.id === activeSourceProviderThread?.providerSessionId &&
      session.providerInstanceId === targetInstanceId,
  );
  const negotiatedCapabilities = matchedSession?.capabilities;
  const effectiveCapabilities = negotiatedCapabilities ?? input.fallbackCapabilities;

  // Negotiated session capabilities are authoritative; static ACP capabilities keep canForkThread false until session init.
  if (negotiatedCapabilities !== undefined) {
    if (
      !negotiatedCapabilities.threads.canForkThread ||
      negotiatedCapabilities.identity.nativeThreadIds !== "strong"
    ) {
      return { action: "passthrough", reason: "native_fork_unsupported" };
    }
  } else if (effectiveCapabilities !== undefined && driver !== ANTIGRAVITY_DRIVER) {
    if (
      !effectiveCapabilities.threads.canForkThread ||
      effectiveCapabilities.identity.nativeThreadIds !== "strong"
    ) {
      return { action: "passthrough", reason: "native_fork_unsupported" };
    }
  }

  if (activeRun === undefined) {
    if (driver !== ANTIGRAVITY_DRIVER) {
      return { action: "passthrough", reason: "native_fork_direct" };
    }
    const latestHeadRun = latestExecutedNonRolledBackRun(input.sourceRuns);
    const needsIdleReanchor =
      latestHeadRun !== undefined &&
      (sourceRun === null ||
        (sourceRun.ordinal < latestHeadRun.ordinal &&
          effectiveCapabilities?.threads.canForkFromTurn !== true)) &&
      isReanchorableIdleRun({
        run: latestHeadRun,
        targetInstanceId,
        providerThreads: input.sourceProviderThreads,
        attempts: input.sourceAttempts,
      });
    return {
      action: "direct_affinity_only",
      sourceThreadId: pendingForkTransfer.sourceThreadId,
      pendingForkTransfer,
      driver,
      sourceWasBusy: false,
      reanchorRun: needsIdleReanchor ? latestHeadRun : null,
    };
  }

  const sourceProviderTurn =
    sourceRun === null ? undefined : providerTurnForRun(sourceRecords, sourceRun);
  const latestDone = latestForkableRun(input.sourceRuns);
  const effectiveCapabilitiesForRoute =
    negotiatedCapabilities ?? (driver === ANTIGRAVITY_DRIVER ? undefined : effectiveCapabilities);
  const canForkWhileSourceRunning = resolveCanForkWhileSourceRunning({
    driver,
    capabilities: effectiveCapabilitiesForRoute,
    hasNativeTurnBoundary: sourceProviderTurn?.nativeTurnRef != null,
    hasForkableSourceRun: latestDone !== undefined,
  });
  const activeTurnAgeMs =
    input.activeTurnAgeMs ??
    (input.nowMs === undefined ? 0 : computeActiveTurnAgeMs(activeRun, input.nowMs));
  const estimatedNewTokens =
    input.estimatedNewTokens ??
    estimateActiveTurnNewTokens(
      {
        runs: input.sourceRuns,
        providerTurns: input.sourceProviderTurns,
        messages: input.sourceMessages,
        turnItems: input.sourceTurnItems,
      },
      activeRun,
    );
  const route = decideBusyForkExecutionRoute({
    providerDriver: driver,
    canForkWhileSourceRunning,
    sourceBusy: true,
    strategy: input.busyForkStrategy,
    policy: input.busyForkPolicy,
    activeTurnAgeMs,
    estimatedNewTokens,
    allowPortableFallback: input.allowPortableFallback,
  });

  if (route === "direct_busy") {
    if (driver === ANTIGRAVITY_DRIVER) {
      return {
        action: "direct_affinity_only",
        sourceThreadId: pendingForkTransfer.sourceThreadId,
        pendingForkTransfer,
        driver,
        sourceWasBusy: true,
        reanchorRun: null,
      };
    }
    return { action: "passthrough", reason: "busy_native_supported" };
  }

  if (route !== "yield_then_fork") {
    return { action: "passthrough", reason: "busy_non_yieldable_driver" };
  }

  if (
    negotiatedCapabilities !== undefined &&
    !negotiatedCapabilities.turns.supportsActiveSteering &&
    driver !== ANTIGRAVITY_DRIVER
  ) {
    return { action: "passthrough", reason: "busy_non_yieldable_driver" };
  }

  if (activeRun.status === "waiting") {
    return {
      action: "wait_for_settling_parent",
      sourceThreadId: pendingForkTransfer.sourceThreadId,
      pendingForkTransfer,
      activeRun,
      driver,
    };
  }

  const activeMessage = input.sourceMessages?.find(
    (message) => message.id === activeRun.userMessageId,
  );
  if (activeMessage !== undefined && isNativeMaintenanceCommand(activeMessage)) {
    return { action: "passthrough", reason: "parent_maintenance_run" };
  }

  if (input.sourceRuntimeRequests?.some((request) => request.status === "pending")) {
    return { action: "passthrough", reason: "parent_pending_runtime_request" };
  }

  return {
    action: "yield_and_fork",
    sourceThreadId: pendingForkTransfer.sourceThreadId,
    pendingForkTransfer,
    activeRun,
    driver,
  };
}

export interface SideChatCacheForkServiceShape {
  /**
   * Cache-preserving fork helper shared by postbox triage/escalation, `mode: "fork"`,
   * handoffs, reminders, and side-chats. Propagates CLIProxy account affinity and
   * coordinates busy-thread yield-fork-continue when required by policy or driver.
   */
  readonly forkPreservingCache: (
    input: CachePreservingForkRequest,
  ) => Effect.Effect<CachePreservingForkOutcome, CachePreservingForkError>;

  /**
   * Drop-in wrapper for `message.dispatch` in `ThreadManagementService.dispatch`.
   * Intercepts first-turn side chats to preserve prompt cache without failing `/side`.
   */
  readonly dispatchMessage: <E, R>(
    command: SideChatMessageDispatchCommand,
    dispatchInner: () => Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, E, R>,
  ) => Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, E, R>;

  /** Same as `dispatchMessage`, also returning structured outcome metadata for tests and diagnostics. */
  readonly dispatchMessageWithOutcome: <E, R>(
    command: SideChatMessageDispatchCommand,
    dispatchInner: () => Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, E, R>,
  ) => Effect.Effect<SideChatCacheForkDispatchOutcome, E, R>;
}

export class SideChatCacheForkService extends Context.Service<
  SideChatCacheForkService,
  SideChatCacheForkServiceShape
>()("t3/orchestration-v2/SideChatCacheForkService") {}

const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const threadDispatch = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const pinStore = yield* CliproxyAccountPinStore;
  const random = yield* Effect.serviceOption(SecureRandom.SecureRandom);
  const configOverride = yield* SideChatCacheForkConfigOverride;
  const providerRegistry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const forkCacheMonitor = yield* Effect.serviceOption(ForkCacheMonitor.ForkCacheMonitor);
  const serverSettings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const workspaceProfiles = Option.getOrUndefined(
    yield* Effect.serviceOption(WorkspaceProfileService.WorkspaceProfileService),
  );
  const yieldLocks = yield* KeyedLock.make<ThreadId>();
  let fallbackTokenSequence = 0;

  const nextToken = (prefix: string) =>
    Option.isSome(random)
      ? random.value.randomBytes(8).pipe(Effect.map((bytes) => `${prefix}:${Hex.encode(bytes)}`))
      : DateTime.now.pipe(
          Effect.map((now) => {
            fallbackTokenSequence += 1;
            return `${prefix}:${DateTime.toEpochMillis(now)}:${fallbackTokenSequence}`;
          }),
        );

  const resolveConfig = Effect.fn("SideChatCacheForkService.resolveConfig")(function* () {
    const env = yield* HostProcess.Environment;
    const envYieldTimeoutMs = parseEnvPositiveInt(
      env[SIDE_CHAT_CACHE_FORK_YIELD_TIMEOUT_MS_ENV],
      100,
    );
    const envNativeBindTimeoutMs = parseEnvPositiveInt(
      env[SIDE_CHAT_CACHE_FORK_NATIVE_BIND_TIMEOUT_MS_ENV],
      100,
    );
    return {
      yieldTimeoutMs:
        configOverride?.yieldTimeoutMs ??
        envYieldTimeoutMs ??
        DEFAULT_SIDE_CHAT_CACHE_FORK_CONFIG.yieldTimeoutMs,
      nativeBindTimeoutMs:
        configOverride?.nativeBindTimeoutMs ??
        envNativeBindTimeoutMs ??
        DEFAULT_SIDE_CHAT_CACHE_FORK_CONFIG.nativeBindTimeoutMs,
      steerRetryDelayMs:
        configOverride?.steerRetryDelayMs ?? DEFAULT_SIDE_CHAT_CACHE_FORK_CONFIG.steerRetryDelayMs,
      maxSteerStartRetries:
        configOverride?.maxSteerStartRetries ??
        DEFAULT_SIDE_CHAT_CACHE_FORK_CONFIG.maxSteerStartRetries,
    } satisfies SideChatCacheForkConfig;
  });

  const resolveEffectiveBusyForkPolicy = Effect.fn(
    "SideChatCacheForkService.resolveEffectiveBusyForkPolicy",
  )(function* (overridePolicy?: Partial<BusyForkPolicy> | undefined) {
    const settingsPolicy = Option.isSome(serverSettings)
      ? yield* serverSettings.value.getSettings.pipe(
          Effect.map((current) => current.busyForkPolicy),
          Effect.orElseSucceed(() => DEFAULT_BUSY_FORK_POLICY),
        )
      : DEFAULT_BUSY_FORK_POLICY;
    return resolveBusyForkPolicy(
      resolveBusyForkPolicy(settingsPolicy, configOverride?.busyForkPolicy),
      overridePolicy,
    );
  });

  const resolvePreferredAccount = Effect.fn("SideChatCacheForkService.resolvePreferredAccount")(
    function* (sourceThreadId: ThreadId) {
      const resolved = yield* pinStore
        .resolveBoundAccount(sourceThreadId)
        .pipe(Effect.orElseSucceed(() => undefined));
      return resolved ?? pinStore.getPinnedAccount(sourceThreadId) ?? null;
    },
  );

  const loadSourceStateOrNull = Effect.fn("SideChatCacheForkService.loadSourceStateOrNull")(
    function* (sourceThreadId: ThreadId) {
      return yield* orchestrator
        .getThreadRecords(sourceThreadId, [
          "runs",
          "attempts",
          "providerThreads",
          "providerTurns",
          "providerSessions",
          "messages",
          "turnItems",
          "runtimeRequests",
        ])
        .pipe(Effect.orElseSucceed(() => null));
    },
  );

  const loadSourceStateOrFail = Effect.fn("SideChatCacheForkService.loadSourceStateOrFail")(
    function* (sourceThreadId: ThreadId) {
      const records = yield* orchestrator
        .getThreadRecords(sourceThreadId, [
          "runs",
          "attempts",
          "providerThreads",
          "providerTurns",
          "providerSessions",
          "messages",
          "turnItems",
          "runtimeRequests",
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
    },
  );

  type SourceRecords = NonNullable<Effect.Success<ReturnType<typeof loadSourceStateOrNull>>>;

  const registerForkWithMonitor = Effect.fn("SideChatCacheForkService.registerForkWithMonitor")(
    function* (input: {
      readonly forkThreadId: ThreadId;
      readonly parentThreadId: ThreadId;
      readonly forkKind: ForkKind;
      readonly preferredAccount: string | null;
      readonly parentContextTokens: number | null;
      readonly sourcePoint: OrchestrationV2ContextSourcePoint | null;
      readonly driver: ProviderDriverKind | null;
    }) {
      if (Option.isNone(forkCacheMonitor)) return;
      yield* forkCacheMonitor.value.registerFork(input).pipe(Effect.ignore);
    },
  );

  const waitForParentRunToSettle = Effect.fn("SideChatCacheForkService.waitForParentRunToSettle")(
    function* (input: {
      readonly sourceThreadId: ThreadId;
      readonly runId: RunId;
      readonly afterSequence: number;
      readonly timeoutMs: number;
      readonly acceptWaiting: boolean;
    }): Effect.fn.Return<{
      readonly run: OrchestrationV2Run | null;
      readonly timedOut: boolean;
      readonly deleted: boolean;
    }> {
      const isSettledStatus = (status: OrchestrationV2Run["status"]) =>
        status === "completed" ||
        (input.acceptWaiting && status === "waiting") ||
        status === "failed" ||
        status === "interrupted" ||
        status === "cancelled" ||
        status === "rolled_back";

      const readCurrent = () =>
        orchestrator.getThreadRecords(input.sourceThreadId, ["runs"]).pipe(
          Effect.map((records) => {
            if (records.thread.deletedAt !== null) {
              return { run: null, settled: true, deleted: true };
            }
            const run = records.runs.find((candidate) => candidate.id === input.runId) ?? null;
            if (run === null) {
              return { run: null, settled: true, deleted: false };
            }
            return { run, settled: isSettledStatus(run.status), deleted: false };
          }),
        );

      const initial = yield* readCurrent().pipe(
        Effect.orElseSucceed(() => ({ run: null, settled: false, deleted: false })),
      );
      if (initial.settled) {
        return { run: initial.run, timedOut: false, deleted: initial.deleted };
      }

      const eventStream = Stream.mergeAll(
        (["run.updated", "thread.deleted"] as const).map((eventType) =>
          orchestrator.streamStoredEventsFrom({
            threadId: input.sourceThreadId,
            afterSequence: input.afterSequence,
            eventType,
          }),
        ),
        { concurrency: "unbounded" },
      ).pipe(
        Stream.filter((stored) => {
          if (stored.event.type === "thread.deleted") return true;
          if (stored.event.type === "run.updated") {
            return (
              stored.event.payload.id === input.runId &&
              isSettledStatus(stored.event.payload.status)
            );
          }
          return false;
        }),
        Stream.map((stored) =>
          stored.event.type === "thread.deleted"
            ? { run: null, deleted: true }
            : stored.event.type === "run.updated"
              ? { run: stored.event.payload, deleted: false }
              : { run: null, deleted: false },
        ),
        Stream.runHead,
      );

      const awaitedExit = yield* Effect.exit(
        eventStream.pipe(Effect.timeoutOption(Duration.millis(Math.max(1, input.timeoutMs)))),
      );
      if (Exit.isFailure(awaitedExit)) {
        if (Cause.hasInterruptsOnly(awaitedExit.cause)) {
          return yield* Effect.interrupt;
        }
        yield* Effect.logWarning(
          "SideChatCacheForkService parent wait stream failed; rechecking projection",
          {
            sourceThreadId: input.sourceThreadId,
            runId: input.runId,
            cause: awaitedExit.cause,
          },
        );
        const latest = yield* readCurrent().pipe(
          Effect.orElseSucceed(() => ({ run: null, settled: false, deleted: false })),
        );
        return { run: latest.run, timedOut: !latest.settled, deleted: latest.deleted };
      }

      const awaited = awaitedExit.value;
      if (Option.isNone(awaited) || Option.isNone(awaited.value)) {
        const latest = yield* readCurrent().pipe(
          Effect.orElseSucceed(() => ({ run: null, settled: false, deleted: false })),
        );
        return { run: latest.run, timedOut: !latest.settled, deleted: latest.deleted };
      }

      return {
        run: awaited.value.value.run,
        timedOut: false,
        deleted: awaited.value.value.deleted,
      };
    },
  );

  const waitForSideChatNativeForkBind = Effect.fn(
    "SideChatCacheForkService.waitForSideChatNativeForkBind",
  )(function* (input: {
    readonly targetThreadId: ThreadId;
    readonly runId: RunId;
    readonly afterSequence: number;
    readonly timeoutMs: number;
  }): Effect.fn.Return<{
    readonly bound: boolean;
    readonly timedOut: boolean;
  }> {
    const isRunPastStarting = (status: OrchestrationV2Run["status"]) =>
      status !== "preparing" && status !== "queued" && status !== "starting";

    const isAlreadyBound = () =>
      orchestrator
        .getThreadRecords(input.targetThreadId, ["runs", "providerThreads", "contextTransfers"])
        .pipe(
          Effect.map((records) => {
            if (records.thread.deletedAt !== null) return true;
            const run = records.runs.find((candidate) => candidate.id === input.runId);
            if (run !== undefined && isRunPastStarting(run.status)) return true;
            const providerThread =
              run?.providerThreadId == null
                ? undefined
                : records.providerThreads.find((pt) => pt.id === run.providerThreadId);
            if (providerThread?.nativeThreadRef != null) return true;
            const transfer = records.contextTransfers.find(
              (candidate) =>
                candidate.type === "fork" &&
                candidate.targetThreadId === input.targetThreadId &&
                (candidate.targetRunId === input.runId || candidate.targetRunId === null),
            );
            if (transfer !== undefined && transfer.status !== "pending") return true;
            return false;
          }),
          Effect.orElseSucceed(() => false),
        );

    if (yield* isAlreadyBound()) {
      return { bound: true, timedOut: false };
    }

    const eventStream = Stream.mergeAll(
      (
        [
          "provider-thread.updated",
          "context-transfer.updated",
          "run.updated",
          "thread.deleted",
        ] as const
      ).map((eventType) =>
        orchestrator.streamStoredEventsFrom({
          threadId: input.targetThreadId,
          afterSequence: input.afterSequence,
          eventType,
        }),
      ),
      { concurrency: "unbounded" },
    ).pipe(
      Stream.filter(({ event }) => {
        switch (event.type) {
          case "thread.deleted":
            return true;
          case "provider-thread.updated":
            return (
              event.payload.appThreadId === input.targetThreadId &&
              event.payload.nativeThreadRef !== null
            );
          case "context-transfer.updated":
            return (
              event.payload.type === "fork" &&
              event.payload.targetThreadId === input.targetThreadId &&
              event.payload.status !== "pending"
            );
          case "run.updated":
            return event.payload.id === input.runId && isRunPastStarting(event.payload.status);
          default:
            return false;
        }
      }),
      Stream.runHead,
    );

    const awaitedExit = yield* Effect.exit(
      eventStream.pipe(Effect.timeoutOption(Duration.millis(Math.max(1, input.timeoutMs)))),
    );
    if (Exit.isFailure(awaitedExit)) {
      if (Cause.hasInterruptsOnly(awaitedExit.cause)) {
        return yield* Effect.interrupt;
      }
      yield* Effect.logWarning(
        "SideChatCacheForkService native bind wait stream failed; proceeding to resume parent",
        {
          targetThreadId: input.targetThreadId,
          runId: input.runId,
          cause: awaitedExit.cause,
        },
      );
      const bound = yield* isAlreadyBound();
      return { bound, timedOut: !bound };
    }

    const awaited = awaitedExit.value;
    if (Option.isNone(awaited) || Option.isNone(awaited.value)) {
      const bound = yield* isAlreadyBound();
      return { bound, timedOut: !bound };
    }

    return { bound: true, timedOut: false };
  });

  const maybeSendContinueToParent = Effect.fn("SideChatCacheForkService.maybeSendContinueToParent")(
    function* (params: {
      readonly sourceThreadId: ThreadId;
      readonly yieldedRun: Pick<OrchestrationV2Run, "id" | "ordinal">;
      readonly yieldMessageId: MessageId;
      readonly baselineUserMessageIds: ReadonlySet<string>;
      readonly tokenPrefix: "cache-fork" | "side-chat-fork";
    }): Effect.fn.Return<{
      readonly resumedMainThread: boolean;
      readonly continueSkippedReason: CachePreservingForkContinueSkipReason | null;
    }> {
      const latest = yield* orchestrator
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
        yield* Effect.logInfo(
          "Skipping post-fork continue on parent thread due to override/state",
          {
            sourceThreadId: params.sourceThreadId,
            yieldedRunId: params.yieldedRun.id,
            skipReason,
          },
        );
        return {
          resumedMainThread: false,
          continueSkippedReason: skipReason,
        };
      }

      const continueCommandId = CommandId.make(yield* nextToken(`${params.tokenPrefix}:continue`));
      const continueMessageId = MessageId.make(
        yield* nextToken(`${params.tokenPrefix}:continue-msg`),
      );
      const sendExit = yield* Effect.exit(
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: continueCommandId,
          threadId: params.sourceThreadId,
          messageId: continueMessageId,
          text: RESUME_AFTER_FORK_PROMPT,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          explicitQueue: true,
          createdBy: "system",
          creationSource: "server",
        }),
      );
      if (Exit.isFailure(sendExit)) {
        yield* Effect.logWarning("Failed to send post-fork continue to yielded parent thread", {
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
    },
  );

  // Guarantees a yielded parent is resumed (unless overridden) even on fork error or interruption.
  const makePostYieldResumer = (params: {
    readonly sourceThreadId: ThreadId;
    readonly yieldedRun: Pick<OrchestrationV2Run, "id" | "ordinal">;
    readonly yieldMessageId: MessageId;
    readonly baselineUserMessageIds: ReadonlySet<string>;
    readonly tokenPrefix: "cache-fork" | "side-chat-fork";
  }) => {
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
        return maybeSendContinueToParent(params).pipe(
          Effect.tap((outcome) =>
            Effect.sync(() => {
              resumeResult = outcome;
            }),
          ),
          Effect.asVoid,
        );
      }),
    );

    return {
      ensureResumeIfStillNeeded,
      getResumeResult: () => resumeResult,
    };
  };

  type SteerYieldOutcome =
    | {
        readonly kind: "waiting_settled";
        readonly waited: {
          readonly run: OrchestrationV2Run | null;
          readonly timedOut: boolean;
          readonly deleted: boolean;
        };
        readonly settledRun: OrchestrationV2Run;
      }
    | {
        readonly kind: "became_idle";
        readonly records: SourceRecords;
      }
    | { readonly kind: "source_deleted" }
    | {
        readonly kind: "steer_failed";
        readonly activeRun: OrchestrationV2Run;
        readonly cause: Cause.Cause<unknown>;
      }
    | {
        readonly kind: "never_steerable";
        readonly activeRun: OrchestrationV2Run;
      }
    | {
        readonly kind: "timed_out";
        readonly activeRun: OrchestrationV2Run;
      }
    | {
        readonly kind: "interrupted";
        readonly settledRun: OrchestrationV2Run;
      }
    | {
        readonly kind: "failed_status";
        readonly settledRun: OrchestrationV2Run;
      }
    | {
        readonly kind: "yielded";
        readonly settledRun: OrchestrationV2Run;
        readonly yieldMessageId: MessageId;
        readonly baselineUserMessageIds: ReadonlySet<string>;
      };

  const steerParentAndWaitForYield = Effect.fn(
    "SideChatCacheForkService.steerParentAndWaitForYield",
  )(function* (params: {
    readonly sourceThreadId: ThreadId;
    readonly initialRecords: SourceRecords | null;
    readonly initialActiveRun: OrchestrationV2Run;
    readonly tokenPrefix: "cache-fork" | "side-chat-fork";
    readonly yieldTimeoutMs: number;
    readonly steerRetryDelayMs: number;
    readonly maxSteerStartRetries: number;
    readonly acceptWaitingOnYield: boolean;
  }): Effect.fn.Return<SteerYieldOutcome> {
    const baselineUserMessageIds = new Set<string>(
      (params.initialRecords?.messages ?? [])
        .filter((message) => message.role === "user")
        .map((message) => message.id),
    );

    const waitForSettlingRun = Effect.fn("SideChatCacheForkService.waitForSettlingRun")(function* (
      waitingRun: OrchestrationV2Run,
    ): Effect.fn.Return<SteerYieldOutcome> {
      const waitAfterSequence = yield* orchestrator
        .getThreadEventSequence(params.sourceThreadId)
        .pipe(Effect.orElseSucceed(() => 0));
      const waited = yield* waitForParentRunToSettle({
        sourceThreadId: params.sourceThreadId,
        runId: waitingRun.id,
        afterSequence: waitAfterSequence,
        timeoutMs: params.yieldTimeoutMs,
        acceptWaiting: false,
      });
      return {
        kind: "waiting_settled" as const,
        waited,
        settledRun: waited.run ?? waitingRun,
      };
    });

    if (params.initialActiveRun.status === "waiting") {
      return yield* waitForSettlingRun(params.initialActiveRun);
    }

    const yieldCommandId = CommandId.make(yield* nextToken(`${params.tokenPrefix}:yield`));
    const yieldMessageId = MessageId.make(yield* nextToken(`${params.tokenPrefix}:yield-msg`));

    let steerSent = false;
    let yieldedTargetRun: OrchestrationV2Run = params.initialActiveRun;
    let yieldAfterSequence = 0;

    for (let attempt = 0; attempt <= params.maxSteerStartRetries; attempt += 1) {
      const currentSource =
        attempt === 0 && params.initialRecords !== null
          ? params.initialRecords
          : yield* loadSourceStateOrNull(params.sourceThreadId);
      if (currentSource === null || currentSource.thread.deletedAt !== null) {
        return { kind: "source_deleted" as const };
      }

      const currentActive = currentSource.runs.findLast(isActiveRun);
      if (currentActive === undefined) {
        return { kind: "became_idle" as const, records: currentSource };
      }
      if (currentActive.status === "waiting") {
        return yield* waitForSettlingRun(currentActive);
      }

      const steerable = latestSteerableRun(currentSource);
      if (steerable !== undefined) {
        const afterSequence = yield* orchestrator
          .getThreadEventSequence(params.sourceThreadId)
          .pipe(Effect.orElseSucceed(() => 0));
        const steerCommandId = CommandId.make(
          attempt === 0 ? yieldCommandId : `${yieldCommandId}:retry-${attempt}`,
        );
        const steerExit = yield* Effect.exit(
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: steerCommandId,
            threadId: params.sourceThreadId,
            messageId: yieldMessageId,
            text: YIELD_TO_FORK_PROMPT,
            attachments: [],
            modelSelection: steerable.modelSelection,
            dispatchMode: {
              type: "steer_active",
              targetRunId: steerable.id,
            },
            createdBy: "system",
            creationSource: "server",
          }),
        );
        if (Exit.isSuccess(steerExit)) {
          const createdYieldRun = steerExit.value.storedEvents.find(
            (stored) => stored.event.type === "run.created",
          );
          yieldedTargetRun =
            createdYieldRun?.event.type === "run.created"
              ? createdYieldRun.event.payload
              : steerable;
          yieldAfterSequence = afterSequence;
          steerSent = true;
          break;
        }
        if (Cause.hasInterruptsOnly(steerExit.cause)) {
          return yield* Effect.interrupt;
        }
        const rechecked = yield* loadSourceStateOrNull(params.sourceThreadId);
        if (rechecked === null || rechecked.thread.deletedAt !== null) {
          return { kind: "source_deleted" as const };
        }
        const recheckedActive = rechecked.runs.findLast(isActiveRun);
        if (recheckedActive === undefined) {
          return { kind: "became_idle" as const, records: rechecked };
        }
        if (recheckedActive.status === "waiting") {
          return yield* waitForSettlingRun(recheckedActive);
        }
        return {
          kind: "steer_failed" as const,
          activeRun: steerable,
          cause: steerExit.cause,
        };
      }

      if (attempt < params.maxSteerStartRetries) {
        yield* Effect.sleep(Duration.millis(params.steerRetryDelayMs));
      }
    }

    if (!steerSent) {
      return { kind: "never_steerable" as const, activeRun: params.initialActiveRun };
    }

    const waited = yield* waitForParentRunToSettle({
      sourceThreadId: params.sourceThreadId,
      runId: yieldedTargetRun.id,
      afterSequence: yieldAfterSequence,
      timeoutMs: params.yieldTimeoutMs,
      acceptWaiting: params.acceptWaitingOnYield,
    });
    if (waited.timedOut) {
      return { kind: "timed_out" as const, activeRun: yieldedTargetRun };
    }
    if (waited.deleted) {
      return { kind: "source_deleted" as const };
    }

    const settledRun = waited.run ?? yieldedTargetRun;
    if (settledRun.status === "interrupted" || settledRun.status === "cancelled") {
      return { kind: "interrupted" as const, settledRun };
    }
    if (settledRun.status !== "completed" && settledRun.status !== "waiting") {
      return { kind: "failed_status" as const, settledRun };
    }

    return {
      kind: "yielded" as const,
      settledRun,
      yieldMessageId,
      baselineUserMessageIds,
    };
  });

  const executeForkAndOptionalStart = Effect.fn(
    "SideChatCacheForkService.executeForkAndOptionalStart",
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
        clearThreadAccountPin(pinStore, targetThreadId);
      }
    });

    const forkDispatchEffect = orchestrator.dispatch({
      type: "thread.fork",
      commandId: forkCommandId,
      sourceThreadId: input.threadId,
      targetThreadId,
      sourcePoint: params.sourcePoint,
      ...(input.title === undefined ? {} : { title: input.title }),
      ...(input.sideChat === undefined ? {} : { sideChat: input.sideChat }),
      ...(input.asSubagent === undefined ? {} : { asSubagent: input.asSubagent }),
      createdBy,
      creationSource,
    });

    const forkDispatchExit = yield* Effect.exit(
      input.attachParentThreadId === undefined
        ? forkDispatchEffect
        : forkDispatchEffect.pipe(
            Effect.provideService(ForkAttachParentOverride, input.attachParentThreadId),
          ),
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
    if (workspaceProfiles !== undefined && input.sideChat !== true && input.asSubagent !== true) {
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

    yield* registerForkWithMonitor({
      forkThreadId: targetThreadId,
      parentThreadId: input.threadId,
      forkKind: params.forkKind,
      preferredAccount,
      parentContextTokens: params.parentContextTokens,
      sourcePoint: transferSourcePoint,
      driver: params.driver,
    });

    if (input.modelSelection !== undefined) {
      const modelCommandId = CommandId.make(yield* nextToken("cache-fork:model"));
      const commandType = modelSelectionCommandType(
        sourceThread.providerInstanceId,
        input.modelSelection,
      );
      yield* orchestrator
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
      // Dispatch directly to OrchestratorV2 so this never re-enters side-chat interception.
      const sent = yield* orchestrator
        .dispatch({
          type: "message.dispatch",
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
          ...(initialMsg.outputSchema === undefined
            ? {}
            : { outputSchema: initialMsg.outputSchema }),
          dispatchMode: { type: "queue_after_active" },
          explicitQueue: true,
          createdBy: initialMsg.createdBy ?? createdBy,
          creationSource: initialMsg.creationSource ?? creationSource,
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
      const createdRun = sent.storedEvents.find((stored) => stored.event.type === "run.created");
      if (createdRun?.event.type === "run.created") {
        initialRunId = createdRun.event.payload.id;
        initialRunStatus = createdRun.event.payload.status;
      } else {
        const targetProjection = yield* orchestrator
          .getThreadRecords(targetThreadId, ["runs", "messages"], {
            messageIds: [promptMessageId],
            runForMessageId: promptMessageId,
          })
          .pipe(Effect.orElseSucceed(() => null));
        const msg = targetProjection?.messages.find((m) => m.id === promptMessageId);
        const run =
          msg?.runId == null
            ? targetProjection?.runs.at(-1)
            : targetProjection?.runs.find((candidate) => candidate.id === msg.runId);
        initialRunId = run?.id ?? null;
        initialRunStatus = run?.status;
      }
    }

    return {
      transferId,
      initialRunId,
      initialRunStatus,
    };
  });

  const forkPreservingCache: SideChatCacheForkServiceShape["forkPreservingCache"] = Effect.fn(
    "SideChatCacheForkService.forkPreservingCache",
  )(function* (input) {
    const forkKind: ForkKind = input.forkKind ?? (input.sideChat ? "side_chat" : "fork");
    const targetThreadId =
      input.targetThreadId ?? ThreadId.make(yield* nextToken(`fork:${forkKind}`));

    return yield* yieldLocks.withLock(
      input.threadId,
      Effect.gen(function* () {
        const config = yield* resolveConfig();
        const records = yield* loadSourceStateOrFail(input.threadId);
        const sourceThread = records.thread;
        const activeProviderThread =
          records.providerThreads.find(
            (candidate) => candidate.id === sourceThread.activeProviderThreadId,
          ) ?? records.providerThreads.at(-1);
        const driver = yield* resolveDriverKind(
          providerRegistry,
          sourceThread.providerInstanceId,
          activeProviderThread?.driver,
        );
        const activeRun = records.runs.findLast(isActiveRun);
        const latestDone = latestForkableRun(records.runs);
        const latestDoneTurn =
          latestDone === undefined ? undefined : providerTurnForRun(records, latestDone);

        const defaultIdleSourcePoint = (
          run: OrchestrationV2Run | undefined,
        ): OrchestrationV2ThreadForkSourcePoint =>
          input.sourcePoint ??
          (run !== undefined && run.checkpointId === null
            ? { type: "run", runId: run.id }
            : { type: "latest_stable" });

        const finishDirect = Effect.fn("SideChatCacheForkService.finishDirect")(function* (opts: {
          readonly sourceRecords: SourceRecords;
          readonly sourcePoint: OrchestrationV2ThreadForkSourcePoint;
          readonly canonicalRun: OrchestrationV2Run | undefined;
          readonly strategy: CachePreservingForkStrategy;
          readonly sourceWasBusy: boolean;
          readonly continueSkippedReason?: CachePreservingForkContinueSkipReason | undefined;
        }) {
          const preferredAccount = yield* resolvePreferredAccount(input.threadId);
          const canonicalTurn =
            opts.canonicalRun === undefined
              ? undefined
              : providerTurnForRun(opts.sourceRecords, opts.canonicalRun);
          const forkResult = yield* executeForkAndOptionalStart({
            input,
            sourceThread: opts.sourceRecords.thread,
            targetThreadId,
            forkKind,
            driver,
            preferredAccount,
            sourcePoint: opts.sourcePoint,
            parentContextTokens: parentContextTokensFromTurn(canonicalTurn),
            canonicalSourcePoint:
              opts.canonicalRun === undefined
                ? { threadId: input.threadId }
                : { threadId: input.threadId, runId: opts.canonicalRun.id },
          });
          return {
            sourceThreadId: input.threadId,
            targetThreadId,
            transferId: forkResult.transferId,
            forkKind,
            driver,
            strategy: opts.strategy,
            sourceWasBusy: opts.sourceWasBusy,
            preferredAccount,
            yieldedRunId: null,
            resumedMainThread: false,
            continueSkippedReason: opts.continueSkippedReason ?? ("not_yielded" as const),
            initialRunId: forkResult.initialRunId,
            ...(forkResult.initialRunStatus === undefined
              ? {}
              : { initialRunStatus: forkResult.initialRunStatus }),
          } satisfies CachePreservingForkOutcome;
        });

        if (activeRun === undefined) {
          return yield* finishDirect({
            sourceRecords: records,
            sourcePoint: defaultIdleSourcePoint(latestDone),
            canonicalRun: latestDone,
            strategy: "idle_direct",
            sourceWasBusy: false,
          });
        }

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

        if (route !== "yield_then_fork") {
          return yield* finishDirect({
            sourceRecords: records,
            sourcePoint:
              input.sourcePoint ??
              (latestDone !== undefined
                ? { type: "run", runId: latestDone.id }
                : { type: "latest_stable" }),
            canonicalRun: latestDone,
            strategy:
              route === "direct_busy_portable_fallback"
                ? "busy_portable_fallback"
                : "busy_native_direct",
            sourceWasBusy: true,
          });
        }

        const driverLabel = driver ?? "thread";
        const yieldTimeoutMs =
          input.yieldTimeoutMs ?? configOverride?.yieldTimeoutMs ?? DEFAULT_BUSY_YIELD_TIMEOUT_MS;
        const yieldOutcome = yield* steerParentAndWaitForYield({
          sourceThreadId: input.threadId,
          initialRecords: records,
          initialActiveRun: activeRun,
          tokenPrefix: "cache-fork",
          yieldTimeoutMs,
          steerRetryDelayMs: config.steerRetryDelayMs,
          maxSteerStartRetries: config.maxSteerStartRetries,
          acceptWaitingOnYield: true,
        });

        switch (yieldOutcome.kind) {
          case "waiting_settled": {
            if (yieldOutcome.waited.timedOut) {
              return yield* new CachePreservingForkError({
                code: "yield_timeout",
                sourceThreadId: input.threadId,
                targetThreadId,
                message: `Timed out after ${yieldTimeoutMs}ms waiting for ${driverLabel} run ${yieldOutcome.settledRun.id} to settle before fork.`,
              });
            }
            if (yieldOutcome.waited.deleted) {
              return yield* new CachePreservingForkError({
                code: "source_deleted",
                sourceThreadId: input.threadId,
                targetThreadId,
                message: `Source thread ${input.threadId} has been deleted.`,
              });
            }
            const settledRecords = yield* loadSourceStateOrFail(input.threadId);
            return yield* finishDirect({
              sourceRecords: settledRecords,
              sourcePoint: input.sourcePoint ?? { type: "run", runId: yieldOutcome.settledRun.id },
              canonicalRun: yieldOutcome.settledRun,
              strategy: "idle_direct",
              sourceWasBusy: false,
            });
          }
          case "became_idle": {
            const latestAfterIdle = latestForkableRun(yieldOutcome.records.runs);
            return yield* finishDirect({
              sourceRecords: yieldOutcome.records,
              sourcePoint: defaultIdleSourcePoint(latestAfterIdle),
              canonicalRun: latestAfterIdle,
              strategy: "idle_direct",
              sourceWasBusy: false,
            });
          }
          case "source_deleted":
            return yield* new CachePreservingForkError({
              code: "source_deleted",
              sourceThreadId: input.threadId,
              targetThreadId,
              message: `Source thread ${input.threadId} has been deleted.`,
            });
          case "steer_failed":
            return yield* new CachePreservingForkError({
              code: "yield_failed",
              sourceThreadId: input.threadId,
              targetThreadId,
              message: `Could not steer busy ${driverLabel} thread ${input.threadId} to yield: ${errorMessage(Cause.squash(yieldOutcome.cause))}`,
              cause: yieldOutcome.cause,
            });
          case "never_steerable":
            return yield* new CachePreservingForkError({
              code: "yield_timeout",
              sourceThreadId: input.threadId,
              targetThreadId,
              message: `Busy ${driverLabel} run ${yieldOutcome.activeRun.id} never became steerable before yield retry limit.`,
            });
          case "timed_out": {
            yield* Effect.logWarning("Timed out waiting for active turn to yield for fork", {
              sourceThreadId: input.threadId,
              driver,
              activeRunId: yieldOutcome.activeRun.id,
              yieldTimeoutMs,
              fallbackOnYieldTimeout: input.fallbackOnYieldTimeout === true,
            });
            if (input.fallbackOnYieldTimeout === true) {
              const latestRecords = yield* loadSourceStateOrFail(input.threadId);
              const fallbackSourceRun = latestForkableRun(latestRecords.runs);
              return yield* finishDirect({
                sourceRecords: latestRecords,
                sourcePoint:
                  input.sourcePoint ??
                  (fallbackSourceRun === undefined
                    ? { type: "latest_stable" }
                    : { type: "run", runId: fallbackSourceRun.id }),
                canonicalRun: fallbackSourceRun,
                strategy: yieldResultStrategy(driver, "timeout_fallback"),
                sourceWasBusy: true,
                continueSkippedReason: "yield_not_completed",
              });
            }
            return yield* new CachePreservingForkError({
              code: "yield_timeout",
              sourceThreadId: input.threadId,
              targetThreadId,
              message: `Timed out after ${yieldTimeoutMs}ms waiting for ${driverLabel} thread ${input.threadId} (run ${yieldOutcome.activeRun.id}) to yield before fork.`,
            });
          }
          case "interrupted":
            return yield* new CachePreservingForkError({
              code: "yield_interrupted",
              sourceThreadId: input.threadId,
              targetThreadId,
              message: `${driverLabel} run ${yieldOutcome.settledRun.id} was ${yieldOutcome.settledRun.status} while yielding for fork; aborting fork and skipping continue.`,
            });
          case "failed_status":
            return yield* new CachePreservingForkError({
              code: "yield_failed",
              sourceThreadId: input.threadId,
              targetThreadId,
              message: `${driverLabel} run ${yieldOutcome.settledRun.id} ended with status "${yieldOutcome.settledRun.status}" while yielding for fork; skipping continue.`,
            });
          case "yielded": {
            const { settledRun, yieldMessageId, baselineUserMessageIds } = yieldOutcome;
            const resumer = makePostYieldResumer({
              sourceThreadId: input.threadId,
              yieldedRun: settledRun,
              yieldMessageId,
              baselineUserMessageIds,
              tokenPrefix: "cache-fork",
            });

            return yield* Effect.gen(function* () {
              const preferredAccount = yield* resolvePreferredAccount(input.threadId);
              const settledRecords = yield* loadSourceStateOrFail(input.threadId);
              const settledTurn = providerTurnForRun(settledRecords, settledRun);

              // Fork before resuming parent so `sourceBusy` stays false at the idle turn boundary.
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

              yield* resumer.ensureResumeIfStillNeeded;
              const resumeResult = resumer.getResumeResult();

              return {
                sourceThreadId: input.threadId,
                targetThreadId,
                transferId: forkResult.transferId,
                forkKind,
                driver,
                strategy: yieldResultStrategy(
                  driver,
                  resumeResult.resumedMainThread ? "continue" : "override",
                ),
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
            }).pipe(Effect.ensuring(resumer.ensureResumeIfStillNeeded));
          }
        }
      }),
    );
  });

  const reanchorPendingSideChatFork = Effect.fn(
    "SideChatCacheForkService.reanchorPendingSideChatFork",
  )(function* (input: {
    readonly targetThreadId: ThreadId;
    readonly sourceThreadId: ThreadId;
    readonly sourceRunId: RunId;
  }) {
    return yield* threadDispatch.withLock(
      input.targetThreadId,
      Effect.gen(function* () {
        const targetRecords = yield* orchestrator.getThreadRecords(input.targetThreadId, [
          "runs",
          "contextTransfers",
        ]);
        if (
          targetRecords.thread.deletedAt !== null ||
          targetRecords.thread.lineage.sideChat !== true ||
          targetRecords.runs.length > 0
        ) {
          return null;
        }
        const pendingTransfer = findPendingForkTransfer(
          input.targetThreadId,
          targetRecords.contextTransfers,
        );
        if (
          pendingTransfer === undefined ||
          pendingTransfer.sourceThreadId !== input.sourceThreadId
        ) {
          return null;
        }

        const sourceRecords = yield* orchestrator.getThreadRecords(input.sourceThreadId, [
          "runs",
          "attempts",
          "providerThreads",
          "providerTurns",
        ]);
        if (sourceRecords.thread.deletedAt !== null) {
          return null;
        }
        const sourceRun = sourceRecords.runs.find(
          (candidate) => candidate.id === input.sourceRunId,
        );
        if (
          sourceRun === undefined ||
          (sourceRun.status !== "completed" && sourceRun.status !== "waiting")
        ) {
          return null;
        }
        const sourceProviderThread = providerThreadForRun(sourceRecords, sourceRun);
        if (sourceProviderThread?.nativeThreadRef?.strength !== "strong") {
          return null;
        }
        const sourceProviderTurn = providerTurnForRun(sourceRecords, sourceRun);
        if (
          pendingTransfer.sourcePoint.runId === sourceRun.id &&
          pendingTransfer.sourcePoint.providerThreadRef !== undefined &&
          targetRecords.thread.forkedFrom?.type === "run" &&
          targetRecords.thread.forkedFrom.runId === sourceRun.id
        ) {
          return {
            sourceRunId: sourceRun.id,
            sourcePoint: pendingTransfer.sourcePoint,
            parentContextTokens: parentContextTokensFromTurn(sourceProviderTurn),
          };
        }
        const nextSourcePoint: OrchestrationV2ContextSourcePoint = {
          threadId: sourceRecords.thread.id,
          runId: sourceRun.id,
          ...(sourceRun.checkpointId === null ? {} : { checkpointId: sourceRun.checkpointId }),
          providerThreadRef: sourceProviderThread.nativeThreadRef,
          ...(sourceProviderTurn?.nativeTurnRef == null
            ? {}
            : { providerTurnRef: sourceProviderTurn.nativeTurnRef }),
        };

        const now = yield* DateTime.now;
        const { sourceTokenUsage: _previousTokenUsage, ...transferBase } = pendingTransfer;
        const updatedTransfer: OrchestrationV2ContextTransfer = {
          ...transferBase,
          sourcePoint: nextSourcePoint,
          sourceProviderInstanceId: sourceRun.providerInstanceId,
          ...(sourceProviderTurn?.tokenUsage === undefined
            ? {}
            : { sourceTokenUsage: sourceProviderTurn.tokenUsage }),
          error: null,
          updatedAt: now,
        };
        const updatedThread: OrchestrationV2AppThread = {
          ...targetRecords.thread,
          forkedFrom: {
            type: "run",
            threadId: sourceRecords.thread.id,
            runId: sourceRun.id,
          },
          updatedAt: now,
        };
        const [transferEventId, threadEventId] = yield* Effect.all([
          idAllocator.allocate.event({ threadId: input.targetThreadId }),
          idAllocator.allocate.event({ threadId: input.targetThreadId }),
        ]);
        yield* eventSink.write({
          events: [
            {
              id: transferEventId,
              type: "context-transfer.updated",
              threadId: input.targetThreadId,
              providerInstanceId: sourceRun.providerInstanceId,
              occurredAt: now,
              payload: updatedTransfer,
            },
            {
              id: threadEventId,
              type: "thread.metadata-updated",
              threadId: input.targetThreadId,
              providerInstanceId: targetRecords.thread.providerInstanceId,
              occurredAt: now,
              payload: updatedThread,
            },
          ],
        });
        return {
          sourceRunId: sourceRun.id,
          sourcePoint: nextSourcePoint,
          parentContextTokens: parentContextTokensFromTurn(sourceProviderTurn),
        };
      }),
    );
  });

  const applySoftAffinityAndDispatch = Effect.fn(
    "SideChatCacheForkService.applySoftAffinityAndDispatch",
  )(function* <E, R>(params: {
    readonly targetThreadId: ThreadId;
    readonly sourceThreadId: ThreadId;
    readonly pendingForkTransfer: OrchestrationV2ContextTransfer;
    readonly driver: ProviderDriverKind | null;
    readonly reanchorRunId: RunId | null;
    readonly parentContextTokensFallback: number | null;
    readonly dispatchInner: () => Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, E, R>;
  }) {
    const preferredAccount = yield* resolvePreferredAccount(params.sourceThreadId);
    const hadExistingPin = pinStore.getPinnedAccount(params.targetThreadId) !== undefined;
    const pinnedByUs = preferredAccount !== null && !hadExistingPin;
    if (pinnedByUs) {
      pinStore.pinThreadAccount(params.targetThreadId, preferredAccount);
    }

    const rollbackPin = Effect.sync(() => {
      if (pinnedByUs) {
        clearThreadAccountPin(pinStore, params.targetThreadId);
      }
    });

    let reanchoredSourceRunId: RunId | null = null;
    let effectiveSourcePoint = params.pendingForkTransfer.sourcePoint;
    let parentContextTokens = params.parentContextTokensFallback;

    if (params.reanchorRunId !== null) {
      const reanchorExit = yield* Effect.exit(
        reanchorPendingSideChatFork({
          targetThreadId: params.targetThreadId,
          sourceThreadId: params.sourceThreadId,
          sourceRunId: params.reanchorRunId,
        }),
      );
      if (Exit.isSuccess(reanchorExit)) {
        if (reanchorExit.value !== null) {
          reanchoredSourceRunId = reanchorExit.value.sourceRunId;
          effectiveSourcePoint = reanchorExit.value.sourcePoint;
          parentContextTokens = reanchorExit.value.parentContextTokens ?? parentContextTokens;
        }
      } else if (Cause.hasInterruptsOnly(reanchorExit.cause)) {
        yield* rollbackPin;
        return yield* Effect.interrupt;
      } else {
        yield* Effect.logWarning(
          "Failed to re-anchor side chat pending fork transfer; falling back to existing transfer",
          {
            sourceThreadId: params.sourceThreadId,
            targetThreadId: params.targetThreadId,
            sourceRunId: params.reanchorRunId,
            cause: reanchorExit.cause,
          },
        );
      }
    }

    yield* registerForkWithMonitor({
      forkThreadId: params.targetThreadId,
      parentThreadId: params.sourceThreadId,
      forkKind: "side_chat",
      preferredAccount,
      parentContextTokens,
      sourcePoint: effectiveSourcePoint,
      driver: params.driver,
    });

    const sequenceBeforeDispatch = yield* orchestrator
      .getThreadEventSequence(params.targetThreadId)
      .pipe(Effect.orElseSucceed(() => 0));

    const dispatchExit = yield* Effect.exit(params.dispatchInner());
    if (Exit.isFailure(dispatchExit)) {
      yield* rollbackPin;
      return yield* Effect.failCause(dispatchExit.cause);
    }

    return {
      dispatch: dispatchExit.value,
      preferredAccount,
      reanchoredSourceRunId,
      sequenceBeforeDispatch,
    };
  });

  const plannedNativeForkRunId = (
    dispatchResult: Orchestrator.OrchestratorV2DispatchResult,
  ): RunId | null => {
    if (dispatchResult.replayed === true) return null;
    const transferUpdate = dispatchResult.storedEvents.find(
      (stored) =>
        stored.event.type === "context-transfer.updated" && stored.event.payload.type === "fork",
    );
    if (
      transferUpdate?.event.type === "context-transfer.updated" &&
      transferUpdate.event.payload.status !== "pending"
    ) {
      return null;
    }
    const createdRun = dispatchResult.storedEvents.find(
      (stored) => stored.event.type === "run.created",
    );
    return createdRun?.event.type === "run.created" ? createdRun.event.payload.id : null;
  };

  const evaluateForCommand = Effect.fn("SideChatCacheForkService.evaluateForCommand")(function* (
    command: SideChatMessageDispatchCommand,
  ) {
    const targetRecords = yield* orchestrator
      .getThreadRecords(command.threadId, ["runs", "contextTransfers"])
      .pipe(Effect.orElseSucceed(() => null));
    if (targetRecords === null) {
      return {
        need: { action: "passthrough", reason: "no_pending_fork_transfer" } as const,
        sourceRecords: null,
      };
    }

    const pendingTransfer = findPendingForkTransfer(
      command.threadId,
      targetRecords.contextTransfers,
    );
    const sourceRecords =
      pendingTransfer === undefined
        ? null
        : yield* loadSourceStateOrNull(pendingTransfer.sourceThreadId);
    const activeProviderThread =
      sourceRecords === null
        ? undefined
        : (sourceRecords.providerThreads.find(
            (pt) => pt.id === sourceRecords.thread.activeProviderThreadId,
          ) ?? sourceRecords.providerThreads.at(-1));
    const sourceDriver =
      sourceRecords === null
        ? null
        : yield* resolveDriverKind(
            providerRegistry,
            sourceRecords.thread.providerInstanceId,
            activeProviderThread?.driver,
          );

    const effectiveBusyForkPolicy = yield* resolveEffectiveBusyForkPolicy();
    const nowMs = DateTime.toEpochMillis(yield* DateTime.now);

    const need = evaluateSideChatCacheForkNeed({
      thread: targetRecords.thread,
      targetRuns: targetRecords.runs,
      contextTransfers: targetRecords.contextTransfers,
      targetModelSelection: command.modelSelection ?? targetRecords.thread.modelSelection,
      dispatchModeType: command.dispatchMode.type,
      supersedesForkTransfer:
        command.freshContext === true && command.scheduledTaskId === undefined,
      isMaintenanceCommand: isNativeMaintenanceCommand(command),
      sourceThread: sourceRecords?.thread ?? null,
      sourceRuns: sourceRecords?.runs ?? [],
      sourceProviderThreads: sourceRecords?.providerThreads ?? [],
      sourceProviderTurns: sourceRecords?.providerTurns ?? [],
      sourceAttempts: sourceRecords?.attempts ?? [],
      sourceProviderSessions: sourceRecords?.providerSessions ?? [],
      sourceMessages: sourceRecords?.messages ?? [],
      sourceTurnItems: sourceRecords?.turnItems ?? [],
      sourceRuntimeRequests: sourceRecords?.runtimeRequests ?? [],
      sourceDriver,
      busyForkPolicy: effectiveBusyForkPolicy,
      nowMs,
    });
    return { need, sourceRecords };
  });

  const passthroughOutcome = (
    dispatch: Orchestrator.OrchestratorV2DispatchResult,
    skipReason: SideChatCacheForkSkipReason,
    sourceThreadId: ThreadId | null = null,
  ): SideChatCacheForkDispatchOutcome => ({
    dispatch,
    strategy: "passthrough",
    skipReason,
    sourceThreadId,
    preferredAccount: null,
    reanchoredSourceRunId: null,
    yieldedRunId: null,
    waitedForNativeBind: false,
    nativeBindTimedOut: false,
    resumedMainThread: false,
    continueSkippedReason: null,
  });

  const dispatchMessageWithOutcome: SideChatCacheForkServiceShape["dispatchMessageWithOutcome"] =
    Effect.fn("SideChatCacheForkService.dispatchMessageWithOutcome")(function* <E, R>(
      command: SideChatMessageDispatchCommand,
      dispatchInner: () => Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, E, R>,
    ): Effect.fn.Return<SideChatCacheForkDispatchOutcome, E, R> {
      if (command.threadId.startsWith("t3-verifier:")) {
        return passthroughOutcome(yield* dispatchInner(), "verifier_thread");
      }

      const threadHead = yield* orchestrator
        .getThreadRecords(command.threadId, [])
        .pipe(Effect.orElseSucceed(() => null));
      if (threadHead === null || threadHead.thread.lineage.sideChat !== true) {
        return passthroughOutcome(yield* dispatchInner(), "not_side_chat");
      }

      const initialEval = yield* evaluateForCommand(command);
      if (initialEval.need.action === "passthrough") {
        return passthroughOutcome(yield* dispatchInner(), initialEval.need.reason);
      }

      const sourceThreadId = initialEval.need.sourceThreadId;
      const config = yield* resolveConfig();

      // Serialize concurrent /side and programmatic forks against the same parent so they never double-yield.
      return yield* yieldLocks.withLock(
        sourceThreadId,
        Effect.gen(function* () {
          const { need, sourceRecords } = yield* evaluateForCommand(command);

          if (need.action === "passthrough") {
            return passthroughOutcome(yield* dispatchInner(), need.reason, sourceThreadId);
          }

          const latestParentContextTokens = (
            records: SourceRecords | null,
            runId: RunId | undefined,
          ) => {
            if (records === null) return null;
            const run =
              runId === undefined
                ? latestForkableRun(records.runs)
                : records.runs.find((candidate) => candidate.id === runId);
            return run === undefined
              ? null
              : parentContextTokensFromTurn(providerTurnForRun(records, run));
          };

          const finishDirectAffinity = (
            reanchorRunId: RunId | null,
            records: SourceRecords | null,
            strategy: "direct_affinity_only" | "settling_parent_reanchor",
          ) =>
            applySoftAffinityAndDispatch({
              targetThreadId: command.threadId,
              sourceThreadId: need.sourceThreadId,
              pendingForkTransfer: need.pendingForkTransfer,
              driver: need.driver,
              reanchorRunId,
              parentContextTokensFallback: latestParentContextTokens(
                records,
                reanchorRunId ?? need.pendingForkTransfer.sourcePoint.runId,
              ),
              dispatchInner,
            }).pipe(
              Effect.map((applied): SideChatCacheForkDispatchOutcome => ({
                dispatch: applied.dispatch,
                strategy,
                skipReason: null,
                sourceThreadId: need.sourceThreadId,
                preferredAccount: applied.preferredAccount,
                reanchoredSourceRunId: applied.reanchoredSourceRunId,
                yieldedRunId: null,
                waitedForNativeBind: false,
                nativeBindTimedOut: false,
                resumedMainThread: false,
                continueSkippedReason: "not_yielded",
              })),
            );

          if (need.action === "direct_affinity_only") {
            return yield* finishDirectAffinity(
              need.reanchorRun?.id ?? null,
              sourceRecords,
              "direct_affinity_only",
            );
          }

          if (need.action === "wait_for_settling_parent") {
            const waitAfterSequence = yield* orchestrator
              .getThreadEventSequence(need.sourceThreadId)
              .pipe(Effect.orElseSucceed(() => 0));
            const waited = yield* waitForParentRunToSettle({
              sourceThreadId: need.sourceThreadId,
              runId: need.activeRun.id,
              afterSequence: waitAfterSequence,
              timeoutMs: config.yieldTimeoutMs,
              acceptWaiting: false,
            });
            const settledRecords = yield* loadSourceStateOrNull(need.sourceThreadId);
            const settledRun = waited.run ?? need.activeRun;
            const reanchorRunId =
              !waited.deleted &&
              (settledRun.status === "completed" || settledRun.status === "waiting")
                ? settledRun.id
                : null;
            return yield* finishDirectAffinity(
              reanchorRunId,
              settledRecords,
              "settling_parent_reanchor",
            );
          }

          const finishYieldFallback = (
            records: SourceRecords | null,
            continueSkippedReason: CachePreservingForkContinueSkipReason,
          ) =>
            applySoftAffinityAndDispatch({
              targetThreadId: command.threadId,
              sourceThreadId: need.sourceThreadId,
              pendingForkTransfer: need.pendingForkTransfer,
              driver: need.driver,
              reanchorRunId: null,
              parentContextTokensFallback: latestParentContextTokens(
                records,
                need.pendingForkTransfer.sourcePoint.runId,
              ),
              dispatchInner,
            }).pipe(
              Effect.map((applied): SideChatCacheForkDispatchOutcome => ({
                dispatch: applied.dispatch,
                strategy: sideChatYieldStrategy(need.driver, "fallback"),
                skipReason: null,
                sourceThreadId: need.sourceThreadId,
                preferredAccount: applied.preferredAccount,
                reanchoredSourceRunId: null,
                yieldedRunId: null,
                waitedForNativeBind: false,
                nativeBindTimedOut: false,
                resumedMainThread: false,
                continueSkippedReason,
              })),
            );

          const yieldOutcome = yield* steerParentAndWaitForYield({
            sourceThreadId: need.sourceThreadId,
            initialRecords: sourceRecords,
            initialActiveRun: need.activeRun,
            tokenPrefix: "side-chat-fork",
            yieldTimeoutMs: config.yieldTimeoutMs,
            steerRetryDelayMs: config.steerRetryDelayMs,
            maxSteerStartRetries: config.maxSteerStartRetries,
            acceptWaitingOnYield: true,
          });

          switch (yieldOutcome.kind) {
            case "waiting_settled": {
              const settledRecords = yield* loadSourceStateOrNull(need.sourceThreadId);
              const reanchorRunId =
                !yieldOutcome.waited.deleted &&
                (yieldOutcome.settledRun.status === "completed" ||
                  yieldOutcome.settledRun.status === "waiting")
                  ? yieldOutcome.settledRun.id
                  : null;
              return yield* finishDirectAffinity(
                reanchorRunId,
                settledRecords,
                "settling_parent_reanchor",
              );
            }
            case "became_idle": {
              const latestHead = latestExecutedNonRolledBackRun(yieldOutcome.records.runs);
              const targetInstanceId =
                need.pendingForkTransfer.sourceProviderInstanceId ??
                (command.modelSelection ?? yieldOutcome.records.thread.modelSelection).instanceId;
              const reanchorRunId =
                latestHead !== undefined &&
                isReanchorableIdleRun({
                  run: latestHead,
                  targetInstanceId,
                  providerThreads: yieldOutcome.records.providerThreads,
                  attempts: yieldOutcome.records.attempts,
                })
                  ? latestHead.id
                  : null;
              return yield* finishDirectAffinity(
                reanchorRunId,
                yieldOutcome.records,
                "direct_affinity_only",
              );
            }
            case "source_deleted":
              return yield* finishYieldFallback(null, "source_thread_closed");
            case "steer_failed":
            case "never_steerable":
            case "timed_out":
            case "interrupted":
            case "failed_status": {
              yield* Effect.logWarning(
                "Parent turn did not yield cleanly for side chat; falling back to normal dispatch",
                {
                  sourceThreadId: need.sourceThreadId,
                  targetThreadId: command.threadId,
                  driver: need.driver,
                  reason: yieldOutcome.kind,
                },
              );
              const latestSource = yield* loadSourceStateOrNull(need.sourceThreadId);
              return yield* finishYieldFallback(latestSource, "yield_not_completed");
            }
            case "yielded": {
              const { settledRun, yieldMessageId, baselineUserMessageIds } = yieldOutcome;
              const resumer = makePostYieldResumer({
                sourceThreadId: need.sourceThreadId,
                yieldedRun: settledRun,
                yieldMessageId,
                baselineUserMessageIds,
                tokenPrefix: "side-chat-fork",
              });

              return yield* Effect.gen(function* () {
                const settledRecords = yield* loadSourceStateOrNull(need.sourceThreadId);
                const applied = yield* applySoftAffinityAndDispatch({
                  targetThreadId: command.threadId,
                  sourceThreadId: need.sourceThreadId,
                  pendingForkTransfer: need.pendingForkTransfer,
                  driver: need.driver,
                  reanchorRunId: settledRun.id,
                  parentContextTokensFallback: latestParentContextTokens(
                    settledRecords,
                    settledRun.id,
                  ),
                  dispatchInner,
                });

                // Wait for native session/fork bind before resuming parent so sourceBusy stays false.
                const nativeRunId = plannedNativeForkRunId(applied.dispatch);
                let waitedForNativeBind = false;
                let nativeBindTimedOut = false;
                if (nativeRunId !== null) {
                  waitedForNativeBind = true;
                  const bindResult = yield* waitForSideChatNativeForkBind({
                    targetThreadId: command.threadId,
                    runId: nativeRunId,
                    afterSequence: applied.sequenceBeforeDispatch,
                    timeoutMs: config.nativeBindTimeoutMs,
                  });
                  nativeBindTimedOut = bindResult.timedOut;
                  if (nativeBindTimedOut) {
                    yield* Effect.logWarning(
                      "Timed out waiting for side chat native session/fork bind before resuming parent",
                      {
                        sourceThreadId: need.sourceThreadId,
                        targetThreadId: command.threadId,
                        sideChatRunId: nativeRunId,
                        nativeBindTimeoutMs: config.nativeBindTimeoutMs,
                      },
                    );
                  }
                }

                yield* resumer.ensureResumeIfStillNeeded;
                const resumeResult = resumer.getResumeResult();

                return {
                  dispatch: applied.dispatch,
                  strategy: sideChatYieldStrategy(
                    need.driver,
                    resumeResult.resumedMainThread ? "continue" : "override",
                  ),
                  skipReason: null,
                  sourceThreadId: need.sourceThreadId,
                  preferredAccount: applied.preferredAccount,
                  reanchoredSourceRunId: applied.reanchoredSourceRunId,
                  yieldedRunId: settledRun.id,
                  waitedForNativeBind,
                  nativeBindTimedOut,
                  resumedMainThread: resumeResult.resumedMainThread,
                  continueSkippedReason: resumeResult.continueSkippedReason,
                };
              }).pipe(Effect.ensuring(resumer.ensureResumeIfStillNeeded));
            }
          }
        }),
      );
    });

  const dispatchMessage: SideChatCacheForkServiceShape["dispatchMessage"] = (
    command,
    dispatchInner,
  ) =>
    dispatchMessageWithOutcome(command, dispatchInner).pipe(
      Effect.map((outcome) => outcome.dispatch),
    );

  return SideChatCacheForkService.of({
    forkPreservingCache,
    dispatchMessage,
    dispatchMessageWithOutcome,
  });
});

export const layer: Layer.Layer<
  SideChatCacheForkService,
  never,
  Orchestrator.OrchestratorV2 | EventSink.EventSinkV2 | IdAllocator.IdAllocatorV2
> = Layer.effect(SideChatCacheForkService, make).pipe(Layer.provide(ThreadCommandExecutor.layer));
