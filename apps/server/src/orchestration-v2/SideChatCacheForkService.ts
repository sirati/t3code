import {
  type BusyForkPolicy,
  type BusyForkStrategy,
  CommandId,
  DEFAULT_BUSY_FORK_POLICY,
  latestProviderTurnForAttempt,
  MessageId,
  RESUME_AFTER_FORK_PROMPT,
  YIELD_TO_FORK_PROMPT,
  type CachePreservingForkContinueSkipReason,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2ContextSourcePoint,
  type OrchestrationV2ContextTransfer,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2TurnItem,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Hex from "effect/encoding/Hex";

import {
  computeActiveTurnAgeMs,
  decideBusyForkExecutionRoute,
  detectMainThreadOverride,
  estimateActiveTurnNewTokens,
  resolveBusyForkPolicy,
  resolveCanForkWhileSourceRunning,
} from "../agentCity/CachePreservingForkService.ts";
import * as ForkCacheMonitor from "../agentCity/ForkCacheMonitor.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { isActiveRun, isNativeMaintenanceCommand } from "./CommandPolicy.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import { isForkableSourceRunStatus } from "./ThreadForkService.ts";

const ANTIGRAVITY_DRIVER = "antigravity";

export const DEFAULT_SIDE_CHAT_YIELD_TIMEOUT_MS = 25_000;
export const DEFAULT_SIDE_CHAT_NATIVE_BIND_TIMEOUT_MS = 15_000;
export const DEFAULT_SIDE_CHAT_STEER_RETRY_DELAY_MS = 250;
export const DEFAULT_SIDE_CHAT_MAX_STEER_START_RETRIES = 4;

export const SIDE_CHAT_CACHE_FORK_YIELD_TIMEOUT_MS_ENV = "T3CODE_SIDE_CHAT_YIELD_TIMEOUT_MS";
export const SIDE_CHAT_CACHE_FORK_NATIVE_BIND_TIMEOUT_MS_ENV =
  "T3CODE_SIDE_CHAT_NATIVE_BIND_TIMEOUT_MS";

export interface SideChatCacheForkConfig {
  readonly yieldTimeoutMs: number;
  readonly nativeBindTimeoutMs: number;
  readonly steerRetryDelayMs: number;
  readonly maxSteerStartRetries: number;
  readonly busyForkPolicy?: Partial<BusyForkPolicy> | undefined;
}

export const DEFAULT_SIDE_CHAT_CACHE_FORK_CONFIG: SideChatCacheForkConfig = {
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

/** Set by callers (e.g. CachePreservingForkService) that already handled busy-fork policy. */
export class BypassSideChatCacheFork extends Context.Reference<boolean>(
  "t3/orchestration-v2/BypassSideChatCacheFork",
  {
    defaultValue: () => false,
  },
) {}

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

function parseEnvPositiveInt(value: string | undefined, min = 1): number | undefined {
  if (value === undefined) return undefined;
  const parsed = Number.parseInt(value.trim(), 10);
  return Number.isSafeInteger(parsed) && parsed >= min ? parsed : undefined;
}

function providerThreadForRun(
  records: {
    readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
    readonly attempts: ReadonlyArray<OrchestrationV2RunAttempt>;
  },
  run: OrchestrationV2Run,
): OrchestrationV2ProviderThread | undefined {
  if (run.providerThreadId !== null) {
    const direct = records.providerThreads.find((pt) => pt.id === run.providerThreadId);
    if (direct !== undefined) return direct;
  }
  const attempt =
    run.activeAttemptId === null
      ? undefined
      : records.attempts.find((candidate) => candidate.id === run.activeAttemptId);
  if (attempt?.providerThreadId != null) {
    return records.providerThreads.find((pt) => pt.id === attempt.providerThreadId);
  }
  return undefined;
}

function providerTurnForRun(
  records: {
    readonly providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>;
    readonly attempts: ReadonlyArray<OrchestrationV2RunAttempt>;
  },
  run: OrchestrationV2Run,
): OrchestrationV2ProviderTurn | undefined {
  if (run.activeAttemptId === null) return undefined;
  const latest = latestProviderTurnForAttempt(records.providerTurns, run.activeAttemptId);
  if (latest !== undefined) return latest;
  const namedTurnId = records.attempts.find(
    (candidate) => candidate.id === run.activeAttemptId,
  )?.providerTurnId;
  return namedTurnId === undefined || namedTurnId === null
    ? undefined
    : records.providerTurns.find((turn) => turn.id === namedTurnId);
}

function latestForkableRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
): OrchestrationV2Run | undefined {
  return runs
    .filter((run) => isForkableSourceRunStatus(run.status))
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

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

/**
 * Pure decision function for a side chat's `message.dispatch`:
 * determines whether to pass straight through (non-side-chat, Turn 2+, verifier, Claude/Codex),
 * propagate soft CLIProxy account affinity only (idle Antigravity or mid-turn-capable Antigravity),
 * wait for a settling `waiting` parent run, or yield a busy Antigravity parent before native fork.
 */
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
   * Drop-in wrapper for `message.dispatch` in `ThreadManagementService.dispatch`.
   * Intercepts only the first turn of a side chat on Antigravity; never fails `/side`
   * if yield, re-anchor, or bind waiting encounters a timeout or error.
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

  const resolveDriverKind = Effect.fn("SideChatCacheForkService.resolveDriverKind")(function* (
    providerInstanceId: ProviderInstanceId,
    fallbackDriver: ProviderDriverKind | undefined,
  ) {
    if (fallbackDriver !== undefined) return fallbackDriver;
    if (Option.isSome(providerRegistry)) {
      const list = yield* providerRegistry.value.getProviders.pipe(Effect.orElseSucceed(() => []));
      const found = list.find((provider) => provider.instanceId === providerInstanceId);
      if (found !== undefined) return found.driver;
    }
    return null;
  });

  const resolvePreferredAccount = Effect.fn("SideChatCacheForkService.resolvePreferredAccount")(
    function* (sourceThreadId: ThreadId) {
      const resolved = yield* pinStore
        .resolveBoundAccount(sourceThreadId)
        .pipe(Effect.orElseSucceed(() => undefined));
      return resolved ?? pinStore.getPinnedAccount(sourceThreadId) ?? null;
    },
  );

  const loadSourceState = Effect.fn("SideChatCacheForkService.loadSourceState")(function* (
    sourceThreadId: ThreadId,
  ) {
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

  const registerSideChatForkWithMonitor = Effect.fn(
    "SideChatCacheForkService.registerSideChatForkWithMonitor",
  )(function* (input: {
    readonly forkThreadId: ThreadId;
    readonly parentThreadId: ThreadId;
    readonly preferredAccount: string | null;
    readonly parentContextTokens: number | null;
    readonly sourcePoint: OrchestrationV2ContextSourcePoint;
    readonly driver: ProviderDriverKind | null;
  }) {
    if (Option.isNone(forkCacheMonitor)) return;
    yield* forkCacheMonitor.value
      .registerFork({
        forkThreadId: input.forkThreadId,
        parentThreadId: input.parentThreadId,
        forkKind: "side_chat",
        preferredAccount: input.preferredAccount,
        parentContextTokens: input.parentContextTokens,
        sourcePoint: input.sourcePoint,
        driver: input.driver,
      })
      .pipe(Effect.ignore);
  });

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
          "Skipping post-side-chat-fork continue on parent thread due to override/state",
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

      const continueCommandId = CommandId.make(yield* nextToken("side-chat-fork:continue"));
      const continueMessageId = MessageId.make(yield* nextToken("side-chat-fork:continue-msg"));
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
        yield* Effect.logWarning(
          "Failed to send post-side-chat-fork continue to yielded parent thread",
          {
            sourceThreadId: params.sourceThreadId,
            yieldedRunId: params.yieldedRun.id,
            cause: sendExit.cause,
          },
        );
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
        pinStore.clearPinnedAccount(params.targetThreadId);
        pinStore.forgetThread(params.targetThreadId);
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

    yield* registerSideChatForkWithMonitor({
      forkThreadId: params.targetThreadId,
      parentThreadId: params.sourceThreadId,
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
      pendingTransfer === undefined ? null : yield* loadSourceState(pendingTransfer.sourceThreadId);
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
            sourceRecords.thread.providerInstanceId,
            activeProviderThread?.driver,
          );

    const settingsPolicy = Option.isSome(serverSettings)
      ? yield* serverSettings.value.getSettings.pipe(
          Effect.map((current) => current.busyForkPolicy),
          Effect.orElseSucceed(() => DEFAULT_BUSY_FORK_POLICY),
        )
      : DEFAULT_BUSY_FORK_POLICY;
    const effectiveBusyForkPolicy = resolveBusyForkPolicy(
      settingsPolicy,
      configOverride?.busyForkPolicy,
    );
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

  const dispatchMessageWithOutcome: SideChatCacheForkServiceShape["dispatchMessageWithOutcome"] =
    Effect.fn("SideChatCacheForkService.dispatchMessageWithOutcome")(function* <E, R>(
      command: SideChatMessageDispatchCommand,
      dispatchInner: () => Effect.Effect<Orchestrator.OrchestratorV2DispatchResult, E, R>,
    ): Effect.fn.Return<SideChatCacheForkDispatchOutcome, E, R> {
      // Fast-path non-side-chat, verifier, and already-handled cache-preserving fork messages.
      if (command.threadId.startsWith("t3-verifier:") || (yield* BypassSideChatCacheFork)) {
        return {
          dispatch: yield* dispatchInner(),
          strategy: "passthrough" as const,
          skipReason: command.threadId.startsWith("t3-verifier:")
            ? ("verifier_thread" as const)
            : ("already_started" as const),
          sourceThreadId: null,
          preferredAccount: null,
          reanchoredSourceRunId: null,
          yieldedRunId: null,
          waitedForNativeBind: false,
          nativeBindTimedOut: false,
          resumedMainThread: false,
          continueSkippedReason: null,
        };
      }

      const threadHead = yield* orchestrator
        .getThreadRecords(command.threadId, [])
        .pipe(Effect.orElseSucceed(() => null));
      if (threadHead === null || threadHead.thread.lineage.sideChat !== true) {
        return {
          dispatch: yield* dispatchInner(),
          strategy: "passthrough" as const,
          skipReason: "not_side_chat" as const,
          sourceThreadId: null,
          preferredAccount: null,
          reanchoredSourceRunId: null,
          yieldedRunId: null,
          waitedForNativeBind: false,
          nativeBindTimedOut: false,
          resumedMainThread: false,
          continueSkippedReason: null,
        };
      }

      const initialEval = yield* evaluateForCommand(command);
      if (initialEval.need.action === "passthrough") {
        return {
          dispatch: yield* dispatchInner(),
          strategy: "passthrough" as const,
          skipReason: initialEval.need.reason,
          sourceThreadId: null,
          preferredAccount: null,
          reanchoredSourceRunId: null,
          yieldedRunId: null,
          waitedForNativeBind: false,
          nativeBindTimedOut: false,
          resumedMainThread: false,
          continueSkippedReason: null,
        };
      }

      const sourceThreadId = initialEval.need.sourceThreadId;
      const config = yield* resolveConfig();

      // Serialize concurrent /side first-turn dispatches against the same parent so they never double-yield.
      return yield* yieldLocks.withLock(
        sourceThreadId,
        Effect.gen(function* () {
          const freshEval = yield* evaluateForCommand(command);
          const { need, sourceRecords } = freshEval;

          if (need.action === "passthrough") {
            return {
              dispatch: yield* dispatchInner(),
              strategy: "passthrough" as const,
              skipReason: need.reason,
              sourceThreadId,
              preferredAccount: null,
              reanchoredSourceRunId: null,
              yieldedRunId: null,
              waitedForNativeBind: false,
              nativeBindTimedOut: false,
              resumedMainThread: false,
              continueSkippedReason: null,
            };
          }

          const latestParentContextTokens = (
            records: typeof sourceRecords,
            runId: RunId | undefined,
          ) => {
            if (records === null) return null;
            const run =
              runId === undefined
                ? latestForkableRun(records.runs)
                : records.runs.find((candidate) => candidate.id === runId);
            if (run === undefined) return null;
            return parentContextTokensFromTurn(providerTurnForRun(records, run));
          };

          if (need.action === "direct_affinity_only") {
            const applied = yield* applySoftAffinityAndDispatch({
              targetThreadId: command.threadId,
              sourceThreadId: need.sourceThreadId,
              pendingForkTransfer: need.pendingForkTransfer,
              driver: need.driver,
              reanchorRunId: need.reanchorRun?.id ?? null,
              parentContextTokensFallback: latestParentContextTokens(
                sourceRecords,
                need.reanchorRun?.id ?? need.pendingForkTransfer.sourcePoint.runId,
              ),
              dispatchInner,
            });
            return {
              dispatch: applied.dispatch,
              strategy: "direct_affinity_only" as const,
              skipReason: null,
              sourceThreadId: need.sourceThreadId,
              preferredAccount: applied.preferredAccount,
              reanchoredSourceRunId: applied.reanchoredSourceRunId,
              yieldedRunId: null,
              waitedForNativeBind: false,
              nativeBindTimedOut: false,
              resumedMainThread: false,
              continueSkippedReason: "not_yielded" as const,
            };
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
            const settledRecords = yield* loadSourceState(need.sourceThreadId);
            const settledRun = waited.run ?? need.activeRun;
            const reanchorRunId =
              !waited.deleted &&
              (settledRun.status === "completed" || settledRun.status === "waiting")
                ? settledRun.id
                : null;
            const applied = yield* applySoftAffinityAndDispatch({
              targetThreadId: command.threadId,
              sourceThreadId: need.sourceThreadId,
              pendingForkTransfer: need.pendingForkTransfer,
              driver: need.driver,
              reanchorRunId,
              parentContextTokensFallback: latestParentContextTokens(
                settledRecords,
                reanchorRunId ?? need.pendingForkTransfer.sourcePoint.runId,
              ),
              dispatchInner,
            });
            return {
              dispatch: applied.dispatch,
              strategy: "settling_parent_reanchor" as const,
              skipReason: null,
              sourceThreadId: need.sourceThreadId,
              preferredAccount: applied.preferredAccount,
              reanchoredSourceRunId: applied.reanchoredSourceRunId,
              yieldedRunId: null,
              waitedForNativeBind: false,
              nativeBindTimedOut: false,
              resumedMainThread: false,
              continueSkippedReason: "not_yielded" as const,
            };
          }

          // `yield_and_fork`: gently yields the active parent turn so the side chat forks natively at T = now.
          const baselineUserMessageIds = new Set<string>(
            (sourceRecords?.messages ?? [])
              .filter((message) => message.role === "user")
              .map((message) => message.id),
          );
          const yieldCommandId = CommandId.make(yield* nextToken("side-chat-fork:yield"));
          const yieldMessageId = MessageId.make(yield* nextToken("side-chat-fork:yield-msg"));

          let steerSent = false;
          let yieldedTargetRun: OrchestrationV2Run = need.activeRun;
          let yieldAfterSequence = 0;

          for (let attempt = 0; attempt <= config.maxSteerStartRetries; attempt += 1) {
            const currentSource =
              attempt === 0 && sourceRecords !== null
                ? sourceRecords
                : yield* loadSourceState(need.sourceThreadId);
            if (currentSource === null || currentSource.thread.deletedAt !== null) {
              const applied = yield* applySoftAffinityAndDispatch({
                targetThreadId: command.threadId,
                sourceThreadId: need.sourceThreadId,
                pendingForkTransfer: need.pendingForkTransfer,
                driver: need.driver,
                reanchorRunId: null,
                parentContextTokensFallback: null,
                dispatchInner,
              });
              return {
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
                continueSkippedReason: "source_thread_closed" as const,
              };
            }

            const currentActive = currentSource.runs.findLast(isActiveRun);
            if (currentActive === undefined) {
              const latestHead = latestExecutedNonRolledBackRun(currentSource.runs);
              const targetInstanceId =
                need.pendingForkTransfer.sourceProviderInstanceId ??
                (command.modelSelection ?? currentSource.thread.modelSelection).instanceId;
              const reanchorRunId =
                latestHead !== undefined &&
                isReanchorableIdleRun({
                  run: latestHead,
                  targetInstanceId,
                  providerThreads: currentSource.providerThreads,
                  attempts: currentSource.attempts,
                })
                  ? latestHead.id
                  : null;
              const applied = yield* applySoftAffinityAndDispatch({
                targetThreadId: command.threadId,
                sourceThreadId: need.sourceThreadId,
                pendingForkTransfer: need.pendingForkTransfer,
                driver: need.driver,
                reanchorRunId,
                parentContextTokensFallback: latestParentContextTokens(
                  currentSource,
                  reanchorRunId ?? need.pendingForkTransfer.sourcePoint.runId,
                ),
                dispatchInner,
              });
              return {
                dispatch: applied.dispatch,
                strategy: "direct_affinity_only" as const,
                skipReason: null,
                sourceThreadId: need.sourceThreadId,
                preferredAccount: applied.preferredAccount,
                reanchoredSourceRunId: applied.reanchoredSourceRunId,
                yieldedRunId: null,
                waitedForNativeBind: false,
                nativeBindTimedOut: false,
                resumedMainThread: false,
                continueSkippedReason: "not_yielded" as const,
              };
            }

            if (currentActive.status === "waiting") {
              const waitAfterSequence = yield* orchestrator
                .getThreadEventSequence(need.sourceThreadId)
                .pipe(Effect.orElseSucceed(() => 0));
              const waited = yield* waitForParentRunToSettle({
                sourceThreadId: need.sourceThreadId,
                runId: currentActive.id,
                afterSequence: waitAfterSequence,
                timeoutMs: config.yieldTimeoutMs,
                acceptWaiting: false,
              });
              const settledRecords = yield* loadSourceState(need.sourceThreadId);
              const settledRun = waited.run ?? currentActive;
              const reanchorRunId =
                !waited.deleted &&
                (settledRun.status === "completed" || settledRun.status === "waiting")
                  ? settledRun.id
                  : null;
              const applied = yield* applySoftAffinityAndDispatch({
                targetThreadId: command.threadId,
                sourceThreadId: need.sourceThreadId,
                pendingForkTransfer: need.pendingForkTransfer,
                driver: need.driver,
                reanchorRunId,
                parentContextTokensFallback: latestParentContextTokens(
                  settledRecords,
                  reanchorRunId ?? need.pendingForkTransfer.sourcePoint.runId,
                ),
                dispatchInner,
              });
              return {
                dispatch: applied.dispatch,
                strategy: "settling_parent_reanchor" as const,
                skipReason: null,
                sourceThreadId: need.sourceThreadId,
                preferredAccount: applied.preferredAccount,
                reanchoredSourceRunId: applied.reanchoredSourceRunId,
                yieldedRunId: null,
                waitedForNativeBind: false,
                nativeBindTimedOut: false,
                resumedMainThread: false,
                continueSkippedReason: "not_yielded" as const,
              };
            }

            const steerable = latestSteerableRun(currentSource);
            if (steerable !== undefined) {
              const afterSequence = yield* orchestrator
                .getThreadEventSequence(need.sourceThreadId)
                .pipe(Effect.orElseSucceed(() => 0));
              const steerCommandId = CommandId.make(
                attempt === 0 ? yieldCommandId : `${yieldCommandId}:retry-${attempt}`,
              );
              const steerExit = yield* Effect.exit(
                orchestrator.dispatch({
                  type: "message.dispatch",
                  commandId: steerCommandId,
                  threadId: need.sourceThreadId,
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
              const rechecked = yield* loadSourceState(need.sourceThreadId);
              if (rechecked !== null && rechecked.runs.findLast(isActiveRun) === undefined) {
                const latestHead = latestExecutedNonRolledBackRun(rechecked.runs);
                const targetInstanceId =
                  need.pendingForkTransfer.sourceProviderInstanceId ??
                  (command.modelSelection ?? rechecked.thread.modelSelection).instanceId;
                const reanchorRunId =
                  latestHead !== undefined &&
                  isReanchorableIdleRun({
                    run: latestHead,
                    targetInstanceId,
                    providerThreads: rechecked.providerThreads,
                    attempts: rechecked.attempts,
                  })
                    ? latestHead.id
                    : null;
                const applied = yield* applySoftAffinityAndDispatch({
                  targetThreadId: command.threadId,
                  sourceThreadId: need.sourceThreadId,
                  pendingForkTransfer: need.pendingForkTransfer,
                  driver: need.driver,
                  reanchorRunId,
                  parentContextTokensFallback: latestParentContextTokens(
                    rechecked,
                    reanchorRunId ?? need.pendingForkTransfer.sourcePoint.runId,
                  ),
                  dispatchInner,
                });
                return {
                  dispatch: applied.dispatch,
                  strategy: "direct_affinity_only" as const,
                  skipReason: null,
                  sourceThreadId: need.sourceThreadId,
                  preferredAccount: applied.preferredAccount,
                  reanchoredSourceRunId: applied.reanchoredSourceRunId,
                  yieldedRunId: null,
                  waitedForNativeBind: false,
                  nativeBindTimedOut: false,
                  resumedMainThread: false,
                  continueSkippedReason: "not_yielded" as const,
                };
              }
              yield* Effect.logWarning(
                "Could not steer busy parent for side chat fork; falling back to normal dispatch",
                {
                  sourceThreadId: need.sourceThreadId,
                  targetThreadId: command.threadId,
                  driver: need.driver,
                  activeRunId: steerable.id,
                  cause: steerExit.cause,
                },
              );
              break;
            }

            if (attempt < config.maxSteerStartRetries) {
              yield* Effect.sleep(Duration.millis(config.steerRetryDelayMs));
            }
          }

          if (!steerSent) {
            const latestSource = yield* loadSourceState(need.sourceThreadId);
            const applied = yield* applySoftAffinityAndDispatch({
              targetThreadId: command.threadId,
              sourceThreadId: need.sourceThreadId,
              pendingForkTransfer: need.pendingForkTransfer,
              driver: need.driver,
              reanchorRunId: null,
              parentContextTokensFallback: latestParentContextTokens(
                latestSource,
                need.pendingForkTransfer.sourcePoint.runId,
              ),
              dispatchInner,
            });
            return {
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
              continueSkippedReason: "yield_not_completed" as const,
            };
          }

          const waited = yield* waitForParentRunToSettle({
            sourceThreadId: need.sourceThreadId,
            runId: yieldedTargetRun.id,
            afterSequence: yieldAfterSequence,
            timeoutMs: config.yieldTimeoutMs,
            acceptWaiting: true,
          });

          const settledRun = waited.run ?? yieldedTargetRun;
          const yieldedCleanly =
            !waited.timedOut &&
            !waited.deleted &&
            (settledRun.status === "completed" || settledRun.status === "waiting");

          if (!yieldedCleanly) {
            yield* Effect.logWarning(
              "Parent turn did not yield cleanly for side chat; falling back to normal dispatch",
              {
                sourceThreadId: need.sourceThreadId,
                targetThreadId: command.threadId,
                driver: need.driver,
                activeRunId: yieldedTargetRun.id,
                timedOut: waited.timedOut,
                deleted: waited.deleted,
                status: settledRun.status,
              },
            );
            const latestSource = yield* loadSourceState(need.sourceThreadId);
            const applied = yield* applySoftAffinityAndDispatch({
              targetThreadId: command.threadId,
              sourceThreadId: need.sourceThreadId,
              pendingForkTransfer: need.pendingForkTransfer,
              driver: need.driver,
              reanchorRunId: null,
              parentContextTokensFallback: latestParentContextTokens(
                latestSource,
                need.pendingForkTransfer.sourcePoint.runId,
              ),
              dispatchInner,
            });
            return {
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
              continueSkippedReason: waited.deleted
                ? ("source_thread_closed" as const)
                : ("yield_not_completed" as const),
            };
          }

          // Parent yielded at our request; from here on always check overrides and resume it
          // even if re-anchor, dispatch, bind wait, or fiber interruption fails.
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
              return maybeSendContinueToParent({
                sourceThreadId: need.sourceThreadId,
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
            const settledRecords = yield* loadSourceState(need.sourceThreadId);
            const applied = yield* applySoftAffinityAndDispatch({
              targetThreadId: command.threadId,
              sourceThreadId: need.sourceThreadId,
              pendingForkTransfer: need.pendingForkTransfer,
              driver: need.driver,
              reanchorRunId: settledRun.id,
              parentContextTokensFallback: latestParentContextTokens(settledRecords, settledRun.id),
              dispatchInner,
            });

            // Wait for ProviderTurnStartService to finish native session/fork before resuming
            // the parent; otherwise parent's "continue" flips sourceBusy back to true.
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

            yield* ensureResumeIfStillNeeded;

            const strategy = sideChatYieldStrategy(
              need.driver,
              resumeResult.resumedMainThread ? "continue" : "override",
            );

            return {
              dispatch: applied.dispatch,
              strategy,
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
          }).pipe(Effect.ensuring(ensureResumeIfStillNeeded));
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
    dispatchMessage,
    dispatchMessageWithOutcome,
  });
});

export const layer: Layer.Layer<
  SideChatCacheForkService,
  never,
  Orchestrator.OrchestratorV2 | EventSink.EventSinkV2 | IdAllocator.IdAllocatorV2
> = Layer.effect(SideChatCacheForkService, make).pipe(Layer.provide(ThreadCommandExecutor.layer));
