import {
  IsoDateTime,
  type RunId,
  type ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_FORK_CACHE_MONITOR_CONFIG,
  FORK_CACHE_DIAGNOSTIC_LOG_FILENAME,
  FORK_CACHE_MONITOR_ENABLED_ENV,
  FORK_CACHE_MONITOR_MIN_RATIO_ENV,
  FORK_CACHE_MONITOR_MIN_TOKENS_ENV,
  type ForkCacheDiagnosticRecord,
  type ForkCacheDiagnosticsQuery,
  type ForkCacheEvaluationOutcome,
  type ForkCacheMissCause,
  type ForkCacheMissNotificationPayload,
  type ForkCacheMonitorConfig,
  type ForkCacheMonitorStats,
  type ForkCacheNotificationSeverity,
  type ForkCacheSkipReason,
  type ForkCacheUsageSource,
  type ForkKind,
  type ForkResolutionStrategy,
} from "@t3tools/contracts/forkCacheMonitor";
import {
  latestProviderTurnForAttempt,
  type OrchestrationV2AppThread,
  type OrchestrationV2ContextSourcePoint,
  type OrchestrationV2ContextTransfer,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderTurnTokenUsage,
  type OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ThreadTokenUsageSnapshot, TurnTokenUsage } from "@t3tools/contracts/providerRuntime";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { forkParked } from "../serverActivation.ts";
import {
  parseEnvBoolean,
  parseEnvInt,
  rememberBoundedMap,
  rememberBoundedSet,
} from "../util/boundedCollection.ts";

const MAX_TRACKED_THREADS = 4_096;

export class ForkCacheMonitorConfigOverride extends Context.Reference<
  Partial<ForkCacheMonitorConfig> | undefined
>("t3/agentCity/ForkCacheMonitorConfigOverride", {
  defaultValue: () => undefined,
}) {}

/**
 * Optional notification sink hook so the server runtime can forward fork cache-miss alerts
 * into `ServerLifecycleEvents.publish({ version: 1, type: "forkCacheMiss", payload })`
 * without coupling `ForkCacheMonitor` directly to the lifecycle union before wire-up.
 */
export interface ForkCacheMissNotifierShape {
  readonly notify: (payload: ForkCacheMissNotificationPayload) => Effect.Effect<void>;
}

export class ForkCacheMissNotifier extends Context.Service<
  ForkCacheMissNotifier,
  ForkCacheMissNotifierShape
>()("t3/agentCity/ForkCacheMonitor/ForkCacheMissNotifier") {}

export interface NormalizedForkTurnUsage {
  readonly inputTokens: number | undefined;
  readonly cachedInputTokens: number;
  readonly cacheCreationTokens: number | null;
  readonly localCommand: boolean;
  readonly usageAvailable: boolean;
  readonly usageSource: ForkCacheUsageSource;
}

export interface RawProviderUsageLike {
  readonly inputTokens?: number | null | undefined;
  readonly input_tokens?: number | null | undefined;
  readonly cachedInputTokens?: number | null | undefined;
  readonly cachedReadTokens?: number | null | undefined;
  readonly cacheReadInputTokens?: number | null | undefined;
  readonly cache_read_input_tokens?: number | null | undefined;
  readonly cacheRead?: number | null | undefined;
  readonly cacheCreationTokens?: number | null | undefined;
  readonly cachedWriteTokens?: number | null | undefined;
  readonly cacheWriteInputTokens?: number | null | undefined;
  readonly cacheCreationInputTokens?: number | null | undefined;
  readonly cache_creation_input_tokens?: number | null | undefined;
  readonly localCommand?: boolean | undefined;
}

function nonNegativeInt(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) && value >= 0
    ? Math.round(value)
    : undefined;
}

/**
 * Normalizes raw usage shapes across Claude (`input_tokens` excludes cache),
 * Antigravity 1.5+ ACP (`inputTokens` excludes `cachedReadTokens`), and Codex
 * (`inputTokens` already includes cached tokens).
 */
export function extractRawProviderUsage(
  raw: RawProviderUsageLike | null | undefined,
  options: {
    readonly driver?: ProviderDriverKind | string | null | undefined;
    readonly geminiUsage?: boolean;
  } = {},
): NormalizedForkTurnUsage {
  if (raw == null) {
    return {
      inputTokens: undefined,
      cachedInputTokens: 0,
      cacheCreationTokens: null,
      localCommand: false,
      usageAvailable: false,
      usageSource: "none",
    };
  }

  const isAnthropicShape =
    raw.input_tokens !== undefined ||
    raw.cache_read_input_tokens !== undefined ||
    raw.cache_creation_input_tokens !== undefined;

  const cachedRead =
    nonNegativeInt(raw.cachedInputTokens) ??
    nonNegativeInt(raw.cachedReadTokens) ??
    nonNegativeInt(raw.cacheReadInputTokens) ??
    nonNegativeInt(raw.cache_read_input_tokens) ??
    nonNegativeInt(raw.cacheRead) ??
    0;

  const cacheCreation =
    nonNegativeInt(raw.cacheCreationTokens) ??
    nonNegativeInt(raw.cachedWriteTokens) ??
    nonNegativeInt(raw.cacheWriteInputTokens) ??
    nonNegativeInt(raw.cacheCreationInputTokens) ??
    nonNegativeInt(raw.cache_creation_input_tokens) ??
    null;

  let inputTokens: number | undefined;
  if (isAnthropicShape) {
    const uncached = nonNegativeInt(raw.input_tokens);
    if (uncached !== undefined || cachedRead > 0 || (cacheCreation ?? 0) > 0) {
      inputTokens = (uncached ?? 0) + cachedRead + (cacheCreation ?? 0);
    }
  } else {
    const baseInput = nonNegativeInt(raw.inputTokens);
    const geminiAddsCached =
      options.geminiUsage === true ||
      (options.geminiUsage !== false &&
        options.driver === "antigravity" &&
        raw.cachedReadTokens !== undefined);
    if (baseInput !== undefined) {
      inputTokens = geminiAddsCached ? baseInput + cachedRead : baseInput;
    }
  }

  if (inputTokens === undefined) {
    return {
      inputTokens: undefined,
      cachedInputTokens: 0,
      cacheCreationTokens: cacheCreation,
      localCommand: raw.localCommand === true,
      usageAvailable: false,
      usageSource: "none",
    };
  }

  return {
    inputTokens,
    cachedInputTokens: Math.min(inputTokens, cachedRead),
    cacheCreationTokens: cacheCreation,
    localCommand: raw.localCommand === true,
    usageAvailable: true,
    usageSource: "raw",
  };
}

/**
 * Extracts normalized prompt-cache usage from canonical T3 provider-turn telemetry.
 * Prefers `turnTokenUsage` (emitted by Antigravity ACP, Claude, and Codex upon turn completion),
 * then `tokenUsage` (live counters emitted by Claude and Codex), then `contextUsage` only when
 * cache-read counters are explicitly populated.
 */
export function extractNormalizedForkTurnUsage(input: {
  readonly turnTokenUsage?: TurnTokenUsage | null | undefined;
  readonly tokenUsage?: OrchestrationV2ProviderTurnTokenUsage | null | undefined;
  readonly contextUsage?: ThreadTokenUsageSnapshot | null | undefined;
  readonly rawUsage?: RawProviderUsageLike | null | undefined;
  readonly driver?: ProviderDriverKind | string | null | undefined;
}): NormalizedForkTurnUsage {
  const { turnTokenUsage, tokenUsage, contextUsage, rawUsage, driver } = input;

  if (turnTokenUsage != null) {
    if (turnTokenUsage.localCommand === true) {
      return {
        inputTokens: nonNegativeInt(turnTokenUsage.inputTokens) ?? 0,
        cachedInputTokens: nonNegativeInt(turnTokenUsage.cachedInputTokens) ?? 0,
        cacheCreationTokens: nonNegativeInt(turnTokenUsage.cacheCreationTokens) ?? null,
        localCommand: true,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      };
    }
    const firstStepInput = nonNegativeInt(turnTokenUsage.firstStepInputTokens);
    const inputTokens = firstStepInput ?? nonNegativeInt(turnTokenUsage.inputTokens);
    if (turnTokenUsage.usageStatus !== "unavailable" && inputTokens !== undefined) {
      const rawCached =
        firstStepInput !== undefined
          ? nonNegativeInt(turnTokenUsage.firstStepCachedInputTokens)
          : nonNegativeInt(turnTokenUsage.cachedInputTokens);
      const cachedInputTokens = Math.min(inputTokens, rawCached ?? 0);
      return {
        inputTokens,
        cachedInputTokens,
        cacheCreationTokens: nonNegativeInt(turnTokenUsage.cacheCreationTokens) ?? null,
        localCommand: false,
        usageAvailable: true,
        usageSource: "turnTokenUsage",
      };
    }
  }

  if (tokenUsage != null) {
    const inputTokens = nonNegativeInt(tokenUsage.inputTokens);
    if (inputTokens !== undefined) {
      const cachedInputTokens = Math.min(
        inputTokens,
        nonNegativeInt(tokenUsage.cachedInputTokens) ?? 0,
      );
      return {
        inputTokens,
        cachedInputTokens,
        cacheCreationTokens: null,
        localCommand: false,
        usageAvailable: true,
        usageSource: "tokenUsage",
      };
    }
  }

  if (contextUsage != null) {
    const lastInput = nonNegativeInt(contextUsage.lastInputTokens);
    const lastCached = nonNegativeInt(contextUsage.lastCachedInputTokens);
    if (lastInput !== undefined && lastCached !== undefined) {
      return {
        inputTokens: lastInput,
        cachedInputTokens: Math.min(lastInput, lastCached),
        cacheCreationTokens: null,
        localCommand: false,
        usageAvailable: true,
        usageSource: "contextUsage",
      };
    }
    const totalInput = nonNegativeInt(contextUsage.inputTokens);
    const totalCached = nonNegativeInt(contextUsage.cachedInputTokens);
    if (totalInput !== undefined && totalCached !== undefined) {
      return {
        inputTokens: totalInput,
        cachedInputTokens: Math.min(totalInput, totalCached),
        cacheCreationTokens: null,
        localCommand: false,
        usageAvailable: true,
        usageSource: "contextUsage",
      };
    }
  }

  if (rawUsage != null) {
    return extractRawProviderUsage(rawUsage, { driver });
  }

  return {
    inputTokens: undefined,
    cachedInputTokens: 0,
    cacheCreationTokens: null,
    localCommand: false,
    usageAvailable: false,
    usageSource: "none",
  };
}

export function inferForkKind(input: {
  readonly explicitKind?: ForkKind | undefined;
  readonly thread: Pick<OrchestrationV2AppThread, "id" | "title" | "lineage">;
  readonly firstUserMessage?:
    | Pick<OrchestrationV2ConversationMessage, "scheduledTaskId">
    | undefined;
}): ForkKind {
  if (input.explicitKind !== undefined) return input.explicitKind;
  if (input.thread.id.startsWith("t3-verifier:")) return "verifier";
  if (input.firstUserMessage?.scheduledTaskId !== undefined) return "scheduled_reminder";
  const idLower = input.thread.id.toLowerCase();
  const titleLower = input.thread.title.toLowerCase();
  if (idLower.includes("postbox") || titleLower.includes("[postbox")) return "postbox";
  if (idLower.includes("escalat") || titleLower.includes("[escalat")) return "escalate";
  if (
    idLower.includes("fork-loop") ||
    idLower.includes("fork-send") ||
    idLower.includes("agent-city:fork") ||
    titleLower.includes("(run)")
  ) {
    return "compact_loop";
  }
  if (input.thread.lineage.sideChat === true) return "side_chat";
  return "fork";
}

export interface ForkCacheEvaluationInput {
  readonly usage: NormalizedForkTurnUsage;
  readonly parentContextTokens?: number | null | undefined;
  readonly preferredAccount?: string | null | undefined;
  readonly servedAccount?: string | null | undefined;
  readonly resolutionStrategy?: ForkResolutionStrategy | undefined;
  readonly runStatus?: OrchestrationV2Run["status"] | undefined;
  readonly config?: Partial<ForkCacheMonitorConfig> | undefined;
}

export interface ForkCacheEvaluationResult {
  readonly outcome: ForkCacheEvaluationOutcome;
  readonly missCause: ForkCacheMissCause | null;
  readonly skipReason: ForkCacheSkipReason | null;
  readonly inputTokens: number;
  readonly cachedInputTokens: number;
  readonly cacheCreationTokens: number | null;
  readonly parentContextTokens: number | null;
  readonly effectiveCacheableTokens: number;
  readonly cacheHitRatio: number;
  readonly expectedPrefixCacheRatio: number | null;
  readonly preferredAccount: string | null;
  readonly servedAccount: string | null;
  readonly accountSwitched: boolean;
  readonly usageSource: ForkCacheUsageSource;
}

function normalizeAccount(account: string | null | undefined): string | null {
  const trimmed = account?.trim();
  return trimmed && trimmed.length > 0 ? trimmed : null;
}

/**
 * Classifies a fork's first completed turn as cache_hit, cache_miss, or skipped.
 * Uses `min(parentContextTokens, inputTokens)` as the cacheable prefix when known
 * so a large new prompt on a small parent avoids false positives.
 */
export function evaluateForkCacheTelemetry(
  input: ForkCacheEvaluationInput,
): ForkCacheEvaluationResult {
  const config: ForkCacheMonitorConfig = {
    ...DEFAULT_FORK_CACHE_MONITOR_CONFIG,
    ...input.config,
  };
  const preferredAccount = normalizeAccount(input.preferredAccount);
  const servedAccount = normalizeAccount(input.servedAccount);
  const accountSwitched =
    preferredAccount !== null && servedAccount !== null && preferredAccount !== servedAccount;
  const parentContextTokens = nonNegativeInt(input.parentContextTokens) ?? null;
  const resolutionStrategy: ForkResolutionStrategy = input.resolutionStrategy ?? "unknown";

  if (input.runStatus !== undefined && input.runStatus !== "completed") {
    return {
      outcome: "skipped",
      missCause: null,
      skipReason: "non_terminal_run",
      inputTokens: input.usage.inputTokens ?? 0,
      cachedInputTokens: input.usage.cachedInputTokens,
      cacheCreationTokens: input.usage.cacheCreationTokens,
      parentContextTokens,
      effectiveCacheableTokens: 0,
      cacheHitRatio: 0,
      expectedPrefixCacheRatio: null,
      preferredAccount,
      servedAccount,
      accountSwitched,
      usageSource: input.usage.usageSource,
    };
  }

  if (input.usage.localCommand) {
    return {
      outcome: "skipped",
      missCause: null,
      skipReason: "local_command",
      inputTokens: input.usage.inputTokens ?? 0,
      cachedInputTokens: input.usage.cachedInputTokens,
      cacheCreationTokens: input.usage.cacheCreationTokens,
      parentContextTokens,
      effectiveCacheableTokens: 0,
      cacheHitRatio: 0,
      expectedPrefixCacheRatio: null,
      preferredAccount,
      servedAccount,
      accountSwitched,
      usageSource: input.usage.usageSource,
    };
  }

  if (!input.usage.usageAvailable || input.usage.inputTokens === undefined) {
    return {
      outcome: "skipped",
      missCause: null,
      skipReason: "usage_unavailable",
      inputTokens: 0,
      cachedInputTokens: 0,
      cacheCreationTokens: input.usage.cacheCreationTokens,
      parentContextTokens,
      effectiveCacheableTokens: 0,
      cacheHitRatio: 0,
      expectedPrefixCacheRatio: null,
      preferredAccount,
      servedAccount,
      accountSwitched,
      usageSource: input.usage.usageSource,
    };
  }

  const inputTokens = input.usage.inputTokens;
  const cachedInputTokens = Math.min(inputTokens, input.usage.cachedInputTokens);
  const effectiveCacheableTokens =
    parentContextTokens !== null && parentContextTokens > 0
      ? Math.min(parentContextTokens, inputTokens)
      : inputTokens;
  const cacheHitRatio = inputTokens > 0 ? cachedInputTokens / inputTokens : 0;
  const expectedPrefixCacheRatio =
    effectiveCacheableTokens > 0 ? Math.min(1, cachedInputTokens / effectiveCacheableTokens) : null;

  if (effectiveCacheableTokens < config.minCacheableInputTokens) {
    return {
      outcome: "skipped",
      missCause: null,
      skipReason: "below_min_cacheable_tokens",
      inputTokens,
      cachedInputTokens,
      cacheCreationTokens: input.usage.cacheCreationTokens,
      parentContextTokens,
      effectiveCacheableTokens,
      cacheHitRatio,
      expectedPrefixCacheRatio,
      preferredAccount,
      servedAccount,
      accountSwitched,
      usageSource: input.usage.usageSource,
    };
  }

  // A portable handoff starts a fresh provider session and always misses the parent prefix on Step 1,
  // even when Steps 2..N self-hit Step 1's newly created cache.
  if (resolutionStrategy === "portable_context") {
    return {
      outcome: "cache_miss",
      missCause: "portable_context_fallback",
      skipReason: null,
      inputTokens,
      cachedInputTokens,
      cacheCreationTokens: input.usage.cacheCreationTokens,
      parentContextTokens,
      effectiveCacheableTokens,
      cacheHitRatio,
      expectedPrefixCacheRatio,
      preferredAccount,
      servedAccount,
      accountSwitched,
      usageSource: input.usage.usageSource,
    };
  }

  const ratioForThreshold = expectedPrefixCacheRatio ?? cacheHitRatio;
  if (cachedInputTokens > 0 && ratioForThreshold >= config.minExpectedCacheHitRatio) {
    return {
      outcome: "cache_hit",
      missCause: null,
      skipReason: null,
      inputTokens,
      cachedInputTokens,
      cacheCreationTokens: input.usage.cacheCreationTokens,
      parentContextTokens,
      effectiveCacheableTokens,
      cacheHitRatio,
      expectedPrefixCacheRatio,
      preferredAccount,
      servedAccount,
      accountSwitched,
      usageSource: input.usage.usageSource,
    };
  }

  const missCause: ForkCacheMissCause = accountSwitched
    ? "account_switchover"
    : preferredAccount !== null && servedAccount !== null && preferredAccount === servedAccount
      ? "same_account_miss"
      : "unexpected_cache_miss";

  return {
    outcome: "cache_miss",
    missCause,
    skipReason: null,
    inputTokens,
    cachedInputTokens,
    cacheCreationTokens: input.usage.cacheCreationTokens,
    parentContextTokens,
    effectiveCacheableTokens,
    cacheHitRatio,
    expectedPrefixCacheRatio,
    preferredAccount,
    servedAccount,
    accountSwitched,
    usageSource: input.usage.usageSource,
  };
}

function formatRatioPercent(ratio: number): string {
  return `${Math.round(ratio * 1000) / 10}%`;
}

export function formatForkCacheMissNotification(
  record: ForkCacheDiagnosticRecord,
): ForkCacheMissNotificationPayload {
  const missCause: ForkCacheMissCause = record.missCause ?? "unexpected_cache_miss";
  const severity: ForkCacheNotificationSeverity =
    missCause === "account_switchover" ? "info" : "warning";
  const providerLabel = record.driver ?? record.providerInstanceId;
  const modelSuffix = record.model ? ` (${record.model})` : "";
  const tokenStats = `${record.cachedInputTokens.toLocaleString("en-US")}/${record.inputTokens.toLocaleString("en-US")} cached (${formatRatioPercent(record.cacheHitRatio)})`;

  let title: string;
  let message: string;
  switch (missCause) {
    case "account_switchover":
      title = "Fork cache miss (CLIProxy account switchover)";
      message = `Expected prompt-cache miss on ${record.forkKind} fork via ${providerLabel}${modelSuffix}: CLIProxy switched from preferred account ${record.preferredAccount} to ${record.servedAccount} (${tokenStats}).`;
      break;
    case "portable_context_fallback":
      title = "Fork cache miss (portable handoff fallback)";
      message = `Prompt cache missed on ${record.forkKind} fork via ${providerLabel}${modelSuffix}: fork fell back to portable context handoff instead of native fork (${tokenStats}).`;
      break;
    case "same_account_miss":
      title = "Unexpected same-account fork cache miss";
      message = `Prompt cache missed on ${record.forkKind} fork via ${providerLabel}${modelSuffix} even though preferred and served account matched (${record.servedAccount}): ${tokenStats}.`;
      break;
    case "unexpected_cache_miss":
      title = "Fork prompt-cache miss detected";
      message = `Prompt cache missed on ${record.forkKind} fork via ${providerLabel}${modelSuffix}: ${tokenStats}.`;
      break;
  }

  return {
    recordId: record.id,
    severity,
    title: TrimmedNonEmptyString.make(title),
    message: TrimmedNonEmptyString.make(message),
    parentThreadId: record.parentThreadId,
    forkThreadId: record.forkThreadId,
    forkRunId: record.forkRunId,
    forkKind: record.forkKind,
    driver: record.driver,
    providerInstanceId: record.providerInstanceId,
    model: record.model,
    preferredAccount: record.preferredAccount,
    servedAccount: record.servedAccount,
    accountSwitched: record.accountSwitched,
    missCause,
    resolutionStrategy: record.resolutionStrategy,
    inputTokens: record.inputTokens,
    cachedInputTokens: record.cachedInputTokens,
    cacheHitRatio: record.cacheHitRatio,
    sourcePoint: record.sourcePoint,
    timestamp: record.timestamp,
  };
}

export interface RegisterForkInput {
  readonly forkThreadId: ThreadId;
  readonly parentThreadId: ThreadId;
  readonly forkKind?: ForkKind | undefined;
  readonly preferredAccount?: string | null | undefined;
  readonly parentContextTokens?: number | null | undefined;
  readonly sourcePoint?: OrchestrationV2ContextSourcePoint | null | undefined;
  readonly driver?: ProviderDriverKind | null | undefined;
}

export interface EvaluateForkRunInput {
  readonly forkThreadId: ThreadId;
  readonly forkRunId: RunId;
  readonly parentThreadId?: ThreadId | undefined;
  readonly forkKind?: ForkKind | undefined;
  readonly driver?: ProviderDriverKind | null | undefined;
  readonly providerInstanceId?: ProviderInstanceId | undefined;
  readonly model?: string | null | undefined;
  readonly preferredAccount?: string | null | undefined;
  readonly servedAccount?: string | null | undefined;
  readonly resolutionStrategy?: ForkResolutionStrategy | undefined;
  readonly sourcePoint?: OrchestrationV2ContextSourcePoint | null | undefined;
  readonly parentContextTokens?: number | null | undefined;
  readonly usage?: NormalizedForkTurnUsage | undefined;
  readonly runStatus?: OrchestrationV2Run["status"] | undefined;
}

interface PendingForkMetadata {
  readonly parentThreadId: ThreadId;
  forkKind?: ForkKind | undefined;
  preferredAccount?: string | null | undefined;
  parentContextTokens?: number | null | undefined;
  sourcePoint?: OrchestrationV2ContextSourcePoint | null | undefined;
  resolutionStrategy?: ForkResolutionStrategy | undefined;
  driver?: ProviderDriverKind | null | undefined;
  targetRunId?: RunId | null | undefined;
}

function parseEnvRatio(value: string | undefined): number | undefined {
  if (value === undefined) return undefined;
  const parsed = Number.parseFloat(value.trim());
  return Number.isFinite(parsed) && parsed >= 0 && parsed <= 1 ? parsed : undefined;
}

function resolutionStrategyFromTransfer(
  transfer: OrchestrationV2ContextTransfer | undefined,
): ForkResolutionStrategy {
  const strategy = transfer?.resolution?.strategy;
  if (strategy === "native_fork") return "native_fork";
  if (strategy === "portable_context") return "portable_context";
  return "unknown";
}

function parentTokensFromTokenUsage(
  usage: OrchestrationV2ProviderTurnTokenUsage | undefined,
): number | null {
  if (usage === undefined) return null;
  return nonNegativeInt(usage.inputTokens) ?? nonNegativeInt(usage.usedTokens) ?? null;
}

function parentThreadIdFromForkedFrom(
  forkedFrom: OrchestrationV2AppThread["forkedFrom"] | undefined,
): ThreadId | null {
  if (forkedFrom == null) return null;
  return "threadId" in forkedFrom ? forkedFrom.threadId : null;
}

function firstStepUsageKey(threadId: ThreadId, runId: RunId): string {
  return `${threadId}:${runId}`;
}

function extractFirstStepTokenUsage(
  tokenUsage: OrchestrationV2ProviderTurnTokenUsage | null | undefined,
): NormalizedForkTurnUsage | null {
  if (tokenUsage == null) return null;
  const inputTokens = nonNegativeInt(tokenUsage.inputTokens);
  if (inputTokens === undefined || inputTokens <= 0) return null;
  // Require explicit cachedInputTokens so partial updates without cache counters never lock in 0.
  const cachedRaw = nonNegativeInt(tokenUsage.cachedInputTokens);
  if (cachedRaw === undefined) return null;
  return {
    inputTokens,
    cachedInputTokens: Math.min(inputTokens, cachedRaw),
    cacheCreationTokens: null,
    localCommand: false,
    usageAvailable: true,
    usageSource: "tokenUsage",
  };
}

const encodeDiagnosticJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

export interface ForkCacheMonitorShape {
  readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  readonly handleEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  readonly registerFork: (input: RegisterForkInput) => Effect.Effect<void>;
  readonly evaluateForkRun: (
    input: EvaluateForkRunInput,
  ) => Effect.Effect<ForkCacheDiagnosticRecord | null>;
  readonly getDiagnostics: (
    query?: ForkCacheDiagnosticsQuery,
  ) => Effect.Effect<ReadonlyArray<ForkCacheDiagnosticRecord>>;
  readonly getStats: () => Effect.Effect<ForkCacheMonitorStats>;
  readonly notifications: Stream.Stream<ForkCacheMissNotificationPayload>;
}

export class ForkCacheMonitor extends Context.Service<ForkCacheMonitor, ForkCacheMonitorShape>()(
  "t3/agentCity/ForkCacheMonitor",
) {}

const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const providerRegistry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const notifier = yield* Effect.serviceOption(ForkCacheMissNotifier);
  const serverConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const fileSystem = yield* Effect.serviceOption(FileSystem.FileSystem);
  const pathService = yield* Effect.serviceOption(Path.Path);
  const pinStore = yield* CliproxyAccountPinStore;
  const configOverride = yield* ForkCacheMonitorConfigOverride;
  const notificationsPubSub = yield* PubSub.unbounded<ForkCacheMissNotificationPayload>();

  const pendingForks = new Map<ThreadId, PendingForkMetadata>();
  const firstStepUsageByRun = new Map<string, NormalizedForkTurnUsage>();
  const evaluatedForkThreads = new Map<ThreadId, ForkCacheEvaluationOutcome>();
  const nonForkThreads = new Set<ThreadId>();
  const ringBuffer: Array<ForkCacheDiagnosticRecord> = [];
  let recordSequence = 0;

  const stats = {
    totalEvaluated: 0,
    hits: 0,
    misses: 0,
    sameAccountMisses: 0,
    accountSwitchoverMisses: 0,
    portableFallbackMisses: 0,
    unexpectedMisses: 0,
    skipped: 0,
  };

  const resolveConfig = Effect.fn("ForkCacheMonitor.resolveConfig")(function* () {
    const env = yield* HostProcess.Environment;
    const envEnabled = parseEnvBoolean(env[FORK_CACHE_MONITOR_ENABLED_ENV]);
    const envMinTokens = parseEnvInt(env[FORK_CACHE_MONITOR_MIN_TOKENS_ENV], 0);
    const envMinRatio = parseEnvRatio(env[FORK_CACHE_MONITOR_MIN_RATIO_ENV]);
    return {
      enabled: configOverride?.enabled ?? envEnabled ?? DEFAULT_FORK_CACHE_MONITOR_CONFIG.enabled,
      minCacheableInputTokens:
        configOverride?.minCacheableInputTokens ??
        envMinTokens ??
        DEFAULT_FORK_CACHE_MONITOR_CONFIG.minCacheableInputTokens,
      minExpectedCacheHitRatio:
        configOverride?.minExpectedCacheHitRatio ??
        envMinRatio ??
        DEFAULT_FORK_CACHE_MONITOR_CONFIG.minExpectedCacheHitRatio,
      maxDiagnosticRecords:
        configOverride?.maxDiagnosticRecords ??
        DEFAULT_FORK_CACHE_MONITOR_CONFIG.maxDiagnosticRecords,
      notifyOnAccountSwitchover:
        configOverride?.notifyOnAccountSwitchover ??
        DEFAULT_FORK_CACHE_MONITOR_CONFIG.notifyOnAccountSwitchover,
      persistDiagnosticsToDisk:
        configOverride?.persistDiagnosticsToDisk ??
        DEFAULT_FORK_CACHE_MONITOR_CONFIG.persistDiagnosticsToDisk,
    } satisfies ForkCacheMonitorConfig;
  });

  const resolveDriverKind = Effect.fn("ForkCacheMonitor.resolveDriverKind")(function* (
    providerInstanceId: ProviderInstanceId,
    fallback?: ProviderDriverKind | null,
  ) {
    if (fallback !== undefined && fallback !== null) return fallback;
    if (Option.isNone(providerRegistry)) return null;
    const providers = yield* providerRegistry.value.getProviders.pipe(
      Effect.orElseSucceed(() => []),
    );
    return providers.find((provider) => provider.instanceId === providerInstanceId)?.driver ?? null;
  });

  const persistDiagnosticRecord = Effect.fn("ForkCacheMonitor.persistDiagnosticRecord")(function* (
    record: ForkCacheDiagnosticRecord,
    config: ForkCacheMonitorConfig,
  ) {
    if (
      !config.persistDiagnosticsToDisk ||
      Option.isNone(serverConfig) ||
      Option.isNone(fileSystem) ||
      Option.isNone(pathService)
    ) {
      return;
    }
    const logPath = pathService.value.join(
      serverConfig.value.logsDir,
      FORK_CACHE_DIAGNOSTIC_LOG_FILENAME,
    );
    const line = `${encodeDiagnosticJson(record)}\n`;
    yield* fileSystem.value.makeDirectory(serverConfig.value.logsDir, { recursive: true }).pipe(
      Effect.andThen(fileSystem.value.writeFileString(logPath, line, { flag: "a" })),
      Effect.catchCause((cause) =>
        Effect.logDebug("fork cache monitor failed to persist diagnostic record", {
          logPath,
          forkThreadId: record.forkThreadId,
          cause,
        }),
      ),
    );
  });

  const recordOutcome = Effect.fn("ForkCacheMonitor.recordOutcome")(function* (
    record: ForkCacheDiagnosticRecord,
    config: ForkCacheMonitorConfig,
    supersedesSkippedUnavailable = false,
  ) {
    if (supersedesSkippedUnavailable) {
      const priorIdx = ringBuffer.findLastIndex(
        (existing) =>
          existing.forkThreadId === record.forkThreadId &&
          existing.forkRunId === record.forkRunId &&
          existing.outcome === "skipped" &&
          existing.skipReason === "usage_unavailable",
      );
      if (priorIdx >= 0) {
        ringBuffer.splice(priorIdx, 1);
      }
      if (stats.skipped > 0) stats.skipped -= 1;
      if (stats.totalEvaluated > 0) stats.totalEvaluated -= 1;
    }

    ringBuffer.push(record);
    while (ringBuffer.length > config.maxDiagnosticRecords) {
      ringBuffer.shift();
    }

    stats.totalEvaluated += 1;
    if (record.outcome === "cache_hit") {
      stats.hits += 1;
    } else if (record.outcome === "skipped") {
      stats.skipped += 1;
    } else {
      stats.misses += 1;
      switch (record.missCause) {
        case "same_account_miss":
          stats.sameAccountMisses += 1;
          break;
        case "account_switchover":
          stats.accountSwitchoverMisses += 1;
          break;
        case "portable_context_fallback":
          stats.portableFallbackMisses += 1;
          break;
        default:
          stats.unexpectedMisses += 1;
          break;
      }
    }

    yield* persistDiagnosticRecord(record, config);

    if (record.outcome !== "cache_miss") {
      yield* Effect.logDebug("fork prompt-cache evaluation recorded", {
        parentThreadId: record.parentThreadId,
        forkThreadId: record.forkThreadId,
        forkRunId: record.forkRunId,
        forkKind: record.forkKind,
        driver: record.driver,
        model: record.model,
        outcome: record.outcome,
        skipReason: record.skipReason,
        inputTokens: record.inputTokens,
        cachedInputTokens: record.cachedInputTokens,
        cacheHitRatio: record.cacheHitRatio,
      });
      return;
    }

    const logFields = {
      parentThreadId: record.parentThreadId,
      forkThreadId: record.forkThreadId,
      forkRunId: record.forkRunId,
      forkKind: record.forkKind,
      driver: record.driver,
      providerInstanceId: record.providerInstanceId,
      model: record.model,
      preferredAccount: record.preferredAccount,
      servedAccount: record.servedAccount,
      // Keep `accountPin` as an alias for `preferredAccount` in structured logs.
      accountPin: record.preferredAccount,
      accountSwitched: record.accountSwitched,
      missCause: record.missCause,
      resolutionStrategy: record.resolutionStrategy,
      inputTokens: record.inputTokens,
      cachedInputTokens: record.cachedInputTokens,
      cacheCreationTokens: record.cacheCreationTokens,
      cacheHitRatio: record.cacheHitRatio,
      expectedPrefixCacheRatio: record.expectedPrefixCacheRatio,
      parentContextTokens: record.parentContextTokens,
      sourcePoint: record.sourcePoint,
      timestamp: record.timestamp,
    };

    if (record.missCause === "account_switchover") {
      yield* Effect.logInfo(
        "fork prompt-cache miss caused by CLIProxy account switchover",
        logFields,
      );
    } else {
      yield* Effect.logWarning("fork prompt-cache miss detected", logFields);
    }

    if (record.missCause === "account_switchover" && !config.notifyOnAccountSwitchover) {
      return;
    }

    const notification = formatForkCacheMissNotification(record);
    yield* PubSub.publish(notificationsPubSub, notification);
    if (Option.isSome(notifier)) {
      yield* notifier.value.notify(notification).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("fork cache miss notifier callback failed", {
            forkThreadId: record.forkThreadId,
            cause,
          }),
        ),
      );
    }
  });

  const registerFork: ForkCacheMonitorShape["registerFork"] = Effect.fn(
    "ForkCacheMonitor.registerFork",
  )((input) =>
    Effect.sync(() => {
      nonForkThreads.delete(input.forkThreadId);
      const existing = pendingForks.get(input.forkThreadId);
      const preferredAccount =
        normalizeAccount(input.preferredAccount) ??
        normalizeAccount(existing?.preferredAccount) ??
        normalizeAccount(pinStore.getPinnedAccount(input.forkThreadId)) ??
        normalizeAccount(pinStore.getBoundAccount(input.parentThreadId));
      rememberBoundedMap(
        pendingForks,
        input.forkThreadId,
        {
          ...existing,
          parentThreadId: input.parentThreadId,
          ...(input.forkKind === undefined ? {} : { forkKind: input.forkKind }),
          ...(preferredAccount === null ? {} : { preferredAccount }),
          ...(input.parentContextTokens === undefined
            ? {}
            : { parentContextTokens: input.parentContextTokens }),
          ...(input.sourcePoint === undefined ? {} : { sourcePoint: input.sourcePoint }),
          ...(input.driver === undefined ? {} : { driver: input.driver }),
        },
        MAX_TRACKED_THREADS,
      );
    }),
  );

  const loadParentContextTokens = Effect.fn("ForkCacheMonitor.loadParentContextTokens")(function* (
    parentThreadId: ThreadId,
    sourceRunId: RunId | undefined,
  ) {
    const parentRecords = yield* orchestrator
      .getThreadRecords(parentThreadId, ["runs", "attempts", "providerTurns"])
      .pipe(Effect.orElseSucceed(() => undefined));
    if (parentRecords === undefined) return null;
    const sourceRun =
      sourceRunId === undefined
        ? parentRecords.runs.findLast((run) => run.status === "completed")
        : parentRecords.runs.find((run) => run.id === sourceRunId);
    if (sourceRun === undefined) return null;
    const turn =
      latestProviderTurnForAttempt(parentRecords.providerTurns, sourceRun.activeAttemptId) ??
      parentRecords.providerTurns.findLast(
        (candidate) => candidate.providerThreadId === sourceRun.providerThreadId,
      );
    if (turn === undefined) return null;
    return (
      nonNegativeInt(turn.turnTokenUsage?.inputTokens) ??
      parentTokensFromTokenUsage(turn.tokenUsage)
    );
  });

  const evaluateForkRun: ForkCacheMonitorShape["evaluateForkRun"] = Effect.fn(
    "ForkCacheMonitor.evaluateForkRun",
  )(function* (input) {
    const config = yield* resolveConfig();
    if (!config.enabled) return null;

    const alreadyOutcome = evaluatedForkThreads.get(input.forkThreadId);
    if (alreadyOutcome !== undefined && alreadyOutcome !== "skipped") {
      return null;
    }

    const pending = pendingForks.get(input.forkThreadId);
    const records = yield* orchestrator
      .getThreadRecords(input.forkThreadId, [
        "runs",
        "attempts",
        "providerThreads",
        "providerTurns",
        "contextTransfers",
        "messages",
      ])
      .pipe(Effect.orElseSucceed(() => undefined));

    const thread = records?.thread;
    const forkTransfer = records?.contextTransfers.find(
      (transfer) => transfer.type === "fork" && transfer.targetThreadId === input.forkThreadId,
    );
    const parentThreadId =
      input.parentThreadId ??
      pending?.parentThreadId ??
      forkTransfer?.sourceThreadId ??
      (thread?.lineage.relationshipToParent === "fork" ? thread.lineage.parentThreadId : null) ??
      parentThreadIdFromForkedFrom(thread?.forkedFrom) ??
      null;

    if (parentThreadId === null) {
      rememberBoundedSet(nonForkThreads, input.forkThreadId, MAX_TRACKED_THREADS);
      return null;
    }

    const run = records?.runs.find((candidate) => candidate.id === input.forkRunId);
    // Only evaluate the first completed run on a forked thread.
    if (
      records !== undefined &&
      run !== undefined &&
      records.runs.some(
        (candidate) =>
          candidate.id !== run.id &&
          candidate.status === "completed" &&
          candidate.ordinal < run.ordinal,
      )
    ) {
      return null;
    }

    const attempt =
      records === undefined || run === undefined
        ? undefined
        : records.attempts.find((candidate) => candidate.id === run.activeAttemptId);
    const providerTurn =
      records === undefined
        ? undefined
        : (latestProviderTurnForAttempt(
            records.providerTurns,
            attempt?.id ?? run?.activeAttemptId,
          ) ??
          records.providerTurns.find((turn) => turn.id === attempt?.providerTurnId) ??
          records.providerTurns.findLast((turn) => turn.status === "completed"));
    const providerThread =
      records === undefined
        ? undefined
        : (records.providerThreads.find(
            (candidate) =>
              candidate.id === (providerTurn?.providerThreadId ?? run?.providerThreadId),
          ) ?? records.providerThreads[0]);

    const providerInstanceId =
      input.providerInstanceId ??
      run?.providerInstanceId ??
      thread?.providerInstanceId ??
      providerThread?.providerInstanceId;
    if (providerInstanceId === undefined) return null;

    const driver = yield* resolveDriverKind(
      providerInstanceId,
      input.driver ?? pending?.driver ?? providerThread?.driver ?? null,
    );

    const firstStepKey = firstStepUsageKey(input.forkThreadId, input.forkRunId);
    const recordedFirstStep = firstStepUsageByRun.get(firstStepKey);
    const normalizedUsage =
      input.usage ??
      recordedFirstStep ??
      extractNormalizedForkTurnUsage({
        turnTokenUsage: providerTurn?.turnTokenUsage,
        tokenUsage: providerTurn?.tokenUsage,
        contextUsage: providerThread?.contextUsage,
        driver,
      });

    // If an earlier run.updated already recorded a skip for missing usage and this still lacks usage, don't duplicate.
    if (alreadyOutcome === "skipped" && !normalizedUsage.usageAvailable) {
      return null;
    }

    const sourcePoint =
      input.sourcePoint ?? pending?.sourcePoint ?? forkTransfer?.sourcePoint ?? null;
    const resolutionStrategy =
      input.resolutionStrategy ??
      pending?.resolutionStrategy ??
      resolutionStrategyFromTransfer(forkTransfer);

    let parentContextTokens =
      nonNegativeInt(input.parentContextTokens) ??
      nonNegativeInt(pending?.parentContextTokens) ??
      parentTokensFromTokenUsage(forkTransfer?.sourceTokenUsage) ??
      null;
    if (parentContextTokens === null) {
      parentContextTokens = yield* loadParentContextTokens(
        parentThreadId,
        sourcePoint?.runId ??
          (thread?.forkedFrom?.type === "run" ? thread.forkedFrom.runId : undefined),
      );
    }

    const preferredAccount =
      normalizeAccount(input.preferredAccount) ??
      normalizeAccount(pending?.preferredAccount) ??
      normalizeAccount(pinStore.getPinnedAccount(input.forkThreadId)) ??
      normalizeAccount(pinStore.getBoundAccount(parentThreadId));

    const resolvedForkBound = yield* pinStore
      .resolveBoundAccount(input.forkThreadId)
      .pipe(Effect.orElseSucceed(() => undefined));
    const servedAccount =
      normalizeAccount(input.servedAccount) ??
      normalizeAccount(resolvedForkBound) ??
      normalizeAccount(pinStore.getBoundAccount(input.forkThreadId));

    const firstUserMessage =
      records === undefined || run === undefined
        ? records?.messages.find((message) => message.role === "user")
        : records.messages.find((message) => message.id === run.userMessageId);

    const forkKind =
      input.forkKind ??
      pending?.forkKind ??
      (thread === undefined
        ? "fork"
        : inferForkKind({
            thread,
            ...(firstUserMessage === undefined ? {} : { firstUserMessage }),
          }));

    const model =
      input.model ??
      providerTurn?.model ??
      providerTurn?.turnTokenUsage?.models?.[0] ??
      run?.modelSelection.model ??
      thread?.modelSelection.model ??
      null;

    const evaluation = evaluateForkCacheTelemetry({
      usage: normalizedUsage,
      parentContextTokens,
      preferredAccount,
      servedAccount,
      resolutionStrategy,
      runStatus: input.runStatus ?? run?.status,
      config,
    });

    const now = yield* DateTime.now;
    recordSequence += 1;
    const record: ForkCacheDiagnosticRecord = {
      id: TrimmedNonEmptyString.make(
        `fcm:${input.forkThreadId}:${input.forkRunId}:${recordSequence}`,
      ),
      timestamp: IsoDateTime.make(DateTime.formatIso(now)),
      parentThreadId,
      forkThreadId: input.forkThreadId,
      forkRunId: input.forkRunId,
      forkKind,
      driver,
      providerInstanceId,
      model,
      preferredAccount: evaluation.preferredAccount,
      servedAccount: evaluation.servedAccount,
      accountSwitched: evaluation.accountSwitched,
      resolutionStrategy,
      sourcePoint,
      outcome: evaluation.outcome,
      missCause: evaluation.missCause,
      skipReason: evaluation.skipReason,
      parentContextTokens: evaluation.parentContextTokens,
      inputTokens: evaluation.inputTokens,
      cachedInputTokens: evaluation.cachedInputTokens,
      cacheCreationTokens: evaluation.cacheCreationTokens,
      cacheHitRatio: evaluation.cacheHitRatio,
      expectedPrefixCacheRatio: evaluation.expectedPrefixCacheRatio,
      usageSource: evaluation.usageSource,
    };

    const supersedesSkippedUnavailable =
      alreadyOutcome === "skipped" && normalizedUsage.usageAvailable;
    rememberBoundedMap(
      evaluatedForkThreads,
      input.forkThreadId,
      record.outcome,
      MAX_TRACKED_THREADS,
    );
    if (record.outcome !== "skipped") {
      pendingForks.delete(input.forkThreadId);
      firstStepUsageByRun.delete(firstStepKey);
    }

    yield* recordOutcome(record, config, supersedesSkippedUnavailable);
    return record;
  });

  const handleEvent: ForkCacheMonitorShape["handleEvent"] = Effect.fn(
    "ForkCacheMonitor.handleEvent",
  )(
    function* (event) {
      if (event.type === "thread.created") {
        const thread = event.payload;
        const parentThreadId =
          thread.lineage.relationshipToParent === "fork"
            ? thread.lineage.parentThreadId
            : parentThreadIdFromForkedFrom(thread.forkedFrom);
        if (parentThreadId !== null) {
          yield* registerFork({
            forkThreadId: thread.id,
            parentThreadId,
            forkKind: inferForkKind({ thread }),
          });
        } else {
          rememberBoundedSet(nonForkThreads, thread.id, MAX_TRACKED_THREADS);
        }
        return;
      }

      if (event.type === "context-transfer.created" || event.type === "context-transfer.updated") {
        const transfer = event.payload;
        if (transfer.type !== "fork") return;
        nonForkThreads.delete(transfer.targetThreadId);
        const existing = pendingForks.get(transfer.targetThreadId);
        const preferredAccount =
          normalizeAccount(existing?.preferredAccount) ??
          normalizeAccount(pinStore.getPinnedAccount(transfer.targetThreadId)) ??
          normalizeAccount(pinStore.getBoundAccount(transfer.sourceThreadId));
        rememberBoundedMap(
          pendingForks,
          transfer.targetThreadId,
          {
            ...existing,
            parentThreadId: transfer.sourceThreadId,
            sourcePoint: transfer.sourcePoint,
            parentContextTokens:
              existing?.parentContextTokens ??
              parentTokensFromTokenUsage(transfer.sourceTokenUsage),
            resolutionStrategy: resolutionStrategyFromTransfer(transfer),
            ...(transfer.targetRunId === null ? {} : { targetRunId: transfer.targetRunId }),
            ...(preferredAccount === null ? {} : { preferredAccount }),
          },
          MAX_TRACKED_THREADS,
        );
        return;
      }

      if (event.type === "run.updated") {
        const run = event.payload;
        if (run.status !== "completed") return;
        if (nonForkThreads.has(event.threadId)) return;
        const already = evaluatedForkThreads.get(event.threadId);
        if (already !== undefined && already !== "skipped") return;
        if (!pendingForks.has(event.threadId) && run.ordinal > 1) return;
        yield* evaluateForkRun({
          forkThreadId: event.threadId,
          forkRunId: run.id,
          runStatus: run.status,
        });
        return;
      }

      if (event.type === "provider-turn.updated") {
        const turn = event.payload;
        if (event.runId === undefined) return;
        if (nonForkThreads.has(event.threadId)) return;
        const already = evaluatedForkThreads.get(event.threadId);
        if (already !== undefined && already !== "skipped") return;
        if (!pendingForks.has(event.threadId) && turn.ordinal > 1) return;

        // Capture the first non-zero per-step tokenUsage snapshot while running before Steps 2..N accumulate.
        const stepKey = firstStepUsageKey(event.threadId, event.runId);
        if (turn.status !== "completed") {
          if (!firstStepUsageByRun.has(stepKey)) {
            const stepUsage = extractFirstStepTokenUsage(turn.tokenUsage);
            if (stepUsage !== null) {
              rememberBoundedMap(firstStepUsageByRun, stepKey, stepUsage, MAX_TRACKED_THREADS);
            }
          }
          return;
        }

        const usage =
          firstStepUsageByRun.get(stepKey) ??
          extractNormalizedForkTurnUsage({
            turnTokenUsage: turn.turnTokenUsage,
            tokenUsage: turn.tokenUsage,
            driver: event.driver ?? null,
          });
        if (!usage.usageAvailable) return;
        yield* evaluateForkRun({
          forkThreadId: event.threadId,
          forkRunId: event.runId,
          ...(event.driver === undefined ? {} : { driver: event.driver }),
          usage,
          runStatus: "completed",
        });
      }
    },
    (effect, event) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("fork cache monitor event handling failed", {
            threadId: event.threadId,
            eventType: event.type,
            cause,
          }),
        ),
      ),
  );

  const reactionKeyFor = (event: OrchestrationV2DomainEvent): ThreadId | null => {
    switch (event.type) {
      case "thread.created":
      case "context-transfer.created":
      case "context-transfer.updated":
      case "run.updated":
      case "provider-turn.updated":
        return event.threadId;
      default:
        return null;
    }
  };

  const start: ForkCacheMonitorShape["start"] = Effect.fn("ForkCacheMonitor.start")(function* () {
    const reactions = yield* KeyedLock.makeRunner<ThreadId>();
    yield* forkParked(
      Stream.runForEach(orchestrator.streamReactorEvents("lifecycle"), (event) => {
        const key = reactionKeyFor(event);
        return key === null ? Effect.void : reactions.run(key, handleEvent(event));
      }),
    );
  });

  const getDiagnostics: ForkCacheMonitorShape["getDiagnostics"] = Effect.fn(
    "ForkCacheMonitor.getDiagnostics",
  )((query) =>
    Effect.sync(() => {
      let filtered = ringBuffer.slice();
      if (query?.outcome !== undefined) {
        filtered = filtered.filter((record) => record.outcome === query.outcome);
      }
      if (query?.missCause !== undefined) {
        filtered = filtered.filter((record) => record.missCause === query.missCause);
      }
      if (query?.forkKind !== undefined) {
        filtered = filtered.filter((record) => record.forkKind === query.forkKind);
      }
      if (query?.parentThreadId !== undefined) {
        filtered = filtered.filter((record) => record.parentThreadId === query.parentThreadId);
      }
      if (query?.forkThreadId !== undefined) {
        filtered = filtered.filter((record) => record.forkThreadId === query.forkThreadId);
      }
      if (query?.limit !== undefined && filtered.length > query.limit) {
        filtered = filtered.slice(filtered.length - query.limit);
      }
      return filtered;
    }),
  );

  const getStats: ForkCacheMonitorShape["getStats"] = Effect.fn("ForkCacheMonitor.getStats")(() =>
    Effect.sync(() => ({ ...stats })),
  );

  return ForkCacheMonitor.of({
    start,
    handleEvent,
    registerFork,
    evaluateForkRun,
    getDiagnostics,
    getStats,
    get notifications() {
      return Stream.fromPubSub(notificationsPubSub);
    },
  });
});

export const layer = Layer.effect(ForkCacheMonitor, make);
