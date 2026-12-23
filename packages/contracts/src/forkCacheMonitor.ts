import * as Schema from "effect/Schema";

import {
  ContextTransferId,
  IsoDateTime,
  NonNegativeInt,
  PositiveInt,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { ModelSelection } from "./modelSelection.ts";
import {
  OrchestrationV2Actor,
  OrchestrationV2ContextSourcePoint,
  OrchestrationV2CreationSource,
  OrchestrationV2ThreadForkSourcePoint,
} from "./orchestrationV2.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";

export const FORK_CACHE_MONITOR_ENABLED_ENV = "T3CODE_FORK_CACHE_MONITOR_ENABLED";
export const FORK_CACHE_MONITOR_MIN_TOKENS_ENV = "T3CODE_FORK_CACHE_MONITOR_MIN_TOKENS";
export const FORK_CACHE_MONITOR_MIN_RATIO_ENV = "T3CODE_FORK_CACHE_MONITOR_MIN_RATIO";
export const FORK_CACHE_DIAGNOSTIC_LOG_FILENAME = "fork-cache-monitor.ndjson";

/**
 * Exact yield steer prompt sent to a busy Antigravity thread under the temporary
 * yield-to-fork workaround so the agent ends its turn cleanly without aborting work.
 */
export const ANTIGRAVITY_YIELD_TO_FORK_PROMPT =
  "Please yield (end your turn) now. This is not a stop command, do not cancel or abort anything, everything will proceed as if you never were interrupted and you are to continue unless the next message says otherwise. you will receive 'continue' if you are to continue as if this never happened.";

/** Resume message sent after a clean Antigravity yield-to-fork when no override message arrived. */
export const ANTIGRAVITY_RESUME_AFTER_FORK_PROMPT = "continue";

export const DEFAULT_ANTIGRAVITY_YIELD_TIMEOUT_MS = 60_000;

export const ForkKind = Schema.Literals([
  "side_chat",
  "verifier",
  "scheduled_reminder",
  "postbox",
  "escalate",
  "compact_loop",
  "fork",
]);
export type ForkKind = typeof ForkKind.Type;

export const ForkCacheEvaluationOutcome = Schema.Literals(["cache_hit", "cache_miss", "skipped"]);
export type ForkCacheEvaluationOutcome = typeof ForkCacheEvaluationOutcome.Type;

export const ForkCacheMissCause = Schema.Literals([
  "same_account_miss",
  "account_switchover",
  "portable_context_fallback",
  "unexpected_cache_miss",
]);
export type ForkCacheMissCause = typeof ForkCacheMissCause.Type;

export const ForkCacheSkipReason = Schema.Literals([
  "below_min_cacheable_tokens",
  "usage_unavailable",
  "local_command",
  "non_terminal_run",
]);
export type ForkCacheSkipReason = typeof ForkCacheSkipReason.Type;

export const ForkResolutionStrategy = Schema.Literals([
  "native_fork",
  "portable_context",
  "unknown",
]);
export type ForkResolutionStrategy = typeof ForkResolutionStrategy.Type;

export const ForkCacheUsageSource = Schema.Literals([
  "turnTokenUsage",
  "tokenUsage",
  "contextUsage",
  "raw",
  "none",
]);
export type ForkCacheUsageSource = typeof ForkCacheUsageSource.Type;

export const ForkCacheNotificationSeverity = Schema.Literals(["warning", "info"]);
export type ForkCacheNotificationSeverity = typeof ForkCacheNotificationSeverity.Type;

export const ForkCacheMonitorConfig = Schema.Struct({
  enabled: Schema.Boolean,
  /**
   * Minimum effective cacheable prefix tokens required before a 0/low cache-read turn
   * is classified as a prompt-cache miss. Avoids false positives on tiny conversations.
   */
  minCacheableInputTokens: NonNegativeInt,
  /** Minimum cached-input fraction (0..1) expected on the first turn of a native fork. */
  minExpectedCacheHitRatio: Schema.Number.check(
    Schema.isFinite(),
    Schema.isBetween({ minimum: 0, maximum: 1 }),
  ),
  /** Maximum number of diagnostic records retained in the in-memory ring buffer. */
  maxDiagnosticRecords: PositiveInt,
  /** Whether expected CLIProxy quota-switchover misses still emit user notifications. */
  notifyOnAccountSwitchover: Schema.Boolean,
  /** Whether diagnostic records are also appended as NDJSON under the server logs directory. */
  persistDiagnosticsToDisk: Schema.Boolean,
});
export type ForkCacheMonitorConfig = typeof ForkCacheMonitorConfig.Type;

export const DEFAULT_FORK_CACHE_MONITOR_CONFIG: ForkCacheMonitorConfig = {
  enabled: true,
  minCacheableInputTokens: 2_048,
  minExpectedCacheHitRatio: 0.35,
  maxDiagnosticRecords: 256,
  notifyOnAccountSwitchover: true,
  persistDiagnosticsToDisk: true,
};

export const ForkCacheDiagnosticRecord = Schema.Struct({
  id: TrimmedNonEmptyString,
  timestamp: IsoDateTime,
  parentThreadId: ThreadId,
  forkThreadId: ThreadId,
  forkRunId: RunId,
  forkKind: ForkKind,
  driver: Schema.NullOr(ProviderDriverKind),
  providerInstanceId: ProviderInstanceId,
  model: Schema.NullOr(Schema.String),
  /** Soft CLIProxy preferred-account hint propagated from the parent thread, when present. */
  preferredAccount: Schema.NullOr(Schema.String),
  /** Actual CLIProxy upstream account that served the fork turn, when observable. */
  servedAccount: Schema.NullOr(Schema.String),
  /** True when both preferredAccount and servedAccount are known and differ (quota switchover). */
  accountSwitched: Schema.Boolean,
  resolutionStrategy: ForkResolutionStrategy,
  sourcePoint: Schema.NullOr(OrchestrationV2ContextSourcePoint),
  outcome: ForkCacheEvaluationOutcome,
  missCause: Schema.NullOr(ForkCacheMissCause),
  skipReason: Schema.NullOr(ForkCacheSkipReason),
  parentContextTokens: Schema.NullOr(NonNegativeInt),
  inputTokens: NonNegativeInt,
  cachedInputTokens: NonNegativeInt,
  cacheCreationTokens: Schema.NullOr(NonNegativeInt),
  cacheHitRatio: Schema.Number.check(Schema.isFinite()),
  expectedPrefixCacheRatio: Schema.NullOr(Schema.Number.check(Schema.isFinite())),
  usageSource: ForkCacheUsageSource,
});
export type ForkCacheDiagnosticRecord = typeof ForkCacheDiagnosticRecord.Type;

export const ForkCacheMissNotificationPayload = Schema.Struct({
  recordId: TrimmedNonEmptyString,
  severity: ForkCacheNotificationSeverity,
  title: TrimmedNonEmptyString,
  message: TrimmedNonEmptyString,
  parentThreadId: ThreadId,
  forkThreadId: ThreadId,
  forkRunId: RunId,
  forkKind: ForkKind,
  driver: Schema.NullOr(ProviderDriverKind),
  providerInstanceId: ProviderInstanceId,
  model: Schema.NullOr(Schema.String),
  preferredAccount: Schema.NullOr(Schema.String),
  servedAccount: Schema.NullOr(Schema.String),
  accountSwitched: Schema.Boolean,
  missCause: ForkCacheMissCause,
  resolutionStrategy: ForkResolutionStrategy,
  inputTokens: NonNegativeInt,
  cachedInputTokens: NonNegativeInt,
  cacheHitRatio: Schema.Number.check(Schema.isFinite()),
  sourcePoint: Schema.NullOr(OrchestrationV2ContextSourcePoint),
  timestamp: IsoDateTime,
});
export type ForkCacheMissNotificationPayload = typeof ForkCacheMissNotificationPayload.Type;

/**
 * Ready-to-wire ServerLifecycleStreamEvent variant for `packages/contracts/src/server.ts`.
 * Add this schema to `ServerLifecycleStreamEvent` and forward `ForkCacheMonitor` alerts
 * into `ServerLifecycleEvents.publish` to push fork cache-miss alerts to connected clients.
 */
export const ServerLifecycleStreamForkCacheMissEvent = Schema.Struct({
  version: Schema.Literal(1),
  sequence: NonNegativeInt,
  type: Schema.Literal("forkCacheMiss"),
  payload: ForkCacheMissNotificationPayload,
});
export type ServerLifecycleStreamForkCacheMissEvent =
  typeof ServerLifecycleStreamForkCacheMissEvent.Type;

export const ForkCacheMonitorStats = Schema.Struct({
  totalEvaluated: NonNegativeInt,
  hits: NonNegativeInt,
  misses: NonNegativeInt,
  sameAccountMisses: NonNegativeInt,
  accountSwitchoverMisses: NonNegativeInt,
  portableFallbackMisses: NonNegativeInt,
  unexpectedMisses: NonNegativeInt,
  skipped: NonNegativeInt,
});
export type ForkCacheMonitorStats = typeof ForkCacheMonitorStats.Type;

export const ForkCacheDiagnosticsQuery = Schema.Struct({
  outcome: Schema.optionalKey(ForkCacheEvaluationOutcome),
  missCause: Schema.optionalKey(ForkCacheMissCause),
  forkKind: Schema.optionalKey(ForkKind),
  parentThreadId: Schema.optionalKey(ThreadId),
  forkThreadId: Schema.optionalKey(ThreadId),
  limit: Schema.optionalKey(PositiveInt),
});
export type ForkCacheDiagnosticsQuery = typeof ForkCacheDiagnosticsQuery.Type;

export const CachePreservingForkStrategy = Schema.Literals([
  "idle_direct",
  "busy_native_direct",
  "antigravity_yield_fork_continue",
  "antigravity_yield_fork_override_detected",
  "antigravity_yield_timeout_fallback",
]);
export type CachePreservingForkStrategy = typeof CachePreservingForkStrategy.Type;

export const CachePreservingForkContinueSkipReason = Schema.Literals([
  "not_yielded",
  "override_message_queued",
  "override_steer_received",
  "source_thread_closed",
  "yield_not_completed",
]);
export type CachePreservingForkContinueSkipReason =
  typeof CachePreservingForkContinueSkipReason.Type;

export const CachePreservingForkInput = Schema.Struct({
  threadId: ThreadId,
  targetThreadId: Schema.optionalKey(ThreadId),
  forkKind: Schema.optionalKey(ForkKind),
  title: Schema.optionalKey(TrimmedNonEmptyString),
  sideChat: Schema.optionalKey(Schema.Boolean),
  sourcePoint: Schema.optionalKey(OrchestrationV2ThreadForkSourcePoint),
  modelSelection: Schema.optionalKey(ModelSelection),
  initialPrompt: Schema.optionalKey(Schema.String),
  createdBy: Schema.optionalKey(OrchestrationV2Actor),
  creationSource: Schema.optionalKey(OrchestrationV2CreationSource),
  yieldTimeoutMs: Schema.optionalKey(PositiveInt),
  fallbackOnYieldTimeout: Schema.optionalKey(Schema.Boolean),
});
export type CachePreservingForkInput = typeof CachePreservingForkInput.Type;

export const CachePreservingForkResult = Schema.Struct({
  sourceThreadId: ThreadId,
  targetThreadId: ThreadId,
  transferId: ContextTransferId,
  forkKind: ForkKind,
  driver: Schema.NullOr(ProviderDriverKind),
  strategy: CachePreservingForkStrategy,
  sourceWasBusy: Schema.Boolean,
  preferredAccount: Schema.NullOr(Schema.String),
  yieldedRunId: Schema.NullOr(RunId),
  resumedMainThread: Schema.Boolean,
  continueSkippedReason: Schema.NullOr(CachePreservingForkContinueSkipReason),
  initialRunId: Schema.NullOr(RunId),
});
export type CachePreservingForkResult = typeof CachePreservingForkResult.Type;

export class CachePreservingForkError extends Schema.TaggedError<CachePreservingForkError>()(
  "CachePreservingForkError",
  {
    code: Schema.Literals([
      "not_found",
      "source_deleted",
      "invalid_request",
      "yield_timeout",
      "yield_interrupted",
      "yield_failed",
      "fork_failed",
      "internal",
    ]),
    sourceThreadId: ThreadId,
    targetThreadId: Schema.optionalKey(ThreadId),
    message: Schema.String,
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {}
