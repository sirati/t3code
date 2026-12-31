import { CommandId, MessageId, type RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
  type EmergencyAckInput,
  type EmergencyAckResult,
  type EmergencyAttempt,
  type EmergencyAttemptOutcome,
  type EmergencyState,
  type EmergencyStatus,
  type EmergencyTriggerInput,
} from "@t3tools/contracts/emergency";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  isProviderNativeSubagentThread,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { EMERGENCY_ACK_TOOL_NAME } from "@t3tools/contracts/orchestratorMcp";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import { type ServerSettings, UsageLimitSourceConfig } from "@t3tools/contracts/settings";
import { settingsSecretLiteral } from "@t3tools/contracts/settingsSecretValue";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import {
  antigravityWindowLimitsModel,
  hubRoutes,
  windowLimitsModel,
} from "@t3tools/shared/usageLimits";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import { resolveSettingsSecrets } from "../secrets/settingsSecretValue.ts";
import * as Settings from "../serverSettings.ts";
import * as CliproxyRecovery from "../usage/CliproxyRecovery.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as GpuSwitchClient from "./GpuSwitchClient.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { cliproxyRouteModelFor } from "./UsageLimitRecoveryWorker.ts";

const CLIPROXY_REFRESH_COOLDOWN_MS = 60_000;
const CLIPROXY_REFRESH_TIMEOUT = Duration.seconds(10);
const CLIPROXY_AVAILABILITY_TIMEOUT = Duration.seconds(10);
const TIER1_MAX_RETRIES = 5;
const TIER1_RETRY_WINDOW_MS = 60_000;
const TIER1_RETRY_BACKOFF_MS = [2_000, 4_000, 8_000, 12_000, 15_000] as const;
const NINFER_POLL_INTERVAL = Duration.seconds(2);
const NINFER_READY_TIMEOUT_MS = 15 * 60 * 1_000;
const MAX_TRACKED_EMERGENCIES = 512;

const TERMINAL_RUN_STATUSES: ReadonlySet<OrchestrationV2Run["status"]> = new Set([
  "completed",
  "failed",
  "interrupted",
  "cancelled",
  "rolled_back",
]);

const TERMINAL_EMERGENCY_STATES: ReadonlySet<EmergencyState> = new Set([
  "acknowledged",
  "exhausted",
  "failed",
]);

const encodeJsonString = Schema.encodeSync(Schema.fromJsonString(Schema.String));

export class EmergencyThreadNotFoundError extends Schema.TaggedError<EmergencyThreadNotFoundError>()(
  "EmergencyThreadNotFoundError",
  { threadId: ThreadId },
) {
  override get message(): string {
    return `Thread ${this.threadId} was not found.`;
  }
}

export class EmergencyNotFoundError extends Schema.TaggedError<EmergencyNotFoundError>()(
  "EmergencyNotFoundError",
  { emergencyId: Schema.String },
) {
  override get message(): string {
    return `Emergency "${this.emergencyId}" was not found.`;
  }
}

export class EmergencyForbiddenError extends Schema.TaggedError<EmergencyForbiddenError>()(
  "EmergencyForbiddenError",
  {
    emergencyId: Schema.String,
    threadId: ThreadId,
  },
) {
  override get message(): string {
    return `Thread ${this.threadId} is not handling emergency "${this.emergencyId}".`;
  }
}

export class EmergencyService extends Context.Service<
  EmergencyService,
  {
    readonly trigger: (
      threadId: ThreadId,
      input: EmergencyTriggerInput,
    ) => Effect.Effect<EmergencyStatus, EmergencyThreadNotFoundError>;
    readonly acknowledge: (
      emergencyId: string,
      input: EmergencyAckInput & { readonly callerThreadId?: ThreadId | undefined },
    ) => Effect.Effect<EmergencyAckResult, EmergencyNotFoundError | EmergencyForbiddenError>;
    readonly getStatus: (
      emergencyId: string,
    ) => Effect.Effect<EmergencyStatus, EmergencyNotFoundError>;
    readonly hasActiveEmergencyForThread: (threadId: ThreadId) => Effect.Effect<boolean>;
  }
>()("t3/orchestration-v2/EmergencyService") {}

interface ObservedRunTerminal {
  readonly status: OrchestrationV2Run["status"];
  readonly usageLimited: boolean;
}

interface EmergencyRecord {
  status: EmergencyStatus;
  readonly ackDeferred: Deferred.Deferred<EmergencyAckResult>;
  readonly knownThreadIds: Set<ThreadId>;
}

type AvailabilityStatus = "available" | "unavailable" | "unknown";

function cloneStatus(status: EmergencyStatus): EmergencyStatus {
  return {
    ...status,
    attempts: status.attempts.map((attempt) => ({ ...attempt })),
  };
}

function isThreadLocallyUsageLimited(
  shell: Pick<
    OrchestrationV2ThreadShell,
    "status" | "lastErrorClass" | "usageLimitResetAt" | "limitRecovery" | "latestRunId" | "goal"
  >,
  nowMs: number,
): boolean {
  if ((shell.status as string) === "usage_limited") return true;
  if (shell.goal?.status === "usage_limited" || shell.goal?.status === "budget_limited") {
    return true;
  }
  const resetAt = shell.usageLimitResetAt ?? null;
  if (resetAt !== null) {
    const parsed = Date.parse(resetAt);
    if (Number.isFinite(parsed) && parsed > nowMs) return true;
  }
  if (shell.lastErrorClass === "usage_limit" && shell.status === "failed") {
    if (resetAt === null) return true;
    const parsed = Date.parse(resetAt);
    if (!Number.isFinite(parsed) || parsed > nowMs) return true;
  }
  if (
    shell.limitRecovery != null &&
    shell.limitRecovery.source !== "provider_error" &&
    shell.latestRunId !== null &&
    shell.limitRecovery.runId === shell.latestRunId
  ) {
    const recoveryResetAt = shell.limitRecovery.resetAt;
    if (recoveryResetAt === null) return true;
    const parsed = Date.parse(recoveryResetAt);
    if (!Number.isFinite(parsed) || parsed > nowMs) return true;
  }
  return false;
}

function cliproxyProviderForDriver(driver: string): "claude" | "codex" | "antigravity" | undefined {
  if (driver === "claudeAgent") return "claude";
  if (driver === "codex") return "codex";
  if (driver === "antigravity") return "antigravity";
  return undefined;
}

function evaluateSnapshotAvailability(
  snapshots: ReadonlyArray<UsageLimitSourceSnapshot>,
  driver: ProviderDriverKind,
  model: string,
  nowMs: number,
): AvailabilityStatus {
  const cliproxySnapshots = snapshots.filter(
    (snapshot) => snapshot.kind === "cliproxy" && !snapshot.error,
  );
  if (cliproxySnapshots.length === 0) return "unknown";
  const routes = hubRoutes(cliproxySnapshots, driver, model);
  const accounts = cliproxySnapshots.flatMap((snapshot) => snapshot.accounts).filter(routes);
  if (accounts.length === 0) return "unknown";
  let sawUnknown = false;
  for (const account of accounts) {
    if (account.usageLimits.unavailable) {
      sawUnknown = true;
      continue;
    }
    const applicable = account.usageLimits.windows.filter(
      (window) =>
        windowLimitsModel(window, model) &&
        (account.driver !== "antigravity" || antigravityWindowLimitsModel(window, model)),
    );
    if (applicable.length === 0) {
      sawUnknown = true;
      continue;
    }
    const blocked = applicable.some((window) => {
      if (window.usedPercent < 100) return false;
      if (window.resetsAt === undefined) return true;
      const resetMs = Date.parse(window.resetsAt);
      return !Number.isFinite(resetMs) || resetMs > nowMs;
    });
    if (!blocked) return "available";
  }
  return sawUnknown ? "unknown" : "unavailable";
}

function buildOwningThreadEmergencyPrompt(input: EmergencyTriggerInput): string {
  const emergencyIdJson = encodeJsonString(input.emergencyId);
  const metadataLines =
    input.metadata && Object.keys(input.metadata).length > 0
      ? ["", "Metadata:", ...Object.entries(input.metadata).map(([k, v]) => `- ${k}: ${v}`)]
      : [];
  return [
    "[EMERGENCY NOTIFICATION]",
    `Emergency ID: ${input.emergencyId}`,
    `Source: ${input.source}`,
    `Reason: ${input.reason}`,
    "",
    "IMMEDIATE FIRST ACTION REQUIRED:",
    `1. Call \`${EMERGENCY_ACK_TOOL_NAME}({ "emergencyId": ${emergencyIdJson} })\` as your very first action to acknowledge this emergency and stop escalation.`,
    `   If \`${EMERGENCY_ACK_TOOL_NAME}\` is not yet in your tool list, invoke it directly via \`tool_call({ "name": "${EMERGENCY_ACK_TOOL_NAME}", "arguments": { "emergencyId": ${emergencyIdJson} } })\` (or HTTP POST \`/api/orchestration/emergency/${encodeURIComponent(input.emergencyId)}/ack\`).`,
    "2. Then address the emergency below immediately.",
    ...metadataLines,
    "",
    "Emergency message:",
    input.message,
  ].join("\n");
}

function buildEmergencyWorkerPrompt(input: {
  readonly trigger: EmergencyTriggerInput;
  readonly owningThread: Pick<
    OrchestrationV2ThreadShell,
    "id" | "title" | "projectId" | "worktreePath" | "branch"
  >;
  readonly tier: "emergency_worker" | "local_ninfer";
  readonly workerId: string;
}): string {
  const emergencyIdJson = encodeJsonString(input.trigger.emergencyId);
  const owningThreadIdJson = encodeJsonString(input.owningThread.id);
  const metadataLines =
    input.trigger.metadata && Object.keys(input.trigger.metadata).length > 0
      ? ["", "Metadata:", ...Object.entries(input.trigger.metadata).map(([k, v]) => `- ${k}: ${v}`)]
      : [];
  const roleNote =
    input.tier === "local_ninfer"
      ? "You are the Tier 3 local NInfer last-resort emergency responder (all remote emergency workers were exhausted)."
      : `You are an escalated Tier 2 emergency responder (${input.workerId}) acting on behalf of the owning thread.`;
  const workspaceLines = [
    `- Owning thread ID: ${input.owningThread.id}`,
    `- Owning thread title: ${input.owningThread.title}`,
    `- Project ID: ${input.owningThread.projectId}`,
    ...(input.owningThread.worktreePath
      ? [`- Worktree path: ${input.owningThread.worktreePath}`]
      : []),
    ...(input.owningThread.branch ? [`- Branch: ${input.owningThread.branch}`] : []),
  ];
  return [
    `[EMERGENCY RESPONDER: ${input.trigger.reason}]`,
    `Emergency ID: ${input.trigger.emergencyId}`,
    `Source: ${input.trigger.source}`,
    `Reason: ${input.trigger.reason}`,
    roleNote,
    "",
    "IMMEDIATE FIRST ACTION REQUIRED:",
    `1. Call \`${EMERGENCY_ACK_TOOL_NAME}({ "emergencyId": ${emergencyIdJson} })\` as your very first action to acknowledge this emergency and stop escalation.`,
    `2. Read the owning thread via \`t3_thread_read({ "threadId": ${owningThreadIdJson} })\` if needed, and resolve the emergency end-to-end.`,
    "",
    "Owning thread context:",
    ...workspaceLines,
    ...metadataLines,
    "",
    "Emergency message:",
    input.trigger.message,
  ].join("\n");
}

function inheritedWorkspaceStrategy(
  owningThread: Pick<OrchestrationV2ThreadShell, "worktreePath" | "branch">,
): ThreadLaunch.ThreadLaunchWorkspaceStrategy {
  if (owningThread.worktreePath !== null) {
    return {
      type: "existing_worktree",
      worktreePath: owningThread.worktreePath,
      ...(owningThread.branch === null ? {} : { branch: owningThread.branch }),
    };
  }
  return {
    type: "root",
    ...(owningThread.branch === null ? {} : { branch: owningThread.branch }),
  };
}

function shortErrorSummary(error: unknown): string {
  if (error instanceof Error && error.message.trim().length > 0) {
    return error.message.trim().slice(0, 512);
  }
  return String(error).slice(0, 512);
}

const make = Effect.gen(function* () {
  const serverSettings = yield* Settings.ServerSettingsService;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const threadLaunch = Option.getOrUndefined(
    yield* Effect.serviceOption(ThreadLaunch.ThreadLaunchService),
  );
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const usageLimitSources = Option.getOrUndefined(
    yield* Effect.serviceOption(UsageLimitSources.UsageLimitSources),
  );
  const cliproxyRecovery = yield* CliproxyRecovery.CliproxyRecovery;
  const gpuSwitch = yield* GpuSwitchClient.GpuSwitchClient;
  const digest = yield* Digest.Digest;
  const secretResolver = Option.getOrUndefined(
    yield* Effect.serviceOption(SecretResolver.SecretResolver),
  );

  const serviceScope = yield* Scope.make("sequential");
  yield* Effect.addFinalizer(() => Scope.close(serviceScope, Exit.void));

  const records = new Map<string, EmergencyRecord>();
  const runWaiters = new Map<
    RunId,
    {
      readonly threadId: ThreadId;
      readonly deferred: Deferred.Deferred<ObservedRunTerminal>;
    }
  >();
  const usageLimitedRunIds = new Set<RunId>();

  const refreshLock = yield* Semaphore.make(1);
  let lastCliproxyRefreshAtMs = Number.NEGATIVE_INFINITY;

  const isRunUsageLimited = Effect.fn("EmergencyService.isRunUsageLimited")(function* (
    threadId: ThreadId,
    runId: RunId,
  ) {
    if (usageLimitedRunIds.has(runId)) return true;
    const shell = yield* threads
      .getThreadShell(threadId)
      .pipe(Effect.orElseSucceed((): OrchestrationV2ThreadShell | null => null));
    if (shell === null) return false;
    const nowMs = yield* Clock.currentTimeMillis;
    if (shell.latestRunId === runId && shell.lastErrorClass === "usage_limit") {
      return true;
    }
    if (shell.limitRecovery?.runId === runId && shell.limitRecovery.source !== "provider_error") {
      return true;
    }
    return shell.latestRunId === runId && isThreadLocallyUsageLimited(shell, nowMs);
  });

  // Single reactor stream watcher wakes active run waiters without polling.
  const watchRuns = orchestrator.streamReactorEvents("withTurnItems").pipe(
    Stream.runForEach(
      // Untraced: per-event stream dispatch for run terminal notifications.
      Effect.fnUntraced(function* (event) {
        if (
          event.type === "turn-item.updated" &&
          event.payload.type === "error" &&
          event.payload.failure?.class === "usage_limit" &&
          event.payload.runId !== null
        ) {
          usageLimitedRunIds.add(event.payload.runId);
          if (usageLimitedRunIds.size > 256) {
            const oldest = usageLimitedRunIds.values().next().value;
            if (oldest !== undefined) usageLimitedRunIds.delete(oldest);
          }
          return;
        }
        if (event.type !== "run.updated") return;
        const run = event.payload;
        if (!TERMINAL_RUN_STATUSES.has(run.status)) return;
        const waiter = runWaiters.get(run.id);
        if (waiter === undefined) return;
        const usageLimited =
          run.status === "failed" ? yield* isRunUsageLimited(waiter.threadId, run.id) : false;
        runWaiters.delete(run.id);
        yield* Deferred.succeed(waiter.deferred, { status: run.status, usageLimited });
      }),
    ),
    Effect.ignoreCause({ log: true }),
  );
  yield* Effect.forkIn(watchRuns, serviceScope);

  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);

  const touchRecord = Effect.fnUntraced(function* (
    record: EmergencyRecord,
    patch: Partial<EmergencyStatus>,
  ) {
    const updatedAt = yield* nowIso;
    record.status = {
      ...record.status,
      ...patch,
      updatedAt,
    };
  });

  const appendAttempt = Effect.fnUntraced(function* (
    record: EmergencyRecord,
    attempt: EmergencyAttempt,
  ) {
    const updatedAt = yield* nowIso;
    const index = record.status.attempts.length;
    record.status = {
      ...record.status,
      attempts: [...record.status.attempts, attempt],
      updatedAt,
    };
    return index;
  });

  const finishAttempt = Effect.fnUntraced(function* (
    record: EmergencyRecord,
    attemptIndex: number,
    outcome: EmergencyAttemptOutcome,
    detail?: string,
  ) {
    const finishedAt = yield* nowIso;
    record.status = {
      ...record.status,
      attempts: record.status.attempts.map((attempt, index) =>
        index === attemptIndex
          ? {
              ...attempt,
              outcome,
              finishedAt,
              ...(detail === undefined ? {} : { detail }),
            }
          : attempt,
      ),
      updatedAt: finishedAt,
    };
  });

  const sleepUnlessAcked = (
    ackDeferred: Deferred.Deferred<EmergencyAckResult>,
    duration: Duration.Input,
  ): Effect.Effect<boolean> =>
    Deferred.await(ackDeferred).pipe(
      Effect.as(true),
      Effect.timeoutOption(duration),
      Effect.map(Option.getOrElse(() => false)),
    );

  const refreshCliproxyIfStale = Effect.fn("EmergencyService.refreshCliproxyIfStale")(function* () {
    if (usageLimitSources === undefined) return;
    const nowMs = yield* Clock.currentTimeMillis;
    if (nowMs - lastCliproxyRefreshAtMs < CLIPROXY_REFRESH_COOLDOWN_MS) {
      return;
    }
    yield* usageLimitSources.refreshFresh.pipe(
      Effect.timeoutOption(CLIPROXY_REFRESH_TIMEOUT),
      Effect.ignoreCause({ log: true }),
    );
    lastCliproxyRefreshAtMs = yield* Clock.currentTimeMillis;
  }, refreshLock.withPermits(1));

  const resolveCliproxySources = Effect.fn("EmergencyService.resolveCliproxySources")(function* (
    usageLimitSourceConfigs: Readonly<Record<string, UsageLimitSourceConfig>>,
  ) {
    const entries = Object.entries(usageLimitSourceConfigs)
      .filter(([, source]) => source.kind === "cliproxy" && source.enabled)
      .toSorted(([a], [b]) => a.localeCompare(b));
    const resolved: Array<UsageLimitSourceConfig> = [];
    for (const [, source] of entries) {
      const managementKey =
        typeof source.managementKey === "string"
          ? source.managementKey.trim()
          : secretResolver === undefined
            ? ""
            : yield* resolveSettingsSecrets(secretResolver, UsageLimitSourceConfig, source).pipe(
                Effect.map((value) => settingsSecretLiteral(value.managementKey).trim()),
                Effect.orElseSucceed(() => ""),
              );
      if (!managementKey) continue;
      resolved.push({ ...source, managementKey });
    }
    return resolved;
  });

  const checkModelAvailability = Effect.fn("EmergencyService.checkModelAvailability")(function* (
    settings: ServerSettings,
    selection: ModelSelection,
  ): Effect.fn.Return<AvailabilityStatus> {
    const driver = settings.providerInstances[selection.instanceId]?.driver ?? selection.instanceId;
    const provider = cliproxyProviderForDriver(driver);
    if (provider === undefined) return "unknown";

    const resolvedSources = yield* resolveCliproxySources(settings.usageLimitSources);
    if (resolvedSources.length > 0) {
      const routeModel = cliproxyRouteModelFor(provider, selection.model, selection.options);
      const checked = yield* cliproxyRecovery
        .checkRouteAvailability(resolvedSources, {
          provider,
          model: routeModel,
        })
        .pipe(
          Effect.timeoutOption(CLIPROXY_AVAILABILITY_TIMEOUT),
          Effect.map(Option.getOrUndefined),
          Effect.orElseSucceed(() => undefined),
        );
      if (checked !== undefined && checked.status !== "unknown") {
        return checked.status === "available" && checked.budgetConfirmed === false
          ? "unknown"
          : checked.status;
      }
    }

    if (usageLimitSources === undefined) return "unknown";
    const snapshots = yield* usageLimitSources.current.pipe(
      Effect.orElseSucceed((): ReadonlyArray<UsageLimitSourceSnapshot> => []),
    );
    const nowMs = yield* Clock.currentTimeMillis;
    return evaluateSnapshotAvailability(
      snapshots,
      ProviderDriverKind.make(driver),
      selection.model,
      nowMs,
    );
  });

  const waitForRunOrAck = Effect.fn("EmergencyService.waitForRunOrAck")(function* (
    record: EmergencyRecord,
    targetThreadId: ThreadId,
    runId: RunId,
    ackTimeoutSecs: number,
  ) {
    if (yield* Deferred.isDone(record.ackDeferred)) {
      return { kind: "acknowledged" as const };
    }
    const terminalDeferred = yield* Deferred.make<ObservedRunTerminal>();
    runWaiters.set(runId, { threadId: targetThreadId, deferred: terminalDeferred });

    return yield* Effect.gen(function* () {
      // Check current projection state after registering waiter so a fast run cannot be missed.
      const existingRun = yield* threads
        .getThreadRecords(targetThreadId, ["runs"], { runIds: [runId] })
        .pipe(
          Effect.map(({ runs }) => runs.find((candidate) => candidate.id === runId)),
          Effect.orElseSucceed(() => undefined),
        );
      if (existingRun !== undefined && TERMINAL_RUN_STATUSES.has(existingRun.status)) {
        const usageLimited =
          existingRun.status === "failed" ? yield* isRunUsageLimited(targetThreadId, runId) : false;
        yield* Deferred.succeed(terminalDeferred, {
          status: existingRun.status,
          usageLimited,
        });
      }

      return yield* Effect.raceFirst(
        Deferred.await(record.ackDeferred).pipe(Effect.as({ kind: "acknowledged" as const })),
        Deferred.await(terminalDeferred).pipe(
          Effect.map((terminal) => ({ kind: "run_terminal" as const, ...terminal })),
        ),
      ).pipe(
        Effect.timeoutOption(Duration.seconds(ackTimeoutSecs)),
        Effect.map(Option.getOrElse(() => ({ kind: "ack_timeout" as const }))),
      );
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (runWaiters.get(runId)?.deferred === terminalDeferred) {
            runWaiters.delete(runId);
          }
        }),
      ),
    );
  });

  const allocateScopedId = Effect.fn("EmergencyService.allocateScopedId")(function* (
    prefix: string,
    key: string,
  ) {
    const hash = yield* digest
      .digestHex(Digest.sha256, new TextEncoder().encode(key))
      .pipe(Effect.orDie);
    return `${prefix}:${hash.slice(0, 32)}`;
  });

  const deliverToOwningThread = Effect.fn("EmergencyService.deliverToOwningThread")(function* (
    owningThread: OrchestrationV2ThreadShell,
    input: EmergencyTriggerInput,
    attemptNumber: number,
  ) {
    const shell =
      (yield* threads
        .getThreadShell(owningThread.id)
        .pipe(Effect.orElseSucceed((): OrchestrationV2ThreadShell | null => null))) ?? owningThread;
    const key = `${input.emergencyId}:tier1:${attemptNumber}`;
    const commandId = CommandId.make(yield* allocateScopedId("emergency-cmd", key));
    const messageId = MessageId.make(yield* allocateScopedId("emergency-msg", key));
    const text = buildOwningThreadEmergencyPrompt(input);

    const sendWithMode = (mode: ThreadManagement.ThreadManagementSendMode, suffix = "") =>
      threads.sendToThread({
        projectId: shell.projectId,
        threadId: shell.id,
        commandId: suffix ? CommandId.make(`${commandId}${suffix}`) : commandId,
        messageId: suffix ? MessageId.make(`${messageId}${suffix}`) : messageId,
        text,
        attachments: [],
        mode,
        createdBy: "agent",
        creationSource: "mcp",
      });

    if (shell.activeRunId !== null && shell.pendingRuntimeRequest == null) {
      return yield* sendWithMode("steer").pipe(
        Effect.catchTags({
          OrchestratorSteerBlockedByQuestionError: () => sendWithMode("queue", ":queue"),
        }),
      );
    }
    return yield* sendWithMode(shell.pendingRuntimeRequest != null ? "queue" : "auto");
  });

  const runTier1 = Effect.fn("EmergencyService.runTier1")(function* (
    record: EmergencyRecord,
    owningThread: OrchestrationV2ThreadShell,
    input: EmergencyTriggerInput,
    settings: ServerSettings,
    ackTimeoutSecs: number,
  ): Effect.fn.Return<"acknowledged" | "escalate"> {
    if (yield* Deferred.isDone(record.ackDeferred)) return "acknowledged";

    const startedAt = yield* nowIso;
    if (owningThread.archivedAt !== null || isProviderNativeSubagentThread(owningThread)) {
      yield* appendAttempt(record, {
        tier: "owning_thread",
        targetThreadId: owningThread.id,
        modelSelection: owningThread.modelSelection,
        outcome: "skipped_unsendable",
        startedAt,
        finishedAt: startedAt,
        detail:
          owningThread.archivedAt !== null
            ? "Owning thread is archived."
            : "Owning thread is a read-only provider-native subagent.",
      });
      return "escalate";
    }

    const nowMs = yield* Clock.currentTimeMillis;
    const t3ThinksOutOfBudget = isThreadLocallyUsageLimited(owningThread, nowMs);
    const cliproxyStatus = yield* checkModelAvailability(settings, owningThread.modelSelection);

    // Dual-confirmation rule: skip Tier 1 on budget grounds ONLY when both T3 local state
    // AND a fresh CLIProxy check agree the route is out of budget.
    if (t3ThinksOutOfBudget && cliproxyStatus === "unavailable") {
      yield* appendAttempt(record, {
        tier: "owning_thread",
        targetThreadId: owningThread.id,
        modelSelection: owningThread.modelSelection,
        outcome: "skipped_out_of_budget",
        startedAt,
        finishedAt: startedAt,
        detail: "Dual-confirmed out of budget (T3 local state and fresh CLIProxy check).",
      });
      return "escalate";
    }

    let firstFailureAtMs: number | undefined;
    let retriesUsed = 0;

    for (let attemptNumber = 0; attemptNumber <= TIER1_MAX_RETRIES; attemptNumber += 1) {
      if (yield* Deferred.isDone(record.ackDeferred)) return "acknowledged";

      const attemptStartedAt = yield* nowIso;
      yield* touchRecord(record, {
        state: "delivering",
        tier: "owning_thread",
        activeWorkerThreadId: null,
        activeModelSelection: owningThread.modelSelection,
      });
      const attemptIndex = yield* appendAttempt(record, {
        tier: "owning_thread",
        targetThreadId: owningThread.id,
        modelSelection: owningThread.modelSelection,
        outcome: "in_progress",
        startedAt: attemptStartedAt,
      });

      const delivered = yield* deliverToOwningThread(owningThread, input, attemptNumber).pipe(
        Effect.result,
      );

      if (delivered._tag === "Success") {
        yield* touchRecord(record, { state: "awaiting_ack" });
        const waitResult = yield* waitForRunOrAck(
          record,
          owningThread.id,
          delivered.success.run.id,
          ackTimeoutSecs,
        );
        if (waitResult.kind === "acknowledged" || (yield* Deferred.isDone(record.ackDeferred))) {
          return "acknowledged";
        }
        if (waitResult.kind === "ack_timeout") {
          yield* finishAttempt(
            record,
            attemptIndex,
            "ack_timeout",
            `Owning thread did not acknowledge within ${ackTimeoutSecs}s.`,
          );
          return "escalate";
        }
        if (waitResult.usageLimited) {
          yield* finishAttempt(
            record,
            attemptIndex,
            "usage_limited",
            "Owning thread hit a usage limit before acknowledging.",
          );
          return "escalate";
        }
        if (waitResult.status === "completed") {
          yield* finishAttempt(
            record,
            attemptIndex,
            "completed_without_ack",
            "Owning thread run completed without acknowledging.",
          );
          return "escalate";
        }
        // Harness/startup failure (failed/interrupted/cancelled/rolled_back): eligible for retry.
        yield* finishAttempt(
          record,
          attemptIndex,
          "run_failed",
          `Owning thread run ended with status "${waitResult.status}" before acknowledging.`,
        );
      } else {
        yield* finishAttempt(
          record,
          attemptIndex,
          "delivery_failed",
          shortErrorSummary(delivered.failure),
        );
        const failureTag =
          typeof delivered.failure === "object" &&
          delivered.failure !== null &&
          "_tag" in delivered.failure
            ? String((delivered.failure as { readonly _tag: unknown })._tag)
            : undefined;
        if (
          failureTag === "ThreadManagementThreadArchivedError" ||
          failureTag === "ThreadManagementThreadNotFoundError" ||
          failureTag === "ThreadManagementProviderInstanceDisabledError" ||
          failureTag === "OrchestratorSubagentThreadReadOnlyError"
        ) {
          return "escalate";
        }
      }

      if (yield* Deferred.isDone(record.ackDeferred)) return "acknowledged";

      const failureNowMs = yield* Clock.currentTimeMillis;
      firstFailureAtMs ??= failureNowMs;
      const elapsedMs = failureNowMs - firstFailureAtMs;
      if (retriesUsed >= TIER1_MAX_RETRIES || elapsedMs >= TIER1_RETRY_WINDOW_MS) {
        return "escalate";
      }
      const backoffMs =
        TIER1_RETRY_BACKOFF_MS[retriesUsed] ??
        TIER1_RETRY_BACKOFF_MS[TIER1_RETRY_BACKOFF_MS.length - 1]!;
      const remainingMs = TIER1_RETRY_WINDOW_MS - elapsedMs;
      const delayMs = Math.min(backoffMs, remainingMs);
      retriesUsed += 1;
      if (delayMs > 0) {
        const acked = yield* sleepUnlessAcked(record.ackDeferred, Duration.millis(delayMs));
        if (acked) return "acknowledged";
      }
      const afterSleepMs = yield* Clock.currentTimeMillis;
      if (afterSleepMs - firstFailureAtMs > TIER1_RETRY_WINDOW_MS) {
        return "escalate";
      }
    }

    return "escalate";
  });

  const launchWorkerAndWait = Effect.fn("EmergencyService.launchWorkerAndWait")(function* (input: {
    readonly record: EmergencyRecord;
    readonly owningThread: OrchestrationV2ThreadShell;
    readonly trigger: EmergencyTriggerInput;
    readonly tier: "emergency_worker" | "local_ninfer";
    readonly workerId: string;
    readonly workerIndex: number;
    readonly modelSelection: ModelSelection;
    readonly ackTimeoutSecs: number;
  }): Effect.fn.Return<
    | { readonly kind: "acknowledged" }
    | {
        readonly kind: "failed";
        readonly outcome: EmergencyAttemptOutcome;
        readonly detail: string;
      }
  > {
    if (yield* Deferred.isDone(input.record.ackDeferred)) {
      return { kind: "acknowledged" };
    }
    const scopeKey = `${input.trigger.emergencyId}:${input.tier}:${input.workerIndex}:${input.workerId}`;
    const childThreadId = ThreadId.make(yield* allocateScopedId("emergency-worker", scopeKey));
    const commandId = CommandId.make(yield* allocateScopedId("emergency-launch", scopeKey));
    const messageId = MessageId.make(yield* allocateScopedId("emergency-launch-msg", scopeKey));

    // Register childThreadId before launching so its first MCP tools/list sees t3_emergency_ack.
    input.record.knownThreadIds.add(childThreadId);
    const attemptStartedAt = yield* nowIso;
    yield* touchRecord(input.record, {
      state: "delivering",
      tier: input.tier,
      activeWorkerThreadId: childThreadId,
      activeModelSelection: input.modelSelection,
    });
    const attemptIndex = yield* appendAttempt(input.record, {
      tier: input.tier,
      workerId: input.workerId,
      targetThreadId: childThreadId,
      modelSelection: input.modelSelection,
      outcome: "in_progress",
      startedAt: attemptStartedAt,
    });

    const launched =
      threadLaunch === undefined
        ? ({
            _tag: "Failure" as const,
            failure: new Error("ThreadLaunchService is unavailable."),
          } as const)
        : yield* threadLaunch
            .launch({
              commandId,
              threadId: childThreadId,
              projectId: input.owningThread.projectId,
              title: `[Emergency] ${input.trigger.reason}`,
              generateTitle: false,
              titleRenamed: true,
              modelSelection: input.modelSelection,
              runtimeMode: input.owningThread.runtimeMode,
              interactionMode: "default",
              workspaceStrategy: inheritedWorkspaceStrategy(input.owningThread),
              initialMessage: {
                messageId,
                text: buildEmergencyWorkerPrompt({
                  trigger: input.trigger,
                  owningThread: input.owningThread,
                  tier: input.tier,
                  workerId: input.workerId,
                }),
                attachments: [],
              },
              createdBy: "agent",
              creationSource: "server",
              subagentParent: {
                parentThreadId: input.owningThread.id,
                rootThreadId: input.owningThread.lineage.rootThreadId,
              },
            })
            .pipe(Effect.result);

    if (launched._tag === "Failure") {
      const detail = shortErrorSummary(launched.failure);
      yield* finishAttempt(input.record, attemptIndex, "launch_failed", detail);
      if (input.record.status.activeWorkerThreadId === childThreadId) {
        yield* touchRecord(input.record, { activeWorkerThreadId: null });
      }
      return { kind: "failed", outcome: "launch_failed", detail };
    }

    yield* touchRecord(input.record, { state: "awaiting_ack" });
    const latestRun = launched.success.projection.runs[launched.success.projection.runs.length - 1];
    const waitResult =
      latestRun !== undefined
        ? yield* waitForRunOrAck(
            input.record,
            launched.success.threadId,
            latestRun.id,
            input.ackTimeoutSecs,
          )
        : (yield* sleepUnlessAcked(
              input.record.ackDeferred,
              Duration.seconds(input.ackTimeoutSecs),
            ))
          ? ({ kind: "acknowledged" } as const)
          : ({ kind: "ack_timeout" } as const);

    if (waitResult.kind === "acknowledged" || (yield* Deferred.isDone(input.record.ackDeferred))) {
      return { kind: "acknowledged" };
    }
    if (waitResult.kind === "ack_timeout") {
      const detail = `Emergency worker "${input.workerId}" did not acknowledge within ${input.ackTimeoutSecs}s.`;
      yield* finishAttempt(input.record, attemptIndex, "ack_timeout", detail);
      return { kind: "failed", outcome: "ack_timeout", detail };
    }
    if (waitResult.usageLimited) {
      const detail = `Emergency worker "${input.workerId}" hit a usage limit before acknowledging.`;
      yield* finishAttempt(input.record, attemptIndex, "usage_limited", detail);
      return { kind: "failed", outcome: "usage_limited", detail };
    }
    if (waitResult.status === "completed") {
      const detail = `Emergency worker "${input.workerId}" completed without acknowledging.`;
      yield* finishAttempt(input.record, attemptIndex, "completed_without_ack", detail);
      return { kind: "failed", outcome: "completed_without_ack", detail };
    }
    const detail = `Emergency worker "${input.workerId}" ended with status "${waitResult.status}" before acknowledging.`;
    yield* finishAttempt(input.record, attemptIndex, "run_failed", detail);
    return { kind: "failed", outcome: "run_failed", detail };
  });

  const runTier2 = Effect.fn("EmergencyService.runTier2")(function* (
    record: EmergencyRecord,
    owningThread: OrchestrationV2ThreadShell,
    input: EmergencyTriggerInput,
    ackTimeoutSecs: number,
  ): Effect.fn.Return<"acknowledged" | "escalate"> {
    const settings = yield* serverSettings.getSettings.pipe(Effect.orElseSucceed(() => undefined));
    const workers =
      settings?.emergency.workers.filter(
        (worker) => worker.enabled && worker.localNinferFallback !== true,
      ) ?? [];

    for (const [workerIndex, worker] of workers.entries()) {
      if (yield* Deferred.isDone(record.ackDeferred)) return "acknowledged";

      // Re-check 60 s cooldown in case Tier 1 or an earlier Tier 2 worker took > 60 s.
      yield* refreshCliproxyIfStale();
      const latestSettings =
        (yield* serverSettings.getSettings.pipe(Effect.orElseSucceed(() => undefined))) ?? settings;
      if (latestSettings !== undefined) {
        const availability = yield* checkModelAvailability(latestSettings, worker.modelSelection);
        if (availability === "unavailable") {
          const startedAt = yield* nowIso;
          yield* appendAttempt(record, {
            tier: "emergency_worker",
            workerId: worker.id,
            targetThreadId: null,
            modelSelection: worker.modelSelection,
            outcome: "skipped_out_of_budget",
            startedAt,
            finishedAt: startedAt,
            detail: `CLIProxy confirmed "${worker.modelSelection.instanceId}/${worker.modelSelection.model}" is out of budget.`,
          });
          continue;
        }
      }

      const result = yield* launchWorkerAndWait({
        record,
        owningThread,
        trigger: input,
        tier: "emergency_worker",
        workerId: worker.id,
        workerIndex,
        modelSelection: worker.modelSelection,
        ackTimeoutSecs,
      });
      if (result.kind === "acknowledged") return "acknowledged";
    }

    return "escalate";
  });

  const waitForLocalNinfer = Effect.fn("EmergencyService.waitForLocalNinfer")(function* (
    record: EmergencyRecord,
    socketPath: string,
    reason: string,
  ): Effect.fn.Return<
    | { readonly kind: "serving" }
    | { readonly kind: "acknowledged" }
    | { readonly kind: "failed"; readonly detail: string }
  > {
    if (yield* Deferred.isDone(record.ackDeferred)) return { kind: "acknowledged" };

    const triggerResult = yield* Effect.raceFirst(
      Deferred.await(record.ackDeferred).pipe(Effect.as({ kind: "acknowledged" as const })),
      gpuSwitch
        .emergencyNinfer({
          socketPath,
          reason: `${reason} (all remote T3 emergency workers exhausted)`,
        })
        .pipe(
          Effect.result,
          Effect.map((result) => ({ kind: "reply" as const, result })),
        ),
    );
    if (triggerResult.kind === "acknowledged") return { kind: "acknowledged" };
    if (triggerResult.result._tag === "Failure") {
      return { kind: "failed", detail: shortErrorSummary(triggerResult.result.failure) };
    }
    const triggerReply = triggerResult.result.success;
    if (GpuSwitchClient.isGpuSwitchServing(triggerReply)) {
      return { kind: "serving" };
    }
    if (GpuSwitchClient.isGpuSwitchFailed(triggerReply)) {
      return {
        kind: "failed",
        detail: `gpu-switch emergency_ninfer reported phase "${triggerReply.serve?.phase ?? "FAILED"}".`,
      };
    }

    const deadlineMs = (yield* Clock.currentTimeMillis) + NINFER_READY_TIMEOUT_MS;
    while (true) {
      const nowMs = yield* Clock.currentTimeMillis;
      if (nowMs >= deadlineMs) {
        return {
          kind: "failed",
          detail: "Timed out waiting for local NInfer to reach SERVING phase.",
        };
      }
      const sleepMs = Math.min(Duration.toMillis(NINFER_POLL_INTERVAL), deadlineMs - nowMs);
      const acked = yield* sleepUnlessAcked(record.ackDeferred, Duration.millis(sleepMs));
      if (acked) return { kind: "acknowledged" };

      const pollResult = yield* Effect.raceFirst(
        Deferred.await(record.ackDeferred).pipe(Effect.as({ kind: "acknowledged" as const })),
        gpuSwitch.serveStatus({ socketPath }).pipe(
          Effect.result,
          Effect.map((result) => ({ kind: "reply" as const, result })),
        ),
      );
      if (pollResult.kind === "acknowledged") return { kind: "acknowledged" };
      if (pollResult.result._tag === "Failure") {
        return { kind: "failed", detail: shortErrorSummary(pollResult.result.failure) };
      }
      const statusReply = pollResult.result.success;
      if (GpuSwitchClient.isGpuSwitchServing(statusReply)) {
        return { kind: "serving" };
      }
      if (GpuSwitchClient.isGpuSwitchFailed(statusReply)) {
        return {
          kind: "failed",
          detail: `gpu-switch serve_status reported phase "${statusReply.serve?.phase ?? "FAILED"}".`,
        };
      }
    }
  });

  const runTier3 = Effect.fn("EmergencyService.runTier3")(function* (
    record: EmergencyRecord,
    owningThread: OrchestrationV2ThreadShell,
    input: EmergencyTriggerInput,
    ackTimeoutSecs: number,
  ) {
    if (yield* Deferred.isDone(record.ackDeferred)) return;

    const settings = yield* serverSettings.getSettings.pipe(Effect.orElseSucceed(() => undefined));
    const localWorker = settings?.emergency.workers.find(
      (worker) => worker.enabled && worker.localNinferFallback === true,
    );
    if (localWorker === undefined) {
      const error =
        "All remote emergency workers were exhausted and no enabled local NInfer fallback worker is configured.";
      yield* touchRecord(record, {
        state: "exhausted",
        activeWorkerThreadId: null,
        activeModelSelection: null,
        error,
      });
      yield* Effect.logError("emergency.escalation.exhausted", {
        emergencyId: input.emergencyId,
        threadId: owningThread.id,
        reason: input.reason,
      });
      return;
    }

    const socketPath =
      settings?.emergency.gpuSwitchSocketPath.trim() || DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH;
    const ninferWaitStartedAt = yield* nowIso;
    yield* touchRecord(record, {
      state: "waiting_ninfer",
      tier: "local_ninfer",
      activeWorkerThreadId: null,
      activeModelSelection: localWorker.modelSelection,
    });

    const ninferReady = yield* waitForLocalNinfer(record, socketPath, input.reason);
    if (ninferReady.kind === "acknowledged" || (yield* Deferred.isDone(record.ackDeferred))) {
      return;
    }
    if (ninferReady.kind === "failed") {
      const finishedAt = yield* nowIso;
      yield* appendAttempt(record, {
        tier: "local_ninfer",
        workerId: localWorker.id,
        targetThreadId: null,
        modelSelection: localWorker.modelSelection,
        outcome: "ninfer_failed",
        startedAt: ninferWaitStartedAt,
        finishedAt,
        detail: ninferReady.detail,
      });
      yield* touchRecord(record, {
        state: "failed",
        activeWorkerThreadId: null,
        error: ninferReady.detail,
      });
      yield* Effect.logError("emergency.ninfer.failed", {
        emergencyId: input.emergencyId,
        threadId: owningThread.id,
        socketPath,
        detail: ninferReady.detail,
      });
      return;
    }

    const tier3Result = yield* launchWorkerAndWait({
      record,
      owningThread,
      trigger: input,
      tier: "local_ninfer",
      workerId: localWorker.id,
      workerIndex: 0,
      modelSelection: localWorker.modelSelection,
      ackTimeoutSecs,
    });
    if (tier3Result.kind === "acknowledged" || (yield* Deferred.isDone(record.ackDeferred))) {
      return;
    }

    const finalState: EmergencyState =
      tier3Result.outcome === "launch_failed" || tier3Result.outcome === "run_failed"
        ? "failed"
        : "exhausted";
    yield* touchRecord(record, {
      state: finalState,
      error: tier3Result.detail,
    });
    yield* Effect.logError("emergency.tier3.unacknowledged", {
      emergencyId: input.emergencyId,
      threadId: owningThread.id,
      outcome: tier3Result.outcome,
      detail: tier3Result.detail,
    });
  });

  const runEscalation = Effect.fn("EmergencyService.runEscalation")(function* (
    record: EmergencyRecord,
    owningThread: OrchestrationV2ThreadShell,
    input: EmergencyTriggerInput,
  ) {
    yield* Effect.gen(function* () {
      yield* refreshCliproxyIfStale();
      const settings = yield* serverSettings.getSettings;
      const ackTimeoutSecs = input.ackTimeoutSecs ?? settings.emergency.defaultAckTimeoutSecs;

      const tier1 = yield* runTier1(record, owningThread, input, settings, ackTimeoutSecs);
      if (tier1 === "acknowledged") return;

      const tier2 = yield* runTier2(record, owningThread, input, ackTimeoutSecs);
      if (tier2 === "acknowledged") return;

      yield* runTier3(record, owningThread, input, ackTimeoutSecs);
    }).pipe(
      Effect.catchCause(
        Effect.fnUntraced(function* (cause) {
          if (Cause.hasInterruptsOnly(cause)) return;
          yield* Effect.logError("emergency.escalation.unexpectedFailure", {
            emergencyId: input.emergencyId,
            cause,
          });
          if (!(yield* Deferred.isDone(record.ackDeferred))) {
            yield* touchRecord(record, {
              state: "failed",
              error: shortErrorSummary(Cause.squash(cause)),
            });
          }
        }),
      ),
    );
  });

  const pruneTerminalRecords = () => {
    if (records.size <= MAX_TRACKED_EMERGENCIES) return;
    for (const [id, entry] of records) {
      if (records.size <= MAX_TRACKED_EMERGENCIES) break;
      if (TERMINAL_EMERGENCY_STATES.has(entry.status.state)) {
        records.delete(id);
      }
    }
  };

  const trigger: EmergencyService["Service"]["trigger"] = Effect.fn("EmergencyService.trigger")(
    function* (threadId, input) {
      const existing = records.get(input.emergencyId);
      if (existing !== undefined) {
        return cloneStatus(existing.status);
      }

      const owningThread = yield* threads
        .getThreadShell(threadId)
        .pipe(Effect.orElseSucceed((): OrchestrationV2ThreadShell | null => null));
      if (owningThread === null || owningThread.deletedAt !== null) {
        return yield* new EmergencyThreadNotFoundError({ threadId });
      }

      // Re-check after awaiting SQLite lookup so concurrent duplicate triggers stay idempotent.
      const raced = records.get(input.emergencyId);
      if (raced !== undefined) {
        return cloneStatus(raced.status);
      }

      const createdAt = yield* nowIso;
      const ackDeferred = yield* Deferred.make<EmergencyAckResult>();
      const record: EmergencyRecord = {
        status: {
          emergencyId: input.emergencyId,
          threadId,
          source: input.source,
          reason: input.reason,
          state: "pending",
          tier: null,
          activeWorkerThreadId: null,
          activeModelSelection: null,
          acknowledgedAt: null,
          acknowledgedBy: null,
          ackNote: null,
          attempts: [],
          createdAt,
          updatedAt: createdAt,
          error: null,
        },
        ackDeferred,
        knownThreadIds: new Set([threadId]),
      };
      records.set(input.emergencyId, record);
      pruneTerminalRecords();

      yield* Effect.forkIn(runEscalation(record, owningThread, input), serviceScope);
      return cloneStatus(record.status);
    },
  );

  const acknowledge: EmergencyService["Service"]["acknowledge"] = Effect.fn(
    "EmergencyService.acknowledge",
  )(function* (emergencyId, input) {
    const record = records.get(emergencyId);
    if (record === undefined) {
      return yield* new EmergencyNotFoundError({ emergencyId });
    }
    if (input.callerThreadId !== undefined && !record.knownThreadIds.has(input.callerThreadId)) {
      return yield* new EmergencyForbiddenError({
        emergencyId,
        threadId: input.callerThreadId,
      });
    }
    if (record.status.state === "acknowledged" && record.status.acknowledgedAt !== null) {
      return {
        emergencyId: record.status.emergencyId,
        acknowledged: true as const,
        state: "acknowledged" as const,
        acknowledgedAt: record.status.acknowledgedAt,
        acknowledgedBy: record.status.acknowledgedBy,
      };
    }

    const acknowledgedAt = yield* nowIso;
    const acknowledgedBy = input.acknowledgedBy ?? input.callerThreadId ?? null;
    const ackNote = input.note ?? null;

    // Mark the matching active attempt (or latest in-progress attempt) as acknowledged.
    let targetAttemptIndex = -1;
    for (let index = record.status.attempts.length - 1; index >= 0; index -= 1) {
      const attempt = record.status.attempts[index]!;
      if (attempt.outcome !== "in_progress") continue;
      if (acknowledgedBy !== null && attempt.targetThreadId === acknowledgedBy) {
        targetAttemptIndex = index;
        break;
      }
      if (targetAttemptIndex === -1) {
        targetAttemptIndex = index;
      }
    }
    const attempts =
      targetAttemptIndex === -1
        ? record.status.attempts
        : record.status.attempts.map((attempt, index) =>
            index === targetAttemptIndex
              ? {
                  ...attempt,
                  outcome: "acknowledged" as const,
                  finishedAt: acknowledgedAt,
                  ...(ackNote === null ? {} : { detail: ackNote }),
                }
              : attempt,
          );

    record.status = {
      ...record.status,
      state: "acknowledged",
      acknowledgedAt,
      acknowledgedBy,
      ackNote,
      attempts,
      updatedAt: acknowledgedAt,
      error: null,
    };

    const result: EmergencyAckResult = {
      emergencyId: record.status.emergencyId,
      acknowledged: true,
      state: "acknowledged",
      acknowledgedAt,
      acknowledgedBy,
    };
    yield* Deferred.succeed(record.ackDeferred, result);
    return result;
  });

  const getStatus: EmergencyService["Service"]["getStatus"] = Effect.fn(
    "EmergencyService.getStatus",
  )(function* (emergencyId) {
    const record = records.get(emergencyId);
    if (record === undefined) {
      return yield* new EmergencyNotFoundError({ emergencyId });
    }
    return cloneStatus(record.status);
  });

  const hasActiveEmergencyForThread: EmergencyService["Service"]["hasActiveEmergencyForThread"] =
    Effect.fn("EmergencyService.hasActiveEmergencyForThread")((threadId) =>
      Effect.sync(() => {
        for (const record of records.values()) {
          if (
            !TERMINAL_EMERGENCY_STATES.has(record.status.state) &&
            record.knownThreadIds.has(threadId)
          ) {
            return true;
          }
        }
        return false;
      }),
    );

  return EmergencyService.of({
    trigger,
    acknowledge,
    getStatus,
    hasActiveEmergencyForThread,
  });
});

export const layer = Layer.effect(EmergencyService, make);
