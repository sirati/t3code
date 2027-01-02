import type { IsoDateTime, RunAttemptId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  ServerProviderUsageWindow,
  UsageLimitSourceSnapshot,
} from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import {
  type UsageReport,
  usageCredentialKeys,
  usageProbeTime,
  usageReports,
  workspaceUsage,
} from "@t3tools/provider-core/server/usageLimits";
import {
  antigravityWindowLimitsModel,
  exhaustedUsageWindow,
  hubConfirmedRoutes,
  planUsageWindows,
  windowLimitsModel,
} from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import type * as Scope from "effect/Scope";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as CliproxyLocalModels from "../usage/CliproxyLocalModels.ts";
import type { CliproxyLocalModelHarness } from "../usage/cliproxyApi.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import type { EffectOutboxError } from "./EffectOutbox.ts";

// A provider accepts a turn before it sends the first retry. Count recent launches
// beyond that receipt, but never hold a permit for the lifetime of a waiting parent.
const OBSERVATION_MS = 30_000;
const MAX_RECOVERY_WINDOW = 24;
const BACKOFF_MS = 2_000;
// A short reset can wait with the other retries. Longer waits belong to the
// usage-limit recovery worker, where the user can see and cancel the resume.
const MAX_QUOTA_WAIT_MS = 5 * 60_000;
// Quota can return early, and idle accounts report no usage. Each read can start a CLI.
const RECHECK_AFTER_MS = 5 * 60_000;
const CONTRADICTED_RECHECK_AFTER_MS = 60_000;
const RECHECK_WAIT_MS = 10_000;

class DelegateQuotaExceeded extends Schema.TaggedError<DelegateQuotaExceeded>()(
  "DelegateQuotaExceeded",
  { resetAt: Schema.String },
) {}

type Pressure =
  | { readonly phase: "healthy" }
  | {
      readonly phase: "probing" | "recovering";
      readonly limit: number;
      readonly nextAt: number;
      readonly blockedUntil: number;
      readonly reducedAt: number;
    };

type FailureItem = Pick<
  Extract<OrchestrationV2TurnItem, { type: "error" }>,
  "id" | "providerThreadId" | "startedAt" | "status" | "retry" | "failure" | "updatedAt"
>;

const pressureCodes = new Set([
  "serverOverloaded",
  "429",
  "api_error_529",
  "overloaded",
  "rate_limit",
  "provider.rate-limit",
]);

type LimitSignal =
  | FailureItem
  | { readonly resetAt: string | null; readonly updatedAt: DateTime.Utc; readonly model: string };

function retryAt(item: LimitSignal, rateLimited: boolean, timedRetries?: Map<string, number>) {
  if ("resetAt" in item) {
    const at = DateTime.toEpochMillis(item.updatedAt);
    return { at, reset: item.resetAt ? Date.parse(item.resetAt) : 0, until: at };
  }
  // A Codex continuation's failed retry row and terminal can have different
  // native turn IDs. The provider thread and retry start survive both.
  const key =
    item.providerThreadId && item.startedAt
      ? `${item.providerThreadId}\0${DateTime.toEpochMillis(item.startedAt)}`
      : item.id;
  if (item.status !== "failed") timedRetries?.delete(key);
  if (item.status !== "failed" && !(item.status === "running" && item.retry)) return;
  const { failure } = item;
  if (
    !rateLimited &&
    failure.class !== "usage_limit" &&
    !pressureCodes.has(failure.code ?? "") &&
    !/\b(?:HTTP(?: status)?[: ]+429|429 Too Many Requests|rate limit exceeded)\b/i.test(
      failure.message,
    )
  )
    return;
  const at = DateTime.toEpochMillis(item.updatedAt);
  const reset = failure.resetAt == null ? 0 : Date.parse(failure.resetAt);
  // A terminal can retain a retry for an unrelated error. Only suppress the
  // fallback if this run already applied the same retry's pressure deadline.
  if (item.retry?.retryDelayMs != null) {
    if (item.status === "running") {
      timedRetries?.set(key, item.retry.attempt);
      return { at, reset, until: at + item.retry.retryDelayMs };
    }
    if (timedRetries?.get(key) === item.retry.attempt) return { at, reset, until: at };
  }
  return { at, reset, until: reset > at ? at : at + BACKOFF_MS };
}

function transition(
  state: Pressure,
  now: number,
  event:
    | { type: "probe" }
    | { type: "limited"; until: number; recent: number }
    | { type: "quota-opened" }
    | { type: "launch" }
    | { type: "success"; launchedAt: number },
): Pressure {
  if (event.type === "probe")
    return state.phase === "healthy"
      ? { phase: "probing", limit: 1, reducedAt: now, blockedUntil: now, nextAt: now }
      : state;
  if (event.type === "limited") {
    const limit = state.phase === "healthy" ? MAX_RECOVERY_WINDOW : state.limit;
    const blockedUntil = state.phase === "healthy" ? 0 : state.blockedUntil;
    const until = Math.max(blockedUntil, event.until);
    const reduce = state.phase === "healthy" || now - state.reducedAt >= OBSERVATION_MS;
    return {
      phase: "recovering",
      // Discount the refused start and reserve a foreground request. Concurrent
      // reports in the same observation window only extend the deadline.
      limit: reduce ? Math.max(1, Math.min(limit - 1, event.recent - 2)) : limit,
      reducedAt: reduce ? now : state.reducedAt,
      blockedUntil: until,
      nextAt: Math.max(until, state.phase === "healthy" ? 0 : state.nextAt),
    };
  }
  if (state.phase === "healthy") return state;
  if (event.type === "quota-opened")
    return state.phase === "probing"
      ? { phase: "healthy" }
      : { ...state, blockedUntil: Math.max(now, state.blockedUntil) };
  if (event.type === "launch")
    return { ...state, nextAt: now + Math.ceil(BACKOFF_MS / state.limit) };
  if (event.launchedAt < state.blockedUntil) return state;
  return state.limit >= MAX_RECOVERY_WINDOW - 1
    ? { phase: "healthy" }
    : { ...state, limit: state.limit + 1 };
}

export interface LaunchSlot {
  readonly cwd?: Effect.Effect<string | null>;
  readonly release: Effect.Effect<unknown>;
  readonly capacity: number;
  readonly setResendWaiting?: (waiting: boolean) => Effect.Effect<void, EffectOutboxError>;
}

export interface ActiveDelegateQuotaHold {
  readonly instanceId: ProviderInstanceId;
  readonly model: string | undefined;
  readonly resetAt: IsoDateTime | null;
  readonly scope: "account" | "model";
  readonly parkedAtMs: number;
}

interface Job {
  readonly checkout: string | undefined;
  readonly instanceId: ProviderInstanceId;
  readonly model: string | undefined;
  account: Account;
  readonly attemptId: RunAttemptId;
  readonly slot: LaunchSlot;
  readonly parent: ThreadId;
  readonly arrival: number;
  readonly waitUntil: number;
  parkedAtMs: number;
  parentTurn: number;
  grantOrder?: number;
  ready: Deferred.Deferred<number | undefined>;
}
interface QuotaHold {
  readonly model?: string | Pick<ServerProviderUsageWindow, "id" | "modelIds">;
  readonly confirmed?: boolean;
  readonly source?:
    | {
        instanceId: ProviderInstanceId;
        model: string;
        driver: ServerProvider["driver"] | undefined;
      }
    | undefined;
  readonly probeUntil?: number;
  readonly candidateUntil?: number;
  readonly auth: ServerProvider["auth"] | undefined;
  readonly at: number;
  readonly reset: number;
}

function quotaDeadline(hold: QuotaHold | undefined) {
  return Math.max(hold?.probeUntil ?? 0, hold?.reset ?? 0);
}

function formatResetIso(ms: number): IsoDateTime | null {
  return Number.isFinite(ms) && ms > 0 ? DateTime.formatIso(DateTime.makeUnsafe(ms)) : null;
}

function accountEndpoint(account: Account, provider?: ServerProvider): string | undefined {
  return account.login?.auth.endpoint ?? account.endpoint ?? provider?.auth.endpoint;
}

function instanceIdFromKey(key: string): string {
  return key.startsWith("instance:\0") ? key.slice("instance:\0".length) : key;
}

function loginChanged(previous: ServerProvider["auth"], auth: ServerProvider["auth"]) {
  return (
    auth.status === "authenticated" &&
    ((auth.type && previous.type && auth.type !== previous.type) ||
      auth.endpoint !== previous.endpoint ||
      (auth.email && previous.email && auth.email !== previous.email) ||
      (auth.profileId && previous.profileId && auth.profileId !== previous.profileId) ||
      (auth.workspaceId && previous.workspaceId && auth.workspaceId !== previous.workspaceId))
  );
}

function checkedAt(provider: UsageReport) {
  const probe = provider.partial ? 0 : Date.parse(usageProbeTime(provider, "workspace") ?? "") || 0;
  if (provider.driver === "codex" && provider.auth.workspaceId && provider.usageLimits)
    return probe;
  return Math.max(Date.parse(provider.checkedAt), probe);
}

function updateLogin(account: Account, report: UsageReport): Array<string | null> {
  account.driver = report.driver;
  const { auth } = report;
  if (auth.status !== "authenticated") {
    if (!account.login && auth.endpoint) account.endpoint = auth.endpoint;
    return [];
  }
  const at = checkedAt(report);
  const previous = account.login;
  if (previous && at <= previous.at) return [];
  const switched = previous && loginChanged(previous.auth, auth);
  const cleared: Array<string | null> = [];
  if (switched) {
    // Only unaccepted starts still occupy a worker. Accepted attempts are
    // observation samples for the previous login.
    for (const [id, launch] of account.launches) {
      if (launch.acceptedAt !== undefined) account.launches.delete(id);
      else launch.phase = "stale";
    }
    // Startup candidates need a check of the current login, even if the cached login changed.
    if (account.quota && account.quota.candidateUntil === undefined) {
      delete account.quota;
      cleared.push(null);
    }
    for (const [modelKey, hold] of account.modelResets) {
      if (hold.candidateUntil !== undefined) continue;
      account.modelResets.delete(modelKey);
      cleared.push(typeof hold.model === "string" ? hold.model : modelKey);
    }
    if (account.pressure.phase !== "probing") account.pressure = { phase: "healthy" };
  }
  // A failed allowance probe can still confirm the email but omit the workspace.
  account.login = { auth: switched ? auth : { ...previous?.auth, ...auth }, at };
  account.endpoint = account.login.auth.endpoint;
  return cleared;
}

function reconcileQuota(
  hold: QuotaHold,
  reports: readonly UsageReport[],
  now: number,
): QuotaHold | undefined {
  const { model } = hold;
  let next: QuotaHold | undefined = hold;
  let confirmedAt = hold.at;
  for (const provider of reports) {
    const { auth, usageLimits } = provider;
    if (hold.auth && checkedAt(provider) > hold.at && loginChanged(hold.auth, auth)) return;
    if (!usageLimits || Date.parse(usageLimits.checkedAt) <= hold.at) continue;
    // A direct API key has no subscription check or hub that can confirm a stored limit.
    if (
      hold.candidateUntil !== undefined &&
      !auth.endpoint &&
      auth.type === "apiKey" &&
      auth.status === "authenticated" &&
      usageLimits.unavailable?.reason === "unsupported"
    )
      return;
    const workspace =
      typeof model !== "string" &&
      provider.driver === "opencode" &&
      usageLimits.credentialFingerprint?.startsWith("workspace:");
    if (!workspace && !usageLimits.windows.length) continue;
    const confirmed =
      !provider.partial &&
      (!usageLimits.unavailable || (workspace && usageLimits.unavailable.reason === "unsupported"));
    const window =
      model === undefined
        ? exhaustedUsageWindow(provider, now, null)
        : usageLimits.windows.find((candidate) =>
            typeof model === "string"
              ? !windowLimitsModel(candidate, null) && windowLimitsModel(candidate, model)
              : candidate.id === model.id,
          );
    // A workspace lists its Go plan and all budgets. A gateway needs an explicit refill.
    if (model !== undefined && !window && !workspace) continue;
    if (confirmed) confirmedAt = Date.parse(usageLimits.checkedAt);
    const reset = Date.parse(window?.resetsAt ?? "");
    if (!window || window.overageAllowed || window.usedPercent < 100 || reset <= now) {
      if (confirmed) next = undefined;
      continue;
    }
    if (!Number.isFinite(reset) || (!confirmed && reset <= (next?.reset ?? 0))) continue;
    next = {
      confirmed: confirmed || next?.confirmed === true,
      ...(hold.source && { source: hold.source }),
      at: confirmedAt,
      auth,
      reset,
      ...(model !== undefined && { model: typeof model === "string" ? model : window }),
    };
  }
  return next;
}

function reconcileHubHold(
  hold: QuotaHold,
  hubSources: ReadonlyArray<UsageLimitSourceSnapshot>,
  driver: ProviderDriverKind | undefined,
  endpoint: string | undefined,
  model: string | null,
  now: number,
): QuotaHold | undefined {
  if (!driver || !endpoint) return hold;
  const matchingSources = hubSources.filter((source) => source.origin === endpoint);
  if (
    matchingSources.length === 0 ||
    matchingSources.some((source) => source.error !== undefined && source.accounts.length === 0)
  ) {
    return hold;
  }
  const routes = hubConfirmedRoutes(matchingSources, driver, model);
  const routingAccounts = matchingSources.flatMap((source) => source.accounts).filter(routes);
  if (routingAccounts.length === 0) return hold;

  let latestCheckedAt = hold.at;
  for (const account of routingAccounts) {
    if (account.usageLimits.unavailable) return hold;
    const accountCheckedAt = Date.parse(account.usageLimits.checkedAt);
    if (!Number.isFinite(accountCheckedAt) || accountCheckedAt <= hold.at) return hold;
    if (accountCheckedAt > latestCheckedAt) latestCheckedAt = accountCheckedAt;
  }

  let earliest = Number.POSITIVE_INFINITY;
  let unknownReset = false;
  for (const account of routingAccounts) {
    const windows = planUsageWindows(account.driver, account.usageLimits.windows);
    const hasClaudePlanWindows =
      account.driver === "claudeAgent" &&
      windows.some((window) => window.id === "five_hour" || window.id === "seven_day");
    const applicableWindows = windows.filter(
      (window) =>
        !(hasClaudePlanWindows && window.id === "monthly_spend") &&
        (typeof hold.model === "object"
          ? window.id === hold.model.id ||
            (hold.model.id.startsWith("seven_day_") && windowLimitsModel(window, null))
          : windowLimitsModel(window, model) &&
            (account.driver !== "antigravity" || antigravityWindowLimitsModel(window, model)) &&
            (!window.modelIds || (model !== null && window.modelIds.includes(model))) &&
            (!window.providerIds ||
              (model !== null && window.providerIds.includes(model.split("/")[0] ?? "")))),
    );
    // An account with no observed applicable quota window cannot prove remaining budget.
    if (applicableWindows.length === 0) {
      unknownReset = true;
      continue;
    }
    const spent = applicableWindows.filter(
      (window) => !window.overageAllowed && window.usedPercent >= 100,
    );
    const futureResets: Array<number> = [];
    let hasUndatedSpent = false;
    for (const window of spent) {
      const reset = Date.parse(window.resetsAt ?? "");
      if (!Number.isFinite(reset) || reset <= now) hasUndatedSpent = true;
      else futureResets.push(reset);
    }
    if (futureResets.length === 0 && !hasUndatedSpent) {
      return undefined;
    }
    if (hasUndatedSpent) {
      unknownReset = true;
      continue;
    }
    earliest = Math.min(earliest, Math.max(...futureResets));
  }

  if (unknownReset || !Number.isFinite(earliest) || earliest <= now) return hold;
  if (
    hold.reset === earliest &&
    hold.at === latestCheckedAt &&
    hold.candidateUntil === undefined &&
    hold.probeUntil === undefined
  ) {
    return hold;
  }
  return {
    ...(hold.confirmed !== undefined ? { confirmed: hold.confirmed } : {}),
    ...(hold.source !== undefined ? { source: hold.source } : {}),
    at: latestCheckedAt,
    auth: hold.auth,
    reset: earliest,
    ...(hold.model !== undefined && { model: hold.model }),
  };
}

interface Account {
  driver?: ProviderDriverKind | undefined;
  endpoint?: string | undefined;
  login?: { auth: ServerProvider["auth"]; at: number };
  quota?: QuotaHold;
  pressure: Pressure;
  readonly modelResets: Map<string, QuotaHold>;
  readonly pending: Set<Job>;
  readonly launches: Map<
    RunAttemptId,
    {
      launchedAt: number;
      acceptedAt?: number;
      phase: "granted" | "starting" | "stale";
      checkout: string | undefined;
    }
  >;
}

function localHarnessForDriver(
  driver: ProviderDriverKind | undefined,
): CliproxyLocalModelHarness | undefined {
  if (driver === "antigravity") return "antigravity";
  if (driver === "claudeAgent") return "claude-code";
  if (driver === "codex") return "codex";
  return undefined;
}

const LOCAL_POOL_PREFIX = "local:\0";

function isLocalPoolKey(key: string): boolean {
  return key.startsWith(LOCAL_POOL_PREFIX);
}

// OpenCode routes provider/model names to separate upstream credentials.
// Its Console usage snapshot cannot lift another provider's deadline.
function launchKey(binding: string, model: string | undefined) {
  if (!binding.startsWith("opencode:") || !model?.includes("/")) return binding;
  const upstream = model.slice(0, model.indexOf("/"));
  return upstream === "opencode" ? binding : `${binding}\0${upstream}`;
}

function openCodePools(instanceId: ProviderInstanceId, window: ServerProviderUsageWindow) {
  const models = window.modelIds ?? window.providerIds?.map((id) => `${id}/`) ?? ["opencode-go/"];
  return new Set(models.map((model) => launchKey(`opencode:\0${instanceId}`, model)));
}

function recentLaunches(account: Account) {
  return account.launches
    .values()
    .reduce((n, launch) => (launch.phase === "starting" ? n + 1 : n), 0);
}

function limit(account: Account, now: number, until = now) {
  account.pressure = transition(account.pressure, now, {
    type: "limited",
    until,
    recent: recentLaunches(account),
  });
}

function modelHolds({ modelResets }: Account, model: string | undefined): QuotaHold[] {
  if (!model || !modelResets.size) return [];
  return modelResets
    .entries()
    .filter(
      ([id, { model: target }]) =>
        id === model ||
        (typeof target === "string"
          ? target === model
          : typeof target === "object" &&
            (target.modelIds?.includes(model) ?? windowLimitsModel(target, model))),
    )
    .map(([, hold]) => hold)
    .toArray();
}

function modelReset(account: Account, model: string | undefined): number {
  return Math.max(0, ...modelHolds(account, model).map((hold) => hold.reset));
}

function matchingModelHold(
  account: Account,
  model: string | undefined,
  now: number,
): QuotaHold | undefined {
  let active: QuotaHold | undefined;
  for (const hold of modelHolds(account, model)) {
    if (quotaDeadline(hold) <= now) continue;
    if (!active || quotaDeadline(hold) > quotaDeadline(active)) active = hold;
  }
  return active;
}

function modelBlocked(account: Account, model: string | undefined, now: number) {
  return matchingModelHold(account, model, now) !== undefined;
}

function activeHoldForJob(
  account: Account,
  model: string | undefined,
  now: number,
): { readonly scope: "account" | "model"; readonly deadline: number } | null {
  const accountDeadline = quotaDeadline(account.quota);
  const modelDeadline = quotaDeadline(matchingModelHold(account, model, now));
  if (accountDeadline <= now && modelDeadline <= now) return null;
  if (modelDeadline > now && modelDeadline >= accountDeadline) {
    return { scope: "model", deadline: modelDeadline };
  }
  return { scope: "account", deadline: accountDeadline };
}

function nextJob(account: Account, waiting: ReadonlySet<string>, now: number) {
  // Siblings can inherit different rotation positions when two login queues merge.
  const heads = new Map<ThreadId, Job>();
  let retry: Job | undefined;
  for (const job of account.pending) {
    if (job.checkout && waiting.has(job.checkout)) continue;
    if (modelBlocked(account, job.model, now)) continue;
    if (job.grantOrder !== undefined) {
      if (job.grantOrder < (retry?.grantOrder ?? Infinity)) retry = job;
      continue;
    }
    const first = heads.get(job.parent);
    if (!first || job.arrival < first.arrival) heads.set(job.parent, job);
  }
  if (retry) return retry;
  let selected: Job | undefined;
  for (const job of heads.values()) {
    if (!selected || job.parentTurn < selected.parentTurn) selected = job;
  }
  return selected;
}

export class DelegateLaunches extends Context.Service<
  DelegateLaunches,
  {
    readonly quotaBlocks: Effect.Effect<readonly [ProviderInstanceId, string | null][]>;
    readonly activeQuotaHoldForAttempt: (
      attemptId: RunAttemptId,
    ) => Effect.Effect<ActiveDelegateQuotaHold | null>;
    readonly acquire: (
      instanceId: ProviderInstanceId,
      parent: ThreadId,
      attemptId: RunAttemptId,
      slot: LaunchSlot,
      model?: string,
      checkout?: string,
    ) => Effect.Effect<
      {
        valid: Effect.Effect<boolean>;
        retry: Effect.Effect<void, EffectOutboxError | DelegateQuotaExceeded>;
      },
      EffectOutboxError | DelegateQuotaExceeded,
      Scope.Scope
    >;
    readonly accepted: (attemptId: RunAttemptId) => Effect.Effect<void>;
    readonly observe: (
      instanceId: ProviderInstanceId,
      item: LimitSignal,
      context?: {
        readonly timedRetries: Map<string, number>;
        readonly cwd?: string | null;
        readonly isUsageReportCurrent?:
          | ((workspaceKey?: string) => Effect.Effect<boolean>)
          | undefined;
        readonly isUsageLoginCurrent?:
          | ((retryLogin?: ServerProvider["auth"]) => boolean)
          | undefined;
        readonly model?: string;
        readonly rateLimited?: boolean;
        readonly modelCooldown?:
          | {
              model: string;
              resetAt: string | null;
              windowId?: string | undefined;
              accountResetAt?: string | null | undefined;
            }
          | undefined;
      },
    ) => Effect.Effect<void>;
    readonly finish: (
      attemptId: RunAttemptId,
      succeeded: boolean,
      success?: {
        instanceId: ProviderInstanceId;
        model: string;
        startedAt: DateTime.Utc;
        isUsageLoginCurrent: (auth?: ServerProvider["auth"]) => boolean;
      },
    ) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/DelegateLaunches") {}

const make = Effect.gen(function* () {
  const instances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const providers = Option.getOrUndefined(
    yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry),
  );
  const usageLimitSources = Option.getOrUndefined(
    yield* Effect.serviceOption(UsageLimitSources.UsageLimitSources),
  );
  const cliproxyLocalModels = Option.getOrUndefined(
    yield* Effect.serviceOption(CliproxyLocalModels.CliproxyLocalModels),
  );
  const accounts = new Map<string, Account>();
  const isLocalLaunchModel = Effect.fnUntraced(function* (
    driver: ProviderDriverKind | undefined,
    provider: ServerProvider | undefined,
    model: string | undefined,
  ): Effect.fn.Return<boolean> {
    const trimmed = model?.trim();
    if (!trimmed) return false;
    const harness = localHarnessForDriver(driver ?? provider?.driver);
    if (harness !== undefined && cliproxyLocalModels !== undefined) {
      const endpoint = harness === "antigravity" ? undefined : provider?.auth.endpoint?.trim();
      if (harness === "antigravity" || (endpoint !== undefined && endpoint.length > 0)) {
        const resolved = yield* cliproxyLocalModels.resolveLaunchSpec(harness, trimmed, endpoint);
        if (resolved !== undefined) {
          if (harness === "antigravity") return true;
          const proxyProvider = (resolved.launch as { readonly proxyProvider?: string })
            .proxyProvider;
          return proxyProvider === undefined || proxyProvider === "local";
        }
      }
    }
    const lower = trimmed.toLowerCase();
    return (
      provider?.models.some(
        (entry) =>
          entry.localModel !== undefined &&
          (entry.slug.toLowerCase() === lower ||
            entry.aliases?.some((alias) => alias.toLowerCase() === lower) === true),
      ) === true
    );
  });

  const resolvePoolKey = Effect.fnUntraced(function* (
    binding: string,
    driver: ProviderDriverKind | undefined,
    provider: ServerProvider | undefined,
    model: string | undefined,
  ): Effect.fn.Return<string> {
    if (yield* isLocalLaunchModel(driver, provider, model)) {
      return `${LOCAL_POOL_PREFIX}${binding}`;
    }
    return launchKey(binding, model);
  });
  const knownAccounts = new WeakMap<
    ProviderInstance,
    { key: string; credential: string | undefined }
  >();
  const wake = yield* Queue.sliding<void>(1);
  const signal = Queue.offer(wake, undefined).pipe(Effect.asVoid);

  const logQuotaHoldSet = (input: {
    readonly instanceId: string;
    readonly model: string | null;
    readonly scope: "account" | "model";
    readonly resetAt: IsoDateTime | null;
    readonly endpoint: string | undefined;
  }) =>
    Effect.logInfo("orchestration-v2.delegate-launches.quota-hold-set", {
      instanceId: input.instanceId,
      model: input.model,
      scope: input.scope,
      resetAt: input.resetAt,
      ...(input.endpoint !== undefined ? { endpoint: input.endpoint } : {}),
    });

  const logQuotaHoldCleared = (
    key: string,
    model: string | null,
    reason: "expired" | "provider_reconciled" | "hub_reconciled" | "login_switched",
  ) =>
    Effect.logInfo("orchestration-v2.delegate-launches.quota-hold-cleared", {
      key,
      model,
      reason,
    });

  // Inline logging helper shared across callers that already own a span.
  const applyLoginUpdate = Effect.fnUntraced(function* (
    key: string,
    account: Account,
    report: UsageReport,
  ) {
    const cleared = updateLogin(account, report);
    for (const model of cleared) {
      yield* logQuotaHoldCleared(key, model, "login_switched");
    }
  });

  const accountKey = Effect.fn("DelegateLaunches.accountKey")(function* (
    id: ProviderInstanceId,
    cached?: ServerProvider,
    cwd?: Effect.Effect<string | null>,
  ) {
    const instance = yield* instances.getInstance(id);
    const binding = instance?.auth?.credentialBinding;
    const individual = `instance:\0${id}`;
    if (instance?.driverKind === "opencode")
      return { key: `opencode:\0${id}`, provider: cached, driver: instance.driverKind };
    if (!instance || !binding) {
      const snap =
        cached === undefined && instance ? yield* instance.snapshot.getSnapshot : undefined;
      const provider = cached ?? (snap && "auth" in snap && snap.auth ? snap : undefined);
      return { key: individual, provider, driver: instance?.driverKind ?? provider?.driver };
    }
    const prefix = `binding:\0${instance.driverKind}\0${binding.owner}\0`;
    if (cwd && instance.usageLimitKeyForCwd) {
      const directory = yield* cwd;
      const workspace = directory ? yield* instance.usageLimitKeyForCwd(directory) : undefined;
      // A workspace credential has no instance-wide login or usage snapshot.
      if (workspace)
        return {
          key: prefix + workspace.key,
          workspaceKey: workspace.key,
          driver: instance.driverKind,
          provider: workspace.usageLimits
            ? {
                ...(yield* instance.snapshot.getSnapshot),
                auth: { status: "unknown" as const },
                usageLimits: workspace.usageLimits,
              }
            : undefined,
        };
    }
    const limitKey = yield* instance.usageLimitKey ?? Effect.undefined;
    const shared = prefix + (limitKey?.key ?? binding.key);
    if (binding.owner === "t3") {
      const provider = cached ?? (yield* instance.snapshot.getSnapshot);
      return { key: shared, provider, driver: instance.driverKind };
    }
    // The driver can confirm a new login before registry enrichment finishes.
    const provider = yield* instance.snapshot.getSnapshot;
    const credential = limitKey?.isCredential ? limitKey.key : undefined;
    // Settings can switch before a new probe. Never bind the previous reading to this login.
    if (usageCredentialKeys.get(provider.auth) !== credential) {
      return {
        key: shared,
        provider: { ...provider, auth: { status: "unknown" as const }, usageLimits: undefined },
        driver: instance.driverKind,
      };
    }
    const last = knownAccounts.get(instance);
    const known = last?.credential === credential ? last?.key : undefined;
    let { auth } = provider;
    // A failed probe omits the auth type. Keep the last known override for
    // this instance so a missing API key classification cannot bypass a retry.
    if (auth.status === "unknown" && !auth.type && !auth.endpoint) {
      if (known) return { key: known, provider, driver: instance.driverKind };
      if (last && last.credential !== credential)
        return { key: shared, provider, driver: instance.driverKind };
      // Cached auth can route a startup check, but cannot confirm who sent a live retry.
      auth =
        cached?.auth ??
        (providers && (yield* providers.getProviders).find((p) => p.instanceId === id)?.auth) ??
        auth;
    }
    const key =
      !auth.endpoint &&
      auth.type !== "apiKey" &&
      auth.type !== "customEndpoint" &&
      auth.type !== "bedrock" &&
      auth.type !== "vertex" &&
      (auth.status === "unknown" ||
        auth.email ||
        auth.workspaceId ||
        auth.profileId ||
        (limitKey?.isCredential && auth.type !== "cloudProvider"))
        ? shared
        : individual;
    const previous = known && known !== key ? accounts.get(known) : undefined;
    if (previous && !previous.login) {
      // First discovery can move this instance between API key and subscription queues.
      const account = accountFor(key);
      if (previous.quota && (!account.quota || previous.quota.reset > account.quota.reset))
        account.quota = previous.quota;
      for (const [modelKey, hold] of previous.modelResets) {
        const existing = account.modelResets.get(modelKey);
        if (!existing || hold.reset > existing.reset) account.modelResets.set(modelKey, hold);
      }
      if (
        account.pressure.phase === "healthy" ||
        (previous.pressure.phase === "recovering" &&
          previous.pressure.blockedUntil > account.pressure.blockedUntil)
      )
        account.pressure = previous.pressure;
    }
    knownAccounts.set(instance, { key, credential });
    return { key, provider, driver: instance.driverKind };
  });
  const accountFor = (key: string) => {
    const existing = accounts.get(key);
    if (existing) return existing;
    const account: Account = {
      pressure: { phase: "healthy" },
      modelResets: new Map(),
      pending: new Set(),
      launches: new Map(),
    };
    accounts.set(key, account);
    return account;
  };

  // The driver can see a new login before the registry publishes it. Move older
  // waiters before granting a new arrival the checkout under the new login.
  const movePending = Effect.fn("DelegateLaunches.movePending")(function* (
    bindingFor: (id: ProviderInstanceId) => string | undefined,
  ) {
    const pending = [...accounts.entries()].flatMap(([poolKey, account]) =>
      [...account.pending].map((job) => ({ poolKey, job })),
    );
    for (const { poolKey, job } of pending) {
      const binding = bindingFor(job.instanceId);
      if (!binding) continue;
      const { account, instanceId, slot } = job;
      // Relative settings can change independently in each queued checkout.
      const key = (yield* instances.getInstance(instanceId))?.usageLimitKeyForCwd
        ? (yield* accountKey(instanceId, undefined, slot.cwd)).key
        : binding;
      const next = isLocalPoolKey(poolKey)
        ? `${LOCAL_POOL_PREFIX}${key}`
        : launchKey(key, job.model);
      // The wait may have ended while we read the workspace settings.
      if (accounts.get(next) === account || !account.pending.delete(job)) continue;
      job.account = accountFor(next);
      job.account.pending.add(job);
    }
  });

  const accountSnapshots = Effect.fn("DelegateLaunches.accountSnapshots")(function* (
    snapshots: readonly ServerProvider[],
  ) {
    const sources = new Map<
      ProviderInstanceId,
      { key: string; provider: ServerProvider; driver: ProviderDriverKind }
    >();
    for (const snapshot of snapshots) {
      const { key, provider, driver } = yield* accountKey(snapshot.instanceId, snapshot);
      const resolved = provider ?? snapshot;
      sources.set(snapshot.instanceId, {
        key,
        provider: resolved,
        driver: driver ?? resolved.driver,
      });
    }
    const latest = new Map<string, UsageReport[]>();
    for (const report of sources.values().flatMap(({ provider }) => usageReports(provider))) {
      const { key } = sources.get(report.instanceId)!;
      const { usageLimits } = report;
      if (report.driver === "opencode" && usageLimits) {
        // A Console budget can cover several upstreams, or selected models on each.
        const pools = new Map<string, ServerProviderUsageWindow[]>();
        const go = launchKey(key, "opencode-go/");
        pools.set(go, []);
        const held = new Map<string, QuotaHold>();
        // A workspace switch can remove coverage for an entire upstream.
        for (const [pool, account] of accounts) {
          if (!account.modelResets.size || (pool !== key && !pool.startsWith(`${key}\0`))) continue;
          for (const [id, hold] of account.modelResets) held.set(id, hold);
          // A failed provider listing leaves all-spend budgets without aliases.
          pools.set(
            pool,
            usageLimits.windows.filter(
              (w) => w.providerIds?.length === 0 && account.modelResets.has(w.id),
            ),
          );
        }
        for (const window of usageLimits.windows) {
          const previous = held.get(window.id);
          for (const pool of openCodePools(report.instanceId, window)) {
            // A budget can move to an entirely new set of aliases in one refresh.
            if (
              previous &&
              window.usedPercent >= 100 &&
              !accounts.get(pool)?.modelResets.has(window.id)
            )
              accountFor(pool).modelResets.set(window.id, previous);
            const windows = pools.get(pool) ?? [];
            windows.push(window);
            pools.set(pool, windows);
          }
        }
        for (const [pool, windows] of pools) {
          const source =
            pool === go ? usageLimits : (workspaceUsage.get(usageLimits) ?? usageLimits);
          latest.set(pool, [{ ...report, usageLimits: { ...source, windows } }]);
        }
      } else {
        const reports = latest.get(key);
        if (reports) reports.push(report);
        else latest.set(key, [report]);
      }
    }
    for (const [key, reports] of latest) {
      if (reports.length === 1) continue;
      const login = reports
        .filter((p) => p.auth.status === "authenticated")
        .sort((a, b) => checkedAt(b) - checkedAt(a))[0];
      // Start with the last complete probe. Later ticks can extend the wait
      // but cannot prove that another allowance has refilled.
      const current = reports
        .filter((p) => !login || !loginChanged(p.auth, login.auth))
        .sort((a, b) =>
          (a.usageLimits?.checkedAt ?? "").localeCompare(b.usageLimits?.checkedAt ?? ""),
        );
      const full = current.findLastIndex(
        (p) => p.usageLimits?.windows.length && !p.partial && !p.usageLimits.unavailable,
      );
      latest.set(key, full > 0 ? current.slice(full) : current);
    }
    return { sources, latest };
  });

  // Shared across stream reconciliation and observe; callers already own a span.
  const reconcileModels = Effect.fnUntraced(function* (
    accountKeyName: string,
    account: Account,
    reports: readonly UsageReport[],
    now: number,
    since: number,
  ) {
    const { modelResets } = account;
    for (const [key, hold] of modelResets) {
      since = Math.min(since, hold.at);
      const next = reconcileQuota(hold, reports, now);
      if (next) modelResets.set(key, next);
      else {
        modelResets.delete(key);
        if (quotaDeadline(hold) > now) {
          if (account.pending.size) limit(account, now);
          yield* logQuotaHoldCleared(
            accountKeyName,
            typeof hold.model === "string" ? hold.model : key,
            "provider_reconciled",
          );
        }
      }
    }
    // Startup has the failed instance and deadline but no reliable model.
    // Recover the actual scope from the current login's named allowances.
    for (const provider of reports) {
      const { usageLimits } = provider;
      if (!usageLimits) continue;
      for (const window of usageLimits.windows) {
        if (window.overageAllowed || window.usedPercent < 100 || modelResets.has(window.id))
          continue;
        const budget = provider.driver === "opencode" && (window.modelIds || window.providerIds);
        if (!budget && windowLimitsModel(window, null)) continue;
        // Claude can publish a rejected window before the terminal identifies
        // the model. Match both the family and reset before using older evidence.
        if (Date.parse(usageLimits.checkedAt) <= since) {
          if (budget) continue;
          const hold = modelResets
            .values()
            .find(
              (candidate) =>
                typeof candidate.model === "string" &&
                candidate.reset === Date.parse(window.resetsAt ?? "") &&
                windowLimitsModel(window, candidate.model),
            );
          if (hold) modelResets.set(window.id, { ...hold, model: window });
          continue;
        }
        const next = reconcileQuota(
          { model: window, auth: undefined, at: since, reset: 0 },
          reports,
          now,
        );
        if (!next?.reset) continue;
        if (budget) {
          for (const pool of openCodePools(provider.instanceId, window))
            accountFor(pool).modelResets.set(window.id, next);
        } else modelResets.set(window.id, next);
      }
    }
  });

  // Untraced: called per hub/provider event and inside observe, where callers own the span.
  const reconcileAccountHubHolds = Effect.fnUntraced(function* (
    key: string,
    account: Account,
    hubSources: ReadonlyArray<UsageLimitSourceSnapshot>,
    now: number,
    explicitEndpoint?: string,
  ) {
    if (hubSources.length === 0) return false;
    const baseEndpoint = explicitEndpoint ?? accountEndpoint(account);
    let changed = false;
    for (const [modelKey, hold] of account.modelResets) {
      const endpoint = baseEndpoint ?? hold.auth?.endpoint;
      const driver = account.driver ?? hold.source?.driver;
      if (!endpoint || !driver) continue;
      const targetModel = typeof hold.model === "string" ? hold.model : null;
      const next = reconcileHubHold(hold, hubSources, driver, endpoint, targetModel, now);
      if (next === hold) continue;
      changed = true;
      if (next) {
        account.modelResets.set(modelKey, next);
        if (quotaDeadline(next) > now && quotaDeadline(next) !== quotaDeadline(hold)) {
          yield* logQuotaHoldSet({
            instanceId: instanceIdFromKey(key),
            model: typeof next.model === "string" ? next.model : modelKey,
            scope: "model",
            resetAt: formatResetIso(quotaDeadline(next)),
            endpoint,
          });
        }
      } else {
        account.modelResets.delete(modelKey);
        if (quotaDeadline(hold) > now) {
          if (account.pending.size) limit(account, now);
          yield* logQuotaHoldCleared(
            key,
            typeof hold.model === "string" ? hold.model : modelKey,
            "hub_reconciled",
          );
        }
      }
    }
    const hold = account.quota;
    if (hold) {
      const endpoint = baseEndpoint ?? hold.auth?.endpoint;
      const driver = account.driver ?? hold.source?.driver;
      if (endpoint && driver) {
        const next = reconcileHubHold(hold, hubSources, driver, endpoint, null, now);
        if (next !== hold) {
          changed = true;
          if (next) {
            account.quota = next;
            if (next.reset && account.pressure.phase !== "recovering") limit(account, now);
            if (quotaDeadline(next) > now && quotaDeadline(next) !== quotaDeadline(hold)) {
              yield* logQuotaHoldSet({
                instanceId: instanceIdFromKey(key),
                model: null,
                scope: "account",
                resetAt: formatResetIso(quotaDeadline(next)),
                endpoint,
              });
            }
          } else {
            delete account.quota;
            account.pressure = transition(account.pressure, now, { type: "quota-opened" });
            if (quotaDeadline(hold) > now) {
              yield* logQuotaHoldCleared(key, null, "hub_reconciled");
            }
          }
        }
      }
    }
    return changed;
  });

  // A credit redemption or new sign-in can release a quota hold early. The
  // provider's retry delay remains independent of its quota window.
  const reconcile = Effect.fnUntraced(function* (snapshots: readonly ServerProvider[]) {
    if (!accounts.size) return;
    const now = yield* Clock.currentTimeMillis;
    const { sources, latest } = yield* accountSnapshots(snapshots);
    yield* movePending((id) => sources.get(id)?.key);
    const hubSources = usageLimitSources ? yield* usageLimitSources.current : [];
    for (const [key, reports] of latest) {
      const account = accounts.get(key);
      if (!account) continue;
      for (const report of reports) yield* applyLoginUpdate(key, account, report);
      const hold = account.quota;
      yield* reconcileModels(key, account, reports, now, hold?.at ?? Infinity);
      if (hold) {
        const quota = reconcileQuota(hold, reports, now);
        if (quota !== hold) {
          if (quota) {
            account.quota = quota;
            if (quota.reset && account.pressure.phase !== "recovering") limit(account, now);
          } else {
            delete account.quota;
            account.pressure = transition(account.pressure, now, { type: "quota-opened" });
            if (quotaDeadline(hold) > now) {
              yield* logQuotaHoldCleared(key, null, "provider_reconciled");
            }
          }
        }
      }
      if (hubSources.length > 0 && accountEndpoint(account)) {
        yield* reconcileAccountHubHolds(key, account, hubSources, now);
      }
    }
    yield* signal;
  });
  if (providers)
    yield* providers.streamChanges.pipe(Stream.runForEach(reconcile), Effect.forkScoped);

  const scope = yield* Effect.scope;
  const rechecks = new Map<string, { at: number; done: Deferred.Deferred<void> }>();
  // Before refusing a start on an old hold, read the account's usage once for every start
  // that arrives meanwhile. True when a read may have lifted the hold.
  const recheck = Effect.fn("DelegateLaunches.recheck")(function* (job: Job) {
    if (!providers) return false;
    const { key } = yield* accountKey(job.instanceId, undefined, job.slot.cwd);
    const pool = launchKey(key, job.model);
    const { sources, latest } = yield* accountSnapshots(yield* providers.getProviders);
    const now = yield* Clock.currentTimeMillis;
    const account = accounts.get(pool);
    if (!account) return true;
    const last = rechecks.get(pool);
    if (last && !Deferred.isDoneUnsafe(last.done)) {
      yield* Deferred.await(last.done).pipe(Effect.timeoutOption(RECHECK_WAIT_MS));
      return true;
    }
    const holds = [account.quota, ...modelHolds(account, job.model)].filter(
      (hold): hold is QuotaHold => hold !== undefined && hold.reset > now,
    );
    if (!holds.length) return true;
    const reports = latest.get(pool) ?? [];
    const readable = reports.find(
      ({ usageLimits }) =>
        usageLimits &&
        (usageLimits.windows.length > 0 || usageLimits.unavailable?.reason === "probeFailed"),
    );
    if (!readable) return false;
    const readAt = Math.max(
      last?.at ?? -Infinity,
      ...holds.map((hold) => hold.at),
      ...reports.map((report) =>
        report.partial ? -Infinity : Date.parse(report.usageLimits?.checkedAt ?? "") || -Infinity,
      ),
    );
    // A streamed refill cannot lift a hold by itself, so confirm it sooner.
    const shown = sources.get(readable.instanceId)?.provider;
    const contradicted =
      shown !== undefined &&
      reports.some((report) => report.partial) &&
      holds.some(
        (hold) =>
          hold.confirmed === true &&
          reconcileQuota({ ...hold, at: -Infinity }, [shown], now) === undefined,
      );
    if (now - readAt < (contradicted ? CONTRADICTED_RECHECK_AFTER_MS : RECHECK_AFTER_MS))
      return false;
    const done = Deferred.makeUnsafe<void>();
    // A slow read outlives this start's wait, so the next start still gets its answer.
    yield* Effect.uninterruptible(
      Effect.suspend(() => {
        for (const [id, { at }] of rechecks) if (now - at > RECHECK_AFTER_MS) rechecks.delete(id);
        rechecks.set(pool, { at: now, done });
        return providers
          .refreshUsageLimits(readable.instanceId)
          .pipe(
            Effect.andThen(Effect.flatMap(providers.getProviders, reconcile)),
            Effect.ignoreCause({ log: true }),
            Effect.interruptible,
            Effect.ensuring(Deferred.succeed(done, undefined)),
            Effect.forkIn(scope),
          );
      }),
    );
    yield* Deferred.await(done).pipe(Effect.timeoutOption(RECHECK_WAIT_MS));
    return true;
  });

  // A hub can serve the same model from a different account before the reported reset.
  if (usageLimitSources)
    yield* usageLimitSources.streamChanges.pipe(
      Stream.runForEach((hubSources) =>
        Effect.gen(function* () {
          if (!accounts.size || !hubSources.length) return;
          const now = yield* Clock.currentTimeMillis;
          let changed = false;
          for (const [key, account] of accounts) {
            if (yield* reconcileAccountHubHolds(key, account, hubSources, now)) {
              changed = true;
            }
          }
          if (changed) yield* signal;
        }),
      ),
      Effect.forkScoped,
    );

  let sequence = 0;
  const dispatch = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    let deadline = Infinity;
    // A slow boot stops occupying a shared worker slot after the outbox
    // escape time, but still counts against its own account until acceptance.
    let occupied = 0;
    const starting = new Map<Account, number>();
    // Checkout leases are shared even when a login change moves jobs to another account.
    const waiting = new Set<string>();
    for (const account of accounts.values()) {
      for (const [id, launch] of account.launches) {
        if (launch.checkout) waiting.add(launch.checkout);
        const { launchedAt, acceptedAt } = launch;
        const until = (acceptedAt ?? launchedAt) + OBSERVATION_MS;
        if (until > now) deadline = Math.min(deadline, until);
        if (acceptedAt === undefined) {
          if (until > now) occupied++;
          else if (launch.phase === "granted") continue;
          if (launch.phase === "stale") continue;
          starting.set(account, (starting.get(account) ?? 0) + 1);
        } else if (until <= now) {
          account.launches.delete(id);
          account.pressure = transition(account.pressure, now, { type: "success", launchedAt });
        }
      }
    }
    for (const [key, account] of accounts) {
      const { launches, pending } = account;
      for (const [model, hold] of account.modelResets) {
        const until = quotaDeadline(hold);
        if (until > now) {
          deadline = Math.min(deadline, until);
          continue;
        }
        const modelLabel = typeof hold.model === "string" ? hold.model : model;
        if (hold.reset) {
          account.modelResets.delete(model);
          limit(account, now);
          yield* logQuotaHoldCleared(key, modelLabel, "expired");
        } else if (hold.candidateUntil && hold.candidateUntil > now) {
          if (hold.probeUntil !== undefined) {
            const { probeUntil: _expired, ...rest } = hold;
            account.modelResets.set(model, rest);
            yield* logQuotaHoldCleared(key, modelLabel, "expired");
          }
          deadline = Math.min(deadline, hold.candidateUntil);
        } else {
          account.modelResets.delete(model);
          if (hold.probeUntil !== undefined) {
            yield* logQuotaHoldCleared(key, modelLabel, "expired");
          }
        }
      }
      const blockedUntil = quotaDeadline(account.quota);
      if (account.quota?.reset || account.modelResets.size) {
        for (const job of pending) {
          const reset = Math.max(account.quota?.reset ?? 0, modelReset(account, job.model));
          if (reset > now && reset > job.waitUntil) {
            pending.delete(job);
            yield* Deferred.succeed(job.ready, reset);
          }
        }
      }
      if (blockedUntil > now) {
        deadline = Math.min(deadline, blockedUntil);
        continue;
      }
      if (account.quota?.reset) {
        delete account.quota;
        account.pressure = transition(account.pressure, now, { type: "quota-opened" });
        yield* logQuotaHoldCleared(key, null, "expired");
      } else if (account.quota?.probeUntil !== undefined) {
        const candidateUntil = account.quota.candidateUntil;
        if (candidateUntil !== undefined && candidateUntil > now) {
          const { probeUntil: _expired, ...rest } = account.quota;
          account.quota = rest;
          deadline = Math.min(deadline, candidateUntil);
        } else {
          delete account.quota;
        }
        yield* logQuotaHoldCleared(key, null, "expired");
      } else if (account.quota?.candidateUntil !== undefined) {
        if (account.quota.candidateUntil > now) {
          deadline = Math.min(deadline, account.quota.candidateUntil);
        } else {
          delete account.quota;
        }
      }
      const pressure = account.pressure;
      if (!pending.size) {
        if (!recentLaunches(account) && !account.modelResets.size) {
          const idleAt = pressure.phase === "healthy" ? now : pressure.blockedUntil + 5 * 60_000;
          if (idleAt > now) deadline = Math.min(deadline, idleAt);
          else {
            account.pressure = { phase: "healthy" };
            if (account.quota?.candidateUntil && account.quota.candidateUntil > now)
              deadline = Math.min(deadline, account.quota.candidateUntil);
            else if (!launches.size) accounts.delete(key);
          }
        }
        continue;
      }
      if (pressure.phase !== "healthy") {
        if (recentLaunches(account) >= pressure.limit) continue;
        // Space checkout grants too. A slow checkout can yield the next opening,
        // but a single opening shouldn't send a whole batch through the lease.
        let nextAt = pressure.nextAt;
        for (const launch of launches.values()) {
          if (launch.phase === "granted")
            nextAt = Math.max(nextAt, launch.launchedAt + Math.ceil(BACKOFF_MS / pressure.limit));
        }
        if (nextAt > now) {
          deadline = Math.min(deadline, nextAt);
          continue;
        }
      }
      const job = nextJob(account, waiting, now);
      if (!job) continue;
      const local = starting.get(account) ?? 0;
      if (occupied >= job.slot.capacity || local >= job.slot.capacity) continue;
      pending.delete(job);
      if (job.grantOrder === undefined) {
        job.grantOrder = ++sequence;
        // Move siblings behind the other parents. Keep that turn when accounts merge.
        for (const sibling of pending) {
          if (sibling.parent === job.parent) sibling.parentTurn = job.grantOrder;
        }
      }
      accounts.delete(key);
      accounts.set(key, account);
      occupied++;
      starting.set(account, local + 1);
      if (job.checkout) waiting.add(job.checkout);
      launches.set(job.attemptId, { launchedAt: now, phase: "granted", checkout: job.checkout });
      deadline = Math.min(deadline, now + OBSERVATION_MS);
      yield* Deferred.succeed(job.ready, undefined);
    }
    if (deadline === Infinity) yield* Queue.take(wake);
    else
      yield* Queue.take(wake).pipe(
        Effect.timeoutOption(Math.min(86_400_000, Math.max(1, deadline - now))),
      );
  });
  yield* dispatch.pipe(Effect.forever, Effect.forkScoped);

  return DelegateLaunches.of({
    quotaBlocks: Effect.gen(function* () {
      if (!accounts.size) return [];
      const now = yield* Clock.currentTimeMillis;
      // Reserve scarce workers only for jobs that would actually park.
      const parks = (reset: number) => reset > now && reset <= now + MAX_QUOTA_WAIT_MS;
      const blocked: [ProviderInstanceId, string | null][] = [];
      for (const instance of yield* instances.listInstances) {
        if (instance.usageLimitKeyForCwd) continue;
        const { instanceId, driverKind, snapshot } = instance;
        const { key } = yield* accountKey(instanceId);
        const account = accounts.get(key);
        const providerSnapshot = yield* snapshot.getSnapshot;
        if (driverKind !== "opencode") {
          if (parks(quotaDeadline(account?.quota))) {
            const harness = localHarnessForDriver(driverKind);
            const endpoint =
              harness === "antigravity" ? undefined : providerSnapshot.auth.endpoint?.trim();
            const localModelsFromService =
              harness !== undefined &&
              cliproxyLocalModels !== undefined &&
              (harness === "antigravity" || (endpoint !== undefined && endpoint.length > 0))
                ? yield* cliproxyLocalModels.getModelsForHarness(harness, endpoint)
                : [];
            const hasLocalModels =
              localModelsFromService.length > 0 ||
              providerSnapshot.models.some((model) => model.localModel !== undefined);
            if (!hasLocalModels) {
              blocked.push([instanceId, null]);
              continue;
            }
            const seenLocalScoped = new Set<string>();
            for (const entry of providerSnapshot.models) {
              if (entry.localModel !== undefined) continue;
              for (const model of [entry.slug, ...(entry.aliases ?? [])]) {
                if (seenLocalScoped.has(model)) continue;
                if (yield* isLocalLaunchModel(driverKind, providerSnapshot, model)) continue;
                seenLocalScoped.add(model);
                blocked.push([instanceId, model]);
              }
            }
            continue;
          }
          if (!account?.modelResets.size) continue;
        }
        const seen = new Set<string>();
        // A delegate's run keeps the model name its parent typed, which can be an alias.
        for (const entry of providerSnapshot.models ?? [])
          for (const model of [entry.slug, ...(entry.aliases ?? [])]) {
            if (seen.has(model)) continue;
            const poolKey = yield* resolvePoolKey(key, driverKind, providerSnapshot, model);
            const pool = accounts.get(poolKey);
            if (
              pool &&
              parks(
                Math.max(
                  quotaDeadline(pool.quota),
                  quotaDeadline(matchingModelHold(pool, model, now)),
                ),
              )
            ) {
              seen.add(model);
              blocked.push([instanceId, model]);
            }
          }
        for (const [poolKey, pool] of accounts) {
          if (poolKey !== key && !(driverKind === "opencode" && poolKey.startsWith(`${key}\0`))) {
            continue;
          }
          for (const [modelKey, hold] of pool.modelResets) {
            if (!parks(quotaDeadline(hold))) continue;
            const model =
              typeof hold.model === "string"
                ? hold.model
                : hold.model === undefined
                  ? modelKey
                  : undefined;
            if (model && !seen.has(model)) {
              seen.add(model);
              blocked.push([instanceId, model]);
            }
          }
        }
      }
      return blocked;
    }),
    activeQuotaHoldForAttempt: Effect.fn("DelegateLaunches.activeQuotaHoldForAttempt")(
      function* (attemptId) {
        const now = yield* Clock.currentTimeMillis;
        for (const account of accounts.values()) {
          for (const job of account.pending) {
            if (job.attemptId !== attemptId) continue;
            const active = activeHoldForJob(account, job.model, now);
            if (active === null) return null;
            return {
              instanceId: job.instanceId,
              model: job.model,
              resetAt: formatResetIso(active.deadline),
              scope: active.scope,
              parkedAtMs: job.parkedAtMs,
            } satisfies ActiveDelegateQuotaHold;
          }
        }
        return null;
      },
    ),
    acquire: Effect.fn("DelegateLaunches.acquire")(
      function* (instanceId, parent, attemptId, slot, model, checkout) {
        const ready = yield* Deferred.make<number | undefined>();
        const waitUntil = (yield* Clock.currentTimeMillis) + MAX_QUOTA_WAIT_MS;
        const lookup = accountKey(instanceId, undefined, slot.cwd);
        const { key, provider, driver } = yield* lookup;
        yield* movePending((id) => (id === instanceId ? key : undefined));
        const job = yield* Effect.acquireRelease(
          Effect.gen(function* () {
            const parkedAtMs = yield* Clock.currentTimeMillis;
            const poolKey = yield* resolvePoolKey(key, driver, provider, model);
            const account = accountFor(poolKey);
            if (driver) account.driver = driver;
            if (provider && !isLocalPoolKey(poolKey)) {
              yield* applyLoginUpdate(poolKey, account, provider);
            }
            const queued: Job = {
              parent,
              arrival: ++sequence,
              waitUntil,
              parkedAtMs,
              parentTurn: sequence,
              instanceId,
              model,
              account,
              attemptId,
              slot,
              ready,
              checkout,
            };
            account.pending.add(queued);
            return queued;
          }),
          (job) =>
            Effect.gen(function* () {
              const { account } = job;
              if (
                !account.pending.delete(job) &&
                account.launches.get(attemptId)?.acceptedAt === undefined
              ) {
                account.launches.delete(attemptId);
              }
              yield* signal;
            }),
        );
        const wait = Effect.gen(function* () {
          const now = yield* Clock.currentTimeMillis;
          const activeHold = activeHoldForJob(job.account, job.model, now);
          if (activeHold !== null) {
            yield* Effect.logInfo("orchestration-v2.delegate-launches.quota-hold-parked", {
              instanceId: job.instanceId,
              attemptId: job.attemptId,
              model: job.model ?? null,
              scope: activeHold.scope,
              resetAt: formatResetIso(activeHold.deadline),
            });
          }
          if (slot.setResendWaiting) yield* slot.setResendWaiting(true);
          yield* slot.release;
          yield* signal;
          let reset = yield* Deferred.await(job.ready);
          if (reset !== undefined && (yield* recheck(job))) {
            const current = yield* lookup;
            const poolKey = yield* resolvePoolKey(
              current.key,
              current.driver,
              current.provider,
              model,
            );
            job.account = accountFor(poolKey);
            job.ready = Deferred.makeUnsafe<number | undefined>();
            job.account.pending.add(job);
            yield* signal;
            reset = yield* Deferred.await(job.ready);
          }
          if (slot.setResendWaiting) yield* slot.setResendWaiting(false);
          if (reset !== undefined)
            return yield* new DelegateQuotaExceeded({
              resetAt: DateTime.formatIso(DateTime.makeUnsafe(reset)),
            });
        });
        yield* wait;
        const retry = Effect.gen(function* () {
          const current = yield* lookup;
          yield* movePending((id) => (id === instanceId ? current.key : undefined));
          // Transfer the grant back into the queue without a gap for a younger sibling.
          job.account.launches.delete(attemptId);
          const poolKey = yield* resolvePoolKey(
            current.key,
            current.driver,
            current.provider,
            model,
          );
          job.account = accountFor(poolKey);
          if (current.driver) job.account.driver = current.driver;
          if (current.provider && !isLocalPoolKey(poolKey)) {
            yield* applyLoginUpdate(poolKey, job.account, current.provider);
          }
          job.parkedAtMs = yield* Clock.currentTimeMillis;
          job.ready = Deferred.makeUnsafe<number | undefined>();
          job.account.pending.add(job);
          yield* wait;
        });
        const valid = Effect.gen(function* () {
          const current = yield* lookup;
          const { account } = job;
          const poolKey = yield* resolvePoolKey(
            current.key,
            current.driver,
            current.provider,
            model,
          );
          if (accounts.get(poolKey) !== account) return false;
          if (current.driver) account.driver = current.driver;
          if (current.provider && !isLocalPoolKey(poolKey)) {
            yield* applyLoginUpdate(poolKey, account, current.provider);
          }
          const now = yield* Clock.currentTimeMillis;
          const launch = account.launches.get(attemptId);
          if (
            !launch ||
            launch.phase === "stale" ||
            quotaDeadline(account.quota) > now ||
            modelBlocked(account, model, now)
          )
            return false;
          if (launch.phase === "starting") return true;
          const { pressure } = account;
          if (
            pressure.phase !== "healthy" &&
            (pressure.nextAt > now || recentLaunches(account) >= pressure.limit)
          )
            return false;
          // Checkout waits can outlast their worker reservation. When git releases
          // several waiters, charge capacity in lease order, even for older grants.
          let occupied = 0;
          let local = 0;
          for (const owner of accounts.values()) {
            for (const other of owner.launches.values()) {
              if (other.acceptedAt !== undefined || other.phase === "granted") continue;
              if (other.launchedAt + OBSERVATION_MS > now) occupied++;
              if (owner === account && other.phase === "starting") local++;
            }
          }
          if (occupied >= slot.capacity || local >= slot.capacity) return false;
          launch.launchedAt = now;
          launch.phase = "starting";
          launch.checkout = undefined;
          account.pressure = transition(pressure, now, { type: "launch" });
          yield* signal;
          return true;
        });
        return { valid, retry };
      },
    ),
    accepted: Effect.fn("DelegateLaunches.accepted")(function* (attemptId) {
      for (const account of accounts.values()) {
        const launch = account.launches.get(attemptId);
        if (!launch || launch.acceptedAt !== undefined) continue;
        if (launch.phase === "stale") account.launches.delete(attemptId);
        else launch.acceptedAt = yield* Clock.currentTimeMillis;
        return yield* signal;
      }
    }),
    observe: Effect.fn("DelegateLaunches.observe")(function* (instanceId, item, context) {
      const timing = retryAt(item, context?.rateLimited === true, context?.timedRetries);
      if (!timing) return;
      const modelCooldown = context?.modelCooldown;
      const { at, until } = timing;
      const reset = modelCooldown
        ? Date.parse(modelCooldown.accountResetAt ?? "") || 0
        : timing.reset;
      const now = yield* Clock.currentTimeMillis;
      const restoring = "resetAt" in item;
      const instance = yield* instances.getInstance(instanceId);
      // Claude can report a known account limit alongside an undated model limit.
      if (restoring && !item.resetAt && instance?.driverKind !== "claudeAgent") return;
      const checkQuota =
        restoring ||
        reset > now ||
        modelCooldown?.accountResetAt === null ||
        (!modelCooldown && "failure" in item && item.failure.class === "usage_limit");
      const snapshots = providers ? yield* providers.getProviders : [];
      const { latest, sources } = yield* accountSnapshots(snapshots);
      const source =
        context?.cwd && context.isUsageReportCurrent
          ? yield* accountKey(instanceId, undefined, Effect.succeed(context.cwd))
          : (sources.get(instanceId) ?? (yield* accountKey(instanceId)));
      if (
        context?.isUsageReportCurrent &&
        !(yield* context.isUsageReportCurrent(
          "workspaceKey" in source ? source.workspaceKey : undefined,
        ))
      )
        return;
      const model = restoring ? item.model : context?.model;
      const observedModel = restoring ? item.model : (modelCooldown?.model ?? context?.model);
      const isLocalModel = yield* isLocalLaunchModel(
        source.driver ?? instance?.driverKind,
        source.provider,
        observedModel,
      );
      if (isLocalModel) {
        if (!checkQuota && !modelCooldown) {
          limit(accountFor(`${LOCAL_POOL_PREFIX}${source.key}`), now, until);
        }
        return yield* signal;
      }
      const key = launchKey(source.key, model);
      const current =
        "workspaceKey" in source && source.provider
          ? [...(latest.get(key) ?? []), ...usageReports(source.provider)]
          : latest.get(key);
      const account = accountFor(key);
      if (source.driver) account.driver = source.driver;
      else if (instance?.driverKind) account.driver = instance.driverKind;
      for (const report of current ?? []) {
        yield* applyLoginUpdate(key, account, report);
      }
      const auth: ServerProvider["auth"] | undefined = account.login?.auth ?? source.provider?.auth;
      const retryLogin = !restoring && item.status === "running" ? auth : undefined;
      const sessionCurrent = context?.isUsageLoginCurrent?.(retryLogin);
      if (sessionCurrent === false) return yield* signal;
      // A running retry from a fresh session can precede its own alias's login report.
      if (
        !restoring &&
        !(sessionCurrent && retryLogin?.email && retryLogin.workspaceId) &&
        source.provider &&
        auth &&
        loginChanged(source.provider.auth, auth)
      )
        return yield* signal;
      if (!account.login && source.provider) {
        yield* applyLoginUpdate(key, account, source.provider);
      }
      const endpoint = accountEndpoint(account, source.provider);
      if (endpoint && !account.login) account.endpoint = endpoint;
      if (!checkQuota && !modelCooldown) {
        limit(account, now, until);
        return yield* signal;
      }
      const hubSources = usageLimitSources ? yield* usageLimitSources.current : [];
      // Persisted failures identify an instance, not its current login. After a
      // restart only the current account's own exhausted windows can set a deadline.
      const awaitingProbe =
        restoring && (yield* instance?.snapshot?.isAwaitingFirstCheck ?? Effect.succeed(false));
      const explicitAccountReset =
        modelCooldown?.accountResetAt != null ? Date.parse(modelCooldown.accountResetAt) || 0 : 0;
      const proxiedModelScoped =
        Boolean(endpoint) && Boolean(observedModel) && !(explicitAccountReset > now);

      if (proxiedModelScoped && observedModel) {
        const effectiveReset = modelCooldown?.resetAt
          ? Date.parse(modelCooldown.resetAt) || timing.reset
          : timing.reset;
        const id = modelCooldown?.windowId ?? observedModel;
        const rawHold: QuotaHold = {
          model: modelCooldown?.windowId ? { id: modelCooldown.windowId } : observedModel,
          source: {
            instanceId,
            model: observedModel,
            driver: source.provider?.driver ?? account.driver,
          },
          reset: restoring ? 0 : effectiveReset,
          at,
          auth: restoring ? undefined : auth,
          ...(restoring && { candidateUntil: effectiveReset }),
          ...(awaitingProbe && {
            probeUntil: Math.min(effectiveReset || Infinity, now + OBSERVATION_MS),
          }),
        };
        const providerReconciled = current ? reconcileQuota(rawHold, current, now) : rawHold;
        const targetModel = typeof rawHold.model === "string" ? rawHold.model : null;
        const reconciled =
          providerReconciled && hubSources.length > 0
            ? reconcileHubHold(
                providerReconciled,
                hubSources,
                account.driver,
                endpoint,
                targetModel,
                now,
              )
            : providerReconciled;
        if (current) yield* reconcileModels(key, account, current, now, at);
        if (hubSources.length > 0) {
          yield* reconcileAccountHubHolds(key, account, hubSources, now, endpoint);
        }
        if (reconciled && !restoring && !reconciled.reset && !modelCooldown) {
          const previous = account.modelResets.get(id);
          if (previous?.model === observedModel && reconciled.at > previous.at) {
            account.modelResets.set(id, { ...previous, at: reconciled.at });
          }
        }
        if (
          reconciled &&
          (quotaDeadline(reconciled) > now || (reconciled.candidateUntil ?? 0) > now)
        ) {
          const previous = account.modelResets.get(id);
          let installed: QuotaHold | undefined;
          if (!previous || reconciled.reset > previous.reset) {
            const nextHold: QuotaHold = previous
              ? {
                  ...reconciled,
                  at: Math.max(previous.at, reconciled.at),
                  confirmed: previous.confirmed === true || reconciled.confirmed === true,
                }
              : reconciled;
            account.modelResets.set(id, nextHold);
            installed = nextHold;
          } else if (previous.reset > 0 && reconciled.reset > 0) {
            account.modelResets.set(id, {
              ...previous,
              at: Math.max(previous.at, reconciled.at),
              confirmed: previous.confirmed === true || reconciled.confirmed === true,
            });
          } else if (!previous.reset && !reconciled.reset) {
            const nextProbeUntil = Math.max(previous.probeUntil ?? 0, reconciled.probeUntil ?? 0);
            const nextCandidateUntil = Math.max(
              previous.candidateUntil ?? 0,
              reconciled.candidateUntil ?? 0,
            );
            const merged: QuotaHold = {
              ...(previous.at > reconciled.at ? previous : reconciled),
              ...(nextCandidateUntil > 0 && { candidateUntil: nextCandidateUntil }),
              ...(nextProbeUntil > 0 && { probeUntil: nextProbeUntil }),
            };
            account.modelResets.set(id, merged);
            if (quotaDeadline(merged) > quotaDeadline(previous)) installed = merged;
          }
          if (installed && quotaDeadline(installed) > now) {
            yield* logQuotaHoldSet({
              instanceId,
              model: typeof installed.model === "string" ? installed.model : id,
              scope: "model",
              resetAt: formatResetIso(quotaDeadline(installed)),
              endpoint,
            });
          }
        }
        const hasActiveModelHold = reconciled !== undefined && quotaDeadline(reconciled) > now;
        // Only apply account-wide backoff when no model-scoped hold absorbed a live failure.
        if (!restoring && !hasActiveModelHold) limit(account, now, until);
        return yield* signal;
      }

      const hold: QuotaHold = {
        ...(restoring && { candidateUntil: reset }),
        ...(model && { source: { instanceId, model, driver: source.provider?.driver } }),
        ...(awaitingProbe && { probeUntil: Math.min(reset || Infinity, now + OBSERVATION_MS) }),
        auth: restoring ? undefined : auth,
        at,
        reset: restoring ? 0 : reset,
      };
      const recordModel = (id: string, next: QuotaHold) => {
        const previous = account.modelResets.get(id);
        if (next.reset <= now) return;
        account.modelResets.set(
          id,
          previous
            ? {
                ...(previous.reset > next.reset ? previous : next),
                at: Math.max(previous.at, next.at),
                confirmed: previous.confirmed === true || next.confirmed === true,
              }
            : next,
        );
      };
      if (modelCooldown?.resetAt) {
        const { model, resetAt, windowId } = modelCooldown;
        const end = Date.parse(resetAt);
        const id = windowId ?? model;
        if (end > Math.max(now, account.modelResets.get(id)?.reset ?? 0)) {
          const rawModelHold: QuotaHold = {
            model: windowId ? { id } : model,
            reset: end,
            at,
            auth,
            source: hold.source,
          };
          const nextModelHold =
            endpoint && hubSources.length > 0
              ? reconcileHubHold(
                  rawModelHold,
                  hubSources,
                  account.driver,
                  endpoint,
                  windowId ? null : model,
                  now,
                )
              : rawModelHold;
          if (nextModelHold && quotaDeadline(nextModelHold) > now) {
            recordModel(id, nextModelHold);
            yield* logQuotaHoldSet({
              instanceId,
              model: typeof nextModelHold.model === "string" ? nextModelHold.model : id,
              scope: "model",
              resetAt: formatResetIso(quotaDeadline(nextModelHold)),
              endpoint,
            });
          }
        }
      }
      if (current) yield* reconcileModels(key, account, current, now, at);
      if (endpoint && hubSources.length > 0) {
        yield* reconcileAccountHubHolds(key, account, hubSources, now, endpoint);
      }
      if (!checkQuota) return yield* signal;
      const providerQuota = current ? reconcileQuota(hold, current, now) : hold;
      const quota =
        providerQuota && endpoint && hubSources.length > 0
          ? reconcileHubHold(providerQuota, hubSources, account.driver, endpoint, null, now)
          : providerQuota;
      // A gateway refusal identifies one route. Other models can use different upstreams.
      if (
        quota?.reset &&
        model &&
        auth?.endpoint &&
        !quota.confirmed &&
        !modelCooldown &&
        !restoring
      ) {
        recordModel(model, { ...quota, model });
      } else if (quota) {
        if (!quota.reset && model && auth?.endpoint && !modelCooldown && !restoring) {
          const route = account.modelResets.get(model);
          if (route?.model === model && quota.at > route.at)
            account.modelResets.set(model, { ...route, at: quota.at });
        }
        const previous = account.quota;
        let installed: QuotaHold | undefined;
        if (!previous) {
          account.quota = quota;
          installed = quota;
        } else if (previous.reset || quota.reset) {
          // A later refusal can round the reset down or omit it. Keep the longest hold
          // but require a successful attempt newer than both observations.
          const longest =
            quota.reset > previous.reset ||
            (quota.reset === previous.reset && quota.at > previous.at)
              ? quota
              : previous;
          const merged: QuotaHold = {
            ...longest,
            // A success on one model cannot disprove another model's refusal.
            source: !previous.reset
              ? quota.source
              : previous.source?.instanceId === quota.source?.instanceId &&
                  previous.source?.model === quota.source?.model
                ? previous.source
                : undefined,
            at: Math.max(previous.at, quota.at),
            confirmed: previous.confirmed === true || quota.confirmed === true,
          };
          account.quota = merged;
          if (quotaDeadline(merged) > quotaDeadline(previous)) installed = merged;
        } else {
          const nextProbeUntil = Math.max(previous.probeUntil ?? 0, quota.probeUntil ?? 0);
          const nextCandidateUntil = Math.max(
            previous.candidateUntil ?? 0,
            quota.candidateUntil ?? 0,
          );
          const merged: QuotaHold = {
            ...(previous.at > quota.at ? previous : quota),
            ...(nextCandidateUntil > 0 && { candidateUntil: nextCandidateUntil }),
            ...(nextProbeUntil > 0 && { probeUntil: nextProbeUntil }),
          };
          account.quota = merged;
          if (quotaDeadline(merged) > quotaDeadline(previous)) installed = merged;
        }
        if (installed && quotaDeadline(installed) > now) {
          yield* logQuotaHoldSet({
            instanceId,
            model: observedModel ?? null,
            scope: "account",
            resetAt: formatResetIso(quotaDeadline(installed)),
            endpoint,
          });
        }
      }
      if (!restoring || quota?.reset) limit(account, now, until);
      else if (quota) account.pressure = transition(account.pressure, now, { type: "probe" });
      yield* signal;
    }),
    finish: Effect.fn("DelegateLaunches.finish")(function* (attemptId, succeeded, success) {
      // Foreground turns have no grant. A successful request on the same login
      // and model can disprove an old Codex limit even if usage probes failed.
      if (succeeded && success && accounts.size) {
        const { key } = yield* accountKey(success.instanceId);
        const account = accounts.get(launchKey(key, success.model));
        const route = account?.modelResets.get(success.model);
        if (
          account &&
          route?.auth?.endpoint &&
          !route.confirmed &&
          typeof route.model === "string" &&
          DateTime.toEpochMillis(success.startedAt) > route.at &&
          success.isUsageLoginCurrent() &&
          success.isUsageLoginCurrent(route.auth)
        ) {
          account.modelResets.delete(success.model);
          limit(account, yield* Clock.currentTimeMillis);
          yield* signal;
        }
        const hold = account?.quota;
        if (
          account &&
          hold?.reset &&
          !hold.confirmed &&
          hold.source?.instanceId === success.instanceId &&
          hold.source.model === success.model &&
          DateTime.toEpochMillis(success.startedAt) > hold.at &&
          success.isUsageLoginCurrent() &&
          success.isUsageLoginCurrent(hold.auth)
        ) {
          delete account.quota;
          account.pressure = transition(account.pressure, yield* Clock.currentTimeMillis, {
            type: "quota-opened",
          });
          yield* signal;
        }
      }
      for (const account of accounts.values()) {
        const launch = account.launches.get(attemptId);
        if (!launch) continue;
        account.launches.delete(attemptId);
        if (succeeded && launch.phase !== "stale")
          account.pressure = transition(account.pressure, yield* Clock.currentTimeMillis, {
            type: "success",
            launchedAt: launch.launchedAt,
          });
        yield* signal;
        return;
      }
    }),
  });
});

export const layer = Layer.effect(DelegateLaunches, make);
