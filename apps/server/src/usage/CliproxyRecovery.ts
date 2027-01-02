import type { UsageLimitSourceConfig } from "@t3tools/contracts/settings";
import {
  antigravityBudgetBucketForModel,
  antigravityWindowLimitsModel,
} from "@t3tools/shared/usageLimits";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Schedule from "effect/Schedule";

import { remainingFraction } from "./antigravityHubLimits.ts";
import {
  cliproxyManagementEndpointUrl,
  cliproxyManagementKeyOf,
  isEnabledCliproxySource,
} from "./cliproxyApi.ts";

export class CliproxyRecoveryError extends Schema.TaggedError<CliproxyRecoveryError>()(
  "CliproxyRecoveryError",
  {
    operation: Schema.Literals(["lookup", "watch", "decode"]),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return "The proxy recovery notification connection failed.";
  }
}

export const RecoveryFetch = Context.Reference<typeof fetch>("t3/usage/RecoveryFetch", {
  defaultValue: () => globalThis.fetch,
});

/** The proxy provider and model a paused turn needs, for when its ticket is gone. */
export interface RecoveryRoute {
  readonly provider: string;
  readonly model: string | undefined;
}

export interface RouteAvailabilityInput extends RecoveryRoute {
  readonly sessionId?: string | undefined;
  readonly preferredAccount?: string | undefined;
  readonly proxyRecoveryId?: string | undefined;
}

export interface RouteAvailabilityResult {
  readonly status: "available" | "unavailable" | "unknown";
  readonly retryAt: string | null;
  readonly budgetConfirmed?: boolean | undefined;
  readonly confirmedAvailableCredentials?: number | undefined;
  readonly budgetBucket?: string | null | undefined;
  readonly reason?: string | undefined;
  readonly eligibleCredentials?: number | undefined;
  readonly switchover?: boolean | undefined;
  readonly boundAuthId?: string | null | undefined;
  readonly source: "cliproxy";
}

export class CliproxyRecovery extends Context.Service<
  CliproxyRecovery,
  {
    readonly lookup: (
      config: UsageLimitSourceConfig,
      id: string,
    ) => Effect.Effect<"waiting" | "available" | "expired", CliproxyRecoveryError>;
    readonly watch: (
      config: UsageLimitSourceConfig,
      id: string,
    ) => Effect.Effect<"available" | "expired", CliproxyRecoveryError>;
    readonly wait: (
      sources: ReadonlyArray<UsageLimitSourceConfig>,
      id: string,
    ) => Effect.Effect<"available" | "expired", CliproxyRecoveryError>;
    /** Settles once some account of the route's provider can serve its model again. */
    readonly waitForRoute: (
      sources: ReadonlyArray<UsageLimitSourceConfig>,
      route: RecoveryRoute,
    ) => Effect.Effect<"available">;
    /**
     * Checks whether CLIProxyAPI currently has an eligible account for the requested route,
     * preferring `/v8/management/routing/availability` and falling back to recovery tickets,
     * `/v0/management/auth-files` (or `/v8/management/credentials`), and `/v8/management/antigravity/quota`.
     */
    readonly checkRouteAvailability: (
      sources: ReadonlyArray<UsageLimitSourceConfig>,
      input: RouteAvailabilityInput,
    ) => Effect.Effect<RouteAvailabilityResult>;
    /**
     * Subscribes to `/v8/management/routing/availability?watch=true` SSE updates for a route,
     * invoking `onUpdate` on waiting ETA/bucket changes and settling with `"available"`, or
     * `"unsupported"` when the hub returns 404/503 or cannot serve this route.
     */
    readonly watchRouteAvailability: (
      sources: ReadonlyArray<UsageLimitSourceConfig>,
      input: RouteAvailabilityInput,
      onUpdate?: (update: RouteAvailabilityResult) => Effect.Effect<void>,
    ) => Effect.Effect<"available" | "unsupported">;
  }
>()("t3/usage/CliproxyRecovery") {}

// Several paused threads poll the same listing; one read serves them all for this long.
const AUTH_FILES_CACHE_MS = 10_000;
const ROUTE_POLL_INTERVAL = "15 seconds";

const canonicalModel = (model: string) =>
  model
    .replace(/\[[^\]]*\]$/, "")
    .replace(/\([^)]*\)$/, "")
    .trim()
    .toLowerCase();

const stripProviderPrefix = (model: string) => {
  const slash = model.lastIndexOf("/");
  return slash === -1 ? model : model.slice(slash + 1);
};

const stripVariantSuffix = (model: string) =>
  model.replace(/(?:-(?:low|medium|high|xhigh|max|minimal|thinking))+$/i, "");

function antigravityModelMatches(candidateModel: string, requestedModel: string): boolean {
  const left = stripProviderPrefix(canonicalModel(candidateModel));
  const right = stripProviderPrefix(canonicalModel(requestedModel));
  if (left === right) return true;
  return stripVariantSuffix(left) === stripVariantSuffix(right);
}

function isPaidOnlyAntigravityModel(model: string): boolean {
  const base = stripProviderPrefix(canonicalModel(model));
  return (
    base.startsWith("claude-") ||
    base.startsWith("gpt-") ||
    base.startsWith("gemini-4-") ||
    base.startsWith("gemini-pro-orchestrator-")
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function extractAccountTier(
  account: Record<string, unknown>,
  credential?: Record<string, unknown>,
): string | undefined {
  const metadata = isRecord(account.metadata) ? account.metadata : undefined;
  const idToken = isRecord(account.id_token) ? account.id_token : undefined;
  const candidates = [
    credential?.tier,
    credential?.account_tier,
    credential?.plan,
    credential?.plan_type,
    account.tier,
    account.account_tier,
    account.subscription_tier,
    account.plan_type,
    account.plan,
    metadata?.tier,
    idToken?.plan_type,
  ];
  for (const candidate of candidates) {
    if (typeof candidate === "string" && candidate.trim()) {
      return candidate.trim().toLowerCase();
    }
  }
  return undefined;
}

function isFreeTier(tier: string | undefined): boolean {
  if (!tier) return false;
  return (
    tier === "free" ||
    tier === "free-tier" ||
    tier === "free_tier" ||
    tier === "standard" ||
    /\bfree\b/.test(tier)
  );
}

function activeCooldownBlockUntil(
  cooldowns: unknown,
  route: RecoveryRoute,
  nowMs: number,
): number | null {
  if (!Array.isArray(cooldowns)) return null;
  const model = route.model === undefined ? undefined : canonicalModel(route.model);
  let blockedUntil: number | null = null;
  for (const cooldown of cooldowns) {
    if (!isRecord(cooldown)) continue;
    const until =
      typeof cooldown.retry_at === "string" ? Date.parse(cooldown.retry_at) : Number.NaN;
    if (Number.isFinite(until) && until <= nowMs) continue;
    let applies = false;
    if (!("scope" in cooldown) || cooldown.scope === "credential") {
      applies = true;
    } else if (
      cooldown.scope === "model" &&
      model !== undefined &&
      typeof cooldown.model_key === "string"
    ) {
      applies =
        route.provider === "antigravity"
          ? antigravityModelMatches(cooldown.model_key, model)
          : canonicalModel(cooldown.model_key) === model;
    } else if (
      cooldown.scope === "bucket" &&
      route.provider === "antigravity" &&
      typeof cooldown.bucket_id === "string"
    ) {
      applies = antigravityWindowLimitsModel({ id: cooldown.bucket_id }, route.model ?? null);
    }
    if (!applies) continue;
    const candidate = Number.isFinite(until) ? until : Number.POSITIVE_INFINITY;
    blockedUntil = blockedUntil === null ? candidate : Math.max(blockedUntil, candidate);
  }
  return blockedUntil;
}

function accountListsModel(
  models: ReadonlyArray<unknown>,
  requestedModel: string,
  provider: string,
): boolean {
  const target = canonicalModel(requestedModel);
  return models.some((entry) => {
    const id =
      typeof entry === "string"
        ? entry
        : isRecord(entry) && typeof entry.id === "string"
          ? entry.id
          : isRecord(entry) && typeof entry.model === "string"
            ? entry.model
            : undefined;
    if (!id) return false;
    return provider === "antigravity"
      ? antigravityModelMatches(id, target)
      : canonicalModel(id) === target;
  });
}

function formatRetryAt(earliestMs: number, nowMs: number): string | null {
  return Number.isFinite(earliestMs) && earliestMs > nowMs
    ? DateTime.formatIso(DateTime.makeUnsafe(earliestMs))
    : null;
}

const LEGACY_BLOCKING_REASONS = new Set([
  "no_eligible_credentials",
  "unverified_credentials",
  "model_not_supported_by_plan",
  "quota_exhausted",
  "all_disabled",
]);

/** Parses the JSON body of `GET /v8/management/routing/availability` (and its SSE `data:` payloads). */
function parseDirectRouteAvailability(
  value: unknown,
  input: Pick<RouteAvailabilityInput, "provider" | "model">,
  nowMs: number,
): RouteAvailabilityResult {
  if (
    !isRecord(value) ||
    typeof value.available !== "boolean" ||
    (value.state !== "available" && value.state !== "waiting")
  ) {
    throw new Error("Invalid route availability response");
  }
  const claimedAvailable = value.available || value.state === "available";
  const reason =
    typeof value.reason === "string" && value.reason.trim() !== ""
      ? value.reason.trim()
      : undefined;
  const eligibleCredentials =
    typeof value.eligible_credentials === "number" && Number.isFinite(value.eligible_credentials)
      ? value.eligible_credentials
      : undefined;
  const availableCredentials =
    typeof value.available_credentials === "number" && Number.isFinite(value.available_credentials)
      ? value.available_credentials
      : undefined;
  const confirmedAvailableCredentials =
    typeof value.confirmed_available_credentials === "number" &&
    Number.isFinite(value.confirmed_available_credentials)
      ? value.confirmed_available_credentials
      : undefined;
  const hasBudgetConfirmed = typeof value.budget_confirmed === "boolean";
  const budgetConfirmed = hasBudgetConfirmed ? (value.budget_confirmed as boolean) : false;

  const available = hasBudgetConfirmed
    ? claimedAvailable &&
      budgetConfirmed &&
      (confirmedAvailableCredentials === undefined || confirmedAvailableCredentials > 0)
    : claimedAvailable &&
      (availableCredentials === undefined || availableCredentials > 0) &&
      (eligibleCredentials === undefined || eligibleCredentials > 0) &&
      (reason === undefined || !LEGACY_BLOCKING_REASONS.has(reason));

  let retryAt: string | null = null;
  if (!available) {
    if (typeof value.retry_at === "string" && value.retry_at.trim() !== "") {
      const parsed = Date.parse(value.retry_at);
      if (Number.isFinite(parsed) && parsed > nowMs) {
        retryAt = DateTime.formatIso(DateTime.makeUnsafe(parsed));
      }
    } else if (
      typeof value.retry_after_seconds === "number" &&
      Number.isFinite(value.retry_after_seconds) &&
      value.retry_after_seconds > 0
    ) {
      retryAt = DateTime.formatIso(
        DateTime.makeUnsafe(nowMs + Math.ceil(value.retry_after_seconds) * 1000),
      );
    }
  }
  const bucket =
    typeof value.bucket === "string" && value.bucket.trim() !== ""
      ? value.bucket.trim()
      : input.provider === "antigravity"
        ? antigravityBudgetBucketForModel(input.model)
        : undefined;
  const boundAuthId =
    typeof value.bound_auth_id === "string" && value.bound_auth_id.trim() !== ""
      ? value.bound_auth_id.trim()
      : value.bound_auth_id === null
        ? null
        : undefined;
  return {
    status: available ? "available" : "unavailable",
    retryAt,
    budgetConfirmed,
    ...(confirmedAvailableCredentials !== undefined ? { confirmedAvailableCredentials } : {}),
    ...(bucket !== undefined ? { budgetBucket: bucket } : {}),
    ...(reason !== undefined ? { reason } : {}),
    ...(eligibleCredentials !== undefined ? { eligibleCredentials } : {}),
    ...(typeof value.switchover === "boolean" ? { switchover: value.switchover } : {}),
    ...(boundAuthId !== undefined ? { boundAuthId } : {}),
    source: "cliproxy",
  };
}

/** Evaluates `/v0/management/auth-files` (or `/v8/management/credentials`) for non-Antigravity (or fallback) routes. */
function evaluateAuthFilesRouteAvailability(
  value: unknown,
  route: RecoveryRoute,
  nowMs: number,
): RouteAvailabilityResult {
  if (!isRecord(value) || !Array.isArray(value.files)) {
    throw new Error("Invalid auth files response");
  }
  const enabledProviderAccounts = value.files.filter((file): file is Record<string, unknown> => {
    if (!isRecord(file)) return false;
    if (file.provider !== route.provider) return false;
    return !(file.disabled === true || file.status === "disabled" || file.unavailable === true);
  });
  if (enabledProviderAccounts.length === 0) {
    return { status: "unknown", retryAt: null, source: "cliproxy" };
  }
  let eligibleCount = 0;
  const blockedUntilTimes: number[] = [];
  for (const account of enabledProviderAccounts) {
    if (
      route.model !== undefined &&
      (!Array.isArray(account.models) ||
        account.models.length === 0 ||
        !accountListsModel(account.models, route.model, route.provider))
    ) {
      continue;
    }
    eligibleCount += 1;
    const blockedUntil = activeCooldownBlockUntil(account.cooldowns, route, nowMs);
    if (blockedUntil === null) {
      return { status: "available", retryAt: null, source: "cliproxy" };
    }
    blockedUntilTimes.push(blockedUntil);
  }
  if (eligibleCount === 0) {
    return {
      status: "unavailable",
      retryAt: null,
      budgetConfirmed: false,
      reason: "no_eligible_credentials",
      eligibleCredentials: 0,
      source: "cliproxy",
    };
  }
  return {
    status: "unavailable",
    retryAt: formatRetryAt(Math.min(...blockedUntilTimes), nowMs),
    budgetConfirmed: false,
    source: "cliproxy",
  };
}

/**
 * Evaluates Antigravity route availability across `/v0/management/auth-files`
 * (or `/v8/management/credentials`) and `/v8/management/antigravity/quota`, honoring separate
 * Gemini vs 3P Claude budgets, excluding free-tier accounts, and failing closed when model
 * support or remaining budget is unobserved.
 */
function evaluateAntigravityRouteAvailability(
  authFilesValue: unknown,
  antigravityQuotaValue: unknown,
  route: RecoveryRoute,
  nowMs: number,
): RouteAvailabilityResult {
  if (!isRecord(authFilesValue) || !Array.isArray(authFilesValue.files)) {
    throw new Error("Invalid auth files response");
  }
  const budgetBucket = antigravityBudgetBucketForModel(route.model);
  const bucketField = budgetBucket !== undefined ? { budgetBucket } : {};
  const enabledAccounts = authFilesValue.files.filter((file): file is Record<string, unknown> => {
    if (!isRecord(file)) return false;
    if (file.provider !== "antigravity") return false;
    return !(file.disabled === true || file.status === "disabled" || file.unavailable === true);
  });
  if (enabledAccounts.length === 0) {
    return { status: "unknown", retryAt: null, ...bucketField, source: "cliproxy" };
  }
  const credentials =
    isRecord(antigravityQuotaValue) && Array.isArray(antigravityQuotaValue.credentials)
      ? antigravityQuotaValue.credentials.filter(isRecord)
      : [];
  let eligibleCount = 0;
  const blockedUntilTimes: number[] = [];

  for (const account of enabledAccounts) {
    const credential = credentials.find(
      (entry) =>
        (typeof account.auth_index === "string" && entry.auth_index === account.auth_index) ||
        (typeof account.id === "string" && entry.auth_name === account.id) ||
        (typeof account.name === "string" && entry.auth_name === account.name),
    );
    if (credential === undefined) {
      continue;
    }
    const tier = extractAccountTier(account, credential);
    const modelsRecord = isRecord(credential.models) ? credential.models : undefined;
    const modelItems = Array.isArray(modelsRecord?.items)
      ? modelsRecord.items.filter(isRecord)
      : undefined;
    const accountModels = Array.isArray(account.models) ? account.models : undefined;

    if (route.model !== undefined) {
      if (
        accountModels !== undefined &&
        (accountModels.length === 0 ||
          !accountListsModel(accountModels, route.model, "antigravity"))
      ) {
        continue;
      }
      if (
        modelItems === undefined ||
        modelItems.length === 0 ||
        !accountListsModel(modelItems, route.model, "antigravity")
      ) {
        continue;
      }
      if (isFreeTier(tier) && isPaidOnlyAntigravityModel(route.model)) {
        continue;
      }
    } else if (isFreeTier(tier)) {
      continue;
    }

    eligibleCount += 1;
    let blockedUntil = activeCooldownBlockUntil(account.cooldowns, route, nowMs);
    const recordBlock = (until: number) => {
      blockedUntil = blockedUntil === null ? until : Math.max(blockedUntil, until);
    };

    const summary = isRecord(credential.summary) ? credential.summary : undefined;
    const groups = Array.isArray(summary?.groups) ? summary.groups.filter(isRecord) : [];
    if (groups.length > 0) {
      let matchedBucketCount = 0;
      for (const group of groups) {
        const buckets = Array.isArray(group.buckets) ? group.buckets.filter(isRecord) : [];
        for (const bucket of buckets) {
          if (bucket.disabled === true) continue;
          if (typeof bucket.bucket_id !== "string") continue;
          if (!antigravityWindowLimitsModel({ id: bucket.bucket_id }, route.model ?? null))
            continue;
          matchedBucketCount += 1;
          const remaining = remainingFraction(bucket);
          if (remaining === undefined) {
            recordBlock(Number.POSITIVE_INFINITY);
            continue;
          }
          if (remaining <= 0) {
            const resetMs =
              typeof bucket.reset_time === "string" ? Date.parse(bucket.reset_time) : Number.NaN;
            if (Number.isFinite(resetMs) && resetMs > nowMs) {
              recordBlock(resetMs);
            } else {
              recordBlock(Number.POSITIVE_INFINITY);
            }
          }
        }
      }
      if (matchedBucketCount === 0) {
        recordBlock(Number.POSITIVE_INFINITY);
      }
    }

    if (route.model !== undefined) {
      const targetNoPrefix = stripProviderPrefix(canonicalModel(route.model));
      const exactMatches = modelItems!.filter(
        (item) =>
          typeof item.model === "string" &&
          stripProviderPrefix(canonicalModel(item.model)) === targetNoPrefix,
      );
      const matchingItems =
        exactMatches.length > 0
          ? exactMatches
          : modelItems!.filter(
              (item) =>
                typeof item.model === "string" && antigravityModelMatches(item.model, route.model!),
            );
      if (matchingItems.length === 0) {
        recordBlock(Number.POSITIVE_INFINITY);
      }
      for (const item of matchingItems) {
        const remaining = remainingFraction(item);
        if (remaining === undefined) {
          recordBlock(Number.POSITIVE_INFINITY);
          continue;
        }
        if (remaining <= 0) {
          const resetMs =
            typeof item.reset_time === "string" ? Date.parse(item.reset_time) : Number.NaN;
          if (Number.isFinite(resetMs) && resetMs > nowMs) {
            recordBlock(resetMs);
          } else {
            recordBlock(Number.POSITIVE_INFINITY);
          }
        }
      }
    } else if (groups.length === 0) {
      const hasConfirmedItem =
        modelItems !== undefined &&
        modelItems.some((item) => {
          const remaining = remainingFraction(item);
          return remaining !== undefined && remaining > 0;
        });
      if (!hasConfirmedItem) {
        recordBlock(Number.POSITIVE_INFINITY);
      }
    }

    if (blockedUntil === null) {
      return {
        status: "available",
        retryAt: null,
        budgetConfirmed: true,
        ...bucketField,
        source: "cliproxy",
      };
    }
    blockedUntilTimes.push(blockedUntil);
  }

  if (eligibleCount === 0) {
    return {
      status: "unavailable",
      retryAt: null,
      budgetConfirmed: false,
      ...bucketField,
      reason: "no_eligible_credentials",
      eligibleCredentials: 0,
      source: "cliproxy",
    };
  }
  return {
    status: "unavailable",
    retryAt: formatRetryAt(Math.min(...blockedUntilTimes), nowMs),
    budgetConfirmed: false,
    ...bucketField,
    source: "cliproxy",
  };
}

/**
 * Whether the proxy's account listing has an account of the route's provider with no
 * active cooldown for the route's model. A cooldown without a readable end counts as active.
 */
export function routeAvailableInAuthFiles(value: unknown, route: RecoveryRoute, nowMs: number) {
  return evaluateAuthFilesRouteAvailability(value, route, nowMs).status === "available";
}

function managementEndpointUrl(config: UsageLimitSourceConfig, relativePath: string): URL {
  const resolved = cliproxyManagementEndpointUrl(config.url, relativePath);
  if (resolved === undefined) throw new Error("Invalid CLIProxy hub URL");
  return new URL(resolved);
}

function recoveryUrl(config: UsageLimitSourceConfig, id: string, watch = false) {
  if (!/^[A-Za-z0-9_-]{16}$/.test(id)) throw new Error("Invalid recovery identifier");
  const url = managementEndpointUrl(config, `v8/management/routing/recovery/${id}`);
  url.search = watch ? "?watch=true" : "";
  return url;
}

function routeAvailabilityUrl(
  config: UsageLimitSourceConfig,
  input: RouteAvailabilityInput,
  watch = false,
): URL | undefined {
  const provider = input.provider.trim();
  const model = input.model?.trim();
  if (!provider || !model) return undefined;
  const url = managementEndpointUrl(config, "v8/management/routing/availability");
  url.searchParams.set("provider", provider);
  url.searchParams.set("model", model);
  url.searchParams.set("require_known_budget", "true");
  const sessionId = input.sessionId?.trim();
  if (sessionId) url.searchParams.set("session_id", sessionId);
  const preferredAccount = input.preferredAccount?.trim();
  if (preferredAccount) url.searchParams.set("preferred_account", preferredAccount);
  if (watch) url.searchParams.set("watch", "true");
  return url;
}

const decodeJson = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));

function recoveryState(value: unknown, id: string) {
  if (typeof value !== "object" || value === null || !("id" in value) || value.id !== id)
    throw new Error("Invalid recovery response");
  if ("state" in value && (value.state === "waiting" || value.state === "available")) {
    if ("budget_confirmed" in value && value.budget_confirmed === false) {
      return "waiting" as const;
    }
    return value.state;
  }
  throw new Error("Invalid recovery state");
}

export const make = Effect.gen(function* () {
  const fetchRecovery = yield* RecoveryFetch;
  const lookup = Effect.fn("CliproxyRecovery.lookup")(function (
    config: UsageLimitSourceConfig,
    id: string,
  ) {
    return Effect.tryPromise({
      try: async (signal) => {
        const response = await fetchRecovery(recoveryUrl(config, id), {
          headers: { Authorization: `Bearer ${cliproxyManagementKeyOf(config)}` },
          signal: AbortSignal.any([signal, AbortSignal.timeout(15_000)]),
          redirect: "error",
        });
        if (response.status === 404) {
          await response.body?.cancel();
          return "expired" as const;
        }
        if (!response.ok) {
          await response.body?.cancel();
          throw new Error("Recovery lookup rejected");
        }
        return recoveryState(await response.json(), id);
      },
      catch: (cause) => new CliproxyRecoveryError({ operation: "lookup", cause }),
    });
  });
  const watch = Effect.fn("CliproxyRecovery.watch")(function (
    config: UsageLimitSourceConfig,
    id: string,
  ) {
    return Effect.tryPromise({
      try: async (signal) => {
        const response = await fetchRecovery(recoveryUrl(config, id, true), {
          headers: {
            Authorization: `Bearer ${cliproxyManagementKeyOf(config)}`,
            Accept: "text/event-stream",
          },
          signal,
          redirect: "error",
        });
        if (response.status === 404) {
          await response.body?.cancel();
          return "expired" as const;
        }
        if (
          !response.ok ||
          !response.body ||
          !response.headers.get("content-type")?.startsWith("text/event-stream")
        ) {
          await response.body?.cancel();
          throw new Error("Recovery subscription rejected");
        }
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let event = "";
        let data = "";
        try {
          while (true) {
            const chunk = await reader.read();
            if (chunk.done) throw new Error("Recovery subscription ended before availability");
            buffer += decoder.decode(chunk.value, { stream: true });
            if (buffer.length + data.length > 65_536) throw new Error("Recovery event too large");
            let end: number;
            while ((end = buffer.indexOf("\n")) !== -1) {
              const line = buffer.slice(0, end).replace(/\r$/, "");
              buffer = buffer.slice(end + 1);
              if (line.startsWith("event:")) event = line.slice(6).trim();
              else if (line.startsWith("data:")) data += `${line.slice(5).trimStart()}\n`;
              else if (line === "") {
                if (data && (event === "available" || event === "waiting" || event === "expired")) {
                  const value: unknown = decodeJson(data);
                  if (event === "expired") {
                    if (
                      typeof value !== "object" ||
                      value === null ||
                      !("id" in value) ||
                      value.id !== id
                    )
                      throw new Error("Invalid expired recovery identifier");
                    return "expired" as const;
                  }
                  const state = recoveryState(value, id);
                  if (
                    state !== event &&
                    !(
                      event === "available" &&
                      isRecord(value) &&
                      value.state === "available" &&
                      value.budget_confirmed === false
                    )
                  ) {
                    throw new Error("Recovery event state mismatch");
                  }
                  if (state === "available") return state;
                }
                event = "";
                data = "";
              }
            }
          }
        } finally {
          await reader.cancel().catch(() => {});
          reader.releaseLock();
        }
      },
      catch: (cause) => new CliproxyRecoveryError({ operation: "watch", cause }),
    });
  });
  const wait = Effect.fn("CliproxyRecovery.wait")(
    function* (sources: ReadonlyArray<UsageLimitSourceConfig>, id: string) {
      const results = yield* Effect.forEach(
        sources.filter(isEnabledCliproxySource),
        (source) =>
          lookup(source, id).pipe(
            Effect.result,
            Effect.map((result) => ({ source, result })),
          ),
        { concurrency: 4 },
      );
      if (results.some(({ result }) => result._tag === "Success" && result.success === "available"))
        return "available" as const;
      const match = results.find(
        ({ result }) => result._tag === "Success" && result.success === "waiting",
      );
      if (match) return yield* watch(match.source, id);
      const error = results.find(({ result }) => result._tag === "Failure");
      if (error?.result._tag === "Failure") return yield* error.result.failure;
      return "expired" as const;
    },
    Effect.retry(Schedule.spaced("5 seconds").pipe(Schedule.upTo({ duration: "24 hours" }))),
    Effect.orElseSucceed(() => "expired" as const),
  );
  const listings = new Map<string, { readonly at: number; readonly body: Promise<unknown> }>();
  const readAuthFiles = (config: UsageLimitSourceConfig, nowMs: number) =>
    Effect.tryPromise({
      try: (signal) => {
        const key = `${config.url}\u0000${cliproxyManagementKeyOf(config)}`;
        const cached = listings.get(key);
        if (cached !== undefined && nowMs - cached.at < AUTH_FILES_CACHE_MS) return cached.body;
        const headers = { Authorization: `Bearer ${cliproxyManagementKeyOf(config)}` };
        const fetchSignal = AbortSignal.any([signal, AbortSignal.timeout(15_000)]);
        const fetchListing = (path: string) =>
          fetchRecovery(managementEndpointUrl(config, path), {
            headers,
            signal: fetchSignal,
            redirect: "error",
          });
        // v0 goes first: CLIProxyAPI 8.2.0+ returns 404 for retired v0 routes, while v0-only
        // gateways can reject v8 with non-404 errors (e.g. 403).
        const body = (async () => {
          let response = await fetchListing("v0/management/auth-files");
          if (response.status === 404) {
            await response.body?.cancel();
            response = await fetchListing("v8/management/credentials");
          }
          if (!response.ok) {
            await response.body?.cancel();
            throw new Error("Account listing rejected");
          }
          return (await response.json()) as unknown;
        })();
        listings.set(key, { at: nowMs, body });
        body.catch(() => {
          if (listings.get(key)?.body === body) listings.delete(key);
        });
        return body;
      },
      catch: (cause) => new CliproxyRecoveryError({ operation: "lookup", cause }),
    });
  const antigravityQuotas = new Map<
    string,
    { readonly at: number; readonly body: Promise<unknown> }
  >();
  const readAntigravityQuota = (config: UsageLimitSourceConfig, nowMs: number) =>
    Effect.tryPromise({
      try: (signal) => {
        const key = `${config.url}\u0000${cliproxyManagementKeyOf(config)}`;
        const cached = antigravityQuotas.get(key);
        if (cached !== undefined && nowMs - cached.at < AUTH_FILES_CACHE_MS) return cached.body;
        const body = fetchRecovery(
          managementEndpointUrl(config, "v8/management/antigravity/quota"),
          {
            headers: { Authorization: `Bearer ${cliproxyManagementKeyOf(config)}` },
            signal: AbortSignal.any([signal, AbortSignal.timeout(15_000)]),
            redirect: "error",
          },
        ).then(async (response) => {
          if (response.status === 404) {
            await response.body?.cancel();
            return undefined;
          }
          if (!response.ok) {
            await response.body?.cancel();
            throw new Error("Antigravity quota listing rejected");
          }
          return (await response.json()) as unknown;
        });
        antigravityQuotas.set(key, { at: nowMs, body });
        body.catch(() => antigravityQuotas.delete(key));
        return body;
      },
      catch: (cause) => new CliproxyRecoveryError({ operation: "lookup", cause }),
    });

  const probeDirectRouteStatus = Effect.fn("CliproxyRecovery.probeDirectRouteStatus")(function* (
    config: UsageLimitSourceConfig,
    input: RouteAvailabilityInput,
    nowMs: number,
  ): Effect.fn.Return<RouteAvailabilityResult | undefined> {
    const url = routeAvailabilityUrl(config, input, false);
    if (url === undefined) return undefined;
    return yield* Effect.tryPromise({
      try: async (signal) => {
        const response = await fetchRecovery(url, {
          headers: { Authorization: `Bearer ${cliproxyManagementKeyOf(config)}` },
          signal: AbortSignal.any([signal, AbortSignal.timeout(15_000)]),
          redirect: "error",
        });
        if (!response.ok) {
          await response.body?.cancel();
          return undefined;
        }
        return parseDirectRouteAvailability(await response.json(), input, nowMs);
      },
      catch: () => undefined,
    }).pipe(Effect.orElseSucceed(() => undefined));
  });

  const watchDirectRoute = Effect.fn("CliproxyRecovery.watchDirectRoute")(function* (
    config: UsageLimitSourceConfig,
    input: RouteAvailabilityInput,
    onUpdate?: (update: RouteAvailabilityResult) => Effect.Effect<void>,
  ): Effect.fn.Return<"available" | "unsupported", CliproxyRecoveryError> {
    const url = routeAvailabilityUrl(config, input, true);
    if (url === undefined) return "unsupported" as const;
    const response = yield* Effect.tryPromise({
      try: (signal) =>
        fetchRecovery(url, {
          headers: {
            Authorization: `Bearer ${cliproxyManagementKeyOf(config)}`,
            Accept: "text/event-stream",
          },
          signal,
          redirect: "error",
        }),
      catch: (cause) => new CliproxyRecoveryError({ operation: "watch", cause }),
    });
    if (response.status === 400 || response.status === 404 || response.status === 503) {
      yield* Effect.promise(() => response.body?.cancel().catch(() => {}) ?? Promise.resolve());
      return "unsupported" as const;
    }
    if (
      !response.ok ||
      !response.body ||
      !response.headers.get("content-type")?.startsWith("text/event-stream")
    ) {
      yield* Effect.promise(() => response.body?.cancel().catch(() => {}) ?? Promise.resolve());
      return yield* new CliproxyRecoveryError({
        operation: "watch",
        cause: new Error("Route availability subscription rejected"),
      });
    }
    return yield* Effect.acquireUseRelease(
      Effect.sync(() => response.body!.getReader()),
      (reader) =>
        Effect.gen(function* () {
          const decoder = new TextDecoder();
          let buffer = "";
          let event = "";
          let data = "";
          while (true) {
            const chunk = yield* Effect.tryPromise({
              try: () => reader.read(),
              catch: (cause) => new CliproxyRecoveryError({ operation: "watch", cause }),
            });
            if (chunk.done) {
              return yield* new CliproxyRecoveryError({
                operation: "watch",
                cause: new Error("Route availability subscription ended before availability"),
              });
            }
            buffer += decoder.decode(chunk.value, { stream: true });
            if (buffer.length + data.length > 65_536) {
              return yield* new CliproxyRecoveryError({
                operation: "watch",
                cause: new Error("Route availability event too large"),
              });
            }
            let end: number;
            while ((end = buffer.indexOf("\n")) !== -1) {
              const line = buffer.slice(0, end).replace(/\r$/, "");
              buffer = buffer.slice(end + 1);
              if (line.startsWith("event:")) event = line.slice(6).trim();
              else if (line.startsWith("data:")) data += `${line.slice(5).trimStart()}\n`;
              else if (line === "") {
                if (data && (event === "available" || event === "waiting")) {
                  const nowMs = yield* Clock.currentTimeMillis;
                  const parsed = yield* Effect.try({
                    try: () => parseDirectRouteAvailability(decodeJson(data), input, nowMs),
                    catch: (cause) => new CliproxyRecoveryError({ operation: "decode", cause }),
                  });
                  if (parsed.status === "available") {
                    return "available" as const;
                  }
                  if (onUpdate !== undefined) {
                    yield* onUpdate(parsed);
                  }
                }
                event = "";
                data = "";
              }
            }
          }
        }),
      (reader) =>
        Effect.promise(async () => {
          await reader.cancel().catch(() => {});
          reader.releaseLock();
        }),
    );
  });

  const checkSourceFallbackAvailability = Effect.fn(
    "CliproxyRecovery.checkSourceFallbackAvailability",
  )(function* (
    source: UsageLimitSourceConfig,
    input: RouteAvailabilityInput,
    nowMs: number,
  ): Effect.fn.Return<RouteAvailabilityResult> {
    const budgetBucket =
      input.provider === "antigravity" ? antigravityBudgetBucketForModel(input.model) : undefined;
    const bucketField = budgetBucket !== undefined ? { budgetBucket } : {};
    const listing = yield* readAuthFiles(source, nowMs).pipe(Effect.option);
    if (listing._tag === "None") {
      return { status: "unknown", retryAt: null, ...bucketField, source: "cliproxy" };
    }
    return input.provider === "antigravity"
      ? yield* readAntigravityQuota(source, nowMs).pipe(
          Effect.option,
          Effect.flatMap((quota) =>
            Effect.try({
              try: () =>
                evaluateAntigravityRouteAvailability(
                  listing.value,
                  quota._tag === "Some" ? quota.value : undefined,
                  input,
                  nowMs,
                ),
              catch: (cause) => new CliproxyRecoveryError({ operation: "decode", cause }),
            }),
          ),
          Effect.orElseSucceed((): RouteAvailabilityResult => ({
            status: "unknown",
            retryAt: null,
            ...bucketField,
            source: "cliproxy",
          })),
        )
      : yield* Effect.try({
          try: () => evaluateAuthFilesRouteAvailability(listing.value, input, nowMs),
          catch: (cause) => new CliproxyRecoveryError({ operation: "decode", cause }),
        }).pipe(
          Effect.orElseSucceed((): RouteAvailabilityResult => ({
            status: "unknown",
            retryAt: null,
            source: "cliproxy",
          })),
        );
  });

  const checkSourceAvailability = Effect.fn("CliproxyRecovery.checkSourceAvailability")(function* (
    source: UsageLimitSourceConfig,
    input: RouteAvailabilityInput,
    nowMs: number,
  ): Effect.fn.Return<RouteAvailabilityResult> {
    const budgetBucket =
      input.provider === "antigravity" ? antigravityBudgetBucketForModel(input.model) : undefined;
    const bucketField = budgetBucket !== undefined ? { budgetBucket } : {};
    const direct = yield* probeDirectRouteStatus(source, input, nowMs);
    if (direct !== undefined && direct.status !== "unknown") {
      return direct;
    }

    let ticketWaiting = false;
    if (input.proxyRecoveryId !== undefined) {
      const ticket = yield* lookup(source, input.proxyRecoveryId).pipe(Effect.option);
      if (ticket._tag === "Some") {
        if (ticket.value === "available") {
          return { status: "available", retryAt: null, ...bucketField, source: "cliproxy" };
        }
        if (ticket.value === "waiting") {
          ticketWaiting = true;
        }
      }
    }

    const evaluated = yield* checkSourceFallbackAvailability(source, input, nowMs);
    if (ticketWaiting) {
      return {
        status: "unavailable",
        retryAt: evaluated.retryAt,
        budgetConfirmed: false,
        ...(evaluated.budgetBucket !== undefined
          ? { budgetBucket: evaluated.budgetBucket }
          : bucketField),
        source: "cliproxy",
      };
    }
    return evaluated;
  });

  const checkRouteAvailability = Effect.fn("CliproxyRecovery.checkRouteAvailability")(function* (
    sources: ReadonlyArray<UsageLimitSourceConfig>,
    input: RouteAvailabilityInput,
  ): Effect.fn.Return<RouteAvailabilityResult> {
    const budgetBucket =
      input.provider === "antigravity" ? antigravityBudgetBucketForModel(input.model) : undefined;
    const bucketField = budgetBucket !== undefined ? { budgetBucket } : {};
    const enabled = sources.filter(isEnabledCliproxySource);
    if (enabled.length === 0) {
      return { status: "unknown", retryAt: null, ...bucketField, source: "cliproxy" };
    }
    const nowMs = yield* Clock.currentTimeMillis;
    const unavailable: Array<RouteAvailabilityResult> = [];
    let unconfirmedAvailable: RouteAvailabilityResult | undefined;
    for (const source of enabled) {
      const result = yield* checkSourceAvailability(source, input, nowMs);
      if (result.status === "available") {
        if (result.budgetConfirmed !== false) return result;
        unconfirmedAvailable ??= result;
        continue;
      }
      if (result.status === "unavailable") unavailable.push(result);
    }
    if (unconfirmedAvailable !== undefined) {
      return unconfirmedAvailable;
    }
    if (unavailable.length === 0) {
      return { status: "unknown", retryAt: null, ...bucketField, source: "cliproxy" };
    }
    if (unavailable.length === 1) {
      return unavailable[0]!;
    }
    const earliestRetryMs = Math.min(
      ...unavailable.map((entry) =>
        entry.retryAt !== null ? Date.parse(entry.retryAt) : Number.POSITIVE_INFINITY,
      ),
    );
    const reason = unavailable.find((entry) => entry.reason !== undefined)?.reason;
    const resolvedBucket =
      unavailable.find((entry) => entry.budgetBucket !== undefined)?.budgetBucket ?? budgetBucket;
    const anyBudgetUnconfirmed = unavailable.some((entry) => entry.budgetConfirmed === false);
    return {
      status: "unavailable",
      retryAt: formatRetryAt(earliestRetryMs, nowMs),
      ...(anyBudgetUnconfirmed ? { budgetConfirmed: false } : {}),
      ...(resolvedBucket !== undefined ? { budgetBucket: resolvedBucket } : {}),
      ...(reason !== undefined ? { reason } : {}),
      source: "cliproxy",
    };
  });

  const watchRouteAvailability = Effect.fn("CliproxyRecovery.watchRouteAvailability")(function* (
    sources: ReadonlyArray<UsageLimitSourceConfig>,
    input: RouteAvailabilityInput,
    onUpdate?: (update: RouteAvailabilityResult) => Effect.Effect<void>,
  ): Effect.fn.Return<"available" | "unsupported"> {
    const enabled = sources.filter(isEnabledCliproxySource);
    if (enabled.length === 0 || !input.model?.trim()) return "unsupported" as const;
    const watchHub = (source: UsageLimitSourceConfig) =>
      watchDirectRoute(source, input, onUpdate).pipe(
        Effect.retry(Schedule.spaced("5 seconds").pipe(Schedule.upTo({ duration: "24 hours" }))),
        Effect.orElseSucceed(() => "unsupported" as const),
      );
    if (enabled.length === 1) {
      return yield* watchHub(enabled[0]!);
    }
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const settled = yield* Deferred.make<"available" | "unsupported">();
        let remaining = enabled.length;
        for (const source of enabled) {
          yield* watchHub(source).pipe(
            Effect.flatMap((result) =>
              result === "available"
                ? Deferred.succeed(settled, "available")
                : Effect.suspend(() => {
                    remaining -= 1;
                    return remaining === 0 ? Deferred.succeed(settled, "unsupported") : Effect.void;
                  }),
            ),
            Effect.forkScoped,
          );
        }
        return yield* Deferred.await(settled);
      }),
    );
  });

  // A ticket lives in the proxy's memory, so a proxy restart or its 24-hour expiry loses it.
  // Poll `/v8/management/routing/availability` (with fail-closed fallback on 404) until confirmed.
  const waitForRoute = Effect.fn("CliproxyRecovery.waitForRoute")(function* (
    sources: ReadonlyArray<UsageLimitSourceConfig>,
    route: RecoveryRoute,
  ) {
    while (true) {
      const result = yield* checkRouteAvailability(sources, route);
      if (result.status === "available" && result.budgetConfirmed !== false) {
        return "available" as const;
      }
      yield* Effect.sleep(ROUTE_POLL_INTERVAL);
    }
  });

  return CliproxyRecovery.of({
    lookup,
    watch,
    wait,
    waitForRoute,
    checkRouteAvailability,
    watchRouteAvailability,
  });
});

export const layer = Layer.effect(CliproxyRecovery, make);
