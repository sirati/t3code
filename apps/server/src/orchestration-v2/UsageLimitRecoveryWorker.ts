import { CommandId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ProviderOptionSelection } from "@t3tools/contracts/model";
import type {
  OrchestrationV2Command,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import type {
  ProviderInstanceEnvironment,
  ProviderInstanceId,
} from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  type ServerSettings as ServerSettingsValue,
  UsageLimitSourceConfig,
} from "@t3tools/contracts/settings";
import { settingsSecretLiteral } from "@t3tools/contracts/settingsSecretValue";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import { routineSpan } from "@t3tools/shared/observability";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { resolveServerBackgroundActivitySettings } from "@t3tools/shared/backgroundActivitySettings";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { resolveSettingsSecrets } from "../secrets/settingsSecretValue.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { cliproxyEndpointMatchesSource } from "../usage/cliproxyApi.ts";
import * as CliproxyRecovery from "../usage/CliproxyRecovery.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import {
  limitRecoveryCommand,
  makeRefillTracker,
  MAX_OVERDUE_ARM_MS,
  recoveryMatchesLatestRun,
} from "./usageLimitRecovery.ts";

// One freed route can wake many threads; they resume one at a time so no burst exhausts it again.
const PROXY_RESUME_SPACING_MS = 10_000;
const PROACTIVE_POLL_INTERVAL_MS = 15 * 60_000;
const ANTIGRAVITY_EFFORT_SUFFIXES = ["-low", "-medium", "-high", "-xhigh"] as const;

const UNBOUNDED_WAIT_REASONS = new Set([
  "model_not_supported_by_plan",
  "no_eligible_credentials",
  "unverified_credentials",
  "all_disabled",
  "auth_error",
  "routing_stopped",
  "session_suspended",
  "local_provider_unreachable",
]);

function isConfirmedRouteAvailable(result: CliproxyRecovery.RouteAvailabilityResult): boolean {
  return result.status === "available" && result.budgetConfirmed !== false;
}

function isDirectGoogleEndpoint(endpoint: string): boolean {
  const parsed = URL.parse(endpoint);
  if (parsed === null || (parsed.protocol !== "http:" && parsed.protocol !== "https:")) {
    return false;
  }
  const host = parsed.hostname.toLowerCase().replace(/\.+$/, "");
  return (
    host === "googleapis.com" ||
    host.endsWith(".googleapis.com") ||
    host === "google.com" ||
    host.endsWith(".google.com")
  );
}

function configuredEnvEndpoint(
  driver: string | undefined,
  environment: ProviderInstanceEnvironment | undefined,
): string | undefined {
  if (!driver || !environment) return undefined;
  const keys =
    driver === "claudeAgent"
      ? ["ANTHROPIC_BASE_URL"]
      : driver === "codex"
        ? ["OPENAI_BASE_URL"]
        : driver === "antigravity"
          ? ["CLOUD_CODE_URL", "USER_INFO_OVERRIDE_URL"]
          : [];
  for (const key of keys) {
    const entry = environment.find((variable) => variable.name.toUpperCase() === key);
    if (entry && typeof entry.value === "string") {
      const trimmed = entry.value.trim();
      if (trimmed.length > 0) return trimmed;
    }
  }
  return undefined;
}

interface ThreadCliproxyScope {
  readonly proxiedByCliproxy: boolean;
  readonly sources: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>;
  readonly configs: ReadonlyArray<UsageLimitSourceConfig>;
  readonly sourceScopeKey: string;
}

function resolveThreadCliproxyScope(input: {
  readonly thread: ProjectionStore.ProjectionLimitRecoveryCandidate;
  readonly matchedRecovery: ProjectionStore.ProjectionLimitRecoveryCandidate["limitRecovery"];
  readonly driver: string | undefined;
  readonly route: CliproxyRecovery.RouteAvailabilityInput | undefined;
  readonly allSources: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>;
  readonly preferences: ServerSettingsValue;
  readonly providersByInstanceId: ReadonlyMap<ProviderInstanceId, ServerProvider>;
  readonly hasProviderRegistry: boolean;
}): ThreadCliproxyScope {
  const emptyScope = (proxiedByCliproxy: boolean): ThreadCliproxyScope => ({
    proxiedByCliproxy,
    sources: [],
    configs: [],
    sourceScopeKey: "",
  });
  const withSources = (
    proxiedByCliproxy: boolean,
    matchedSources: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>,
  ): ThreadCliproxyScope => ({
    proxiedByCliproxy,
    sources: matchedSources,
    configs: matchedSources.map(([, config]) => config),
    sourceScopeKey: matchedSources.map(([id]) => id).join(","),
  });

  const hasExplicitProvenance =
    Boolean(input.thread.proxyRecoveryId) || input.matchedRecovery?.source === "cliproxy";

  if (input.allSources.length === 0) {
    return emptyScope(hasExplicitProvenance && input.route !== undefined);
  }
  if (input.route === undefined) {
    return hasExplicitProvenance ? withSources(false, input.allSources) : emptyScope(false);
  }

  const instanceId = input.thread.providerInstanceId;
  const provider =
    instanceId === undefined ? undefined : input.providersByInstanceId.get(instanceId);
  const instanceConfig =
    instanceId === undefined ? undefined : input.preferences.providerInstances[instanceId];
  const envEndpoint = configuredEnvEndpoint(input.driver, instanceConfig?.environment);
  const endpoint = provider?.auth.endpoint?.trim() || envEndpoint;

  if (input.driver === "antigravity" && !hasExplicitProvenance) {
    if (provider?.auth.type === "gemini-api-key" || provider?.auth.type === "agent-platform") {
      return emptyScope(false);
    }
    if (envEndpoint !== undefined && isDirectGoogleEndpoint(envEndpoint)) {
      return emptyScope(false);
    }
  }

  if (endpoint !== undefined) {
    const matched = input.allSources.filter(([, config]) =>
      cliproxyEndpointMatchesSource(endpoint, config.url),
    );
    if (matched.length > 0) {
      return withSources(true, matched);
    }
    return hasExplicitProvenance ? withSources(true, input.allSources) : emptyScope(false);
  }

  if (hasExplicitProvenance || input.driver === "antigravity") {
    return withSources(true, input.allSources);
  }

  if ((input.hasProviderRegistry && provider !== undefined) || instanceConfig !== undefined) {
    return emptyScope(false);
  }

  return withSources(true, input.allSources);
}

export function cliproxyRouteModelFor(
  provider: string,
  model: string | undefined,
  options?: ReadonlyArray<ProviderOptionSelection> | undefined,
): string | undefined {
  const trimmed = model?.trim();
  if (!trimmed) return undefined;
  if (provider === "claude") {
    return trimmed.replace(/\[1m\]$/i, "");
  }
  if (provider === "antigravity") {
    const lower = trimmed.toLowerCase();
    if (ANTIGRAVITY_EFFORT_SUFFIXES.some((suffix) => lower.endsWith(suffix))) {
      return trimmed;
    }
    const thoughtLevel = options?.find(
      (option) =>
        option.id === "thought_level" ||
        option.id === "thinking" ||
        option.id === "reasoning" ||
        option.id === "effort",
    )?.value;
    if (typeof thoughtLevel === "string") {
      const level = thoughtLevel.trim().toLowerCase();
      if (level === "low" || level === "medium" || level === "high" || level === "xhigh") {
        return `${trimmed}-${level}`;
      }
    }
  }
  return trimmed;
}

/** The proxy provider, wire model, and session a thread's turn needs, for drivers the proxy serves. */
function proxyRouteFor(
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  driver: string | undefined,
): CliproxyRecovery.RouteAvailabilityInput | undefined {
  if (thread.providerInstanceId === undefined || driver === undefined) return undefined;
  const provider =
    driver === "claudeAgent"
      ? "claude"
      : driver === "codex"
        ? "codex"
        : driver === "antigravity"
          ? "antigravity"
          : undefined;
  if (provider === undefined) return undefined;
  return {
    provider,
    model: cliproxyRouteModelFor(provider, thread.model, thread.modelOptions),
    ...(thread.sessionId ? { sessionId: thread.sessionId } : {}),
  };
}

function routeCacheKey(
  route: CliproxyRecovery.RouteAvailabilityInput,
  sourceScopeKey: string,
  proxyRecoveryId?: string | undefined,
): string {
  return `${sourceScopeKey}\u0000${route.provider}\u0000${route.model ?? ""}\u0000${route.sessionId ?? ""}\u0000${proxyRecoveryId ?? ""}`;
}

function directWatchKey(
  route: CliproxyRecovery.RouteAvailabilityInput,
  sourceScopeKey: string,
): string {
  return `${sourceScopeKey}\u0000${route.provider}\u0000${route.model ?? ""}\u0000${route.sessionId ?? ""}`;
}

function sameSources(
  left: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>,
  right: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>,
): boolean {
  return (
    left.length === right.length &&
    right.every(([id, config], index) => {
      const previous = left[index];
      return (
        previous?.[0] === id &&
        previous[1].url === config.url &&
        previous[1].managementKey === config.managementKey
      );
    })
  );
}

function nextUnavailableResetAt(
  result: CliproxyRecovery.RouteAvailabilityResult,
  nowMs: number,
): string | null {
  if (result.retryAt !== null && Date.parse(result.retryAt) > nowMs) {
    return result.retryAt;
  }
  if (
    (result.reason !== undefined && UNBOUNDED_WAIT_REASONS.has(result.reason)) ||
    (result.status === "available" && result.budgetConfirmed === false)
  ) {
    return null;
  }
  return DateTime.formatIso(DateTime.makeUnsafe(nowMs + PROACTIVE_POLL_INTERVAL_MS));
}

// Events that can make a thread a candidate or change its command; streaming items cannot.
const affectsLimitRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  event.type.startsWith("provider-session.") ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

// Followed from here on: a window can be used up and refill before the next sweep.
const startsLimitWait = (event: OrchestrationV2DomainEvent) =>
  (event.type === "turn-item.updated" &&
    event.payload.type === "error" &&
    event.payload.failure.class === "usage_limit") ||
  (event.type === "thread.metadata-updated" && event.payload.limitRecovery?.autoResume === true);

// A reading can clear before the provider accepts work again, but must not start a retry loop.
const MAX_EARLY_TRIES = 3;

export const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const providerRegistry = Option.getOrUndefined(
    yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry),
  );
  const secretResolver = Option.getOrUndefined(
    yield* Effect.serviceOption(SecretResolver.SecretResolver),
  );
  const recovery = yield* CliproxyRecovery.CliproxyRecovery;
  const scope = yield* Scope.Scope;
  // Null while no thread waits for a reset, so provider updates cost nothing then.
  let refills: ReturnType<typeof makeRefillTracker> | null = null;
  // Early tries per thread, read only while its latest one stands refused ahead of the same reset.
  const earlyTries = new Map<ThreadId, number>();
  let refillsSeen = 0;
  // The refill each thread last tried to resume on. One held back, as by a snooze, tries later.
  const refillsTried = new Map<ThreadId, number>();
  const due = DueHint.make();
  const followRefills = Effect.gen(function* () {
    if (refills !== null || providerRegistry === undefined) return;
    const tracker = makeRefillTracker();
    refills = tracker;
    const providers = yield* providerRegistry.getProviders.pipe(
      Effect.orElseSucceed((): ReadonlyArray<ServerProvider> => []),
    );
    tracker.observe(providers, DateTime.toEpochMillis(yield* DateTime.now));
  });
  yield* forkParked(
    Stream.runForEach(orchestrator.streamReactorEvents("withTurnItems"), (event) =>
      affectsLimitRecovery(event)
        ? Effect.andThen(due.invalidate, startsLimitWait(event) ? followRefills : Effect.void)
        : Effect.void,
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  // Idle accounts report no usage, so the worker asks while threads wait on them.
  const rereads = new Map<ProviderInstanceId, { atMs: number; running: boolean }>();
  // The latest failure per instance whose threads could still resume early.
  let waitingSince = new Map<ProviderInstanceId, number>();
  let minIntervalMs = 0;
  let nextAt = Infinity;
  // "fallback": the proxy forgot the ticket, so its account cooldowns are watched instead.
  type WaitState = "waiting" | "fallback" | "available" | "expired";
  const waits = new Map<
    string,
    {
      sources: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>;
      state: WaitState;
      availableAt: number;
      fiber: Fiber.Fiber<void, CliproxyRecovery.CliproxyRecoveryError> | undefined;
    }
  >();
  type DirectWatchState = "waiting" | "available" | "unsupported";
  interface DirectWatchSubscriber {
    readonly threadId: ThreadId;
    readonly runId: RunId;
    resetAt: string | null;
    source: string | undefined;
    budgetBucket: string | null | undefined;
  }
  const routeWatches = new Map<
    string,
    {
      sources: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>;
      state: DirectWatchState;
      availableAt: number;
      subscribers: Map<string, DirectWatchSubscriber>;
      fiber: Fiber.Fiber<void, never> | undefined;
    }
  >();
  const earlyAvailable = new Map<string, number>();
  let lastProxyResumeAt = Number.NEGATIVE_INFINITY;
  let nextProactivePollAt = Number.POSITIVE_INFINITY;
  const rereadAt = (instanceId: ProviderInstanceId, sinceMs: number, nowMs: number) => {
    const attempt = rereads.get(instanceId);
    return attempt?.running || refills === null
      ? Infinity
      : refills.rereadAt(instanceId, sinceMs, attempt?.atMs ?? -Infinity, minIntervalMs, nowMs);
  };
  const observe = Effect.fnUntraced(function* (providers: ReadonlyArray<ServerProvider>) {
    const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
    if (refills?.observe(providers, nowMs)) {
      refillsSeen++;
      yield* due.invalidate;
    } else if (
      waitingSince.entries().some(([id, sinceMs]) => rereadAt(id, sinceMs, nowMs) < nextAt) ||
      waits.size > 0 ||
      routeWatches.size > 0
    ) {
      yield* due.invalidate;
    }
  });
  if (providerRegistry !== undefined) {
    yield* forkParked(Stream.runForEach(providerRegistry.streamChanges, observe));
  }
  const reread = Effect.fnUntraced(function* (instanceId: ProviderInstanceId, atMs: number) {
    if (providerRegistry === undefined) return;
    const attempt = { atMs, running: true };
    rereads.set(instanceId, attempt);
    yield* providerRegistry.refreshUsageLimits(instanceId).pipe(
      Effect.ignoreCause({ log: true }),
      Effect.andThen(
        Effect.flatMap(
          providerRegistry.getProviders.pipe(
            Effect.orElseSucceed((): ReadonlyArray<ServerProvider> => []),
          ),
          observe,
        ),
      ),
      Effect.ensuring(
        Effect.suspend(() => {
          attempt.running = false;
          return due.invalidate;
        }),
      ),
      Effect.forkIn(scope),
    );
  });

  const resolveCliproxySources = Effect.fn("UsageLimitRecoveryWorker.resolveCliproxySources")(
    function* (usageLimitSources: Readonly<Record<string, UsageLimitSourceConfig>>) {
      const entries = Object.entries(usageLimitSources)
        .filter(([, source]) => source.kind === "cliproxy" && source.enabled)
        .toSorted(([a], [b]) => a.localeCompare(b));
      const resolved: Array<readonly [string, UsageLimitSourceConfig]> = [];
      for (const [id, source] of entries) {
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
        resolved.push([id, { ...source, managementKey }]);
      }
      return resolved;
    },
  );

  const dispatch = Effect.fn("UsageLimitRecoveryWorker.dispatch")(
    function* (command: OrchestrationV2Command, onDispatched?: () => void) {
      if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
        yield* orchestrator.autoArmLimitRecovery({
          commandId: command.commandId,
          threadId: command.threadId,
          limitRecovery: command.limitRecovery,
        });
      } else {
        yield* threads.dispatch(command);
        onDispatched?.();
      }
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", { cause }),
    ),
  );

  const dispatchEtaUpdate = Effect.fn("UsageLimitRecoveryWorker.dispatchEtaUpdate")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly runId: RunId;
      readonly resetAt: string | null;
      readonly budgetBucket?: string | null | undefined;
    }) {
      const resetStamp = input.resetAt ? Date.parse(input.resetAt) : "none";
      yield* orchestrator.updateLimitRecoveryEta({
        commandId: CommandId.make(`limit-eta:${input.threadId}:${input.runId}:${resetStamp}`),
        threadId: input.threadId,
        runId: input.runId,
        resetAt: input.resetAt,
        source: "cliproxy",
        ...(input.budgetBucket !== undefined ? { budgetBucket: input.budgetBucket } : {}),
      });
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.limit-recovery.eta-update-failed", { cause }),
    ),
  );
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (yield* due.isIdle(nowMs)) return;
    const readVersion = yield* due.version;
    const refill = refillsSeen;
    const preferences = yield* settings.getSettings;
    const sources = yield* resolveCliproxySources(preferences.usageLimitSources);
    const hasProxySources = sources.length > 0;
    const providers =
      providerRegistry === undefined
        ? []
        : yield* providerRegistry.getProviders.pipe(
            Effect.orElseSucceed((): ReadonlyArray<ServerProvider> => []),
          );
    const providersByInstanceId = new Map(
      providers.map((provider) => [provider.instanceId, provider] as const),
    );
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      includePendingResumes: true,
      autoResume: preferences.autoResumeLimitedThreads,
      snooze: preferences.snoozeLimitedThreads,
      proxySourcesConfigured: hasProxySources,
    });
    let acted = false;
    const waiting = new Map<ProviderInstanceId, number>();
    const activeWaits = new Set<string>();
    const activeRouteWatches = new Set<string>();
    const activeRouteSubscribers = new Map<string, Set<string>>();
    const activeEarlyKeys = new Set<string>();
    const driverForInstance = (instanceId: ProviderInstanceId | undefined): string | undefined => {
      if (instanceId === undefined) return undefined;
      return (
        preferences.providerInstances[instanceId]?.driver ??
        providersByInstanceId.get(instanceId)?.driver ??
        instanceId
      );
    };

    // Deduplicate CLIProxyAPI probes within a single sweep per (hub-scope, provider, model, session, ticket).
    const probeMemo = new Map<string, CliproxyRecovery.RouteAvailabilityResult>();
    const probeRoute = Effect.fn("UsageLimitRecoveryWorker.probeRoute")(function* (
      route: CliproxyRecovery.RouteAvailabilityInput,
      threadConfigs: ReadonlyArray<UsageLimitSourceConfig>,
      sourceScopeKey: string,
      proxyRecoveryId?: string | undefined,
    ) {
      const key = routeCacheKey(route, sourceScopeKey, proxyRecoveryId);
      const cached = probeMemo.get(key);
      if (cached !== undefined) return cached;
      const result = yield* recovery.checkRouteAvailability(threadConfigs, {
        ...route,
        ...(proxyRecoveryId !== undefined ? { proxyRecoveryId } : {}),
      });
      probeMemo.set(key, result);
      return result;
    });

    const ensureDirectRouteWatch = Effect.fn("UsageLimitRecoveryWorker.ensureDirectRouteWatch")(
      function* (
        route: CliproxyRecovery.RouteAvailabilityInput,
        threadSources: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>,
        sourceScopeKey: string,
        thread: (typeof candidates)[number],
        seedSubscribers?: ReadonlyMap<string, DirectWatchSubscriber>,
      ) {
        if (threadSources.length === 0 || !route.model || !thread.latestRunId) return undefined;
        const threadConfigs = threadSources.map(([, config]) => config);
        const key = directWatchKey(route, sourceScopeKey);
        activeRouteWatches.add(key);
        const subKey = `${thread.id}:${thread.latestRunId}`;
        let seenSubs = activeRouteSubscribers.get(key);
        if (seenSubs === undefined) {
          seenSubs = new Set();
          activeRouteSubscribers.set(key, seenSubs);
        }
        seenSubs.add(subKey);

        let entry = routeWatches.get(key);
        if (entry && !sameSources(entry.sources, threadSources)) {
          if (entry.fiber) yield* Fiber.interrupt(entry.fiber);
          routeWatches.delete(key);
          entry = undefined;
        }
        if (!entry) {
          const subscribers = new Map<string, DirectWatchSubscriber>();
          if (seedSubscribers !== undefined) {
            for (const [existingKey, existingSub] of seedSubscribers) {
              subscribers.set(existingKey, { ...existingSub });
            }
          }
          const created = {
            sources: threadSources,
            state: "waiting" as DirectWatchState,
            availableAt: Number.POSITIVE_INFINITY,
            subscribers,
            fiber: undefined as Fiber.Fiber<void, never> | undefined,
          };
          routeWatches.set(key, created);
          created.fiber = yield* recovery
            .watchRouteAvailability(threadConfigs, route, (update) =>
              Effect.gen(function* () {
                const updateNowMs = DateTime.toEpochMillis(yield* DateTime.now);
                const nextResetAt =
                  update.retryAt !== null && Date.parse(update.retryAt) > updateNowMs
                    ? update.retryAt
                    : null;
                const isUnboundedWait =
                  nextResetAt === null &&
                  update.reason !== undefined &&
                  UNBOUNDED_WAIT_REASONS.has(update.reason);
                for (const subscriber of created.subscribers.values()) {
                  const subscriberResetMs =
                    subscriber.resetAt !== null ? Date.parse(subscriber.resetAt) : Number.NaN;
                  const subscriberResetStale =
                    subscriber.resetAt !== null &&
                    (!Number.isFinite(subscriberResetMs) || subscriberResetMs <= updateNowMs);
                  const targetResetAt =
                    nextResetAt !== null
                      ? nextResetAt
                      : isUnboundedWait && (created.sources.length === 1 || subscriberResetStale)
                        ? null
                        : subscriber.resetAt;
                  const targetBucket =
                    update.budgetBucket !== undefined
                      ? update.budgetBucket
                      : subscriber.budgetBucket;
                  if (
                    targetResetAt === subscriber.resetAt &&
                    targetBucket === subscriber.budgetBucket &&
                    !(isUnboundedWait && subscriber.source !== "cliproxy")
                  ) {
                    continue;
                  }
                  subscriber.resetAt = targetResetAt;
                  subscriber.budgetBucket = targetBucket;
                  subscriber.source = "cliproxy";
                  yield* dispatchEtaUpdate({
                    threadId: subscriber.threadId,
                    runId: subscriber.runId,
                    resetAt: targetResetAt,
                    ...(targetBucket !== undefined ? { budgetBucket: targetBucket } : {}),
                  });
                }
              }),
            )
            .pipe(
              Effect.flatMap((state) =>
                Effect.gen(function* () {
                  created.state = state;
                  if (state === "available") {
                    created.availableAt = DateTime.toEpochMillis(yield* DateTime.now);
                  }
                  yield* due.invalidate;
                }),
              ),
              Effect.forkIn(scope),
            );
          entry = created;
        }
        entry.subscribers.set(subKey, {
          threadId: thread.id,
          runId: thread.latestRunId,
          resetAt: thread.limitRecovery?.resetAt ?? null,
          source: thread.limitRecovery?.source,
          budgetBucket: thread.limitRecovery?.budgetBucket,
        });
        return entry;
      },
    );

    const ready: Array<{
      readonly thread: (typeof candidates)[number];
      readonly availableAt: number;
      readonly earlyKey?: string | undefined;
      readonly route?: CliproxyRecovery.RouteAvailabilityInput | undefined;
      readonly threadSources: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>;
      readonly threadConfigs: ReadonlyArray<UsageLimitSourceConfig>;
      readonly sourceScopeKey: string;
      readonly proxiedByCliproxy: boolean;
      readonly watchKey?: string | undefined;
      readonly waitKey?: string | undefined;
    }> = [];
    const pollableWaiting: Array<{
      readonly thread: (typeof candidates)[number];
      readonly route: CliproxyRecovery.RouteAvailabilityInput;
      readonly threadSources: ReadonlyArray<readonly [string, UsageLimitSourceConfig]>;
      readonly threadConfigs: ReadonlyArray<UsageLimitSourceConfig>;
      readonly sourceScopeKey: string;
      readonly earlyKey: string;
    }> = [];

    for (const thread of candidates) {
      const matchedRecovery = recoveryMatchesLatestRun(thread) ? thread.limitRecovery : null;
      const driver = driverForInstance(thread.providerInstanceId);
      const route = proxyRouteFor(thread, driver);
      const threadScope = resolveThreadCliproxyScope({
        thread,
        matchedRecovery,
        driver,
        route,
        allSources: sources,
        preferences,
        providersByInstanceId,
        hasProviderRegistry: providerRegistry !== undefined,
      });
      const {
        proxiedByCliproxy,
        sources: threadSources,
        configs: threadConfigs,
        sourceScopeKey,
      } = threadScope;
      const hasThreadProxySources = threadConfigs.length > 0;
      const earlyKey = `${thread.id}:${thread.latestRunId ?? ""}`;
      const watchKey = route !== undefined ? directWatchKey(route, sourceScopeKey) : undefined;
      const armedForProxy =
        proxiedByCliproxy &&
        hasThreadProxySources &&
        route !== undefined &&
        thread.latestRunId !== null &&
        matchedRecovery?.autoResume === true &&
        thread.archivedAt === null &&
        thread.settledOverride !== "settled" &&
        thread.pendingRuntimeRequest === null;

      // Prefer the direct v8 route availability SSE watch whenever the hub supports it.
      const directWatch =
        armedForProxy && route !== undefined
          ? yield* ensureDirectRouteWatch(route, threadSources, sourceScopeKey, thread)
          : undefined;
      if (directWatch?.state === "available") {
        activeEarlyKeys.add(earlyKey);
        ready.push({
          thread,
          availableAt: directWatch.availableAt,
          earlyKey,
          route,
          threadSources,
          threadConfigs,
          sourceScopeKey,
          proxiedByCliproxy,
          watchKey,
        });
        continue;
      }

      const waitKey = `${thread.id}:${thread.latestRunId}:${thread.proxyRecoveryId}:${thread.limitRecovery?.requestId}`;
      let wait = waits.get(waitKey);
      const waitingForProxy =
        Boolean(thread.proxyRecoveryId) &&
        matchedRecovery != null &&
        matchedRecovery.autoResume &&
        matchedRecovery.proxyRecoveryId === thread.proxyRecoveryId;

      if (waitingForProxy && thread.proxyRecoveryId && hasThreadProxySources) {
        activeWaits.add(waitKey);
        if (wait && !sameSources(wait.sources, threadSources)) {
          if (wait.fiber) yield* Fiber.interrupt(wait.fiber);
          waits.delete(waitKey);
          wait = undefined;
        }
        if (!wait) {
          const entry = {
            sources: threadSources,
            state: "waiting" as WaitState,
            availableAt: Number.POSITIVE_INFINITY,
            fiber: undefined as
              | Fiber.Fiber<void, CliproxyRecovery.CliproxyRecoveryError>
              | undefined,
          };
          waits.set(waitKey, entry);
          const settle = Effect.fn("UsageLimitRecoveryWorker.settleWait")(function* (
            state: WaitState,
          ) {
            entry.state = state;
            if (state === "available")
              entry.availableAt = DateTime.toEpochMillis(yield* DateTime.now);
            yield* due.invalidate;
          });
          entry.fiber = yield* recovery.wait(threadConfigs, thread.proxyRecoveryId).pipe(
            Effect.flatMap((state) =>
              state === "expired" && route !== undefined
                ? settle("fallback").pipe(
                    Effect.andThen(
                      recovery.waitForRoute(threadConfigs, {
                        provider: route.provider,
                        model: route.model,
                      }),
                    ),
                    Effect.flatMap(settle),
                  )
                : settle(state),
            ),
            Effect.forkIn(scope),
          );
          wait = entry;
        }
      }
      if (waitingForProxy && (wait?.state === "waiting" || wait?.state === "fallback")) {
        if (
          proxiedByCliproxy &&
          hasThreadProxySources &&
          route !== undefined &&
          thread.latestRunId
        ) {
          pollableWaiting.push({
            thread,
            route,
            threadSources,
            threadConfigs,
            sourceScopeKey,
            earlyKey,
          });
        }
        continue;
      }
      // The sweep resumes these below, spaced out and live-verified right before dispatch.
      if (waitingForProxy && wait?.state === "available") {
        ready.push({
          thread,
          availableAt: wait.availableAt,
          earlyKey,
          route,
          threadSources,
          threadConfigs,
          sourceScopeKey,
          proxiedByCliproxy,
          watchKey,
          waitKey,
        });
        continue;
      }

      // Threads whose provider CLI stripped both resetAt and [cliproxy-recovery:...] (e.g. agy)
      // can still be armed directly from CLIProxyAPI route status.
      if (
        proxiedByCliproxy &&
        hasThreadProxySources &&
        route !== undefined &&
        thread.latestRunId &&
        !thread.usageLimitResetAt &&
        !thread.proxyRecoveryId &&
        matchedRecovery === null &&
        thread.archivedAt === null &&
        thread.settledOverride !== "settled" &&
        thread.pendingRuntimeRequest === null
      ) {
        const completedMs = DateTime.toEpochMillis(
          thread.latestRunCompletedAt ?? thread.latestRunRequestedAt ?? thread.updatedAt,
        );
        const resumes =
          (preferences.autoResumeLimitedThreads && !thread.lineage.workflowStep) ||
          (thread.limitRecovery?.autoResume === true &&
            thread.limitRecovery.runId === thread.refusedContinuationOfRunId);
        if (resumes && nowMs - completedMs <= MAX_OVERDUE_ARM_MS) {
          const probe = yield* probeRoute(route, threadConfigs, sourceScopeKey);
          if (probe.status === "unavailable" || probe.status === "available") {
            const confirmedAvailable = isConfirmedRouteAvailable(probe);
            const resetAt = confirmedAvailable ? null : nextUnavailableResetAt(probe, nowMs);
            const armCommand: OrchestrationV2Command = {
              type: "thread.metadata.update",
              commandId: CommandId.make(`limit-arm:${thread.id}:${thread.latestRunId}:cliproxy`),
              threadId: thread.id,
              limitRecovery: {
                runId: thread.latestRunId,
                resetAt,
                source: "cliproxy",
                ...(probe.budgetBucket !== undefined ? { budgetBucket: probe.budgetBucket } : {}),
                autoResume: true,
                snooze:
                  preferences.snoozeLimitedThreads &&
                  resetAt !== null &&
                  Date.parse(resetAt) > nowMs,
              },
            };
            acted = true;
            if (confirmedAvailable) {
              earlyAvailable.set(earlyKey, nowMs);
              activeEarlyKeys.add(earlyKey);
            }
            yield* dispatch(armCommand);
            continue;
          }
        }
      }

      const tries =
        thread.refusedContinuationOfRunId === undefined ? 0 : (earlyTries.get(thread.id) ?? 0);
      // Another refusal without a reset would lose the one this thread still waits for.
      const mayResumeEarly = !thread.refusedWithoutReset && tries < MAX_EARLY_TRIES;
      const commandFor = (refilled: boolean, candidate = thread) =>
        limitRecoveryCommand(
          candidate,
          preferences.autoResumeLimitedThreads,
          nowMs,
          preferences.snoozeLimitedThreads,
          false,
          refilled,
        );
      const command = commandFor(
        !proxiedByCliproxy &&
          refill > (refillsTried.get(thread.id) ?? 0) &&
          mayResumeEarly &&
          refills?.hasRefilled(thread, nowMs) === true,
      );
      if (command !== null) {
        if (
          command.type === "message.dispatch" &&
          proxiedByCliproxy &&
          route !== undefined &&
          thread.latestRunId
        ) {
          if (!hasThreadProxySources) {
            earlyAvailable.delete(earlyKey);
            continue;
          }
          const probe = yield* probeRoute(
            route,
            threadConfigs,
            sourceScopeKey,
            thread.proxyRecoveryId ?? undefined,
          );
          if (isConfirmedRouteAvailable(probe)) {
            const availableAt = earlyAvailable.get(earlyKey) ?? nowMs;
            earlyAvailable.set(earlyKey, availableAt);
            activeEarlyKeys.add(earlyKey);
            ready.push({
              thread,
              availableAt,
              earlyKey,
              route,
              threadSources,
              threadConfigs,
              sourceScopeKey,
              proxiedByCliproxy: true,
              watchKey,
              waitKey,
            });
            continue;
          }
          earlyAvailable.delete(earlyKey);
          pollableWaiting.push({
            thread,
            route,
            threadSources,
            threadConfigs,
            sourceScopeKey,
            earlyKey,
          });
          if (
            probe.status === "unavailable" ||
            (probe.status === "available" && probe.budgetConfirmed === false)
          ) {
            const nextResetAt = nextUnavailableResetAt(probe, nowMs);
            if (
              thread.limitRecovery?.resetAt !== nextResetAt ||
              thread.limitRecovery?.source !== "cliproxy" ||
              (probe.budgetBucket !== undefined &&
                thread.limitRecovery?.budgetBucket !== probe.budgetBucket)
            ) {
              acted = true;
              yield* dispatchEtaUpdate({
                threadId: thread.id,
                runId: thread.latestRunId,
                resetAt: nextResetAt,
                ...(probe.budgetBucket !== undefined ? { budgetBucket: probe.budgetBucket } : {}),
              });
            }
          }
          // Fail closed for proxied threads: never fall back to blind timer-based resume on `unknown`.
          continue;
        }
        // A failed early send waits for the reset or another refill instead of repeating every tick.
        const early =
          !proxiedByCliproxy &&
          command.type === "message.dispatch" &&
          thread.usageLimitResetAt != null &&
          Date.parse(thread.usageLimitResetAt) > nowMs;
        acted ||= !early;
        if (early) refillsTried.set(thread.id, refill);
        earlyAvailable.delete(earlyKey);
        yield* dispatch(
          command,
          early
            ? () => {
                earlyTries.set(thread.id, tries + 1);
              }
            : undefined,
        );
        continue;
      }

      // Armed and waiting for a future resetAt (or proxy route): eligible for early wakeup & 15m poll.
      if (armedForProxy && route !== undefined) {
        const queuedAt = earlyAvailable.get(earlyKey);
        if (queuedAt !== undefined) {
          activeEarlyKeys.add(earlyKey);
          ready.push({
            thread,
            availableAt: queuedAt,
            earlyKey,
            route,
            threadSources,
            threadConfigs,
            sourceScopeKey,
            proxiedByCliproxy: true,
            watchKey,
            waitKey,
          });
        } else {
          pollableWaiting.push({
            thread,
            route,
            threadSources,
            threadConfigs,
            sourceScopeKey,
            earlyKey,
          });
        }
      } else if (!proxiedByCliproxy) {
        const { providerInstanceId, latestRunCompletedAt, snoozedUntil } = thread;
        // Reads go on through a snooze that ends before the reset, so its refill is not missed.
        const wakesEarly =
          snoozedUntil != null &&
          thread.usageLimitResetAt != null &&
          DateTime.toEpochMillis(snoozedUntil) < Date.parse(thread.usageLimitResetAt);
        if (
          mayResumeEarly &&
          latestRunCompletedAt != null &&
          commandFor(true, wakesEarly ? { ...thread, snoozedUntil: null } : thread)?.type ===
            "message.dispatch"
        )
          waiting.set(
            providerInstanceId,
            Math.max(
              waiting.get(providerInstanceId) ?? -Infinity,
              DateTime.toEpochMillis(latestRunCompletedAt),
            ),
          );
      }
    }
    // 15-minute proactive poll fallback deduplicated per (hub-scope, provider, model) route.
    if (pollableWaiting.length > 0) {
      if (nextProactivePollAt === Number.POSITIVE_INFINITY) {
        nextProactivePollAt = nowMs + PROACTIVE_POLL_INTERVAL_MS;
      } else if (nowMs >= nextProactivePollAt) {
        nextProactivePollAt = nowMs + PROACTIVE_POLL_INTERVAL_MS;
        for (const {
          thread,
          route,
          threadSources,
          threadConfigs,
          sourceScopeKey,
          earlyKey,
        } of pollableWaiting) {
          const probe = yield* probeRoute(route, threadConfigs, sourceScopeKey);
          if (isConfirmedRouteAvailable(probe)) {
            earlyAvailable.set(earlyKey, nowMs);
            activeEarlyKeys.add(earlyKey);
            ready.push({
              thread,
              availableAt: nowMs,
              earlyKey,
              route,
              threadSources,
              threadConfigs,
              sourceScopeKey,
              proxiedByCliproxy: true,
              watchKey: directWatchKey(route, sourceScopeKey),
            });
          } else if (probe.status === "unavailable" && thread.latestRunId) {
            const targetResetAt =
              probe.retryAt !== null && Date.parse(probe.retryAt) > nowMs
                ? probe.retryAt
                : probe.reason !== undefined && UNBOUNDED_WAIT_REASONS.has(probe.reason)
                  ? null
                  : undefined;
            if (
              targetResetAt !== undefined &&
              (thread.limitRecovery?.resetAt !== targetResetAt ||
                thread.limitRecovery?.source !== "cliproxy" ||
                (probe.budgetBucket !== undefined &&
                  thread.limitRecovery?.budgetBucket !== probe.budgetBucket))
            ) {
              acted = true;
              yield* dispatchEtaUpdate({
                threadId: thread.id,
                runId: thread.latestRunId,
                resetAt: targetResetAt,
                ...(probe.budgetBucket !== undefined ? { budgetBucket: probe.budgetBucket } : {}),
              });
            }
          }
        }
      }
    } else if (ready.length === 0) {
      nextProactivePollAt = Number.POSITIVE_INFINITY;
    }

    for (const key of earlyAvailable.keys()) {
      if (!activeEarlyKeys.has(key)) earlyAvailable.delete(key);
    }

    let remainingReadyCount = ready.length;
    if (ready.length > 0 && nowMs - lastProxyResumeAt >= PROXY_RESUME_SPACING_MS) {
      ready.sort(
        (a, b) =>
          a.availableAt - b.availableAt ||
          DateTime.toEpochMillis(a.thread.latestRunCompletedAt ?? a.thread.updatedAt) -
            DateTime.toEpochMillis(b.thread.latestRunCompletedAt ?? b.thread.updatedAt) ||
          a.thread.id.localeCompare(b.thread.id),
      );
      for (const item of ready) {
        const { thread } = item;
        if (item.proxiedByCliproxy && item.route !== undefined) {
          if (!thread.latestRunId || item.threadConfigs.length === 0) {
            if (item.earlyKey !== undefined) earlyAvailable.delete(item.earlyKey);
            remainingReadyCount -= 1;
            continue;
          }
          // Fresh unmemoized probe right before dispatching `limit-resume` so stale SSE or
          // earlier sweep states cannot resume a thread after budget was consumed or changed.
          const liveProbe = yield* recovery.checkRouteAvailability(item.threadConfigs, {
            ...item.route,
            ...(thread.proxyRecoveryId != null ? { proxyRecoveryId: thread.proxyRecoveryId } : {}),
          });
          if (!isConfirmedRouteAvailable(liveProbe)) {
            if (item.earlyKey !== undefined) earlyAvailable.delete(item.earlyKey);
            remainingReadyCount -= 1;
            if (item.watchKey !== undefined) {
              const staleWatch = routeWatches.get(item.watchKey);
              if (staleWatch?.state === "available") {
                routeWatches.delete(item.watchKey);
                if (staleWatch.fiber) yield* Fiber.interrupt(staleWatch.fiber);
                if (liveProbe.status !== "available" && item.threadSources.length > 0) {
                  yield* ensureDirectRouteWatch(
                    item.route,
                    item.threadSources,
                    item.sourceScopeKey,
                    thread,
                    staleWatch.subscribers,
                  );
                }
              }
            }
            if (item.waitKey !== undefined) {
              const staleWait = waits.get(item.waitKey);
              if (staleWait?.state === "available") {
                waits.delete(item.waitKey);
                acted = true;
                if (staleWait.fiber) yield* Fiber.interrupt(staleWait.fiber);
              }
            }
            if (item.earlyKey !== undefined) {
              pollableWaiting.push({
                thread,
                route: item.route,
                threadSources: item.threadSources,
                threadConfigs: item.threadConfigs,
                sourceScopeKey: item.sourceScopeKey,
                earlyKey: item.earlyKey,
              });
            }
            if (
              liveProbe.status === "unavailable" ||
              (liveProbe.status === "available" && liveProbe.budgetConfirmed === false)
            ) {
              const nextResetAt = nextUnavailableResetAt(liveProbe, nowMs);
              if (
                thread.limitRecovery?.resetAt !== nextResetAt ||
                thread.limitRecovery?.source !== "cliproxy" ||
                (liveProbe.budgetBucket !== undefined &&
                  thread.limitRecovery?.budgetBucket !== liveProbe.budgetBucket)
              ) {
                acted = true;
                yield* dispatchEtaUpdate({
                  threadId: thread.id,
                  runId: thread.latestRunId,
                  resetAt: nextResetAt,
                  ...(liveProbe.budgetBucket !== undefined
                    ? { budgetBucket: liveProbe.budgetBucket }
                    : {}),
                });
              }
            }
            continue;
          }
        }
        const command = limitRecoveryCommand(
          thread,
          preferences.autoResumeLimitedThreads,
          nowMs,
          preferences.snoozeLimitedThreads,
          true,
        );
        if (command === null) {
          if (item.earlyKey !== undefined) earlyAvailable.delete(item.earlyKey);
          remainingReadyCount -= 1;
          continue;
        }
        if (item.earlyKey !== undefined) earlyAvailable.delete(item.earlyKey);
        remainingReadyCount -= 1;
        acted = true;
        lastProxyResumeAt = nowMs;
        yield* dispatch(command);
        break;
      }
    }

    if (pollableWaiting.length > 0 && nextProactivePollAt === Number.POSITIVE_INFINITY) {
      nextProactivePollAt = nowMs + PROACTIVE_POLL_INTERVAL_MS;
    }

    for (const [key, wait] of waits) {
      if (activeWaits.has(key)) continue;
      waits.delete(key);
      if (wait.fiber) yield* Fiber.interrupt(wait.fiber);
    }
    for (const [key, watch] of routeWatches) {
      const activeSubs = activeRouteSubscribers.get(key);
      if (!activeRouteWatches.has(key) || !activeSubs || activeSubs.size === 0) {
        routeWatches.delete(key);
        if (watch.fiber) yield* Fiber.interrupt(watch.fiber);
      } else {
        for (const subKey of watch.subscribers.keys()) {
          if (!activeSubs.has(subKey)) watch.subscribers.delete(subKey);
        }
      }
    }
    waitingSince = waiting;
    minIntervalMs = Duration.toMillis(
      resolveServerBackgroundActivitySettings(preferences).providerHealthRefreshInterval,
    );
    if (waiting.size > 0) yield* followRefills;
    let rereadDueAt = Infinity;
    for (const [instanceId, attempt] of rereads)
      if (!attempt.running && !waiting.has(instanceId)) rereads.delete(instanceId);
    for (const [instanceId, sinceMs] of waiting) {
      const at = rereadAt(instanceId, sinceMs, nowMs);
      if (at <= nowMs) yield* reread(instanceId, nowMs);
      else rereadDueAt = Math.min(rereadDueAt, at);
    }
    // A sweep that acted, or still has live legacy SSE waits, re-checks on the next tick.
    if (acted || waits.size > 0) return;
    const spacingWakeAt =
      remainingReadyCount > 0
        ? lastProxyResumeAt + PROXY_RESUME_SPACING_MS
        : Number.POSITIVE_INFINITY;
    const pollWakeAt = pollableWaiting.length > 0 ? nextProactivePollAt : Number.POSITIVE_INFINITY;
    const dbWakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    if (dbWakeAt !== null) yield* followRefills;
    // A thread that began waiting during this sweep keeps its readings.
    else if ((yield* due.version) === readVersion) refills = null;
    nextAt = Math.min(dbWakeAt ?? Number.POSITIVE_INFINITY, rereadDueAt, spacingWakeAt, pollWakeAt);
    yield* due.record(readVersion, nextAt, nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
).pipe(Layer.provide(CliproxyRecovery.layer));
