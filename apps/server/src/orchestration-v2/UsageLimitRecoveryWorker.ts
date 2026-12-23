import {
  CommandId,
  settingsSecretLiteral,
  UsageLimitSourceConfig,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  type ProviderOptionSelection,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import { routineSpan } from "@t3tools/shared/observability";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { resolveSettingsSecrets } from "../secrets/settingsSecretValue.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CliproxyRecovery from "../usage/CliproxyRecovery.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import {
  limitRecoveryCommand,
  MAX_OVERDUE_ARM_MS,
  recoveryMatchesLatestRun,
} from "./usageLimitRecovery.ts";

// One freed route can wake many threads; they resume one at a time so no burst exhausts it again.
const PROXY_RESUME_SPACING_MS = 10_000;
const PROACTIVE_POLL_INTERVAL_MS = 15 * 60_000;
const ANTIGRAVITY_EFFORT_SUFFIXES = ["-low", "-medium", "-high", "-xhigh"] as const;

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
  providerDrivers: Readonly<Record<string, string | undefined>>,
): CliproxyRecovery.RouteAvailabilityInput | undefined {
  if (thread.providerInstanceId === undefined) return undefined;
  const driver = providerDrivers[thread.providerInstanceId] ?? thread.providerInstanceId;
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
  proxyRecoveryId?: string | undefined,
): string {
  return `${route.provider}\u0000${route.model ?? ""}\u0000${route.sessionId ?? ""}\u0000${proxyRecoveryId ?? ""}`;
}

function directWatchKey(route: CliproxyRecovery.RouteAvailabilityInput): string {
  return `${route.provider}\u0000${route.model ?? ""}\u0000${route.sessionId ?? ""}`;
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
): string {
  if (result.retryAt !== null && Date.parse(result.retryAt) > nowMs) {
    return result.retryAt;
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

export const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const secretResolver = Option.getOrUndefined(
    yield* Effect.serviceOption(SecretResolver.SecretResolver),
  );
  const due = DueHint.make();
  yield* forkParked(
    Stream.runForEach(orchestrator.streamReactorEvents("withTurnItems"), (event) =>
      affectsLimitRecovery(event) ? due.invalidate : Effect.void,
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  const recovery = yield* CliproxyRecovery.CliproxyRecovery;
  const scope = yield* Scope.Scope;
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
    function* (command: OrchestrationV2Command) {
      if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
        yield* orchestrator.autoArmLimitRecovery({
          commandId: command.commandId,
          threadId: command.threadId,
          limitRecovery: command.limitRecovery,
        });
      } else {
        yield* threads.dispatch(command);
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
    const preferences = yield* settings.getSettings;
    const sources = yield* resolveCliproxySources(preferences.usageLimitSources);
    const configs = sources.map(([, config]) => config);
    const hasProxySources = configs.length > 0;
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      autoResume: preferences.autoResumeLimitedThreads,
      snooze: preferences.snoozeLimitedThreads,
      proxySourcesConfigured: hasProxySources,
    });
    let acted = false;
    const activeWaits = new Set<string>();
    const activeRouteWatches = new Set<string>();
    const activeRouteSubscribers = new Map<string, Set<string>>();
    const activeEarlyKeys = new Set<string>();
    let providerDrivers: Record<string, string | undefined> | undefined;
    const driversOf = () =>
      (providerDrivers ??= Object.fromEntries(
        Object.entries(preferences.providerInstances).map(([id, instance]) => [
          id,
          instance.driver,
        ]),
      ));

    // Deduplicate CLIProxyAPI probes within a single sweep per (provider, model, session, ticket).
    const probeMemo = new Map<string, CliproxyRecovery.RouteAvailabilityResult>();
    const probeRoute = Effect.fn("UsageLimitRecoveryWorker.probeRoute")(function* (
      route: CliproxyRecovery.RouteAvailabilityInput,
      proxyRecoveryId?: string | undefined,
    ) {
      const key = routeCacheKey(route, proxyRecoveryId);
      const cached = probeMemo.get(key);
      if (cached !== undefined) return cached;
      const result = yield* recovery.checkRouteAvailability(configs, {
        ...route,
        ...(proxyRecoveryId !== undefined ? { proxyRecoveryId } : {}),
      });
      probeMemo.set(key, result);
      return result;
    });

    const ensureDirectRouteWatch = Effect.fn("UsageLimitRecoveryWorker.ensureDirectRouteWatch")(
      function* (
        route: CliproxyRecovery.RouteAvailabilityInput,
        thread: (typeof candidates)[number],
      ) {
        if (!hasProxySources || !route.model || !thread.latestRunId) return undefined;
        const key = directWatchKey(route);
        activeRouteWatches.add(key);
        const subKey = `${thread.id}:${thread.latestRunId}`;
        let seenSubs = activeRouteSubscribers.get(key);
        if (seenSubs === undefined) {
          seenSubs = new Set();
          activeRouteSubscribers.set(key, seenSubs);
        }
        seenSubs.add(subKey);

        let entry = routeWatches.get(key);
        if (entry && !sameSources(entry.sources, sources)) {
          if (entry.fiber) yield* Fiber.interrupt(entry.fiber);
          routeWatches.delete(key);
          entry = undefined;
        }
        if (!entry) {
          const created = {
            sources,
            state: "waiting" as DirectWatchState,
            availableAt: Number.POSITIVE_INFINITY,
            subscribers: new Map<string, DirectWatchSubscriber>(),
            fiber: undefined as Fiber.Fiber<void, never> | undefined,
          };
          routeWatches.set(key, created);
          created.fiber = yield* recovery
            .watchRouteAvailability(configs, route, (update) =>
              Effect.gen(function* () {
                const updateNowMs = DateTime.toEpochMillis(yield* DateTime.now);
                const nextResetAt =
                  update.retryAt !== null && Date.parse(update.retryAt) > updateNowMs
                    ? update.retryAt
                    : null;
                for (const subscriber of created.subscribers.values()) {
                  const targetResetAt = nextResetAt ?? subscriber.resetAt;
                  const targetBucket =
                    update.budgetBucket !== undefined
                      ? update.budgetBucket
                      : subscriber.budgetBucket;
                  if (
                    targetResetAt === subscriber.resetAt &&
                    targetBucket === subscriber.budgetBucket
                  ) {
                    continue;
                  }
                  subscriber.resetAt = targetResetAt;
                  subscriber.budgetBucket = targetBucket;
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
          budgetBucket: thread.limitRecovery?.budgetBucket,
        });
        return entry;
      },
    );

    const ready: Array<{
      readonly thread: (typeof candidates)[number];
      readonly availableAt: number;
      readonly verifyBeforeResume: boolean;
      readonly earlyKey?: string | undefined;
    }> = [];
    const pollableWaiting: Array<{
      readonly thread: (typeof candidates)[number];
      readonly route: CliproxyRecovery.RouteAvailabilityInput;
      readonly earlyKey: string;
    }> = [];

    for (const thread of candidates) {
      const matchedRecovery = recoveryMatchesLatestRun(thread) ? thread.limitRecovery : null;
      const route = proxyRouteFor(thread, driversOf());
      const earlyKey = `${thread.id}:${thread.latestRunId ?? ""}`;
      const armedForProxy =
        hasProxySources &&
        route !== undefined &&
        thread.latestRunId !== null &&
        matchedRecovery?.autoResume === true &&
        thread.archivedAt === null &&
        thread.settledOverride !== "settled" &&
        thread.pendingRuntimeRequest === null;

      // Prefer the direct v8 route availability SSE watch whenever the hub supports it.
      const directWatch =
        armedForProxy && route !== undefined
          ? yield* ensureDirectRouteWatch(route, thread)
          : undefined;
      if (directWatch?.state === "available") {
        activeEarlyKeys.add(earlyKey);
        ready.push({
          thread,
          availableAt: directWatch.availableAt,
          verifyBeforeResume: false,
          earlyKey,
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

      if (waitingForProxy && thread.proxyRecoveryId) {
        activeWaits.add(waitKey);
        if (wait && !sameSources(wait.sources, sources)) {
          if (wait.fiber) yield* Fiber.interrupt(wait.fiber);
          waits.delete(waitKey);
          wait = undefined;
        }
        if (!wait) {
          const entry = {
            sources,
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
          entry.fiber = yield* recovery.wait(configs, thread.proxyRecoveryId).pipe(
            Effect.flatMap((state) =>
              state === "expired" && route !== undefined
                ? settle("fallback").pipe(
                    Effect.andThen(
                      recovery.waitForRoute(configs, {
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
        if (hasProxySources && route !== undefined && thread.latestRunId) {
          pollableWaiting.push({ thread, route, earlyKey });
        }
        continue;
      }
      // The sweep resumes these below, spaced out, with the thread as it is now.
      if (waitingForProxy && wait?.state === "available") {
        ready.push({ thread, availableAt: wait.availableAt, verifyBeforeResume: false });
        continue;
      }

      // Threads whose provider CLI stripped both resetAt and [cliproxy-recovery:...] (e.g. agy)
      // can still be armed directly from CLIProxyAPI route status.
      if (
        hasProxySources &&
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
          preferences.autoResumeLimitedThreads ||
          (thread.limitRecovery?.autoResume === true &&
            thread.limitRecovery.runId === thread.refusedContinuationOfRunId);
        if (resumes && nowMs - completedMs <= MAX_OVERDUE_ARM_MS) {
          const probe = yield* probeRoute(route);
          if (probe.status === "unavailable" || probe.status === "available") {
            const resetAt =
              probe.status === "unavailable" ? nextUnavailableResetAt(probe, nowMs) : null;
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
            if (probe.status === "available") {
              earlyAvailable.set(earlyKey, nowMs);
              activeEarlyKeys.add(earlyKey);
            }
            yield* dispatch(armCommand);
            continue;
          }
        }
      }

      const command = limitRecoveryCommand(
        thread,
        preferences.autoResumeLimitedThreads,
        nowMs,
        preferences.snoozeLimitedThreads,
      );
      if (command !== null) {
        if (
          command.type === "message.dispatch" &&
          hasProxySources &&
          route !== undefined &&
          thread.latestRunId
        ) {
          const probe = yield* probeRoute(route, thread.proxyRecoveryId ?? undefined);
          if (probe.status === "unavailable") {
            const nextResetAt = nextUnavailableResetAt(probe, nowMs);
            acted = true;
            earlyAvailable.delete(earlyKey);
            yield* dispatchEtaUpdate({
              threadId: thread.id,
              runId: thread.latestRunId,
              resetAt: nextResetAt,
              ...(probe.budgetBucket !== undefined ? { budgetBucket: probe.budgetBucket } : {}),
            });
            continue;
          }
          if (probe.status === "available") {
            const availableAt = earlyAvailable.get(earlyKey) ?? nowMs;
            earlyAvailable.set(earlyKey, availableAt);
            activeEarlyKeys.add(earlyKey);
            ready.push({ thread, availableAt, verifyBeforeResume: true, earlyKey });
            continue;
          }
          // status === "unknown": fall back safely to timer-based resume.
        }
        acted = true;
        earlyAvailable.delete(earlyKey);
        yield* dispatch(command);
        continue;
      }

      // Armed and waiting for a future resetAt (or proxy route): eligible for early wakeup & 15m poll.
      if (armedForProxy && route !== undefined) {
        const queuedAt = earlyAvailable.get(earlyKey);
        if (queuedAt !== undefined) {
          activeEarlyKeys.add(earlyKey);
          ready.push({ thread, availableAt: queuedAt, verifyBeforeResume: true, earlyKey });
        } else {
          pollableWaiting.push({ thread, route, earlyKey });
        }
      }
    }

    // 15-minute proactive poll fallback deduplicated per (provider, model) route across all waiting threads.
    if (hasProxySources && pollableWaiting.length > 0) {
      if (nextProactivePollAt === Number.POSITIVE_INFINITY) {
        nextProactivePollAt = nowMs + PROACTIVE_POLL_INTERVAL_MS;
      } else if (nowMs >= nextProactivePollAt) {
        nextProactivePollAt = nowMs + PROACTIVE_POLL_INTERVAL_MS;
        for (const { thread, route, earlyKey } of pollableWaiting) {
          const probe = yield* probeRoute(route);
          if (probe.status === "available") {
            earlyAvailable.set(earlyKey, nowMs);
            activeEarlyKeys.add(earlyKey);
            ready.push({ thread, availableAt: nowMs, verifyBeforeResume: true, earlyKey });
          } else if (
            probe.status === "unavailable" &&
            probe.retryAt !== null &&
            Date.parse(probe.retryAt) > nowMs &&
            thread.latestRunId &&
            (thread.limitRecovery?.resetAt !== probe.retryAt ||
              thread.limitRecovery?.source !== "cliproxy")
          ) {
            acted = true;
            yield* dispatchEtaUpdate({
              threadId: thread.id,
              runId: thread.latestRunId,
              resetAt: probe.retryAt,
              ...(probe.budgetBucket !== undefined ? { budgetBucket: probe.budgetBucket } : {}),
            });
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
        if (item.verifyBeforeResume && hasProxySources) {
          const route = proxyRouteFor(thread, driversOf());
          if (route !== undefined && thread.latestRunId) {
            const probe = yield* probeRoute(route, thread.proxyRecoveryId ?? undefined);
            if (probe.status === "unavailable") {
              if (item.earlyKey !== undefined) earlyAvailable.delete(item.earlyKey);
              remainingReadyCount -= 1;
              const nextResetAt = nextUnavailableResetAt(probe, nowMs);
              if (
                thread.limitRecovery?.resetAt !== nextResetAt ||
                thread.limitRecovery?.source !== "cliproxy"
              ) {
                acted = true;
                yield* dispatchEtaUpdate({
                  threadId: thread.id,
                  runId: thread.latestRunId,
                  resetAt: nextResetAt,
                  ...(probe.budgetBucket !== undefined ? { budgetBucket: probe.budgetBucket } : {}),
                });
              }
              continue;
            }
            if (probe.status === "unknown") {
              const fallbackCommand = limitRecoveryCommand(
                thread,
                preferences.autoResumeLimitedThreads,
                nowMs,
                preferences.snoozeLimitedThreads,
                false,
              );
              if (fallbackCommand === null) {
                if (item.earlyKey !== undefined) earlyAvailable.delete(item.earlyKey);
                remainingReadyCount -= 1;
                continue;
              }
            }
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
    // A sweep that acted, or still has live legacy SSE waits, re-checks on the next tick.
    if (acted || waits.size > 0) return;
    const spacingWakeAt =
      remainingReadyCount > 0
        ? lastProxyResumeAt + PROXY_RESUME_SPACING_MS
        : Number.POSITIVE_INFINITY;
    const pollWakeAt =
      hasProxySources && pollableWaiting.length > 0
        ? nextProactivePollAt
        : Number.POSITIVE_INFINITY;
    const dbWakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    const wakeAt = Math.min(dbWakeAt ?? Number.POSITIVE_INFINITY, spacingWakeAt, pollWakeAt);
    yield* due.record(readVersion, wakeAt, nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
).pipe(Layer.provide(CliproxyRecovery.layer));
