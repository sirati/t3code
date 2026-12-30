import { CommandId, MessageId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import {
  latestExecutedRun,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import { forkParked } from "../serverActivation.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import {
  hasNewerNonCancelledRun,
  isQualifyingProviderErrorFailure,
  PROVIDER_ERROR_RETRY_MAX_OVERDUE_MS,
  PROVIDER_ERROR_RETRY_PROMPT,
  sampleProviderErrorRetryDelayMicros,
} from "./providerErrorRetry.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

const HIGH_RES_TAIL_MICROS = 2_000;

export interface ProviderErrorRetryServiceOptions {
  readonly sampleDelayMicros?: () => number;
  readonly useHighResTail?: boolean;
}

const waitHighResTail = (targetNs: bigint) =>
  Effect.callback<void>((resume) => {
    let cancelled = false;
    let handle: ReturnType<typeof setImmediate> | undefined;
    const step = () => {
      if (cancelled) return;
      if (process.hrtime.bigint() >= targetNs) {
        resume(Effect.void);
        return;
      }
      handle = setImmediate(step);
    };
    step();
    return Effect.sync(() => {
      cancelled = true;
      if (handle !== undefined) clearImmediate(handle);
    });
  });

const waitPreciseMicros = Effect.fn("ProviderErrorRetryService.waitPreciseMicros")(function* (
  delayMicros: number,
  startedHrtimeNs: bigint | undefined,
  startedClockNs: bigint | undefined,
  useHighResTail: boolean,
) {
  if (delayMicros <= 0) return;
  const startClockNs = startedClockNs ?? (yield* Clock.currentTimeNanos);
  const targetClockNs = startClockNs + BigInt(delayMicros) * 1000n;
  const finishOnEffectClock = Effect.gen(function* () {
    const remainingClockNs = targetClockNs - (yield* Clock.currentTimeNanos);
    if (remainingClockNs > 0n) {
      yield* Effect.sleep(Duration.nanos(remainingClockNs));
    }
  });
  if (!useHighResTail) {
    yield* finishOnEffectClock;
    return;
  }
  const originNs = startedHrtimeNs ?? process.hrtime.bigint();
  const nowClockNs = yield* Clock.currentTimeNanos;
  const nowHrtimeNs = process.hrtime.bigint();
  if (nowClockNs - startClockNs > nowHrtimeNs - originNs + 50_000_000n) {
    yield* finishOnEffectClock;
    return;
  }
  const targetNs = originNs + BigInt(delayMicros) * 1000n;
  const remainingInitialMicros = Math.max(0, Math.ceil(Number(targetNs - nowHrtimeNs) / 1000));
  const coarseMs = Math.floor((remainingInitialMicros - HIGH_RES_TAIL_MICROS) / 1000);
  if (coarseMs > 0) {
    const beforeCoarseNs = process.hrtime.bigint();
    yield* Effect.sleep(Duration.millis(coarseMs));
    const realElapsedNs = process.hrtime.bigint() - beforeCoarseNs;
    if (coarseMs >= 10 && realElapsedNs < BigInt(coarseMs) * 500_000n) {
      yield* finishOnEffectClock;
      return;
    }
  }
  yield* waitHighResTail(targetNs);
});

export const make = Effect.fn("ProviderErrorRetryService.make")(function* (
  options: ProviderErrorRetryServiceOptions = {},
) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const scope = yield* Scope.Scope;
  const sampleDelayMicros = options.sampleDelayMicros ?? sampleProviderErrorRetryDelayMicros;
  const useHighResTail = options.useHighResTail ?? true;

  interface ScheduledRetry {
    readonly token: symbol;
    readonly runId: RunId;
    readonly requestId: CommandId | undefined;
    readonly fiber: Fiber.Fiber<void, never>;
  }
  const scheduled = new Map<ThreadId, ScheduledRetry>();

  const cancelTimer = Effect.fn("ProviderErrorRetryService.cancelTimer")(function* (
    threadId: ThreadId,
  ) {
    const existing = scheduled.get(threadId);
    if (existing === undefined) return;
    scheduled.delete(threadId);
    yield* Fiber.interrupt(existing.fiber);
  });

  const dispatchRetry = Effect.fn("ProviderErrorRetryService.dispatchRetry")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly runId: RunId;
      readonly requestId: CommandId | undefined;
    }) {
      const requestKey = input.requestId ?? "legacy";
      const command: OrchestrationV2Command = {
        type: "message.dispatch",
        commandId: CommandId.make(
          `provider-error-retry:${input.threadId}:${input.runId}:${requestKey}`,
        ),
        messageId: MessageId.make(
          `provider-error-retry:${input.threadId}:${input.runId}:${requestKey}`,
        ),
        threadId: input.threadId,
        providerErrorRetryOfRunId: input.runId,
        ...(input.requestId === undefined
          ? {}
          : { providerErrorRecoveryRequestId: input.requestId }),
        text: PROVIDER_ERROR_RETRY_PROMPT,
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "server",
      };
      yield* threads.dispatch(command);
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.provider-error-retry.dispatch-failed", { cause }),
    ),
  );

  const scheduleTimer = Effect.fn("ProviderErrorRetryService.scheduleTimer")(function* (input: {
    readonly threadId: ThreadId;
    readonly runId: RunId;
    readonly requestId: CommandId | undefined;
    readonly delayMicros: number;
    readonly startedHrtimeNs?: bigint | undefined;
    readonly startedClockNs?: bigint | undefined;
  }) {
    const existing = scheduled.get(input.threadId);
    if (
      existing !== undefined &&
      existing.runId === input.runId &&
      existing.requestId === input.requestId &&
      input.delayMicros > 0
    ) {
      return;
    }
    if (existing !== undefined) {
      yield* cancelTimer(input.threadId);
    }
    const token = Symbol("provider-error-retry");
    const fiber = yield* Effect.gen(function* () {
      yield* waitPreciseMicros(
        input.delayMicros,
        input.startedHrtimeNs,
        input.startedClockNs,
        useHighResTail,
      );
      const current = scheduled.get(input.threadId);
      if (current?.token !== token) return;
      scheduled.delete(input.threadId);
      yield* dispatchRetry({
        threadId: input.threadId,
        runId: input.runId,
        requestId: input.requestId,
      });
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("orchestration-v2.provider-error-retry.timer-failed", {
          threadId: input.threadId,
          runId: input.runId,
          cause,
        }),
      ),
      Effect.forkIn(scope),
    );
    scheduled.set(input.threadId, {
      token,
      runId: input.runId,
      requestId: input.requestId,
      fiber,
    });
  });

  const isEligibleFailedRun = Effect.fn("ProviderErrorRetryService.isEligibleFailedRun")(function* (
    threadId: ThreadId,
    runId: RunId,
  ) {
    const projection = yield* projections
      .getThreadRecords(threadId, ["runs", "runtimeRequests", "turnItems"], {
        turnItemTypes: ["error"],
        turnItemRunId: runId,
      })
      .pipe(Effect.orElseSucceed(() => null));
    if (projection === null) return null;
    const { thread } = projection;
    if (
      thread.archivedAt !== null ||
      thread.deletedAt !== null ||
      thread.settledOverride === "settled"
    ) {
      return null;
    }
    if (projection.runtimeRequests.some((request) => request.status === "pending")) {
      return null;
    }
    const latest = latestExecutedRun(projection.runs);
    if (
      latest === null ||
      latest.id !== runId ||
      latest.status !== "failed" ||
      latest.providerErrorRetryOfRunId !== undefined ||
      thread.providerInstanceId !== latest.providerInstanceId ||
      hasNewerNonCancelledRun(projection.runs, latest)
    ) {
      return null;
    }
    const failure = latestRootProviderFailure(latest, projection.turnItems);
    if (!isQualifyingProviderErrorFailure(failure)) return null;
    const stopped = yield* projections
      .hasRunInterruptRequest(threadId, runId)
      .pipe(Effect.orElseSucceed(() => true));
    if (stopped) return null;
    return thread;
  });

  const handleFailedRun = Effect.fn("ProviderErrorRetryService.handleFailedRun")(
    function* (run: OrchestrationV2Run) {
      if (run.status !== "failed" || run.providerErrorRetryOfRunId !== undefined) return;
      const thread = yield* isEligibleFailedRun(run.threadId, run.id);
      if (thread === null) return;
      if (thread.limitRecovery?.runId === run.id) return;
      const delayMicros = sampleDelayMicros();
      const startedHrtimeNs = process.hrtime.bigint();
      const startedClockNs = yield* Clock.currentTimeNanos;
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      const resetAt = DateTime.formatIso(
        DateTime.makeUnsafe(nowMs + Math.round(delayMicros / 1000)),
      );
      yield* orchestrator.autoArmLimitRecovery({
        commandId: CommandId.make(`provider-error-arm:${run.threadId}:${run.id}`),
        threadId: run.threadId,
        limitRecovery: {
          runId: run.id,
          resetAt,
          source: "provider_error",
          autoResume: true,
          snooze: false,
        },
      });
      const committed = yield* projections
        .findThread(run.threadId)
        .pipe(Effect.orElseSucceed(() => null));
      const recovery = committed?.limitRecovery;
      if (
        recovery?.source === "provider_error" &&
        recovery.autoResume &&
        recovery.runId === run.id
      ) {
        yield* scheduleTimer({
          threadId: run.threadId,
          runId: run.id,
          requestId: recovery.requestId,
          delayMicros,
          startedHrtimeNs,
          startedClockNs,
        });
      }
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.provider-error-retry.arm-failed", { cause }),
    ),
  );

  const handleMetadataUpdated = Effect.fn("ProviderErrorRetryService.handleMetadataUpdated")(
    function* (thread: OrchestrationV2AppThread) {
      const recovery = thread.limitRecovery;
      if (
        thread.archivedAt !== null ||
        thread.deletedAt !== null ||
        thread.settledOverride === "settled" ||
        recovery == null ||
        recovery.source !== "provider_error" ||
        !recovery.autoResume
      ) {
        yield* cancelTimer(thread.id);
        return;
      }
      const resetMs = recovery.resetAt === null ? Number.NaN : Date.parse(recovery.resetAt);
      if (!Number.isFinite(resetMs)) {
        yield* cancelTimer(thread.id);
        return;
      }
      const existing = scheduled.get(thread.id);
      if (
        existing !== undefined &&
        existing.runId === recovery.runId &&
        existing.requestId === recovery.requestId
      ) {
        return;
      }
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      const remainingMs = resetMs - nowMs;
      if (remainingMs <= 0) {
        yield* scheduleTimer({
          threadId: thread.id,
          runId: recovery.runId,
          requestId: recovery.requestId,
          delayMicros: 0,
        });
        return;
      }
      yield* scheduleTimer({
        threadId: thread.id,
        runId: recovery.runId,
        requestId: recovery.requestId,
        delayMicros: Math.round(remainingMs * 1000),
      });
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.provider-error-retry.metadata-failed", { cause }),
    ),
  );

  const disarmStaleRecovery = Effect.fn("ProviderErrorRetryService.disarmStaleRecovery")(
    function* (thread: OrchestrationV2AppThread) {
      const recovery = thread.limitRecovery;
      if (recovery == null || recovery.source !== "provider_error") return;
      yield* threads.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make(
          `provider-error-expire:${thread.id}:${recovery.runId}:${recovery.requestId ?? "legacy"}`,
        ),
        threadId: thread.id,
        limitRecovery: null,
      });
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.provider-error-retry.disarm-failed", { cause }),
    ),
  );

  const restoreArmedRetries = Effect.fn("ProviderErrorRetryService.restoreArmedRetries")(
    function* () {
      const armedThreads = yield* projections.getArmedProviderErrorRecoveryThreads();
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      for (const thread of armedThreads) {
        const recovery = thread.limitRecovery;
        if (recovery == null || recovery.source !== "provider_error" || !recovery.autoResume) {
          continue;
        }
        const resetMs = recovery.resetAt === null ? Number.NaN : Date.parse(recovery.resetAt);
        const eligible = yield* isEligibleFailedRun(thread.id, recovery.runId);
        if (
          eligible === null ||
          !Number.isFinite(resetMs) ||
          nowMs - resetMs > PROVIDER_ERROR_RETRY_MAX_OVERDUE_MS
        ) {
          yield* disarmStaleRecovery(thread);
          continue;
        }
        const remainingMicros = Math.max(0, Math.round((resetMs - nowMs) * 1000));
        yield* scheduleTimer({
          threadId: thread.id,
          runId: recovery.runId,
          requestId: recovery.requestId,
          delayMicros: remainingMicros,
        });
      }
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("orchestration-v2.provider-error-retry.restore-failed", { cause }),
    ),
  );

  const handleEvent = (event: OrchestrationV2DomainEvent) => {
    switch (event.type) {
      case "run.updated":
        return event.payload.status === "failed" ? handleFailedRun(event.payload) : Effect.void;
      case "run.created":
      case "thread.archived":
      case "thread.settled":
      case "thread.deleted":
        return cancelTimer(event.threadId);
      case "thread.metadata-updated":
        return handleMetadataUpdated(event.payload);
      case "runtime-request.updated":
        return event.payload.status === "pending" ? cancelTimer(event.threadId) : Effect.void;
      default:
        return Effect.void;
    }
  };

  yield* forkParked(
    Stream.runForEach(orchestrator.streamReactorEvents("withTurnItems"), handleEvent),
  );
  yield* forkParked(restoreArmedRetries());
});

export const layerWithOptions = (options: ProviderErrorRetryServiceOptions = {}) =>
  Layer.effectDiscard(make(options));

export const layer = layerWithOptions();
