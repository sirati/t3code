import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CheckpointScopeId,
  CommandId,
  MessageId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { applyUsageLimitsUpdate } from "@t3tools/provider-core/server/usageLimits";
import { VcsProcessExitError } from "@t3tools/contracts/vcs";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as SqlError from "effect/sql/SqlError";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as McpAppModelContext from "../mcpApps/McpAppModelContext.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as CheckpointRollbackService from "./CheckpointRollbackService.ts";
import * as CheckpointService from "./CheckpointService.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderTurnControlService from "./ProviderTurnControlService.ts";
import * as ProviderTurnStartService from "./ProviderTurnStartService.ts";
import * as RunFinalizationService from "./RunFinalizationService.ts";
import * as RuntimeRequestService from "./RuntimeRequestService.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import { makePersistenceLayers } from "../../testkit/PersistenceLayers.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const threadId = ThreadId.make("thread:effect-worker-restart");
const providerThreadId = ProviderThreadId.make("provider-thread:effect-worker-restart");
const runId = RunId.make("run:effect-worker-restart");
const { layerAll: layerPersistence } = makePersistenceLayers();

function makeExecutorLayer(input: {
  readonly continueAfterRestart?: boolean;
  readonly rollback?: CheckpointRollbackService.CheckpointRollbackServiceV2Shape["execute"];
  readonly steer?: ProviderTurnControlService.ProviderTurnControlServiceV2Shape["steer"];
  readonly decorateThreads: (
    threads: ThreadManagementService.ThreadManagementService["Service"],
  ) => ThreadManagementService.ThreadManagementService["Service"];
}) {
  const layerDatabase = SqlitePersistence.layerMemory;
  const baseRuntime = ProviderReplayHarness.layerWithRegistry(
    { name: "effect-worker-executor" },
    ProviderAdapterRegistry.layerFromAdapters([]),
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
      settings:
        input.continueAfterRestart === true ? { continueThreadsAfterServerUpdate: true } : {},
    },
  );
  const decoratedThreads = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      return ThreadManagementService.ThreadManagementService.of(input.decorateThreads(threads));
    }),
  ).pipe(Layer.provide(baseRuntime));
  const overrides = Layer.mergeAll(
    decoratedThreads,
    ServerSettings.layerTest(
      input.continueAfterRestart === true ? { continueThreadsAfterServerUpdate: true } : {},
    ),
    Layer.effect(
      ProviderTurnControlService.ProviderTurnControlServiceV2,
      Effect.map(ProviderTurnControlService.ProviderTurnControlServiceV2, (control) => ({
        ...control,
        ...(input.steer === undefined ? {} : { steer: input.steer }),
      })),
    ).pipe(
      Layer.provide(ProviderTurnControlService.layer),
      Layer.provide(McpAppModelContext.layer.pipe(Layer.provide(layerDatabase))),
      Layer.provide(baseRuntime),
      Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-effect-worker-" })),
      Layer.provide(NodeServices.layer),
    ),
    Layer.succeed(
      ProviderTurnStartService.ProviderTurnStartServiceV2,
      ProviderTurnStartService.ProviderTurnStartServiceV2.of({
        failStartingRun: () => Effect.void,
        start: () => Effect.void,
      }),
    ),
    Layer.succeed(
      RunFinalizationService.RunFinalizationService,
      RunFinalizationService.RunFinalizationService.of({ finalize: () => Effect.void }),
    ),
    Layer.succeed(
      RuntimeRequestService.RuntimeRequestServiceV2,
      RuntimeRequestService.RuntimeRequestServiceV2.of({ respond: () => Effect.void }),
    ),
    Layer.succeed(
      CheckpointRollbackService.CheckpointRollbackServiceV2,
      CheckpointRollbackService.CheckpointRollbackServiceV2.of({
        execute: input.rollback ?? (() => Effect.void),
      }),
    ),
  );
  return Layer.fresh(EffectWorker.layerExecutor).pipe(
    Layer.provide(Layer.merge(baseRuntime, overrides)),
  );
}

it.effect(
  "a weekly Codex limit ends queued and retried starts until a newer matching turn succeeds",
  () =>
    Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      const instanceId = ProviderInstanceId.make("codex");
      const model = "gpt-test";
      const slot = { capacity: 1, release: Effect.void };
      const acquire = (id: string) =>
        launches.acquire(instanceId, threadId, RunAttemptId.make(id), slot, model);
      const granted = yield* acquire("granted");
      const parked = yield* Deferred.make<void>();
      const waiting = yield* launches
        .acquire(
          instanceId,
          threadId,
          RunAttemptId.make("queued"),
          {
            ...slot,
            release: Deferred.succeed(parked, undefined),
          },
          model,
        )
        .pipe(Effect.flip, Effect.forkScoped);
      yield* Deferred.await(parked);
      assert.isUndefined(waiting.pollUnsafe());
      const updatedAt = yield* DateTime.now;
      const resetAt = DateTime.formatIso(DateTime.add(updatedAt, { days: 7 }));
      const failed = {
        id: TurnItemId.make("weekly"),
        providerThreadId,
        startedAt: updatedAt,
        status: "failed",
        updatedAt,
        failure: {
          class: "usage_limit",
          code: null,
          message: "Limit reached",
          retryable: null,
          resetAt,
        },
      } as const;
      yield* launches.observe(instanceId, failed, { model, timedRetries: new Map() });
      yield* TestClock.adjust(1);
      assert.deepInclude(yield* Fiber.join(waiting), { _tag: "DelegateQuotaExceeded", resetAt });
      assert.isFalse(yield* granted.valid);
      assert.deepInclude(yield* Effect.flip(granted.retry), {
        _tag: "DelegateQuotaExceeded",
        resetAt,
      });
      const foreground = RunAttemptId.make("foreground");
      const current = {
        instanceId,
        model,
        startedAt: yield* DateTime.now,
        isUsageLoginCurrent: () => true,
      };
      yield* launches.finish(foreground, false, current);
      yield* launches.finish(foreground, true, { ...current, startedAt: updatedAt });
      yield* launches.finish(foreground, true, { ...current, model: "another" });
      yield* launches.finish(foreground, true, { ...current, isUsageLoginCurrent: () => false });
      assert.deepInclude(yield* Effect.flip(acquire("stale-session")), { resetAt });
      // The older foreground request cannot disprove a newer refusal, even one
      // with a rounded-down or missing reset.
      const rounded = DateTime.formatIso(DateTime.add(updatedAt, { days: 7, seconds: -2 }));
      for (const reported of [rounded, null]) {
        yield* TestClock.adjust(1);
        const startedAt = yield* DateTime.now;
        yield* TestClock.adjust(1);
        yield* launches.observe(
          instanceId,
          {
            ...failed,
            updatedAt: yield* DateTime.now,
            failure: { ...failed.failure, resetAt: reported },
          },
          { model, timedRetries: new Map() },
        );
        yield* launches.finish(foreground, true, { ...current, startedAt });
        assert.deepInclude(yield* Effect.flip(acquire("still-limited")), { resetAt });
      }
      // An undated refusal also starts the brief retry backoff.
      yield* TestClock.adjust("2 seconds");
      yield* launches.finish(foreground, true, { ...current, startedAt: yield* DateTime.now });
      const resumed = yield* acquire("resumed");
      assert.isTrue(yield* resumed.valid);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        DelegateLaunches.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty)),
      ),
    ),
);

it.effect("only the exhausted model fails fast and short account holds still expire", () =>
  Effect.gen(function* () {
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const instance = ProviderInstanceId.make("claude");
    const slot = { capacity: 1, release: Effect.void };
    const updatedAt = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(updatedAt, { days: 1 }));
    const short = DateTime.formatIso(DateTime.add(updatedAt, { minutes: 1 }));
    yield* launches.observe(
      instance,
      {
        id: TurnItemId.make("model-limit"),
        providerThreadId,
        startedAt: updatedAt,
        status: "failed",
        updatedAt,
        failure: {
          class: "usage_limit",
          code: null,
          message: "Limit reached",
          retryable: null,
          resetAt,
        },
      },
      {
        timedRetries: new Map(),
        modelCooldown: { model: "limited", resetAt, accountResetAt: short },
      },
    );
    const acquire = (model: string) =>
      launches.acquire(instance, threadId, RunAttemptId.make(model), slot, model);
    assert.deepInclude(yield* Effect.flip(acquire("limited")), { resetAt });
    const other = yield* acquire("other").pipe(
      Effect.flatMap((grant) => grant.valid),
      Effect.scoped,
      Effect.forkScoped,
    );
    yield* TestClock.adjust("59 seconds");
    assert.isUndefined(other.pollUnsafe());
    yield* TestClock.adjust("1 second");
    assert.isTrue(yield* Fiber.join(other));
  }).pipe(
    Effect.scoped,
    Effect.provide(DelegateLaunches.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty))),
  ),
);

it.effect(
  "a 429 delays only that provider and retries rotate parents at the configured capacity",
  () =>
    Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      const instance = ProviderInstanceId.make("codex");
      const context = { timedRetries: new Map<string, number>() };
      const limit = {
        id: TurnItemId.make("retry"),
        providerThreadId,
        startedAt: yield* DateTime.now,
        failure: {
          class: "transport_error",
          code: "responseStreamDisconnected",
          message: "exceeded retry limit, last status: 429 Too Many Requests",
          retryable: true,
        },
        retry: { attempt: 1, maxAttempts: null, retryDelayMs: 10_000 },
      } as const;
      yield* launches.observe(
        instance,
        {
          ...limit,
          status: "running",
          updatedAt: yield* DateTime.now,
        },
        context,
      );
      const slot = { capacity: 1, release: Effect.void };
      const started: number[] = [];
      const first = yield* Deferred.make<void>();
      const batch = yield* Effect.forEach(
        [threadId, threadId, ThreadId.make("other-parent")],
        (parent, index) =>
          Effect.gen(function* () {
            const attempt = RunAttemptId.make(String(index));
            const { valid } = yield* launches.acquire(instance, parent, attempt, slot);
            assert.isTrue(yield* valid);
            started.push(index);
            if (index === 0) yield* Deferred.await(first);
            yield* launches.finish(attempt, true);
          }).pipe(Effect.scoped),
        { concurrency: "unbounded" },
      ).pipe(Effect.forkScoped);
      yield* TestClock.adjust(9_999);
      // A failed continuation emits both a failed retry item and the turn terminal.
      const failed = { ...limit, status: "failed", updatedAt: yield* DateTime.now } as const;
      yield* launches.observe(instance, failed, context);
      yield* launches.observe(
        instance,
        { ...failed, id: TurnItemId.make("continuation") },
        context,
      );
      const independent = yield* launches
        .acquire(ProviderInstanceId.make("other"), threadId, RunAttemptId.make("other"), slot)
        .pipe(
          Effect.flatMap((admission) => admission.valid),
          Effect.scoped,
        );
      assert.isTrue(independent);
      assert.deepEqual(started, []);
      yield* TestClock.adjust(1);
      assert.deepEqual(started, [0]);
      yield* TestClock.adjust("65 seconds");
      assert.deepEqual(started, [0]);
      yield* Deferred.succeed(first, undefined);
      yield* TestClock.adjust(1);
      assert.deepEqual(started, [0, 2]);
      yield* TestClock.adjust("1 second");
      yield* Fiber.join(batch);
      assert.deepEqual(started, [0, 2, 1]);
    }).pipe(
      Effect.provide(
        DelegateLaunches.layer.pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty)),
      ),
    ),
);

const PROXIED_HUB_ORIGIN = "http://127.0.0.1:8317";
const PROXIED_CODEX_ID = ProviderInstanceId.make("codex");
const CODEX_DRIVER = ProviderDriverKind.make("codex");

function makeProxiedCodexProvider(checkedAt: string): ServerProvider {
  return {
    instanceId: PROXIED_CODEX_ID,
    driver: CODEX_DRIVER,
    enabled: true,
    installed: true,
    version: "0.90.0",
    status: "ready",
    auth: {
      status: "authenticated",
      type: "apiKey",
      endpoint: PROXIED_HUB_ORIGIN,
    },
    checkedAt,
    models: [
      { slug: "gpt-6.3-astra", name: "GPT-6.3 Astra", isCustom: false, capabilities: null },
      { slug: "gpt-6.2-sol", name: "GPT-6.2 Sol", isCustom: false, capabilities: null },
    ],
    slashCommands: [],
    skills: [],
    usageLimits: {
      checkedAt,
      unavailable: { reason: "unsupported" },
      windows: [],
    },
  };
}

function makeProxiedCodexLayer(input: {
  readonly provider: ServerProvider;
  readonly awaitingFirstCheck?: boolean;
  readonly usageLimitSources?: UsageLimitSources.UsageLimitSources["Service"];
}) {
  const instance = {
    instanceId: input.provider.instanceId,
    driverKind: input.provider.driver,
    continuationIdentity: {
      driverKind: input.provider.driver,
      continuationKey: `codex:${input.provider.instanceId}`,
    },
    displayName: "Codex Proxied",
    enabled: true,
    snapshot: {
      getSnapshot: Effect.succeed(input.provider),
      isAwaitingFirstCheck: Effect.succeed(input.awaitingFirstCheck ?? false),
    } as unknown as ProviderInstance["snapshot"],
    orchestrationAdapter: {} as ProviderInstance["orchestrationAdapter"],
    textGeneration: {} as ProviderInstance["textGeneration"],
  } satisfies ProviderInstance;
  const baseDeps = Layer.mergeAll(
    Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
      getInstance: (id) => Effect.succeed(id === instance.instanceId ? instance : undefined),
      listInstances: Effect.succeed([instance]),
      listUnavailable: Effect.succeed([]),
      streamChanges: Stream.empty,
      subscribeChanges: Effect.never,
    }),
    ProviderRegistryMock.layer([input.provider]),
    ...(input.usageLimitSources
      ? [Layer.succeed(UsageLimitSources.UsageLimitSources, input.usageLimitSources)]
      : []),
  );
  return DelegateLaunches.layer.pipe(Layer.provide(baseDeps));
}

function makeUsageLimitFailure(input: {
  readonly id: string;
  readonly resetAt: string | null;
  readonly updatedAt: DateTime.Utc;
}) {
  return {
    id: TurnItemId.make(input.id),
    providerThreadId,
    startedAt: input.updatedAt,
    status: "failed" as const,
    failure: {
      class: "usage_limit" as const,
      code: "usageLimitExceeded",
      message: "Usage limit exceeded",
      retryable: false,
      ...(input.resetAt === null ? {} : { resetAt: input.resetAt }),
    },
    updatedAt: input.updatedAt,
  };
}

function makeHubSnapshot(input: {
  readonly checkedAt: string;
  readonly accounts: ReadonlyArray<{
    readonly id: string;
    readonly models?: ReadonlyArray<string>;
    readonly unavailable?: { readonly reason: "probeFailed" | "unsupported" };
    readonly windows: ReadonlyArray<{
      readonly id: string;
      readonly usedPercent: number;
      readonly resetsAt?: string;
    }>;
  }>;
}): UsageLimitSourceSnapshot {
  return {
    id: UsageLimitSourceId.make("cliproxy-local"),
    kind: "cliproxy",
    label: "CLIProxy",
    origin: PROXIED_HUB_ORIGIN,
    endpoint: PROXIED_HUB_ORIGIN,
    checkedAt: input.checkedAt,
    accounts: input.accounts.map((account) => ({
      id: account.id,
      driver: CODEX_DRIVER,
      ...(account.models === undefined ? {} : { models: account.models }),
      usageLimits: {
        checkedAt: input.checkedAt,
        ...(account.unavailable === undefined ? {} : { unavailable: account.unavailable }),
        windows: account.windows.map((window) => ({
          id: window.id,
          kind: "weekly" as const,
          label: "Weekly",
          usedPercent: window.usedPercent,
          ...(window.resetsAt === undefined ? {} : { resetsAt: window.resetsAt }),
        })),
      },
    })),
  };
}

it.effect("scopes proxied usage_limit holds per model for live failures and startup restores", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-12-28T00:00:00.000Z");
    yield* TestClock.setTime(startMs);
    const startIso = DateTime.formatIso(DateTime.makeUnsafe(startMs));
    const resetIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 4 * 60_000));
    const provider = makeProxiedCodexProvider(startIso);

    // Live failure with resetAt (and modelCooldown: undefined) blocks only the limited model.
    yield* Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      yield* launches.observe(
        PROXIED_CODEX_ID,
        makeUsageLimitFailure({
          id: "astra-limit",
          resetAt: resetIso,
          updatedAt: DateTime.makeUnsafe(startMs),
        }),
        {
          timedRetries: new Map(),
          model: "gpt-6.3-astra",
        },
      );
      assert.deepEqual(yield* launches.quotaBlocks, [[PROXIED_CODEX_ID, "gpt-6.3-astra"]]);

      const astraParked = yield* Deferred.make<void>();
      const astraAttempt = RunAttemptId.make("attempt:astra");
      const astraFiber = yield* launches
        .acquire(
          PROXIED_CODEX_ID,
          threadId,
          astraAttempt,
          { capacity: 2, release: Deferred.succeed(astraParked, undefined) },
          "gpt-6.3-astra",
        )
        .pipe(
          Effect.flatMap((admission) => admission.valid),
          Effect.scoped,
          Effect.forkScoped,
        );
      yield* Deferred.await(astraParked);

      const hold = yield* launches.activeQuotaHoldForAttempt(astraAttempt);
      assert.deepEqual(hold, {
        instanceId: PROXIED_CODEX_ID,
        model: "gpt-6.3-astra",
        resetAt: resetIso,
        scope: "model",
        parkedAtMs: startMs,
      });

      // Other models on the same proxied instance launch immediately without waiting 6 hours.
      for (const healthyModel of ["gpt-6.2-sol", "gpt-6-luna"]) {
        const attempt = RunAttemptId.make(`attempt:${healthyModel}`);
        const ok = yield* launches
          .acquire(
            PROXIED_CODEX_ID,
            ThreadId.make(`parent:${healthyModel}`),
            attempt,
            { capacity: 2, release: Effect.void },
            healthyModel,
          )
          .pipe(
            Effect.flatMap((admission) =>
              admission.valid.pipe(Effect.tap(() => launches.finish(attempt, true))),
            ),
            Effect.scoped,
          );
        assert.isTrue(ok);
      }

      // The limited model stays parked until resetAt.
      assert.isNotNull(yield* launches.activeQuotaHoldForAttempt(astraAttempt));
      yield* Fiber.interrupt(astraFiber);
    }).pipe(Effect.provide(makeProxiedCodexLayer({ provider })), Effect.scoped);

    // Startup restore preserves per-model scoping during the startup probe window.
    yield* Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      yield* launches.observe(PROXIED_CODEX_ID, {
        resetAt: resetIso,
        model: "gpt-6.3-astra",
        updatedAt: DateTime.makeUnsafe(startMs - 60_000),
      });
      assert.deepEqual(yield* launches.quotaBlocks, [[PROXIED_CODEX_ID, "gpt-6.3-astra"]]);

      const solOk = yield* launches
        .acquire(
          PROXIED_CODEX_ID,
          threadId,
          RunAttemptId.make("attempt:restore-sol"),
          { capacity: 2, release: Effect.void },
          "gpt-6.2-sol",
        )
        .pipe(
          Effect.flatMap((admission) => admission.valid),
          Effect.scoped,
        );
      assert.isTrue(solOk);
    }).pipe(
      Effect.provide(makeProxiedCodexLayer({ provider, awaitingFirstCheck: true })),
      Effect.scoped,
    );
  }),
);

it.effect(
  "reconciles proxied model holds against UsageLimitSources and ignores stale or unreadable hub snapshots",
  () =>
    Effect.gen(function* () {
      const startMs = Date.parse("2026-12-28T01:00:00.000Z");
      yield* TestClock.setTime(startMs);
      const startIso = DateTime.formatIso(DateTime.makeUnsafe(startMs));
      const fourMinIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 4 * 60_000));
      const twoMinIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 2 * 60_000));
      const threeMinIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 3 * 60_000));
      const provider = makeProxiedCodexProvider(startIso);

      const stateRef = yield* Ref.make<ReadonlyArray<UsageLimitSourceSnapshot>>([]);
      const pubsub = yield* PubSub.unbounded<ReadonlyArray<UsageLimitSourceSnapshot>>();
      const publishHub = (snapshots: ReadonlyArray<UsageLimitSourceSnapshot>) =>
        Ref.set(stateRef, snapshots).pipe(Effect.andThen(PubSub.publish(pubsub, snapshots)));
      const usageLimitSources = UsageLimitSources.UsageLimitSources.of({
        current: Ref.get(stateRef),
        streamChanges: Stream.fromPubSub(pubsub),
        refresh: Effect.void,
        refreshFresh: Effect.void,
        consumeResetCredit: () => Effect.die("unused"),
      });

      yield* Effect.gen(function* () {
        const launches = yield* DelegateLaunches.DelegateLaunches;
        yield* launches.observe(
          PROXIED_CODEX_ID,
          makeUsageLimitFailure({
            id: "hub-astra-limit",
            resetAt: fourMinIso,
            updatedAt: DateTime.makeUnsafe(startMs),
          }),
          { timedRetries: new Map(), model: "gpt-6.3-astra" },
        );

        const parked = yield* Deferred.make<void>();
        const attemptId = RunAttemptId.make("attempt:hub-astra");
        const parkedFiber = yield* launches
          .acquire(
            PROXIED_CODEX_ID,
            threadId,
            attemptId,
            { capacity: 2, release: Deferred.succeed(parked, undefined) },
            "gpt-6.3-astra",
          )
          .pipe(
            Effect.flatMap((admission) => admission.valid),
            Effect.scoped,
            Effect.forkScoped,
          );
        yield* Deferred.await(parked);

        // Stale snapshot (checkedAt <= hold.at) must not lift the hold.
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: startIso,
            accounts: [
              {
                id: "healthy.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 10 }],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, fourMinIso);

        // Unreadable account snapshot after hold.at must not lift the hold.
        const t1Iso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 2_000));
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: t1Iso,
            accounts: [
              {
                id: "healthy.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 10 }],
              },
              {
                id: "unreadable.json",
                models: ["gpt-6.3-astra"],
                unavailable: { reason: "probeFailed" },
                windows: [],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, fourMinIso);

        // Fresh snapshot where every routing account is spent tightens resetAt to the earliest pool recovery.
        const t2Iso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 4_000));
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: t2Iso,
            accounts: [
              {
                id: "acct-a.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 100, resetsAt: twoMinIso }],
              },
              {
                id: "acct-b.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 100, resetsAt: threeMinIso }],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, twoMinIso);

        // Fresh snapshot showing one routing account has room lifts the hold and wakes the parked delegate early.
        const t3Iso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 6_000));
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: t3Iso,
            accounts: [
              {
                id: "acct-a.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 100, resetsAt: twoMinIso }],
              },
              {
                id: "acct-b.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 15, resetsAt: threeMinIso }],
              },
            ],
          }),
        ]);
        assert.isTrue(yield* Fiber.join(parkedFiber));
        assert.isNull(yield* launches.activeQuotaHoldForAttempt(attemptId));
      }).pipe(
        Effect.provide(makeProxiedCodexLayer({ provider, usageLimitSources })),
        Effect.scoped,
      );

      // Restored candidate hold promotes on fresh exhausted hub data and clears once room opens.
      yield* Ref.set(stateRef, []);
      yield* Effect.gen(function* () {
        const launches = yield* DelegateLaunches.DelegateLaunches;
        const restoreBase = startMs + 10_000;
        yield* TestClock.setTime(restoreBase);
        yield* launches.observe(PROXIED_CODEX_ID, {
          resetAt: fourMinIso,
          model: "gpt-6.3-astra",
          updatedAt: DateTime.makeUnsafe(restoreBase - 5_000),
        });
        // Before hub confirms, candidate has not blocked anything.
        assert.deepEqual(yield* launches.quotaBlocks, []);

        yield* publishHub([
          makeHubSnapshot({
            checkedAt: DateTime.formatIso(DateTime.makeUnsafe(restoreBase + 1_000)),
            accounts: [
              {
                id: "acct-a.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 100, resetsAt: twoMinIso }],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.deepEqual(yield* launches.quotaBlocks, [[PROXIED_CODEX_ID, "gpt-6.3-astra"]]);

        yield* publishHub([
          makeHubSnapshot({
            checkedAt: DateTime.formatIso(DateTime.makeUnsafe(restoreBase + 3_000)),
            accounts: [
              {
                id: "acct-a.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 25, resetsAt: twoMinIso }],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.deepEqual(yield* launches.quotaBlocks, []);
      }).pipe(
        Effect.provide(
          makeProxiedCodexLayer({ provider, awaitingFirstCheck: false, usageLimitSources }),
        ),
        Effect.scoped,
      );
    }),
);

it.effect("expires model holds past resetAt and exposes unlisted string model blocks", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-12-28T02:00:00.000Z");
    yield* TestClock.setTime(startMs);
    const startIso = DateTime.formatIso(DateTime.makeUnsafe(startMs));
    const resetIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 240_000));
    const provider = makeProxiedCodexProvider(startIso);

    yield* Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      const customModel = "gpt-6.3-astra-custom";
      yield* launches.observe(
        PROXIED_CODEX_ID,
        makeUsageLimitFailure({
          id: "custom-model-limit",
          resetAt: resetIso,
          updatedAt: DateTime.makeUnsafe(startMs),
        }),
        { timedRetries: new Map(), model: customModel },
      );

      assert.deepEqual(yield* launches.quotaBlocks, [[PROXIED_CODEX_ID, customModel]]);

      const parked = yield* Deferred.make<void>();
      const attemptId = RunAttemptId.make("attempt:custom-expiry");
      const fiber = yield* launches
        .acquire(
          PROXIED_CODEX_ID,
          threadId,
          attemptId,
          { capacity: 2, release: Deferred.succeed(parked, undefined) },
          customModel,
        )
        .pipe(
          Effect.flatMap((admission) => admission.valid),
          Effect.scoped,
          Effect.forkScoped,
        );
      yield* Deferred.await(parked);
      assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, resetIso);

      // Advancing past resetAt immediately clears quotaBlocks and unblocks valid/acquire.
      yield* TestClock.adjust(Duration.millis(240_001));
      assert.deepEqual(yield* launches.quotaBlocks, []);
      assert.isNull(yield* launches.activeQuotaHoldForAttempt(attemptId));
      assert.isTrue(yield* Fiber.join(fiber));
    }).pipe(Effect.provide(makeProxiedCodexLayer({ provider })), Effect.scoped);
  }),
);

const lockedIndexMessage =
  "Git's index is locked. Wait for other Git operations to finish, then try again.";
const rollbackCheckpointId = CheckpointId.make("checkpoint:effect-worker-rollback");
const rollbackScopeId = CheckpointScopeId.make("checkpoint-scope:effect-worker-rollback");

it.effect("reports a rollback blocked by a held Git index lock only after the last attempt", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const timestamp = DateTime.formatIso(now);
    const failures = yield* Ref.make<ReadonlyArray<string>>([]);
    const layer = makeExecutorLayer({
      rollback: () =>
        Effect.fail(
          new CheckpointRollbackService.CheckpointRollbackExecutionError({
            reason: "unexpected-failure",
            threadId,
            providerThreadId,
            checkpointId: rollbackCheckpointId,
            cause: new CheckpointService.CheckpointRestoreError({
              scopeId: rollbackScopeId,
              checkpointId: rollbackCheckpointId,
              cause: new VcsProcessExitError({
                operation: "GitVcsDriverCore.restoreCheckpoint",
                command: "git",
                cwd: "/private/repo",
                exitCode: 128,
                detail: lockedIndexMessage,
                failureKind: "command-failed",
              }),
            }),
          }),
        ),
      decorateThreads: (threads) => ({
        ...threads,
        dispatch: (command) =>
          Ref.update(failures, (current) =>
            command.type === "checkpoint.rollback.fail" ? [...current, command.message] : current,
          ).pipe(Effect.as({ sequence: 1, storedEvents: [] })),
      }),
    });
    yield* Effect.gen(function* () {
      const executor = yield* EffectWorker.OrchestrationEffectExecutorV2;
      const rollback: EffectOutbox.OrchestrationEffectV2 = {
        id: "effect:rollback:git-lock",
        commandId: CommandId.make("command:rollback:git-lock"),
        threadId,
        request: {
          type: "provider-thread.rollback",
          providerThreadId,
          checkpointId: rollbackCheckpointId,
          scopeId: rollbackScopeId,
          restoreFiles: true,
        },
        status: "running",
        attemptCount: 1,
        availableAt: timestamp,
        leaseOwner: "test-worker",
        createdAt: timestamp,
        updatedAt: timestamp,
        completedAt: null,
        lastError: null,
      };
      yield* Effect.flip(executor.execute(rollback, { willRetry: true }));
      assert.deepEqual(yield* Ref.get(failures), []);
      yield* Effect.flip(executor.execute(rollback, { willRetry: false }));
    }).pipe(Effect.provide(layer));
    assert.deepEqual(yield* Ref.get(failures), [lockedIndexMessage]);
  }),
);

it.effect("settles a delegated child once its restart continuation fails for good", () =>
  Effect.gen(function* () {
    const timestamp = DateTime.formatIso(yield* DateTime.now);
    const recovered = yield* Ref.make<ReadonlyArray<ThreadId>>([]);
    const layer = makeExecutorLayer({
      continueAfterRestart: true,
      decorateThreads: (threads) => ({
        ...threads,
        getThreadRecords: () => Effect.fail(new Error("provider instance removed") as never),
        recoverDelegatedTask: (childThreadId) =>
          Ref.update(recovered, (ids) => [...ids, childThreadId]),
      }),
    });
    const effect: EffectOutbox.OrchestrationEffectV2 = {
      id: `effect:restart-continuation:${runId}`,
      commandId: CommandId.make("command:restart-continuation-failure"),
      threadId,
      request: { type: "provider-runtime.continue", sourceRunId: runId },
      status: "running",
      attemptCount: 1,
      availableAt: timestamp,
      leaseOwner: "test-worker",
      createdAt: timestamp,
      updatedAt: timestamp,
      completedAt: null,
      lastError: null,
    };
    yield* Effect.gen(function* () {
      const executor = yield* EffectWorker.OrchestrationEffectExecutorV2;
      assert.isTrue(
        Exit.isFailure(yield* Effect.exit(executor.execute(effect, { willRetry: true }))),
      );
      assert.deepEqual(yield* Ref.get(recovered), []);
      assert.isTrue(
        Exit.isFailure(yield* Effect.exit(executor.execute(effect, { willRetry: false }))),
      );
      assert.deepEqual(yield* Ref.get(recovered), [threadId]);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("a steer never reads every run of the thread", () =>
  Effect.gen(function* () {
    const timestamp = DateTime.formatIso(yield* DateTime.now);
    const providerTurnId = ProviderTurnId.make("provider-turn:steer");
    const steer: EffectOutbox.OrchestrationEffectV2 = {
      id: "effect:steer",
      commandId: CommandId.make("command:steer"),
      threadId,
      request: {
        type: "provider-turn.steer",
        providerSessionId: ProviderSessionId.make("provider-session:steer"),
        providerThreadId,
        providerTurnId,
        messageId: MessageId.make("message:steer"),
      },
      status: "running",
      attemptCount: 1,
      availableAt: timestamp,
      leaseOwner: "test-worker",
      createdAt: timestamp,
      updatedAt: timestamp,
      completedAt: null,
      lastError: null,
    };
    const readsAfter = Effect.fnUntraced(function* (
      outcome: Effect.Effect<void, ProviderTurnControlService.ProviderTurnControlError>,
    ) {
      const reads = yield* Ref.make<ReadonlyArray<"every run" | "narrowed">>([]);
      yield* Effect.gen(function* () {
        const executor = yield* EffectWorker.OrchestrationEffectExecutorV2;
        yield* Effect.exit(executor.execute(steer, { willRetry: true }));
      }).pipe(
        Effect.provide(
          makeExecutorLayer({
            steer: () => outcome,
            decorateThreads: (threads) => ({
              ...threads,
              getThreadRecords: (id, fields, filter) =>
                Ref.update(reads, (current) => [
                  ...current,
                  fields.some((field) => field === "runs") &&
                  filter?.runForMessageId === undefined &&
                  filter?.runIds === undefined
                    ? ("every run" as const)
                    : ("narrowed" as const),
                ]).pipe(Effect.andThen(threads.getThreadRecords(id, fields, filter))),
            }),
          }),
        ),
      );
      return yield* Ref.get(reads);
    });

    const accepted = yield* readsAfter(Effect.void);
    const turnEnded = yield* readsAfter(
      Effect.fail(
        new ProviderTurnControlService.ProviderTurnControlError({
          threadId,
          operation: "steer",
          providerTurnId,
          turnCompleted: true,
        }),
      ),
    );
    assert.notInclude(accepted, "every run");
    assert.notInclude(turnEnded, "every run");
  }),
);

it.effect.each([
  ["locked", new SqlError.LockTimeoutError({ cause: null })],
  ["full", SqlError.classifySqliteError({ errcode: 13, errno: 13 })],
] as const)("keeps requeueing a failed claim while the database is %s", ([state, reason]) =>
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const effectId = "effect:worker-requeue-lock-timeout";
    const workerId = "worker-requeue-lock-timeout";
    yield* outbox.enqueue([
      {
        id: effectId,
        commandId: CommandId.make("command:worker-requeue-lock-timeout"),
        threadId,
        request: { type: "provider-runtime.continue", sourceRunId: runId },
      },
    ]);

    const lockedWrites = yield* Ref.make(3);
    const requeued = yield* Ref.make(false);
    const firstLockTimeout = yield* Deferred.make<void>();
    const layerOutbox = Layer.succeed(
      EffectOutbox.EffectOutboxV2,
      EffectOutbox.EffectOutboxV2.of({
        ...outbox,
        retry: (input) =>
          Effect.gen(function* () {
            if ((yield* Ref.getAndUpdate(lockedWrites, (count) => count - 1)) > 0) {
              yield* Deferred.succeed(firstLockTimeout, undefined);
              return yield* new EffectOutbox.EffectOutboxError({
                operation: "retry",
                effectId,
                cause: new SqlError.SqlError({ reason }),
              });
            }
            const result = yield* outbox.retry(input);
            yield* Ref.set(requeued, true);
            return result;
          }),
      }),
    );
    const layerExecutor = Layer.succeed(
      EffectWorker.OrchestrationEffectExecutorV2,
      EffectWorker.OrchestrationEffectExecutorV2.of({
        execute: () =>
          Effect.fail(
            new EffectWorker.OrchestrationEffectExecutionError({
              effectId,
              effectType: "provider-runtime.continue",
              cause: `simulated database is ${state}`,
            }),
          ),
      }),
    );
    const layerWorker = EffectWorker.layerWithOptions({ workerId }).pipe(
      Layer.provide(Layer.merge(layerOutbox, layerExecutor)),
    );

    const workerFiber = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
      Effect.flatMap((worker) => worker.runOnce()),
      Effect.provide(layerWorker),
      Effect.forkChild,
    );
    yield* Deferred.await(firstLockTimeout);
    yield* TestClock.adjust(Duration.millis(99));
    assert.isFalse(yield* Ref.get(requeued));
    yield* TestClock.adjust(Duration.seconds(1));
    yield* Effect.exit(Fiber.join(workerFiber));

    assert.isTrue(yield* Ref.get(requeued));
    const stored = yield* outbox.get(effectId);
    assert.isTrue(Option.isSome(stored));
    if (Option.isSome(stored)) {
      assert.equal(stored.value.status, "pending");
    }
  }).pipe(Effect.provide(Layer.fresh(layerPersistence))),
);

it.effect("arms cancellation before the durable pre-execution check", () =>
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const effectId = "effect:worker-cancellation-registration-race";
    const workerId = "worker-cancellation-registration-race";
    yield* outbox.enqueue([
      {
        id: effectId,
        commandId: CommandId.make("command:worker-cancellation-registration-race"),
        threadId: ThreadId.make("thread:worker-cancellation-registration-race"),
        request: { type: "terminal.cleanup" },
      },
    ]);

    const signal = yield* Deferred.make<void>();
    let cancellationArmed = false;
    const executionCount = yield* Ref.make(0);
    const settlementCount = yield* Ref.make(0);
    const layerOutbox = Layer.succeed(
      EffectOutbox.EffectOutboxV2,
      EffectOutbox.EffectOutboxV2.of({
        ...outbox,
        awaitCancellation: () => {
          cancellationArmed = true;
          return Deferred.await(signal);
        },
        get: (id) =>
          Effect.gen(function* () {
            if (id === effectId && cancellationArmed) {
              yield* Deferred.succeed(signal, undefined);
            }
            return yield* outbox.get(id);
          }),
        succeed: (input) =>
          outbox
            .succeed(input)
            .pipe(Effect.tap(() => Ref.update(settlementCount, (count) => count + 1))),
      }),
    );
    const layerExecutor = Layer.succeed(
      EffectWorker.OrchestrationEffectExecutorV2,
      EffectWorker.OrchestrationEffectExecutorV2.of({
        execute: () =>
          Effect.yieldNow.pipe(Effect.andThen(Ref.update(executionCount, (count) => count + 1))),
      }),
    );
    const layerWorker = EffectWorker.layerWithOptions({ workerId }).pipe(
      Layer.provide(Layer.merge(layerOutbox, layerExecutor)),
    );

    const exit = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
      Effect.flatMap((worker) => worker.runOnce()),
      Effect.provide(layerWorker),
      Effect.exit,
    );

    if (Exit.isFailure(exit)) {
      assert.fail(Cause.pretty(exit.cause));
    }
    assert.equal(yield* Ref.get(executionCount), 0);
    assert.equal(yield* Ref.get(settlementCount), 0);
  }).pipe(Effect.provide(Layer.fresh(layerPersistence))),
);

it.effect("terminalizes a process-bound claim when success settlement fails", () =>
  Effect.gen(function* () {
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const effectId = "effect:worker-process-bound-settlement-failure";
    const workerId = "worker-process-bound-settlement-failure";
    yield* outbox.enqueue([
      {
        id: effectId,
        commandId: CommandId.make("command:worker-process-bound-settlement-failure"),
        threadId: ThreadId.make("thread:worker-process-bound-settlement-failure"),
        request: {
          type: "provider-turn.start",
          runId: RunId.make("run:worker-process-bound-settlement-failure"),
        },
      },
    ]);

    const retries = yield* Ref.make(0);
    const executionCount = yield* Ref.make(0);
    const layerOutbox = Layer.succeed(
      EffectOutbox.EffectOutboxV2,
      EffectOutbox.EffectOutboxV2.of({
        ...outbox,
        succeed: () =>
          Effect.fail(
            new EffectOutbox.EffectOutboxError({
              operation: "succeed",
              effectId,
              cause: "simulated success settlement failure",
            }),
          ),
        retry: (input) =>
          outbox.retry(input).pipe(Effect.tap(() => Ref.update(retries, (count) => count + 1))),
      }),
    );
    const layerExecutor = Layer.succeed(
      EffectWorker.OrchestrationEffectExecutorV2,
      EffectWorker.OrchestrationEffectExecutorV2.of({
        execute: () => Ref.update(executionCount, (count) => count + 1),
      }),
    );
    const layerWorker = EffectWorker.layerWithOptions({ workerId }).pipe(
      Layer.provide(Layer.merge(layerOutbox, layerExecutor)),
    );

    const exit = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
      Effect.flatMap((worker) => worker.runOnce()),
      Effect.provide(layerWorker),
      Effect.exit,
    );

    assert.isTrue(Exit.isFailure(exit));
    assert.equal(yield* Ref.get(executionCount), 1);
    assert.equal(yield* Ref.get(retries), 0);
    const stored = yield* outbox.get(effectId);
    assert.isTrue(Option.isSome(stored));
    if (Option.isSome(stored)) {
      assert.equal(stored.value.status, "failed");
      assert.include(stored.value.lastError ?? "", "after execution started");
      assert.include(stored.value.lastError ?? "", "simulated success settlement failure");
    }
  }).pipe(Effect.provide(Layer.fresh(layerPersistence))),
);

it.effect("an endpoint without usage windows holds the refused model to its reset", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const checkedAt = DateTime.formatIso(now);
    const provider = (id: string, auth: ServerProvider["auth"]): ServerProvider => ({
      instanceId: ProviderInstanceId.make(id),
      driver: ProviderDriverKind.make("codex"),
      enabled: true,
      installed: true,
      version: null,
      status: "ready",
      auth,
      checkedAt,
      models: [],
      slashCommands: [],
      skills: [],
      usageLimits: { checkedAt, windows: [], unavailable: { reason: "unsupported" } },
    });
    const origin = "http://127.0.0.1:8317";
    const endpoint = provider("endpoint", { status: "unknown", endpoint: origin });
    const cooling = provider("cooling", { status: "unknown", endpoint: origin });
    const direct = provider("direct", { status: "authenticated", email: "user@example.test" });
    const layerReports = Layer.effect(
      ProviderRegistry.ProviderRegistry,
      Effect.map(ProviderRegistry.ProviderRegistry, (empty) =>
        ProviderRegistry.ProviderRegistry.of({
          ...empty,
          getProviders: Effect.succeed([endpoint, cooling, direct]),
        }),
      ),
    ).pipe(Layer.provide(ProviderRegistry.layerEmpty));
    yield* Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      const started: string[] = [];
      for (const [{ instanceId }, reset] of [
        [endpoint, { days: 3 }],
        [cooling, { minutes: 1 }],
        [direct, { days: 3 }],
      ] as const) {
        yield* launches.observe(
          instanceId,
          {
            id: TurnItemId.make(instanceId),
            providerThreadId,
            startedAt: now,
            updatedAt: now,
            status: "failed",
            failure: {
              class: "usage_limit",
              code: "usageLimitExceeded",
              message: "You've hit your usage limit.",
              retryable: false,
              resetAt: DateTime.formatIso(DateTime.add(now, reset)),
            },
          },
          { timedRetries: new Map(), model: "other" },
        );
        const acquire = (model: string) =>
          launches.acquire(
            instanceId,
            threadId,
            RunAttemptId.make(`${instanceId}:${model}`),
            { capacity: 4, release: Effect.void },
            model,
          );
        const admission = acquire("other");
        if (instanceId !== cooling.instanceId) {
          assert.deepInclude(yield* Effect.flip(admission), {
            _tag: "DelegateQuotaExceeded",
            resetAt: DateTime.formatIso(DateTime.add(now, reset)),
          });
          if (instanceId === direct.instanceId) continue;
        }
        yield* (instanceId === endpoint.instanceId ? acquire("unlimited") : admission).pipe(
          Effect.flatMap((grant) => grant.valid),
          Effect.scoped,
          Effect.flatMap((valid) => Effect.sync(() => valid && started.push(instanceId))),
          Effect.forkScoped,
        );
      }
      yield* TestClock.adjust(60_000 - 1);
      assert.deepEqual(started, ["endpoint"]);
      yield* TestClock.adjust(1);
      assert.deepEqual(started, ["endpoint", "cooling"]);

      // A success from before a second refusal cannot clear the route's original deadline.
      const startedAt = yield* DateTime.now;
      yield* TestClock.adjust(1);
      yield* launches.observe(
        endpoint.instanceId,
        {
          id: TurnItemId.make("undated"),
          providerThreadId,
          startedAt,
          updatedAt: yield* DateTime.now,
          status: "failed",
          failure: {
            class: "usage_limit",
            code: null,
            message: "Limit reached",
            retryable: false,
            resetAt: null,
          },
        },
        { timedRetries: new Map(), model: "other" },
      );
      yield* launches.finish(RunAttemptId.make("earlier"), true, {
        instanceId: endpoint.instanceId,
        model: "other",
        startedAt,
        isUsageLoginCurrent: () => true,
      });
      yield* TestClock.adjust("2 seconds");
      const attempt = launches.acquire(
        endpoint.instanceId,
        threadId,
        RunAttemptId.make("retry"),
        { capacity: 4, release: Effect.void },
        "other",
      );
      assert.deepInclude(yield* Effect.flip(attempt), {
        resetAt: DateTime.formatIso(DateTime.add(now, { days: 3 })),
      });
    }).pipe(
      Effect.provide(
        DelegateLaunches.layer.pipe(
          Layer.provide(Layer.merge(ProviderInstanceRegistry.layerEmpty, layerReports)),
        ),
      ),
    );
  }),
);

it.effect("a hub refill releases a held model before the reset it reported", () =>
  Effect.gen(function* () {
    const instanceId = ProviderInstanceId.make("codex-hub");
    const endpoint = "http://hub.test";
    const driver = ProviderDriverKind.make("codex");
    const provider: ServerProvider = {
      instanceId,
      driver,
      enabled: true,
      installed: true,
      version: null,
      status: "ready",
      auth: { status: "authenticated", type: "customEndpoint", endpoint },
      checkedAt: DateTime.formatIso(yield* DateTime.now),
      models: [],
      slashCommands: [],
      skills: [],
    };
    const hubChanges = yield* PubSub.unbounded<ReadonlyArray<UsageLimitSourceSnapshot>>();
    const hub = (usedPercent: number, resetsAt: DateTime.Utc, model = "gpt-a") =>
      Effect.gen(function* () {
        const checkedAt = DateTime.formatIso(yield* DateTime.now);
        yield* PubSub.publish(hubChanges, [
          {
            id: UsageLimitSourceId.make("hub"),
            kind: "cliproxy",
            label: "hub",
            origin: endpoint,
            checkedAt,
            accounts: [
              {
                id: "pooled",
                // A Codex-compatible hub can route this model to a Claude account.
                driver: ProviderDriverKind.make("claudeAgent"),
                models: [model],
                usageLimits: {
                  checkedAt,
                  windows: [
                    {
                      id: "seven_day",
                      kind: "weekly",
                      label: "Weekly",
                      usedPercent,
                      resetsAt: DateTime.formatIso(resetsAt),
                    },
                    {
                      id: "monthly_spend",
                      kind: "monthly",
                      label: "Extra usage",
                      usedPercent: 100,
                    },
                  ],
                },
              },
            ],
          },
        ]);
        yield* TestClock.adjust(1);
      });
    const layer = DelegateLaunches.layer.pipe(
      Layer.provide(
        Layer.merge(
          Layer.merge(
            ProviderInstanceRegistry.layerEmpty,
            Layer.effect(
              ProviderRegistry.ProviderRegistry,
              Effect.map(ProviderRegistry.ProviderRegistry, (empty) =>
                ProviderRegistry.ProviderRegistry.of({
                  ...empty,
                  getProviders: Effect.succeed([provider]),
                }),
              ),
            ).pipe(Layer.provide(ProviderRegistry.layerEmpty)),
          ),
          Layer.succeed(
            UsageLimitSources.UsageLimitSources,
            UsageLimitSources.UsageLimitSources.of({
              current: Effect.succeed([]),
              streamChanges: Stream.fromPubSub(hubChanges),
              refresh: Effect.void,
              refreshFresh: Effect.void,
              consumeResetCredit: () => Effect.die("unused"),
            }),
          ),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      const failedAt = yield* DateTime.now;
      const reset = DateTime.add(failedAt, { minutes: 3 });
      yield* launches.observe(
        instanceId,
        {
          id: TurnItemId.make("hub-usage-limit"),
          providerThreadId,
          startedAt: failedAt,
          updatedAt: failedAt,
          status: "failed",
          failure: {
            class: "usage_limit",
            code: "usageLimitExceeded",
            message: "You've hit your usage limit.",
            retryable: false,
            resetAt: DateTime.formatIso(reset),
          },
        },
        { timedRetries: new Map(), model: "gpt-a" },
      );
      yield* TestClock.adjust(1);
      const delegate = yield* launches
        .acquire(
          instanceId,
          threadId,
          RunAttemptId.make("hub-delegate"),
          { capacity: 1, release: Effect.void },
          "gpt-a",
        )
        .pipe(
          Effect.flatMap((admission) => admission.valid),
          Effect.scoped,
          Effect.forkScoped,
        );
      yield* hub(0, reset, "gpt-b");
      assert.isUndefined(delegate.pollUnsafe());
      const other = yield* launches
        .acquire(
          instanceId,
          threadId,
          RunAttemptId.make("other-route"),
          { capacity: 1, release: Effect.void },
          "gpt-b",
        )
        .pipe(
          Effect.flatMap((grant) => grant.valid),
          Effect.scoped,
          Effect.forkScoped,
        );
      yield* TestClock.adjust("2 seconds");
      assert.isTrue(yield* Fiber.join(other));
      yield* hub(100, reset);
      assert.isUndefined(delegate.pollUnsafe());
      yield* hub(0, reset);
      yield* TestClock.adjust("2 seconds");
      assert.isDefined(delegate.pollUnsafe());
      assert.isTrue(yield* Fiber.join(delegate));
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("a delegate rereads an old confirmed limit before it is refused", () =>
  Effect.gen(function* () {
    const instanceId = ProviderInstanceId.make("codex");
    const failedAt = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(failedAt, { days: 3 }));
    const window = (usedPercent: number) =>
      ({ id: "primary", kind: "weekly", label: "Weekly", usedPercent, resetsAt: resetAt }) as const;
    const snapshot = (usedPercent: number) =>
      Effect.map(DateTime.now, (now): ServerProvider => ({
        instanceId,
        driver: ProviderDriverKind.make("codex"),
        enabled: true,
        installed: true,
        version: null,
        status: "ready",
        auth: { status: "authenticated" },
        checkedAt: DateTime.formatIso(now),
        models: [],
        slashCommands: [],
        skills: [],
        usageLimits: { checkedAt: DateTime.formatIso(now), windows: [window(usedPercent)] },
      }));
    const current = yield* Ref.make(yield* snapshot(90));
    const changes = yield* PubSub.unbounded<ReadonlyArray<ServerProvider>>();
    const publish = (provider: ServerProvider) =>
      Ref.set(current, provider).pipe(
        Effect.andThen(PubSub.publish(changes, [provider])),
        Effect.andThen(TestClock.adjust(1)),
      );
    let used = 100;
    let reads = 0;
    const layer = DelegateLaunches.layer.pipe(
      Layer.provide(
        Layer.merge(
          ProviderInstanceRegistry.layerEmpty,
          Layer.effect(
            ProviderRegistry.ProviderRegistry,
            Effect.map(ProviderRegistry.ProviderRegistry, (empty) =>
              ProviderRegistry.ProviderRegistry.of({
                ...empty,
                getProviders: Effect.map(Ref.get(current), (provider) => [provider]),
                streamChanges: Stream.fromPubSub(changes),
                refreshUsageLimits: () =>
                  Effect.suspend(() => {
                    reads++;
                    return Effect.flatMap(snapshot(used), (provider) =>
                      Ref.set(current, provider).pipe(
                        Effect.andThen(PubSub.publish(changes, [provider])),
                      ),
                    );
                  }),
              }),
            ),
          ).pipe(Layer.provide(ProviderRegistry.layerEmpty)),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const launches = yield* DelegateLaunches.DelegateLaunches;
      yield* launches.observe(
        instanceId,
        {
          id: TurnItemId.make("weekly"),
          providerThreadId,
          startedAt: failedAt,
          updatedAt: failedAt,
          status: "failed",
          failure: {
            class: "usage_limit",
            code: null,
            message: "Limit reached",
            retryable: null,
            resetAt,
          },
        },
        { timedRetries: new Map(), model: "gpt-test" },
      );
      yield* TestClock.adjust(1);
      yield* publish(yield* snapshot(100));
      const acquire = (id: string) =>
        launches.acquire(
          instanceId,
          threadId,
          RunAttemptId.make(id),
          { capacity: 4, release: Effect.void },
          "gpt-test",
        );
      const refused = (id: string) =>
        Effect.map(Effect.flip(acquire(id)), (error) =>
          assert.deepInclude(error, { _tag: "DelegateQuotaExceeded", resetAt }),
        );
      yield* refused("fresh");
      assert.equal(reads, 0);

      // A limit that still stands costs one read for all the delegates that arrive.
      yield* TestClock.adjust("5 minutes");
      yield* Effect.all([refused("a"), refused("b")], { concurrency: "unbounded" });
      yield* refused("c");
      assert.equal(reads, 1);

      // A streamed refill asks for a full read sooner.
      used = 0;
      yield* TestClock.adjust("1 minute");
      const before = yield* Ref.get(current);
      yield* publish({
        ...before,
        usageLimits: applyUsageLimitsUpdate({
          previous: before.usageLimits,
          update: { windows: [window(0)] },
          checkedAt: DateTime.formatIso(yield* DateTime.now),
        })!,
      });
      const grant = yield* acquire("refilled");
      assert.isTrue(yield* grant.valid);
      assert.equal(reads, 2);
    }).pipe(Effect.scoped, Effect.provide(layer));
  }),
);
