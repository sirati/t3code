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

import * as McpAppModelContext from "../mcpApps/McpAppModelContext.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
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
    const resetIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 6 * 3_600_000));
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
      const sixHoursIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 6 * 3_600_000));
      const twoHoursIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 2 * 3_600_000));
      const fourHoursIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 4 * 3_600_000));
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
            resetAt: sixHoursIso,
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
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, sixHoursIso);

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
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, sixHoursIso);

        // Fresh snapshot where every routing account is spent tightens resetAt to the earliest pool recovery.
        const t2Iso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 4_000));
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: t2Iso,
            accounts: [
              {
                id: "acct-a.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 100, resetsAt: twoHoursIso }],
              },
              {
                id: "acct-b.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 100, resetsAt: fourHoursIso }],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, twoHoursIso);

        // Fresh snapshot showing one routing account has room lifts the hold and wakes the parked delegate early.
        const t3Iso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 6_000));
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: t3Iso,
            accounts: [
              {
                id: "acct-a.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 100, resetsAt: twoHoursIso }],
              },
              {
                id: "acct-b.json",
                models: ["gpt-6.3-astra"],
                windows: [{ id: "secondary", usedPercent: 15, resetsAt: fourHoursIso }],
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
          resetAt: sixHoursIso,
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
                windows: [{ id: "secondary", usedPercent: 100, resetsAt: twoHoursIso }],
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
                windows: [{ id: "secondary", usedPercent: 25, resetsAt: twoHoursIso }],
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
    const resetIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 600_000));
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
      yield* TestClock.adjust(Duration.millis(600_001));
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
