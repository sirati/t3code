import { assert, it } from "@effect/vitest";
import {
  ProviderThreadId,
  RunAttemptId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";

const PROXIED_HUB_ORIGIN = "http://127.0.0.1:8317";
const threadId = ThreadId.make("thread:delegate-launches-hub");
const providerThreadId = ProviderThreadId.make("provider-thread:delegate-launches-hub");

function makeProxiedProvider(input: {
  readonly instanceId: ProviderInstanceId;
  readonly driver: ProviderDriverKind;
  readonly checkedAt: string;
  readonly models: ReadonlyArray<string>;
}): ServerProvider {
  return {
    instanceId: input.instanceId,
    driver: input.driver,
    enabled: true,
    installed: true,
    version: "1.0.0",
    status: "ready",
    auth: {
      status: "authenticated",
      type: "customEndpoint",
      endpoint: PROXIED_HUB_ORIGIN,
    },
    checkedAt: input.checkedAt,
    models: input.models.map((slug) => ({ slug, name: slug, isCustom: false, capabilities: null })),
    slashCommands: [],
    skills: [],
  };
}

function makeProxiedLayer(input: {
  readonly provider: ServerProvider;
  readonly usageLimitSources: UsageLimitSources.UsageLimitSources["Service"];
}) {
  const instance = {
    instanceId: input.provider.instanceId,
    driverKind: input.provider.driver,
    continuationIdentity: {
      driverKind: input.provider.driver,
      continuationKey: `${input.provider.driver}:${input.provider.instanceId}`,
    },
    displayName: "Proxied Provider",
    enabled: true,
    snapshot: {
      getSnapshot: Effect.succeed(input.provider),
      isAwaitingFirstCheck: Effect.succeed(false),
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
    Layer.succeed(UsageLimitSources.UsageLimitSources, input.usageLimitSources),
  );
  return DelegateLaunches.layer.pipe(Layer.provide(baseDeps));
}

function makeHubSnapshot(input: {
  readonly checkedAt: string;
  readonly accounts: ReadonlyArray<{
    readonly id: string;
    readonly driver: ProviderDriverKind;
    readonly models?: ReadonlyArray<string>;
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
      driver: account.driver,
      ...(account.models === undefined ? {} : { models: account.models }),
      usageLimits: {
        checkedAt: input.checkedAt,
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

function makeUsageLimitFailure(input: {
  readonly id: string;
  readonly resetAt: string;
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
      resetAt: input.resetAt,
    },
    updatedAt: input.updatedAt,
  };
}

it.effect(
  "keeps proxied model quota holds active when new hub accounts omit models, list incompatible models, or have unobserved windows",
  () =>
    Effect.gen(function* () {
      const startMs = Date.parse("2026-12-28T03:00:00.000Z");
      yield* TestClock.setTime(startMs);
      const startIso = DateTime.formatIso(DateTime.makeUnsafe(startMs));
      const sixHoursIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 6 * 3_600_000));
      const threeHoursIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 3 * 3_600_000));
      const pastResetIso = DateTime.formatIso(DateTime.makeUnsafe(startMs - 60_000));
      const agDriver = ProviderDriverKind.make("antigravity");
      const agInstanceId = ProviderInstanceId.make("antigravity-proxied");
      const provider = makeProxiedProvider({
        instanceId: agInstanceId,
        driver: agDriver,
        checkedAt: startIso,
        models: ["gemini-4-neon-high", "gemini-3-flash"],
      });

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
          agInstanceId,
          makeUsageLimitFailure({
            id: "neon-limit",
            resetAt: sixHoursIso,
            updatedAt: DateTime.makeUnsafe(startMs),
          }),
          { timedRetries: new Map(), model: "gemini-4-neon-high" },
        );

        const parked = yield* Deferred.make<void>();
        const attemptId = RunAttemptId.make("attempt:neon-hold");
        const parkedFiber = yield* launches
          .acquire(
            agInstanceId,
            threadId,
            attemptId,
            { capacity: 2, release: Deferred.succeed(parked, undefined) },
            "gemini-4-neon-high",
          )
          .pipe(
            Effect.flatMap((admission) => admission.valid),
            Effect.scoped,
            Effect.forkScoped,
          );
        yield* Deferred.await(parked);

        // 1. New account missing `models` with healthy windows must NOT clear the hold.
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: DateTime.formatIso(DateTime.makeUnsafe(startMs + 2_000)),
            accounts: [
              {
                id: "ag-unprobed-no-models",
                driver: agDriver,
                windows: [{ id: "gemini-5h", usedPercent: 0 }],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, sixHoursIso);

        // 2. New free-tier account listing only a different model (`gemini-3-flash`) must NOT clear the hold.
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: DateTime.formatIso(DateTime.makeUnsafe(startMs + 4_000)),
            accounts: [
              {
                id: "ag-free-tier",
                driver: agDriver,
                models: ["gemini-3-flash"],
                windows: [{ id: "gemini-5h", usedPercent: 0 }],
              },
              {
                id: "ag-empty-models",
                driver: agDriver,
                models: [],
                windows: [{ id: "gemini-5h", usedPercent: 0 }],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, sixHoursIso);

        // 3. Account explicitly listing `gemini-4-neon` but with empty `windows: []` (unobserved quota)
        // or only unrelated 3p windows or stale 100% with past resetsAt must NOT clear the hold.
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: DateTime.formatIso(DateTime.makeUnsafe(startMs + 6_000)),
            accounts: [
              {
                id: "ag-paid-exhausted",
                driver: agDriver,
                models: ["gemini-4-neon"],
                windows: [{ id: "gemini-5h", usedPercent: 100, resetsAt: threeHoursIso }],
              },
              {
                id: "ag-paid-empty-windows",
                driver: agDriver,
                models: ["gemini-4-neon"],
                windows: [],
              },
              {
                id: "ag-paid-only-3p-window",
                driver: agDriver,
                models: ["gemini-4-neon"],
                windows: [{ id: "3p-5h", usedPercent: 5 }],
              },
              {
                id: "ag-paid-stale-100-past-reset",
                driver: agDriver,
                models: ["gemini-4-neon"],
                windows: [{ id: "gemini-5h", usedPercent: 100, resetsAt: pastResetIso }],
              },
            ],
          }),
        ]);
        yield* TestClock.adjust("1 second");
        assert.equal((yield* launches.activeQuotaHoldForAttempt(attemptId))?.resetAt, sixHoursIso);

        // 4. Only an account explicitly listing the model (base or variant) with a fresh
        // non-exhausted applicable window clears the hold and unblocks the parked delegate.
        yield* publishHub([
          makeHubSnapshot({
            checkedAt: DateTime.formatIso(DateTime.makeUnsafe(startMs + 8_000)),
            accounts: [
              {
                id: "ag-paid-exhausted",
                driver: agDriver,
                models: ["gemini-4-neon"],
                windows: [{ id: "gemini-5h", usedPercent: 100, resetsAt: threeHoursIso }],
              },
              {
                id: "ag-paid-healthy",
                driver: agDriver,
                models: ["gemini-4-neon"],
                windows: [{ id: "gemini-5h", usedPercent: 20, resetsAt: threeHoursIso }],
              },
            ],
          }),
        ]);
        assert.isTrue(yield* Fiber.join(parkedFiber));
        assert.isNull(yield* launches.activeQuotaHoldForAttempt(attemptId));
      }).pipe(Effect.provide(makeProxiedLayer({ provider, usageLimitSources })), Effect.scoped);
    }),
);
