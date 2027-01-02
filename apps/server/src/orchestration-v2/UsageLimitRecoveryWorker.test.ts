import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ServerCommand,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { applyUsageLimitsUpdate } from "@t3tools/provider-core/server/usageLimits";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SecureRandom from "effect/crypto/SecureRandom";

import * as GitManager from "../git/GitManager.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CliproxyRecovery from "../usage/CliproxyRecovery.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as PendingSettleScripts from "./PendingSettleScripts.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as ThreadSettlementService from "./ThreadSettlementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import {
  makeRun,
  makeThread,
  runEvent,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { limitRecoveryCommand } from "./usageLimitRecovery.ts";
import { cliproxyRouteModelFor, makeSweep } from "./UsageLimitRecoveryWorker.ts";

const makeCliproxyTestLayer = (overrides: Partial<CliproxyRecovery.CliproxyRecovery["Service"]>) =>
  Layer.succeed(CliproxyRecovery.CliproxyRecovery, {
    lookup: () => Effect.succeed("waiting" as const),
    watch: () => Effect.succeed("expired" as const),
    wait: () => Effect.succeed("expired" as const),
    waitForRoute: () => Effect.succeed("available" as const),
    checkRouteAvailability: () =>
      Effect.succeed({
        status: "unknown" as const,
        retryAt: null,
        source: "cliproxy" as const,
      }),
    watchRouteAvailability: () => Effect.succeed("unsupported" as const),
    ...overrides,
  });

const makeProxySweepLayer = (input: {
  readonly name: string;
  readonly onDispatch: (
    command: OrchestrationV2ServerCommand,
    sink: EventSink.EventSinkV2["Service"],
    projections: ProjectionStore.ProjectionStoreV2["Service"],
  ) => Effect.Effect<void>;
  readonly recovery: Partial<CliproxyRecovery.CliproxyRecovery["Service"]>;
  readonly providers?: ReadonlyArray<ServerProvider>;
  readonly settings?: Parameters<typeof ServerSettings.layerTest>[0];
}) => {
  const settings = {
    autoResumeLimitedThreads: true,
    snoozeLimitedThreads: false,
    usageLimitSources: {
      [UsageLimitSourceId.make("hub")]: {
        kind: "cliproxy" as const,
        url: "https://hub.test",
        managementKey: "key",
        enabled: true,
      },
    },
    ...input.settings,
  };
  const databaseLayer = SqlitePersistence.layerMemory;
  const baseRuntime = ProviderReplayHarness.layerWithRegistry(
    { name: input.name },
    ProviderAdapterRegistry.layerFromAdapters([]),
    { databaseLayer, runEffectWorker: false, settings },
  );
  const interceptedThreads = Layer.effect(
    ThreadManagement.ThreadManagementService,
    Effect.gen(function* () {
      const threads = yield* ThreadManagement.ThreadManagementService;
      const sink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      return ThreadManagement.ThreadManagementService.of({
        ...threads,
        dispatch: (command) =>
          input
            .onDispatch(command, sink, projections)
            .pipe(Effect.as({ sequence: 1, storedEvents: [] })),
      });
    }),
  ).pipe(Layer.provide(baseRuntime));
  return Layer.mergeAll(
    baseRuntime,
    interceptedThreads,
    makeCliproxyTestLayer(input.recovery),
    ServerSettings.layerTest(settings),
    ...(input.providers === undefined ? [] : [ProviderRegistryMock.layer(input.providers)]),
  );
};

const seedProxyCandidate = (input: {
  readonly sink: EventSink.EventSinkV2["Service"];
  readonly name: string;
  readonly now: DateTime.Utc;
  readonly resetAt: string | null;
  readonly ticket?: string;
  readonly providerInstanceId?: ProviderInstanceId;
  readonly model?: string;
}) => {
  const threadId = ThreadId.make(`recover:${input.name}`);
  const runId = RunId.make(`recover:${input.name}:run`);
  const ticket = input.ticket ?? `ticket${input.name}`.padEnd(16, "x");
  const instanceId = input.providerInstanceId ?? ProviderInstanceId.make("claudeAgent");
  const thread = makeThread(threadId, input.now, {
    providerInstanceId: instanceId,
    modelSelection: {
      instanceId,
      model: input.model ?? "claude-opus-5-5",
    },
    limitRecovery: {
      runId,
      resetAt: input.resetAt,
      proxyRecoveryId: ticket,
      autoResume: true,
      requestId: CommandId.make(`recover:${input.name}:request`),
    },
  });
  const run = makeRun(threadId, runId, input.now, {
    status: "failed",
    completedAt: input.now,
    providerInstanceId: instanceId,
  });
  return input.sink
    .write({
      events: [
        threadCreatedEvent(`event:${input.name}:thread`, thread, input.now),
        runEvent(`event:${input.name}:run`, "run.created", run, input.now),
        turnItemUpdatedEvent(
          `event:${input.name}:error`,
          {
            id: TurnItemId.make(`item:${input.name}:error`),
            threadId,
            runId,
            nodeId: run.rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "failed",
            title: null,
            startedAt: input.now,
            completedAt: input.now,
            updatedAt: input.now,
            type: "error",
            failure: makeProviderFailure({
              class: "usage_limit",
              message: "Rate limited",
              resetAt: input.resetAt,
              proxyRecoveryId: ticket,
            }),
          },
          input.now,
        ),
      ],
    })
    .pipe(Effect.as({ thread, run }));
};

it.effect.each([
  "available",
  "cancelled",
  "expired",
  "past-reset-available",
  "past-reset-expired",
] as const)(
  "waits without dispatching model work and handles a subscription becoming %s",
  (ending) =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const released = yield* Deferred.make<void>();
      const outcome = yield* Deferred.make<"available" | "expired">();
      const dispatched = yield* Deferred.make<OrchestrationV2ServerCommand>();
      const commands: OrchestrationV2ServerCommand[] = [];
      const now = yield* DateTime.now;
      const resetAt = ending.startsWith("past-reset")
        ? DateTime.formatIso(DateTime.add(now, { minutes: 1 }))
        : null;
      yield* Effect.gen(function* () {
        const sink = yield* EventSink.EventSinkV2;
        const { thread } = yield* seedProxyCandidate({
          sink,
          name: "thread",
          now,
          resetAt,
          ticket: "K5wVx3M9Sq1zAx7B",
          providerInstanceId: ProviderInstanceId.make("opencode"),
        });
        const sweep = yield* makeSweep;
        yield* sweep();
        yield* Deferred.await(started);
        yield* sweep();
        assert.lengthOf(commands, 0);
        if (resetAt !== null) {
          yield* TestClock.adjust("1 minute");
          yield* sweep();
          assert.lengthOf(commands, 0);
        }
        if (ending === "cancelled") {
          yield* sink.write({
            events: [
              {
                id: EventId.make("event:thread:disarm"),
                type: "thread.metadata-updated",
                threadId: thread.id,
                providerInstanceId: thread.providerInstanceId,
                occurredAt: yield* DateTime.now,
                payload: {
                  ...thread,
                  limitRecovery: {
                    ...thread.limitRecovery!,
                    autoResume: false,
                  },
                },
              },
            ],
          });
          yield* sweep();
          yield* Deferred.await(released);
          yield* Deferred.succeed(outcome, "available");
          assert.lengthOf(commands, 0);
        } else {
          yield* Deferred.succeed(outcome, ending.endsWith("available") ? "available" : "expired");
          yield* Deferred.await(released);
          if (ending.endsWith("available")) {
            // The next sweep resumes it, with the thread as it is by then.
            yield* Effect.yieldNow;
            yield* sweep();
            const command = yield* Deferred.await(dispatched);
            if (command.type !== "message.dispatch") return assert.fail("Expected a continuation");
            assert.equal(command.threadId, thread.id);
            assert.lengthOf(commands, 1);
          } else {
            yield* sweep();
            assert.lengthOf(commands, ending === "past-reset-expired" ? 1 : 0);
          }
        }
      }).pipe(
        Effect.provide(
          makeProxySweepLayer({
            name: `proxy-wait-${ending}`,
            onDispatch: (command) =>
              Effect.sync(() => {
                commands.push(command);
              }).pipe(Effect.andThen(Deferred.succeed(dispatched, command)), Effect.asVoid),
            recovery: {
              wait: () =>
                Deferred.succeed(started, undefined).pipe(
                  Effect.andThen(Deferred.await(outcome)),
                  Effect.ensuring(Deferred.succeed(released, undefined)),
                ),
            },
          }),
        ),
      );
    }).pipe(Effect.scoped),
);

it.effect("resumes every thread a freed route unblocks, one every ten seconds", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const resumed: Array<string> = [];
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      for (const name of ["a", "b", "c"]) {
        yield* seedProxyCandidate({ sink, name, now, resetAt: null });
      }
      const sweep = yield* makeSweep;
      yield* sweep();
      yield* Effect.yieldNow;
      yield* sweep();
      assert.lengthOf(resumed, 1);
      yield* TestClock.adjust("5 seconds");
      yield* sweep();
      assert.lengthOf(resumed, 1);
      yield* TestClock.adjust("5 seconds");
      yield* sweep();
      assert.lengthOf(resumed, 2);
      yield* TestClock.adjust("10 seconds");
      yield* sweep();
      assert.deepEqual(resumed, ["recover:a", "recover:b", "recover:c"]);
    }).pipe(
      Effect.provide(
        makeProxySweepLayer({
          name: "proxy-spacing",
          onDispatch: (command, sink) =>
            Effect.gen(function* () {
              if (command.type !== "message.dispatch")
                return yield* Effect.die("expected a resume");
              resumed.push(command.threadId);
              const at = yield* DateTime.now;
              yield* sink
                .write({
                  events: [
                    runEvent(
                      `event:resumed:${command.threadId}`,
                      "run.created",
                      makeRun(command.threadId, RunId.make(`resumed:${command.threadId}`), at, {
                        ordinal: 2,
                        status: "running",
                      }),
                      at,
                    ),
                  ],
                })
                .pipe(Effect.orDie);
            }),
          recovery: {
            wait: () => Effect.succeed("available" as const),
            checkRouteAvailability: () =>
              Effect.succeed({
                status: "available" as const,
                retryAt: null,
                budgetConfirmed: true,
                source: "cliproxy" as const,
              }),
          },
        }),
      ),
    );
  }).pipe(Effect.scoped),
);

it.effect("watches account cooldowns for a thread whose ticket the proxy forgot", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const freed = yield* Deferred.make<void>();
    const routes: Array<CliproxyRecovery.RecoveryRoute> = [];
    const resumed: Array<string> = [];
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      yield* seedProxyCandidate({
        sink,
        name: "lost",
        now,
        resetAt: null,
        providerInstanceId: ProviderInstanceId.make("claudeAgent"),
        model: "claude-opus-5-5",
      });
      yield* seedProxyCandidate({
        sink,
        name: "lost-ag",
        now,
        resetAt: null,
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-neon",
      });
      const sweep = yield* makeSweep;
      yield* sweep();
      yield* Effect.yieldNow;
      yield* sweep();
      assert.lengthOf(resumed, 0);
      assert.deepEqual(routes, [
        { provider: "claude", model: "claude-opus-5-5" },
        { provider: "antigravity", model: "gemini-4-neon" },
      ]);
      yield* Deferred.succeed(freed, undefined);
      yield* Effect.yieldNow;
      yield* sweep();
      assert.deepEqual(resumed, ["recover:lost"]);
      yield* TestClock.adjust("10 seconds");
      yield* sweep();
      assert.deepEqual(resumed, ["recover:lost", "recover:lost-ag"]);
    }).pipe(
      Effect.provide(
        makeProxySweepLayer({
          name: "proxy-fallback",
          onDispatch: (command, sink) =>
            Effect.gen(function* () {
              if (command.type !== "message.dispatch")
                return yield* Effect.die("expected a resume");
              resumed.push(command.threadId);
              const at = yield* DateTime.now;
              yield* sink
                .write({
                  events: [
                    runEvent(
                      `event:resumed:${command.threadId}`,
                      "run.created",
                      makeRun(command.threadId, RunId.make(`resumed:${command.threadId}`), at, {
                        ordinal: 2,
                        status: "running",
                      }),
                      at,
                    ),
                  ],
                })
                .pipe(Effect.orDie);
            }),
          recovery: {
            wait: () => Effect.succeed("expired" as const),
            waitForRoute: (_sources, route) =>
              Effect.sync(() => routes.push(route)).pipe(
                Effect.andThen(Deferred.await(freed)),
                Effect.as("available" as const),
              ),
            checkRouteAvailability: () =>
              Effect.succeed({
                status: "available" as const,
                retryAt: null,
                budgetConfirmed: true,
                source: "cliproxy" as const,
              }),
          },
        }),
      ),
    );
  }).pipe(Effect.scoped),
);

it.effect("idle sweeps skip SQL until the next wake time or a relevant event", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    yield* TestClock.setTime(startMs);
    const startAt = DateTime.makeUnsafe(startMs);
    const queries = yield* Queue.unbounded<number>();
    const settings = {
      autoResumeLimitedThreads: true,
      snoozeLimitedThreads: false,
    };

    const databaseLayer = SqlitePersistence.layerMemory;
    const baseRuntime = ProviderReplayHarness.layerWithRegistry(
      { name: "usage-limit-recovery-worker" },
      ProviderAdapterRegistry.layerFromAdapters([]),
      { databaseLayer, runEffectWorker: false, settings },
    );
    const observedProjectionStore = Layer.effect(
      ProjectionStore.ProjectionStoreV2,
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        return ProjectionStore.ProjectionStoreV2.of({
          ...store,
          getLimitRecoveryCandidates: (now) =>
            Clock.currentTimeMillis.pipe(
              Effect.flatMap((nowMs) => Queue.offer(queries, nowMs - startMs)),
              Effect.andThen(store.getLimitRecoveryCandidates(now)),
            ),
        });
      }),
    ).pipe(Layer.provide(baseRuntime));

    const workerDeps = Layer.mergeAll(
      baseRuntime,
      observedProjectionStore,
      Scheduler.layer,
      ProviderRegistry.layerEmpty,
      ServerSettings.layerTest(settings),
    );

    const threadId = ThreadId.make("thread:limit-recovery-idle-sweep");
    const armedRunId = RunId.make("run:limit-recovery-armed");
    const failedRunId = RunId.make("run:limit-recovery-failed");

    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      // Seed one armed thread whose resetAt is 60s ahead so SQLite reports a 60s wake time.
      const thread = makeThread(threadId, startAt, {
        limitRecovery: {
          runId: armedRunId,
          resetAt: DateTime.formatIso(DateTime.makeUnsafe(startMs + 60_000)),
          autoResume: true,
        },
      });
      yield* sink.write({
        events: [
          threadCreatedEvent("event:limit-sweep:thread", thread, startAt),
          runEvent(
            "event:limit-sweep:armed-run",
            "run.created",
            makeRun(threadId, armedRunId, startAt, {
              status: "completed",
              completedAt: startAt,
            }),
            startAt,
          ),
        ],
      });

      yield* Layer.build(UsageLimitRecoveryWorker.layer);

      assert.equal(yield* Queue.take(queries), 0);
      // Eleven idle ticks before the recorded wake time, then the wake tick itself.
      yield* TestClock.adjust("60 seconds");
      assert.equal(yield* Queue.take(queries), 60_000);

      const streamingEvent: OrchestrationV2DomainEvent = turnItemUpdatedEvent(
        "event:limit-sweep:assistant-delta",
        {
          id: TurnItemId.make("item:limit-sweep:assistant"),
          threadId,
          runId: armedRunId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "running",
          title: null,
          startedAt: DateTime.makeUnsafe(startMs + 60_000),
          completedAt: null,
          updatedAt: DateTime.makeUnsafe(startMs + 60_000),
          type: "assistant_message",
          messageId: MessageId.make("message:limit-sweep:assistant"),
          text: "working",
          streaming: true,
        },
        DateTime.makeUnsafe(startMs + 60_000),
      );
      yield* sink.write({ events: [streamingEvent] });
      yield* TestClock.adjust("30 seconds");

      const failedAt = DateTime.makeUnsafe(startMs + 90_000);
      yield* sink.write({
        events: [
          runEvent(
            "event:limit-sweep:failed-run",
            "run.updated",
            makeRun(threadId, failedRunId, failedAt, {
              ordinal: 2,
              status: "failed",
              completedAt: failedAt,
            }),
            failedAt,
          ),
        ],
      });
      yield* TestClock.adjust("5 seconds");
      // A streaming item does not wake the worker; the failed run does on the 95s tick.
      assert.equal(yield* Queue.take(queries), 95_000);
    }).pipe(Effect.provide(workerDeps));
  }),
);

it.effect.each([
  {
    name: "resumes early on up to three refills while a refusal repeats the reset",
    readings: [[100], [0]],
  },
  {
    name: "resumes early, then keeps its reset when a refusal has none",
    readings: [[100], [0]],
    refusedWithoutReset: true,
  },
  {
    name: "resumes early again when the resumed run uses up the new allowance",
    readings: [[100], [0]],
    newLimit: true,
  },
  {
    name: "resumes early when the window runs out and refills between two sweeps",
    readings: [[100], [20]],
    betweenSweeps: true,
  },
  {
    name: "reads usage itself to find the refill",
    // An empty reading is a failed one.
    readings: [[]],
    rereads: [[], [100], [0]],
  },
  {
    name: "resumes early once a full read confirms a streamed refill",
    // No full reading succeeded, so only streamed updates showed the limit.
    readings: [[]],
    rereads: [[0]],
    streamed: true,
  },
  { name: "waits while the window stays near its limit", readings: [[100], [99]], waits: true },
  { name: "waits when the readings miss the limit", readings: [[40], [41]], waits: true },
  {
    name: "waits while a reading omits another used-up window",
    readings: [[100, 100], [0]],
    waits: true,
  },
  {
    name: "waits out a snooze the user chose before the automatic arm",
    readings: [[95]],
    rereads: [[100], [20]],
    manualSnooze: true,
  },
])("a thread armed until the reset $name", (row) =>
  Effect.gen(function* () {
    const { readings, rereads, streamed, refusedWithoutReset, newLimit, manualSnooze } = row;
    const { betweenSweeps, waits } = row;
    const now = yield* DateTime.now;
    const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 4 }));
    const driver = ProviderDriverKind.make("codex");
    const instanceId = ProviderInstanceId.make("codex");
    const usage = yield* SubscriptionRef.make<ReadonlyArray<ServerProvider>>([]);
    const window = (usedPercent: number, index = 0) => ({
      id: index === 0 ? "primary" : "secondary",
      kind: index === 0 ? ("session" as const) : ("weekly" as const),
      label: index === 0 ? "Session" : "Weekly",
      usedPercent,
      resetsAt: resetAt,
    });
    const read = Effect.fnUntraced(function* (
      usedPercents: ReadonlyArray<number>,
      settle = !betweenSweeps,
    ) {
      const checkedAt = DateTime.formatIso(yield* DateTime.now);
      yield* SubscriptionRef.set(usage, [
        {
          instanceId,
          driver,
          enabled: true,
          installed: true,
          version: null,
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt,
          models: [],
          slashCommands: [],
          skills: [],
          usageLimits: {
            checkedAt,
            windows: usedPercents.map(window),
            ...(usedPercents.length === 0
              ? { unavailable: { reason: "probeFailed" as const } }
              : {}),
          },
        },
      ]);
      if (settle) yield* TestClock.adjust("10 seconds");
    });
    const pendingReads = [...(rereads ?? [])];
    let reads = 0;
    const answer = yield* Deferred.make<void>();
    if (!streamed) yield* Deferred.succeed(answer, undefined);
    const layerRegistry = Layer.effect(
      ProviderRegistry.ProviderRegistry,
      Effect.map(ProviderRegistry.ProviderRegistry, (empty) => ({
        ...empty,
        getProviders: SubscriptionRef.get(usage),
        streamChanges: SubscriptionRef.changes(usage),
        refreshUsageLimits: () =>
          Effect.suspend(() => {
            reads++;
            return rereads
              ? Deferred.await(answer).pipe(
                  Effect.andThen(read(pendingReads.shift() ?? [0], false)),
                )
              : Effect.void;
          }),
      })),
    ).pipe(Layer.provide(ProviderRegistry.layerEmpty));
    const layerTest = Layer.mergeAll(
      ProviderReplayHarness.layerWithRegistry(
        { name: "usage-limit-early-refill" },
        ProviderAdapterRegistry.layerSingle(
          McpToolkitSupport.makeScriptedProviderAdapter({
            instanceId,
            driver,
            model: "gpt-5.4",
            cwd: process.cwd(),
            capabilities: CodexProviderCapabilities,
            turns: [],
          }),
        ),
        { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false },
      ),
      layerRegistry,
      Scheduler.layer,
      ServerSettings.layerTest({ autoResumeLimitedThreads: true, snoozeLimitedThreads: true }),
    );
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = ThreadId.make("thread:early-refill");
      const getThread = orchestrator.getThreadProjection(threadId);
      const hitLimit = Effect.fnUntraced(function* (
        run: OrchestrationV2Run,
        failureResetAt: string | null = resetAt,
      ) {
        const at = yield* DateTime.now;
        yield* sink.write({
          events: [
            runEvent(
              `event:${run.id}:failed`,
              "run.updated",
              { ...run, status: "failed", completedAt: at },
              at,
            ),
            turnItemUpdatedEvent(
              `event:${run.id}:error`,
              {
                id: TurnItemId.make(`item:${run.id}:error`),
                type: "error",
                threadId,
                runId: run.id,
                nodeId: run.rootNodeId,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                status: "failed",
                title: "Usage limit reached",
                startedAt: at,
                completedAt: at,
                updatedAt: at,
                failure: {
                  class: "usage_limit",
                  message: "Limit reached.",
                  code: null,
                  retryable: null,
                  resetAt: failureResetAt,
                },
              },
              at,
            ),
          ],
        });
      });
      const run = makeRun(threadId, RunId.make("run:early-refill"), now, { status: "running" });
      yield* sink.write({
        events: [
          threadCreatedEvent("event:early-refill:thread", makeThread(threadId, now), now),
          runEvent("event:early-refill:run", "run.created", run, now),
        ],
      });
      yield* hitLimit(run);
      const arm = (runId: RunId, armedResetAt: string) =>
        orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make(`early-refill:arm:${runId}`),
          threadId,
          limitRecovery: { runId, resetAt: armedResetAt, autoResume: true, snooze: true },
        });
      const snoozedUntil = DateTime.add(now, { hours: 1 });
      if (manualSnooze) {
        yield* orchestrator.dispatch({
          type: "thread.snooze",
          commandId: CommandId.make("early-refill:manual-snooze"),
          threadId,
          snoozedUntil: DateTime.formatIso(snoozedUntil),
        });
      } else if (!betweenSweeps) yield* arm(run.id, resetAt);
      yield* Layer.build(UsageLimitRecoveryWorker.layer);
      // The sweep at startup arms the thread; the next is due after both readings are in.
      yield* TestClock.adjust(betweenSweeps ? "1 second" : "1 minute");
      assert.isTrue((yield* getThread).thread.limitRecovery?.autoResume);
      for (const usedPercents of readings) yield* read(usedPercents);
      if (rereads) {
        assert.equal(reads, 0);
        if (streamed) {
          for (const usedPercent of [100, 0]) {
            const [provider] = yield* SubscriptionRef.get(usage);
            yield* SubscriptionRef.set(usage, [
              {
                ...provider!,
                usageLimits: applyUsageLimitsUpdate({
                  previous: provider!.usageLimits,
                  update: {
                    windows: [window(usedPercent)],
                  },
                  checkedAt: DateTime.formatIso(yield* DateTime.now),
                })!,
              },
            ]);
            yield* TestClock.adjust("1 second");
          }
          yield* TestClock.adjust("10 seconds");
          assert.lengthOf((yield* getThread).runs, 1);
          yield* Deferred.succeed(answer, undefined);
        }
        yield* TestClock.adjust("2 minutes");
        for (let read = 1; read < rereads.length; read++) {
          assert.equal(reads, read);
          assert.lengthOf((yield* getThread).runs, 1);
          yield* TestClock.adjust("5 minutes");
        }
        assert.equal(reads, rereads.length);
        if (manualSnooze) {
          const { runs, thread } = yield* getThread;
          assert.lengthOf(runs, 1);
          assert.deepInclude(thread.limitRecovery, { autoResume: true, snooze: false });
          assert.deepEqual(thread.snoozedUntil, snoozedUntil);
          yield* TestClock.adjust("1 hour");
        }
        assert.lengthOf((yield* getThread).runs, 2);
        yield* TestClock.adjust("30 minutes");
        assert.equal(reads, rereads.length);
        return;
      }
      if (betweenSweeps) yield* TestClock.adjust("10 seconds");
      const { runs, thread } = yield* getThread;
      assert.lengthOf(runs, waits ? 1 : 2);
      if (waits) return;
      assert.isNull(thread.snoozedUntil);
      if (betweenSweeps) return;

      if (newLimit) {
        yield* TestClock.adjust("1 hour");
        const newResetAt = DateTime.formatIso(DateTime.add(now, { hours: 6 }));
        yield* hitLimit(runs[1]!, newResetAt);
        yield* arm(runs[1]!.id, newResetAt);
        yield* read([100]);
        yield* read([0]);
        assert.lengthOf((yield* getThread).runs, 3);
        return;
      }

      // Codex reports the same reset a second apart.
      const repeatedResetAt = DateTime.formatIso(DateTime.add(now, { hours: 4, seconds: 1 }));
      const earlyTries = refusedWithoutReset ? 1 : 3;
      for (let tries = 1; tries <= earlyTries; tries++) {
        const latest = (yield* getThread).runs;
        assert.lengthOf(latest, 1 + tries);
        yield* TestClock.adjust("30 seconds");
        yield* hitLimit(latest[tries]!, refusedWithoutReset ? null : repeatedResetAt);
        yield* read([100]);
        const refused = yield* getThread;
        assert.lengthOf(refused.runs, 1 + tries);
        assert.isTrue(refused.thread.limitRecovery?.explicitResume);
        yield* read([1]);
      }
      yield* TestClock.setTime(Date.parse(resetAt) - 1);
      assert.lengthOf((yield* getThread).runs, 1 + earlyTries);
      yield* TestClock.adjust("6 seconds");
      const resumed = (yield* getThread).runs;
      assert.lengthOf(resumed, 2 + earlyTries);

      // The early refusals used up none of the 2, 5 and 15 minute retries.
      yield* hitLimit(resumed[1 + earlyTries]!, null);
      yield* TestClock.adjust("130 seconds");
      assert.lengthOf((yield* getThread).runs, 3 + earlyTries);
    }).pipe(Effect.provide(layerTest));
  }),
);

const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
    id: ThreadId.make("thread:limited"),
    providerInstanceId: ProviderInstanceId.make("claudeAgent"),
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
    lineage: {
      parentThreadId: null,
      rootThreadId: ThreadId.make("thread:limited"),
      relationshipToParent: null,
    },
  };
  return candidate;
};

describe("limitRecoveryCommand arming", () => {
  it("does not freshly arm a failure whose reset passed days ago", () => {
    const thread = failedThread(5 * 24 * HOUR_MS, 4 * 24 * HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
    assert.isNull(limitRecoveryCommand(thread, true, nowMs, true));
  });

  it("still arms a failure whose reset only just passed", () => {
    const thread = failedThread(6 * HOUR_MS, HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });

  it.effect.each([
    { cancel: "after its limit", cancelStatus: "cancel_requested", resumed: false },
    { cancel: "as its limit lands", cancelStatus: "cancel_requested", resumed: false },
    { cancel: "after a long limit", cancelStatus: "cancel_requested", resumed: false },
    { cancel: "before a successful retry", cancelStatus: "cancel_requested", resumed: false },
    { cancel: "never", cancelStatus: null, resumed: true },
  ] as const)(
    "a delegated child whose task is cancelled $cancel resumes at the reset: $resumed",
    ({ cancel, cancelStatus, resumed }) =>
      Effect.gen(function* () {
        const driver = ProviderDriverKind.make("claudeAgent");
        const instanceId = ProviderInstanceId.make("claudeAgent");
        const modelSelection = { instanceId, model: "claude-test" };
        const cwd = yield* checkpointWorkspace("task-cancel-usage-limit");
        let limitInFlight: Effect.Effect<void> = Effect.void;
        const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
        const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
          instanceId,
          driver,
          model: modelSelection.model,
          cwd,
          capabilities: ClaudeProviderCapabilities,
          turns,
          onInterrupt: () => Effect.suspend(() => limitInFlight),
        });
        const sweeps = new Map<string, Effect.Effect<void>>();
        const base = McpToolkitSupport.makeMcpTestBaseLayer({
          prefix: "t3-task-cancel-usage-limit-",
          name: "task-cancel-usage-limit",
          adapterRegistry: ProviderAdapterRegistry.layerSingle({
            ...adapter,
            openSession: (input) =>
              adapter
                .openSession(input)
                .pipe(Effect.map((session) => ({ ...session, isUsageLoginCurrent: () => true }))),
          }),
          settings: { autoResumeLimitedThreads: true },
          environmentDescriptor: descriptorOf(
            EnvironmentId.make("environment:task-cancel-limit"),
            "Task Cancel Limit",
          ),
        });
        const layerTest = Layer.merge(
          OrchestratorMcpService.layer,
          UsageLimitRecoveryWorker.layer.pipe(
            Layer.provide(
              Layer.succeed(Scheduler.Scheduler, {
                register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
                  Effect.gen(function* () {
                    const context = yield* Effect.context<R>();
                    sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
                  }),
              }),
            ),
          ),
        ).pipe(Layer.provideMerge(base));

        yield* Effect.gen(function* () {
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const parentThreadId = ThreadId.make("thread:task-cancel-limit-parent");
          // Read the cursor before forking: `streamDomainEvents` reads it only once the fiber
          // runs, so an event committed in between would be missed and the join would hang.
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            eventSink
              .latestSequence()
              .pipe(
                Effect.flatMap((afterSequence) =>
                  orchestrator
                    .streamDomainEventsFrom(afterSequence)
                    .pipe(
                      Stream.filter(predicate),
                      Stream.take(1),
                      Stream.runDrain,
                      Effect.forkScoped,
                    ),
                ),
              );
          const turnRunning = () =>
            watch(
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
            );
          const createParent = {
            type: "thread.create",
            commandId: CommandId.make("create-parent"),
            threadId: parentThreadId,
            projectId: ProjectId.make("project:task-cancel-limit"),
            title: "Parent",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          } as const;
          yield* orchestrator.dispatch(createParent);
          const parentRunning = yield* turnRunning();
          const startParent = {
            type: "message.dispatch",
            commandId: CommandId.make("start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:start-parent"),
            text: "Delegate a review",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          } as const;
          yield* orchestrator.dispatch(startParent);
          yield* worker.drain();
          yield* Fiber.join(parentRunning);
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
          const childRunning = yield* turnRunning();
          const delegation = {
            type: "delegated_task.request",
            commandId: CommandId.make("delegate"),
            parentThreadId,
            parentRunId: parentRun.id,
            parentNodeId: parentRun.rootNodeId!,
            task: "Review the change",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          } as const;
          yield* orchestrator.dispatch(delegation);
          yield* worker.drain();
          yield* Fiber.join(childRunning);
          const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
          const childThreadId = task.childThreadId!;
          const child = turns.find((entry) => entry.turn.threadId === childThreadId)!;
          const childTurn = (yield* orchestrator.getThreadProjection(childThreadId))
            .providerTurns[0]!;
          const sweep = Effect.suspend(() => sweeps.get("usage-limit-recovery")!);
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:task-cancel-limit"),
            requestNamespace: "provider-session:task-cancel-limit",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:task-cancel-limit",
              providerInstanceId: instanceId,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };
          const cancelTask = Effect.gen(function* () {
            const result = yield* service.cancelTask(scope, {
              taskId: task.id,
              clientRequestId: "cancel-task",
            });
            yield* worker.drain();
            return result.status;
          });
          const queued =
            cancel === "after its limit"
              ? yield* service.sendToThread(scope, {
                  threadId: childThreadId,
                  message: "Also check the logs",
                  mode: "queue",
                  clientRequestId: "queue-before-limit",
                })
              : undefined;
          const now = yield* DateTime.now;
          let helperTaskId: typeof task.id | undefined;
          if (cancel === "after its limit") {
            // Complete a sibling before any quota hold lands so the parent has a genuine
            // delegatedCompletion delivery while the usage-limited child stays usage_limited.
            const helperRunning = yield* turnRunning();
            yield* orchestrator.dispatch({
              ...delegation,
              commandId: CommandId.make("delegate-helper"),
              task: "Quick helper check",
            });
            yield* worker.drain();
            yield* Fiber.join(helperRunning);
            const helperTask = (yield* orchestrator.getThreadProjection(
              parentThreadId,
            )).subagents.find((candidate) => candidate.id !== task.id)!;
            helperTaskId = helperTask.id;
            const helperThreadId = helperTask.childThreadId!;
            const helper = turns.find((entry) => entry.turn.threadId === helperThreadId)!;
            const helperTurn = (yield* orchestrator.getThreadProjection(helperThreadId))
              .providerTurns[0]!;
            const helperDone = yield* watch(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === helper.turn.runId &&
                event.payload.status === "completed",
            );
            yield* Effect.forEach(
              [
                {
                  type: "provider_turn.updated",
                  driver,
                  providerTurn: { ...helperTurn, status: "completed", completedAt: now },
                },
                {
                  type: "turn.terminal",
                  driver,
                  providerThreadId: helperTurn.providerThreadId,
                  providerTurnId: helperTurn.id,
                  runOrdinal: helper.turn.runOrdinal,
                  status: "completed",
                  failure: null,
                  threadDisposition: "reusable",
                },
              ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
              (event) => Queue.offer(helper.events, event),
              { discard: true },
            );
            yield* Fiber.join(helperDone);
            yield* worker.drain();

            // A linked caller may wait on a thread without a local parent. Its own
            // resume must keep that wait open until the user cancels it.
            const parentTurn = (yield* orchestrator.getThreadProjection(parentThreadId))
              .providerTurns[0]!;
            const ended = yield* watch(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === parentRun.id &&
                event.payload.status === "failed",
            );
            yield* Queue.offer(turns[0]!.events, {
              type: "turn.terminal",
              driver,
              providerThreadId: parentTurn.providerThreadId,
              providerTurnId: parentTurn.id,
              runOrdinal: turns[0]!.turn.runOrdinal,
              failureItemOrdinal: 1,
              status: "failed",
              threadDisposition: "reusable",
              failure: {
                class: "usage_limit",
                message: "Limit reached",
                resetAt: DateTime.formatIso(DateTime.add(now, { minutes: 5 })),
                code: null,
                retryable: false,
              },
            });
            yield* Fiber.join(ended);
            yield* worker.drain();
          }
          const childFailed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === child.turn.runId &&
              event.payload.status === "failed",
          );
          const successfulRetry = cancel === "before a successful retry";
          const longLimit = cancel === "after a long limit" || successfulRetry;
          const resetAt = DateTime.formatIso(
            DateTime.add(now, longLimit ? { minutes: 10 } : { minutes: 1 }),
          );
          const hitLimit = Effect.forEach(
            [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...childTurn, status: "failed", completedAt: now },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: childTurn.providerThreadId,
                providerTurnId: childTurn.id,
                runOrdinal: child.turn.runOrdinal,
                failureItemOrdinal: 1,
                status: "failed",
                failure: {
                  class: "usage_limit",
                  message: "Claude usage limit reached.",
                  code: null,
                  retryable: null,
                  resetAt,
                },
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(child.events, event),
            { discard: true },
          );
          let cancelled: string | null = null;
          if (cancel === "as its limit lands") {
            limitInFlight = hitLimit;
            cancelled = yield* cancelTask;
          } else {
            if (cancel === "never") {
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make("queue-follow-up"),
                threadId: childThreadId,
                messageId: MessageId.make("message:queue-follow-up"),
                text: "Check one more case",
                attachments: [],
                dispatchMode: { type: "queue_after_active" },
                notification: {
                  source: { kind: "subagent" },
                  outcome: "completed",
                  summary: "Done",
                  sourceRunId: child.turn.runId!,
                },
                createdBy: "agent",
                creationSource: "server",
              });
            }
            yield* hitLimit;
          }
          yield* Fiber.join(childFailed);
          yield* worker.drain();
          if (cancel === "never") {
            // The child's own wake waits for the reset; while auto-resume is active, the task
            // and wait surface usage_limited instead of a premature terminal failure.
            const status = yield* service.taskStatus(scope, task.id);
            assert.deepInclude(status, {
              status: "usage_limited",
              workState: "usage_limited",
              hasPendingChildRuns: false,
            });
            const waited = yield* service.waitForThread(scope, {
              threadId: childThreadId,
              runId: child.turn.runId,
              timeoutMs: 1_000,
            });
            assert.deepInclude(waited, { status: "usage_limited", timedOut: false });
            // A settled-work wait stays open while usage-limit auto-resume is pending.
            for (const runId of [child.turn.runId, undefined]) {
              const settledWait = yield* service
                .waitForThread(scope, {
                  threadId: childThreadId,
                  ...(runId ? { runId } : {}),
                  untilDelegatedWorkSettled: true,
                  timeoutMs: 1_000,
                })
                .pipe(Effect.forkScoped);
              yield* TestClock.adjust(0);
              assert.isUndefined(settledWait.pollUnsafe());
              yield* Fiber.interrupt(settledWait);
            }
          }
          yield* sweep;
          yield* worker.drain();
          if (cancel === "after its limit") {
            // Only the completed helper is in parent's delegatedCompletion delivery; the
            // usage-limited child stays usage_limited and does not emit a premature [failed] wake.
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            const delivery = parent.runs[0]!.delegatedCompletion!.delivery!;
            assert.deepEqual(delivery.taskIds, [helperTaskId!]);
            // Cancel the usage-limited child first so the parent's settled-work wait depends
            // only on its own queued delegatedCompletion wake and its armed limit recovery.
            cancelled = yield* cancelTask;
            yield* orchestrator.dispatch({
              ...startParent,
              commandId: CommandId.make("queue-delegated-result"),
              messageId: delivery.messageId,
              text: "Review finished",
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
              delegatedCompletion: {
                parentRunId: parentRun.id,
                generation: delivery.generation,
                taskIds: delivery.taskIds,
              },
            });
            const waiter = yield* service
              .waitForThread(
                { ...scope, thread: { ...scope.thread!, threadId: childThreadId } },
                {
                  threadId: parentThreadId,
                  runId: parentRun.id,
                  untilDelegatedWorkSettled: true,
                  timeoutMs: 1000,
                },
              )
              .pipe(Effect.forkScoped);
            yield* TestClock.adjust(0);
            assert.isUndefined(waiter.pollUnsafe());
            const { runId, resetAt } = parent.thread.limitRecovery!;
            yield* orchestrator.dispatch({
              type: "thread.metadata.update",
              threadId: parentThreadId,
              commandId: CommandId.make("cancel-parent-auto-resume"),
              limitRecovery: { runId, resetAt, autoResume: false },
            });
            // A timeout rereads the projection. The metadata change must wake this wait first.
            assert.deepInclude(yield* Fiber.join(waiter), { status: "failed", timedOut: false });
          }
          if (longLimit) cancelled = yield* cancelTask;
          if (longLimit) {
            // Only a provider turn that actually used the limited model can reopen it.
            yield* TestClock.adjust(1);
            const threadId = ThreadId.make("foreground");
            yield* orchestrator.dispatch({
              ...createParent,
              threadId,
              commandId: CommandId.make("create-foreground"),
            });
            const running = yield* turnRunning();
            yield* orchestrator.dispatch({
              ...startParent,
              threadId,
              commandId: CommandId.make("start-foreground"),
              messageId: MessageId.make("foreground"),
            });
            yield* worker.drain();
            yield* Fiber.join(running);
            const foreground = turns.find((entry) => entry.turn.threadId === threadId)!;
            const root = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
            const done = yield* watch(
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === foreground.turn.runId &&
                event.payload.status === "completed",
            );
            yield* Queue.offer(foreground.events, {
              type: "provider_turn.updated",
              driver,
              providerTurn: {
                ...root,
                status: "completed",
                completedAt: yield* DateTime.now,
                model: successfulRetry ? modelSelection.model : "rerouted-model",
                turnTokenUsage: {
                  usageStatus: "complete",
                  usageScope: "main_agent",
                  hasSubagents: false,
                  inputTokens: 12,
                  outputTokens: 4,
                },
                nativeTurnRef: { driver, nativeId: "native-foreground", strength: "strong" },
              },
            });
            yield* Queue.offer(foreground.events, {
              type: "turn.terminal",
              driver,
              providerThreadId: root.providerThreadId,
              providerTurnId: root.id,
              runOrdinal: foreground.turn.runOrdinal,
              status: "completed",
              failure: null,
              threadDisposition: "reusable",
            });
            yield* Fiber.join(done);
            yield* worker.drain();
            // Cancelling the snoozed task on its own does not refill its account.
            yield* orchestrator.dispatch({ ...delegation, commandId: CommandId.make("blocked") });
            const sibling = (yield* orchestrator.getThreadProjection(
              parentThreadId,
            )).subagents.find((item) => item.id !== task.id)!;
            yield* worker.runOnce({
              launchSlot: { capacity: 1, release: Effect.void },
            });
            const blocked = yield* orchestrator.getThreadProjection(sibling.childThreadId!);
            if (successfulRetry) {
              assert.isTrue(turns.some((entry) => entry.turn.threadId === sibling.childThreadId));
            } else {
              assert.equal(blocked.runs[0]?.status, "failed");
              assert.isNull(blocked.runs[0]?.startedAt);
              const error = blocked.turnItems.find((item) => item.type === "error");
              assert.equal(error?.failure.class, "usage_limit");
              assert.equal(error?.failure.resetAt, resetAt);
              assert.include(error!.failure.message, resetAt);
              yield* worker.drain();
              const result = yield* service.taskStatus(scope, sibling.id);
              assert.equal(result.status, "usage_limited");
              assert.equal(result.workState, "usage_limited");
              assert.include(result.usageLimit?.reason ?? "", resetAt);
              assert.lengthOf(turns, 3);
              yield* sweep;
              yield* TestClock.adjust("10 minutes");
              yield* sweep;
              yield* worker.drain();
              const retried = turns.find((entry) => entry.turn.threadId === sibling.childThreadId);
              assert.include(retried?.turn.message.text ?? "", delegation.task);
            }
          }
          if (cancel === "never") {
            const sibling = { ...delegation, commandId: CommandId.make("waiting-sibling") };
            yield* orchestrator.dispatch(sibling);
            const siblings = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents;
            const parked = yield* Deferred.make<void>();
            const start = yield* worker
              .runOnce({
                launchSlot: { capacity: 1, release: Deferred.succeed(parked, undefined) },
              })
              .pipe(Effect.forkScoped);
            yield* Deferred.await(parked);
            yield* TestClock.adjust("59 seconds");
            yield* orchestrator.dispatch(sibling);
            assert.deepEqual(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.map(
                (item) => item.id,
              ),
              siblings.map((item) => item.id),
            );
            assert.lengthOf(turns, 2);
            yield* service.cancelTask(scope, {
              taskId: siblings.find((item) => item.id !== task.id)!.id,
              clientRequestId: "cancel-waiting",
            });
            yield* Fiber.join(start);
            yield* TestClock.adjust("1 second");
            assert.lengthOf(turns, 2);
          }
          assert.equal(cancelled, cancelStatus);
          if (cancel !== "never") yield* TestClock.adjust("1 minute");
          yield* sweep;
          const childAfter = yield* orchestrator.getThreadProjection(childThreadId);
          if (queued) {
            assert.equal(
              childAfter.runs.find((run) => run.id === queued.runId)?.status,
              "cancelled",
            );
            assert.isFalse(childAfter.thread.limitRecovery?.autoResume);
          }
          assert.deepEqual(
            childAfter.messages.flatMap((message) =>
              message.role === "user" ? [message.text] : [],
            ),
            resumed
              ? ["Review the change", "Continue where you left off.", "Check one more case"]
              : queued
                ? ["Review the change", "Also check the logs"]
                : ["Review the change"],
          );
          if (resumed) {
            const followUp = childAfter.runs.find(
              (run) => run.userMessageId === "message:queue-follow-up",
            );
            assert.equal(followUp?.status, "queued");
            assert.notEqual(followUp?.queueHeld, true);
            // Restart after the worker scheduled the resume but before the provider received it.
            const unsent = childAfter.runs.find(
              (run) => run.usageLimitContinuationOfRunId === child.turn.runId,
            )!;
            assert.equal(unsent.status, "starting");
            const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
            yield* recovery.reconcile("startup");
            yield* orchestrator.recoverDelegatedTasks;
            const parent = yield* orchestrator.getThreadProjection(parentThreadId);
            // Because the original task stayed usage_limited instead of prematurely failing,
            // the unsent continuation belongs to the original task rather than a duplicate follow-up.
            assert.isUndefined(unsent.delegatedTaskId);
            const activeTask = parent.subagents.find((item) => item.id === task.id);
            assert.isNull(activeTask?.result);
            assert.isUndefined(activeTask?.completionDelivery);
            yield* sweep;
          }
          yield* worker.drain();
          assert.lengthOf(
            turns.filter((entry) => entry.turn.threadId === childThreadId),
            resumed ? 2 : 1,
          );
        }).pipe(Effect.provide(layerTest));
      }),
  );
});

describe("cliproxyRouteModelFor", () => {
  it("normalizes Antigravity thought_level suffixes and strips Claude [1m]", () => {
    assert.equal(
      cliproxyRouteModelFor("antigravity", "gemini-4-neon", [
        { id: "thought_level", value: "high" },
      ]),
      "gemini-4-neon-high",
    );
    assert.equal(
      cliproxyRouteModelFor("antigravity", "gemini-4-neon-xhigh", [
        { id: "thought_level", value: "high" },
      ]),
      "gemini-4-neon-xhigh",
    );
    assert.equal(
      cliproxyRouteModelFor("antigravity", "claude-opus-5-5", [
        { id: "thought_level", value: "medium" },
      ]),
      "claude-opus-5-5-medium",
    );
    assert.equal(cliproxyRouteModelFor("claude", "claude-opus-5-5[1m]"), "claude-opus-5-5");
    assert.equal(cliproxyRouteModelFor("codex", "gpt-5.4"), "gpt-5.4");
  });
});

describe("CLIProxyAPI pre-resume verification, SSE watch, and 15-minute proactive poll", () => {
  const seedTimedCandidate = (input: {
    readonly sink: EventSink.EventSinkV2["Service"];
    readonly name: string;
    readonly now: DateTime.Utc;
    readonly resetAt: string | null;
    readonly providerInstanceId?: ProviderInstanceId;
    readonly model?: string;
    readonly autoResume?: boolean;
    readonly source?: "provider" | "cliproxy" | "backoff";
  }) => {
    const threadId = ThreadId.make(`probe:${input.name}`);
    const runId = RunId.make(`probe:${input.name}:run`);
    const instanceId = input.providerInstanceId ?? ProviderInstanceId.make("antigravity");
    const thread = makeThread(threadId, input.now, {
      providerInstanceId: instanceId,
      modelSelection: {
        instanceId,
        model: input.model ?? "gemini-4-neon",
        options: [{ id: "thought_level", value: "high" }],
      },
      ...(input.autoResume === false
        ? {}
        : {
            limitRecovery: {
              runId,
              resetAt: input.resetAt,
              ...(input.source ? { source: input.source } : {}),
              autoResume: true,
              requestId: CommandId.make(`probe:${input.name}:req`),
            },
          }),
    });
    const run = makeRun(threadId, runId, input.now, {
      status: "failed",
      completedAt: input.now,
      providerInstanceId: instanceId,
      modelSelection: thread.modelSelection,
    });
    return input.sink
      .write({
        events: [
          threadCreatedEvent(`event:probe:${input.name}:thread`, thread, input.now),
          runEvent(`event:probe:${input.name}:run`, "run.created", run, input.now),
          turnItemUpdatedEvent(
            `event:probe:${input.name}:error`,
            {
              id: TurnItemId.make(`item:probe:${input.name}:error`),
              threadId,
              runId,
              nodeId: run.rootNodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "failed",
              title: null,
              startedAt: input.now,
              completedAt: input.now,
              updatedAt: input.now,
              type: "error",
              failure: makeProviderFailure({
                class: "usage_limit",
                message: "You have reached your Antigravity quota for this period.",
                resetAt: input.resetAt,
              }),
            },
            input.now,
          ),
        ],
      })
      .pipe(Effect.as({ thread, run }));
  };

  it.effect(
    "postpones silently without dispatching a harness turn when pre-resume probe says still unavailable, resumes on confirmed available, and fails closed on unknown for proxied threads",
    () =>
      Effect.gen(function* () {
        const startMs = Date.parse("2026-12-23T12:00:00.000Z");
        yield* TestClock.setTime(startMs);
        const startAt = DateTime.makeUnsafe(startMs);
        const initialReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 60_000));
        const extendedReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 4 * 60 * 60_000));
        const dispatches: Array<OrchestrationV2ServerCommand> = [];
        let probeResult: CliproxyRecovery.RouteAvailabilityResult = {
          status: "unavailable",
          retryAt: extendedReset,
          budgetConfirmed: false,
          budgetBucket: "gemini-weekly",
          reason: "pool_exhausted",
          source: "cliproxy",
        };
        const probedModels: Array<string | undefined> = [];

        yield* Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          const { thread } = yield* seedTimedCandidate({
            sink,
            name: "verify",
            now: startAt,
            resetAt: initialReset,
            source: "provider",
          });
          const sweep = yield* makeSweep;
          // Advance past the optimistic 1-minute reset: pre-resume probe says unavailable until +4h.
          yield* TestClock.adjust("1 minute");
          yield* sweep();
          assert.deepEqual(probedModels, ["gemini-4-neon-high"]);
          // Zero harness turns dispatched!
          assert.lengthOf(dispatches, 0);
          // limitRecovery.resetAt & budgetBucket silently updated on the thread.
          const afterPostpone = yield* projections.getThreadProjection(thread.id);
          assert.equal(afterPostpone?.thread.limitRecovery?.resetAt, extendedReset);
          assert.equal(afterPostpone?.thread.limitRecovery?.source, "cliproxy");
          assert.equal(afterPostpone?.thread.limitRecovery?.budgetBucket, "gemini-weekly");

          // Advance to +4h with CLIProxyAPI reporting budget-confirmed available -> dispatches resume!
          probeResult = {
            status: "available",
            retryAt: null,
            budgetConfirmed: true,
            budgetBucket: "gemini-weekly",
            source: "cliproxy",
          };
          yield* TestClock.adjust("4 hours");
          yield* sweep();
          assert.lengthOf(dispatches, 1);
          assert.equal(dispatches[0]?.type, "message.dispatch");

          // Seed a second proxied thread whose probe returns unknown (proxy unreachable) -> MUST NOT blind-resume!
          const now2 = yield* DateTime.now;
          const reset2 = DateTime.formatIso(DateTime.add(now2, { minutes: 1 }));
          yield* seedTimedCandidate({
            sink,
            name: "fallback",
            now: now2,
            resetAt: reset2,
            source: "provider",
          });
          probeResult = { status: "unknown", retryAt: null, source: "cliproxy" };
          yield* TestClock.adjust("1 minute");
          yield* sweep();
          assert.lengthOf(dispatches, 1);
        }).pipe(
          Effect.provide(
            makeProxySweepLayer({
              name: "pre-resume-verify",
              onDispatch: (command, sink) =>
                Effect.gen(function* () {
                  dispatches.push(command);
                  if (command.type === "message.dispatch") {
                    const at = yield* DateTime.now;
                    yield* sink
                      .write({
                        events: [
                          runEvent(
                            `event:resumed:${command.threadId}:${dispatches.length}`,
                            "run.created",
                            makeRun(
                              command.threadId,
                              RunId.make(`resumed:${command.threadId}:${dispatches.length}`),
                              at,
                              { ordinal: 2, status: "running" },
                            ),
                            at,
                          ),
                        ],
                      })
                      .pipe(Effect.orDie);
                  }
                }),
              recovery: {
                checkRouteAvailability: (_sources, route) =>
                  Effect.sync(() => {
                    probedModels.push(route.model);
                    return probeResult;
                  }),
              },
            }),
          ),
        );
      }).pipe(Effect.scoped),
  );

  it.effect(
    "streams direct SSE availability updates to refresh ETA silently and resumes early on available",
    () =>
      Effect.gen(function* () {
        const startMs = Date.parse("2026-12-23T12:00:00.000Z");
        yield* TestClock.setTime(startMs);
        const startAt = DateTime.makeUnsafe(startMs);
        const optimisticReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 3 * 60 * 60_000));
        const accurateReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 5 * 60 * 60_000));
        const watchStarted = yield* Deferred.make<void>();
        const releaseAvailable = yield* Deferred.make<void>();
        let pushUpdate!: (update: CliproxyRecovery.RouteAvailabilityResult) => Effect.Effect<void>;
        const resumed: Array<string> = [];

        yield* Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          const { thread } = yield* seedTimedCandidate({
            sink,
            name: "sse-direct",
            now: startAt,
            resetAt: optimisticReset,
            source: "provider",
          });
          const sweep = yield* makeSweep;
          yield* sweep();
          yield* Deferred.await(watchStarted);
          assert.lengthOf(resumed, 0);

          // SSE emits a waiting event with accurate ETA -> silently updates limitRecovery without harness turn.
          yield* pushUpdate({
            status: "unavailable",
            retryAt: accurateReset,
            budgetBucket: "gemini-weekly",
            source: "cliproxy",
          });
          const afterEta = yield* projections.getThreadProjection(thread.id);
          assert.equal(afterEta?.thread.limitRecovery?.resetAt, accurateReset);
          assert.equal(afterEta?.thread.limitRecovery?.budgetBucket, "gemini-weekly");
          assert.lengthOf(resumed, 0);

          // SSE emits available early (well before 5h) -> resumes immediately on next sweep!
          yield* Deferred.succeed(releaseAvailable, undefined);
          yield* Effect.yieldNow;
          yield* sweep();
          assert.deepEqual(resumed, [thread.id]);
        }).pipe(
          Effect.provide(
            makeProxySweepLayer({
              name: "direct-sse-watch",
              onDispatch: (command, sink) =>
                Effect.gen(function* () {
                  if (command.type !== "message.dispatch") return;
                  resumed.push(command.threadId);
                  const at = yield* DateTime.now;
                  yield* sink
                    .write({
                      events: [
                        runEvent(
                          `event:resumed:${command.threadId}`,
                          "run.created",
                          makeRun(command.threadId, RunId.make(`resumed:${command.threadId}`), at, {
                            ordinal: 2,
                            status: "running",
                          }),
                          at,
                        ),
                      ],
                    })
                    .pipe(Effect.orDie);
                }),
              recovery: {
                checkRouteAvailability: () =>
                  Effect.succeed({
                    status: "available" as const,
                    retryAt: null,
                    budgetConfirmed: true,
                    budgetBucket: "gemini-weekly",
                    source: "cliproxy" as const,
                  }),
                watchRouteAvailability: (_sources, _route, onUpdate) =>
                  Effect.gen(function* () {
                    pushUpdate = onUpdate ?? (() => Effect.void);
                    yield* Deferred.succeed(watchStarted, undefined);
                    yield* Deferred.await(releaseAvailable);
                    return "available" as const;
                  }),
              },
            }),
          ),
        );
      }).pipe(Effect.scoped),
  );

  it.effect(
    "proactively polls CLIProxyAPI every 15 minutes deduplicated per route and wakes sibling threads without stranding",
    () =>
      Effect.gen(function* () {
        const startMs = Date.parse("2026-12-23T12:00:00.000Z");
        yield* TestClock.setTime(startMs);
        const startAt = DateTime.makeUnsafe(startMs);
        const farReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 6 * 60 * 60_000));
        const updatedReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 4 * 60 * 60_000));
        const probeCalls: Array<string> = [];
        const resumed: Array<string> = [];
        let pollState: "unavailable" | "available" = "unavailable";

        yield* Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          // Two sibling threads on the same route (one with far reset, one with stripped agy resetAt: null).
          const a = yield* seedTimedCandidate({
            sink,
            name: "poll-a",
            now: startAt,
            resetAt: farReset,
            source: "provider",
          });
          const b = yield* seedTimedCandidate({
            sink,
            name: "poll-b",
            now: startAt,
            resetAt: null,
            autoResume: false,
          });
          // Different Antigravity budget bucket (3P Claude).
          const c = yield* seedTimedCandidate({
            sink,
            name: "poll-claude",
            now: startAt,
            resetAt: farReset,
            model: "claude-opus-5-5",
            source: "provider",
          });
          const sweep = yield* makeSweep;

          // Sweep 1: probes poll-b to arm the no-reset agy thread and schedules the 15-minute poll.
          yield* sweep();
          const bAfterArm = yield* projections.getThreadProjection(b.thread.id);
          assert.equal(bAfterArm?.thread.limitRecovery?.autoResume, true);
          assert.equal(bAfterArm?.thread.limitRecovery?.resetAt, updatedReset);
          assert.deepEqual(probeCalls, ["antigravity:gemini-4-neon-high"]);
          assert.lengthOf(resumed, 0);

          // 5 minutes later: within 15-minute poll interval -> zero extra probes.
          yield* TestClock.adjust("5 minutes");
          yield* sweep();
          assert.lengthOf(probeCalls, 1);

          // At 15 minutes: Gemini quota recovers while 3P Claude remains unavailable with updated ETA!
          // Both Gemini threads share one deduplicated proactive poll, 3P Claude gets its own poll,
          // and dispatching poll-a performs one fresh unmemoized live probe right before dispatch.
          pollState = "available";
          yield* TestClock.adjust("10 minutes");
          yield* sweep();
          assert.deepEqual(probeCalls.slice(1), [
            "antigravity:gemini-4-neon-high",
            "antigravity:claude-opus-5-5-high",
            "antigravity:gemini-4-neon-high",
          ]);
          // First Gemini sibling resumes immediately; second waits 10s spacing without being stranded.
          assert.deepEqual(resumed, [a.thread.id]);
          const cAfterPoll = yield* projections.getThreadProjection(c.thread.id);
          assert.equal(cAfterPoll?.thread.limitRecovery?.resetAt, updatedReset);
          assert.equal(cAfterPoll?.thread.limitRecovery?.source, "cliproxy");
          yield* TestClock.adjust("10 seconds");
          yield* sweep();
          assert.deepEqual(resumed, [a.thread.id, b.thread.id]);
          // 3P Claude thread stays waiting on its separate budget!
          assert.notInclude(resumed, c.thread.id);
        }).pipe(
          Effect.provide(
            makeProxySweepLayer({
              name: "proactive-poll-15m",
              onDispatch: (command, sink, projections) =>
                Effect.gen(function* () {
                  if (command.type === "thread.metadata.update" && command.limitRecovery) {
                    const existing = (yield* projections
                      .getThreadProjection(command.threadId)
                      .pipe(Effect.orDie))!;
                    yield* sink
                      .write({
                        events: [
                          {
                            id: EventId.make(`event:arm:${command.threadId}:${command.commandId}`),
                            type: "thread.metadata-updated",
                            threadId: command.threadId,
                            providerInstanceId: existing.thread.providerInstanceId,
                            occurredAt: yield* DateTime.now,
                            payload: {
                              ...existing.thread,
                              limitRecovery: {
                                runId: command.limitRecovery.runId,
                                resetAt: command.limitRecovery.resetAt,
                                ...(command.limitRecovery.source
                                  ? { source: command.limitRecovery.source }
                                  : {}),
                                ...(command.limitRecovery.budgetBucket !== undefined
                                  ? { budgetBucket: command.limitRecovery.budgetBucket }
                                  : {}),
                                autoResume: command.limitRecovery.autoResume ?? true,
                                requestId: command.commandId,
                              },
                            },
                          },
                        ],
                      })
                      .pipe(Effect.orDie);
                    return;
                  }
                  if (command.type !== "message.dispatch") return;
                  resumed.push(command.threadId);
                  const at = yield* DateTime.now;
                  yield* sink
                    .write({
                      events: [
                        runEvent(
                          `event:resumed:${command.threadId}`,
                          "run.created",
                          makeRun(command.threadId, RunId.make(`resumed:${command.threadId}`), at, {
                            ordinal: 2,
                            status: "running",
                          }),
                          at,
                        ),
                      ],
                    })
                    .pipe(Effect.orDie);
                }),
              recovery: {
                checkRouteAvailability: (_sources, route) =>
                  Effect.sync(() => {
                    probeCalls.push(`${route.provider}:${route.model}`);
                    if (route.model === "gemini-4-neon-high" && pollState === "available") {
                      return {
                        status: "available" as const,
                        retryAt: null,
                        budgetConfirmed: true,
                        budgetBucket: "gemini-weekly",
                        source: "cliproxy" as const,
                      };
                    }
                    return {
                      status: "unavailable" as const,
                      retryAt: updatedReset,
                      budgetConfirmed: false,
                      budgetBucket:
                        route.model === "claude-opus-5-5-high" ? "claude" : "gemini-weekly",
                      source: "cliproxy" as const,
                    };
                  }),
              },
            }),
          ),
        );
      }).pipe(Effect.scoped),
  );

  it.effect(
    "never resumes when incompatible or unprobed accounts report unverified/plan-ineligible/unconfirmed status and clears stale resetAt to null",
    () =>
      Effect.gen(function* () {
        const startMs = Date.parse("2026-12-23T12:00:00.000Z");
        yield* TestClock.setTime(startMs);
        const startAt = DateTime.makeUnsafe(startMs);
        const initialReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 60_000));
        const resumed: Array<string> = [];
        let probeResult: CliproxyRecovery.RouteAvailabilityResult = {
          status: "unavailable",
          retryAt: null,
          budgetConfirmed: false,
          reason: "model_not_supported_by_plan",
          eligibleCredentials: 0,
          source: "cliproxy",
        };
        let pushWatchUpdate:
          | ((update: CliproxyRecovery.RouteAvailabilityResult) => Effect.Effect<void>)
          | undefined;
        const watchStarted = yield* Deferred.make<void>();

        yield* Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          const { thread } = yield* seedTimedCandidate({
            sink,
            name: "incompatible-account",
            now: startAt,
            resetAt: initialReset,
            source: "provider",
          });
          const sweep = yield* makeSweep;

          // Sweep 1 opens SSE watch while resetAt is still in the future.
          yield* sweep();
          yield* Deferred.await(watchStarted);
          assert.lengthOf(resumed, 0);

          // Direct SSE waiting update with model_not_supported_by_plan clears resetAt to null instead of faking +15m.
          yield* pushWatchUpdate!({
            status: "unavailable",
            retryAt: null,
            budgetConfirmed: false,
            reason: "model_not_supported_by_plan",
            eligibleCredentials: 0,
            source: "cliproxy",
          });
          const afterSse = yield* projections.getThreadProjection(thread.id);
          assert.isNull(afterSse?.thread.limitRecovery?.resetAt);
          assert.equal(afterSse?.thread.limitRecovery?.source, "cliproxy");

          // Advance well past original resetAt across unverified_credentials, no_eligible_credentials,
          // and legacy available-with-budgetConfirmed:false -> NEVER resumes!
          for (const nextProbe of [
            {
              status: "unavailable" as const,
              retryAt: null,
              budgetConfirmed: false,
              reason: "unverified_credentials",
              source: "cliproxy" as const,
            },
            {
              status: "unavailable" as const,
              retryAt: null,
              budgetConfirmed: false,
              reason: "no_eligible_credentials",
              eligibleCredentials: 0,
              source: "cliproxy" as const,
            },
            {
              status: "available" as const,
              retryAt: null,
              budgetConfirmed: false,
              source: "cliproxy" as const,
            },
          ]) {
            probeResult = nextProbe;
            yield* TestClock.adjust("20 minutes");
            yield* sweep();
            assert.lengthOf(resumed, 0);
            const current = yield* projections.getThreadProjection(thread.id);
            assert.isNull(current?.thread.limitRecovery?.resetAt);
          }
        }).pipe(
          Effect.provide(
            makeProxySweepLayer({
              name: "incompatible-unprobed-account",
              onDispatch: (command) =>
                Effect.sync(() => {
                  if (command.type === "message.dispatch") resumed.push(command.threadId);
                }),
              recovery: {
                checkRouteAvailability: () => Effect.sync(() => probeResult),
                watchRouteAvailability: (_sources, _route, onUpdate) =>
                  Effect.gen(function* () {
                    pushWatchUpdate = onUpdate;
                    yield* Deferred.succeed(watchStarted, undefined);
                    return yield* Effect.never;
                  }),
              },
            }),
          ),
        );
      }).pipe(Effect.scoped),
  );

  it.effect(
    "live-verifies every sibling before dispatch and invalidates/re-arms stale SSE available watch when quota exhausts after thread #1 resumes",
    () =>
      Effect.gen(function* () {
        const startMs = Date.parse("2026-12-23T12:00:00.000Z");
        yield* TestClock.setTime(startMs);
        const startAt = DateTime.makeUnsafe(startMs);
        const farReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 6 * 60 * 60_000));
        const exhaustedReset = DateTime.formatIso(DateTime.makeUnsafe(startMs + 4 * 60 * 60_000));
        const firstWatchStarted = yield* Deferred.make<void>();
        const releaseFirstWatch = yield* Deferred.make<void>();
        const secondWatchStarted = yield* Deferred.make<void>();
        let watchCount = 0;
        let liveProbeCount = 0;
        const resumed: Array<string> = [];

        yield* Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          const first = yield* seedTimedCandidate({
            sink,
            name: "sibling-1",
            now: startAt,
            resetAt: farReset,
            source: "provider",
          });
          const second = yield* seedTimedCandidate({
            sink,
            name: "sibling-2",
            now: startAt,
            resetAt: farReset,
            source: "provider",
          });
          const sweep = yield* makeSweep;

          // Sweep 1 opens the direct SSE watch for both siblings.
          yield* sweep();
          yield* Deferred.await(firstWatchStarted);
          assert.equal(watchCount, 1);

          // SSE watch fires `available` once -> sweep 2 live-probes and resumes sibling-1 ONLY.
          yield* Deferred.succeed(releaseFirstWatch, undefined);
          yield* Effect.yieldNow;
          yield* sweep();
          assert.deepEqual(resumed, [first.thread.id]);
          assert.equal(liveProbeCount, 1);

          // 10s spacing passes -> sweep 3 live-probes before sibling-2, sees quota_exhausted (budget_confirmed:false).
          // Sibling-2 MUST NOT resume, ETA updates to exhaustedReset, and a fresh SSE watch is re-armed!
          yield* TestClock.adjust("10 seconds");
          yield* sweep();
          assert.deepEqual(resumed, [first.thread.id]);
          assert.equal(liveProbeCount, 2);
          yield* Deferred.await(secondWatchStarted);
          assert.equal(watchCount, 2);
          const secondAfter = yield* projections.getThreadProjection(second.thread.id);
          assert.equal(secondAfter?.thread.limitRecovery?.resetAt, exhaustedReset);
          assert.equal(secondAfter?.thread.limitRecovery?.source, "cliproxy");
        }).pipe(
          Effect.provide(
            makeProxySweepLayer({
              name: "live-verify-rearm-watch",
              onDispatch: (command, sink) =>
                Effect.gen(function* () {
                  if (command.type !== "message.dispatch") return;
                  resumed.push(command.threadId);
                  const at = yield* DateTime.now;
                  yield* sink
                    .write({
                      events: [
                        runEvent(
                          `event:resumed:${command.threadId}`,
                          "run.created",
                          makeRun(command.threadId, RunId.make(`resumed:${command.threadId}`), at, {
                            ordinal: 2,
                            status: "running",
                          }),
                          at,
                        ),
                      ],
                    })
                    .pipe(Effect.orDie);
                }),
              recovery: {
                checkRouteAvailability: () =>
                  Effect.sync(() => {
                    liveProbeCount += 1;
                    if (liveProbeCount === 1) {
                      return {
                        status: "available" as const,
                        retryAt: null,
                        budgetConfirmed: true,
                        confirmedAvailableCredentials: 1,
                        budgetBucket: "gemini-weekly",
                        source: "cliproxy" as const,
                      };
                    }
                    return {
                      status: "unavailable" as const,
                      retryAt: exhaustedReset,
                      budgetConfirmed: false,
                      confirmedAvailableCredentials: 0,
                      reason: "quota_exhausted",
                      budgetBucket: "gemini-weekly",
                      source: "cliproxy" as const,
                    };
                  }),
                watchRouteAvailability: () =>
                  Effect.gen(function* () {
                    watchCount += 1;
                    if (watchCount === 1) {
                      yield* Deferred.succeed(firstWatchStarted, undefined);
                      yield* Deferred.await(releaseFirstWatch);
                      return "available" as const;
                    }
                    yield* Deferred.succeed(secondWatchStarted, undefined);
                    return yield* Effect.never;
                  }),
              },
            }),
          ),
        );
      }).pipe(Effect.scoped),
  );

  it.effect(
    "scopes hubs per provider endpoint, never blind-resumes proxied threads on unknown, and preserves timer resume for direct native instances",
    () =>
      Effect.gen(function* () {
        const startMs = Date.parse("2026-12-23T12:00:00.000Z");
        yield* TestClock.setTime(startMs);
        const startAt = DateTime.makeUnsafe(startMs);
        const startIso = DateTime.formatIso(startAt);
        const resetAt = DateTime.formatIso(DateTime.makeUnsafe(startMs + 60_000));
        const claudeDriver = ProviderDriverKind.make("claudeAgent");
        const proxiedId = ProviderInstanceId.make("claude-proxied");
        const nativeId = ProviderInstanceId.make("claude-native");
        const probedUrlsByCall: Array<ReadonlyArray<string>> = [];
        const resumed: Array<string> = [];

        const makeProvider = (
          instanceId: ProviderInstanceId,
          endpoint?: string,
        ): ServerProvider => ({
          instanceId,
          driver: claudeDriver,
          enabled: true,
          installed: true,
          version: "1.0.0",
          status: "ready",
          auth: {
            status: "authenticated",
            ...(endpoint === undefined ? {} : { type: "customEndpoint", endpoint }),
          },
          checkedAt: startIso,
          models: [
            { slug: "claude-opus-5-5", name: "Claude Opus", isCustom: false, capabilities: null },
          ],
          slashCommands: [],
          skills: [],
        });

        yield* Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const proxied = yield* seedTimedCandidate({
            sink,
            name: "proxied-claude",
            now: startAt,
            resetAt,
            providerInstanceId: proxiedId,
            model: "claude-opus-5-5",
            source: "provider",
          });
          const native = yield* seedTimedCandidate({
            sink,
            name: "native-claude",
            now: startAt,
            resetAt,
            providerInstanceId: nativeId,
            model: "claude-opus-5-5",
            source: "provider",
          });
          const sweep = yield* makeSweep;

          // Advance past resetAt while CLIProxyAPI hub-a returns `unknown` (temporarily offline).
          yield* TestClock.adjust("1 minute");
          yield* sweep();

          // Direct native instance MUST resume on timer; proxied instance MUST NOT blind-resume!
          assert.deepEqual(resumed, [native.thread.id]);
          assert.notInclude(resumed, proxied.thread.id);
          // Proxied instance probed ONLY its matching hub-a endpoint, never hub-b!
          assert.deepEqual(probedUrlsByCall, [["https://hub-a.test"]]);
        }).pipe(
          Effect.provide(
            makeProxySweepLayer({
              name: "endpoint-scope-and-native-timer",
              providers: [makeProvider(proxiedId, "https://hub-a.test"), makeProvider(nativeId)],
              settings: {
                providerInstances: {
                  [proxiedId]: { driver: claudeDriver },
                  [nativeId]: { driver: claudeDriver },
                },
                usageLimitSources: {
                  [UsageLimitSourceId.make("hub-a")]: {
                    kind: "cliproxy" as const,
                    url: "https://hub-a.test",
                    managementKey: "key-a",
                    enabled: true,
                  },
                  [UsageLimitSourceId.make("hub-b")]: {
                    kind: "cliproxy" as const,
                    url: "https://hub-b.test",
                    managementKey: "key-b",
                    enabled: true,
                  },
                },
              },
              onDispatch: (command, sink) =>
                Effect.gen(function* () {
                  if (command.type !== "message.dispatch") return;
                  resumed.push(command.threadId);
                  const at = yield* DateTime.now;
                  yield* sink
                    .write({
                      events: [
                        runEvent(
                          `event:resumed:${command.threadId}`,
                          "run.created",
                          makeRun(command.threadId, RunId.make(`resumed:${command.threadId}`), at, {
                            ordinal: 2,
                            status: "running",
                          }),
                          at,
                        ),
                      ],
                    })
                    .pipe(Effect.orDie);
                }),
              recovery: {
                checkRouteAvailability: (sources) =>
                  Effect.sync(() => {
                    probedUrlsByCall.push(sources.map((source) => source.url));
                    return {
                      status: "unknown" as const,
                      retryAt: null,
                      source: "cliproxy" as const,
                    };
                  }),
              },
            }),
          ),
        );
      }).pipe(Effect.scoped),
  );
});

describe("usage_limited delegated subthread lifecycle, settlement sweep, and stale-wake guard", () => {
  it.effect(
    "keeps usage-limited delegated subthread alive with usage_limited status + ETA, zero premature failed wake, zero settlement warnings, seamless resume, and guards stale failed wakes",
    () =>
      Effect.gen(function* () {
        const driver = ProviderDriverKind.make("claudeAgent");
        const instanceId = ProviderInstanceId.make("claudeAgent");
        const modelSelection = { instanceId, model: "claude-opus-5-5" };
        const cwd = yield* checkpointWorkspace("usage-limited-subthread-lifecycle");
        const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
        const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
          instanceId,
          driver,
          model: modelSelection.model,
          cwd,
          capabilities: ClaudeProviderCapabilities,
          turns,
        });
        const sweeps = new Map<string, Effect.Effect<void>>();
        const warnings: Array<string> = [];
        const base = McpToolkitSupport.makeMcpTestBaseLayer({
          prefix: "t3-usage-limited-lifecycle-",
          name: "usage-limited-lifecycle",
          adapterRegistry: ProviderAdapterRegistry.layerSingle(adapter),
          settings: { autoResumeLimitedThreads: true },
          enableContinuations: true,
          environmentDescriptor: descriptorOf(
            EnvironmentId.make("environment:usage-limited-lifecycle"),
            "Usage Limited Lifecycle",
          ),
        });
        const settlementStubs = Layer.mergeAll(
          Layer.succeed(GitManager.GitManager, {
            branchPullRequest: () => Effect.succeed(null),
            invalidateStatus: () => Effect.void,
          } as unknown as GitManager.GitManager["Service"]),
          Layer.succeed(PullRequestService.PullRequestService, {
            subscribeMerges: Effect.succeed(Stream.empty),
            subscribeRefreshes: Effect.succeed(Stream.empty),
          } as unknown as PullRequestService.PullRequestService["Service"]),
          Layer.succeed(RepositoryIdentityResolver.RepositoryIdentityResolver, {
            resolve: () => Effect.succeed(null),
          } as unknown as RepositoryIdentityResolver.RepositoryIdentityResolver["Service"]),
          Layer.succeed(TerminalManager.TerminalManager, {
            hasActiveSubprocess: () => Effect.succeed(false),
          } as unknown as TerminalManager.TerminalManager["Service"]),
          Layer.succeed(ProjectSetupScriptRunner.ProjectSetupScriptRunner, {
            runForThread: () => Effect.succeed({ status: "skipped" }),
          } as unknown as ProjectSetupScriptRunner.ProjectSetupScriptRunner["Service"]),
          Layer.succeed(PendingSettleScripts.PendingSettleScripts, {
            unstarted: [],
            isQueued: () => false,
            settle: () => Effect.void,
          } as unknown as PendingSettleScripts.PendingSettleScripts["Service"]),
          FileSystem.layerNoop({
            exists: () => Effect.succeed(false),
          }),
          Path.layer,
          Layer.succeed(
            SecureRandom.SecureRandom,
            SecureRandom.make((size) => new Uint8Array(size).fill(1)),
          ),
        );
        const warningCapture = Logger.layer([
          Logger.make((options) => {
            if (options.logLevel === "Warn") {
              warnings.push(String(options.message));
            }
          }),
        ]);
        const layerTest = Layer.merge(
          OrchestratorMcpService.layer,
          UsageLimitRecoveryWorker.layer.pipe(
            Layer.provide(
              Layer.succeed(Scheduler.Scheduler, {
                register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
                  Effect.gen(function* () {
                    const context = yield* Effect.context<R>();
                    sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
                  }),
              }),
            ),
          ),
        ).pipe(
          Layer.provideMerge(settlementStubs),
          Layer.provideMerge(base),
          Layer.provideMerge(warningCapture),
        );

        yield* Effect.gen(function* () {
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const settlement = yield* ThreadSettlementService.make;
          yield* settlement.start();

          const parentThreadId = ThreadId.make("thread:usage-limited-parent");
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            eventSink
              .latestSequence()
              .pipe(
                Effect.flatMap((afterSequence) =>
                  orchestrator
                    .streamDomainEventsFrom(afterSequence)
                    .pipe(
                      Stream.filter(predicate),
                      Stream.take(1),
                      Stream.runDrain,
                      Effect.forkScoped,
                    ),
                ),
              );
          const turnRunning = () =>
            watch(
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
            );

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("ul-create-parent"),
            threadId: parentThreadId,
            projectId: ProjectId.make("project:usage-limited-lifecycle"),
            title: "Parent",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const parentRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("ul-start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:ul-start-parent"),
            text: "Delegate work",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(parentRunning);
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
          const parentTurn = (yield* orchestrator.getThreadProjection(parentThreadId))
            .providerTurns[0]!;
          const parentScripted = turns.find((entry) => entry.turn.threadId === parentThreadId)!;

          const childRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "delegated_task.request",
            commandId: CommandId.make("ul-delegate"),
            parentThreadId,
            parentRunId: parentRun.id,
            parentNodeId: parentRun.rootNodeId!,
            task: "Build feature",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          yield* Fiber.join(childRunning);

          // Complete the parent's initial turn so any terminal child wake would trigger a new parent run.
          const now0 = yield* DateTime.now;
          const parentCompleted = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === parentRun.id &&
              event.payload.status === "completed",
          );
          yield* Effect.forEach(
            [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...parentTurn, status: "completed", completedAt: now0 },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: parentTurn.providerThreadId,
                providerTurnId: parentTurn.id,
                runOrdinal: parentScripted.turn.runOrdinal,
                status: "completed",
                failure: null,
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(parentScripted.events, event),
            { discard: true },
          );
          yield* Fiber.join(parentCompleted);
          yield* worker.drain();

          const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
          const childThreadId = task.childThreadId!;
          const childScripted = turns.find((entry) => entry.turn.threadId === childThreadId)!;
          const childTurn1 = (yield* orchestrator.getThreadProjection(childThreadId))
            .providerTurns[0]!;
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:usage-limited-lifecycle"),
            requestNamespace: "provider-session:ul",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:ul",
              providerInstanceId: instanceId,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };

          // Child Run 1 hits a usage limit with resetAt 10 minutes ahead.
          const now1 = yield* DateTime.now;
          const resetAt = DateTime.formatIso(DateTime.add(now1, { minutes: 10 }));
          const childFailed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === childScripted.turn.runId &&
              event.payload.status === "failed",
          );
          yield* Effect.forEach(
            [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...childTurn1, status: "failed", completedAt: now1 },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: childTurn1.providerThreadId,
                providerTurnId: childTurn1.id,
                runOrdinal: childScripted.turn.runOrdinal,
                failureItemOrdinal: 1,
                status: "failed",
                failure: {
                  class: "usage_limit",
                  message: "Claude usage limit reached.",
                  code: null,
                  retryable: null,
                  resetAt,
                },
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(childScripted.events, event),
            { discard: true },
          );
          yield* Fiber.join(childFailed);
          yield* worker.drain();
          yield* sweeps.get("usage-limit-recovery")!;
          yield* worker.drain();
          yield* settlement.drain;

          // 1. Parent did NOT receive a terminal [failed] wake!
          const parentWhileLimited = yield* orchestrator.getThreadProjection(parentThreadId);
          assert.lengthOf(parentWhileLimited.runs, 1);
          assert.equal(parentWhileLimited.subagents[0]?.status, "usage_limited");
          assert.equal(parentWhileLimited.subagents[0]?.usageLimit?.resumeAt, resetAt);

          // 2. Settlement sweep logged ZERO warnings for the usage-limited delegated thread!
          assert.deepEqual(
            warnings.filter((message) => message.includes("automatic thread settlement skipped")),
            [],
          );

          // 3. MCP task_status, t3_thread_read, and t3_thread_list expose usage_limited + resumeAt!
          const taskStatus = yield* service.taskStatus(scope, task.id);
          assert.equal(taskStatus.status, "usage_limited");
          assert.equal(taskStatus.workState, "usage_limited");
          assert.equal(taskStatus.usageLimit?.resumeAt, resetAt);
          assert.equal(taskStatus.usageLimit?.model, modelSelection.model);

          const threadRead = yield* service.readThread(scope, { threadId: childThreadId });
          assert.equal(threadRead.thread.status, "usage_limited");
          assert.equal(threadRead.thread.usageLimit?.resumeAt, resetAt);
          assert.equal(threadRead.recentRuns[0]?.status, "usage_limited");
          assert.equal(threadRead.recentRuns[0]?.usageLimit?.resumeAt, resetAt);

          const listedLimited = yield* service.listThreads(scope, {
            allProjects: true,
            includeSubagents: true,
            statuses: ["usage_limited"],
          });
          const listedChild = listedLimited.threads.find(
            (entry) => entry.threadId === childThreadId,
          );
          assert.isDefined(listedChild);
          assert.equal(listedChild?.status, "usage_limited");
          assert.equal(listedChild?.usageLimit?.resumeAt, resetAt);

          // 4. Advance 10 minutes: auto-resume wakes child -> transitions back to running!
          const childRun2Started = yield* turnRunning();
          yield* TestClock.adjust("10 minutes");
          yield* sweeps.get("usage-limit-recovery")!;
          yield* worker.drain();
          yield* Fiber.join(childRun2Started);
          yield* worker.drain();

          const statusRunning = yield* service.taskStatus(scope, task.id);
          assert.equal(statusRunning.status, "running");
          assert.equal(statusRunning.workState, "working");
          assert.isUndefined(statusRunning.usageLimit);

          // 5. Stale-wake guard: because no failed delivery was ever armed, a stale delegatedCompletion
          // dispatch is rejected; and even if a legacy [failed] delivery was already queued before
          // auto-resume, Layer 3 strips the superseded task without waking the parent!
          const staleRejected = yield* orchestrator
            .dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("ul-stale-failed-wake"),
              threadId: parentThreadId,
              messageId: MessageId.make("message:ul-stale-failed-wake"),
              text: "[failed] Child run 1 hit usage limit",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              delegatedCompletion: {
                parentRunId: parentRun.id,
                generation: 1,
                taskIds: [task.id],
              },
              createdBy: "agent",
              creationSource: "server",
            })
            .pipe(Effect.flip);
          assert.instanceOf(staleRejected, Orchestrator.OrchestratorDispatchError);
          assert.lengthOf((yield* orchestrator.getThreadProjection(parentThreadId)).runs, 1);

          // Simulate the prod edge case: a pre-existing [failed] delivery from Run 1 arrives AFTER
          // Run 2 already auto-resumed (`usageLimitContinuationOfRunId: run1.id`) and is running.
          const staleMessageId = MessageId.make("message:ul-legacy-stale-failed-delivery");
          const currentParentBeforeLegacy = yield* orchestrator.getThreadProjection(parentThreadId);
          const staleNow = yield* DateTime.now;
          yield* eventSink.write({
            events: [
              {
                id: EventId.make("event:ul-legacy-stale-task"),
                type: "subagent.updated",
                threadId: parentThreadId,
                runId: parentRun.id,
                nodeId: task.id,
                driver,
                occurredAt: staleNow,
                payload: {
                  ...currentParentBeforeLegacy.subagents[0]!,
                  status: "failed",
                  completionDelivery: { state: "claimed", observedByRunId: null },
                  updatedAt: staleNow,
                },
              },
              {
                id: EventId.make("event:ul-legacy-stale-delivery"),
                type: "run.updated",
                threadId: parentThreadId,
                runId: parentRun.id,
                occurredAt: staleNow,
                payload: {
                  ...currentParentBeforeLegacy.runs[0]!,
                  delegatedCompletion: {
                    disposition: "open",
                    nextGeneration: 100,
                    delivery: {
                      generation: 99,
                      messageId: staleMessageId,
                      taskIds: [task.id],
                    },
                  },
                },
              },
            ],
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("ul-legacy-stale-delivery-dispatch"),
            threadId: parentThreadId,
            messageId: staleMessageId,
            text: "[failed] Child run 1 hit usage limit",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            delegatedCompletion: {
              parentRunId: parentRun.id,
              generation: 99,
              taskIds: [task.id],
            },
            createdBy: "agent",
            creationSource: "server",
          });
          yield* worker.drain();
          const parentAfterStaleGuard = yield* orchestrator.getThreadProjection(parentThreadId);
          assert.lengthOf(parentAfterStaleGuard.runs, 1);
          assert.isFalse(
            parentAfterStaleGuard.messages.some((message) => message.id === staleMessageId),
          );
          assert.equal(parentAfterStaleGuard.subagents[0]?.status, "running");

          // 6. Child Run 2 completes cleanly -> parent finally receives the [completed] wake!
          const childScripted2 = turns.findLast((entry) => entry.turn.threadId === childThreadId)!;
          const childTurn2 = (yield* orchestrator.getThreadProjection(
            childThreadId,
          )).providerTurns.at(-1)!;
          const parentWakeCreated = yield* watch(
            (event) => event.type === "run.created" && event.threadId === parentThreadId,
          );
          const parentWakeRunning = yield* turnRunning();
          const now2 = yield* DateTime.now;
          yield* Effect.forEach(
            [
              {
                type: "turn_item.updated",
                driver,
                turnItem: {
                  id: TurnItemId.make("item:child-run2-answer"),
                  threadId: childThreadId,
                  runId: childScripted2.turn.runId,
                  nodeId: null,
                  providerThreadId: childTurn2.providerThreadId,
                  providerTurnId: childTurn2.id,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 1,
                  status: "completed",
                  title: null,
                  startedAt: now2,
                  completedAt: now2,
                  updatedAt: now2,
                  type: "assistant_message",
                  messageId: MessageId.make("message:child-run2-answer"),
                  text: "Feature implemented.",
                  streaming: false,
                },
              },
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...childTurn2, status: "completed", completedAt: now2 },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: childTurn2.providerThreadId,
                providerTurnId: childTurn2.id,
                runOrdinal: childScripted2.turn.runOrdinal,
                status: "completed",
                failure: null,
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(childScripted2.events, event),
            { discard: true },
          );
          yield* worker.drain();
          yield* Fiber.join(parentWakeCreated);
          yield* worker.drain();
          yield* Fiber.join(parentWakeRunning);
          yield* worker.drain();

          const parentFinal = yield* orchestrator.getThreadProjection(parentThreadId);
          assert.equal(parentFinal.subagents[0]?.status, "completed");
          assert.isAbove(parentFinal.runs.length, 1);
          const finalStatus = yield* service.taskStatus(scope, task.id);
          assert.equal(finalStatus.status, "completed");
          assert.equal(finalStatus.workState, "result_available");
        }).pipe(Effect.provide(layerTest));
      }).pipe(Effect.scoped),
  );

  it.effect(
    "disarming auto-resume on a usage_limited delegated child finalizes it as failed and wakes parent",
    () =>
      Effect.gen(function* () {
        const driver = ProviderDriverKind.make("claudeAgent");
        const instanceId = ProviderInstanceId.make("claudeAgent");
        const modelSelection = { instanceId, model: "claude-opus-5-5" };
        const cwd = yield* checkpointWorkspace("usage-limited-disarm");
        const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
        const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
          instanceId,
          driver,
          model: modelSelection.model,
          cwd,
          capabilities: ClaudeProviderCapabilities,
          turns,
        });
        const sweeps = new Map<string, Effect.Effect<void>>();
        const base = McpToolkitSupport.makeMcpTestBaseLayer({
          prefix: "t3-usage-limited-disarm-",
          name: "usage-limited-disarm",
          adapterRegistry: ProviderAdapterRegistry.layerSingle(adapter),
          settings: { autoResumeLimitedThreads: true },
          enableContinuations: true,
          environmentDescriptor: descriptorOf(
            EnvironmentId.make("environment:usage-limited-disarm"),
            "Usage Limited Disarm",
          ),
        });
        const layerTest = Layer.merge(
          OrchestratorMcpService.layer,
          UsageLimitRecoveryWorker.layer.pipe(
            Layer.provide(
              Layer.succeed(Scheduler.Scheduler, {
                register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
                  Effect.gen(function* () {
                    const context = yield* Effect.context<R>();
                    sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
                  }),
              }),
            ),
          ),
        ).pipe(Layer.provideMerge(base));

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const parentThreadId = ThreadId.make("thread:ul-disarm-parent");
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            eventSink
              .latestSequence()
              .pipe(
                Effect.flatMap((afterSequence) =>
                  orchestrator
                    .streamDomainEventsFrom(afterSequence)
                    .pipe(
                      Stream.filter(predicate),
                      Stream.take(1),
                      Stream.runDrain,
                      Effect.forkScoped,
                    ),
                ),
              );
          const turnRunning = () =>
            watch(
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
            );

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("ul-disarm-create-parent"),
            threadId: parentThreadId,
            projectId: ProjectId.make("project:usage-limited-disarm"),
            title: "Parent",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const parentRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("ul-disarm-start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:ul-disarm-start-parent"),
            text: "Delegate work",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(parentRunning);
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
          const parentTurn = (yield* orchestrator.getThreadProjection(parentThreadId))
            .providerTurns[0]!;
          const parentScripted = turns.find((entry) => entry.turn.threadId === parentThreadId)!;

          const childRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "delegated_task.request",
            commandId: CommandId.make("ul-disarm-delegate"),
            parentThreadId,
            parentRunId: parentRun.id,
            parentNodeId: parentRun.rootNodeId!,
            task: "Audit logs",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          });
          yield* worker.drain();
          yield* Fiber.join(childRunning);

          const now0 = yield* DateTime.now;
          const parentCompleted = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === parentRun.id &&
              event.payload.status === "completed",
          );
          yield* Effect.forEach(
            [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...parentTurn, status: "completed", completedAt: now0 },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: parentTurn.providerThreadId,
                providerTurnId: parentTurn.id,
                runOrdinal: parentScripted.turn.runOrdinal,
                status: "completed",
                failure: null,
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(parentScripted.events, event),
            { discard: true },
          );
          yield* Fiber.join(parentCompleted);
          yield* worker.drain();

          const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
          const childThreadId = task.childThreadId!;
          const childScripted = turns.find((entry) => entry.turn.threadId === childThreadId)!;
          const childTurn1 = (yield* orchestrator.getThreadProjection(childThreadId))
            .providerTurns[0]!;
          const now1 = yield* DateTime.now;
          const resetAt = DateTime.formatIso(DateTime.add(now1, { minutes: 10 }));
          const childFailed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === childScripted.turn.runId &&
              event.payload.status === "failed",
          );
          yield* Effect.forEach(
            [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...childTurn1, status: "failed", completedAt: now1 },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: childTurn1.providerThreadId,
                providerTurnId: childTurn1.id,
                runOrdinal: childScripted.turn.runOrdinal,
                failureItemOrdinal: 1,
                status: "failed",
                failure: {
                  class: "usage_limit",
                  message: "Claude usage limit reached.",
                  code: null,
                  retryable: null,
                  resetAt,
                },
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(childScripted.events, event),
            { discard: true },
          );
          yield* Fiber.join(childFailed);
          yield* worker.drain();
          yield* sweeps.get("usage-limit-recovery")!;
          yield* worker.drain();

          assert.equal(
            (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]?.status,
            "usage_limited",
          );
          assert.lengthOf((yield* orchestrator.getThreadProjection(parentThreadId)).runs, 1);

          // User disables auto-resume on the child thread -> transitions to failed & wakes parent!
          const parentWakeCreated = yield* watch(
            (event) => event.type === "run.created" && event.threadId === parentThreadId,
          );
          const parentWakeRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("ul-disarm-off"),
            threadId: childThreadId,
            limitRecovery: {
              runId: childScripted.turn.runId,
              resetAt,
              autoResume: false,
            },
          });
          yield* Fiber.join(parentWakeCreated);
          yield* worker.drain();
          yield* Fiber.join(parentWakeRunning);
          yield* worker.drain();

          const parentAfterDisarm = yield* orchestrator.getThreadProjection(parentThreadId);
          assert.equal(parentAfterDisarm.subagents[0]?.status, "failed");
          assert.isNull(parentAfterDisarm.subagents[0]?.usageLimit ?? null);
          assert.isAbove(parentAfterDisarm.runs.length, 1);
        }).pipe(Effect.provide(layerTest));
      }).pipe(Effect.scoped),
  );
});
