import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
  UsageLimitSourceId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ServerCommand,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CliproxyRecovery from "../usage/CliproxyRecovery.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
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
import { makeSweep } from "./UsageLimitRecoveryWorker.ts";

const makeCliproxyTestLayer = (overrides: Partial<CliproxyRecovery.CliproxyRecovery["Service"]>) =>
  Layer.succeed(CliproxyRecovery.CliproxyRecovery, {
    lookup: () => Effect.succeed("waiting" as const),
    watch: () => Effect.succeed("expired" as const),
    wait: () => Effect.succeed("expired" as const),
    waitForRoute: () => Effect.succeed("available" as const),
    ...overrides,
  });

const makeProxySweepLayer = (input: {
  readonly name: string;
  readonly onDispatch: (
    command: OrchestrationV2ServerCommand,
    sink: EventSink.EventSinkV2["Service"],
  ) => Effect.Effect<void>;
  readonly recovery: Partial<CliproxyRecovery.CliproxyRecovery["Service"]>;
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
      return ThreadManagement.ThreadManagementService.of({
        ...threads,
        dispatch: (command) =>
          input.onDispatch(command, sink).pipe(Effect.as({ sequence: 1, storedEvents: [] })),
      });
    }),
  ).pipe(Layer.provide(baseRuntime));
  return Layer.mergeAll(
    baseRuntime,
    interceptedThreads,
    makeCliproxyTestLayer(input.recovery),
    ServerSettings.layerTest(settings),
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
          recovery: { wait: () => Effect.succeed("available" as const) },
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
    { cancel: "after its limit", cancelStatus: "failed", resumed: false },
    { cancel: "as its limit lands", cancelStatus: "cancel_requested", resumed: false },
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
          adapterRegistry: ProviderAdapterRegistry.layerSingle(adapter),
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
          yield* orchestrator.dispatch({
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
          });
          const parentRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:start-parent"),
            text: "Delegate a review",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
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
          const sweep = Effect.andThen(
            Effect.suspend(() => sweeps.get("usage-limit-recovery")!),
            worker.drain(),
          );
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
          const now = yield* DateTime.now;
          const childFailed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === child.turn.runId &&
              event.payload.status === "failed",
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
                  resetAt: DateTime.formatIso(DateTime.add(now, { minutes: 1 })),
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
            yield* hitLimit;
          }
          yield* Fiber.join(childFailed);
          yield* worker.drain();
          yield* sweep;
          if (cancel === "after its limit") cancelled = yield* cancelTask;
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
          assert.deepEqual(
            childAfter.messages.flatMap((message) =>
              message.role === "user" ? [message.text] : [],
            ),
            resumed ? ["Review the change", "Continue where you left off."] : ["Review the change"],
          );
        }).pipe(Effect.provide(layerTest));
      }),
  );
});
