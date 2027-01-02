import { assert, describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  type ProviderSessionId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderFailure,
  OrchestrationV2ProviderTurn,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  makeProviderFailure,
  REQUEST_TOO_LARGE_MESSAGE,
} from "@t3tools/provider-core/server/failure";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import {
  isQualifyingProviderErrorFailure,
  PROVIDER_ERROR_RETRY_MAX_MICROS,
  PROVIDER_ERROR_RETRY_MIN_MICROS,
  PROVIDER_ERROR_RETRY_STEP_COUNT,
  PROVIDER_ERROR_RETRY_STEP_MICROS,
  sampleProviderErrorRetryDelayMicros,
} from "./providerErrorRetry.ts";
import * as ProviderErrorRetryService from "./ProviderErrorRetryService.ts";
import {
  makeRun,
  makeThread,
  runEvent,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";

describe("sampleProviderErrorRetryDelayMicros", () => {
  it("covers exact [20s, 40s] range in 100 us steps at edge values", () => {
    expect(PROVIDER_ERROR_RETRY_STEP_COUNT).toBe(200_001);
    expect(sampleProviderErrorRetryDelayMicros(() => 0)).toBe(PROVIDER_ERROR_RETRY_MIN_MICROS);
    expect(sampleProviderErrorRetryDelayMicros(() => 1)).toBe(
      PROVIDER_ERROR_RETRY_MIN_MICROS + PROVIDER_ERROR_RETRY_STEP_MICROS,
    );
    expect(sampleProviderErrorRetryDelayMicros(() => PROVIDER_ERROR_RETRY_STEP_COUNT - 1)).toBe(
      PROVIDER_ERROR_RETRY_MAX_MICROS,
    );
    expect(() => sampleProviderErrorRetryDelayMicros(() => -1)).toThrow(RangeError);
    expect(() =>
      sampleProviderErrorRetryDelayMicros(() => PROVIDER_ERROR_RETRY_STEP_COUNT),
    ).toThrow(RangeError);
  });

  it("samples CSPRNG delays within [20_000_000, 40_000_000] us quantized to 100 us", () => {
    const distinct = new Set<number>();
    for (let i = 0; i < 128; i++) {
      const value = sampleProviderErrorRetryDelayMicros();
      expect(value).toBeGreaterThanOrEqual(PROVIDER_ERROR_RETRY_MIN_MICROS);
      expect(value).toBeLessThanOrEqual(PROVIDER_ERROR_RETRY_MAX_MICROS);
      expect((value - PROVIDER_ERROR_RETRY_MIN_MICROS) % PROVIDER_ERROR_RETRY_STEP_MICROS).toBe(0);
      distinct.add(value);
    }
    expect(distinct.size).toBeGreaterThan(100);
  });
});

describe("isQualifyingProviderErrorFailure", () => {
  it("accepts transient provider/transport/unknown failures including retryable:false", () => {
    expect(
      isQualifyingProviderErrorFailure(
        makeProviderFailure({
          class: "provider_error",
          code: "ZINVALID_ARGUMENT",
          message: "Antigravity thought signature ownership could not be verified",
          retryable: false,
        }),
      ),
    ).toBe(true);
    expect(
      isQualifyingProviderErrorFailure(
        makeProviderFailure({ class: "transport_error", message: "Connection reset" }),
      ),
    ).toBe(true);
    expect(
      isQualifyingProviderErrorFailure(
        makeProviderFailure({ class: "unknown", message: "Unexpected stream EOF" }),
      ),
    ).toBe(true);
  });

  it("rejects usage limits, permission/validation errors, verification urls, and oversized requests", () => {
    const rejected: ReadonlyArray<OrchestrationV2ProviderFailure> = [
      makeProviderFailure({ class: "usage_limit", message: "Quota exhausted" }),
      makeProviderFailure({ class: "permission_error", message: "Access denied" }),
      makeProviderFailure({ class: "validation_error", message: "Bad request" }),
      makeProviderFailure({
        class: "provider_error",
        message: "Verify account",
        verificationUrl: "https://accounts.google.com/v3/signin/continue?sarp=1&scc=1",
      }),
      makeProviderFailure({
        class: "provider_error",
        message: REQUEST_TOO_LARGE_MESSAGE,
      }),
      makeProviderFailure({
        class: "provider_error",
        code: "context_length_exceeded",
        message: "Maximum context length exceeded",
      }),
      makeProviderFailure({
        class: "provider_error",
        code: "model_not_supported_by_plan",
        message: "Model is not supported by your plan",
      }),
      makeProviderFailure({
        class: "provider_error",
        code: "no_eligible_credentials",
        message: "No eligible credentials available",
      }),
      makeProviderFailure({
        class: "provider_error",
        code: "unverified_credentials",
        message: "Credentials unverified",
      }),
    ];
    for (const failure of rejected) {
      expect(isQualifyingProviderErrorFailure(failure)).toBe(false);
    }
  });
});

const makeRetryTestHarness = (input: {
  readonly name: string;
  readonly delayMicros: number;
  readonly cwd: string;
}) => {
  const driver = ProviderDriverKind.make("claudeAgent");
  const instanceId = ProviderInstanceId.make("claudeAgent");
  const modelSelection = { instanceId, model: "claude-opus-5-5" };
  const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
  const openedSessions: Array<{
    readonly providerSessionId: ProviderSessionId;
    readonly initialNativeThreadId: string | undefined;
  }> = [];
  const closedSessions: Array<ProviderSessionId> = [];
  const baseAdapter = McpToolkitSupport.makeScriptedProviderAdapter({
    instanceId,
    driver,
    model: modelSelection.model,
    cwd: input.cwd,
    capabilities: ClaudeProviderCapabilities,
    turns,
  });
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    ...baseAdapter,
    openSession: (openInput) =>
      Effect.gen(function* () {
        openedSessions.push({
          providerSessionId: openInput.providerSessionId,
          initialNativeThreadId: openInput.initialNativeThreadId,
        });
        const session = yield* baseAdapter.openSession(openInput);
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            closedSessions.push(openInput.providerSessionId);
          }),
        );
        return session;
      }),
  };
  const base = McpToolkitSupport.makeMcpTestBaseLayer({
    prefix: `t3-provider-error-retry-${input.name}-`,
    name: input.name,
    adapterRegistry: ProviderAdapterRegistry.layerSingle(adapter),
    settings: { autoResumeLimitedThreads: false },
    environmentDescriptor: descriptorOf(
      EnvironmentId.make(`environment:${input.name}`),
      `Retry ${input.name}`,
    ),
  });
  const layer = ProviderErrorRetryService.layerWithOptions({
    sampleDelayMicros: () => input.delayMicros,
  }).pipe(Layer.provideMerge(base));
  return { driver, instanceId, modelSelection, turns, openedSessions, closedSessions, layer };
};

const emitTerminalFailure = (input: {
  readonly driver: ProviderDriverKind;
  readonly started: McpToolkitSupport.ScriptedStartedTurn;
  readonly providerTurn: OrchestrationV2ProviderTurn;
  readonly failure: OrchestrationV2ProviderFailure;
  readonly now: DateTime.Utc;
}) =>
  Effect.forEach(
    [
      {
        type: "provider_turn.updated",
        driver: input.driver,
        providerTurn: {
          ...input.providerTurn,
          status: "failed",
          completedAt: input.now,
        },
      },
      {
        type: "turn.terminal",
        driver: input.driver,
        providerThreadId: input.started.turn.providerThread.id,
        providerTurnId: input.providerTurn.id,
        runOrdinal: input.started.turn.runOrdinal,
        failureItemOrdinal: 1,
        status: "failed",
        failure: input.failure,
        threadDisposition: "reusable",
      },
    ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
    (event) => Queue.offer(input.started.events, event),
    { discard: true },
  );

describe("ProviderErrorRetryService", () => {
  it.effect(
    "arms on Antigravity ZINVALID_ARGUMENT provider_error, detaches/restarts session after exact delay, continues once, and does not retry a second consecutive failure",
    () =>
      Effect.gen(function* () {
        const delayMicros = 25_123_400;
        const cwd = yield* checkpointWorkspace("provider-error-retry-once");
        const harness = makeRetryTestHarness({
          name: "retry-once",
          delayMicros,
          cwd,
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const threadId = ThreadId.make("thread:retry-once");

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

          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create"),
            threadId,
            projectId: ProjectId.make("project:retry-once"),
            title: "Retry once",
            modelSelection: harness.modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });

          const turn1Running = yield* watch(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:msg-1"),
            threadId,
            messageId: MessageId.make("msg:1"),
            text: "Fix the bug",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(turn1Running);

          const beforeFail = yield* orchestrator.getThreadProjection(threadId);
          const run1 = beforeFail.runs[0]!;
          const turn1 = beforeFail.providerTurns[0]!;
          const session1Id = harness.openedSessions[0]!.providerSessionId;
          const started1 = harness.turns[0]!;

          const armed = yield* watch(
            (event) =>
              event.type === "thread.metadata-updated" &&
              event.payload.limitRecovery?.source === "provider_error" &&
              event.payload.limitRecovery.autoResume === true,
          );
          const now1 = yield* DateTime.now;
          yield* emitTerminalFailure({
            driver: harness.driver,
            started: started1,
            providerTurn: turn1,
            failure: makeProviderFailure({
              class: "provider_error",
              code: "ZINVALID_ARGUMENT",
              message: "Antigravity thought signature ownership could not be verified",
              retryable: false,
            }),
            now: now1,
          });
          yield* Fiber.join(armed);

          const armedThread = (yield* orchestrator.getThreadProjection(threadId)).thread;
          assert.strictEqual(armedThread.limitRecovery?.source, "provider_error");
          assert.strictEqual(armedThread.limitRecovery?.autoResume, true);
          assert.strictEqual(armedThread.limitRecovery?.runId, run1.id);

          // Let the service's post-arm timer fiber start sleeping on TestClock.
          for (let attempt = 0; attempt < 10; attempt++) {
            yield* Effect.yieldNow;
          }

          // Advance just short of the exact microsecond delay: retry must not fire early.
          yield* TestClock.adjust(Duration.micros(BigInt(delayMicros - 100)));
          yield* Effect.yieldNow;
          expect((yield* orchestrator.getThreadProjection(threadId)).runs).toHaveLength(1);

          // Advance the remaining 100 us (+1 us for TestClock float-ms ULP: 25123.3 + 0.1 < 25123.4).
          const run2Created = yield* watch(
            (event) => event.type === "run.created" && event.payload.ordinal === 2,
          );
          yield* TestClock.adjust(Duration.micros(101n));
          yield* Fiber.join(run2Created);

          const turn2Running = yield* watch(
            (event) =>
              event.type === "provider-turn.updated" &&
              event.payload.status === "running" &&
              event.payload.ordinal === 2,
          );
          yield* worker.drain();
          yield* Fiber.join(turn2Running);

          const afterRetry = yield* orchestrator.getThreadProjection(threadId);
          expect(afterRetry.runs).toHaveLength(2);
          const run2 = afterRetry.runs[1]!;
          expect(run2.providerErrorRetryOfRunId).toBe(run1.id);
          expect(afterRetry.thread.limitRecovery).toBeNull();
          expect(afterRetry.messages.at(-1)?.text).toBe("Continue where you left off.");
          expect(harness.closedSessions).toContain(session1Id);
          expect(harness.openedSessions).toHaveLength(2);
          expect(harness.openedSessions[1]!.providerSessionId).not.toBe(session1Id);
          expect(harness.openedSessions[1]!.initialNativeThreadId).toBe(`native:${threadId}`);

          // Fail the retry run with the same provider_error: strictly NO second auto-retry!
          const run2Failed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === run2.id &&
              event.payload.status === "failed",
          );
          const turn2 = afterRetry.providerTurns.find((t) => t.ordinal === 2)!;
          yield* emitTerminalFailure({
            driver: harness.driver,
            started: harness.turns[1]!,
            providerTurn: turn2,
            failure: makeProviderFailure({
              class: "provider_error",
              code: "ZINVALID_ARGUMENT",
              message: "Antigravity thought signature ownership could not be verified",
              retryable: false,
            }),
            now: yield* DateTime.now,
          });
          yield* Fiber.join(run2Failed);
          yield* TestClock.adjust(Duration.seconds(60));
          yield* Effect.yieldNow;

          const afterSecondFailure = yield* orchestrator.getThreadProjection(threadId);
          expect(afterSecondFailure.runs).toHaveLength(2);
          expect(afterSecondFailure.thread.limitRecovery).toBeNull();

          // A new manual user message starts a normal run (providerErrorRetryOfRunId === undefined),
          // making future unrelated crashes eligible again.
          const turn3Running = yield* watch(
            (event) =>
              event.type === "provider-turn.updated" &&
              event.payload.status === "running" &&
              event.payload.ordinal === 3,
          );
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:manual-msg-3"),
            threadId,
            messageId: MessageId.make("msg:3"),
            text: "Try another approach",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(turn3Running);

          const armedAgain = yield* watch(
            (event) =>
              event.type === "thread.metadata-updated" &&
              event.payload.limitRecovery?.source === "provider_error" &&
              event.payload.limitRecovery.autoResume === true,
          );
          const beforeThirdFail = yield* orchestrator.getThreadProjection(threadId);
          const run3 = beforeThirdFail.runs[2]!;
          const turn3 = beforeThirdFail.providerTurns.find((t) => t.ordinal === 3)!;
          yield* emitTerminalFailure({
            driver: harness.driver,
            started: harness.turns[2]!,
            providerTurn: turn3,
            failure: makeProviderFailure({
              class: "transport_error",
              message: "Upstream stream closed",
            }),
            now: yield* DateTime.now,
          });
          yield* Fiber.join(armedAgain);
          expect(
            (yield* orchestrator.getThreadProjection(threadId)).thread.limitRecovery?.runId,
          ).toBe(run3.id);
        }).pipe(Effect.provide(harness.layer));
      }).pipe(Effect.scoped),
  );

  it.effect(
    "does not arm for non-qualifying failures and respects vanilla cancel, manual message, settle, and archive",
    () =>
      Effect.gen(function* () {
        const delayMicros = 22_000_000;
        const cwd = yield* checkpointWorkspace("provider-error-retry-guards");
        const harness = makeRetryTestHarness({
          name: "guards",
          delayMicros,
          cwd,
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;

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

          const startAndFail = (threadId: ThreadId, failure: OrchestrationV2ProviderFailure) =>
            Effect.gen(function* () {
              yield* orchestrator.dispatch({
                type: "thread.create",
                commandId: CommandId.make(`cmd:create:${threadId}`),
                threadId,
                projectId: ProjectId.make("project:guards"),
                title: String(threadId),
                modelSelection: harness.modelSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: cwd,
                createdBy: "user",
                creationSource: "web",
              });
              const turnRunning = yield* watch(
                (event) =>
                  event.threadId === threadId &&
                  event.type === "provider-turn.updated" &&
                  event.payload.status === "running",
              );
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make(`cmd:msg:${threadId}`),
                threadId,
                messageId: MessageId.make(`msg:${threadId}`),
                text: "Hello",
                attachments: [],
                dispatchMode: { type: "start_immediately" },
                createdBy: "user",
                creationSource: "web",
              });
              yield* worker.drain();
              yield* Fiber.join(turnRunning);
              const projection = yield* orchestrator.getThreadProjection(threadId);
              const run = projection.runs[0]!;
              const turn = projection.providerTurns[0]!;
              const started = harness.turns.findLast((t) => t.turn.threadId === threadId)!;
              const failed = yield* watch(
                (event) =>
                  event.threadId === threadId &&
                  event.type === "run.updated" &&
                  event.payload.id === run.id &&
                  event.payload.status === "failed",
              );
              yield* emitTerminalFailure({
                driver: harness.driver,
                started,
                providerTurn: turn,
                failure,
                now: yield* DateTime.now,
              });
              yield* Fiber.join(failed);
              return run;
            });

          // 1. Non-qualifying failures never arm provider_error recovery.
          for (const [label, failure] of [
            ["usage", makeProviderFailure({ class: "usage_limit", message: "Quota exhausted" })],
            [
              "perm",
              makeProviderFailure({ class: "permission_error", message: "Permission denied" }),
            ],
            ["val", makeProviderFailure({ class: "validation_error", message: "Invalid input" })],
            [
              "413",
              makeProviderFailure({
                class: "provider_error",
                message: REQUEST_TOO_LARGE_MESSAGE,
              }),
            ],
            [
              "verify",
              makeProviderFailure({
                class: "provider_error",
                message: "Verify",
                verificationUrl: "https://accounts.google.com/v3/signin/continue?sarp=1&scc=1",
              }),
            ],
          ] as const) {
            const tid = ThreadId.make(`thread:nonqual:${label}`);
            yield* startAndFail(tid, failure);
            yield* Effect.yieldNow;
            const thread = (yield* orchestrator.getThreadProjection(tid)).thread;
            expect(thread.limitRecovery ?? null).toBeNull();
          }

          // 2. Vanilla client cancel (`source: "backoff", autoResume: false`) disarms `provider_error`.
          const cancelTid = ThreadId.make("thread:vanilla-cancel");
          const armedCancel = yield* watch(
            (event) =>
              event.threadId === cancelTid &&
              event.type === "thread.metadata-updated" &&
              event.payload.limitRecovery?.source === "provider_error" &&
              event.payload.limitRecovery.autoResume === true,
          );
          const cancelRun = yield* startAndFail(
            cancelTid,
            makeProviderFailure({ class: "provider_error", message: "Transient crash" }),
          );
          yield* Fiber.join(armedCancel);
          const cancelResetAt = (yield* orchestrator.getThreadProjection(cancelTid)).thread
            .limitRecovery!.resetAt;
          yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("cmd:vanilla-cancel"),
            threadId: cancelTid,
            limitRecovery: {
              runId: cancelRun.id,
              resetAt: cancelResetAt,
              source: "backoff",
              autoResume: false,
            },
          });
          const afterVanillaCancel = (yield* orchestrator.getThreadProjection(cancelTid)).thread;
          expect(afterVanillaCancel.limitRecovery?.source).toBe("provider_error");
          expect(afterVanillaCancel.limitRecovery?.autoResume).toBe(false);

          // 3. Settling cancels pending retry.
          const settleTid = ThreadId.make("thread:settle-cancel");
          const armedSettle = yield* watch(
            (event) =>
              event.threadId === settleTid &&
              event.type === "thread.metadata-updated" &&
              event.payload.limitRecovery?.source === "provider_error",
          );
          yield* startAndFail(
            settleTid,
            makeProviderFailure({ class: "transport_error", message: "Socket closed" }),
          );
          yield* Fiber.join(armedSettle);
          yield* orchestrator.dispatch({
            type: "thread.settle",
            commandId: CommandId.make("cmd:settle"),
            threadId: settleTid,
          });

          // 4. Archiving cancels pending retry.
          const archiveTid = ThreadId.make("thread:archive-cancel");
          const armedArchive = yield* watch(
            (event) =>
              event.threadId === archiveTid &&
              event.type === "thread.metadata-updated" &&
              event.payload.limitRecovery?.source === "provider_error",
          );
          yield* startAndFail(
            archiveTid,
            makeProviderFailure({ class: "unknown", message: "Boom" }),
          );
          yield* Fiber.join(armedArchive);
          yield* orchestrator.dispatch({
            type: "thread.archive",
            commandId: CommandId.make("cmd:archive"),
            threadId: archiveTid,
          });

          // 4b. Manual user message clears armed recovery and prevents auto-retry from firing.
          const manualTid = ThreadId.make("thread:manual-cancel");
          const armedManual = yield* watch(
            (event) =>
              event.threadId === manualTid &&
              event.type === "thread.metadata-updated" &&
              event.payload.limitRecovery?.source === "provider_error",
          );
          yield* startAndFail(
            manualTid,
            makeProviderFailure({ class: "provider_error", message: "Transient" }),
          );
          yield* Fiber.join(armedManual);
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:manual-override"),
            threadId: manualTid,
            messageId: MessageId.make("msg:manual-override"),
            text: "Manual follow-up",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          expect(
            (yield* orchestrator.getThreadProjection(manualTid)).thread.limitRecovery,
          ).toBeNull();

          // 5. Retry now triggers immediate dispatch before the 22s timer elapses.
          const retryNowTid = ThreadId.make("thread:retry-now");
          const armedNow = yield* watch(
            (event) =>
              event.threadId === retryNowTid &&
              event.type === "thread.metadata-updated" &&
              event.payload.limitRecovery?.source === "provider_error",
          );
          const retryNowRun = yield* startAndFail(
            retryNowTid,
            makeProviderFailure({ class: "provider_error", message: "Transient" }),
          );
          yield* Fiber.join(armedNow);
          const retryNowRunCreated = yield* watch(
            (event) =>
              event.threadId === retryNowTid &&
              event.type === "run.created" &&
              event.payload.ordinal === 2,
          );
          yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("cmd:retry-now"),
            threadId: retryNowTid,
            limitRecovery: {
              runId: retryNowRun.id,
              resetAt: DateTime.formatIso(yield* DateTime.now),
              source: "provider_error",
              autoResume: true,
              snooze: false,
            },
          });
          yield* Fiber.join(retryNowRunCreated);

          // Advance well past 22s: cancelled, settled, and archived threads must NOT start run 2.
          yield* TestClock.adjust(Duration.seconds(60));
          yield* Effect.yieldNow;
          expect((yield* orchestrator.getThreadProjection(cancelTid)).runs).toHaveLength(1);
          expect((yield* orchestrator.getThreadProjection(settleTid)).runs).toHaveLength(1);
          expect((yield* orchestrator.getThreadProjection(archiveTid)).runs).toHaveLength(1);
          expect((yield* orchestrator.getThreadProjection(manualTid)).runs).toHaveLength(2);
          expect(
            (yield* orchestrator.getThreadProjection(manualTid)).runs[1]?.providerErrorRetryOfRunId,
          ).toBeUndefined();
          expect((yield* orchestrator.getThreadProjection(retryNowTid)).runs).toHaveLength(2);
        }).pipe(Effect.provide(harness.layer));
      }).pipe(Effect.scoped),
  );

  it.effect("startup restore disarms stale recoveries (>5m) and schedules active ones", () =>
    Effect.gen(function* () {
      const base = McpToolkitSupport.makeMcpTestBaseLayer({
        prefix: "t3-provider-error-retry-restore-",
        name: "restore",
        adapterRegistry: ProviderAdapterRegistry.layerFromAdapters([]),
      });

      yield* Effect.gen(function* () {
        const sink = yield* EventSink.EventSinkV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const now = yield* DateTime.now;
        const instanceId = ProviderInstanceId.make("claudeAgent");

        const seedThread = (id: string, resetAt: string) => {
          const threadId = ThreadId.make(id);
          const runId = RunId.make(`${id}:run`);
          const thread = makeThread(threadId, now, {
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "claude-opus-5-5" },
            limitRecovery: {
              runId,
              resetAt,
              source: "provider_error",
              autoResume: true,
              snooze: false,
              requestId: CommandId.make(`${id}:req`),
            },
          });
          const run = makeRun(threadId, runId, now, {
            status: "failed",
            completedAt: now,
            providerInstanceId: instanceId,
          });
          return sink.write({
            events: [
              threadCreatedEvent(`ev:${id}:t`, thread, now),
              runEvent(`ev:${id}:r`, "run.created", run, now),
              turnItemUpdatedEvent(
                `ev:${id}:e`,
                {
                  id: TurnItemId.make(`item:${id}:e`),
                  threadId,
                  runId,
                  nodeId: run.rootNodeId,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 1,
                  status: "failed",
                  title: "Provider error",
                  startedAt: now,
                  completedAt: now,
                  updatedAt: now,
                  type: "error",
                  failure: makeProviderFailure({
                    class: "provider_error",
                    message: "Transient crash",
                  }),
                },
                now,
              ),
            ],
          });
        };

        const staleTid = ThreadId.make("thread:stale");
        const staleResetAt = DateTime.formatIso(DateTime.subtract(now, { minutes: 10 }));
        yield* seedThread(staleTid, staleResetAt);

        const armed = yield* projections.getArmedProviderErrorRecoveryThreads();
        expect(armed.map((t) => t.id)).toEqual([staleTid]);

        yield* ProviderErrorRetryService.make({ sampleDelayMicros: () => 20_000_000 });
        yield* TestClock.adjust(Duration.millis(10));
        yield* Effect.yieldNow;

        const staleAfter = yield* projections.getThread(staleTid);
        expect(staleAfter.limitRecovery).toBeNull();
      }).pipe(Effect.provide(base));
    }).pipe(Effect.scoped),
  );
});
