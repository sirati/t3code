import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeNet from "node:net";
import { expect, it } from "@effect/vitest";
import {
  IsoDateTime,
  MessageId,
  ProjectId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { EmergencyTriggerInput } from "@t3tools/contracts/emergency";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { UsageLimitSourceSnapshot } from "@t3tools/contracts/providerUsageLimits";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { applyServerSettingsPatch } from "@t3tools/shared/serverSettings";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerSettingsService from "../serverSettings.ts";
import * as CliproxyRecovery from "../usage/CliproxyRecovery.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as EmergencyService from "./EmergencyService.ts";
import * as GpuSwitchClient from "./GpuSwitchClient.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

const BASE_TIME_MS = Date.parse("2026-12-26T12:00:00.000Z");
const BASE_DATE = DateTime.makeUnsafe(BASE_TIME_MS);
const FUTURE_RESET_ISO = IsoDateTime.make("2026-12-26T13:00:00.000Z");

const PROJECT_ID = ProjectId.make("project-emergency");
const OWNING_THREAD_ID = ThreadId.make("thread-owning");
const CLAUDE_INSTANCE = ProviderInstanceId.make("claudeAgent");
const CODEX_INSTANCE = ProviderInstanceId.make("codex");
const ANTIGRAVITY_INSTANCE = ProviderInstanceId.make("antigravity");
const LOCAL_INSTANCE = ProviderInstanceId.make("local-ninfer");

const CLAUDE_SELECTION: ModelSelection = {
  instanceId: CLAUDE_INSTANCE,
  model: "claude-opus-4-7",
};
const CODEX_SELECTION: ModelSelection = {
  instanceId: CODEX_INSTANCE,
  model: "gpt-5.4",
};
const ANTIGRAVITY_SELECTION: ModelSelection = {
  instanceId: ANTIGRAVITY_INSTANCE,
  model: "gemini-4-neon",
};
const LOCAL_SELECTION: ModelSelection = {
  instanceId: LOCAL_INSTANCE,
  model: "qwen-local",
};

function makeShell(
  overrides: Partial<OrchestrationV2ThreadShell> = {},
): OrchestrationV2ThreadShell {
  return {
    id: OWNING_THREAD_ID,
    projectId: PROJECT_ID,
    title: "Training controller",
    providerInstanceId: CLAUDE_INSTANCE,
    modelSelection: CLAUDE_SELECTION,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: "feat/train",
    worktreePath: "/tmp/worktree-train",
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: OWNING_THREAD_ID,
    },
    forkedFrom: null,
    activeProviderThreadId: null,
    latestRunId: null,
    activeRunId: null,
    status: "idle",
    pendingRuntimeRequest: null,
    latestVisibleMessage: null,
    latestUserMessageAt: null,
    hasActionableProposedPlan: false,
    pendingBackgroundTasks: [],
    providerInstanceHistory: [CLAUDE_INSTANCE],
    itemCount: 0,
    visibleItemCount: 0,
    createdBy: "user",
    creationSource: "web",
    createdAt: BASE_DATE,
    updatedAt: BASE_DATE,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    deletedAt: null,
    ...overrides,
  };
}

function makeRun(
  id: RunId,
  threadId: ThreadId,
  modelSelection: ModelSelection,
  status: OrchestrationV2Run["status"] = "running",
): OrchestrationV2Run {
  return {
    id,
    threadId,
    ordinal: 1,
    providerInstanceId: modelSelection.instanceId,
    modelSelection,
    providerThreadId: null,
    userMessageId: MessageId.make(`msg:${id}`),
    rootNodeId: null,
    activeAttemptId: null,
    status,
    requestedAt: BASE_DATE,
    startedAt: BASE_DATE,
    completedAt: null,
    checkpointId: null,
    contextHandoffId: null,
  };
}

function makeTriggerInput(overrides: Partial<EmergencyTriggerInput> = {}): EmergencyTriggerInput {
  return {
    emergencyId: "emg-1",
    source: "gpu-switch",
    reason: "job_watchdog_escalation",
    message: "GPU job #42 stopped responding; inspect and resolve immediately.",
    ackTimeoutSecs: 90,
    metadata: { jobId: "42" },
    ...overrides,
  };
}

interface HarnessOptions {
  readonly settings?: Parameters<typeof ServerSettingsService.layerTest>[0];
  readonly owningShell?: OrchestrationV2ThreadShell;
  readonly routeAvailability?: (
    input: CliproxyRecovery.RouteAvailabilityInput,
  ) => CliproxyRecovery.RouteAvailabilityResult;
  readonly snapshots?: () => ReadonlyArray<UsageLimitSourceSnapshot>;
  readonly sendToThread?: (
    input: ThreadManagement.ThreadManagementSendInput,
    callIndex: number,
  ) => Effect.Effect<
    ThreadManagement.ThreadManagementSendResult,
    ThreadManagement.ThreadManagementError | Orchestrator.OrchestratorV2Error
  >;
  readonly launch?: (
    input: ThreadLaunch.ThreadLaunchInput,
    callIndex: number,
  ) => Effect.Effect<ThreadLaunch.ThreadLaunchResult, ThreadLaunch.ThreadLaunchError>;
  readonly gpuSwitchEmergency?: (input: {
    readonly socketPath: string;
    readonly reason?: string | undefined;
  }) => Effect.Effect<GpuSwitchClient.GpuSwitchReply, GpuSwitchClient.GpuSwitchError>;
  readonly gpuSwitchStatus?: (input: {
    readonly socketPath: string;
  }) => Effect.Effect<GpuSwitchClient.GpuSwitchReply, GpuSwitchClient.GpuSwitchError>;
}

const makeHarness = Effect.fn("EmergencyServiceTest.makeHarness")(function* (
  options: HarnessOptions = {},
) {
  yield* TestClock.setTime(BASE_TIME_MS);

  const shells = new Map<ThreadId, OrchestrationV2ThreadShell>();
  const runsByThread = new Map<ThreadId, Array<OrchestrationV2Run>>();
  const initialOwning = options.owningShell ?? makeShell();
  shells.set(initialOwning.id, initialOwning);

  const eventsPubSub = yield* PubSub.unbounded<OrchestrationV2DomainEvent>();
  const refreshQueue = yield* Queue.unbounded<number>();
  const sendQueue = yield* Queue.unbounded<{
    readonly input: ThreadManagement.ThreadManagementSendInput;
    readonly runId: RunId;
  }>();
  const launchQueue = yield* Queue.unbounded<{
    readonly input: ThreadLaunch.ThreadLaunchInput;
    readonly threadId: ThreadId;
    readonly runId: RunId;
  }>();
  const gpuSwitchQueue = yield* Queue.unbounded<
    | { readonly op: "emergency_ninfer"; readonly socketPath: string; readonly reason?: string }
    | { readonly op: "serve_status"; readonly socketPath: string }
  >();

  let refreshCount = 0;
  let sendCallCount = 0;
  let launchCallCount = 0;

  const defaultSettings: Parameters<typeof ServerSettingsService.layerTest>[0] = {
    providerInstances: {
      [CLAUDE_INSTANCE]: {
        driver: ProviderDriverKind.make("claudeAgent"),
        displayName: "Claude",
        enabled: true,
        config: {},
      },
      [CODEX_INSTANCE]: {
        driver: ProviderDriverKind.make("codex"),
        displayName: "Codex",
        enabled: true,
        config: {},
      },
      [ANTIGRAVITY_INSTANCE]: {
        driver: ProviderDriverKind.make("antigravity"),
        displayName: "Antigravity",
        enabled: true,
        config: {},
      },
      [LOCAL_INSTANCE]: {
        driver: ProviderDriverKind.make("opencode"),
        displayName: "Local NInfer",
        enabled: true,
        config: {},
      },
    },
    usageLimitSources: {
      [UsageLimitSourceId.make("hub-1")]: {
        kind: "cliproxy",
        label: "Hub",
        url: "http://127.0.0.1:8317",
        managementKey: "test-key",
        enabled: true,
      },
    },
    ...options.settings,
  };

  const fakeThreads = {
    getThreadShell: (threadId: ThreadId) => Effect.sync(() => shells.get(threadId) ?? null),
    getThreadRecords: (
      threadId: ThreadId,
      _fields: ReadonlyArray<unknown>,
      filter?: { readonly runIds?: ReadonlyArray<RunId> },
    ) =>
      Effect.sync(() => {
        const allRuns = runsByThread.get(threadId) ?? [];
        const runs =
          filter?.runIds !== undefined
            ? allRuns.filter((run) => filter.runIds!.includes(run.id))
            : allRuns;
        return {
          thread: shells.get(threadId)!,
          runs,
        };
      }),
    sendToThread: (input: ThreadManagement.ThreadManagementSendInput) =>
      Effect.gen(function* () {
        const index = sendCallCount++;
        const runId = RunId.make(`run:tier1:${index}`);
        if (options.sendToThread !== undefined) {
          const result = yield* options.sendToThread(input, index);
          const list = runsByThread.get(input.threadId) ?? [];
          list.push(result.run);
          runsByThread.set(input.threadId, list);
          yield* Queue.offer(sendQueue, { input, runId: result.run.id });
          return result;
        }
        const run = makeRun(runId, input.threadId, initialOwning.modelSelection, "running");
        const list = runsByThread.get(input.threadId) ?? [];
        list.push(run);
        runsByThread.set(input.threadId, list);
        yield* Queue.offer(sendQueue, { input, runId });
        return {
          dispatch: { sequence: index + 1, storedEvents: [] },
          message: {
            id: input.messageId,
            threadId: input.threadId,
            role: "user" as const,
            text: input.text,
            attachments: [],
            createdBy: input.createdBy,
            creationSource: input.creationSource,
            createdAt: BASE_DATE,
            updatedAt: BASE_DATE,
          },
          run,
          turnItem: null,
          delivery: "started" as const,
        } as unknown as ThreadManagement.ThreadManagementSendResult;
      }),
  } as unknown as ThreadManagement.ThreadManagementService["Service"];

  const fakeLaunch = {
    launch: (input: ThreadLaunch.ThreadLaunchInput) =>
      Effect.gen(function* () {
        const index = launchCallCount++;
        const childThreadId = input.threadId ?? ThreadId.make(`child:${index}`);
        const runId = RunId.make(`run:worker:${index}`);
        if (options.launch !== undefined) {
          const result = yield* options.launch(input, index);
          const latestRun = result.projection.runs[result.projection.runs.length - 1];
          if (latestRun) {
            runsByThread.set(result.threadId, [latestRun]);
          }
          yield* Queue.offer(launchQueue, {
            input,
            threadId: result.threadId,
            runId: latestRun?.id ?? runId,
          });
          return result;
        }
        const run = makeRun(runId, childThreadId, input.modelSelection, "running");
        shells.set(
          childThreadId,
          makeShell({
            id: childThreadId,
            title: input.title,
            providerInstanceId: input.modelSelection.instanceId,
            modelSelection: input.modelSelection,
            status: "running",
            latestRunId: runId,
            activeRunId: runId,
            lineage: {
              parentThreadId: input.subagentParent?.parentThreadId ?? null,
              relationshipToParent: input.subagentParent ? "subagent" : null,
              rootThreadId: input.subagentParent?.rootThreadId ?? childThreadId,
            },
          }),
        );
        runsByThread.set(childThreadId, [run]);
        yield* Queue.offer(launchQueue, { input, threadId: childThreadId, runId });
        return {
          threadId: childThreadId,
          resumed: false,
          projection: {
            runs: [run],
          } as unknown as OrchestrationV2ThreadProjection,
        };
      }),
  } as unknown as ThreadLaunch.ThreadLaunchService["Service"];

  const fakeOrchestrator = {
    streamReactorEvents: () => Stream.fromPubSub(eventsPubSub),
  } as unknown as Orchestrator.OrchestratorV2["Service"];

  const fakeUsageLimitSources = UsageLimitSources.UsageLimitSources.of({
    current: Effect.sync(() => (options.snapshots ? options.snapshots() : [])),
    streamChanges: Stream.empty,
    refresh: Effect.void,
    refreshFresh: Effect.gen(function* () {
      refreshCount += 1;
      yield* Queue.offer(refreshQueue, refreshCount);
    }),
    consumeResetCredit: () => Effect.die("unused"),
  });

  const fakeCliproxyRecovery = CliproxyRecovery.CliproxyRecovery.of({
    lookup: () => Effect.succeed("expired"),
    watch: () => Effect.succeed("expired"),
    wait: () => Effect.succeed("expired"),
    waitForRoute: () => Effect.succeed("available"),
    watchRouteAvailability: () => Effect.succeed("unsupported"),
    checkRouteAvailability: (_sources, input) =>
      Effect.sync(() =>
        options.routeAvailability
          ? options.routeAvailability(input)
          : { status: "available" as const, retryAt: null, source: "cliproxy" as const },
      ),
  });

  const fakeGpuSwitch = GpuSwitchClient.GpuSwitchClient.of({
    emergencyNinfer: (input) =>
      Effect.gen(function* () {
        yield* Queue.offer(gpuSwitchQueue, {
          op: "emergency_ninfer",
          socketPath: input.socketPath,
          ...(input.reason === undefined ? {} : { reason: input.reason }),
        });
        if (options.gpuSwitchEmergency) {
          return yield* options.gpuSwitchEmergency(input);
        }
        return {
          ok: true,
          message: "switching to NInfer",
          serve: { phase: "SERVING", profile_current: "mtp", profile_pending: null },
        };
      }),
    serveStatus: (input) =>
      Effect.gen(function* () {
        yield* Queue.offer(gpuSwitchQueue, {
          op: "serve_status",
          socketPath: input.socketPath,
        });
        if (options.gpuSwitchStatus) {
          return yield* options.gpuSwitchStatus(input);
        }
        return {
          ok: true,
          serve: { phase: "SERVING", profile_current: "mtp", profile_pending: null },
        };
      }),
  });

  const layer = EmergencyService.layer.pipe(
    Layer.provide(ServerSettingsService.layerTest(defaultSettings)),
    Layer.provide(Layer.succeed(ThreadManagement.ThreadManagementService, fakeThreads)),
    Layer.provide(Layer.succeed(ThreadLaunch.ThreadLaunchService, fakeLaunch)),
    Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, fakeOrchestrator)),
    Layer.provide(Layer.succeed(UsageLimitSources.UsageLimitSources, fakeUsageLimitSources)),
    Layer.provide(Layer.succeed(CliproxyRecovery.CliproxyRecovery, fakeCliproxyRecovery)),
    Layer.provide(Layer.succeed(GpuSwitchClient.GpuSwitchClient, fakeGpuSwitch)),
    Layer.provide(NodeCrypto.layer),
  );

  const ctx = yield* Layer.build(layer);
  const service = ctx.mapUnsafe.get(EmergencyService.EmergencyService.key) as
    | EmergencyService.EmergencyService["Service"]
    | undefined;
  if (service === undefined) {
    return yield* Effect.die("EmergencyService missing from built context");
  }

  const emitRunTerminal = (
    threadId: ThreadId,
    runId: RunId,
    status: OrchestrationV2Run["status"],
    opts?: { readonly usageLimited?: boolean },
  ) =>
    Effect.gen(function* () {
      const existingShell = shells.get(threadId) ?? initialOwning;
      if (opts?.usageLimited) {
        shells.set(threadId, {
          ...existingShell,
          status: "failed",
          latestRunId: runId,
          activeRunId: null,
          lastErrorClass: "usage_limit",
          usageLimitResetAt: FUTURE_RESET_ISO,
        });
        yield* PubSub.publish(eventsPubSub, {
          type: "turn-item.updated",
          payload: {
            id: TurnItemId.make(`err:${runId}`),
            threadId,
            runId,
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            type: "error",
            status: "failed",
            title: "Usage limit",
            message: "Usage limit reached",
            failure: { class: "usage_limit" },
            startedAt: BASE_DATE,
            completedAt: BASE_DATE,
            updatedAt: BASE_DATE,
          },
        } as unknown as OrchestrationV2DomainEvent);
      }
      const list = runsByThread.get(threadId) ?? [];
      const idx = list.findIndex((candidate) => candidate.id === runId);
      const updated = makeRun(runId, threadId, existingShell.modelSelection, status);
      if (idx >= 0) {
        list[idx] = updated;
      } else {
        list.push(updated);
      }
      runsByThread.set(threadId, list);
      yield* PubSub.publish(eventsPubSub, {
        type: "run.updated",
        payload: updated,
      } as unknown as OrchestrationV2DomainEvent);
    });

  return {
    service,
    shells,
    sendQueue,
    launchQueue,
    refreshQueue,
    gpuSwitchQueue,
    getRefreshCount: () => refreshCount,
    getSendCallCount: () => sendCallCount,
    getLaunchCallCount: () => launchCallCount,
    emitRunTerminal,
  };
});

it.effect("applies partial emergency patches and replaces workers cleanly", () =>
  Effect.sync(() => {
    const withWorkers = applyServerSettingsPatch(DEFAULT_SERVER_SETTINGS, {
      emergency: {
        defaultAckTimeoutSecs: 120,
        workers: [
          { id: "w1", modelSelection: CODEX_SELECTION, enabled: true },
          {
            id: "local",
            modelSelection: LOCAL_SELECTION,
            enabled: true,
            localNinferFallback: true,
          },
        ],
      },
    });
    expect(withWorkers.emergency.defaultAckTimeoutSecs).toBe(120);
    expect(withWorkers.emergency.gpuSwitchSocketPath).toBe("/run/gpu-switch/host.sock");
    expect(withWorkers.emergency.workers).toHaveLength(2);

    const clearedWorkers = applyServerSettingsPatch(withWorkers, {
      emergency: { workers: [] },
    });
    expect(clearedWorkers.emergency.workers).toEqual([]);
    expect(clearedWorkers.emergency.defaultAckTimeoutSecs).toBe(120);
  }),
);

it.effect("enforces CLIProxy 60 s refresh cooldown across emergencies", () =>
  Effect.gen(function* () {
    const h = yield* makeHarness();

    yield* h.service.trigger(OWNING_THREAD_ID, makeTriggerInput({ emergencyId: "emg-cool-1" }));
    expect(yield* Queue.take(h.refreshQueue)).toBe(1);
    yield* Queue.take(h.sendQueue);
    yield* h.service.acknowledge("emg-cool-1", { acknowledgedBy: OWNING_THREAD_ID });

    // Within 60 s: must NOT call refreshFresh again.
    yield* TestClock.adjust("30 seconds");
    yield* h.service.trigger(OWNING_THREAD_ID, makeTriggerInput({ emergencyId: "emg-cool-2" }));
    yield* Queue.take(h.sendQueue);
    expect(h.getRefreshCount()).toBe(1);
    yield* h.service.acknowledge("emg-cool-2", { acknowledgedBy: OWNING_THREAD_ID });

    // After > 60 s total: must trigger a fresh refreshFresh call.
    yield* TestClock.adjust("31 seconds");
    yield* h.service.trigger(OWNING_THREAD_ID, makeTriggerInput({ emergencyId: "emg-cool-3" }));
    expect(yield* Queue.take(h.refreshQueue)).toBe(2);
    yield* Queue.take(h.sendQueue);
    expect(h.getRefreshCount()).toBe(2);
  }).pipe(Effect.scoped),
);

it.effect("attempts Tier 1 when T3 thinks usage_limited but fresh CLIProxy says available", () =>
  Effect.gen(function* () {
    const h = yield* makeHarness({
      owningShell: makeShell({
        status: "failed",
        lastErrorClass: "usage_limit",
        usageLimitResetAt: FUTURE_RESET_ISO,
      }),
      routeAvailability: () => ({ status: "available", retryAt: null, source: "cliproxy" }),
      settings: {
        emergency: {
          workers: [{ id: "w1", modelSelection: CODEX_SELECTION, enabled: true }],
        },
      },
    });

    yield* h.service.trigger(OWNING_THREAD_ID, makeTriggerInput({ emergencyId: "emg-dual-1" }));
    const sent = yield* Queue.take(h.sendQueue);
    expect(sent.input.threadId).toBe(OWNING_THREAD_ID);
    expect(sent.input.text).toContain("t3_emergency_ack");
    expect(sent.input.text).toContain("tool_call");
    expect(h.getLaunchCallCount()).toBe(0);

    yield* h.service.acknowledge("emg-dual-1", {
      acknowledgedBy: OWNING_THREAD_ID,
      note: "Handled on owning thread",
    });
    const status = yield* h.service.getStatus("emg-dual-1");
    expect(status.state).toBe("acknowledged");
    expect(status.tier).toBe("owning_thread");
    expect(status.ackNote).toBe("Handled on owning thread");
  }).pipe(Effect.scoped),
);

it.effect(
  "skips Tier 1 straight to Tier 2 only when T3 and fresh CLIProxy both confirm unavailable",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({
        owningShell: makeShell({
          status: "failed",
          lastErrorClass: "usage_limit",
          usageLimitResetAt: FUTURE_RESET_ISO,
        }),
        routeAvailability: (input) =>
          input.provider === "claude"
            ? { status: "unavailable", retryAt: FUTURE_RESET_ISO, source: "cliproxy" }
            : { status: "available", retryAt: null, source: "cliproxy" },
        settings: {
          emergency: {
            workers: [{ id: "codex-backup", modelSelection: CODEX_SELECTION, enabled: true }],
          },
        },
      });

      yield* h.service.trigger(
        OWNING_THREAD_ID,
        makeTriggerInput({ emergencyId: "emg-dual-skip" }),
      );
      const launched = yield* Queue.take(h.launchQueue);
      expect(h.getSendCallCount()).toBe(0);
      expect(launched.input.modelSelection).toEqual(CODEX_SELECTION);
      expect(launched.input.subagentParent).toEqual({
        parentThreadId: OWNING_THREAD_ID,
        rootThreadId: OWNING_THREAD_ID,
      });
      expect(launched.input.title).toBe("[Emergency] job_watchdog_escalation");

      expect(yield* h.service.hasActiveEmergencyForThread(launched.threadId)).toBe(true);
      const status = yield* h.service.getStatus("emg-dual-skip");
      expect(status.attempts[0]).toMatchObject({
        tier: "owning_thread",
        outcome: "skipped_out_of_budget",
      });
      expect(status.tier).toBe("emergency_worker");
      expect(status.activeWorkerThreadId).toBe(launched.threadId);
    }).pipe(Effect.scoped),
);

it.effect("attempts Tier 1 when T3 thinks healthy even if CLIProxy says unavailable", () =>
  Effect.gen(function* () {
    const h = yield* makeHarness({
      owningShell: makeShell({ status: "idle" }),
      routeAvailability: () => ({
        status: "unavailable",
        retryAt: FUTURE_RESET_ISO,
        source: "cliproxy",
      }),
      settings: {
        emergency: {
          workers: [{ id: "w1", modelSelection: CODEX_SELECTION, enabled: true }],
        },
      },
    });

    yield* h.service.trigger(OWNING_THREAD_ID, makeTriggerInput({ emergencyId: "emg-healthy-t1" }));
    const sent = yield* Queue.take(h.sendQueue);
    expect(sent.input.threadId).toBe(OWNING_THREAD_ID);
    expect(h.getLaunchCallCount()).toBe(0);
  }).pipe(Effect.scoped),
);

it.effect(
  "cross-checks fresh UsageLimitSources snapshot when checkRouteAvailability returns unknown",
  () =>
    Effect.gen(function* () {
      const exhaustedSnapshot: UsageLimitSourceSnapshot = {
        id: UsageLimitSourceId.make("hub-1"),
        kind: "cliproxy",
        label: "Hub",
        checkedAt: IsoDateTime.make("2026-12-26T12:00:00.000Z"),
        accounts: [
          {
            id: "acct-claude",
            driver: ProviderDriverKind.make("claudeAgent"),
            usageLimits: {
              checkedAt: IsoDateTime.make("2026-12-26T12:00:00.000Z"),
              windows: [
                {
                  id: "5h",
                  kind: "session",
                  label: "5h",
                  usedPercent: 100,
                  resetsAt: FUTURE_RESET_ISO,
                },
              ],
            },
          },
        ],
      };
      const h = yield* makeHarness({
        owningShell: makeShell({
          status: "failed",
          lastErrorClass: "usage_limit",
          usageLimitResetAt: FUTURE_RESET_ISO,
        }),
        routeAvailability: (input) =>
          input.provider === "claude"
            ? { status: "unknown", retryAt: null, source: "cliproxy" }
            : { status: "available", retryAt: null, source: "cliproxy" },
        snapshots: () => [exhaustedSnapshot],
        settings: {
          emergency: {
            workers: [{ id: "codex-backup", modelSelection: CODEX_SELECTION, enabled: true }],
          },
        },
      });

      yield* h.service.trigger(
        OWNING_THREAD_ID,
        makeTriggerInput({ emergencyId: "emg-snap-skip" }),
      );
      const launched = yield* Queue.take(h.launchQueue);
      expect(h.getSendCallCount()).toBe(0);
      expect(launched.input.modelSelection).toEqual(CODEX_SELECTION);
    }).pipe(Effect.scoped),
);

it.effect("retries Tier 1 delivery failures up to 5 retries then escalates to Tier 2", () =>
  Effect.gen(function* () {
    let deliveryAttempts = 0;
    const h = yield* makeHarness({
      sendToThread: () =>
        Effect.suspend(() => {
          deliveryAttempts += 1;
          return Effect.fail(
            new ThreadManagement.ThreadManagementDurableRunProjectionError({
              threadId: OWNING_THREAD_ID,
              messageId: MessageId.make(`failed-${deliveryAttempts}`),
            }),
          );
        }),
      settings: {
        emergency: {
          workers: [{ id: "codex-backup", modelSelection: CODEX_SELECTION, enabled: true }],
        },
      },
    });

    yield* h.service.trigger(OWNING_THREAD_ID, makeTriggerInput({ emergencyId: "emg-retry-5" }));
    // Backoffs: 2s + 4s + 8s + 12s + 15s = 41s for 5 retries (6 total attempts).
    for (const step of [
      "2 seconds",
      "4 seconds",
      "8 seconds",
      "12 seconds",
      "15 seconds",
    ] as const) {
      yield* TestClock.adjust(step);
    }

    const launched = yield* Queue.take(h.launchQueue);
    expect(deliveryAttempts).toBe(6);
    expect(launched.input.modelSelection).toEqual(CODEX_SELECTION);

    const status = yield* h.service.getStatus("emg-retry-5");
    const tier1Attempts = status.attempts.filter((a) => a.tier === "owning_thread");
    expect(tier1Attempts).toHaveLength(6);
    expect(tier1Attempts.every((a) => a.outcome === "delivery_failed")).toBe(true);
  }).pipe(Effect.scoped),
);

it.effect(
  "stops retrying Tier 1 once > 60 s elapsed since first failure even under 5 retries",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({
        settings: {
          emergency: {
            workers: [{ id: "codex-backup", modelSelection: CODEX_SELECTION, enabled: true }],
          },
        },
      });

      yield* h.service.trigger(
        OWNING_THREAD_ID,
        makeTriggerInput({ emergencyId: "emg-retry-60s" }),
      );

      // Initial run fails immediately at t=0.
      const first = yield* Queue.take(h.sendQueue);
      yield* h.emitRunTerminal(OWNING_THREAD_ID, first.runId, "failed");

      // Retry 1 fires after 2s backoff, runs for 60s, then fails at t=62s (> 60s since first failure).
      yield* TestClock.adjust("2 seconds");
      const retry1 = yield* Queue.take(h.sendQueue);
      yield* TestClock.adjust("60 seconds");
      yield* h.emitRunTerminal(OWNING_THREAD_ID, retry1.runId, "failed");

      // Must escalate immediately without retry 2..5.
      const launched = yield* Queue.take(h.launchQueue);
      expect(h.getSendCallCount()).toBe(2);
      expect(launched.input.modelSelection).toEqual(CODEX_SELECTION);
    }).pipe(Effect.scoped),
);

it.effect("escalates immediately on Tier 1 usage_limited failure without retrying", () =>
  Effect.gen(function* () {
    const h = yield* makeHarness({
      settings: {
        emergency: {
          workers: [{ id: "codex-backup", modelSelection: CODEX_SELECTION, enabled: true }],
        },
      },
    });

    yield* h.service.trigger(OWNING_THREAD_ID, makeTriggerInput({ emergencyId: "emg-t1-ul" }));
    const first = yield* Queue.take(h.sendQueue);
    yield* h.emitRunTerminal(OWNING_THREAD_ID, first.runId, "failed", { usageLimited: true });

    const launched = yield* Queue.take(h.launchQueue);
    expect(h.getSendCallCount()).toBe(1);
    expect(launched.input.modelSelection).toEqual(CODEX_SELECTION);

    const status = yield* h.service.getStatus("emg-t1-ul");
    expect(status.attempts[0]?.outcome).toBe("usage_limited");
  }).pipe(Effect.scoped),
);

it.effect(
  "escalates on Tier 1 unacked completion without waiting for full ack timeout, and halts on ack",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({
        settings: {
          emergency: {
            workers: [{ id: "codex-backup", modelSelection: CODEX_SELECTION, enabled: true }],
          },
        },
      });

      // Case 1: Run completes after 5s without calling acknowledge -> escalates immediately (not waiting 90s).
      yield* h.service.trigger(
        OWNING_THREAD_ID,
        makeTriggerInput({ emergencyId: "emg-unacked-done", ackTimeoutSecs: 90 }),
      );
      const first = yield* Queue.take(h.sendQueue);
      yield* TestClock.adjust("5 seconds");
      yield* h.emitRunTerminal(OWNING_THREAD_ID, first.runId, "completed");

      const launched = yield* Queue.take(h.launchQueue);
      const afterUnacked = yield* h.service.getStatus("emg-unacked-done");
      expect(afterUnacked.attempts[0]?.outcome).toBe("completed_without_ack");
      expect(afterUnacked.activeWorkerThreadId).toBe(launched.threadId);

      // Acking halts escalation permanently even after advancing past timeout.
      yield* h.service.acknowledge("emg-unacked-done", {
        acknowledgedBy: launched.threadId,
        note: "Resolved",
      });
      yield* TestClock.adjust("120 seconds");
      expect(h.getLaunchCallCount()).toBe(1);
      expect((yield* h.service.getStatus("emg-unacked-done")).state).toBe("acknowledged");
      expect(yield* h.service.hasActiveEmergencyForThread(launched.threadId)).toBe(false);
    }).pipe(Effect.scoped),
);

it.effect(
  "escalates on Tier 1 ack timeout and walks Tier 2 hierarchy in exact order skipping out-of-budget workers",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({
        routeAvailability: (input) => {
          if (input.provider === "antigravity") {
            return { status: "unavailable", retryAt: FUTURE_RESET_ISO, source: "cliproxy" };
          }
          return { status: "available", retryAt: null, source: "cliproxy" };
        },
        settings: {
          emergency: {
            workers: [
              { id: "w-disabled", modelSelection: CODEX_SELECTION, enabled: false },
              { id: "w-unfunded", modelSelection: ANTIGRAVITY_SELECTION, enabled: true },
              { id: "w-first-funded", modelSelection: CODEX_SELECTION, enabled: true },
              { id: "w-second-funded", modelSelection: CLAUDE_SELECTION, enabled: true },
              {
                id: "w-local-ninfer",
                modelSelection: LOCAL_SELECTION,
                enabled: true,
                localNinferFallback: true,
              },
            ],
          },
        },
      });

      yield* h.service.trigger(
        OWNING_THREAD_ID,
        makeTriggerInput({ emergencyId: "emg-tier2-order", ackTimeoutSecs: 30 }),
      );
      yield* Queue.take(h.sendQueue);

      // Tier 1 times out after 30s.
      yield* TestClock.adjust("30 seconds");

      // w-disabled ignored, w-unfunded skipped_out_of_budget, w-first-funded launched first!
      const firstWorker = yield* Queue.take(h.launchQueue);
      expect(firstWorker.input.modelSelection).toEqual(CODEX_SELECTION);

      // w-first-funded times out after 30s -> advances to w-second-funded!
      yield* TestClock.adjust("30 seconds");
      const secondWorker = yield* Queue.take(h.launchQueue);
      expect(secondWorker.input.modelSelection).toEqual(CLAUDE_SELECTION);

      // w-second-funded acknowledges -> stops before Tier 3 local NInfer!
      yield* h.service.acknowledge("emg-tier2-order", {
        acknowledgedBy: secondWorker.threadId,
        note: "Second worker handling",
      });

      const status = yield* h.service.getStatus("emg-tier2-order");
      expect(status.state).toBe("acknowledged");
      expect(status.attempts.map((a) => [a.tier, a.workerId, a.outcome])).toEqual([
        ["owning_thread", undefined, "ack_timeout"],
        ["emergency_worker", "w-unfunded", "skipped_out_of_budget"],
        ["emergency_worker", "w-first-funded", "ack_timeout"],
        ["emergency_worker", "w-second-funded", "acknowledged"],
      ]);
      expect(yield* Queue.size(h.gpuSwitchQueue)).toBe(0);
    }).pipe(Effect.scoped),
);

it.effect(
  "triggers Tier 3 local NInfer via gpu-switch, polls serve_status until SERVING, and does not escalate past Tier 3",
  () =>
    Effect.gen(function* () {
      let pollStep = 0;
      const phases = ["WAITING_GPU", "STARTING", "SERVING"] as const;
      const h = yield* makeHarness({
        owningShell: makeShell({
          status: "failed",
          lastErrorClass: "usage_limit",
          usageLimitResetAt: FUTURE_RESET_ISO,
        }),
        routeAvailability: () => ({
          status: "unavailable",
          retryAt: FUTURE_RESET_ISO,
          source: "cliproxy",
        }),
        settings: {
          emergency: {
            gpuSwitchSocketPath: "/tmp/test-gpu-switch.sock",
            workers: [
              { id: "remote-1", modelSelection: CODEX_SELECTION, enabled: true },
              {
                id: "local-ninfer",
                modelSelection: LOCAL_SELECTION,
                enabled: true,
                localNinferFallback: true,
              },
            ],
          },
        },
        gpuSwitchEmergency: () =>
          Effect.succeed({
            ok: true,
            message: "switching to NInfer",
            serve: { phase: "SWITCHING_TO_NINFER", profile_current: null, profile_pending: "mtp" },
          }),
        gpuSwitchStatus: () =>
          Effect.sync(() => {
            const phase = phases[Math.min(pollStep++, phases.length - 1)]!;
            return {
              ok: true,
              serve: {
                phase,
                profile_current: phase === "SERVING" ? "mtp" : null,
                profile_pending: null,
              },
            };
          }),
      });

      yield* h.service.trigger(
        OWNING_THREAD_ID,
        makeTriggerInput({ emergencyId: "emg-tier3", ackTimeoutSecs: 30 }),
      );

      // Tier 1 & Tier 2 skipped out of budget -> enters waiting_ninfer and calls emergency_ninfer.
      const triggerOp = yield* Queue.take(h.gpuSwitchQueue);
      expect(triggerOp).toEqual({
        op: "emergency_ninfer",
        socketPath: "/tmp/test-gpu-switch.sock",
        reason: "job_watchdog_escalation (all remote T3 emergency workers exhausted)",
      });
      expect((yield* h.service.getStatus("emg-tier3")).state).toBe("waiting_ninfer");

      // Poll 1: WAITING_GPU
      yield* TestClock.adjust("2 seconds");
      expect(yield* Queue.take(h.gpuSwitchQueue)).toEqual({
        op: "serve_status",
        socketPath: "/tmp/test-gpu-switch.sock",
      });
      expect(h.getLaunchCallCount()).toBe(0);

      // Poll 2: STARTING
      yield* TestClock.adjust("2 seconds");
      expect(yield* Queue.take(h.gpuSwitchQueue)).toEqual({
        op: "serve_status",
        socketPath: "/tmp/test-gpu-switch.sock",
      });
      expect(h.getLaunchCallCount()).toBe(0);

      // Poll 3: SERVING -> launches local NInfer sub-agent!
      yield* TestClock.adjust("2 seconds");
      expect(yield* Queue.take(h.gpuSwitchQueue)).toEqual({
        op: "serve_status",
        socketPath: "/tmp/test-gpu-switch.sock",
      });

      const localLaunch = yield* Queue.take(h.launchQueue);
      expect(localLaunch.input.modelSelection).toEqual(LOCAL_SELECTION);
      expect(localLaunch.input.subagentParent?.parentThreadId).toBe(OWNING_THREAD_ID);

      // If Tier 3 misses ack timeout, it ends as exhausted with no further escalation.
      yield* TestClock.adjust("30 seconds");
      const finalStatus = yield* h.service.getStatus("emg-tier3");
      expect(finalStatus.state).toBe("exhausted");
      expect(finalStatus.tier).toBe("local_ninfer");
      expect(h.getLaunchCallCount()).toBe(1);
    }).pipe(Effect.scoped),
);

it.effect("stops waiting for NInfer immediately if acknowledged out-of-band", () =>
  Effect.gen(function* () {
    const h = yield* makeHarness({
      owningShell: makeShell({
        status: "failed",
        lastErrorClass: "usage_limit",
        usageLimitResetAt: FUTURE_RESET_ISO,
      }),
      routeAvailability: () => ({
        status: "unavailable",
        retryAt: FUTURE_RESET_ISO,
        source: "cliproxy",
      }),
      settings: {
        emergency: {
          workers: [
            {
              id: "local-ninfer",
              modelSelection: LOCAL_SELECTION,
              enabled: true,
              localNinferFallback: true,
            },
          ],
        },
      },
      gpuSwitchEmergency: () =>
        Effect.succeed({
          ok: true,
          message: "switching",
          serve: { phase: "SWITCHING_TO_NINFER", profile_current: null, profile_pending: "mtp" },
        }),
      gpuSwitchStatus: () =>
        Effect.succeed({
          ok: true,
          serve: { phase: "STARTING", profile_current: null, profile_pending: "mtp" },
        }),
    });

    yield* h.service.trigger(OWNING_THREAD_ID, makeTriggerInput({ emergencyId: "emg-oob-ack" }));
    yield* Queue.take(h.gpuSwitchQueue);
    expect((yield* h.service.getStatus("emg-oob-ack")).state).toBe("waiting_ninfer");

    // Out-of-band HTTP ack arrives while waiting for NInfer.
    yield* h.service.acknowledge("emg-oob-ack", {
      acknowledgedBy: "operator",
      note: "Resolved manually",
    });
    yield* TestClock.adjust("10 seconds");

    expect(yield* Queue.size(h.gpuSwitchQueue)).toBe(0);
    expect(h.getLaunchCallCount()).toBe(0);
    expect((yield* h.service.getStatus("emg-oob-ack")).state).toBe("acknowledged");
  }).pipe(Effect.scoped),
);

it.effect("proceeds immediately when emergency_ninfer already replies SERVING", () =>
  Effect.gen(function* () {
    const h = yield* makeHarness({
      owningShell: makeShell({
        status: "failed",
        lastErrorClass: "usage_limit",
        usageLimitResetAt: FUTURE_RESET_ISO,
      }),
      routeAvailability: () => ({
        status: "unavailable",
        retryAt: FUTURE_RESET_ISO,
        source: "cliproxy",
      }),
      settings: {
        emergency: {
          workers: [
            {
              id: "local-ninfer",
              modelSelection: LOCAL_SELECTION,
              enabled: true,
              localNinferFallback: true,
            },
          ],
        },
      },
      gpuSwitchEmergency: () =>
        Effect.succeed({
          ok: true,
          message: "NInfer already serving",
          serve: { phase: "SERVING", profile_current: "mtp", profile_pending: null },
        }),
    });

    yield* h.service.trigger(
      OWNING_THREAD_ID,
      makeTriggerInput({ emergencyId: "emg-already-serving" }),
    );
    const op = yield* Queue.take(h.gpuSwitchQueue);
    expect(op.op).toBe("emergency_ninfer");

    const launched = yield* Queue.take(h.launchQueue);
    expect(launched.input.modelSelection).toEqual(LOCAL_SELECTION);
    expect(yield* Queue.size(h.gpuSwitchQueue)).toBe(0);
  }).pipe(Effect.scoped),
);

it.effect("returns existing status idempotently on duplicate emergencyId trigger", () =>
  Effect.gen(function* () {
    const h = yield* makeHarness();

    const first = yield* h.service.trigger(
      OWNING_THREAD_ID,
      makeTriggerInput({ emergencyId: "emg-idem" }),
    );
    yield* Queue.take(h.sendQueue);
    const second = yield* h.service.trigger(
      OWNING_THREAD_ID,
      makeTriggerInput({ emergencyId: "emg-idem" }),
    );

    expect(second.emergencyId).toBe(first.emergencyId);
    expect(h.getSendCallCount()).toBe(1);
  }).pipe(Effect.scoped),
);

it.live("GpuSwitchClient speaks locked NDJSON wire protocol over a real Unix domain socket", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-gpu-switch-" });
    const socketPath = path.join(tempDir, "host.sock");
    const receivedOps: Array<Record<string, unknown>> = [];
    let statusCalls = 0;

    yield* Effect.acquireRelease(
      Effect.callback<NodeNet.Server>((resume) => {
        const server = NodeNet.createServer((socket) => {
          let buf = "";
          socket.on("data", (chunk) => {
            buf += chunk.toString("utf8");
            const idx = buf.indexOf("\n");
            if (idx === -1) return;
            const line = buf.slice(0, idx);
            const parsed = JSON.parse(line) as Record<string, unknown>;
            receivedOps.push(parsed);
            if (parsed.op === "emergency_ninfer") {
              socket.end(
                `${JSON.stringify({
                  ok: true,
                  message: "escalating local GPU jobs",
                  serve: {
                    phase: "SWITCHING_TO_NINFER",
                    profile_current: null,
                    profile_pending: "mtp",
                  },
                })}\n`,
              );
            } else if (parsed.op === "serve_status") {
              statusCalls += 1;
              if (statusCalls === 1) {
                socket.end(
                  `${JSON.stringify({
                    ok: true,
                    serve: {
                      phase: "SERVING",
                      profile_current: "mtp",
                      profile_pending: null,
                    },
                  })}\n`,
                );
              } else {
                socket.end(`${JSON.stringify({ ok: false, error: "arbiter disconnected" })}\n`);
              }
            }
          });
        });
        server.listen(socketPath, () => resume(Effect.succeed(server)));
      }),
      (server) =>
        Effect.promise(
          () =>
            new Promise<void>((resolve) => {
              server.close(() => resolve());
            }),
        ),
    );

    const client = yield* GpuSwitchClient.GpuSwitchClient;
    const triggerReply = yield* client.emergencyNinfer({
      socketPath,
      reason: "watchdog timeout",
    });
    expect(triggerReply).toEqual({
      ok: true,
      message: "escalating local GPU jobs",
      serve: { phase: "SWITCHING_TO_NINFER", profile_current: null, profile_pending: "mtp" },
    });
    expect(GpuSwitchClient.isGpuSwitchServing(triggerReply)).toBe(false);
    expect(GpuSwitchClient.isGpuSwitchFailed(triggerReply)).toBe(false);

    const servingReply = yield* client.serveStatus({ socketPath });
    expect(servingReply).toEqual({
      ok: true,
      serve: { phase: "SERVING", profile_current: "mtp", profile_pending: null },
    });
    expect(GpuSwitchClient.isGpuSwitchServing(servingReply)).toBe(true);

    const rejectedError = yield* client.serveStatus({ socketPath }).pipe(Effect.flip);
    expect(rejectedError._tag).toBe("GpuSwitchError");
    expect(rejectedError.operation).toBe("rejected");
    expect(rejectedError.reason).toBe("arbiter disconnected");

    expect(receivedOps).toEqual([
      { op: "emergency_ninfer", reason: "watchdog timeout" },
      { op: "serve_status" },
      { op: "serve_status" },
    ]);
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(GpuSwitchClient.layer, NodeServices.layer))),
);
