import { assert, describe, expect, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  ProjectId,
  ProviderSessionId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { makeRun, makeThread } from "../../testkit/PersistenceFixtures.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderMemoryRecycleService from "./ProviderMemoryRecycleService.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";

const GIB = 1024 * 1024 * 1024;
const MIB = 1024 * 1024;

const THREAD_ID = ThreadId.make("thread:agy-mem-1");
const PROJECT_ID = ProjectId.make("project:agy-mem-1");
const SESSION_ID = ProviderSessionId.make("provider-session:agy-mem-1");
const INSTANCE_ID = ProviderInstanceId.make("antigravity");
const DRIVER = ProviderDriverKind.make("antigravity");
const NOW = DateTime.makeUnsafe("2026-04-18T12:00:00.000Z");

type MessageDispatchCommand = Extract<
  OrchestrationV2Command,
  { readonly type: "message.dispatch" }
>;

interface MutableThreadFixture {
  thread: OrchestrationV2AppThread;
  runs: Array<OrchestrationV2Run>;
  messages: Array<OrchestrationV2ConversationMessage>;
  runtimeRequests: Array<OrchestrationV2RuntimeRequest>;
}

interface ReleaseCall {
  readonly providerSessionId: ProviderSessionId;
  readonly reason: ProviderSessionManager.ProviderSessionReleaseReason;
  readonly detail?: string;
}

const makeUserMessage = (input: {
  readonly id: string;
  readonly text: string;
  readonly createdBy?: "user" | "agent" | "system";
  readonly creationSource?: "web" | "server";
}): OrchestrationV2ConversationMessage => ({
  id: MessageId.make(input.id),
  threadId: THREAD_ID,
  runId: null,
  nodeId: null,
  role: "user",
  text: input.text,
  attachments: [],
  streaming: false,
  createdBy: input.createdBy ?? "user",
  creationSource: input.creationSource ?? "web",
  createdAt: NOW,
  updatedAt: NOW,
});

const makeRecycleHarness = (options: {
  readonly limitMb?: number;
  readonly env?: Record<string, string | undefined>;
  readonly pollIntervalMs?: number;
  readonly yieldTimeoutMs?: number;
  readonly recycleCooldownMs?: number;
  readonly immediateOverLimitBackoffMs?: number;
  readonly initialRunStatus?: OrchestrationV2Run["status"] | null;
  readonly initialRuntimeRequests?: ReadonlyArray<OrchestrationV2RuntimeRequest>;
  readonly initialHasPendingBackgroundWork?: boolean;
  readonly initialIsSharedProcess?: boolean;
  readonly initialInspected?: ProviderMemoryRecycleService.InspectedAntigravityProcess | undefined;
}) =>
  Effect.gen(function* () {
    const lifecyclePubSub = yield* PubSub.unbounded<OrchestrationV2DomainEvent>();
    const lifecycleSubscribed = yield* Deferred.make<void>();

    const initialRuns: Array<OrchestrationV2Run> =
      options.initialRunStatus === null || options.initialRunStatus === undefined
        ? []
        : [
            makeRun(THREAD_ID, RunId.make("run:initial-1"), NOW, {
              ordinal: 1,
              userMessageId: MessageId.make("msg:user-1"),
              providerInstanceId: INSTANCE_ID,
              modelSelection: { instanceId: INSTANCE_ID, model: "gemini-4-neon" },
              status: options.initialRunStatus,
              requestedAt: NOW,
              startedAt: NOW,
            }),
          ];

    const state: {
      fixture: MutableThreadFixture;
      liveSessions: Array<ProviderSessionManager.LiveAntigravitySessionInfo>;
      inspected: ProviderMemoryRecycleService.InspectedAntigravityProcess | undefined;
      failRelease: boolean;
      dispatches: Array<MessageDispatchCommand>;
      releases: Array<ReleaseCall>;
      onDispatchWaiters: Array<(cmd: MessageDispatchCommand) => void>;
      onReleaseWaiters: Array<(call: ReleaseCall) => void>;
    } = {
      fixture: {
        thread: makeThread(THREAD_ID, NOW, {
          projectId: PROJECT_ID,
          providerInstanceId: INSTANCE_ID,
          modelSelection: { instanceId: INSTANCE_ID, model: "gemini-4-neon" },
        }),
        runs: initialRuns,
        messages: [makeUserMessage({ id: "msg:user-1", text: "Do the work" })],
        runtimeRequests: [...(options.initialRuntimeRequests ?? [])],
      },
      liveSessions: [
        {
          providerSessionId: SESSION_ID,
          attachedThreadIds: [THREAD_ID],
          hasPendingBackgroundWork: options.initialHasPendingBackgroundWork ?? false,
          ...(options.initialIsSharedProcess === undefined
            ? {}
            : { isSharedProcess: options.initialIsSharedProcess }),
        },
      ],
      inspected: options.initialInspected,
      failRelease: false,
      dispatches: [],
      releases: [],
      onDispatchWaiters: [],
      onReleaseWaiters: [],
    };

    const waitForDispatchCount = (count: number) =>
      Effect.gen(function* () {
        if (state.dispatches.length >= count) return;
        const done = yield* Deferred.make<void>();
        const listener = () => {
          if (state.dispatches.length >= count) {
            Deferred.doneUnsafe(done, Exit.void);
          }
        };
        state.onDispatchWaiters.push(listener);
        yield* Deferred.await(done);
      });

    const waitForReleaseCount = (count: number) =>
      Effect.gen(function* () {
        if (state.releases.length >= count) return;
        const done = yield* Deferred.make<void>();
        const listener = () => {
          if (state.releases.length >= count) {
            Deferred.doneUnsafe(done, Exit.void);
          }
        };
        state.onReleaseWaiters.push(listener);
        yield* Deferred.await(done);
      });

    const emitEvent = (event: OrchestrationV2DomainEvent) =>
      PubSub.publish(lifecyclePubSub, event).pipe(Effect.asVoid);

    const mockOrchestrator = {
      getThreadRecords: (threadId: ThreadId) =>
        Effect.sync(() => {
          if (threadId !== THREAD_ID) {
            throw new Error(`Unexpected threadId: ${threadId}`);
          }
          return {
            thread: state.fixture.thread,
            runs: [...state.fixture.runs],
            messages: [...state.fixture.messages],
            runtimeRequests: [...state.fixture.runtimeRequests],
          };
        }),
      dispatch: (command: OrchestrationV2Command) =>
        Effect.sync(() => {
          if (command.type === "message.dispatch") {
            state.dispatches.push(command);
            state.fixture.messages.push(
              makeUserMessage({
                id: command.messageId,
                text: command.text,
                createdBy: command.createdBy ?? "user",
                creationSource: command.creationSource === "server" ? "server" : "web",
              }),
            );
            for (const listener of state.onDispatchWaiters) listener(command);
          }
          return {
            commandId: command.commandId,
            replayed: false,
            storedEvents: [],
            effects: [],
          };
        }),
      streamReactorEvents: () =>
        Stream.unwrap(
          PubSub.subscribe(lifecyclePubSub).pipe(
            Effect.tap(() => Deferred.succeed(lifecycleSubscribed, undefined)),
            Effect.map((subscription) => Stream.fromSubscription(subscription)),
          ),
        ),
    } as unknown as Orchestrator.OrchestratorV2Shape;

    const mockProviderSessions = {
      shutdown: Effect.void,
      listLiveAntigravitySessions: Effect.sync(() => [...state.liveSessions]),
      release: (input: ReleaseCall) =>
        Effect.gen(function* () {
          state.releases.push(input);
          for (const listener of state.onReleaseWaiters) listener(input);
          if (state.failRelease) {
            return yield* new ProviderSessionManager.ProviderSessionReleaseError({
              providerSessionId: input.providerSessionId,
              reason: input.reason,
              cause: new Error("simulated release failure"),
            });
          }
          state.liveSessions = state.liveSessions.filter(
            (session) => session.providerSessionId !== input.providerSessionId,
          );
        }),
      isLive: (id: ProviderSessionId) =>
        Effect.sync(() => state.liveSessions.some((s) => s.providerSessionId === id)),
      get: () => Effect.succeedNone,
      getOrReopen: () => Effect.die("unused"),
      open: () => Effect.die("unused"),
      checkCompatible: () => Effect.void,
      close: () => Effect.void,
      closeInstance: () => Effect.void,
      detach: () => Effect.void,
      holdForTurnStart: (_input, effect) => effect,
      releaseUnlessBusy: () => Effect.succeed(false),
      otherWorkingThreads: () => Effect.succeed([]),
      forgetLoadedProviderThread: () => Effect.void,
      migrateSessionWorkspace: () => Effect.void,
      subscribePromptSuggestion: () => Stream.empty,
    } satisfies ProviderSessionManager.ProviderSessionManagerV2Shape;

    const inspector: ProviderMemoryRecycleService.AntigravityProcessInspector = {
      inspect: () => Effect.sync(() => state.inspected),
    };

    const serviceLayer = ProviderMemoryRecycleService.layerWithOptions({
      config: {
        pollIntervalMs: options.pollIntervalMs ?? 60_000,
        yieldTimeoutMs: options.yieldTimeoutMs ?? 120_000,
        recycleCooldownMs: options.recycleCooldownMs ?? 15 * 60_000,
        immediateOverLimitBackoffMs: options.immediateOverLimitBackoffMs ?? 60 * 60_000,
      },
      inspector,
    }).pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.succeed(Orchestrator.OrchestratorV2, mockOrchestrator),
          Layer.succeed(ProviderSessionManager.ProviderSessionManagerV2, mockProviderSessions),
          ServerSettings.layerTest({
            antigravityMemoryRecycleLimitMb: options.limitMb ?? 1536,
          }),
          Layer.succeed(HostProcess.Environment, options.env ?? {}),
        ),
      ),
    );

    yield* Layer.build(serviceLayer);
    yield* Deferred.await(lifecycleSubscribed);

    return {
      state,
      emitEvent,
      waitForDispatchCount,
      waitForReleaseCount,
    };
  });

describe("Linux /proc and cgroup process inspection parsers", () => {
  it("sums VmRSS and VmSwap from /proc/<pid>/status in bytes", () => {
    const status = [
      "Name:\tagy",
      "State:\tS (sleeping)",
      "VmSize:\t 4000000 kB",
      "VmRSS:\t 1200000 kB",
      "VmSwap:\t  500000 kB",
    ].join("\n");
    expect(ProviderMemoryRecycleService.parseLinuxProcStatusMemoryBytes(status)).toBe(
      (1_200_000 + 500_000) * 1024,
    );
    expect(
      ProviderMemoryRecycleService.parseLinuxProcStatusMemoryBytes(
        "Name:\tagy\nVmRSS:\t 1024 kB\n",
      ),
    ).toBe(1024 * 1024);
    expect(ProviderMemoryRecycleService.parseLinuxProcStatusMemoryBytes("Name:\tagy\n")).toBe(
      undefined,
    );
  });

  it("parses cgroup.procs and resolves the systemd user-manager prefix", () => {
    expect(ProviderMemoryRecycleService.parseLinuxCgroupProcs("101\n202\n101\n\n 303 \n")).toEqual([
      101, 202, 303,
    ]);
    expect(
      ProviderMemoryRecycleService.resolveLinuxCgroupUserServicePrefix(
        "0::/user.slice/user-1000.slice/user@1000.service/app.slice/t3code.service\n",
      ),
    ).toBe("/user.slice/user-1000.slice/user@1000.service");
    expect(
      ProviderMemoryRecycleService.resolveLinuxCgroupUserServicePrefix(
        "0::/user.slice/user-1000.slice/session-2.scope\n",
        1000,
      ),
    ).toBe("/user.slice/user-1000.slice/user@1000.service");
  });

  it("ignores t3-session-keeper and passive async-inbox curl listeners while detecting real child jobs", () => {
    const agyStatus = "Name:\tagy\nVmRSS:\t 1500000 kB\nVmSwap:\t  600000 kB\n";
    const keeperProc: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1001,
      comm: "t3-session-keep",
      cmdline: [
        "/nix/store/abc-t3code-session-keeper/bin/t3-session-keeper",
        "serve",
        "/run/x.sock",
      ],
    };
    const agyProc: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1002,
      comm: "agy",
      cmdline: ["agy", "acp", "--disable-telemetry"],
      statusText: agyStatus,
    };
    const passiveCurlLegacy: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1003,
      comm: "curl",
      cmdline: ["curl", "-sS", "http://127.0.0.1:3773/api/async-inbox/wait?token=abc"],
    };
    const passiveCurlInternal: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1004,
      comm: "curl",
      cmdline: [
        "curl",
        "-sS",
        "--no-buffer",
        "http://127.0.0.1:3773/api/internal/async-inbox/wait?token=xyz",
      ],
    };
    const passiveBashWrapper: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1005,
      comm: "bash",
      cmdline: [
        "bash",
        "-c",
        "curl -sS --no-buffer 'http://127.0.0.1:3773/api/internal/async-inbox/wait?token=xyz'",
      ],
    };

    expect(
      ProviderMemoryRecycleService.inspectLinuxScopeProcesses([
        keeperProc,
        agyProc,
        passiveCurlLegacy,
        passiveCurlInternal,
        passiveBashWrapper,
      ]),
    ).toEqual({
      agyPid: 1002,
      memoryBytes: (1_500_000 + 600_000) * 1024,
      hasLiveChildProcesses: false,
    });

    const realChildren: ReadonlyArray<ProviderMemoryRecycleService.LinuxProcessSnapshot> = [
      { pid: 2001, comm: "bash", cmdline: ["bash", "-c", "sleep 300"] },
      { pid: 2002, comm: "python3", cmdline: ["python3", "train.py"] },
      { pid: 2003, comm: "nix", cmdline: ["nix", "build", ".#pkg"] },
      {
        pid: 2004,
        comm: "bash",
        cmdline: [
          "bash",
          "-c",
          "curl -sS http://127.0.0.1:3773/api/async-inbox/wait && python3 train.py",
        ],
      },
    ];
    for (const child of realChildren) {
      expect(
        ProviderMemoryRecycleService.inspectLinuxScopeProcesses([keeperProc, agyProc, child]),
      ).toEqual({
        agyPid: 1002,
        memoryBytes: (1_500_000 + 600_000) * 1024,
        hasLiveChildProcesses: true,
      });
    }
  });

  it("exempts configured and T3CODE_MCP_SERVER-tagged stdio MCP servers and their descendants while still blocking on real jobs or shell-spawned commands", () => {
    const agyStatus = "Name:\tagy\nVmRSS:\t 1500000 kB\nVmSwap:\t  600000 kB\n";
    const keeperProc: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1001,
      comm: "t3-session-keep",
      cmdline: [
        "/nix/store/abc-t3code-session-keeper/bin/t3-session-keeper",
        "serve",
        "/run/x.sock",
      ],
    };
    const agyProc: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1002,
      comm: "agy",
      cmdline: ["agy", "acp", "--disable-telemetry"],
      statusText: agyStatus,
    };
    const configuredMcpServers = [
      { command: "mayday-mcp-stdio", args: [] },
      { command: "npx", args: ["-y", "@acme/tools-mcp"] },
    ];

    // 1. Already-running scope (no T3CODE_MCP_SERVER=1 yet): configured stdio MCP server + wrapper -> child descendant + T3 acp-mcp-bridge.
    const maydayUntagged: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1010,
      ppid: 1002,
      pgid: 1002,
      comm: "mayday-mcp-stdi",
      cmdline: ["/nix/store/xyz-mayday/bin/mayday-mcp-stdio"],
    };
    const npxWrapper: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1011,
      ppid: 1002,
      pgid: 1002,
      comm: "npx",
      cmdline: ["/usr/bin/npx", "-y", "@acme/tools-mcp", "--port", "0"],
    };
    const npxChild: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1012,
      ppid: 1011,
      pgid: 1002,
      comm: "node",
      cmdline: ["node", "/home/user/.npm/_npx/acme/bin/tools-mcp.js"],
    };
    const acpBridge: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1013,
      ppid: 1002,
      pgid: 1002,
      comm: "node",
      cmdline: ["/usr/bin/node", "/opt/t3/bin.mjs", "acp-mcp-bridge"],
    };

    expect(
      ProviderMemoryRecycleService.inspectLinuxScopeProcesses(
        [keeperProc, agyProc, maydayUntagged, npxWrapper, npxChild, acpBridge],
        { configuredStdioMcpServers: configuredMcpServers },
      ),
    ).toEqual({
      agyPid: 1002,
      memoryBytes: (1_500_000 + 600_000) * 1024,
      hasLiveChildProcesses: false,
    });

    // 2. Tagged stdio MCP server (T3CODE_MCP_SERVER=1 via environText or isMcpServer flag), even without configured list.
    const taggedMcp: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1020,
      ppid: 1002,
      comm: "custom-mcp",
      cmdline: ["/opt/custom-mcp"],
      environText: "PATH=/usr/bin\0T3CODE_MCP_SERVER=1\0",
    };
    const taggedMcpChild: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1021,
      ppid: 1020,
      comm: "worker",
      cmdline: ["worker", "--serve"],
    };
    const flagTaggedMcp: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 1022,
      ppid: 1002,
      comm: "other-mcp",
      cmdline: ["/opt/other-mcp"],
      isMcpServer: true,
    };
    expect(
      ProviderMemoryRecycleService.inspectLinuxScopeProcesses([
        keeperProc,
        agyProc,
        taggedMcp,
        taggedMcpChild,
        flagTaggedMcp,
      ]),
    ).toEqual({
      agyPid: 1002,
      memoryBytes: (1_500_000 + 600_000) * 1024,
      hasLiveChildProcesses: false,
    });

    // 3. Configured MCP server + real background job still blocks recycling.
    const realJob: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 2001,
      ppid: 1002,
      comm: "cargo",
      cmdline: ["cargo", "build", "--release"],
    };
    expect(
      ProviderMemoryRecycleService.inspectLinuxScopeProcesses(
        [keeperProc, agyProc, maydayUntagged, realJob],
        { configuredStdioMcpServers: configuredMcpServers },
      ),
    ).toEqual({
      agyPid: 1002,
      memoryBytes: (1_500_000 + 600_000) * 1024,
      hasLiveChildProcesses: true,
    });

    // 4. Safety check: a tool shell running the same binary name outside ppid === agy.pid is NOT exempted.
    const toolShell: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 2010,
      ppid: 1002,
      comm: "bash",
      cmdline: ["bash", "-c", "mayday-mcp-stdio"],
    };
    const shellSpawnedSameName: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 2011,
      ppid: 2010,
      comm: "mayday-mcp-stdi",
      cmdline: ["/nix/store/xyz-mayday/bin/mayday-mcp-stdio"],
    };
    expect(
      ProviderMemoryRecycleService.inspectLinuxScopeProcesses(
        [keeperProc, agyProc, toolShell, shellSpawnedSameName],
        { configuredStdioMcpServers: configuredMcpServers },
      ),
    ).toEqual({
      agyPid: 1002,
      memoryBytes: (1_500_000 + 600_000) * 1024,
      hasLiveChildProcesses: true,
    });
    // Even if the shell exited and reparented the process away from agy (ppid = 1), it is NOT exempted without T3CODE_MCP_SERVER=1.
    const orphanedSameName: ProviderMemoryRecycleService.LinuxProcessSnapshot = {
      pid: 2012,
      ppid: 1,
      comm: "mayday-mcp-stdi",
      cmdline: ["/nix/store/xyz-mayday/bin/mayday-mcp-stdio"],
    };
    expect(
      ProviderMemoryRecycleService.inspectLinuxScopeProcesses(
        [keeperProc, agyProc, orphanedSameName],
        { configuredStdioMcpServers: configuredMcpServers },
      ),
    ).toEqual({
      agyPid: 1002,
      memoryBytes: (1_500_000 + 600_000) * 1024,
      hasLiveChildProcesses: true,
    });
  });
});

describe("ProviderMemoryRecycleService", () => {
  it.effect(
    "recycles an idle Antigravity session over limit immediately and silently without sending chat messages",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "completed",
          initialInspected: {
            agyPid: 4201,
            memoryBytes: 2 * GIB,
            hasLiveChildProcesses: false,
          },
        });

        yield* TestClock.adjust(Duration.seconds(60));
        yield* harness.waitForReleaseCount(1);

        assert.lengthOf(harness.state.releases, 1);
        expect(harness.state.releases[0]).toEqual({
          providerSessionId: SESSION_ID,
          reason: "memory_recycle",
          detail: "Recycled Antigravity harness after exceeding memory limit.",
        });
        assert.lengthOf(harness.state.dispatches, 0);
      }),
  );

  it.effect(
    "steers an active Antigravity turn to yield, re-checks safety gates after completion, releases, and dispatches continue",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "running",
          initialInspected: {
            agyPid: 4202,
            memoryBytes: Math.round(2.4 * GIB),
            hasLiveChildProcesses: false,
          },
        });

        yield* TestClock.adjust(Duration.seconds(60));
        yield* harness.waitForDispatchCount(1);

        const steerCmd = harness.state.dispatches[0]!;
        expect(steerCmd.messageId.startsWith("memory-recycle:yield-msg:")).toBe(true);
        expect(steerCmd.createdBy).toBe("system");
        expect(steerCmd.creationSource).toBe("server");
        expect(steerCmd.dispatchMode).toEqual({
          type: "steer_active",
          targetRunId: RunId.make("run:initial-1"),
        });
        expect(steerCmd.text).toContain("currently using 2.4 GiB memory");
        assert.lengthOf(harness.state.releases, 0);

        const completedRun: OrchestrationV2Run = {
          ...harness.state.fixture.runs[0]!,
          status: "completed",
          completedAt: NOW,
        };
        harness.state.fixture.runs[0] = completedRun;
        yield* harness.emitEvent({
          id: EventId.make("evt:run-completed"),
          type: "run.updated",
          threadId: THREAD_ID,
          runId: completedRun.id,
          driver: DRIVER,
          occurredAt: NOW,
          payload: completedRun,
        });

        yield* harness.waitForReleaseCount(1);
        yield* harness.waitForDispatchCount(2);

        expect(harness.state.releases[0]?.reason).toBe("memory_recycle");
        const continueCmd = harness.state.dispatches[1]!;
        expect(continueCmd.messageId.startsWith("memory-recycle:continue-msg:")).toBe(true);
        expect(continueCmd.text).toBe("continue");
        expect(continueCmd.createdBy).toBe("system");
        expect(continueCmd.creationSource).toBe("server");
        expect(continueCmd.dispatchMode).toEqual({ type: "start_immediately" });
        // Same deterministic uid links the yield and continue messages.
        expect(continueCmd.messageId.replace("memory-recycle:continue-msg:", "")).toBe(
          steerCmd.messageId.replace("memory-recycle:yield-msg:", ""),
        );
      }),
  );

  it.effect(
    "still dispatches continue if releasing the yielded harness fails so the thread is never stranded",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "running",
          initialInspected: {
            agyPid: 4203,
            memoryBytes: 2 * GIB,
            hasLiveChildProcesses: false,
          },
        });
        harness.state.failRelease = true;

        yield* TestClock.adjust(Duration.seconds(60));
        yield* harness.waitForDispatchCount(1);

        const completedRun: OrchestrationV2Run = {
          ...harness.state.fixture.runs[0]!,
          status: "completed",
          completedAt: NOW,
        };
        harness.state.fixture.runs[0] = completedRun;
        yield* harness.emitEvent({
          id: EventId.make("evt:run-completed-release-fail"),
          type: "run.updated",
          threadId: THREAD_ID,
          runId: completedRun.id,
          driver: DRIVER,
          occurredAt: NOW,
          payload: completedRun,
        });

        yield* harness.waitForReleaseCount(1);
        yield* harness.waitForDispatchCount(2);

        expect(harness.state.dispatches[1]?.text).toBe("continue");
        expect(
          harness.state.dispatches[1]?.messageId.startsWith("memory-recycle:continue-msg:"),
        ).toBe(true);
      }),
  );

  it.effect(
    "defers recycle while live child jobs or pending background work exist, then recycles cleanly once they exit",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "completed",
          initialHasPendingBackgroundWork: true,
          initialInspected: {
            agyPid: 4204,
            memoryBytes: 3 * GIB,
            hasLiveChildProcesses: true,
          },
        });

        // Tick 1: both gates block recycle.
        yield* TestClock.adjust(Duration.seconds(60));
        assert.lengthOf(harness.state.releases, 0);
        assert.lengthOf(harness.state.dispatches, 0);

        // Tick 2: runtime background work clears, but OS child process still exists -> still blocked!
        harness.state.liveSessions[0] = {
          ...harness.state.liveSessions[0]!,
          hasPendingBackgroundWork: false,
        };
        yield* TestClock.adjust(Duration.seconds(60));
        assert.lengthOf(harness.state.releases, 0);

        // Child process exits; lifecycle event triggers immediate deferred recheck without waiting another poll!
        harness.state.inspected = {
          agyPid: 4204,
          memoryBytes: 3 * GIB,
          hasLiveChildProcesses: false,
        };
        const completedRun = harness.state.fixture.runs[0]!;
        yield* harness.emitEvent({
          id: EventId.make("evt:bg-finished"),
          type: "run.updated",
          threadId: THREAD_ID,
          runId: completedRun.id,
          driver: DRIVER,
          occurredAt: NOW,
          payload: completedRun,
        });

        yield* harness.waitForReleaseCount(1);
        expect(harness.state.releases[0]?.reason).toBe("memory_recycle");
      }),
  );

  it.effect(
    "does not kill agy if a background child job starts while yielding an active turn",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "running",
          initialInspected: {
            agyPid: 4205,
            memoryBytes: 2 * GIB,
            hasLiveChildProcesses: false,
          },
        });

        yield* TestClock.adjust(Duration.seconds(60));
        yield* harness.waitForDispatchCount(1);

        // Agent starts an in-scope background job before finishing its yielded turn.
        harness.state.inspected = {
          agyPid: 4205,
          memoryBytes: 2 * GIB,
          hasLiveChildProcesses: true,
        };
        const completedRun: OrchestrationV2Run = {
          ...harness.state.fixture.runs[0]!,
          status: "completed",
          completedAt: NOW,
        };
        harness.state.fixture.runs[0] = completedRun;
        yield* harness.emitEvent({
          id: EventId.make("evt:yield-with-bg"),
          type: "run.updated",
          threadId: THREAD_ID,
          runId: completedRun.id,
          driver: DRIVER,
          occurredAt: NOW,
          payload: completedRun,
        });

        // Advance another poll: still blocked while child job is live.
        yield* TestClock.adjust(Duration.seconds(60));
        assert.lengthOf(harness.state.releases, 0);
        assert.lengthOf(harness.state.dispatches, 1);

        // Once the child job finishes, the now-idle harness recycles cleanly on the next tick.
        harness.state.inspected = {
          agyPid: 4205,
          memoryBytes: 2 * GIB,
          hasLiveChildProcesses: false,
        };
        yield* TestClock.adjust(Duration.seconds(60));
        yield* harness.waitForReleaseCount(1);
        expect(harness.state.releases[0]?.reason).toBe("memory_recycle");
      }),
  );

  it.effect(
    "aborts recycle safely on human override message, thread archive, pending user question, or yield timeout",
    () =>
      Effect.gen(function* () {
        // 1. Pending user question blocks recycle completely.
        const pendingHarness = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "completed",
          initialRuntimeRequests: [
            {
              id: "req:pending-question",
              threadId: THREAD_ID,
              runId: RunId.make("run:initial-1"),
              providerTurnId: null,
              nodeId: "node:1",
              kind: "user_input",
              status: "pending",
              title: "Choose option",
              responseCapability: { type: "live", providerSessionId: SESSION_ID },
              createdAt: NOW,
              resolvedAt: null,
            } as unknown as OrchestrationV2RuntimeRequest,
          ],
          initialInspected: {
            agyPid: 4206,
            memoryBytes: 2 * GIB,
            hasLiveChildProcesses: false,
          },
        });
        yield* TestClock.adjust(Duration.seconds(60));
        assert.lengthOf(pendingHarness.state.releases, 0);
        assert.lengthOf(pendingHarness.state.dispatches, 0);

        // 2. Human override message during active yield aborts without releasing or continuing.
        const overrideHarness = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "running",
          initialInspected: {
            agyPid: 4207,
            memoryBytes: 2 * GIB,
            hasLiveChildProcesses: false,
          },
        });
        yield* TestClock.adjust(Duration.seconds(60));
        yield* overrideHarness.waitForDispatchCount(1);

        const humanMsg = makeUserMessage({
          id: "msg:human-override",
          text: "Actually stop and do X instead",
          createdBy: "user",
          creationSource: "web",
        });
        overrideHarness.state.fixture.messages.push(humanMsg);
        const overrideCompletedRun: OrchestrationV2Run = {
          ...overrideHarness.state.fixture.runs[0]!,
          status: "completed",
          completedAt: NOW,
        };
        overrideHarness.state.fixture.runs[0] = overrideCompletedRun;
        yield* overrideHarness.emitEvent({
          id: EventId.make("evt:human-override-complete"),
          type: "run.updated",
          threadId: THREAD_ID,
          runId: overrideCompletedRun.id,
          driver: DRIVER,
          occurredAt: NOW,
          payload: overrideCompletedRun,
        });
        yield* TestClock.adjust(Duration.seconds(5));
        assert.lengthOf(overrideHarness.state.releases, 0);
        assert.lengthOf(overrideHarness.state.dispatches, 1);

        // 3. Thread archive during active yield aborts without releasing or continuing.
        const archiveHarness = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "running",
          initialInspected: {
            agyPid: 4208,
            memoryBytes: 2 * GIB,
            hasLiveChildProcesses: false,
          },
        });
        yield* TestClock.adjust(Duration.seconds(60));
        yield* archiveHarness.waitForDispatchCount(1);
        archiveHarness.state.fixture.thread = {
          ...archiveHarness.state.fixture.thread,
          archivedAt: NOW,
        };
        yield* archiveHarness.emitEvent({
          id: EventId.make("evt:archived"),
          type: "thread.archived",
          threadId: THREAD_ID,
          driver: DRIVER,
          occurredAt: NOW,
          payload: archiveHarness.state.fixture.thread,
        });
        yield* TestClock.adjust(Duration.seconds(5));
        assert.lengthOf(archiveHarness.state.releases, 0);
        assert.lengthOf(archiveHarness.state.dispatches, 1);

        // 4. Yield timeout expires without completing -> aborts cleanly without releasing or continuing.
        const timeoutHarness = yield* makeRecycleHarness({
          limitMb: 1536,
          yieldTimeoutMs: 120_000,
          initialRunStatus: "running",
          initialInspected: {
            agyPid: 4209,
            memoryBytes: 2 * GIB,
            hasLiveChildProcesses: false,
          },
        });
        yield* TestClock.adjust(Duration.seconds(60));
        yield* timeoutHarness.waitForDispatchCount(1);
        yield* TestClock.adjust(Duration.seconds(125));
        assert.lengthOf(timeoutHarness.state.releases, 0);
        assert.lengthOf(timeoutHarness.state.dispatches, 1);
      }),
  );

  it.effect(
    "enforces 15-minute cooldown and 60-minute backoff when a freshly restarted agy immediately exceeds the limit",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeRecycleHarness({
          limitMb: 1536,
          pollIntervalMs: 60_000,
          recycleCooldownMs: 15 * 60_000,
          immediateOverLimitBackoffMs: 60 * 60_000,
          initialRunStatus: "completed",
          initialInspected: {
            agyPid: 5001,
            memoryBytes: 2 * GIB,
            hasLiveChildProcesses: false,
          },
        });

        // Initial recycle of PID 5001 at t = 1m.
        yield* TestClock.adjust(Duration.minutes(1));
        yield* harness.waitForReleaseCount(1);

        // Freshly restarted PID 5002 IMMEDIATELY exceeds limit on its first load (heavy conversation).
        harness.state.liveSessions = [
          {
            providerSessionId: SESSION_ID,
            attachedThreadIds: [THREAD_ID],
            hasPendingBackgroundWork: false,
          },
        ];
        harness.state.inspected = {
          agyPid: 5002,
          memoryBytes: 2 * GIB,
          hasLiveChildProcesses: false,
        };

        // At t = 2m: observes PID 5002 over limit on first sight -> triggers 60-minute backoff!
        yield* TestClock.adjust(Duration.minutes(1));
        assert.lengthOf(harness.state.releases, 1);

        // Even after 20 minutes (past the normal 15-minute cooldown), still backed off (no thrash loop).
        yield* TestClock.adjust(Duration.minutes(20));
        assert.lengthOf(harness.state.releases, 1);

        // Once the 60-minute backoff expires (+41 minutes -> total +61 minutes after first sight), eligible again.
        yield* TestClock.adjust(Duration.minutes(41));
        yield* harness.waitForReleaseCount(2);
        assert.lengthOf(harness.state.releases, 2);

        // Now fresh PID 5003 loads HEALTHY (< limit), then later leaks above limit after 15m cooldown.
        harness.state.liveSessions = [
          {
            providerSessionId: SESSION_ID,
            attachedThreadIds: [THREAD_ID],
            hasPendingBackgroundWork: false,
          },
        ];
        harness.state.inspected = {
          agyPid: 5003,
          memoryBytes: 512 * MIB,
          hasLiveChildProcesses: false,
        };
        yield* TestClock.adjust(Duration.minutes(1));
        assert.lengthOf(harness.state.releases, 2);

        // Spikes at +5m (still within 15m cooldown) -> not recycled yet.
        harness.state.inspected = {
          agyPid: 5003,
          memoryBytes: 2 * GIB,
          hasLiveChildProcesses: false,
        };
        yield* TestClock.adjust(Duration.minutes(5));
        assert.lengthOf(harness.state.releases, 2);

        // After 15m cooldown elapses (+11m more -> 17m after recycle) -> recycles cleanly!
        yield* TestClock.adjust(Duration.minutes(11));
        yield* harness.waitForReleaseCount(3);
        assert.lengthOf(harness.state.releases, 3);
      }),
  );

  it.effect("disables automatic recycling when limitMb is 0 (via setting or env override)", () =>
    Effect.gen(function* () {
      const disabledBySetting = yield* makeRecycleHarness({
        limitMb: 0,
        initialRunStatus: "completed",
        initialInspected: {
          agyPid: 6001,
          memoryBytes: 4 * GIB,
          hasLiveChildProcesses: false,
        },
      });
      yield* TestClock.adjust(Duration.minutes(2));
      assert.lengthOf(disabledBySetting.state.releases, 0);

      const disabledByEnv = yield* makeRecycleHarness({
        limitMb: 1536,
        env: { T3CODE_ANTIGRAVITY_MEMORY_LIMIT_MB: "0" },
        initialRunStatus: "completed",
        initialInspected: {
          agyPid: 6002,
          memoryBytes: 4 * GIB,
          hasLiveChildProcesses: false,
        },
      });
      yield* TestClock.adjust(Duration.minutes(2));
      assert.lengthOf(disabledByEnv.state.releases, 0);
    }),
  );

  it.effect(
    "skips memory recycling when runtime.isSharedProcess is true while keeping dedicated sessions active",
    () =>
      Effect.gen(function* () {
        const sharedIdle = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "completed",
          initialIsSharedProcess: true,
          initialInspected: {
            agyPid: 7001,
            memoryBytes: 4 * GIB,
            hasLiveChildProcesses: false,
          },
        });
        yield* TestClock.adjust(Duration.minutes(2));
        assert.lengthOf(sharedIdle.state.releases, 0);
        assert.lengthOf(sharedIdle.state.dispatches, 0);

        const sharedActive = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "running",
          initialIsSharedProcess: true,
          initialInspected: {
            agyPid: 7002,
            memoryBytes: 4 * GIB,
            hasLiveChildProcesses: false,
          },
        });
        yield* TestClock.adjust(Duration.minutes(2));
        assert.lengthOf(sharedActive.state.releases, 0);
        assert.lengthOf(sharedActive.state.dispatches, 0);

        const dedicatedIdle = yield* makeRecycleHarness({
          limitMb: 1536,
          initialRunStatus: "completed",
          initialIsSharedProcess: false,
          initialInspected: {
            agyPid: 7003,
            memoryBytes: 4 * GIB,
            hasLiveChildProcesses: false,
          },
        });
        yield* TestClock.adjust(Duration.minutes(1));
        yield* dedicatedIdle.waitForReleaseCount(1);
        assert.lengthOf(dedicatedIdle.state.releases, 1);
        assert.equal(dedicatedIdle.state.releases[0]?.reason, "memory_recycle");
      }),
  );
});
