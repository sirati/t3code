import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, expect, it } from "@effect/vitest";
import { McpServerName } from "@t3tools/contracts/agentTools";
import {
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2PendingBackgroundTask,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { T3_CODE_ASYNC_INBOX_INSTRUCTIONS } from "@t3tools/provider-core/server/orchestrationInstructions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { noCompatibilityPolicy } from "@t3tools/provider-core/server/compatibility";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import type * as EffectAcpSchema from "effect-acp/compat";

import {
  AcpProviderCapabilities,
  acpMcpContext,
  acpUnnamedTextEndsInsideCode,
  makeAcpAdapter,
  type AcpAdapterFlavor,
  type AcpSessionActivity,
} from "./adapter.ts";
import {
  makeFakeAcpRuntime,
  type FakeAcpRuntimeController,
  type FakeAcpRuntimeOptions,
} from "../testing.ts";

describe("acpMcpContext", () => {
  it("reaches gateway-routed servers over the stdio bridge when the agent takes no HTTP", () => {
    const endpoint = "http://127.0.0.1:3773/mcp";
    const context = acpMcpContext(
      {
        environmentId: EnvironmentId.make("environment"),
        threadId: ThreadId.make("thread"),
        providerSessionId: "session",
        providerInstanceId: ProviderInstanceId.make("fx"),
        endpoint,
        authorizationHeader: "Bearer session",
        browserToolsAvailable: false,
        tools: {
          servers: [
            {
              name: McpServerName.make("notes"),
              transport: {
                type: "http",
                url: `${endpoint}/up/notes`,
                headers: [{ name: "Authorization", value: "Bearer session", sensitive: true }],
              },
            },
            {
              name: McpServerName.make("mayday"),
              transport: {
                type: "stdio",
                command: "/usr/bin/mayday-mcp-stdio",
                args: [],
                env: [{ name: "CUSTOM", value: "ok", sensitive: false }],
              },
            },
          ],
          disabledSkills: [],
          fingerprint: "",
        },
      },
      { command: "/usr/bin/t3", entrypoint: undefined },
      true,
      undefined,
      undefined,
    );
    const bridged = context.servers.find((server) => server.name === "notes");
    expect(bridged).toMatchObject({
      command: "/usr/bin/t3",
      env: expect.arrayContaining([
        { name: "T3_ACP_MCP_ENDPOINT", value: `${endpoint}/up/notes` },
        { name: "T3_ACP_MCP_AUTHORIZATION", value: "Bearer session" },
        { name: "T3CODE_MCP_SERVER", value: "1" },
      ]),
    });
    const stdioServer = context.servers.find((server) => server.name === "mayday");
    expect(stdioServer).toMatchObject({
      command: "/usr/bin/mayday-mcp-stdio",
      env: [
        { name: "CUSTOM", value: "ok" },
        { name: "T3CODE_MCP_SERVER", value: "1" },
      ],
    });
    // Agent/terminal process environment must not inherit T3CODE_MCP_SERVER.
    expect(context.processEnvironment?.T3CODE_MCP_SERVER).toBeUndefined();
    // An agent that takes HTTP gets the gateway address directly.
    expect(context.httpServers.find((server) => server.name === "notes")).toMatchObject({
      type: "http",
      url: `${endpoint}/up/notes`,
    });
  });
});

describe("acpUnnamedTextEndsInsideCode", () => {
  it("treats closed code and plain text as safe to split", () => {
    expect(acpUnnamedTextEndsInsideCode("Let me check `config.json`.")).toBe(false);
    expect(acpUnnamedTextEndsInsideCode("Use \\`escaped\\` ticks.")).toBe(false);
    expect(acpUnnamedTextEndsInsideCode("Here is the script:\n```bash\necho ok\n```\n")).toBe(
      false,
    );
    expect(acpUnnamedTextEndsInsideCode("I'll search **/*.ts for usages.")).toBe(false);
    expect(acpUnnamedTextEndsInsideCode("Checking")).toBe(false);
    expect(acpUnnamedTextEndsInsideCode("")).toBe(false);
  });
});

const acpTestHostLayer = Layer.effect(
  ProviderHost.ProviderHost,
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const baseDir = yield* fileSystem
      .makeTempDirectoryScoped({ prefix: "t3-acp-adapter-test-" })
      .pipe(Effect.orDie);
    const stateDir = path.join(baseDir, "userdata");
    const providerStatusCacheDir = path.join(baseDir, "caches");
    const attachmentsDir = path.join(stateDir, "attachments");
    for (const directory of [stateDir, providerStatusCacheDir, attachmentsDir]) {
      yield* fileSystem.makeDirectory(directory, { recursive: true }).pipe(Effect.orDie);
    }
    const settings = yield* Ref.make(DEFAULT_SERVER_SETTINGS);
    return ProviderHost.ProviderHost.of({
      compatibility: noCompatibilityPolicy,
      paths: {
        cwd: process.cwd(),
        baseDir,
        stateDir,
        providerStatusCacheDir,
        attachmentsDir,
      },
      settings: {
        get: Ref.get(settings),
        withSnapshot: (use) => Ref.get(settings).pipe(Effect.flatMap(use)),
        changes: Stream.empty,
        subscribe: Effect.succeed(Stream.empty),
      },
      shouldRunBackgroundWork: () => Effect.succeed(true),
      resolveAttachmentPath: (attachment) => path.join(attachmentsDir, attachment.id),
      credentials: (namespace, bindingId) =>
        Effect.succeed({
          binding: { owner: "t3" as const, key: `${namespace}:${bindingId}` },
          get: Effect.succeedNone,
          set: () => Effect.void,
          remove: Effect.void,
        }),
    });
  }),
);

const acpAdapterTestLayer = Layer.mergeAll(
  IdAllocator.layer,
  McpProviderSessions.layer,
  acpTestHostLayer,
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const END_TURN: EffectAcpSchema.PromptResponse = { stopReason: "end_turn" };
const USAGE_UPDATE: EffectAcpSchema.SessionUpdate = {
  sessionUpdate: "usage_update",
  used: 120_000,
  size: 1_048_576,
};
const textChunk = (text: string): EffectAcpSchema.SessionUpdate => ({
  sessionUpdate: "agent_message_chunk",
  content: { type: "text", text },
});

const openAcpTestSession = Effect.fn("adapter.test.openAcpTestSession")(function* (options: {
  readonly flavor?: Partial<AcpAdapterFlavor>;
  readonly runtime?: FakeAcpRuntimeOptions;
  readonly initialPendingBackgroundTasks?: ReadonlyArray<OrchestrationV2PendingBackgroundTask>;
  readonly sessionId?: string;
}) {
  const driver = ProviderDriverKind.make("antigravity");
  const instanceId = ProviderInstanceId.make("antigravity-test");
  const threadId = ThreadId.make("thread-acp-regression");
  const providerSessionId = ProviderSessionId.make("provider-session-acp-regression");
  const sessionId = options.sessionId ?? "native-session-1";
  const modelSelection: ModelSelection = { instanceId, model: "default" };
  const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
    runtimeMode: "full-access",
    interactionMode: "default",
    cwd: process.cwd(),
  });
  const offers: Array<ProviderContinuationRequests.ProviderContinuationRequest> = [];
  let controller!: FakeAcpRuntimeController;
  let capturedActivity: Effect.Effect<AcpSessionActivity | undefined> | undefined;

  const adapter = yield* makeAcpAdapter({
    instanceId,
    selfInvocation: yield* resolveSelfInvocation(),
    continuationRequests: {
      offer: (request) =>
        Effect.sync(() => {
          offers.push(request);
        }),
    },
    flavor: {
      driver,
      capabilities: AcpProviderCapabilities,
      enablePostSettleContinuation: true,
      deferFinalizeForBackgroundWork: true,
      replyEndsWithUsageUpdate: true,
      steersWithPrompt: () => true,
      toolOutlivesPrompt: (tool) => tool.kind === "execute",
      postSettleCommandHold: {
        timeout: "30 minutes",
        isCommand: (tool) => tool.kind === "execute",
      },
      unsettledReplyVerifyGrace: "10 seconds",
      makeRuntime: (runtimeInput) =>
        Effect.gen(function* () {
          capturedActivity = runtimeInput.session?.activity;
          const fake = yield* makeFakeAcpRuntime({
            sessionId,
            ...options.runtime,
          });
          controller = fake.controller;
          return fake.attach(runtimeInput);
        }),
      ...options.flavor,
    },
  });

  const session = yield* adapter.openSession({
    providerSessionId,
    threadId,
    modelSelection,
    runtimePolicy,
  });

  const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
  const terminalQueue =
    yield* Queue.unbounded<
      Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }>
    >();
  yield* session.events.pipe(
    Stream.runForEach((event) =>
      Effect.sync(() => {
        events.push(event);
      }).pipe(
        Effect.andThen(
          event.type === "turn.terminal"
            ? Queue.offer(terminalQueue, event).pipe(Effect.asVoid)
            : Effect.void,
        ),
      ),
    ),
    Effect.forkScoped,
  );
  yield* Effect.yieldNow;

  const now = yield* DateTime.now;
  const appThread = {
    id: threadId,
    projectId: ProjectId.make("project-acp-regression"),
    title: "ACP regression thread",
    providerInstanceId: instanceId,
    modelSelection,
    runtimeMode: runtimePolicy.runtimeMode,
    interactionMode: runtimePolicy.interactionMode,
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: {
      rootThreadId: threadId,
      parentThreadId: null,
      relationshipToParent: null,
      forkedFromRunId: null,
      forkedFromTurnId: null,
      depth: 0,
    },
    forkedFrom: null,
    createdBy: "user" as const,
    creationSource: "web" as const,
    createdAt: now,
    updatedAt: now,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    archivedAt: null,
    deletedAt: null,
  };

  let providerThread: OrchestrationV2ProviderThread = yield* session.ensureThread({
    threadId,
    title: appThread.title,
    modelSelection,
    runtimePolicy,
  });
  if (options.initialPendingBackgroundTasks !== undefined) {
    providerThread = {
      ...providerThread,
      pendingBackgroundTasks: [...options.initialPendingBackgroundTasks],
    };
  }

  let ordinal = 0;
  const startTurn = (
    text: string,
    turnOptions: {
      readonly continuation?: boolean;
      readonly keptHandover?: boolean;
      readonly providerThread?: OrchestrationV2ProviderThread;
    } = {},
  ) =>
    Effect.gen(function* () {
      ordinal += 1;
      const runId = RunId.make(`run-${ordinal}`);
      const attemptId = RunAttemptId.make(`attempt-${ordinal}`);
      const rootNodeId = NodeId.make(`node-${ordinal}`);
      const latestPt =
        turnOptions.providerThread ??
        events
          .filter(
            (
              e,
            ): e is Extract<
              ProviderAdapter.ProviderAdapterEvent,
              { type: "provider_thread.updated" }
            > => e.type === "provider_thread.updated",
          )
          .at(-1)?.providerThread ??
        providerThread;
      yield* session.startTurn({
        threadId,
        appThread,
        runId,
        runOrdinal: ordinal,
        providerTurnOrdinal: ordinal,
        nativeThreadHasTurns: ordinal > 1,
        attemptId,
        rootNodeId,
        providerThread: latestPt,
        ...(turnOptions.keptHandover === true ? { keptHandover: true } : {}),
        message: {
          messageId: MessageId.make(`msg-${ordinal}`),
          text,
          attachments: [],
          createdBy: turnOptions.continuation ? "agent" : "user",
          creationSource: turnOptions.continuation ? "provider" : "web",
        },
        modelSelection,
        runtimePolicy,
      });
    });

  const terminals = () =>
    events.filter(
      (e): e is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }> =>
        e.type === "turn.terminal",
    );

  const latestPendingBackgroundTasks = () =>
    events
      .filter(
        (
          e,
        ): e is Extract<
          ProviderAdapter.ProviderAdapterEvent,
          { type: "provider_thread.updated" }
        > => e.type === "provider_thread.updated",
      )
      .at(-1)?.providerThread.pendingBackgroundTasks;

  const waitForTerminals = (count: number) =>
    Effect.gen(function* () {
      while (terminals().length < count) {
        yield* Queue.take(terminalQueue);
      }
      return terminals()[count - 1];
    });

  return {
    session,
    providerSessionId,
    threadId,
    appThread,
    modelSelection,
    runtimePolicy,
    get providerThread() {
      return providerThread;
    },
    get controller() {
      return controller;
    },
    get activity() {
      return capturedActivity;
    },
    events,
    offers,
    startTurn,
    terminals,
    waitForTerminals,
    latestPendingBackgroundTasks,
  };
});

describe("makeAcpAdapter background wait & deferred finalize regressions", () => {
  it.effect(
    "does not finalize a continuation turn 3s after mid-turn compaction usage_update when outcome is in_progress or unfinalized",
    () =>
      Effect.gen(function* () {
        for (const intermediateOutcome of ["in_progress" as const, undefined] as const) {
          let outcomeState: "completed" | "in_progress" | undefined = "completed";
          const h = yield* openAcpTestSession({
            flavor: {
              watchPromptOutcome: () =>
                Effect.succeed((_result, opts) =>
                  Effect.succeed(opts?.retired === true ? outcomeState : undefined),
                ),
            },
            runtime: {
              onPrompt: () => Effect.succeed(END_TURN),
            },
          });

          // Turn 1 settles cleanly and confirms planner-step finalization support.
          yield* h.startTurn("turn 1");
          assert.equal((yield* h.waitForTerminals(1))?.status, "completed");

          // Post-settle wake starts a continuation turn.
          yield* h.controller.emitSessionUpdate({
            sessionUpdate: "tool_call",
            toolCallId: "call_wake_read",
            kind: "read",
            title: "Read file",
            status: "completed",
          });
          assert.lengthOf(h.offers, 1);
          yield* h.offers[0]!.dispatchIfCurrent!(Effect.void);
          yield* h.startTurn("wake", { continuation: true });

          // Auto-compaction CHECKPOINT emits usage_update while the next planner step is still running.
          outcomeState = intermediateOutcome;
          yield* h.controller.emitSessionUpdate(USAGE_UPDATE);
          yield* TestClock.adjust("5 seconds");
          yield* Effect.yieldNow;
          assert.lengthOf(
            h.terminals(),
            1,
            `continuation turn finalized prematurely after 3s for intermediate outcome=${String(intermediateOutcome)}`,
          );

          // Next planner step streams its tool calls and final answer, then emits final usage_update.
          yield* h.controller.emitSessionUpdate({
            sessionUpdate: "tool_call",
            toolCallId: "call_post_compact",
            kind: "read",
            title: "Read post-compaction file",
            status: "in_progress",
          });
          yield* h.controller.emitSessionUpdate({
            sessionUpdate: "tool_call_update",
            toolCallId: "call_post_compact",
            status: "completed",
          });
          yield* h.controller.emitSessionUpdate(textChunk("Finished after compaction."));
          outcomeState = "completed";
          yield* h.controller.emitSessionUpdate(USAGE_UPDATE);
          yield* TestClock.adjust("3 seconds");
          const contTerminal = yield* h.waitForTerminals(2);
          assert.equal(contTerminal?.status, "completed");
        }
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );

  it.effect(
    "detaches a running non-daemon command launched in a continuation turn into awaited Waiting state after reply end",
    () =>
      Effect.gen(function* () {
        let plannerDone = true;
        const h = yield* openAcpTestSession({
          flavor: {
            watchPromptOutcome: () =>
              Effect.succeed((_result, opts) =>
                Effect.succeed(opts?.retired === true && plannerDone ? "completed" : undefined),
              ),
          },
          runtime: {
            onPrompt: () => Effect.succeed(END_TURN),
          },
        });

        // Turn 1 ends cleanly; a late event starts a continuation turn.
        yield* h.startTurn("turn 1");
        assert.equal((yield* h.waitForTerminals(1))?.status, "completed");

        yield* h.controller.emitSessionUpdate(textChunk("Waking to launch long GPU job."));
        assert.lengthOf(h.offers, 1);
        yield* h.offers[0]!.dispatchIfCurrent!(Effect.void);
        yield* h.startTurn("wake", { continuation: true });

        // Continuation turn launches a long non-daemon command and finishes its reply.
        yield* h.controller.emitSessionUpdate({
          sessionUpdate: "tool_call",
          toolCallId: "call_gpu_run",
          kind: "execute",
          title: "gpu-run train.py",
          status: "in_progress",
          rawInput: { command: "gpu-run train.py", WaitMsBeforeAsync: 5000 },
        });
        yield* h.controller.emitSessionUpdate(
          textChunk("Queued in gpu-run; waiting for completion."),
        );
        plannerDone = true;
        yield* h.controller.emitSessionUpdate(USAGE_UPDATE);

        // After unsettledReplyVerifyGrace (10s), the continuation turn completes with awaited: true (Waiting).
        yield* TestClock.adjust("11 seconds");
        const wakeTerminal = yield* h.waitForTerminals(2);
        assert.equal(wakeTerminal?.status, "completed");
        assert.deepEqual(h.latestPendingBackgroundTasks(), [
          {
            taskId: "call_gpu_run",
            kind: "command",
            description: "gpu-run train.py",
            awaited: true,
          },
        ]);
        assert.isTrue(yield* h.session.hasPendingBackgroundWork!);

        // Must stay awaited past the 30-minute postSettleCommandHold timeout (e.g. 60-minute GPU job).
        yield* TestClock.adjust("1 hour");
        yield* Effect.yieldNow;
        assert.deepEqual(h.latestPendingBackgroundTasks(), [
          {
            taskId: "call_gpu_run",
            kind: "command",
            description: "gpu-run train.py",
            awaited: true,
          },
        ]);

        // When the long command eventually finishes, it offers a continuation wake and clears on wake start.
        yield* h.controller.emitSessionUpdate({
          sessionUpdate: "tool_call_update",
          toolCallId: "call_gpu_run",
          status: "completed",
        });
        assert.lengthOf(h.offers, 2);
        yield* h.offers[1]!.dispatchIfCurrent!(Effect.void);
        yield* h.startTurn("wake 2", { continuation: true });
        yield* h.controller.emitSessionUpdate(textChunk("GPU job succeeded."));
        yield* h.controller.emitSessionUpdate(USAGE_UPDATE);
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* h.waitForTerminals(3))?.status, "completed");
        assert.deepEqual(h.latestPendingBackgroundTasks(), []);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );

  it.effect(
    "keeps a silent detached awaited command waiting past 30 minutes and releases it after 3 hours",
    () =>
      Effect.gen(function* () {
        const promptHold = yield* Deferred.make<void>();
        const h = yield* openAcpTestSession({
          flavor: {
            watchPromptOutcome: () =>
              Effect.succeed((_result, opts) =>
                Effect.succeed(opts?.retired === true ? "completed" : undefined),
              ),
          },
          runtime: {
            onPrompt: (_payload, _opts, ctrl) =>
              Effect.gen(function* () {
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "tool_call",
                  toolCallId: "call_long_eval",
                  kind: "execute",
                  title: "pytest long_eval.py",
                  status: "in_progress",
                  rawInput: { command: "pytest long_eval.py", WaitMsBeforeAsync: 5000 },
                });
                yield* ctrl.emitSessionUpdate(textChunk("Running long eval."));
                yield* ctrl.emitSessionUpdate(USAGE_UPDATE);
                yield* Deferred.await(promptHold);
                return END_TURN;
              }),
          },
        });

        yield* h.startTurn("run eval");
        yield* TestClock.adjust("11 seconds");
        assert.equal((yield* h.waitForTerminals(1))?.status, "completed");
        assert.deepEqual(h.latestPendingBackgroundTasks(), [
          {
            taskId: "call_long_eval",
            kind: "command",
            description: "pytest long_eval.py",
            awaited: true,
          },
        ]);

        // Still awaited after 2 hours of ACP silence (well past 30m postSettleCommandHold.timeout).
        yield* TestClock.adjust("2 hours");
        yield* Effect.yieldNow;
        assert.deepEqual(h.latestPendingBackgroundTasks(), [
          {
            taskId: "call_long_eval",
            kind: "command",
            description: "pytest long_eval.py",
            awaited: true,
          },
        ]);

        // Released once silent for 3 hours so truly stdin-wedged commands do not hold forever.
        yield* TestClock.adjust("1 hour");
        yield* Effect.yieldNow;
        assert.deepEqual(h.latestPendingBackgroundTasks(), []);
        yield* Deferred.succeed(promptHold, undefined);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );

  it.effect(
    "restores persisted awaited detached commands on session-keeper idle reattach and preserves them across check-in turns",
    () =>
      Effect.gen(function* () {
        const persistedTask: OrchestrationV2PendingBackgroundTask = {
          taskId: "call_reattached_gpu",
          kind: "command",
          description: "gpu-run kept-job.py",
          awaited: true,
        };
        let reattaching = true;
        const h = yield* openAcpTestSession({
          flavor: {
            isReattaching: () => reattaching,
            releaseIdleKeptSession: () => {
              reattaching = false;
              return {};
            },
            watchPromptOutcome: () =>
              Effect.succeed((_result, opts) =>
                Effect.succeed(opts?.retired === true ? "completed" : undefined),
              ),
          },
          runtime: {
            onPrompt: (_payload, _opts, ctrl) =>
              ctrl
                .emitSessionUpdate(textChunk("Still compiling on GPU."))
                .pipe(Effect.andThen(ctrl.emitSessionUpdate(USAGE_UPDATE)), Effect.as(END_TURN)),
          },
        });

        yield* h.session.resumeThread({
          providerThread: {
            ...h.providerThread,
            pendingBackgroundTasks: [persistedTask],
          },
          appThread: h.appThread,
          modelSelection: h.modelSelection,
          runtimePolicy: h.runtimePolicy,
        });

        assert.isTrue(yield* h.session.hasPendingBackgroundWork!);
        const activity = yield* h.activity!;
        assert.equal(activity?.busy, true);
        assert.equal(activity?.continueRun, false);

        // A follow-up check-in turn while the kept command still runs must NOT strip awaited: true.
        yield* h.startTurn("status?", {
          providerThread: {
            ...h.providerThread,
            pendingBackgroundTasks: [persistedTask],
          },
        });
        assert.equal((yield* h.waitForTerminals(1))?.status, "completed");
        assert.deepEqual(h.latestPendingBackgroundTasks(), [persistedTask]);

        // When the kept command finishes while idle, it clears and offers a continuation wake.
        yield* h.controller.emitSessionUpdate({
          sessionUpdate: "tool_call_update",
          toolCallId: "call_reattached_gpu",
          status: "completed",
        });
        assert.lengthOf(h.offers, 1);
        yield* h.offers[0]!.dispatchIfCurrent!(Effect.void);
        yield* h.startTurn("wake", { continuation: true });
        yield* h.controller.emitSessionUpdate(textChunk("Kept GPU job finished."));
        yield* h.controller.emitSessionUpdate(USAGE_UPDATE);
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* h.waitForTerminals(2))?.status, "completed");
        assert.deepEqual(h.latestPendingBackgroundTasks(), []);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );
  it.effect(
    "preserves >30m hold-expired background commands and daemons losslessly across 2 consecutive reloads",
    () =>
      Effect.gen(function* () {
        // Server 1: starts both a long-running background command (>30m hold-expired) and a daemon.
        let ctrl1!: FakeAcpRuntimeController;
        const h1 = yield* openAcpTestSession({
          flavor: {
            watchPromptOutcome: () => Effect.succeed(() => Effect.undefined),
          },
          runtime: {
            onPrompt: (_payload, _opts, ctrl) =>
              Effect.gen(function* () {
                ctrl1 = ctrl;
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "tool_call",
                  toolCallId: "call_suite_30m",
                  kind: "execute",
                  title: "SUITE long run",
                  status: "in_progress",
                  rawInput: { CommandLine: "python3 suite.py", WaitMsBeforeAsync: 5000 },
                });
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "tool_call",
                  toolCallId: "call_daemon_max1",
                  kind: "execute",
                  title: "max1 daemon",
                  status: "in_progress",
                  rawInput: {
                    CommandLine: "max1 serve",
                    IsDaemon: true,
                    WaitMsBeforeAsync: 500,
                  },
                });
                yield* ctrl.emitSessionUpdate(textChunk("Launched SUITE and max1."));
                yield* ctrl.emitSessionUpdate(USAGE_UPDATE);
                return END_TURN;
              }),
          },
        });
        yield* h1.startTurn("launch long suite and daemon");
        // Advance past the 30-minute postSettleCommandHold so the command is hold-expired yet still running.
        yield* TestClock.adjust("20 minutes");
        yield* TestClock.adjust("15 minutes");
        const terminal1 = yield* h1.waitForTerminals(1);
        assert.equal(terminal1?.status, "completed");
        // Even past 30 minutes, the live detached command is tracked (while hold-expired commands
        // no longer pin hasPendingBackgroundWork per upstream semantics).
        assert.isFalse(yield* h1.session.hasPendingBackgroundWork!);
        assert.isTrue(yield* h1.session.hasRunningDetachedCommand!);

        // Snapshot #1 (Server 1 -> Server 2 smooth reload while idle between turns).
        const activity1 = yield* h1.activity!;
        assert.isDefined(activity1);
        assert.isTrue(activity1?.busy);
        assert.isFalse(activity1?.continueRun);
        assert.isDefined(activity1?.acpBackground);
        assert.isTrue(
          activity1?.acpBackground?.detachedCommands?.some(
            (entry) => entry.toolCallId === "call_suite_30m" && entry.holdExpired === true,
          ),
        );
        assert.isTrue(
          activity1?.acpBackground?.detachedCommands?.some(
            (entry) => entry.toolCallId === "call_daemon_max1",
          ),
        );
        void ctrl1;

        // Server 2: idle reattach restores full ACP background state from Snapshot #1.
        let reattaching2 = true;
        const h2 = yield* openAcpTestSession({
          flavor: {
            isReattaching: () => reattaching2,
            releaseIdleKeptSession: () => {
              reattaching2 = false;
              return {
                ...(activity1?.acpRunningBackgroundTaskIds === undefined
                  ? {}
                  : { acpRunningBackgroundTaskIds: activity1.acpRunningBackgroundTaskIds }),
                ...(activity1?.acpBackground === undefined
                  ? {}
                  : { acpBackground: activity1.acpBackground }),
              };
            },
          },
        });
        yield* h2.session.resumeThread({
          providerThread: h2.providerThread,
          appThread: h2.appThread,
          modelSelection: h2.modelSelection,
          runtimePolicy: h2.runtimePolicy,
        });
        assert.isFalse(yield* h2.session.hasPendingBackgroundWork!);
        assert.isTrue(yield* h2.session.hasRunningDetachedCommand!);

        // Snapshot #2 (Server 2 -> Server 3 consecutive reload WITHOUT running any new turn!).
        const activity2 = yield* h2.activity!;
        assert.isDefined(activity2);
        assert.isTrue(activity2?.busy);
        assert.isFalse(activity2?.continueRun);
        assert.isTrue(
          activity2?.acpBackground?.detachedCommands?.some(
            (entry) => entry.toolCallId === "call_suite_30m" && entry.holdExpired === true,
          ),
        );
        assert.isTrue(
          activity2?.acpBackground?.detachedCommands?.some(
            (entry) => entry.toolCallId === "call_daemon_max1",
          ),
        );

        // Server 3: idle reattach from Snapshot #2 still tracks both commands and settles cleanly when they exit.
        let reattaching3 = true;
        const h3 = yield* openAcpTestSession({
          flavor: {
            isReattaching: () => reattaching3,
            releaseIdleKeptSession: () => {
              reattaching3 = false;
              return {
                ...(activity2?.acpRunningBackgroundTaskIds === undefined
                  ? {}
                  : { acpRunningBackgroundTaskIds: activity2.acpRunningBackgroundTaskIds }),
                ...(activity2?.acpBackground === undefined
                  ? {}
                  : { acpBackground: activity2.acpBackground }),
              };
            },
          },
        });
        yield* h3.session.resumeThread({
          providerThread: h3.providerThread,
          appThread: h3.appThread,
          modelSelection: h3.modelSelection,
          runtimePolicy: h3.runtimePolicy,
        });
        assert.isFalse(yield* h3.session.hasPendingBackgroundWork!);
        assert.isTrue(yield* h3.session.hasRunningDetachedCommand!);

        // Complete both background commands on Server 3 -> detached commands clear and continuation wakes!
        yield* h3.controller.emitSessionUpdate({
          sessionUpdate: "tool_call_update",
          toolCallId: "call_suite_30m",
          status: "completed",
          rawOutput: { output: "SUITE finished ok" },
        });
        yield* h3.controller.emitSessionUpdate({
          sessionUpdate: "tool_call_update",
          toolCallId: "call_daemon_max1",
          status: "completed",
          rawOutput: { output: "max1 exited" },
        });
        yield* TestClock.adjust("50 millis");
        const afterCompleteActivity = yield* h3.activity!;
        assert.isDefined(afterCompleteActivity);
        assert.isUndefined(afterCompleteActivity?.acpBackground?.detachedCommands);
        assert.isAtLeast(h3.offers.length, 1);

        // Consuming the continuation wake clears wakeBuffer and leaves the live session idle.
        yield* h3.startTurn("continue", { continuation: true });
        yield* h3.controller.emitSessionUpdate(textChunk("Both finished."));
        yield* h3.controller.emitSessionUpdate(USAGE_UPDATE);
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* h3.waitForTerminals(1))?.status, "completed");
        assert.isFalse(yield* h3.session.hasPendingBackgroundWork!);
        assert.isFalse(yield* h3.session.hasRunningDetachedCommand!);
        const finalActivity = yield* h3.activity!;
        assert.isDefined(finalActivity);
        assert.isFalse(finalActivity?.busy);
        assert.isFalse(finalActivity?.continueRun);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );

  it.effect(
    "restores ACP background state and activates the turn before releasing kept handover or idle reattach output",
    () =>
      Effect.gen(function* () {
        // 1. Active-turn handover: buffered tool_call_update emitted inside kept.release must see
        //    restored detachedCommands AND an already-activated running turn + active provider thread.
        let sawTurnRunningBeforeRelease = false;
        let sawThreadActiveBeforeRelease = false;
        let sawDetachedCommandBeforeRelease = false;
        let handoverHarness!: Effect.Success<ReturnType<typeof openAcpTestSession>>;
        handoverHarness = yield* openAcpTestSession({
          flavor: {
            keptTurn: () =>
              Effect.succeed({
                promptInFlight: false,
                acpTurn: {
                  nativeTurnId: "native-session-1:turn:1",
                  nextAssistantSegment: 0,
                  nextReasoningSegment: 0,
                  nextUserSegment: 0,
                  itemOrdinals: [],
                  promptSettled: true,
                },
                acpBackground: {
                  detachedCommands: [
                    {
                      toolCallId: "call_kept_handover_cmd",
                      nativeThreadId: "native-session-1",
                      kind: "background_command",
                      command: "sleep 30",
                      title: "sleep 30",
                      awaited: true,
                    },
                  ],
                },
                release: Effect.gen(function* () {
                  // Yield once so the event collector fiber observes emitted provider_turn/thread events.
                  yield* Effect.yieldNow;
                  sawTurnRunningBeforeRelease = handoverHarness.events.some(
                    (event) =>
                      event.type === "provider_turn.updated" &&
                      event.providerTurn.status === "running",
                  );
                  sawThreadActiveBeforeRelease = handoverHarness.events.some(
                    (event) =>
                      event.type === "provider_thread.updated" &&
                      event.providerThread.status === "active",
                  );
                  sawDetachedCommandBeforeRelease =
                    yield* handoverHarness.session.hasRunningDetachedCommand!;
                  yield* handoverHarness.controller
                    .emitSessionUpdate({
                      sessionUpdate: "tool_call_update",
                      toolCallId: "call_kept_handover_cmd",
                      status: "completed",
                      rawOutput: { output: "handover cmd finished" },
                    })
                    .pipe(Effect.orDie);
                }),
              }),
          },
        });
        yield* handoverHarness.startTurn("kept handover turn", { keptHandover: true });
        yield* TestClock.adjust("50 millis");
        assert.isTrue(sawTurnRunningBeforeRelease);
        assert.isTrue(sawThreadActiveBeforeRelease);
        assert.isTrue(sawDetachedCommandBeforeRelease);
        assert.isFalse(yield* handoverHarness.session.hasRunningDetachedCommand!);

        // 2. Idle reattach: buffered tool_call_update emitted inside releaseIdleKeptSession().release
        //    must see restored detachedCommands already installed before release runs.
        let sawIdleDetachedCommandBeforeRelease = false;
        let idleReattaching = true;
        let idleHarness!: Effect.Success<ReturnType<typeof openAcpTestSession>>;
        idleHarness = yield* openAcpTestSession({
          flavor: {
            isReattaching: () => idleReattaching,
            releaseIdleKeptSession: () => {
              idleReattaching = false;
              return {
                acpBackground: {
                  detachedCommands: [
                    {
                      toolCallId: "call_kept_idle_cmd",
                      nativeThreadId: "native-session-1",
                      kind: "background_command",
                      command: "sleep 30",
                      title: "sleep 30",
                      awaited: true,
                    },
                  ],
                },
                release: Effect.gen(function* () {
                  sawIdleDetachedCommandBeforeRelease =
                    yield* idleHarness.session.hasRunningDetachedCommand!;
                  yield* idleHarness.controller
                    .emitSessionUpdate({
                      sessionUpdate: "tool_call_update",
                      toolCallId: "call_kept_idle_cmd",
                      status: "completed",
                      rawOutput: { output: "idle cmd finished" },
                    })
                    .pipe(Effect.orDie);
                }),
              };
            },
          },
        });
        yield* idleHarness.session.resumeThread({
          providerThread: idleHarness.providerThread,
          appThread: idleHarness.appThread,
          modelSelection: idleHarness.modelSelection,
          runtimePolicy: idleHarness.runtimePolicy,
        });
        yield* TestClock.adjust("50 millis");
        assert.isTrue(sawIdleDetachedCommandBeforeRelease);
        assert.isFalse(yield* idleHarness.session.hasRunningDetachedCommand!);
        assert.isAtLeast(idleHarness.offers.length, 1);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );

  it.effect(
    "excludes a running passive async inbox listener from pendingBackgroundTasks and finishes directly as completed",
    () =>
      Effect.gen(function* () {
        const listenerCommand =
          "curl -sS --no-buffer 'http://127.0.0.1:4321/api/internal/async-inbox/wait?threadId=thread%3Aacp-passive&inbox_listener_id=inbx_acp001&token=secret-tok'";

        // 1. Settled prompt while the passive async inbox listener is still in_progress:
        //    must finish directly as completed with zero pendingBackgroundTasks and zero pending work.
        const settled = yield* openAcpTestSession({
          runtime: {
            onPrompt: (_payload, _opts, ctrl) =>
              Effect.gen(function* () {
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "tool_call",
                  toolCallId: "call_passive_settled",
                  kind: "execute",
                  title: "Async inbox listener",
                  status: "in_progress",
                  rawInput: { command: listenerCommand, WaitMsBeforeAsync: 500 },
                });
                yield* ctrl.emitSessionUpdate(textChunk("Done with turn work."));
                yield* ctrl.emitSessionUpdate(USAGE_UPDATE);
                return END_TURN;
              }),
          },
        });
        yield* settled.startTurn("do work while passively listening (settled)");
        const settledTerminal = yield* settled.waitForTerminals(1);
        assert.equal(settledTerminal?.status, "completed");
        assert.deepEqual(settled.latestPendingBackgroundTasks() ?? [], []);
        assert.isFalse(yield* settled.session.hasPendingBackgroundWork!);
        const settledActivity = yield* settled.activity!;
        assert.isDefined(settledActivity);
        assert.isFalse(settledActivity?.busy);
        assert.isFalse(settledActivity?.continueRun);

        // 2. Unsettled silent prompt held open while passive listener waits:
        //    retires directly to completed with zero awaited tasks, and drops to idle once the
        //    listener exits on turn_ended and the prompt wire settles.
        const promptHold = yield* Deferred.make<void>();
        const h = yield* openAcpTestSession({
          flavor: {
            watchPromptOutcome: () =>
              Effect.succeed((_result, opts) =>
                Effect.succeed(opts?.retired === true ? "completed" : undefined),
              ),
          },
          runtime: {
            onPrompt: (_payload, _opts, ctrl) =>
              Effect.gen(function* () {
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "tool_call",
                  toolCallId: "call_passive_inbox",
                  kind: "execute",
                  title: "Async inbox listener",
                  status: "in_progress",
                  rawInput: { command: listenerCommand, WaitMsBeforeAsync: 500 },
                });
                yield* ctrl.emitSessionUpdate(textChunk("Done with turn work."));
                yield* ctrl.emitSessionUpdate(USAGE_UPDATE);
                yield* Deferred.await(promptHold);
                return END_TURN;
              }),
          },
        });

        yield* h.startTurn("do work while passively listening");
        yield* TestClock.adjust("11 seconds");

        const terminal = yield* h.waitForTerminals(1);
        assert.equal(terminal?.status, "completed");
        assert.deepEqual(h.latestPendingBackgroundTasks() ?? [], []);
        // Once AsyncInboxService closes the open wait with turn_ended, the wire settles.
        yield* Deferred.succeed(promptHold, undefined);
        yield* TestClock.adjust("50 millis");
        assert.isFalse(yield* h.session.hasPendingBackgroundWork!);
        const idleActivity = yield* h.activity!;
        assert.isDefined(idleActivity);
        assert.isFalse(idleActivity?.busy);
        assert.isFalse(idleActivity?.continueRun);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );

  it.effect(
    "injects async inbox prompt instructions on ACP only when active and not already carried by session system prompt",
    () =>
      Effect.gen(function* () {
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        const seenPrompts: string[] = [];
        const extractPromptText = (payload: {
          readonly prompt: ReadonlyArray<{ readonly type: string; readonly text?: string }>;
        }) =>
          payload.prompt.map((part) => (part.type === "text" ? (part.text ?? "") : "")).join("\n");

        const bindT3Mcp = (h: {
          readonly appThread: { readonly id: ThreadId };
          readonly providerThread: OrchestrationV2ProviderThread;
        }) =>
          mcpSessions.set({
            environmentId: EnvironmentId.make("env-test"),
            threadId: h.appThread.id,
            providerSessionId: h.providerThread.providerSessionId ?? "session-test",
            providerInstanceId: h.providerThread.providerInstanceId,
            endpoint: "http://127.0.0.1:3773/mcp",
            authorizationHeader: "Bearer test",
            browserToolsAvailable: false,
          });

        // 1. Inactive -> omitted
        yield* mcpSessions.setAsyncInboxActive(false);
        const hInactive = yield* openAcpTestSession({
          runtime: {
            onPrompt: (payload, _opts, ctrl) =>
              Effect.gen(function* () {
                seenPrompts.push(extractPromptText(payload));
                yield* ctrl.emitSessionUpdate(textChunk("ok"));
                return END_TURN;
              }),
          },
        });
        yield* bindT3Mcp(hInactive);
        yield* hInactive.startTurn("hello inactive");
        assert.equal((yield* hInactive.waitForTerminals(1))?.status, "completed");

        // 2. Active & session does not carry it -> included in ACP prompt instructions
        yield* mcpSessions.setAsyncInboxActive(true);
        const hActive = yield* openAcpTestSession({
          runtime: {
            onPrompt: (payload, _opts, ctrl) =>
              Effect.gen(function* () {
                seenPrompts.push(extractPromptText(payload));
                yield* ctrl.emitSessionUpdate(textChunk("ok"));
                return END_TURN;
              }),
          },
        });
        yield* bindT3Mcp(hActive);
        yield* hActive.startTurn("hello active");
        assert.equal((yield* hActive.waitForTerminals(1))?.status, "completed");

        // 3. Active & flavor already carries it in session system prompt -> not duplicated
        const hCarried = yield* openAcpTestSession({
          flavor: { sessionCarriesAsyncInbox: () => true },
          runtime: {
            onPrompt: (payload, _opts, ctrl) =>
              Effect.gen(function* () {
                seenPrompts.push(extractPromptText(payload));
                yield* ctrl.emitSessionUpdate(textChunk("ok"));
                return END_TURN;
              }),
          },
        });
        yield* bindT3Mcp(hCarried);
        yield* hCarried.startTurn("hello carried");
        assert.equal((yield* hCarried.waitForTerminals(1))?.status, "completed");

        expect(seenPrompts).toHaveLength(3);
        expect(seenPrompts[0]).not.toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);
        expect(seenPrompts[1]).toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);
        expect(seenPrompts[2]).not.toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );

  it.effect(
    "tracks only real awaited background commands when a passive async inbox listener runs alongside them",
    () =>
      Effect.gen(function* () {
        const listenerCommand =
          "curl -sS --no-buffer 'http://127.0.0.1:4321/api/internal/async-inbox/wait?threadId=thread%3Aacp-mixed&inbox_listener_id=inbx_acp002&token=secret-tok'";
        const promptHold = yield* Deferred.make<void>();
        const h = yield* openAcpTestSession({
          flavor: {
            watchPromptOutcome: () =>
              Effect.succeed((_result, opts) =>
                Effect.succeed(opts?.retired === true ? "completed" : undefined),
              ),
          },
          runtime: {
            onPrompt: (_payload, _opts, ctrl) =>
              Effect.gen(function* () {
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "tool_call",
                  toolCallId: "call_passive_inbox",
                  kind: "execute",
                  title: "Async inbox listener",
                  status: "in_progress",
                  rawInput: { command: listenerCommand, WaitMsBeforeAsync: 500 },
                });
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "tool_call",
                  toolCallId: "call_real_build",
                  kind: "execute",
                  title: "cargo build --release",
                  status: "in_progress",
                  rawInput: { command: "cargo build --release", WaitMsBeforeAsync: 5000 },
                });
                yield* ctrl.emitSessionUpdate(textChunk("Build running in background."));
                yield* ctrl.emitSessionUpdate(USAGE_UPDATE);
                yield* Deferred.await(promptHold);
                return END_TURN;
              }),
          },
        });

        yield* h.startTurn("start build and inbox listener");
        yield* TestClock.adjust("11 seconds");

        assert.equal((yield* h.waitForTerminals(1))?.status, "completed");
        assert.deepEqual(h.latestPendingBackgroundTasks(), [
          {
            taskId: "call_real_build",
            kind: "command",
            description: "cargo build --release",
            awaited: true,
          },
        ]);
        yield* Deferred.succeed(promptHold, undefined);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );

  it.effect(
    "does not restore persisted passive async inbox listener tasks on session-keeper idle reattach",
    () =>
      Effect.gen(function* () {
        const listenerCommand =
          "curl -sS --no-buffer 'http://127.0.0.1:4321/api/internal/async-inbox/wait?threadId=thread%3Aacp-reattach&inbox_listener_id=inbx_acp003&token=secret-tok'";
        const persistedPassive: OrchestrationV2PendingBackgroundTask = {
          taskId: "call_stale_passive",
          kind: "command",
          command: listenerCommand,
          description: listenerCommand,
          awaited: true,
        };
        let reattaching = true;
        const h = yield* openAcpTestSession({
          flavor: {
            isReattaching: () => reattaching,
            releaseIdleKeptSession: () => {
              reattaching = false;
              return {};
            },
          },
          runtime: {
            onPrompt: (_payload, _opts, ctrl) =>
              ctrl
                .emitSessionUpdate(textChunk("OK"))
                .pipe(Effect.andThen(ctrl.emitSessionUpdate(USAGE_UPDATE)), Effect.as(END_TURN)),
          },
        });

        yield* h.session.resumeThread({
          providerThread: {
            ...h.providerThread,
            pendingBackgroundTasks: [persistedPassive],
          },
          appThread: h.appThread,
          modelSelection: h.modelSelection,
          runtimePolicy: h.runtimePolicy,
        });

        assert.isFalse(yield* h.session.hasPendingBackgroundWork!);
      }).pipe(Effect.provide(acpAdapterTestLayer)),
  );
});
