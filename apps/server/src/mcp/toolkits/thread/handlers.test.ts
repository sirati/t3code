import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ComposerContextId } from "@t3tools/contracts/composerContext";
import type {
  OrchestrationV2ServerCommand,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as McpToolkitSupport from "../../../../testkit/McpToolkitSupport.ts";
import { CodexProviderCapabilities } from "../../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadSearch from "../../../orchestration-v2/ThreadSearch.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../../../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ProviderRegistryMock from "../../../provider/testUtils/providerRegistryMock.ts";
import * as ScheduledTasks from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { idleThreadProjection, liveThreadShell } from "../../McpToolAccess.testkit.ts";
import * as ThreadHandlers from "./handlers.ts";
import { layer as layerHandlers, normalizeAnswerKeys, queueEntry } from "./handlers.ts";
import { ThreadToolkit } from "./tools.ts";

class StubForkDispatchError extends Schema.TaggedError<StubForkDispatchError>()(
  "StubForkDispatchError",
  { message: Schema.String },
) {}

it("queueEntry shows a raw DEL and cuts queued text at a whole grapheme", () => {
  const runId = RunId.make("run-1");
  const entry = (text: string) =>
    queueEntry(
      {
        runs: [{ id: runId, status: "queued", userMessageId: MessageId.make("message-1") }],
        messages: [{ id: MessageId.make("message-1"), text }],
      } as unknown as Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
      runId,
      1000,
    );

  expect(entry(`${"a".repeat(999)}🇺🇸`)).toMatchObject({ text: "a".repeat(999), truncated: true });
  expect(entry(`${"a".repeat(999)}ကါ`)).toMatchObject({ text: "a".repeat(999), truncated: true });
  expect(entry("a".repeat(1000))).toMatchObject({ text: "a".repeat(1000), truncated: false });
  // regression: #43474 a raw DEL broke the Claude thread that read it.
  expect(entry("x\u007fy")).toMatchObject({ text: "x␡y", truncated: false });
});

it("normalizeAnswerKeys unwraps a quoted key only when it uniquely matches a question id", () => {
  expect(normalizeAnswerKeys({ '"0"': "Allow" }, new Set(["0"]))).toEqual({ "0": "Allow" });

  const withQuotes = 'Should I update "fs_backend.py"?';
  expect(
    normalizeAnswerKeys({ [JSON.stringify(withQuotes)]: "Yes" }, new Set([withQuotes])),
  ).toEqual({ [withQuotes]: "Yes" });
  expect(normalizeAnswerKeys({ [`"${withQuotes}"`]: "Yes" }, new Set([withQuotes]))).toEqual({
    [withQuotes]: "Yes",
  });

  for (const [answers, ids] of [
    [{ '"0"': "Literal" }, ['"0"']],
    [{ "0": "Direct", '"0"': "Quoted" }, ["0"]],
    [{ '"a\\"b"': "First", '"a"b"': "Second" }, ['a"b']],
    [{ '"99"': "Unknown" }, ["0"]],
  ] as const) {
    expect(normalizeAnswerKeys(answers, new Set(ids))).toBe(answers);
  }
});

it.effect("t3_queue edit keeps the context a person attached to the waiting message", () => {
  const instanceId = ProviderInstanceId.make("codex");
  const model = "gpt-5";
  const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
    instanceId,
    driver: ProviderDriverKind.make("codex"),
    model,
    cwd: process.cwd(),
    capabilities: CodexProviderCapabilities,
    turns: [],
  });
  const layerDependencies = Layer.mergeAll(
    McpToolkitSupport.makeMcpTestBaseLayer({
      name: "mcp-queue-edit",
      adapterRegistry: ProviderAdapterRegistry.layerSingle(adapter),
    }),
    ProviderRegistryMock.layer([]),
    Layer.succeed(McpInvocationContext.McpInvocationContext, {
      environmentId: EnvironmentId.make("env-local"),
      requestNamespace: "client:queue-edit",
      thread: undefined,
      client: { sessionId: "queue-edit", label: "Test", access: "full-access" as const },
      issuedAt: 0,
      capabilities: new Set(["orchestration" as const]),
    }),
  );
  return Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const toolkit = yield* ThreadToolkit;
    const threadId = ThreadId.make("thread:queue-edit");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId,
      projectId: ProjectId.make("project:queue-edit"),
      title: "Queue edit",
      modelSelection: { instanceId, model },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const terminal = (id: string) =>
      ({
        version: 1,
        kind: "terminal",
        contextId: ComposerContextId.make(id),
        label: id,
        terminalId: id,
        terminalLabel: id,
        lineStart: 1,
        lineEnd: 1,
        text: `${id} failed`,
      }) as const;
    const [build, tests] = ["build", "tests"].map(
      (id) => `[${id}](t3-context://v1/terminal/${id})`,
    );
    for (const [id, text] of [
      ["active", "Work"],
      [
        "waiting",
        `Fix ${build} and ${tests} on [vps](t3-context://v1/environment/vps), then ${build} again`,
      ],
    ] as const) {
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`send:${id}`),
        threadId,
        messageId: MessageId.make(id),
        text,
        attachments: [],
        // A record whose link was already gone from the text stays out.
        context: {
          version: 1,
          records: [
            ...["build", "tests", "removed"].map(terminal),
            {
              version: 1,
              kind: "environment",
              contextId: ComposerContextId.make("vps"),
              label: "vps",
              environmentId: EnvironmentId.make("vps"),
            },
          ],
        },
        dispatchMode: { type: id === "active" ? "start_immediately" : "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
    }
    const { runs } = yield* orchestrator.getThreadProjection(threadId);
    const queuedRunId = runs.find((run) => run.userMessageId === "waiting")!.id;
    const edit = Effect.fnUntraced(function* (text: string) {
      yield* toolkit
        .handle("t3_queue", { action: "edit", threadId, queuedRunId, text })
        .pipe(Stream.unwrap, Stream.runDrain);
      const { messages } = yield* orchestrator.getThreadProjection(threadId);
      return messages.find((message) => message.id === "waiting")!.text;
    });

    // The machine is a word of the old sentence, so it stays out.
    expect(yield* edit("Run the tests")).toBe(`Run the tests\n\n${build} ${tests}`);
    expect(yield* edit(`Fix ${tests} first`)).toBe(`Fix ${tests} first\n\n${build}`);
    expect(yield* edit(`${build}, then ${tests}`)).toBe(`${build}, then ${tests}`);
    // An empty edit stays refused instead of sending the links alone.
    expect(yield* edit(" ")).toBe(`${build}, then ${tests}`);
    // Compaction runs only when the command is the whole text.
    expect(yield* edit("/compact")).toBe("/compact");
  }).pipe(
    Effect.provide(
      McpToolAccess.HandlersLayer.layer(layerHandlers).pipe(Layer.provideMerge(layerDependencies)),
    ),
  );
});

it.effect(
  "t3_thread_transfer(action: 'fork') propagates CliproxyAccountPinStore affinity before dispatch and rolls back on failure",
  () => {
    const boundSourceId = ThreadId.make("thread:mcp-transfer-bound");
    const pinnedSourceId = ThreadId.make("thread:mcp-transfer-pinned");
    const failingSourceId = ThreadId.make("thread:mcp-transfer-fail");
    const pinStore = makeCliproxyAccountPinStore();
    pinStore.registerAccountResolver(boundSourceId, Effect.succeed("bound-acct@example.com"));
    pinStore.pinThreadAccount(pinnedSourceId, "pinned-acct@example.com");
    pinStore.pinThreadAccount(failingSourceId, "rollback-acct@example.com");

    const shells = new Map<ThreadId, ReturnType<typeof liveThreadShell>>([
      [boundSourceId, liveThreadShell(boundSourceId, { activeRunId: null })],
      [pinnedSourceId, liveThreadShell(pinnedSourceId, { activeRunId: null })],
      [failingSourceId, liveThreadShell(failingSourceId, { activeRunId: null })],
    ]);

    const seenDuringDispatch: Array<{
      readonly sourceThreadId: ThreadId;
      readonly targetThreadId: ThreadId;
      readonly pinnedAccount: string | undefined;
    }> = [];
    let failedTargetId: ThreadId | undefined;

    const threadsStub = {
      getThreadShell: (id: ThreadId) => Effect.succeed(shells.get(id)!),
      getProjectThreadRecords: (input: { readonly threadId: ThreadId }) =>
        Effect.succeed(idleThreadProjection(shells.get(input.threadId)!)),
      dispatch: (command: OrchestrationV2ServerCommand) =>
        Effect.gen(function* () {
          if (command.type === "thread.fork") {
            seenDuringDispatch.push({
              sourceThreadId: command.sourceThreadId,
              targetThreadId: command.targetThreadId,
              pinnedAccount: pinStore.getPinnedAccount(command.targetThreadId),
            });
            if (command.sourceThreadId === failingSourceId) {
              failedTargetId = command.targetThreadId;
              return yield* new StubForkDispatchError({ message: "Simulated fork failure" });
            }
          }
          return { sequence: 1, storedEvents: [] };
        }),
    } as unknown as ThreadManagement.ThreadManagementService["Service"];

    const deps = Layer.mergeAll(
      Layer.succeed(ThreadManagement.ThreadManagementService, threadsStub),
      Layer.succeed(ProviderRegistry.ProviderRegistry, {
        getProviders: Effect.succeed([]),
      } as unknown as ProviderRegistry.ProviderRegistry["Service"]),
      Layer.succeed(
        ThreadSearch.ThreadSearch,
        {} as unknown as ThreadSearch.ThreadSearch["Service"],
      ),
      Layer.succeed(
        ScheduledTasks.ScheduledTaskService,
        {} as unknown as ScheduledTasks.ScheduledTaskService["Service"],
      ),
      Layer.succeed(CliproxyAccountPinStore, pinStore),
      NodeCrypto.layerSecureRandom,
      Layer.succeed(McpInvocationContext.McpInvocationContext, {
        environmentId: EnvironmentId.make("env:thread-handler-test"),
        requestNamespace: "mcp:thread-handler-test",
        thread: undefined,
        client: {
          sessionId: "mcp-thread-handler-session",
          label: "test-client",
          access: "full-access",
        },
        capabilities: new Set(["orchestration" as const]),
        issuedAt: 0,
      }),
    );

    const layer = McpToolAccess.HandlersLayer.layer(ThreadHandlers.layer).pipe(
      Layer.provideMerge(deps),
    );

    return Effect.gen(function* () {
      const toolkit = yield* ThreadToolkit;
      const callTransfer = (sourceId: ThreadId) =>
        toolkit
          .handle("t3_thread_transfer", {
            action: "fork",
            threadId: sourceId,
          })
          .pipe(Stream.unwrap, Stream.runCollect);

      const boundRes = yield* callTransfer(boundSourceId);
      const boundLast = boundRes.at(-1);
      expect(boundLast?.isFailure).toBe(false);
      const boundTarget = (boundLast?.result as { readonly targetThreadId?: ThreadId } | undefined)
        ?.targetThreadId;
      expect(boundTarget).toBeDefined();
      expect(pinStore.getPinnedAccount(boundTarget!)).toBe("bound-acct@example.com");

      const pinnedRes = yield* callTransfer(pinnedSourceId);
      const pinnedLast = pinnedRes.at(-1);
      expect(pinnedLast?.isFailure).toBe(false);
      const pinnedTarget = (
        pinnedLast?.result as { readonly targetThreadId?: ThreadId } | undefined
      )?.targetThreadId;
      expect(pinnedTarget).toBeDefined();
      expect(pinStore.getPinnedAccount(pinnedTarget!)).toBe("pinned-acct@example.com");

      const failedRes = yield* callTransfer(failingSourceId);
      const failedLast = failedRes.at(-1);
      expect(failedLast?.isFailure).toBe(true);
      expect(failedTargetId).toBeDefined();
      expect(pinStore.getPinnedAccount(failedTargetId!)).toBeUndefined();

      expect(seenDuringDispatch).toEqual([
        {
          sourceThreadId: boundSourceId,
          targetThreadId: boundTarget!,
          pinnedAccount: "bound-acct@example.com",
        },
        {
          sourceThreadId: pinnedSourceId,
          targetThreadId: pinnedTarget!,
          pinnedAccount: "pinned-acct@example.com",
        },
        {
          sourceThreadId: failingSourceId,
          targetThreadId: failedTargetId!,
          pinnedAccount: "rollback-acct@example.com",
        },
      ]);
    }).pipe(Effect.provide(layer));
  },
);
