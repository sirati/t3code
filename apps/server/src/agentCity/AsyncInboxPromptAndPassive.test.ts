import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  CheckpointScopeId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import {
  T3_CODE_ASYNC_INBOX_INSTRUCTIONS,
  T3_CODE_ASYNC_INBOX_TURN_CONTEXT,
  t3AcpPromptWithInstructions,
} from "@t3tools/provider-core/server/orchestrationInstructions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { isAsyncInboxListenerCommand } from "@t3tools/shared/asyncInboxListener";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderTurnStartFixtures from "../../testkit/ProviderTurnStartFixtures.ts";
import * as ServerConfig from "../config.ts";
import { buildAntigravitySessionSystemPromptAppend } from "../orchestration-v2/Adapters/AntigravityAdapter.ts";
import {
  CLAUDE_PROVIDER,
  makeClaudeQueryOptions,
} from "../orchestration-v2/Adapters/ClaudeAdapter.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as ContextHandoffService from "../orchestration-v2/ContextHandoffService.ts";
import * as DelegateLaunches from "../orchestration-v2/DelegateLaunches.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ProviderTurnStart from "../orchestration-v2/ProviderTurnStartService.ts";
import * as RunExecutionService from "../orchestration-v2/RunExecutionService.ts";
import * as RuntimePolicy from "../orchestration-v2/RuntimePolicy.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ThreadViewers from "../orchestration-v2/ThreadViewers.ts";
import * as TurnItemPositionStore from "../orchestration-v2/TurnItemPositionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import {
  antigravityCommandOutlivesPrompt,
  antigravityToolOutlivesPrompt,
} from "../provider/acp/AntigravityProtocol.ts";
import {
  buildCodexAdditionalContext,
  CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES,
} from "../provider/CodexDeveloperInstructions.ts";
import * as ProviderAuthService from "../provider/ProviderAuthService.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { layerThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import {
  AsyncInboxBaseUrlOverride,
  AsyncInboxService,
  layer as asyncInboxLayer,
} from "./AsyncInboxService.ts";

const NOW = DateTime.makeUnsafe("2026-12-23T12:00:00.000Z");

describe("AsyncInbox prompt injection and passive detection", () => {
  it.effect(
    "matches commands minted by AsyncInboxService and toggles McpProviderSessions.isAsyncInboxActive with its scope",
    () =>
      Effect.gen(function* () {
        const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
        expect(yield* mcpSessions.isAsyncInboxActive).toBe(false);

        const threadId = ThreadId.make("thread:mint-check");
        const runId = RunId.make("run:mint-check-1");
        const mockThreads = {
          getThreadShell: () =>
            Effect.succeed({
              id: threadId,
              activeRunId: runId,
              deletedAt: null,
            }),
          getThreadRecords: () =>
            Effect.succeed({
              runs: [],
              nodes: [],
              turnItems: [],
              subagents: [],
            }),
        } as unknown as ThreadManagement.ThreadManagementService["Service"];

        const scope = yield* Scope.make();
        const context = yield* Layer.buildWithScope(
          asyncInboxLayer.pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(ThreadManagement.ThreadManagementService, mockThreads),
                Layer.succeed(AsyncInboxBaseUrlOverride, "http://127.0.0.1:4321"),
                Layer.succeed(McpProviderSessions.McpProviderSessions, mcpSessions),
                NodeCrypto.layer,
              ),
            ),
          ),
          scope,
        );
        expect(yield* mcpSessions.isAsyncInboxActive).toBe(true);

        const service = yield* AsyncInboxService.pipe(Effect.provide(context));
        const minted = yield* service.mintListener({ threadId, runId });
        expect(minted).not.toBeNull();
        expect(isAsyncInboxListenerCommand(minted!.command)).toBe(true);
        expect(isAsyncInboxListenerCommand(minted!.waitUrl)).toBe(true);

        yield* Scope.close(scope, { _tag: "Success", value: undefined } as never);
        expect(yield* mcpSessions.isAsyncInboxActive).toBe(false);
      }).pipe(Effect.provide(McpProviderSessions.layer)),
  );

  it("appends async inbox instructions only when active across Claude, Codex, and Antigravity prompt builders", () => {
    // 1. Claude
    const claudeInactive = makeClaudeQueryOptions({
      modelSelection: {
        instanceId: ProviderInstanceId.make(CLAUDE_PROVIDER),
        model: "claude-opus-5-5",
      },
      nativeThreadId: "claude-inactive",
      resume: false,
      cwd: null,
      mcpServers: { "t3-code": { type: "http", url: "http://127.0.0.1/mcp" } },
      asyncInboxAvailable: false,
    });
    const claudeActive = makeClaudeQueryOptions({
      modelSelection: {
        instanceId: ProviderInstanceId.make(CLAUDE_PROVIDER),
        model: "claude-opus-5-5",
      },
      nativeThreadId: "claude-active",
      resume: false,
      cwd: null,
      mcpServers: { "t3-code": { type: "http", url: "http://127.0.0.1/mcp" } },
      asyncInboxAvailable: true,
    });
    const claudeInactiveAppend =
      typeof claudeInactive.systemPrompt === "object" && "append" in claudeInactive.systemPrompt
        ? claudeInactive.systemPrompt.append
        : "";
    const claudeActiveAppend =
      typeof claudeActive.systemPrompt === "object" && "append" in claudeActive.systemPrompt
        ? claudeActive.systemPrompt.append
        : "";
    expect(claudeInactiveAppend).not.toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);
    expect(claudeActiveAppend).toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);

    // 2. Codex
    const codexInactive = buildCodexAdditionalContext(
      { model: "gpt-6.1-sol", reasoningEffort: "high" },
      { browser: true, device: true, asyncInbox: false },
    );
    const codexActive = buildCodexAdditionalContext(
      { model: "gpt-6.1-sol", reasoningEffort: "high" },
      { browser: true, device: true, asyncInbox: true },
    );
    const codexInactiveText = Object.values(codexInactive)
      .map((entry) => entry.value)
      .join("\n");
    const codexActiveText = Object.values(codexActive)
      .map((entry) => entry.value)
      .join("\n");
    expect(codexInactiveText).not.toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);
    expect(codexActiveText).toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);
    for (const entry of Object.values(codexActive)) {
      expect(Buffer.byteLength(entry.value, "utf8")).toBeLessThanOrEqual(
        CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES,
      );
    }

    // 3. Antigravity system prompt append + ACP prompt wrapper
    expect(buildAntigravitySessionSystemPromptAppend({ asyncInboxAvailable: false })).not.toContain(
      T3_CODE_ASYNC_INBOX_INSTRUCTIONS,
    );
    expect(buildAntigravitySessionSystemPromptAppend({ asyncInboxAvailable: true })).toContain(
      T3_CODE_ASYNC_INBOX_INSTRUCTIONS,
    );

    const acpInactive = t3AcpPromptWithInstructions({
      prompt: "Hello",
      state: {
        interactionMode: "default",
        hasT3Mcp: true,
        hasDeviceTools: false,
        hasBrowserTools: false,
        hasAsyncInbox: false,
      },
    });
    const acpActive = t3AcpPromptWithInstructions({
      prompt: "Hello",
      state: {
        interactionMode: "default",
        hasT3Mcp: true,
        hasDeviceTools: false,
        hasBrowserTools: false,
        hasAsyncInbox: true,
      },
    });
    expect(acpInactive).not.toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);
    expect(acpActive).toContain(T3_CODE_ASYNC_INBOX_INSTRUCTIONS);
  });

  it("excludes passive async inbox listener commands from Antigravity outliving command checks", () => {
    const listenerCommand =
      "curl -sS --no-buffer 'http://127.0.0.1:4321/api/internal/async-inbox/wait?threadId=thread%3A1&inbox_listener_id=inbx_agy01&token=secret'";
    const passiveTool = {
      toolCallId: "tc-passive",
      kind: "execute",
      title: "Async inbox",
      status: "inProgress" as const,
      command: listenerCommand,
      data: { rawInput: { CommandLine: listenerCommand } },
    };
    const realTool = {
      toolCallId: "tc-real",
      kind: "execute",
      title: "Run tests",
      status: "inProgress" as const,
      command: "pnpm test",
      data: { rawInput: { CommandLine: "pnpm test" } },
    };

    expect(antigravityCommandOutlivesPrompt(passiveTool)).toBe(false);
    expect(antigravityToolOutlivesPrompt(passiveTool)).toBe(false);
    expect(antigravityCommandOutlivesPrompt(realTool)).toBe(true);
    expect(antigravityToolOutlivesPrompt(realTool)).toBe(true);
  });

  it("resolves first-resume async inbox prompt injection decisions accurately", () => {
    // Inactive -> never inject, never mark
    expect(
      ProviderTurnStart.resolveAsyncInboxPromptInjection({
        asyncInboxActive: false,
        slashCommand: false,
        sameNativeThread: true,
        priorNativeThreadId: "native-old",
        priorAsyncInboxInjected: false,
        loadedAsyncInboxInjected: false,
        resumeFellBack: false,
      }),
    ).toEqual({ injectInlineHint: false, markInjected: false });

    // Brand-new session -> system prompt already carries it, just mark injected
    expect(
      ProviderTurnStart.resolveAsyncInboxPromptInjection({
        asyncInboxActive: true,
        slashCommand: false,
        sameNativeThread: false,
        priorNativeThreadId: null,
        priorAsyncInboxInjected: false,
        loadedAsyncInboxInjected: false,
        resumeFellBack: false,
      }),
    ).toEqual({ injectInlineHint: false, markInjected: true });

    // Pre-existing session without marker -> inject ONCE and mark injected
    expect(
      ProviderTurnStart.resolveAsyncInboxPromptInjection({
        asyncInboxActive: true,
        slashCommand: false,
        sameNativeThread: true,
        priorNativeThreadId: "native-old",
        priorAsyncInboxInjected: false,
        loadedAsyncInboxInjected: false,
        resumeFellBack: false,
      }),
    ).toEqual({ injectInlineHint: true, markInjected: true });

    // Already injected -> neither inject nor re-mark
    expect(
      ProviderTurnStart.resolveAsyncInboxPromptInjection({
        asyncInboxActive: true,
        slashCommand: false,
        sameNativeThread: true,
        priorNativeThreadId: "native-old",
        priorAsyncInboxInjected: true,
        loadedAsyncInboxInjected: true,
        resumeFellBack: false,
      }),
    ).toEqual({ injectInlineHint: false, markInjected: false });

    // Slash command on pre-existing session -> defer until next non-slash turn
    expect(
      ProviderTurnStart.resolveAsyncInboxPromptInjection({
        asyncInboxActive: true,
        slashCommand: true,
        sameNativeThread: true,
        priorNativeThreadId: "native-old",
        priorAsyncInboxInjected: false,
        loadedAsyncInboxInjected: false,
        resumeFellBack: false,
      }),
    ).toEqual({ injectInlineHint: false, markInjected: false });

    // Native fork of pre-existing session -> inject once; fork of new session -> skip inline
    expect(
      ProviderTurnStart.resolveAsyncInboxPromptInjection({
        asyncInboxActive: true,
        slashCommand: false,
        sameNativeThread: false,
        priorNativeThreadId: null,
        priorAsyncInboxInjected: false,
        loadedAsyncInboxInjected: false,
        resumeFellBack: false,
        nativeForkSourceHadAsyncInboxPrompt: false,
      }),
    ).toEqual({ injectInlineHint: true, markInjected: true });
    expect(
      ProviderTurnStart.resolveAsyncInboxPromptInjection({
        asyncInboxActive: true,
        slashCommand: false,
        sameNativeThread: false,
        priorNativeThreadId: null,
        priorAsyncInboxInjected: false,
        loadedAsyncInboxInjected: false,
        resumeFellBack: false,
        nativeForkSourceHadAsyncInboxPrompt: true,
      }),
    ).toEqual({ injectInlineHint: false, markInjected: true });
  });

  it.effect(
    "injects the async inbox hint ONCE on the first resumed turn of a pre-existing thread (user or agent/scheduled trigger) and skips brand-new or already-injected turns",
    () =>
      Effect.gen(function* () {
        const runScenario = (scenario: {
          readonly name: string;
          readonly asyncInboxActive: boolean;
          readonly existingNativeId: string | null;
          readonly initialInjected?: true;
          readonly messageMeta?: {
            readonly createdBy: "user" | "agent" | "system";
            readonly creationSource: "web" | "mcp" | "server";
            readonly scheduledTaskId?: ScheduledTaskId;
            readonly senderThreadId?: ThreadId;
          };
        }) =>
          Effect.gen(function* () {
            const threadId = ThreadId.make(`thread:${scenario.name}`);
            const projectId = ProjectId.make(`project:${scenario.name}`);
            const providerSessionId = ProviderSessionId.make(`session:${scenario.name}`);
            const providerThreadId = ProviderThreadId.make(`pthread:${scenario.name}`);
            const instanceId = ProviderInstanceId.make("claude");
            const driver = ProviderDriverKind.make("claude");

            let currentProviderThread: OrchestrationV2ProviderThread = {
              id: providerThreadId,
              driver,
              providerInstanceId: instanceId,
              providerSessionId,
              appThreadId: threadId,
              ownerNodeId: null,
              nativeThreadRef:
                scenario.existingNativeId === null
                  ? null
                  : {
                      driver,
                      nativeId: scenario.existingNativeId,
                      strength: "strong",
                    },
              nativeConversationHeadRef: null,
              status: scenario.existingNativeId === null ? "not_loaded" : "idle",
              firstRunOrdinal: scenario.existingNativeId === null ? null : 1,
              lastRunOrdinal: scenario.existingNativeId === null ? null : 1,
              handoffIds: [],
              forkedFrom: null,
              pendingBackgroundTasks: [],
              contextUsage: null,
              nativeMetadata:
                scenario.initialInjected === true ? { asyncInboxPromptInjected: true } : null,
              goal: null,
              createdAt: NOW,
              updatedAt: NOW,
            };

            const deliveredPrompts: string[] = [];
            const observedProviderThreads: OrchestrationV2ProviderThread[] = [];
            let activeProjection: Record<string, unknown> = {};

            const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
            const layerDatabase = SqlitePersistence.layerMemory.pipe(
              Layer.provide(NodeServices.layer),
            );
            const layerConfig = ServerConfig.layerTest(process.cwd(), {
              prefix: `t3-async-inbox-turn-${scenario.name}-`,
            }).pipe(Layer.provide(NodeServices.layer));
            const layerSettings = ServerSettings.layerTest();
            const layerIdAllocator = IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer));
            const layerBaseStores = Layer.mergeAll(
              EventStore.layer,
              CommandReceiptStore.layer,
              ProjectStore.layer,
              EffectOutbox.layer,
              TurnItemPositionStore.layer,
              ThreadViewers.layer,
              ProjectionStore.layer,
            ).pipe(Layer.provide(layerDatabase), Layer.provide(layerNode));
            const layerRealEventSink = EventSink.layerFromStores.pipe(
              Layer.provide(layerBaseStores),
              Layer.provide(layerDatabase),
              Layer.provide(layerNode),
            );
            const layerReplay = ProviderReplayHarness.layerWithRegistry(
              { name: `async-inbox-turn-${scenario.name}` },
              ProviderAdapterRegistry.layerFromAdapters([]),
              { databaseLayer: layerDatabase, runEffectWorker: false },
            );

            const mockAdapterSession = {
              instanceId,
              driver,
              providerSessionId,
              providerSession: {
                id: providerSessionId,
                driver,
                providerInstanceId: instanceId,
                status: "ready" as const,
                cwd: "/tmp/async-inbox-test",
                model: "claude-opus-5-5",
                capabilities: {
                  turns: { supportsNativeGoals: false, supportsSteer: false },
                  checkpointing: { providerCanRollbackConversation: false },
                  tools: { supportsBackgroundWait: false },
                },
                createdAt: NOW,
                updatedAt: NOW,
                lastError: null,
              },
              ensureThread: () =>
                Effect.sync(() => ({
                  ...currentProviderThread,
                  nativeThreadRef: {
                    driver,
                    nativeId: `native-fresh-${scenario.name}`,
                    strength: "strong" as const,
                  },
                })),
              resumeThread: () => Effect.sync(() => currentProviderThread),
              startTurn: (turnInput: ProviderAdapter.ProviderAdapterTurnInput) =>
                Effect.sync(() => {
                  deliveredPrompts.push(turnInput.message.text);
                  return {
                    providerTurn: {
                      id: `pturn:${turnInput.runId}`,
                      providerThreadId: turnInput.providerThread.id,
                      runAttemptId: turnInput.attemptId,
                      ordinal: turnInput.providerTurnOrdinal,
                      nativeTurnRef: null,
                      status: "running",
                      startedAt: NOW,
                      completedAt: null,
                      updatedAt: NOW,
                    },
                  } as never;
                }),
            } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime;

            const layerSessionManager = Layer.fromBuild((_, scope) =>
              Effect.flatMap(Layer.makeMemoMap, (isolatedMemoMap) =>
                Layer.buildWithMemoMap(
                  Layer.effect(
                    ProviderSessionManager.ProviderSessionManagerV2,
                    Effect.map(ProviderSessionManager.ProviderSessionManagerV2, (base) =>
                      ProviderSessionManager.ProviderSessionManagerV2.of({
                        ...base,
                        isAsyncInboxActive: Effect.succeed(scenario.asyncInboxActive),
                        open: () => Effect.succeed(mockAdapterSession),
                        holdForTurnStart: (_input, release) => release,
                      }),
                    ),
                  ).pipe(Layer.provide(layerReplay)),
                  isolatedMemoMap,
                  scope,
                ),
              ),
            );
            const layerProjectStore = Layer.effect(
              ProjectStore.ProjectStoreV2,
              Effect.map(ProjectStore.ProjectStoreV2, (base) =>
                ProjectStore.ProjectStoreV2.of({
                  ...base,
                  get: () =>
                    Effect.succeedSome({
                      workspaceRoot: "/tmp/async-inbox-test",
                      trackedFolders: [],
                    } as never),
                }),
              ),
            ).pipe(Layer.provide(layerBaseStores));
            const layerProjectService = Layer.effect(
              ProjectService.ProjectService,
              Effect.map(ProjectService.ProjectService, (base) =>
                ProjectService.ProjectService.of({
                  ...base,
                  getById: () =>
                    Effect.succeedSome({
                      workspaceRoot: "/tmp/async-inbox-test",
                      trackedFolders: [],
                    } as never),
                }),
              ),
            ).pipe(Layer.provide(ProviderTurnStartFixtures.layer));
            const layerProjectionStore = Layer.effect(
              ProjectionStore.ProjectionStoreV2,
              Effect.map(ProjectionStore.ProjectionStoreV2, (base) =>
                ProjectionStore.ProjectionStoreV2.of({
                  ...base,
                  getThread: () => Effect.sync(() => activeProjection as never),
                  getTurnStartContext: () => Effect.sync(() => activeProjection as never),
                  getThreadRecords: () => Effect.sync(() => activeProjection as never),
                  getInheritedBackgroundTurnItems: () => Effect.succeed([]),
                  getTurnStartHistory: () =>
                    Effect.sync(
                      () =>
                        ({
                          runs: activeProjection.runs,
                          messages: activeProjection.messages,
                          turnItems: activeProjection.turnItems,
                        }) as never,
                    ),
                  sumTurnStartHistory: () => Effect.succeed(0),
                  getRunMessage: (_threadId, runId) =>
                    Effect.sync(() => {
                      const messages = activeProjection.messages as Array<{ runId: string }>;
                      return messages.find((message) => message.runId === runId) as never;
                    }),
                  getRun: (_threadId, runId) =>
                    Effect.sync(() => {
                      const runs = activeProjection.runs as Array<{ id: string }>;
                      return runs.find((run) => run.id === runId) as never;
                    }),
                  hasRunInterruptRequest: () => Effect.succeed(false),
                  hasUnpairedRunInterruptRequest: () => Effect.succeed(false),
                  getNodeErrorItems: () => Effect.succeed([]),
                }),
              ),
            ).pipe(Layer.provide(layerBaseStores));
            const layerWorktreeRestore = layerThreadWorktreeRestore.pipe(
              Layer.provide(
                Layer.mergeAll(
                  layerProjectService,
                  ProviderTurnStartFixtures.layer,
                  layerProjectionStore,
                  layerSettings,
                  layerConfig,
                  layerNode,
                ),
              ),
            );
            const layerProviderAuth = ProviderAuthService.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  layerSessionManager,
                  layerProjectionStore,
                  ProviderInstanceRegistry.layerEmpty,
                ),
              ),
            );
            const layerDelegateLaunches = DelegateLaunches.layer.pipe(
              Layer.provide(
                Layer.mergeAll(layerProjectionStore, ProviderInstanceRegistry.layerEmpty),
              ),
            );

            const testLayer = Layer.fresh(ProviderTurnStart.layer).pipe(
              Layer.provide(
                Layer.mergeAll(
                  layerNode,
                  FileSystem.layerNoop({ exists: () => Effect.succeed(true) }),
                  layerSettings,
                  layerIdAllocator,
                  layerDelegateLaunches,
                  ContextHandoffService.layer.pipe(Layer.provide(layerIdAllocator)),
                  ProviderTurnStartFixtures.layer,
                  layerProjectService,
                  layerWorktreeRestore,
                  TurnItemPositionStore.layer.pipe(Layer.provide(layerDatabase)),
                  EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
                  layerProjectStore,
                  Layer.effect(
                    EventSink.EventSinkV2,
                    Effect.map(EventSink.EventSinkV2, (base) =>
                      EventSink.EventSinkV2.of({
                        ...base,
                        write: () => Effect.succeed([]),
                        writeIfRunCurrent: (writeInput) =>
                          Effect.sync(() => {
                            for (const event of writeInput.events) {
                              if (event.type === "provider-thread.updated") {
                                currentProviderThread = event.payload;
                                observedProviderThreads.push(event.payload);
                              } else if (event.type === "run.updated") {
                                const runs = activeProjection.runs as Array<{ id: string }>;
                                const idx = runs.findIndex((r) => r.id === event.payload.id);
                                if (idx >= 0) runs[idx] = event.payload;
                              } else if (event.type === "run-attempt.updated") {
                                const attempts = activeProjection.attempts as Array<{ id: string }>;
                                const idx = attempts.findIndex((a) => a.id === event.payload.id);
                                if (idx >= 0) attempts[idx] = event.payload;
                              }
                            }
                            return { committed: true, storedEvents: [] };
                          }),
                      }),
                    ),
                  ).pipe(Layer.provide(layerRealEventSink)),
                  layerProjectionStore,
                  layerSessionManager,
                  layerProviderAuth,
                  Layer.succeed(
                    RunExecutionService.RunExecutionServiceV2,
                    RunExecutionService.RunExecutionServiceV2.of({
                      startRootRun: (runInput) =>
                        runInput.session
                          .startTurn({
                            appThread: runInput.appThread,
                            threadId: runInput.run.threadId,
                            runId: runInput.run.id,
                            runOrdinal: runInput.run.ordinal,
                            providerTurnOrdinal: runInput.providerTurnOrdinal,
                            attemptId: runInput.attemptId,
                            rootNodeId: runInput.rootNode.id,
                            providerThread: runInput.providerThread,
                            message: runInput.message,
                            modelSelection: runInput.modelSelection,
                            runtimePolicy: runInput.runtimePolicy,
                          })
                          .pipe(Effect.orDie),
                      forkBaseline: () => Effect.succeed(Effect.void),
                    }),
                  ),
                  Layer.succeed(
                    RuntimePolicy.RuntimePolicyV2,
                    RuntimePolicy.RuntimePolicyV2.of({
                      resolve: () =>
                        Effect.succeed(
                          ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                            runtimeMode: "full-access",
                            interactionMode: "default",
                            cwd: "/tmp/async-inbox-test",
                          }),
                        ),
                    }),
                  ),
                ).pipe(Layer.provideMerge(layerConfig)),
              ),
            );

            const executeTurn = (turnOrdinal: number, text: string) =>
              Effect.gen(function* () {
                const runId = RunId.make(`run:${scenario.name}:${turnOrdinal}`);
                const attemptId = RunAttemptId.make(`attempt:${scenario.name}:${turnOrdinal}`);
                const rootNodeId = NodeId.make(`node:${scenario.name}:${turnOrdinal}`);
                const messageId = MessageId.make(`msg:${scenario.name}:${turnOrdinal}`);
                const checkpointScopeId = CheckpointScopeId.make(
                  `scope:${scenario.name}:${turnOrdinal}`,
                );
                const meta = scenario.messageMeta ?? {
                  createdBy: "user" as const,
                  creationSource: "web" as const,
                };
                const priorRuns =
                  scenario.existingNativeId !== null
                    ? [
                        {
                          id: RunId.make(`run:${scenario.name}:prior`),
                          threadId,
                          ordinal: 1,
                          status: "completed" as const,
                          userMessageId: MessageId.make(`msg:${scenario.name}:prior`),
                          activeAttemptId: RunAttemptId.make(`attempt:${scenario.name}:prior`),
                          rootNodeId: NodeId.make(`node:${scenario.name}:prior`),
                          providerThreadId,
                          providerInstanceId: instanceId,
                          modelSelection: { instanceId, model: "claude-opus-5-5" },
                          requestedAt: NOW,
                          startedAt: NOW,
                          completedAt: NOW,
                          checkpointId: null,
                          contextHandoffId: null,
                        },
                      ]
                    : [];
                activeProjection = {
                  thread: {
                    id: threadId,
                    projectId,
                    title: "Async Inbox Test",
                    providerInstanceId: instanceId,
                    modelSelection: { instanceId, model: "claude-opus-5-5" },
                    runtimeMode: "full-access",
                    interactionMode: "default",
                    branch: null,
                    worktreePath: null,
                    pullRequests: [],
                    lineage: {
                      parentThreadId: null,
                      relationshipToParent: null,
                      rootThreadId: threadId,
                    },
                    forkedFrom: null,
                    activeProviderThreadId: providerThreadId,
                    createdBy: "user",
                    creationSource: "web",
                    createdAt: NOW,
                    updatedAt: NOW,
                    archivedAt: null,
                    deletedAt: null,
                    settledOverride: null,
                    settledAt: null,
                    snoozedUntil: null,
                    snoozedAt: null,
                    pinnedAt: null,
                    pinOrderKey: null,
                    activeOrderKey: null,
                  },
                  runs: [
                    ...priorRuns,
                    {
                      id: runId,
                      threadId,
                      ordinal: turnOrdinal,
                      status: "starting",
                      userMessageId: messageId,
                      activeAttemptId: attemptId,
                      rootNodeId,
                      providerThreadId,
                      providerInstanceId: instanceId,
                      modelSelection: { instanceId, model: "claude-opus-5-5" },
                      requestedAt: NOW,
                      startedAt: null,
                      completedAt: null,
                      checkpointId: null,
                      contextHandoffId: null,
                    },
                  ],
                  attempts: [
                    {
                      id: attemptId,
                      threadId,
                      runId,
                      providerThreadId,
                      providerTurnId: null,
                      ordinal: 1,
                      status: "starting",
                      startedAt: NOW,
                      completedAt: null,
                      updatedAt: NOW,
                    },
                  ],
                  nodes: [
                    {
                      id: rootNodeId,
                      threadId,
                      runId,
                      parentNodeId: null,
                      rootNodeId,
                      kind: "root_turn",
                      status: "pending",
                      countsForRun: true,
                      providerThreadId,
                      providerTurnId: null,
                      nativeItemRef: null,
                      runtimeRequestId: null,
                      checkpointScopeId,
                      startedAt: NOW,
                      completedAt: null,
                    },
                  ],
                  checkpointScopes: [
                    {
                      id: checkpointScopeId,
                      threadId,
                      runId,
                      rootNodeId,
                      kind: "turn_root",
                      workspaceRoot: "/tmp/async-inbox-test",
                      status: "active",
                      createdAt: NOW,
                      updatedAt: NOW,
                    },
                  ],
                  messages: [
                    {
                      id: messageId,
                      threadId,
                      runId,
                      role: "user",
                      text,
                      attachments: [],
                      createdBy: meta.createdBy,
                      creationSource: meta.creationSource,
                      ...(meta.scheduledTaskId === undefined
                        ? {}
                        : { scheduledTaskId: meta.scheduledTaskId }),
                      ...(meta.senderThreadId === undefined
                        ? {}
                        : { senderThreadId: meta.senderThreadId }),
                      createdAt: NOW,
                      updatedAt: NOW,
                    },
                  ],
                  providerThreads: [currentProviderThread],
                  providerSessions: [],
                  providerTurns: [],
                  contextHandoffs: [],
                  contextTransfers: [],
                  turnItems: [],
                  subagents: [],
                  routableSubagents: [],
                  omittedCompletedRuns: false,
                };

                const service = yield* ProviderTurnStart.ProviderTurnStartServiceV2;
                yield* service.start({
                  threadId,
                  runId,
                });
                // Simulate turn status moving to idle before next turn.
                currentProviderThread = { ...currentProviderThread, status: "idle" };
              });

            yield* Effect.gen(function* () {
              yield* executeTurn(2, "First turn message");
              yield* executeTurn(3, "Second turn message");
            }).pipe(Effect.provide(testLayer));

            return { deliveredPrompts, observedProviderThreads };
          });

        // 1. Pre-existing thread (user message): injected ONCE on first resumed turn, NEVER on second!
        const existingUser = yield* runScenario({
          name: "existing-user",
          asyncInboxActive: true,
          existingNativeId: "native-preexisting-1",
        });
        expect(existingUser.deliveredPrompts).toHaveLength(2);
        expect(existingUser.deliveredPrompts[0]).toContain(T3_CODE_ASYNC_INBOX_TURN_CONTEXT);
        expect(existingUser.deliveredPrompts[0]).toContain("First turn message");
        expect(existingUser.deliveredPrompts[1]).not.toContain(T3_CODE_ASYNC_INBOX_TURN_CONTEXT);
        expect(existingUser.deliveredPrompts[1]).toBe("Second turn message");
        expect(
          existingUser.observedProviderThreads[0]?.nativeMetadata?.asyncInboxPromptInjected,
        ).toBe(true);

        // 2. Pre-existing thread resumed by an agent message / scheduled task: injected ONCE, NOT repeated!
        const existingAgent = yield* runScenario({
          name: "existing-agent",
          asyncInboxActive: true,
          existingNativeId: "native-preexisting-2",
          messageMeta: {
            createdBy: "agent",
            creationSource: "mcp",
            senderThreadId: ThreadId.make("thread:sender-agent"),
            scheduledTaskId: ScheduledTaskId.make("sched:wakeup"),
          },
        });
        expect(existingAgent.deliveredPrompts).toHaveLength(2);
        expect(existingAgent.deliveredPrompts[0]).toContain(T3_CODE_ASYNC_INBOX_TURN_CONTEXT);
        expect(existingAgent.deliveredPrompts[1]).not.toContain(T3_CODE_ASYNC_INBOX_TURN_CONTEXT);

        // 3. Brand-new thread: system prompt carries it, so NO inline duplication and seeded as true!
        const brandNew = yield* runScenario({
          name: "brand-new",
          asyncInboxActive: true,
          existingNativeId: null,
        });
        expect(brandNew.deliveredPrompts).toEqual(["First turn message", "Second turn message"]);
        expect(brandNew.observedProviderThreads[0]?.nativeMetadata?.asyncInboxPromptInjected).toBe(
          true,
        );

        // 4. Pre-existing thread with AsyncInboxService inactive: NO injection and NO marker!
        const inactive = yield* runScenario({
          name: "inactive",
          asyncInboxActive: false,
          existingNativeId: "native-preexisting-3",
        });
        expect(inactive.deliveredPrompts).toEqual(["First turn message", "Second turn message"]);
        expect(
          inactive.observedProviderThreads[0]?.nativeMetadata?.asyncInboxPromptInjected,
        ).toBeUndefined();
      }),
  );
});
