import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
  ContextTransferId,
  EnvironmentId,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import type { CachePreservingForkInput } from "@t3tools/contracts/forkCacheMonitor";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as AgentCityService from "../../../agentCity/AgentCityService.ts";
import * as AgentCityStore from "../../../agentCity/AgentCityStore.ts";
import * as AsyncInboxService from "../../../agentCity/AsyncInboxService.ts";
import * as ThreadCompactService from "../../../agentCity/ThreadCompactService.ts";
import * as SideChatCacheForkService from "../../../orchestration-v2/SideChatCacheForkService.ts";
import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../../../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as AgentCityHandlers from "./handlers.ts";
import { AgentCityMailboxToolkit, AgentCityToolkit, PostboxTriageToolkit } from "./tools.ts";

const ISSUED_AT_MS = 1_766_487_600_000;

describe("AgentCity MCP toolkit handlers", () => {
  it.effect(
    "executes t3_mailbox (without send), t3_mailbox_triage (from read-only plan fork), and t3_mailbox_receive end-to-end without t3_mailbox_instruct",
    () =>
      Effect.gen(function* () {
        const shells = new Map<
          ThreadId,
          {
            id: ThreadId;
            projectId: ProjectId;
            title: string;
            providerInstanceId: ProviderInstanceId;
            modelSelection: ModelSelection;
            runtimeMode: "full-access";
            interactionMode: "default" | "plan";
            branch: null;
            worktreePath: null;
            lineage: {
              parentThreadId: ThreadId | null;
              relationshipToParent: "root" | "subagent" | "fork";
              rootThreadId: ThreadId;
            };
            latestRunId: RunId | null;
            activeRunId: RunId | null;
            activityRunStatus: "running" | null;
            status: "idle" | "running";
            lastError: null;
            lastErrorClass: null;
            limitRecovery: null;
            archivedAt: null;
            pendingBackgroundTasks: ReadonlyArray<never>;
            deletedAt: null;
          }
        >();

        const mainThread = ThreadId.make("thread:mcp-main");
        const senderThread = ThreadId.make("thread:mcp-sender");
        const instanceId = ProviderInstanceId.make("antigravity");
        const envId = EnvironmentId.make("env:mcp-test");
        let runSeq = 0;

        for (const [id, title] of [
          [mainThread, "MCP Main Agent"],
          [senderThread, "MCP Sender Agent"],
        ] as const) {
          shells.set(id, {
            id,
            projectId: ProjectId.make("project:mcp"),
            title,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "gemini-4-neon" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            lineage: {
              parentThreadId: null,
              relationshipToParent: "root",
              rootThreadId: id,
            },
            latestRunId: RunId.make(`run:init:${id}`),
            activeRunId: RunId.make(`run:live:${id}`),
            activityRunStatus: "running",
            status: "running",
            lastError: null,
            lastErrorClass: null,
            limitRecovery: null,
            archivedAt: null,
            pendingBackgroundTasks: [],
            deletedAt: null,
          });
        }

        const makeScope = (
          threadId: ThreadId,
          extra?: { readonly postboxTriage?: boolean },
        ): McpInvocationContext.McpInvocationScope => ({
          environmentId: envId,
          capabilities: new Set(["orchestration"]),
          issuedAt: ISSUED_AT_MS,
          requestNamespace: "test",
          thread: {
            threadId,
            providerSessionId: `session:${threadId}`,
            providerInstanceId: instanceId,
          },
          client: undefined,
          ...(extra?.postboxTriage ? { postboxTriage: { forkThreadId: threadId } } : {}),
        });

        let mailboxHandlersRef: {
          readonly t3_mailbox_triage: (
            input: Record<string, unknown>,
            scope: McpInvocationContext.McpInvocationScope,
          ) => Effect.Effect<{ readonly isFailure: boolean; readonly result: unknown }>;
        } | null = null;

        const threadMgmt = {
          getThreadShell: (id: ThreadId) => Effect.succeed(shells.get(id) ?? null),
          dispatch: (command: Record<string, unknown>) =>
            Effect.sync(() => {
              if (command.type === "thread.fork") {
                const source = shells.get(command.sourceThreadId as ThreadId)!;
                const targetId = command.targetThreadId as ThreadId;
                shells.set(targetId, {
                  ...source,
                  id: targetId,
                  title: String(command.title ?? "Fork"),
                  lineage: {
                    parentThreadId: source.id,
                    relationshipToParent: "fork",
                    rootThreadId: source.lineage.rootThreadId,
                  },
                  activeRunId: RunId.make(`run:live:${targetId}`),
                  activityRunStatus: "running",
                  status: "running",
                });
              }
              return { sequence: 1, storedEvents: [] };
            }),
          sendToThread: (input: { readonly threadId: ThreadId; readonly text: string }) =>
            Effect.gen(function* () {
              runSeq += 1;
              const id = RunId.make(`run:mcp:${runSeq}`);
              const shell = shells.get(input.threadId)!;
              shell.latestRunId = id;

              // Simulate the forked read-only (`plan`) postbox agent calling `t3_mailbox_triage` via MCP!
              if (input.threadId.startsWith("postbox-triage:") && mailboxHandlersRef !== null) {
                expect(shell.interactionMode).toBe("plan");
                const forkScope = makeScope(input.threadId, { postboxTriage: true });
                // First try an invalid summary via MCP and assert it fails with invalid_request.
                const bad = yield* mailboxHandlersRef.t3_mailbox_triage(
                  {
                    action: "submit_summary",
                    compactSummary: "API error 500 on CI.",
                  },
                  forkScope,
                );
                expect(bad.isFailure).toBe(true);

                // Then submit valid summary + forward with steer: true via MCP!
                const ok = yield* mailboxHandlersRef.t3_mailbox_triage(
                  {
                    action: "forward",
                    compactSummary: "Sender asked main agent to verify the release notes.",
                    steer: true,
                    reason: "Release check requested.",
                  },
                  forkScope,
                );
                expect(ok.isFailure).toBe(false);
              }

              return {
                run: {
                  id,
                  status: "completed" as const,
                  activeAttemptId: null,
                  rootNodeId: `node:${id}`,
                },
              };
            }),
          waitForThread: (input: { readonly runId: RunId }) =>
            Effect.succeed({
              run: {
                id: input.runId,
                status: "completed" as const,
                activeAttemptId: null,
                rootNodeId: `node:${input.runId}`,
              },
            }),
          getThreadRecords: () =>
            Effect.succeed({ messages: [], turnItems: [], providerTurns: [] }),
        } as unknown as ThreadManagement.ThreadManagementService["Service"];

        const threadLaunch = {
          launch: (input: Record<string, unknown>) =>
            Effect.sync(() => {
              const id = input.threadId as ThreadId;
              const modelSelection = input.modelSelection as ModelSelection;
              runSeq += 1;
              const initRunId = RunId.make(`run:boot:${runSeq}`);
              shells.set(id, {
                id,
                projectId: input.projectId as ProjectId,
                title: String(input.title),
                providerInstanceId: modelSelection.instanceId,
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "plan",
                branch: null,
                worktreePath: null,
                lineage: {
                  parentThreadId: mainThread,
                  relationshipToParent: "subagent",
                  rootThreadId: mainThread,
                },
                latestRunId: initRunId,
                activeRunId: null,
                activityRunStatus: null,
                status: "idle",
                lastError: null,
                lastErrorClass: null,
                limitRecovery: null,
                archivedAt: null,
                pendingBackgroundTasks: [],
                deletedAt: null,
              });
              return {
                threadId: id,
                resumed: false,
                projection: {
                  runs: [
                    {
                      id: initRunId,
                      status: "completed" as const,
                      activeAttemptId: null,
                      rootNodeId: `node:${initRunId}`,
                    },
                  ],
                },
              };
            }),
        } as unknown as ThreadLaunch.ThreadLaunchService["Service"];

        const providerRegistry = {
          getProviders: Effect.succeed([
            {
              instanceId,
              driver: ProviderDriverKind.make("antigravity"),
              status: "ready",
              enabled: true,
              installed: true,
              auth: { status: "authenticated" },
              models: [
                {
                  slug: "gemini-helium",
                  name: "Gemini Helium",
                  isCustom: false,
                  capabilities: null,
                },
              ],
            } as unknown as ServerProvider,
          ]),
        } as unknown as ProviderRegistry.ProviderRegistry["Service"];

        const threadMgmtLayer = Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt);
        const providerRegistryLayer = Layer.succeed(
          ProviderRegistry.ProviderRegistry,
          providerRegistry,
        );
        const compactLayer = ThreadCompactService.layer.pipe(
          Layer.provide(Layer.mergeAll(threadMgmtLayer, providerRegistryLayer, NodeCrypto.layer)),
        );
        const deps = Layer.mergeAll(
          AgentCityStore.layer.pipe(
            Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" })),
          ),
          threadMgmtLayer,
          Layer.succeed(ThreadLaunch.ThreadLaunchService, threadLaunch),
          Layer.succeed(ProjectService.ProjectService, {
            getById: () => Effect.succeedNone,
          } as unknown as ProjectService.ProjectService["Service"]),
          providerRegistryLayer,
          Layer.succeed(ServerSettings.ServerSettingsService, {
            getSettings: Effect.succeed(DEFAULT_SERVER_SETTINGS),
          } as unknown as ServerSettings.ServerSettingsService["Service"]),
          compactLayer,
          Layer.succeed(CliproxyAccountPinStore, makeCliproxyAccountPinStore()),
          Layer.succeed(AsyncInboxService.AsyncInboxBaseUrlOverride, "http://127.0.0.1:4567"),
          NodeCrypto.layer,
        );

        const asyncInboxLayer = AsyncInboxService.layer.pipe(Layer.provideMerge(deps));
        const serviceLayer = AgentCityService.layer.pipe(
          Layer.provide(AsyncInboxService.layerMailboxBrokerBridge),
          Layer.provideMerge(asyncInboxLayer),
        );
        const handlersLayer = Layer.mergeAll(
          McpToolAccess.HandlersLayer.layer(AgentCityHandlers.layer),
          McpToolAccess.HandlersLayer.layer(AgentCityHandlers.layerMailboxTools),
          McpToolAccess.HandlersLayer.layer(AgentCityHandlers.layerPostboxTriage),
        ).pipe(Layer.provideMerge(serviceLayer));

        yield* Effect.gen(function* () {
          const cityHandlers = yield* AgentCityToolkit;
          const mailboxHandlers = yield* AgentCityMailboxToolkit;
          const triageHandlers = yield* PostboxTriageToolkit;

          const callCity = <Name extends keyof typeof AgentCityToolkit.tools>(
            name: Name,
            params: Parameters<typeof cityHandlers.handle<Name>>[1],
            scope: McpInvocationContext.McpInvocationScope,
          ) =>
            cityHandlers.handle(name, params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          const callMailbox = <Name extends keyof typeof AgentCityMailboxToolkit.tools>(
            name: Name,
            params: Parameters<typeof mailboxHandlers.handle<Name>>[1],
            scope: McpInvocationContext.McpInvocationScope,
          ) =>
            mailboxHandlers.handle(name, params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          const callTriage = <Name extends keyof typeof PostboxTriageToolkit.tools>(
            name: Name,
            params: Parameters<typeof triageHandlers.handle<Name>>[1],
            scope: McpInvocationContext.McpInvocationScope,
          ) =>
            triageHandlers.handle(name, params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          const agentCitySvc = yield* AgentCityService.AgentCityService;
          const threadMgmtSvc = yield* ThreadManagement.ThreadManagementService;
          mailboxHandlersRef = {
            t3_mailbox_triage: (input, scope) =>
              callTriage("t3_mailbox_triage", input as never, scope).pipe(
                Effect.provideService(AgentCityService.AgentCityService, agentCitySvc),
                Effect.provideService(ThreadManagement.ThreadManagementService, threadMgmtSvc),
                Effect.orDie,
              ),
          };

          const mainScope = makeScope(mainThread);

          // 0. Verify removed tools/actions are no longer registered in MCP schemas, and
          //    t3_mailbox_triage lives exclusively in PostboxTriageToolkit (outside AgentCityMailboxToolkit).
          expect("t3_mailbox_instruct" in AgentCityMailboxToolkit.tools).toBe(false);
          expect("t3_mailbox_triage" in AgentCityMailboxToolkit.tools).toBe(false);
          expect("t3_mailbox_triage" in PostboxTriageToolkit.tools).toBe(true);
          const decodeMailboxParams = Schema.decodeUnknownEffect(
            AgentCityToolkit.tools.t3_mailbox.parametersSchema,
          );
          const badSendExit = yield* Effect.exit(
            decodeMailboxParams({ action: "send", body: "hello" }),
          );
          expect(badSendExit._tag).toBe("Failure");

          // 1. Self-setup via t3_mailbox
          const setupRes = yield* callCity("t3_mailbox", { action: "setup" }, mainScope);
          expect(setupRes.isFailure).toBe(false);
          expect((setupRes.result as { created: boolean }).created).toBe(true);

          // 2. Register active async inbox listener via t3_mailbox_receive (non-blocking)
          const pollRes = yield* callMailbox("t3_mailbox_receive", { action: "listen" }, mainScope);
          expect(pollRes.isFailure).toBe(false);
          expect((pollRes.result as { nonBlocking: boolean; listener: unknown }).nonBlocking).toBe(
            true,
          );
          expect(
            (pollRes.result as { listener: { command: string } | null }).listener?.command,
          ).toContain("curl -sS --no-buffer");

          // 3. Incoming mail routed through Postbox -> triggers forked read-only postbox calling t3_mailbox_triage!
          const sendRes = yield* agentCitySvc.sendThroughPostbox(
            {
              fromThreadId: senderThread,
              toThreadId: mainThread,
              subject: "Release notes",
              body: "Please inspect special-body-keyword-obsidian in the release notes.",
              attemptedSteer: true,
            },
            { environmentId: envId },
          );
          const sentMessage = sendRes.message;
          expect(sentMessage.triageForkThreadId).toMatch(/^postbox-triage:/);
          expect(sentMessage.triageForkLink).toContain(sentMessage.triageForkThreadId!);

          // 4. Main polls non-blockingly via t3_mailbox_receive(poll)
          const recvRes = yield* callMailbox("t3_mailbox_receive", { action: "poll" }, mainScope);
          expect(recvRes.isFailure).toBe(false);

          // 5. Main browses mail via t3_mailbox(list) -> compact summary ONLY (no rawBody) + triage fork link
          const listRes = yield* callCity("t3_mailbox", { action: "list" }, mainScope);
          expect(listRes.isFailure).toBe(false);
          const listed = (listRes.result as unknown as { messages: Array<Record<string, unknown>> })
            .messages;
          expect(listed).toHaveLength(1);
          expect(listed[0]?.compactSummary).toBe(
            "Sender asked main agent to verify the release notes.",
          );
          expect("rawBody" in listed[0]!).toBe(false);
          expect(listed[0]?.triageForkThreadId).toBe(sentMessage.triageForkThreadId);
          expect(listed[0]?.triageForkLink).toBe(sentMessage.triageForkLink);

          // 6. Main searches mail via t3_mailbox(search) -> matches full body + surfaces triage fork link!
          const searchRes = yield* callCity(
            "t3_mailbox",
            {
              action: "search",
              query: TrimmedNonEmptyString.make("special-body-keyword-obsidian"),
            },
            mainScope,
          );
          expect(searchRes.isFailure).toBe(false);
          const searchMatches = (
            searchRes.result as unknown as { matches: Array<Record<string, unknown>> }
          ).matches;
          expect(searchMatches).toHaveLength(1);
          expect(searchMatches[0]?.triageForkThreadId).toBe(sentMessage.triageForkThreadId);
          expect(searchMatches[0]?.triageForkLink).toBe(sentMessage.triageForkLink);

          // 6b. Main reads individual mail via t3_mailbox(read) -> includes triageForkThreadId + triageForkLink!
          const readRes = yield* callCity(
            "t3_mailbox",
            {
              action: "read",
              messageId: sentMessage.id,
            },
            mainScope,
          );
          expect(readRes.isFailure).toBe(false);
          const readMessage = (
            readRes.result as unknown as {
              message: {
                triageForkThreadId?: string | null;
                triageForkLink?: string | null;
              } | null;
            }
          ).message;
          expect(readMessage?.triageForkThreadId).toBe(sentMessage.triageForkThreadId);
          expect(readMessage?.triageForkLink).toBe(sentMessage.triageForkLink);

          // 7. Main checks mailbox status via t3_mailbox(status)
          const statusRes = yield* callCity("t3_mailbox", { action: "status" }, mainScope);
          expect(statusRes.isFailure).toBe(false);
          expect(
            (statusRes.result as { mailbox: { enabled: boolean } | null }).mailbox?.enabled,
          ).toBe(true);
        }).pipe(Effect.provide(handlersLayer));
      }),
  );

  it.effect(
    "t3_mailbox_receive never blocks synchronously when AsyncInboxService is mounted, returns a background terminal listener command, wakes on postbox mail, and cancels steer fallback on ack",
    () =>
      Effect.gen(function* () {
        const mainThread = ThreadId.make("thread:async-mcp-main");
        const senderThread = ThreadId.make("thread:async-mcp-sender");
        const instanceId = ProviderInstanceId.make("antigravity");
        const envId = EnvironmentId.make("env:mcp-async-test");
        const mainRunId = RunId.make("run:live:main-async");
        const sentToChat: Array<{ threadId: ThreadId; text: string; mode?: string }> = [];
        const shells = new Map<ThreadId, Record<string, unknown>>();
        let runSeq = 0;

        for (const [id, title, activeRunId] of [
          [mainThread, "Async Main Agent", mainRunId],
          [senderThread, "Async Sender Agent", RunId.make("run:live:sender")],
        ] as const) {
          shells.set(id, {
            id,
            projectId: ProjectId.make("project:mcp-async"),
            title,
            providerInstanceId: instanceId,
            modelSelection: { instanceId, model: "gemini-4-neon" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            lineage: {
              parentThreadId: null,
              relationshipToParent: "root",
              rootThreadId: id,
            },
            latestRunId: activeRunId,
            activeRunId,
            activityRunStatus: "running",
            status: "running",
            lastError: null,
            lastErrorClass: null,
            limitRecovery: null,
            archivedAt: null,
            pendingBackgroundTasks: [],
            deletedAt: null,
          });
        }

        const makeScope = (
          threadId: ThreadId,
          extra?: { readonly postboxTriage?: boolean },
        ): McpInvocationContext.McpInvocationScope => ({
          environmentId: envId,
          capabilities: new Set(["orchestration"]),
          issuedAt: ISSUED_AT_MS,
          requestNamespace: "test-async",
          thread: {
            threadId,
            providerSessionId: `session:${threadId}`,
            providerInstanceId: instanceId,
          },
          client: undefined,
          ...(extra?.postboxTriage ? { postboxTriage: { forkThreadId: threadId } } : {}),
        });

        let triageCaller:
          | ((
              input: Record<string, unknown>,
              scope: McpInvocationContext.McpInvocationScope,
            ) => Effect.Effect<{ readonly isFailure: boolean; readonly result: unknown }>)
          | null = null;

        const threadMgmt = {
          getThreadShell: (id: ThreadId) => Effect.succeed(shells.get(id) ?? null),
          dispatch: (command: Record<string, unknown>) =>
            Effect.sync(() => {
              if (command.type === "thread.fork") {
                const source = shells.get(command.sourceThreadId as ThreadId)!;
                const targetId = command.targetThreadId as ThreadId;
                shells.set(targetId, {
                  ...source,
                  id: targetId,
                  title: String(command.title ?? "Fork"),
                  lineage: {
                    parentThreadId: source.id,
                    relationshipToParent: "fork",
                    rootThreadId: (source.lineage as { rootThreadId: ThreadId }).rootThreadId,
                  },
                  activeRunId: RunId.make(`run:live:${targetId}`),
                  activityRunStatus: "running",
                  status: "running",
                });
              }
              return { sequence: 1, storedEvents: [] };
            }),
          sendToThread: (input: {
            readonly threadId: ThreadId;
            readonly text: string;
            readonly mode?: string;
          }) =>
            Effect.gen(function* () {
              runSeq += 1;
              const id = RunId.make(`run:mcp-async:${runSeq}`);
              const shell = shells.get(input.threadId);
              if (shell !== undefined) {
                shell.latestRunId = id;
              }
              if (input.threadId === mainThread) {
                sentToChat.push({
                  threadId: input.threadId,
                  text: input.text,
                  ...(input.mode === undefined ? {} : { mode: input.mode }),
                });
              }
              if (input.threadId.startsWith("postbox-triage:") && triageCaller !== null) {
                const ok = yield* triageCaller(
                  {
                    action: "forward",
                    compactSummary: "Sender asked main agent to check the background inbox.",
                    steer: true,
                  },
                  makeScope(input.threadId, { postboxTriage: true }),
                );
                expect(ok.isFailure).toBe(false);
              }
              return {
                run: {
                  id,
                  status: "completed" as const,
                  activeAttemptId: null,
                  rootNodeId: `node:${id}`,
                },
              };
            }),
          waitForThread: (input: { readonly runId: RunId }) =>
            Effect.succeed({
              run: {
                id: input.runId,
                status: "completed" as const,
                activeAttemptId: null,
                rootNodeId: `node:${input.runId}`,
              },
            }),
          getThreadRecords: () =>
            Effect.succeed({
              runs: [],
              nodes: [],
              messages: [],
              turnItems: [],
              subagents: [],
              providerTurns: [],
            }),
        } as unknown as ThreadManagement.ThreadManagementService["Service"];

        const threadLaunch = {
          launch: (input: Record<string, unknown>) =>
            Effect.sync(() => {
              const id = input.threadId as ThreadId;
              const modelSelection = input.modelSelection as ModelSelection;
              runSeq += 1;
              const initRunId = RunId.make(`run:boot:${runSeq}`);
              shells.set(id, {
                id,
                projectId: input.projectId as ProjectId,
                title: String(input.title),
                providerInstanceId: modelSelection.instanceId,
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "plan",
                branch: null,
                worktreePath: null,
                lineage: {
                  parentThreadId: mainThread,
                  relationshipToParent: "subagent",
                  rootThreadId: mainThread,
                },
                latestRunId: initRunId,
                activeRunId: null,
                activityRunStatus: null,
                status: "idle",
                lastError: null,
                lastErrorClass: null,
                limitRecovery: null,
                archivedAt: null,
                pendingBackgroundTasks: [],
                deletedAt: null,
              });
              return {
                threadId: id,
                resumed: false,
                projection: {
                  runs: [
                    {
                      id: initRunId,
                      status: "completed" as const,
                      activeAttemptId: null,
                      rootNodeId: `node:${initRunId}`,
                    },
                  ],
                },
              };
            }),
        } as unknown as ThreadLaunch.ThreadLaunchService["Service"];

        const providerRegistry = {
          getProviders: Effect.succeed([
            {
              instanceId,
              driver: ProviderDriverKind.make("antigravity"),
              status: "ready",
              enabled: true,
              installed: true,
              auth: { status: "authenticated" },
              models: [
                {
                  slug: "gemini-helium",
                  name: "Gemini Helium",
                  isCustom: false,
                  capabilities: null,
                },
              ],
            } as unknown as ServerProvider,
          ]),
        } as unknown as ProviderRegistry.ProviderRegistry["Service"];

        const threadMgmtLayer = Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt);
        const providerRegistryLayer = Layer.succeed(
          ProviderRegistry.ProviderRegistry,
          providerRegistry,
        );
        const compactLayer = ThreadCompactService.layer.pipe(
          Layer.provide(Layer.mergeAll(threadMgmtLayer, providerRegistryLayer, NodeCrypto.layer)),
        );
        const baseDeps = Layer.mergeAll(
          AgentCityStore.layer.pipe(
            Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" })),
          ),
          threadMgmtLayer,
          Layer.succeed(ThreadLaunch.ThreadLaunchService, threadLaunch),
          Layer.succeed(ProjectService.ProjectService, {
            getById: () => Effect.succeedNone,
          } as unknown as ProjectService.ProjectService["Service"]),
          providerRegistryLayer,
          Layer.succeed(ServerSettings.ServerSettingsService, {
            getSettings: Effect.succeed(DEFAULT_SERVER_SETTINGS),
          } as unknown as ServerSettings.ServerSettingsService["Service"]),
          compactLayer,
          Layer.succeed(CliproxyAccountPinStore, makeCliproxyAccountPinStore()),
          Layer.succeed(AsyncInboxService.AsyncInboxBaseUrlOverride, "http://127.0.0.1:4567"),
          NodeCrypto.layer,
        );

        const asyncInboxLayer = AsyncInboxService.layer.pipe(Layer.provideMerge(baseDeps));
        const serviceLayer = AgentCityService.layer.pipe(
          Layer.provide(AsyncInboxService.layerMailboxBrokerBridge),
          Layer.provideMerge(asyncInboxLayer),
        );
        const handlersLayer = Layer.mergeAll(
          McpToolAccess.HandlersLayer.layer(AgentCityHandlers.layer),
          McpToolAccess.HandlersLayer.layer(AgentCityHandlers.layerMailboxTools),
          McpToolAccess.HandlersLayer.layer(AgentCityHandlers.layerPostboxTriage),
        ).pipe(Layer.provideMerge(serviceLayer));

        yield* Effect.gen(function* () {
          const cityHandlers = yield* AgentCityToolkit;
          const mailboxHandlers = yield* AgentCityMailboxToolkit;
          const triageHandlers = yield* PostboxTriageToolkit;
          const asyncInbox = yield* AsyncInboxService.AsyncInboxService;

          const callCity = <Name extends keyof typeof AgentCityToolkit.tools>(
            name: Name,
            params: Parameters<typeof cityHandlers.handle<Name>>[1],
            scope: McpInvocationContext.McpInvocationScope,
          ) =>
            cityHandlers.handle(name, params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          const callMailbox = <Name extends keyof typeof AgentCityMailboxToolkit.tools>(
            name: Name,
            params: Parameters<typeof mailboxHandlers.handle<Name>>[1],
            scope: McpInvocationContext.McpInvocationScope,
          ) =>
            mailboxHandlers.handle(name, params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          const callTriage = <Name extends keyof typeof PostboxTriageToolkit.tools>(
            name: Name,
            params: Parameters<typeof triageHandlers.handle<Name>>[1],
            scope: McpInvocationContext.McpInvocationScope,
          ) =>
            triageHandlers.handle(name, params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          const agentCitySvc = yield* AgentCityService.AgentCityService;
          const threadMgmtSvc = yield* ThreadManagement.ThreadManagementService;
          triageCaller = (input, scope) =>
            callTriage("t3_mailbox_triage", input as never, scope).pipe(
              Effect.provideService(AgentCityService.AgentCityService, agentCitySvc),
              Effect.provideService(ThreadManagement.ThreadManagementService, threadMgmtSvc),
              Effect.orDie,
            );

          const mainScope = makeScope(mainThread);
          const triageDone = yield* Deferred.make<void>();
          const prevTriageCaller = triageCaller;
          triageCaller = (input, scope) =>
            prevTriageCaller!(input, scope).pipe(
              Effect.tap(() => Deferred.succeed(triageDone, undefined)),
            );

          const setupRes = yield* callCity("t3_mailbox", { action: "setup" }, mainScope);
          expect(setupRes.isFailure ? setupRes.result : null).toBeNull();

          // Calling t3_mailbox_receive with waitMs: 60000 MUST return immediately with a background listener command.
          const listenRes = yield* callMailbox("t3_mailbox_receive", { waitMs: 60_000 }, mainScope);
          expect(listenRes.isFailure).toBe(false);
          const listenPayload = listenRes.result as unknown as {
            nonBlocking: boolean;
            timedOut: boolean;
            ignoredWaitMs?: number;
            listener: {
              listenerId: string;
              waitUrl: string;
              command: string;
              instruction: string;
            } | null;
          };
          expect(listenPayload.nonBlocking).toBe(true);
          expect(listenPayload.timedOut).toBe(false);
          expect(listenPayload.ignoredWaitMs).toBe(60_000);
          expect(listenPayload.listener).not.toBeNull();
          expect(listenPayload.listener?.command).toContain("curl -sS --no-buffer");
          expect(listenPayload.listener?.instruction).toContain("NEVER block synchronously");

          const url = new URL(listenPayload.listener!.waitUrl);
          const waitFiber = yield* Effect.forkChild(
            asyncInbox.handleWaitRequest({
              threadId: url.searchParams.get("threadId")!,
              token: url.searchParams.get("token")!,
              listenerId: url.searchParams.get(AsyncInboxService.ASYNC_INBOX_LISTENER_ID_PARAM)!,
            }),
          );
          yield* Effect.yieldNow;

          // Postbox mail routed asynchronously wakes the background terminal listener without disrupting chat!
          const enqueued = yield* agentCitySvc.enqueueMailboxMessage(
            {
              fromThreadId: senderThread,
              toThreadId: mainThread,
              subject: "Async wake",
              body: "Wake up via background terminal listener.",
              attemptedSteer: true,
            },
            { environmentId: envId },
          );
          expect(enqueued.replayed).toBe(false);
          yield* Deferred.await(triageDone);
          expect(sentToChat).toHaveLength(0);

          const waited = yield* Fiber.join(waitFiber);
          expect(waited.status).toBe(200);
          expect(waited.body.status).toBe("messages");
          if (waited.body.status === "messages") {
            expect(waited.body.messages).toHaveLength(1);
            expect(waited.body.messages[0]?.body).toContain(
              "Wake up via background terminal listener.",
            );

            // Acknowledge via t3_mailbox_receive -> cancels the 1-minute steer fallback!
            const ackRes = yield* callMailbox(
              "t3_mailbox_receive",
              { action: "ack", ackDeliveryIds: [...waited.body.ackDeliveryIds] },
              mainScope,
            );
            expect(ackRes.isFailure).toBe(false);
            expect((ackRes.result as { acknowledgedCount: number }).acknowledgedCount).toBe(1);
          }

          yield* TestClock.adjust(Duration.seconds(90));
          yield* Effect.yieldNow;
          expect(sentToChat).toHaveLength(0);
        }).pipe(Effect.provide(handlersLayer));
      }),
  );

  it.effect(
    "t3_thread_fork_handoff forwards busyForkStrategy and busyForkPolicy and t3_city no longer exposes duplicate fork_loop",
    () =>
      Effect.gen(function* () {
        const mainThread = ThreadId.make("thread:mcp-busy-fork-main");
        const instanceId = ProviderInstanceId.make("claudeAgent");
        const envId = EnvironmentId.make("env:mcp-busy-fork");
        const forkCalls: Array<CachePreservingForkInput> = [];
        const shells = new Map<ThreadId, Record<string, unknown>>([
          [
            mainThread,
            {
              id: mainThread,
              projectId: ProjectId.make("project:mcp-busy-fork"),
              title: "Busy Main",
              providerInstanceId: instanceId,
              modelSelection: { instanceId, model: "claude-opus" },
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              lineage: {
                parentThreadId: null,
                relationshipToParent: "root",
                rootThreadId: mainThread,
              },
              latestRunId: RunId.make("run:1"),
              activeRunId: RunId.make("run:2"),
              activityRunStatus: "running",
              status: "running",
              lastError: null,
              lastErrorClass: null,
              limitRecovery: null,
              archivedAt: null,
              pendingBackgroundTasks: [],
              deletedAt: null,
            },
          ],
        ]);
        let runSeq = 0;

        const threadMgmt = {
          getThreadShell: (id: ThreadId) => Effect.succeed(shells.get(id) ?? null),
          dispatch: () => Effect.succeed({ sequence: 1, storedEvents: [] }),
          sendToThread: () =>
            Effect.sync(() => {
              runSeq += 1;
              return {
                run: {
                  id: RunId.make(`run:fork:${runSeq}`),
                  status: "completed" as const,
                  activeAttemptId: null,
                  output: { value: { hasNewInfo: false } },
                },
              };
            }),
          waitForThread: (input: { readonly runId: RunId }) =>
            Effect.succeed({
              run: {
                id: input.runId,
                status: "completed" as const,
                activeAttemptId: null,
                output: { value: { hasNewInfo: false } },
              },
            }),
          getThreadRecords: () =>
            Effect.succeed({ messages: [], turnItems: [], providerTurns: [] }),
        } as unknown as ThreadManagement.ThreadManagementService["Service"];

        const cacheFork = {
          forkPreservingCache: (input: SideChatCacheForkService.CachePreservingForkRequest) =>
            Effect.sync(() => {
              forkCalls.push(input);
              const targetThreadId = input.targetThreadId ?? ThreadId.make("thread:forked");
              shells.set(targetThreadId, {
                ...shells.get(mainThread)!,
                id: targetThreadId,
                title: input.title ?? "Forked",
              });
              return {
                sourceThreadId: input.threadId,
                targetThreadId,
                transferId: ContextTransferId.make(`tr:${targetThreadId}`),
                forkKind: input.forkKind ?? "fork",
                driver: ProviderDriverKind.make("claudeAgent"),
                strategy: "busy_native_direct" as const,
                sourceWasBusy: true,
                preferredAccount: null,
                yieldedRunId: null,
                resumedMainThread: false,
                continueSkippedReason: "not_yielded" as const,
                initialRunId: null,
              };
            }),
          dispatchMessage: (_cmd, inner) => inner(),
          dispatchMessageWithOutcome: () => Effect.die("unused"),
        } satisfies SideChatCacheForkService.SideChatCacheForkServiceShape;

        const providerRegistry = {
          getProviders: Effect.succeed([
            {
              instanceId,
              driver: ProviderDriverKind.make("claudeAgent"),
              status: "ready",
              enabled: true,
              models: [],
            } as unknown as ServerProvider,
          ]),
        } as unknown as ProviderRegistry.ProviderRegistry["Service"];

        const threadMgmtLayer = Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt);
        const providerRegistryLayer = Layer.succeed(
          ProviderRegistry.ProviderRegistry,
          providerRegistry,
        );
        const cacheForkLayer = Layer.succeed(
          SideChatCacheForkService.SideChatCacheForkService,
          cacheFork,
        );
        const compactLayer = ThreadCompactService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              threadMgmtLayer,
              providerRegistryLayer,
              cacheForkLayer,
              NodeCrypto.layer,
            ),
          ),
        );
        const deps = Layer.mergeAll(
          AgentCityStore.layer.pipe(
            Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" })),
          ),
          threadMgmtLayer,
          Layer.succeed(ThreadLaunch.ThreadLaunchService, {} as never),
          Layer.succeed(ProjectService.ProjectService, {
            getById: () => Effect.succeedNone,
          } as unknown as ProjectService.ProjectService["Service"]),
          providerRegistryLayer,
          Layer.succeed(ServerSettings.ServerSettingsService, {
            getSettings: Effect.succeed(DEFAULT_SERVER_SETTINGS),
          } as unknown as ServerSettings.ServerSettingsService["Service"]),
          compactLayer,
          Layer.succeed(CliproxyAccountPinStore, makeCliproxyAccountPinStore()),
          NodeCrypto.layer,
        );
        const serviceLayer = AgentCityService.layer.pipe(Layer.provideMerge(deps));
        const handlersLayer = McpToolAccess.HandlersLayer.layer(AgentCityHandlers.layer).pipe(
          Layer.provideMerge(serviceLayer),
        );

        const scope: McpInvocationContext.McpInvocationScope = {
          environmentId: envId,
          capabilities: new Set(["orchestration"]),
          issuedAt: ISSUED_AT_MS,
          requestNamespace: "test-busy-fork",
          thread: {
            threadId: mainThread,
            providerSessionId: `session:${mainThread}`,
            providerInstanceId: instanceId,
          },
          client: undefined,
        };

        yield* Effect.gen(function* () {
          const cityHandlers = yield* AgentCityToolkit;
          const callCity = <Name extends keyof typeof AgentCityToolkit.tools>(
            name: Name,
            params: Parameters<typeof cityHandlers.handle<Name>>[1],
          ) =>
            cityHandlers.handle(name, params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((parts) => parts.at(-1)!),
              Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            );

          const decodeCityParams = Schema.decodeUnknownEffect(
            AgentCityToolkit.tools.t3_city.parametersSchema,
          );
          const badForkLoopExit = yield* Effect.exit(
            decodeCityParams({ action: "fork_loop", taskPrompt: "Inspect CI status." }),
          );
          expect(badForkLoopExit._tag).toBe("Failure");

          const statusRes = yield* callCity("t3_city", { action: "status" });
          expect(statusRes.isFailure).toBe(false);

          const handoffRes = yield* callCity("t3_thread_fork_handoff", {
            role: TrimmedNonEmptyString.make("reviewer"),
            busyForkStrategy: "last_completed_turn",
            busyForkPolicy: { maxNewTokensForDirectFork: 3_000 },
          });
          expect(handoffRes.isFailure).toBe(false);

          const autoRes = yield* callCity("t3_thread_fork_handoff", {
            busyForkStrategy: "auto",
          });
          expect(autoRes.isFailure).toBe(false);

          expect(forkCalls).toHaveLength(2);
          expect(forkCalls[0]).toMatchObject({
            threadId: mainThread,
            busyForkStrategy: "last_completed_turn",
            busyForkPolicy: { maxNewTokensForDirectFork: 3_000 },
          });
          expect(forkCalls[1]).toMatchObject({
            threadId: mainThread,
            busyForkStrategy: "auto",
          });
        }).pipe(Effect.provide(handlersLayer));
      }),
  );
});
