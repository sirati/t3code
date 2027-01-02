import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  MessageId,
  ProjectId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpRouter from "effect/http/HttpRouter";

import {
  MCP_DIRECT_TOOLS_HEADER,
  MCP_TOOL_EXPOSURE_HEADER,
} from "@t3tools/provider-core/server/mcpSession";
import {
  SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL,
  SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL,
  SCHEDULED_REMINDER_TOOL_NAMES,
} from "@t3tools/contracts/scheduledReminderFork";
import * as ServerEnvironment from "../../../environment/ServerEnvironment.ts";
import { descriptorOf } from "../../../peer/PeerLinks.testkit.ts";
import * as ScheduledReminderForkService from "../../../scheduledTasks/ScheduledReminderForkService.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpSessionRegistry from "../../McpSessionRegistry.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";

const environmentId = EnvironmentId.make("env:reminder-mcp-test");
const environmentDescriptor = descriptorOf(environmentId, "Reminder MCP HTTP test");
const layerEnvironment = Layer.succeed(ServerEnvironment.ServerEnvironment, {
  getEnvironmentId: Effect.succeed(environmentDescriptor.environmentId),
  getDescriptor: Effect.succeed(environmentDescriptor),
});
const layerSessionRegistry = McpSessionRegistry.layer.pipe(
  Layer.provide(layerEnvironment),
  Layer.provide(NodeCrypto.layer),
);

const layerBase = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, NodeHttpServer.layerTest);

it.layer(layerBase)("ScheduledReminder MCP toolkit", (it) => {
  it.effect(
    "hides reminder tools from normal threads and outside clients, and lets active forked reminder threads invoke both tools",
    () =>
      Effect.gen(function* () {
        const parentThreadId = ThreadId.make("thread:parent-main");
        const forkThreadId = ThreadId.make("t3-reminder-fork:task-1:12345:scheduled");
        const normalThreadId = ThreadId.make("thread:normal");
        const taskId = ScheduledTaskId.make("scheduled-task:ci-watch");

        const agentNotifications: Array<{ message: string; urgency?: string }> = [];
        const humanMessages: Array<{ message: string; title?: string; urgency?: string }> = [];

        const fakeForkService = ScheduledReminderForkService.ScheduledReminderForkService.of({
          start: () => Effect.void,
          handleEvent: () => Effect.void,
          isEnabled: () => Effect.succeed(true),
          hasActiveForkForTask: () => Effect.succeed(true),
          isReminderForkThread: (threadId) => Effect.succeed(threadId === forkThreadId),
          getForkOutcome: () => Effect.succeed("active"),
          getForkSession: (threadId) =>
            Effect.succeed(
              threadId === forkThreadId
                ? {
                    forkThreadId,
                    parentThreadId,
                    projectId: ProjectId.make("project:test"),
                    taskId,
                    taskTitle: "CI Watch",
                    fireKey: "task-1:12345:scheduled",
                    pinnedAccount: "acct-1",
                    agentNotified: agentNotifications.length > 0,
                    notifiedAgentMessageId:
                      agentNotifications.length > 0
                        ? MessageId.make("t3-reminder-wake:task-1:12345:scheduled")
                        : null,
                    notifiedAgentRunId:
                      agentNotifications.length > 0 ? RunId.make("run:parent-wake") : null,
                    humanMessageCount: humanMessages.length,
                    postedHumanMessageIds: [],
                    outcome: "active" as const,
                  }
                : undefined,
            ),
          dispatchForkedReminder: () =>
            Effect.succeed({ _tag: "fallback" as const, reason: "disabled" as const }),
          notifyAgent: (input) =>
            Effect.sync(() => {
              agentNotifications.push({
                message: input.message,
                ...(input.urgency === undefined ? {} : { urgency: input.urgency }),
              });
              return {
                status: "sent" as const,
                parentThreadId,
                messageId: MessageId.make("t3-reminder-wake:task-1:12345:scheduled"),
                runId: RunId.make("run:parent-wake"),
                delivery: "started" as const,
              };
            }),
          messageHuman: (input) =>
            Effect.sync(() => {
              humanMessages.push({
                message: input.message,
                ...(input.title === undefined ? {} : { title: input.title }),
                ...(input.urgency === undefined ? {} : { urgency: input.urgency }),
              });
              return {
                status: "posted" as const,
                parentThreadId,
                messageId: MessageId.make("t3-reminder-human:task-1:12345:scheduled:1"),
                turnItemId: TurnItemId.make("t3-reminder-human:task-1:12345:scheduled:1"),
                humanOnly: true as const,
                excludeFromProviderContext: true as const,
              };
            }),
          cancelForksForTask: () => Effect.void,
          cancelForksForParentThread: () => Effect.void,
        });

        const registryContext = yield* Layer.build(layerSessionRegistry);
        const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
        const forkCred = yield* registry.issue({
          threadId: forkThreadId,
          providerInstanceId: ProviderInstanceId.make("codex"),
        });
        const normalCred = yield* registry.issue({
          threadId: normalThreadId,
          providerInstanceId: ProviderInstanceId.make("codex"),
        });

        const outsideClientScope: McpInvocationContext.McpInvocationScope = {
          environmentId,
          requestNamespace: "outside-client",
          thread: undefined,
          client: { sessionId: "outside-1", label: "External MCP", access: "full-access" },
          capabilities: new Set(["orchestration"]),
          issuedAt: 1,
        };

        const settingsContext = yield* Layer.build(ServerSettings.layerTest());
        const serverLayer = McpHttpServer.layerMcpTransport(
          Layer.mergeAll(
            McpHttpServer.layerScheduledReminderToolkit,
            McpHttpServer.layerToolSearch,
          ),
        ).pipe(
          Layer.provide(Layer.succeedContext(settingsContext)),
          Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
          Layer.provide(
            Layer.succeed(
              ScheduledReminderForkService.ScheduledReminderForkService,
              fakeForkService,
            ),
          ),
          Layer.provide(Layer.succeedContext(registryContext)),
          Layer.provide(
            Layer.succeed(McpHttpServer.McpClientAuthenticator, {
              authenticate: (request) =>
                Effect.succeed(
                  request.headers.authorization === "Bearer outside-token"
                    ? outsideClientScope
                    : undefined,
                ),
            }),
          ),
        );
        yield* HttpRouter.serve(serverLayer, { disableListenLog: true, disableLogger: true }).pipe(
          Layer.build,
        );

        const httpClient = yield* HttpClient.HttpClient;
        const rpc = (
          authorization: string,
          method: string,
          params: object,
          extraHeaders: Record<string, string> = {},
        ) =>
          Effect.gen(function* () {
            const headers = {
              accept: "application/json, text/event-stream",
              authorization,
              ...extraHeaders,
            };
            const initialize = yield* httpClient.post("/mcp", {
              headers,
              body: HttpBody.text(
                JSON.stringify({
                  jsonrpc: "2.0",
                  id: 1,
                  method: "initialize",
                  params: {
                    protocolVersion: "2025-06-18",
                    capabilities: {},
                    clientInfo: { name: "test", version: "1.0.0" },
                  },
                }),
                "application/json",
              ),
            });
            const response = yield* httpClient.post("/mcp", {
              headers: {
                ...headers,
                "mcp-session-id": initialize.headers["mcp-session-id"]!,
                "mcp-protocol-version": "2025-06-18",
              },
              body: HttpBody.text(
                JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
                "application/json",
              ),
            });
            const text = yield* response.text;
            const messages = text.startsWith("data:")
              ? text
                  .split("\n")
                  .filter((line) => line.startsWith("data:"))
                  .map((line) => JSON.parse(line.slice(5)) as { readonly id?: number })
              : [JSON.parse(text) as { readonly id?: number }];
            return messages.find((message) => message.id === 2) as {
              readonly result?: {
                readonly isError?: boolean;
                readonly structuredContent?: Record<string, unknown>;
                readonly tools?: ReadonlyArray<{ readonly name: string }>;
              };
              readonly error?: { readonly message?: string };
            };
          });

        // Normal thread sees zero reminder tools in tools/list or tool_search and is refused on direct calls.
        const normalList = yield* rpc(normalCred.config.authorizationHeader, "tools/list", {});
        const normalNames = (normalList.result?.tools ?? []).map((tool) => tool.name);
        for (const name of SCHEDULED_REMINDER_TOOL_NAMES) {
          expect(normalNames).not.toContain(name);
        }
        const normalSearch = yield* rpc(
          normalCred.config.authorizationHeader,
          "tools/call",
          { name: "tool_search", arguments: { query: "reminder notify human" } },
          { [MCP_TOOL_EXPOSURE_HEADER]: "deferred-proxy" },
        );
        const normalSearchTools =
          (normalSearch.result?.structuredContent?.tools as
            | ReadonlyArray<{ readonly name: string }>
            | undefined) ?? [];
        for (const name of SCHEDULED_REMINDER_TOOL_NAMES) {
          expect(normalSearchTools.map((tool) => tool.name)).not.toContain(name);
        }
        const normalNotifyDenied = yield* rpc(normalCred.config.authorizationHeader, "tools/call", {
          name: SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL,
          arguments: { message: "Should fail" },
        });
        expect(
          normalNotifyDenied.error !== undefined || normalNotifyDenied.result?.isError === true,
        ).toBe(true);
        const normalHumanDenied = yield* rpc(normalCred.config.authorizationHeader, "tools/call", {
          name: SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL,
          arguments: { message: "Should fail" },
        });
        expect(
          normalHumanDenied.error !== undefined || normalHumanDenied.result?.isError === true,
        ).toBe(true);

        // Outside client sees zero reminder tools.
        const outsideList = yield* rpc("Bearer outside-token", "tools/list", {});
        const outsideNames = (outsideList.result?.tools ?? []).map((tool) => tool.name);
        for (const name of SCHEDULED_REMINDER_TOOL_NAMES) {
          expect(outsideNames).not.toContain(name);
        }

        // Active forked reminder thread sees both tools and can invoke each independently,
        // including eagerly under deferred-proxy and direct-tools headers.
        const forkList = yield* rpc(forkCred.config.authorizationHeader, "tools/list", {});
        const forkNames = (forkList.result?.tools ?? []).map((tool) => tool.name);
        for (const name of SCHEDULED_REMINDER_TOOL_NAMES) {
          expect(forkNames).toContain(name);
        }
        const deferredForkList = yield* rpc(
          forkCred.config.authorizationHeader,
          "tools/list",
          {},
          { [MCP_TOOL_EXPOSURE_HEADER]: "deferred-proxy" },
        );
        const deferredForkNames = (deferredForkList.result?.tools ?? []).map((tool) => tool.name);
        for (const name of SCHEDULED_REMINDER_TOOL_NAMES) {
          expect(deferredForkNames).toContain(name);
        }
        const directForkList = yield* rpc(
          forkCred.config.authorizationHeader,
          "tools/list",
          {},
          { [MCP_DIRECT_TOOLS_HEADER]: "1" },
        );
        const directForkNames = (directForkList.result?.tools ?? []).map((tool) => tool.name);
        for (const name of SCHEDULED_REMINDER_TOOL_NAMES) {
          expect(directForkNames).toContain(name);
        }

        const notifyCall = yield* rpc(forkCred.config.authorizationHeader, "tools/call", {
          name: SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL,
          arguments: { message: "CI lint failed on PR #42.", urgency: "urgent" },
        });
        expect(notifyCall.result?.isError).toBe(false);
        expect(notifyCall.result?.structuredContent).toMatchObject({
          status: "sent",
          parentThreadId,
          delivery: "started",
        });
        expect(agentNotifications).toEqual([
          { message: "CI lint failed on PR #42.", urgency: "urgent" },
        ]);

        const humanCall = yield* rpc(forkCred.config.authorizationHeader, "tools/call", {
          name: SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL,
          arguments: {
            message: "Deploy preview is live at https://preview.example.test",
            title: "Preview Ready",
            urgency: "info",
          },
        });
        expect(humanCall.result?.isError).toBe(false);
        expect(humanCall.result?.structuredContent).toMatchObject({
          status: "posted",
          parentThreadId,
          humanOnly: true,
          excludeFromProviderContext: true,
        });
        expect(humanMessages).toEqual([
          {
            message: "Deploy preview is live at https://preview.example.test",
            title: "Preview Ready",
            urgency: "info",
          },
        ]);
      }),
  );
});
