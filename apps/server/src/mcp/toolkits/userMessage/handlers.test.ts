import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { MCP_TOOL_EXPOSURE_HEADER } from "@t3tools/provider-core/server/mcpSession";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpRouter from "effect/http/HttpRouter";

import {
  USER_MESSAGE_EDIT_TOOL_NAME,
  USER_MESSAGE_TOOL_NAME,
  type UserMessageRecord,
} from "../../../../../../packages/contracts/src/userMessage.ts";
import * as ServerEnvironment from "../../../environment/ServerEnvironment.ts";
import * as EventSink from "../../../orchestration-v2/EventSink.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import { descriptorOf } from "../../../peer/PeerLinks.testkit.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as UserMessageService from "../../../userMessage/UserMessageService.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpSessionRegistry from "../../McpSessionRegistry.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";
import * as UserMessageHandlers from "./handlers.ts";
import { UserMessageToolkit } from "./tools.ts";

const environmentId = EnvironmentId.make("env:user-message-mcp-test");
const environmentDescriptor = descriptorOf(environmentId, "UserMessage MCP HTTP test");
const layerEnvironment = Layer.succeed(ServerEnvironment.ServerEnvironment, {
  getEnvironmentId: Effect.succeed(environmentDescriptor.environmentId),
  getDescriptor: Effect.succeed(environmentDescriptor),
});
const layerSessionRegistry = McpSessionRegistry.layer.pipe(
  Layer.provide(layerEnvironment),
  Layer.provide(NodeCrypto.layer),
);

const layerBase = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, NodeHttpServer.layerTest);

function words(count: number, prefix = "word"): string {
  return Array.from({ length: count }, (_, index) => `${prefix}${index + 1}`).join(" ");
}

it.layer(layerBase)("UserMessage MCP toolkit", (it) => {
  it.effect(
    "hides user-message tools from outside clients, exposes plain-language guidance for status_update, and executes direct + draft-edit flows end to end",
    () =>
      Effect.gen(function* () {
        const threadA = ThreadId.make("thread:user-msg-a");
        const threadB = ThreadId.make("thread:user-msg-b");

        const shells = new Map<ThreadId, OrchestrationV2ThreadShell>([
          [
            threadA,
            {
              ...McpToolAccessTestkit.liveThreadShell(threadA),
              title: "Checkout migration",
            },
          ],
          [
            threadB,
            {
              ...McpToolAccessTestkit.liveThreadShell(threadB),
              title: "Billing cleanup",
            },
          ],
        ]);

        const customThreadsLayer = Layer.effect(
          ThreadManagement.ThreadManagementService,
          Effect.map(ThreadManagement.ThreadManagementService, (real) =>
            ThreadManagement.ThreadManagementService.of({
              ...real,
              getThreadShell: (threadId) =>
                Effect.succeed(
                  shells.get(threadId) ?? McpToolAccessTestkit.liveThreadShell(threadId),
                ),
            }),
          ),
        ).pipe(Layer.provide(McpToolAccessTestkit.liveThreadsLayer));

        const writtenEvents: Array<OrchestrationV2DomainEvent> = [];
        const notifiedRecords: Array<UserMessageRecord> = [];

        const fakeEventSink = EventSink.EventSinkV2.of({
          write: (input: Parameters<EventSink.EventSinkV2Shape["write"]>[0]) =>
            Effect.sync(() => {
              writtenEvents.push(...input.events);
              return input.events.map((event, index) => ({
                sequence: writtenEvents.length + index,
                commandId: null,
                event,
              }));
            }),
        } as unknown as EventSink.EventSinkV2Shape);

        const userMessageServiceLayer = UserMessageService.layer.pipe(
          Layer.provide(Layer.succeed(EventSink.EventSinkV2, fakeEventSink)),
          Layer.provide(NodeCrypto.layer),
          Layer.provide(
            Layer.succeed(UserMessageService.UserMessageNotifier, {
              notify: (record) =>
                Effect.sync(() => {
                  notifiedRecords.push(record);
                }),
            }),
          ),
        );
        const userMessageContext = yield* Layer.build(userMessageServiceLayer);
        const userMessageService = Context.get(
          userMessageContext,
          UserMessageService.UserMessageService,
        );

        const registryContext = yield* Layer.build(layerSessionRegistry);
        const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
        const issue = (threadId: ThreadId) =>
          registry.issue({
            threadId,
            providerInstanceId: ProviderInstanceId.make("codex"),
          });

        const credA = yield* issue(threadA);
        const credB = yield* issue(threadB);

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
            McpHttpServer.toolkitRegistration(UserMessageToolkit, UserMessageHandlers.layer),
            McpHttpServer.layerToolSearch,
          ),
        ).pipe(
          Layer.provide(Layer.succeedContext(settingsContext)),
          Layer.provide(customThreadsLayer),
          Layer.provide(Layer.succeedContext(userMessageContext)),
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
                readonly content?: ReadonlyArray<{ readonly type: string; readonly text?: string }>;
                readonly structuredContent?: Record<string, unknown>;
                readonly tools?: ReadonlyArray<{
                  readonly name: string;
                  readonly description?: string;
                }>;
              };
              readonly error?: { readonly message?: string };
            };
          });

        // 1) Outside client never sees t3_message_user or t3_message_user_edit and is refused if called directly.
        const outsideList = yield* rpc("Bearer outside-token", "tools/list", {});
        const outsideNames = (outsideList.result?.tools ?? []).map((tool) => tool.name);
        expect(outsideNames).not.toContain(USER_MESSAGE_TOOL_NAME);
        expect(outsideNames).not.toContain(USER_MESSAGE_EDIT_TOOL_NAME);

        const outsideCall = yield* rpc("Bearer outside-token", "tools/call", {
          name: USER_MESSAGE_TOOL_NAME,
          arguments: {
            kind: "status_update",
            executiveSummary: "Done.",
            mainAchievement: "Completed task.",
          },
        });
        expect(outsideCall.error !== undefined || outsideCall.result?.isError === true).toBe(true);

        // 2) Normal thread sees both tools and verifies explicit plain-language guidance for status_update.
        const threadList = yield* rpc(credA.config.authorizationHeader, "tools/list", {});
        const listedTools = threadList.result?.tools ?? [];
        const messageTool = listedTools.find((tool) => tool.name === USER_MESSAGE_TOOL_NAME);
        const editTool = listedTools.find((tool) => tool.name === USER_MESSAGE_EDIT_TOOL_NAME);
        expect(messageTool).toBeDefined();
        expect(editTool).toBeDefined();
        expect(messageTool?.description).toContain("status_update");
        expect(messageTool?.description).toContain(
          "Do NOT use internal task language, internal IDs, or project-specific abbreviations",
        );
        expect(messageTool?.description).toContain(
          "plain human language that someone in the field can understand without requiring project-specific context",
        );

        // Also discoverable via tool_search in deferred-proxy mode.
        const deferredSearch = yield* rpc(
          credA.config.authorizationHeader,
          "tools/call",
          { name: "tool_search", arguments: { query: "message user" } },
          { [MCP_TOOL_EXPOSURE_HEADER]: "deferred-proxy" },
        );
        expect(deferredSearch.result?.isError).toBe(false);
        const foundTools =
          (deferredSearch.result?.structuredContent?.tools as
            | ReadonlyArray<{ readonly name: string }>
            | undefined) ?? [];
        expect(foundTools.map((tool) => tool.name)).toContain(USER_MESSAGE_TOOL_NAME);
        expect(foundTools.map((tool) => tool.name)).toContain(USER_MESSAGE_EDIT_TOOL_NAME);

        // 3) Direct status_update send succeeds and persists events.
        const statusCall = yield* rpc(credA.config.authorizationHeader, "tools/call", {
          name: USER_MESSAGE_TOOL_NAME,
          arguments: {
            kind: "status_update",
            executiveSummary: "Checkout retries now recover automatically.",
            mainAchievement:
              "Customers can finish checkout even during brief payment gateway hiccups without duplicate orders.",
          },
        });
        expect(statusCall.result?.isError).toBe(false);
        expect(statusCall.result?.structuredContent).toMatchObject({
          status: "sent",
          kind: "status_update",
          threadId: threadA,
          urgent: false,
        });
        expect(writtenEvents).toHaveLength(2);
        expect(notifiedRecords).toHaveLength(1);

        // 4) Overlimit urgent message saves draft and returns needs_edit without persisting or sending.
        const overlimitUrgentCall = yield* rpc(credA.config.authorizationHeader, "tools/call", {
          name: USER_MESSAGE_TOOL_NAME,
          arguments: {
            kind: "urgent",
            executiveSummary: words(24, "tooLong"),
            problem: "Payment settlement queue stopped draining after certificate rotation.",
            why: "Live merchant payouts will stall within twenty minutes.",
            suggestedSolution: "Reload the worker TLS bundle and restart the settlement workers.",
            details: "Observed HTTP 495 errors from settlement gateway starting 11:02 UTC.",
          },
        });
        expect(overlimitUrgentCall.result?.isError).toBe(false);
        expect(overlimitUrgentCall.result?.structuredContent).toMatchObject({
          status: "needs_edit",
          acceptedFields: ["problem", "why", "suggestedSolution", "details"],
        });
        const draftMessageId = String(
          overlimitUrgentCall.result?.structuredContent?.draftMessageId ?? "",
        );
        expect(draftMessageId.length).toBeGreaterThan(0);
        expect(writtenEvents).toHaveLength(2);
        expect(notifiedRecords).toHaveLength(1);
        expect(yield* userMessageService.isThreadUrgent(threadA)).toBe(false);

        // 5) Cross-thread edit from threadB is refused.
        const crossThreadEdit = yield* rpc(credB.config.authorizationHeader, "tools/call", {
          name: USER_MESSAGE_EDIT_TOOL_NAME,
          arguments: {
            draftMessageId,
            executiveSummary: "Settlement queue stopped draining.",
          },
        });
        expect(crossThreadEdit.result?.isError).toBe(true);
        expect(crossThreadEdit.result?.content?.[0]?.text).toContain("another thread");

        // 6) Owning thread patches ONLY executiveSummary and auto-sends full urgent message.
        const editCall = yield* rpc(credA.config.authorizationHeader, "tools/call", {
          name: USER_MESSAGE_EDIT_TOOL_NAME,
          arguments: {
            draftMessageId,
            executiveSummary: "Settlement queue stopped draining.",
          },
        });
        expect(editCall.result?.isError).toBe(false);
        expect(editCall.result?.structuredContent).toMatchObject({
          status: "sent",
          kind: "urgent",
          threadId: threadA,
          urgent: true,
        });
        expect(writtenEvents).toHaveLength(4);
        expect(notifiedRecords).toHaveLength(2);
        expect(notifiedRecords[1]?.content).toEqual({
          kind: "urgent",
          executiveSummary: "Settlement queue stopped draining.",
          problem: "Payment settlement queue stopped draining after certificate rotation.",
          why: "Live merchant payouts will stall within twenty minutes.",
          suggestedSolution: "Reload the worker TLS bundle and restart the settlement workers.",
          details: "Observed HTTP 495 errors from settlement gateway starting 11:02 UTC.",
        });
        expect(yield* userMessageService.isThreadUrgent(threadA)).toBe(true);
      }),
  );
});
