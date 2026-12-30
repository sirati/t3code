import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  SELF_FORK_PENDING_MESSAGE,
  SELF_FORK_TOOL_NAME,
  SelfForkRequestId,
} from "@t3tools/contracts/selfFork";
import { ACP_SESSION_MODE_OPTION_ID } from "@t3tools/provider-acp/server/sessionConfig";
import { MCP_TOOL_EXPOSURE_HEADER } from "@t3tools/provider-core/server/mcpSession";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpRouter from "effect/http/HttpRouter";

import * as ServerEnvironment from "../../../environment/ServerEnvironment.ts";
import * as SelfForkService from "../../../orchestration-v2/SelfForkService.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import { descriptorOf } from "../../../peer/PeerLinks.testkit.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpSessionRegistry from "../../McpSessionRegistry.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";
import * as SelfForkHandlers from "./handlers.ts";
import { SelfForkToolkit } from "./tools.ts";

const TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX = "t3-verifier:";

const environmentId = EnvironmentId.make("env:self-fork-mcp-test");
const environmentDescriptor = descriptorOf(environmentId, "SelfFork MCP HTTP test");
const layerEnvironment = Layer.succeed(ServerEnvironment.ServerEnvironment, {
  getEnvironmentId: Effect.succeed(environmentDescriptor.environmentId),
  getDescriptor: Effect.succeed(environmentDescriptor),
});
const layerSessionRegistry = McpSessionRegistry.layer.pipe(
  Layer.provide(layerEnvironment),
  Layer.provide(NodeCrypto.layer),
);

const layerBase = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, NodeHttpServer.layerTest);

it.layer(layerBase)("SelfFork MCP toolkit", (it) => {
  it.effect(
    "hides t3_thread_fork_self from outside clients, enforces thread/mode guards, and forwards valid calls to SelfForkService",
    () =>
      Effect.gen(function* () {
        const normalThreadId = ThreadId.make("thread:normal-self-fork");
        const planThreadId = ThreadId.make("thread:plan-self-fork");
        const autoThreadId = ThreadId.make("thread:auto-self-fork");
        const sideChatThreadId = ThreadId.make("thread:side-chat-self-fork");
        const verifierThreadId = ThreadId.make(
          `${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}parent:run:1`,
        );

        const shells = new Map<ThreadId, OrchestrationV2ThreadShell>([
          [normalThreadId, McpToolAccessTestkit.liveThreadShell(normalThreadId)],
          [
            planThreadId,
            McpToolAccessTestkit.liveThreadShell(planThreadId, {
              runtimeMode: "full-access",
              interactionMode: "plan",
            }),
          ],
          [
            autoThreadId,
            McpToolAccessTestkit.liveThreadShell(autoThreadId, {
              runtimeMode: "auto",
              interactionMode: "default",
            }),
          ],
          [
            sideChatThreadId,
            {
              ...McpToolAccessTestkit.liveThreadShell(sideChatThreadId),
              lineage: {
                rootThreadId: normalThreadId,
                parentThreadId: normalThreadId,
                relationshipToParent: "fork",
                sideChat: true,
              },
            },
          ],
          [verifierThreadId, McpToolAccessTestkit.liveThreadShell(verifierThreadId)],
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

        const recordedRequests: Array<SelfForkService.SelfForkRequestInput> = [];

        const fakeSelfForkService = SelfForkService.SelfForkService.of({
          start: () => Effect.void,
          handleEvent: () => Effect.void,
          hasPendingSelfFork: () => Effect.succeed(false),
          getPendingSelfForks: () => Effect.succeed([]),
          requestSelfFork: (input) =>
            Effect.sync(() => {
              recordedRequests.push(input);
              const requestId = SelfForkRequestId.make(`self-fork:${recordedRequests.length}`);
              if (input.mode === "immediate_from_last_completed") {
                const targetThreadId = ThreadId.make(requestId);
                const title = input.title ?? "Immediate Branch";
                const link = input.formatLink?.(targetThreadId, title);
                return {
                  status: "forked" as const,
                  forkRequestId: requestId,
                  sourceThreadId: input.sourceThreadId,
                  sourceRunId: RunId.make("run:prev-1"),
                  targetThreadId,
                  targetRunId: RunId.make("run:child-1"),
                  title,
                  ...(link === undefined ? {} : { link }),
                  message: `Forked thread into ${link ?? targetThreadId} and started the branch.`,
                };
              }
              return {
                status: "pending_turn_end" as const,
                forkRequestId: requestId,
                sourceThreadId: input.sourceThreadId,
                sourceRunId: input.activeRunId ?? RunId.make("run:mcp-test"),
                pendingCount: 1,
                autoResumeParent: input.autoResumeParent ?? true,
                message: SELF_FORK_PENDING_MESSAGE,
              };
            }),
        });

        const registryContext = yield* Layer.build(layerSessionRegistry);
        const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
        const issue = (threadId: ThreadId) =>
          registry.issue({
            threadId,
            providerInstanceId: ProviderInstanceId.make("codex"),
          });

        const normalCred = yield* issue(normalThreadId);
        const planCred = yield* issue(planThreadId);
        const autoCred = yield* issue(autoThreadId);
        const sideChatCred = yield* issue(sideChatThreadId);
        const verifierCred = yield* issue(verifierThreadId);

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
            McpHttpServer.toolkitRegistration(SelfForkToolkit, SelfForkHandlers.layer),
            McpHttpServer.layerToolSearch,
          ),
        ).pipe(
          Layer.provide(Layer.succeedContext(settingsContext)),
          Layer.provide(customThreadsLayer),
          Layer.provide(Layer.succeed(SelfForkService.SelfForkService, fakeSelfForkService)),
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
                readonly tools?: ReadonlyArray<{ readonly name: string }>;
              };
              readonly error?: { readonly message?: string };
            };
          });

        // 1) Outside client never sees t3_thread_fork_self and is refused if it calls it directly.
        const outsideList = yield* rpc("Bearer outside-token", "tools/list", {});
        expect((outsideList.result?.tools ?? []).map((t) => t.name)).not.toContain(
          SELF_FORK_TOOL_NAME,
        );
        const outsideCall = yield* rpc("Bearer outside-token", "tools/call", {
          name: SELF_FORK_TOOL_NAME,
          arguments: { forkPrompt: "Attempt from outside" },
        });
        expect(outsideCall.error !== undefined || outsideCall.result?.isError === true).toBe(true);

        // 2) Normal thread sees t3_thread_fork_self in tools/list and via tool_search in deferred-proxy.
        const normalList = yield* rpc(normalCred.config.authorizationHeader, "tools/list", {});
        expect((normalList.result?.tools ?? []).map((t) => t.name)).toContain(SELF_FORK_TOOL_NAME);

        const searchDeferred = yield* rpc(
          normalCred.config.authorizationHeader,
          "tools/call",
          { name: "tool_search", arguments: { query: "fork self" } },
          { [MCP_TOOL_EXPOSURE_HEADER]: "deferred-proxy" },
        );
        expect(searchDeferred.result?.isError).toBe(false);
        const foundTools =
          (searchDeferred.result?.structuredContent?.tools as
            | ReadonlyArray<{ readonly name: string }>
            | undefined) ?? [];
        expect(foundTools.map((t) => t.name)).toContain(SELF_FORK_TOOL_NAME);

        // 3) Side chat is refused.
        const sideChatCall = yield* rpc(sideChatCred.config.authorizationHeader, "tools/call", {
          name: SELF_FORK_TOOL_NAME,
          arguments: { forkPrompt: "Fork from side chat" },
        });
        expect(sideChatCall.result?.isError).toBe(true);
        expect(sideChatCall.result?.content?.[0]?.text).toContain("Side chats");

        // 4) Verifier fork is refused.
        const verifierCall = yield* rpc(verifierCred.config.authorizationHeader, "tools/call", {
          name: SELF_FORK_TOOL_NAME,
          arguments: { forkPrompt: "Fork from verifier" },
        });
        expect(verifierCall.result?.isError).toBe(true);
        expect(verifierCall.result?.content?.[0]?.text).toContain("verifier");

        // 5) Plan-mode caller cannot escalate interactionMode to default.
        const escalationCall = yield* rpc(planCred.config.authorizationHeader, "tools/call", {
          name: SELF_FORK_TOOL_NAME,
          arguments: { forkPrompt: "Try escalating", interactionMode: "default" },
        });
        expect(escalationCall.result?.isError).toBe(true);

        // 6) Non-full-access caller cannot pick an agent session mode option in modelSelection.
        const optionEscalationCall = yield* rpc(autoCred.config.authorizationHeader, "tools/call", {
          name: SELF_FORK_TOOL_NAME,
          arguments: {
            forkPrompt: "Try bypassing runtime mode",
            modelSelection: {
              instanceId: "codex",
              model: "gpt-5",
              options: [{ id: ACP_SESSION_MODE_OPTION_ID, value: "yolo" }],
            },
          },
        });
        expect(optionEscalationCall.result?.isError).toBe(true);
        expect(recordedRequests).toHaveLength(0);

        // 7) Normal thread calling default after_turn succeeds with exact pending message.
        const pendingCall = yield* rpc(normalCred.config.authorizationHeader, "tools/call", {
          name: SELF_FORK_TOOL_NAME,
          arguments: {
            forkPrompt: "Explore alternative design",
            parentContinuePrompt: "Continue primary design.",
            title: "Alt Design",
            clientRequestId: "self-fork-req-1",
          },
        });
        expect(pendingCall.result?.isError).toBe(false);
        expect(pendingCall.result?.structuredContent).toMatchObject({
          status: "pending_turn_end",
          sourceThreadId: normalThreadId,
          pendingCount: 1,
          autoResumeParent: true,
          message: SELF_FORK_PENDING_MESSAGE,
        });
        expect(recordedRequests).toHaveLength(1);
        expect(recordedRequests[0]?.sourceThreadId).toBe(normalThreadId);
        expect(recordedRequests[0]?.forkPrompt).toBe("Explore alternative design");
        expect(recordedRequests[0]?.parentContinuePrompt).toBe("Continue primary design.");
        expect(recordedRequests[0]?.title).toBe("Alt Design");
        expect(recordedRequests[0]?.clientRequestId).toBe("self-fork-req-1");

        // 8) Normal thread calling immediate_from_last_completed receives targetThreadId and t3-thread link.
        const immediateCall = yield* rpc(normalCred.config.authorizationHeader, "tools/call", {
          name: SELF_FORK_TOOL_NAME,
          arguments: {
            forkPrompt: "Run quick side branch",
            title: "Quick Branch",
            mode: "immediate_from_last_completed",
          },
        });
        expect(immediateCall.result?.isError).toBe(false);
        expect(immediateCall.result?.structuredContent).toMatchObject({
          status: "forked",
          sourceThreadId: normalThreadId,
          title: "Quick Branch",
        });
        expect(String(immediateCall.result?.structuredContent?.link ?? "")).toContain(
          `t3-thread://v2/${environmentId}/`,
        );
      }),
  );
});
