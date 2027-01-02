import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, PlanId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  MCP_DIRECT_TOOLS_HEADER,
  MCP_TOOL_EXPOSURE_HEADER,
} from "@t3tools/provider-core/server/mcpSession";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpRouter from "effect/http/HttpRouter";

import {
  TURN_COMPLETION_VERIFIER_DONE_TOOL,
  TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL,
  TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL,
  TURN_COMPLETION_VERIFIER_TOOL_NAMES,
} from "../../../../../../packages/contracts/src/turnCompletionVerifier.ts";
import * as ServerEnvironment from "../../../environment/ServerEnvironment.ts";
import * as TurnCompletionVerifierService from "../../../orchestration-v2/TurnCompletionVerifierService.ts";
import { descriptorOf } from "../../../peer/PeerLinks.testkit.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpSessionRegistry from "../../McpSessionRegistry.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";

const environmentId = EnvironmentId.make("env:verifier-mcp-test");
const environmentDescriptor = descriptorOf(environmentId, "Verifier MCP HTTP test");
const layerEnvironment = Layer.succeed(ServerEnvironment.ServerEnvironment, {
  getEnvironmentId: Effect.succeed(environmentDescriptor.environmentId),
  getDescriptor: Effect.succeed(environmentDescriptor),
});
const layerSessionRegistry = McpSessionRegistry.layer.pipe(
  Layer.provide(layerEnvironment),
  Layer.provide(NodeCrypto.layer),
);

const layerBase = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, NodeHttpServer.layerTest);

it.layer(layerBase)("TurnCompletionVerifier MCP toolkit", (it) => {
  it.effect(
    "hides verifier tools from normal threads and outside clients, and exposes them eagerly to verifier forks",
    () =>
      Effect.gen(function* () {
        const parentThreadId = ThreadId.make("thread:parent");
        const verifierThreadId = ThreadId.make("t3-verifier:thread:parent:run:1");
        const normalThreadId = ThreadId.make("thread:normal");
        const parentRunId = RunId.make("run:1");

        let taskListUpdated = false;
        let doneCalled = false;
        let parentMessageSent: string | undefined;

        const fakeVerifierService = TurnCompletionVerifierService.TurnCompletionVerifierService.of({
          start: () => Effect.void,
          handleEvent: () => Effect.void,
          isVerifierThread: (threadId) => Effect.succeed(threadId === verifierThreadId),
          getVerifierSession: (threadId) =>
            Effect.succeed(
              threadId === verifierThreadId
                ? {
                    verifierThreadId,
                    parentThreadId,
                    parentRunId,
                    pinnedAccount: "auth-1",
                    taskListUpdated,
                    parentMessaged: parentMessageSent !== undefined,
                    followUpCount: 0,
                    outcome: "active" as const,
                  }
                : undefined,
            ),
          markDone: () =>
            Effect.sync(() => {
              doneCalled = true;
              return {
                status: "done" as const,
                parentThreadId,
                verifierThreadId,
              };
            }),
          updateParentTaskList: (input) =>
            Effect.sync(() => {
              taskListUpdated = true;
              return {
                status: "updated" as const,
                parentThreadId,
                planId: PlanId.make("plan:parent-1"),
                stepCount: input.steps.length,
              };
            }),
          messageParent: (input) =>
            Effect.suspend(() => {
              if (!taskListUpdated) {
                return Effect.fail(
                  new OrchestratorMcpFailure({
                    code: "invalid_request",
                    message: `Call ${TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL} first.`,
                  }),
                );
              }
              parentMessageSent = input.message;
              return Effect.succeed({
                status: "sent" as const,
                parentThreadId,
                parentRunId: RunId.make("run:parent-2"),
              });
            }),
        });

        const registryContext = yield* Layer.build(layerSessionRegistry);
        const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
        const verifierCred = yield* registry.issue({
          threadId: verifierThreadId,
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
            McpHttpServer.layerTurnCompletionVerifierToolkit,
            McpHttpServer.layerToolSearch,
          ),
        ).pipe(
          Layer.provide(Layer.succeedContext(settingsContext)),
          Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
          Layer.provide(
            Layer.succeed(
              TurnCompletionVerifierService.TurnCompletionVerifierService,
              fakeVerifierService,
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

        // Normal thread sees zero verifier tools and cannot call them.
        const normalList = yield* rpc(normalCred.config.authorizationHeader, "tools/list", {});
        const normalNames = (normalList.result?.tools ?? []).map((tool) => tool.name);
        for (const name of TURN_COMPLETION_VERIFIER_TOOL_NAMES) {
          expect(normalNames).not.toContain(name);
        }
        const normalDeniedCall = yield* rpc(normalCred.config.authorizationHeader, "tools/call", {
          name: TURN_COMPLETION_VERIFIER_DONE_TOOL,
          arguments: {},
        });
        expect(
          normalDeniedCall.error !== undefined || normalDeniedCall.result?.isError === true,
        ).toBe(true);

        // Outside client sees zero verifier tools.
        const outsideList = yield* rpc("Bearer outside-token", "tools/list", {});
        const outsideNames = (outsideList.result?.tools ?? []).map((tool) => tool.name);
        for (const name of TURN_COMPLETION_VERIFIER_TOOL_NAMES) {
          expect(outsideNames).not.toContain(name);
        }

        // Verifier fork sees all 3 tools eagerly even under deferred-proxy (Antigravity) & direct-only (Codex).
        const verifierDeferredList = yield* rpc(
          verifierCred.config.authorizationHeader,
          "tools/list",
          {},
          { [MCP_TOOL_EXPOSURE_HEADER]: "deferred-proxy" },
        );
        const verifierDeferredNames = (verifierDeferredList.result?.tools ?? []).map(
          (tool) => tool.name,
        );
        for (const name of TURN_COMPLETION_VERIFIER_TOOL_NAMES) {
          expect(verifierDeferredNames).toContain(name);
        }

        const verifierDirectList = yield* rpc(
          verifierCred.config.authorizationHeader,
          "tools/list",
          {},
          { [MCP_DIRECT_TOOLS_HEADER]: "1" },
        );
        const verifierDirectNames = (verifierDirectList.result?.tools ?? []).map(
          (tool) => tool.name,
        );
        for (const name of TURN_COMPLETION_VERIFIER_TOOL_NAMES) {
          expect(verifierDirectNames).toContain(name);
        }

        // Calling message_parent before update_task_list returns a tool error.
        const earlyCall = yield* rpc(verifierCred.config.authorizationHeader, "tools/call", {
          name: TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL,
          arguments: { message: "Still missing tests." },
        });
        expect(earlyCall.result?.isError).toBe(true);

        // Updating task list then messaging parent succeeds.
        const updateCall = yield* rpc(verifierCred.config.authorizationHeader, "tools/call", {
          name: TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL,
          arguments: {
            steps: [{ text: "Run vitest", status: "pending" }],
          },
        });
        expect(updateCall.result?.isError).toBe(false);

        const messageCall = yield* rpc(verifierCred.config.authorizationHeader, "tools/call", {
          name: TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL,
          arguments: { message: "Tests were not executed before ending turn." },
        });
        expect(messageCall.result?.isError).toBe(false);
        expect(parentMessageSent).toBe("Tests were not executed before ending turn.");

        // Done tool succeeds for verifier fork.
        const doneCall = yield* rpc(verifierCred.config.authorizationHeader, "tools/call", {
          name: TURN_COMPLETION_VERIFIER_DONE_TOOL,
          arguments: {},
        });
        expect(doneCall.result?.isError).toBe(false);
        expect(doneCalled).toBe(true);
      }),
  );
});
