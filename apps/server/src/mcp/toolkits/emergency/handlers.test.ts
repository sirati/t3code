import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { EMERGENCY_ACK_TOOL_NAME } from "@t3tools/contracts/orchestratorMcp";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  MCP_DIRECT_TOOLS_HEADER,
  MCP_TOOL_EXPOSURE_HEADER,
} from "@t3tools/provider-core/server/mcpSession";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpRouter from "effect/http/HttpRouter";

import * as ServerEnvironment from "../../../environment/ServerEnvironment.ts";
import * as EmergencyService from "../../../orchestration-v2/EmergencyService.ts";
import { descriptorOf } from "../../../peer/PeerLinks.testkit.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpSessionRegistry from "../../McpSessionRegistry.ts";

const environmentId = EnvironmentId.make("env:emergency-mcp-test");
const environmentDescriptor = descriptorOf(environmentId, "Emergency MCP HTTP test");
const layerEnvironment = Layer.succeed(ServerEnvironment.ServerEnvironment, {
  getEnvironmentId: Effect.succeed(environmentDescriptor.environmentId),
  getDescriptor: Effect.succeed(environmentDescriptor),
});
const layerSessionRegistry = McpSessionRegistry.layer.pipe(
  Layer.provide(layerEnvironment),
  Layer.provide(NodeCrypto.layer),
);

const layerBase = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, NodeHttpServer.layerTest);

it.layer(layerBase)("Emergency MCP toolkit", (it) => {
  it.effect(
    "hides t3_emergency_ack from normal threads and outside clients, supports tool_call on an already-running owning thread, and exposes eagerly to emergency sub-agents",
    () =>
      Effect.gen(function* () {
        const owningThreadId = ThreadId.make("thread:owning");
        const workerThreadId = ThreadId.make("emergency-worker:1");
        const normalThreadId = ThreadId.make("thread:normal");
        const otherEmergencyThreadId = ThreadId.make("thread:other-emergency");

        const activeEmergencies = new Map<
          string,
          { readonly knownThreads: Set<ThreadId>; acknowledged: boolean }
        >();
        const ackedCalls: Array<{
          readonly emergencyId: string;
          readonly acknowledgedBy: string | null;
          readonly note?: string | undefined;
        }> = [];

        const fakeEmergencyService = EmergencyService.EmergencyService.of({
          trigger: (threadId, input) =>
            Effect.gen(function* () {
              const nowIso = DateTime.formatIso(yield* DateTime.now);
              activeEmergencies.set(input.emergencyId, {
                knownThreads: new Set([threadId]),
                acknowledged: false,
              });
              return {
                emergencyId: input.emergencyId,
                threadId,
                source: input.source,
                reason: input.reason,
                state: "awaiting_ack" as const,
                tier: "owning_thread" as const,
                activeWorkerThreadId: null,
                activeModelSelection: null,
                acknowledgedAt: null,
                acknowledgedBy: null,
                ackNote: null,
                attempts: [],
                createdAt: nowIso,
                updatedAt: nowIso,
                error: null,
              };
            }),
          getStatus: (emergencyId) =>
            Effect.gen(function* () {
              const entry = activeEmergencies.get(emergencyId);
              if (entry === undefined) {
                return yield* new EmergencyService.EmergencyNotFoundError({ emergencyId });
              }
              const nowIso = DateTime.formatIso(yield* DateTime.now);
              const firstThread = [...entry.knownThreads][0] ?? owningThreadId;
              return {
                emergencyId,
                threadId: firstThread,
                source: "gpu-switch",
                reason: "alert",
                state: entry.acknowledged ? ("acknowledged" as const) : ("awaiting_ack" as const),
                tier: "owning_thread" as const,
                activeWorkerThreadId: null,
                activeModelSelection: null,
                acknowledgedAt: entry.acknowledged ? nowIso : null,
                acknowledgedBy: null,
                ackNote: null,
                attempts: [],
                createdAt: nowIso,
                updatedAt: nowIso,
                error: null,
              };
            }),
          hasActiveEmergencyForThread: (threadId) =>
            Effect.sync(() => {
              for (const entry of activeEmergencies.values()) {
                if (!entry.acknowledged && entry.knownThreads.has(threadId)) {
                  return true;
                }
              }
              return false;
            }),
          acknowledge: (emergencyId, input) =>
            Effect.gen(function* () {
              const entry = activeEmergencies.get(emergencyId);
              if (entry === undefined) {
                return yield* new EmergencyService.EmergencyNotFoundError({ emergencyId });
              }
              if (
                input.callerThreadId !== undefined &&
                !entry.knownThreads.has(input.callerThreadId)
              ) {
                return yield* new EmergencyService.EmergencyForbiddenError({
                  emergencyId,
                  threadId: input.callerThreadId,
                });
              }
              entry.acknowledged = true;
              const acknowledgedAt = DateTime.formatIso(yield* DateTime.now);
              const acknowledgedBy = input.acknowledgedBy ?? input.callerThreadId ?? null;
              ackedCalls.push({ emergencyId, acknowledgedBy, note: input.note });
              return {
                emergencyId,
                acknowledged: true as const,
                state: "acknowledged" as const,
                acknowledgedAt,
                acknowledgedBy,
              };
            }),
        });

        const registryContext = yield* Layer.build(layerSessionRegistry);
        const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
        const owningCred = yield* registry.issue({
          threadId: owningThreadId,
          providerInstanceId: ProviderInstanceId.make("antigravity"),
        });
        const workerCred = yield* registry.issue({
          threadId: workerThreadId,
          providerInstanceId: ProviderInstanceId.make("codex"),
        });
        const normalCred = yield* registry.issue({
          threadId: normalThreadId,
          providerInstanceId: ProviderInstanceId.make("codex"),
        });
        const otherCred = yield* registry.issue({
          threadId: otherEmergencyThreadId,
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
          Layer.mergeAll(McpHttpServer.layerEmergencyAckToolkit, McpHttpServer.layerToolSearch),
        ).pipe(
          Layer.provide(Layer.succeedContext(settingsContext)),
          Layer.provide(Layer.succeed(EmergencyService.EmergencyService, fakeEmergencyService)),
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
        const openSession = (authorization: string, extraHeaders: Record<string, string> = {}) =>
          Effect.gen(function* () {
            const baseHeaders = {
              accept: "application/json, text/event-stream",
              authorization,
              ...extraHeaders,
            };
            const initialize = yield* httpClient.post("/mcp", {
              headers: baseHeaders,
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
            const sessionId = initialize.headers["mcp-session-id"]!;
            let nextId = 2;
            const request = (
              method: string,
              params: object,
              callHeaders: Record<string, string> = {},
            ) =>
              Effect.gen(function* () {
                const id = nextId++;
                const response = yield* httpClient.post("/mcp", {
                  headers: {
                    ...baseHeaders,
                    ...callHeaders,
                    "mcp-session-id": sessionId,
                    "mcp-protocol-version": "2025-06-18",
                  },
                  body: HttpBody.text(
                    JSON.stringify({ jsonrpc: "2.0", id, method, params }),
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
                return messages.find((message) => message.id === id) as {
                  readonly result?: {
                    readonly isError?: boolean;
                    readonly structuredContent?: Record<string, unknown>;
                    readonly tools?: ReadonlyArray<{ readonly name: string }>;
                  };
                  readonly error?: { readonly message?: string };
                };
              });
            return { request };
          });

        // 1. Normal thread and outside client never see or call t3_emergency_ack.
        const normalSession = yield* openSession(normalCred.config.authorizationHeader);
        const normalList = yield* normalSession.request("tools/list", {});
        expect((normalList.result?.tools ?? []).map((t) => t.name)).not.toContain(
          EMERGENCY_ACK_TOOL_NAME,
        );
        const normalCall = yield* normalSession.request("tools/call", {
          name: EMERGENCY_ACK_TOOL_NAME,
          arguments: { emergencyId: "emg-1" },
        });
        expect(normalCall.error !== undefined || normalCall.result?.isError === true).toBe(true);

        const outsideSession = yield* openSession("Bearer outside-token");
        const outsideList = yield* outsideSession.request("tools/list", {});
        expect((outsideList.result?.tools ?? []).map((t) => t.name)).not.toContain(
          EMERGENCY_ACK_TOOL_NAME,
        );

        // 2. Already-running Tier 1 owning thread opens its MCP session BEFORE any emergency arrives.
        const owningSession = yield* openSession(owningCred.config.authorizationHeader, {
          [MCP_TOOL_EXPOSURE_HEADER]: "deferred-proxy",
        });
        const beforeList = yield* owningSession.request("tools/list", {});
        expect((beforeList.result?.tools ?? []).map((t) => t.name)).not.toContain(
          EMERGENCY_ACK_TOOL_NAME,
        );
        const beforeToolCall = yield* owningSession.request("tools/call", {
          name: "tool_call",
          arguments: { name: EMERGENCY_ACK_TOOL_NAME, arguments: { emergencyId: "emg-1" } },
        });
        expect(beforeToolCall.error !== undefined || beforeToolCall.result?.isError === true).toBe(
          true,
        );

        // Now an emergency becomes active on the already-running owning thread!
        activeEmergencies.set("emg-1", {
          knownThreads: new Set([owningThreadId]),
          acknowledged: false,
        });

        // Calling via tool_call on the SAME pre-existing MCP session succeeds immediately.
        const viaToolCall = yield* owningSession.request("tools/call", {
          name: "tool_call",
          arguments: {
            name: EMERGENCY_ACK_TOOL_NAME,
            arguments: { emergencyId: "emg-1", note: "Investigating alert" },
          },
        });
        expect(viaToolCall.error).toBeUndefined();
        expect(viaToolCall.result?.isError).not.toBe(true);
        expect(viaToolCall.result?.structuredContent).toMatchObject({
          emergencyId: "emg-1",
          acknowledged: true,
          state: "acknowledged",
        });
        expect(ackedCalls).toEqual([
          { emergencyId: "emg-1", acknowledgedBy: owningThreadId, note: "Investigating alert" },
        ]);

        // After acknowledgment, t3_emergency_ack disappears from tools/list again.
        const afterAckList = yield* owningSession.request("tools/list", {});
        expect((afterAckList.result?.tools ?? []).map((t) => t.name)).not.toContain(
          EMERGENCY_ACK_TOOL_NAME,
        );

        // 3. Also prove direct tools/call works on an already-running owning thread.
        activeEmergencies.set("emg-direct", {
          knownThreads: new Set([owningThreadId]),
          acknowledged: false,
        });
        const directCall = yield* owningSession.request("tools/call", {
          name: EMERGENCY_ACK_TOOL_NAME,
          arguments: { emergencyId: "emg-direct" },
        });
        expect(directCall.error).toBeUndefined();
        expect(directCall.result?.structuredContent).toMatchObject({
          emergencyId: "emg-direct",
          acknowledged: true,
          state: "acknowledged",
        });

        // 4. Freshly spawned Tier 2/3 emergency sub-agent sees t3_emergency_ack eagerly in tools/list
        // even under deferred-proxy (Antigravity) and direct-only (Codex) exposure headers.
        activeEmergencies.set("emg-2", {
          knownThreads: new Set([owningThreadId, workerThreadId]),
          acknowledged: false,
        });
        activeEmergencies.set("emg-other", {
          knownThreads: new Set([otherEmergencyThreadId]),
          acknowledged: false,
        });

        const workerDeferredSession = yield* openSession(workerCred.config.authorizationHeader, {
          [MCP_TOOL_EXPOSURE_HEADER]: "deferred-proxy",
        });
        const workerDeferredList = yield* workerDeferredSession.request("tools/list", {});
        expect((workerDeferredList.result?.tools ?? []).map((t) => t.name)).toContain(
          EMERGENCY_ACK_TOOL_NAME,
        );

        const workerDirectSession = yield* openSession(workerCred.config.authorizationHeader, {
          [MCP_DIRECT_TOOLS_HEADER]: "1",
        });
        const workerDirectList = yield* workerDirectSession.request("tools/list", {});
        expect((workerDirectList.result?.tools ?? []).map((t) => t.name)).toContain(
          EMERGENCY_ACK_TOOL_NAME,
        );

        // Cross-thread isolation: another active emergency thread cannot ack emg-2.
        const otherSession = yield* openSession(otherCred.config.authorizationHeader);
        const crossThreadAck = yield* otherSession.request("tools/call", {
          name: EMERGENCY_ACK_TOOL_NAME,
          arguments: { emergencyId: "emg-2" },
        });
        expect(crossThreadAck.result?.isError).toBe(true);
        expect(activeEmergencies.get("emg-2")?.acknowledged).toBe(false);

        // Worker thread acknowledges emg-2 directly.
        const workerAck = yield* workerDeferredSession.request("tools/call", {
          name: EMERGENCY_ACK_TOOL_NAME,
          arguments: { emergencyId: "emg-2", note: "Tier 2 took over" },
        });
        expect(workerAck.error).toBeUndefined();
        expect(workerAck.result?.isError).not.toBe(true);
        expect(workerAck.result?.structuredContent).toMatchObject({
          emergencyId: "emg-2",
          acknowledged: true,
          state: "acknowledged",
        });
        expect(ackedCalls.at(-1)).toEqual({
          emergencyId: "emg-2",
          acknowledgedBy: workerThreadId,
          note: "Tier 2 took over",
        });
      }),
  );
});
