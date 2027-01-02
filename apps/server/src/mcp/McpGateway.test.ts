// oxlint-disable effecttsgo/node-builtin-import -- the upstream MCP server is a plain node:http server the gateway reaches over a real socket
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as AgentScope from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as SessionKeeper from "../provider/SessionKeeper.ts";
import { assert, it } from "@effect/vitest";
import type { McpStdioTransport, ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type { McpProviderSessionConfig } from "@t3tools/provider-core/server/mcpSession";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as TestClock from "effect/testing/TestClock";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as McpSignInNotices from "./McpSignInNotices.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CommandRelay from "./CommandRelay.ts";
import * as McpClientOAuth from "./McpClientOAuth.ts";
import * as McpGateway from "./McpGateway.ts";
import * as McpGatewayHttp from "./McpGatewayHttp.ts";
import type { McpThreadInvocationScope } from "./McpInvocationContext.ts";
import * as McpSessionRegistry from "./McpSessionRegistry.ts";
import { connectStdio, makeStdioRoute } from "./StdioMcp.ts";
import { spawnNative } from "../process/launchedChild.ts";
import { agentTools } from "./resolveAgentTools.ts";

// Live clock throughout: the sign-in's expiry and the handler's refresh check must agree.

interface UpstreamHit {
  readonly path: string;
  readonly headers: NodeHttp.IncomingHttpHeaders;
  readonly body: string;
}

/**
 * An OAuth-protected MCP server: JSON for most methods, SSE for tools/call. A call to the tool
 * `slow` sends one event and holds the stream until released or the caller goes away.
 */
const mockUpstream = Effect.acquireRelease(
  Effect.promise(
    () =>
      new Promise<{
        readonly base: string;
        readonly hits: Array<UpstreamHit>;
        /** Access tokens /mcp refuses as if the upstream revoked them. */
        readonly refused: Set<string>;
        /** Resolves when a held stream's caller disconnects. */
        readonly heldClosed: Promise<void>;
        /** Resolves when a stalled call reached the upstream. */
        readonly stallArrived: Promise<void>;
        readonly releaseHeld: () => void;
        readonly close: () => void;
      }>((resolve) => {
        const hits: Array<UpstreamHit> = [];
        const refused = new Set<string>();
        let held: NodeHttp.ServerResponse | undefined;
        let markClosed: () => void = () => undefined;
        const heldClosed = new Promise<void>((done) => (markClosed = done));
        let markStalled: () => void = () => undefined;
        const stallArrived = new Promise<void>((done) => (markStalled = done));
        const server = NodeHttp.createServer((request, response) => {
          let body = "";
          request.on("data", (chunk) => (body += chunk));
          request.on("end", () => {
            const base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
            const json = (status: number, value: unknown, headers = {}) => {
              response.writeHead(status, { "content-type": "application/json", ...headers });
              response.end(JSON.stringify(value));
            };
            const path = (request.url ?? "").split("?")[0] ?? "";
            if (path.startsWith("/.well-known/oauth-protected-resource")) {
              const resource = path.slice("/.well-known/oauth-protected-resource".length) || "/mcp";
              return json(200, { resource: `${base}${resource}`, authorization_servers: [base] });
            }
            if (path === "/.well-known/oauth-authorization-server") {
              return json(200, {
                issuer: base,
                authorization_endpoint: `${base}/authorize`,
                token_endpoint: `${base}/token`,
                registration_endpoint: `${base}/register`,
              });
            }
            if (path === "/register") return json(201, { client_id: "registered" });
            if (path === "/token") {
              const form = new URLSearchParams(body);
              return form.get("grant_type") === "refresh_token"
                ? json(200, { access_token: "second", expires_in: 3600 })
                : json(200, { access_token: "first", expires_in: 3600, refresh_token: "r" });
            }
            hits.push({ path, headers: request.headers, body });
            if (path === "/moved") {
              response.writeHead(302, { location: `${base}/elsewhere` });
              return response.end();
            }
            if (path !== "/mcp") return json(404, {});
            const token = (request.headers.authorization ?? "").replace(/^Bearer /, "");
            if (refused.has(token)) {
              return json(
                401,
                { error: "invalid_token" },
                {
                  "www-authenticate": `Bearer resource_metadata="${base}/.well-known/oauth-protected-resource"`,
                },
              );
            }
            const message = JSON.parse(body) as {
              id?: number;
              method: string;
              params?: { name?: string; protocolVersion?: string };
            };
            if (message.id === undefined) {
              response.writeHead(202);
              return response.end();
            }
            const event = (value: unknown) => `event: message\ndata: ${JSON.stringify(value)}\n\n`;
            if (message.method === "tools/call" && message.params?.name === "stall") {
              // Answers nothing until the caller goes away.
              held = response;
              markStalled();
              response.on("close", () => markClosed());
              return;
            }
            if (message.method === "tools/call") {
              response.writeHead(200, { "content-type": "text/event-stream" });
              response.write(
                event({
                  jsonrpc: "2.0",
                  method: "notifications/progress",
                  params: { progress: 1 },
                }),
              );
              if (message.params?.name === "slow") {
                held = response;
                response.on("close", () => markClosed());
                return;
              }
              response.end(
                event({
                  jsonrpc: "2.0",
                  id: message.id,
                  result: { content: [{ type: "text", text: "done" }] },
                }),
              );
              return;
            }
            if (message.method === "tools/list") {
              return json(200, {
                jsonrpc: "2.0",
                id: message.id,
                result: {
                  tools: [
                    {
                      name: "echo",
                      description: "Echo the given text back.",
                      inputSchema: { type: "object", properties: { text: { type: "string" } } },
                    },
                  ],
                },
              });
            }
            return json(
              200,
              {
                jsonrpc: "2.0",
                id: message.id,
                result: {
                  protocolVersion: message.params?.protocolVersion ?? "2025-06-18",
                  capabilities: { tools: {} },
                  serverInfo: { name: "mock-logs", version: "1.0.0" },
                },
              },
              { "mcp-session-id": "upstream-session", "set-cookie": "upstream=1" },
            );
          });
        });
        server.listen(0, "127.0.0.1", () =>
          resolve({
            base: `http://127.0.0.1:${(server.address() as { port: number }).port}`,
            hits,
            refused,
            heldClosed,
            stallArrived,
            releaseHeld: () => held?.end(),
            close: () => {
              held?.destroy();
              server.close();
            },
          }),
        );
      }),
  ),
  (server) => Effect.sync(server.close),
);

const threadA = ThreadId.make("thread-a");
const threadB = ThreadId.make("thread-b");
const threadAntigravity = ThreadId.make("thread-antigravity");
const claude = ProviderInstanceId.make("claudeAgent");
const antigravity = ProviderInstanceId.make("antigravity");

const scopeOf = (
  threadId: ThreadId,
  providerSessionId: string,
  providerInstanceId = claude,
): McpThreadInvocationScope => ({
  environmentId: EnvironmentId.make("environment:gateway-test"),
  requestNamespace: providerSessionId,
  thread: { threadId, providerSessionId, providerInstanceId },
  client: undefined,
  capabilities: new Set(),
  issuedAt: 0,
});

/** Session bearers as the registry would resolve them. */
const sessions = new Map<string, McpThreadInvocationScope>([
  ["session-a", scopeOf(threadA, "credential-a")],
  ["session-b", scopeOf(threadB, "credential-b")],
  ["session-antigravity", scopeOf(threadAntigravity, "credential-antigravity", antigravity)],
  // Still resolves, but thread A has since been given credential-a.
  ["session-a-old", scopeOf(threadA, "credential-a-old")],
]);

const registry = Layer.succeed(
  McpSessionRegistry.McpSessionRegistry,
  McpSessionRegistry.McpSessionRegistry.of({
    issue: () => Effect.die("unused"),
    resolve: (token) => Effect.succeed(sessions.get(token)),
    touch: () => Effect.void,
    revokeProviderSession: () => Effect.void,
    revokeThread: () => Effect.void,
    revokeAll: Effect.void,
  }),
);

const makeShared = () => {
  const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
  const layerStores = Layer.mergeAll(
    layerDatabase,
    EventStore.layer.pipe(Layer.provide(layerDatabase)),
    ProjectionStore.layer.pipe(Layer.provide(layerDatabase), Layer.provide(NodeCrypto.layer)),
  );
  const layerEventSink = EventSink.layer.pipe(Layer.provideMerge(layerStores));
  return Layer.mergeAll(
    McpGateway.layer.pipe(
      Layer.provideMerge(McpClientOAuth.layer),
      Layer.provide(ServerSecretStore.layer),
      Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-gateway-test-" })),
      Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer)),
    ),
    layerEventSink,
    IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
  );
};

const seedThreads = Effect.gen(function* () {
  const sink = yield* EventSink.EventSinkV2;
  const now = yield* DateTime.now;
  const projectId = ProjectId.make("project:gateway-test");
  const modelSelection = { instanceId: claude, model: "claude-test" };
  const threadCreated = (threadId: ThreadId, providerInstanceId = claude) => ({
    id: EventId.make(`event:create:${threadId}`),
    type: "thread.created" as const,
    threadId,
    occurredAt: now,
    payload: {
      id: threadId,
      projectId,
      title: threadId,
      providerInstanceId,
      modelSelection: { ...modelSelection, instanceId: providerInstanceId },
      runtimeMode: "full-access" as const,
      interactionMode: "default" as const,
      branch: null,
      worktreePath: null,
      createdBy: "user" as const,
      creationSource: "web" as const,
      activeProviderThreadId: null,
      lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
  });
  yield* sink.write({
    commandId: CommandId.make("command:seed:gateway-threads"),
    events: [
      threadCreated(threadA),
      threadCreated(threadB),
      threadCreated(threadAntigravity, antigravity),
      {
        id: EventId.make("event:run:thread-a"),
        type: "run.updated",
        threadId: threadA,
        runId: RunId.make("run-a"),
        providerInstanceId: claude,
        driver: ProviderDriverKind.make("claudeAgent"),
        occurredAt: now,
        payload: {
          id: RunId.make("run-a"),
          threadId: threadA,
          ordinal: 1,
          providerInstanceId: claude,
          modelSelection,
          providerThreadId: ProviderThreadId.make("provider-thread-a"),
          userMessageId: MessageId.make("message:thread-a"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "running",
          requestedAt: now,
          startedAt: now,
          completedAt: null,
          checkpointId: null,
          contextHandoffId: null,
        },
      },
    ],
  });
});

/** The relay as settings currently configure it: these servers. */
const handlerFor = (
  services: Context.Context<
    | McpGateway.McpGateway
    | McpClientOAuth.McpClientOAuth
    | ProjectionStore.ProjectionStoreV2
    | EventSink.EventSinkV2
    | IdAllocator.IdAllocatorV2
  >,
  options: { readonly servers: ReadonlyArray<ResolvedMcpServer> },
) =>
  Effect.acquireRelease(
    Effect.sync(() => {
      const layerServices = Layer.succeedContext(services);
      return HttpRouter.toWebHandler(
        McpGatewayHttp.layer.pipe(
          Layer.provide(layerServices),
          Layer.provide(registry),
          Layer.provide(McpSignInNotices.layer.pipe(Layer.provide(layerServices))),
          Layer.provide(
            ServerSettings.ServerSettingsService.layerTest({
              mcpServers: Object.fromEntries(
                options.servers.map((server) => [
                  server.name,
                  { enabled: true, transport: server.transport },
                ]),
              ),
            }),
          ),
        ),
        { disableLogger: true },
      );
    }),
    ({ dispose }) => Effect.promise(dispose),
  );

const rpc = (method: string, id = 1, params: object = {}) =>
  JSON.stringify({ jsonrpc: "2.0", id, method, params });

const signIn = Effect.fn("signIn")(function* (server: ResolvedMcpServer) {
  const oauth = yield* McpClientOAuth.McpClientOAuth;
  const approved = new URL((yield* oauth.start(server)).authorizationUrl);
  const callback = new URL(approved.searchParams.get("redirect_uri")!);
  callback.searchParams.set("code", "c");
  callback.searchParams.set("state", approved.searchParams.get("state")!);
  yield* oauth.complete(server, callback.toString());
});

const setup = Effect.gen(function* () {
  const upstream = yield* mockUpstream;
  const services = yield* Layer.build(makeShared());
  yield* seedThreads.pipe(Effect.provide(services));
  const logs: ResolvedMcpServer = {
    name: "logs",
    transport: {
      type: "http",
      url: `${upstream.base}/mcp`,
      headers: [{ name: "X-Team", value: "core", sensitive: false }],
      oauth: { clientId: "registered", clientSecret: { value: "client-secret", sensitive: true } },
    },
  };
  const unsigned: ResolvedMcpServer = {
    name: "docs",
    transport: { type: "http", url: `${upstream.base}/mcp`, headers: [] },
  };
  const local: ResolvedMcpServer = {
    name: "files",
    transport: { type: "stdio", command: "files-mcp", args: [], env: [] },
  };
  yield* signIn(logs).pipe(Effect.provide(services));
  const gateway = Context.get(services, McpGateway.McpGateway);
  const servers = [unsigned, local, logs];
  const route = (enabled = true) =>
    gateway.route({
      enabled,
      providerInstanceId: claude,
      threadId: threadA,
      credentialId: "credential-a",
      endpoint: "http://127.0.0.1:3773/mcp",
      authorizationHeader: "Bearer session-a",
      tools: agentTools(servers, []),
    });
  return { upstream, services, gateway, route, logs, servers };
});

const call = (
  handler: (request: Request) => Promise<Response>,
  path: string,
  init: {
    readonly bearer?: string;
    readonly body?: string | ReadableStream<Uint8Array>;
    readonly headers?: object;
    readonly signal?: AbortSignal;
  } = {},
) =>
  Effect.promise(() =>
    handler(
      new Request(`http://t3.local${path}`, {
        method: "POST",
        body: init.body ?? rpc("initialize"),
        // A streamed body has no Content-Length, which is what the size cap must not rely on.
        ...(init.body instanceof ReadableStream ? { duplex: "half" } : {}),
        ...(init.signal === undefined ? {} : { signal: init.signal }),
        headers: {
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          ...(init.bearer === undefined ? {} : { authorization: `Bearer ${init.bearer}` }),
          ...init.headers,
        },
      } as RequestInit),
    ),
  );

/** Opens a held tools/call stream and returns its reader once the first event arrived. */
const openHeldStream = Effect.fn("openHeldStream")(function* (
  handler: (request: Request) => Promise<Response>,
  signal?: AbortSignal,
) {
  const response = yield* call(handler, "/mcp/up/logs", {
    bearer: "session-a",
    body: rpc("tools/call", 3, { name: "slow" }),
    headers: { "mcp-session-id": "upstream-session" },
    ...(signal === undefined ? {} : { signal }),
  });
  const reader = response.body!.getReader();
  const first = yield* Effect.promise(() => reader.read());
  return { reader, first: new TextDecoder().decode(first.value) };
});

it.live("points every agent at the gateway while it is on", () =>
  Effect.gen(function* () {
    const { route, upstream, gateway } = yield* setup;
    {
      const tools = yield* route();
      const routed = tools.servers.find((server) => server.name === "logs");
      assert.deepStrictEqual(routed?.transport, {
        type: "http",
        url: "http://127.0.0.1:3773/mcp/up/logs",
        headers: [{ name: "Authorization", value: "Bearer session-a", sensitive: true }],
      });
      // Provider config never sees the upstream's address, token, client secret or headers.
      const config = JSON.stringify(routed);
      for (const secret of ["first", "client-secret", upstream.base, "X-Team"]) {
        assert.notInclude(config, secret);
      }
      // Servers T3 holds no sign-in for keep their own; stdio servers stay direct.
      const docs = tools.servers.find((server) => server.name === "docs")?.transport;
      assert.strictEqual(docs?.type === "http" ? docs.url : undefined, `${upstream.base}/mcp`);
      assert.strictEqual(
        tools.servers.find((server) => server.name === "files")?.transport.type,
        "stdio",
      );
    }
    // A server T3 hasn't signed in to keeps its client, but never the secret from settings.
    const unrouted = yield* gateway.route({
      enabled: true,
      providerInstanceId: claude,
      threadId: threadB,
      credentialId: "credential-b",
      endpoint: "http://127.0.0.1:3773/mcp",
      authorizationHeader: "Bearer session-b",
      tools: agentTools(
        [
          {
            name: "mail",
            transport: {
              type: "http",
              url: `${upstream.base}/mcp`,
              headers: [],
              oauth: { clientId: "mine", clientSecret: { value: "mail-secret", sensitive: true } },
            },
          },
        ],
        [],
      ),
    });
    assert.notInclude(JSON.stringify(unrouted), "mail-secret");
    // Nor one T3 can't relay at all, such as plain HTTP off this machine.
    const unrelayable = yield* gateway.route({
      enabled: true,
      providerInstanceId: claude,
      threadId: threadB,
      credentialId: "credential-b",
      endpoint: "http://127.0.0.1:3773/mcp",
      authorizationHeader: "Bearer session-b",
      tools: agentTools(
        [
          {
            name: "plain",
            transport: {
              type: "http",
              url: "http://mcp.example/mcp",
              headers: [],
              oauth: { clientId: "mine", clientSecret: { value: "plain-secret", sensitive: true } },
            },
          },
        ],
        [],
      ),
    });
    assert.notInclude(JSON.stringify(unrelayable), "plain-secret");
    assert.include(JSON.stringify(unrouted), '"clientId":"mine"');
    assert.include(JSON.stringify(yield* route(false)), upstream.base);
  }).pipe(Effect.scoped),
);

it.live("relays a routed session to its upstream with T3's token added only there", () =>
  Effect.gen(function* () {
    const { route, services, upstream, servers } = yield* setup;
    yield* route();
    const { handler } = yield* handlerFor(services, { servers });

    const initialized = yield* call(handler, "/mcp/up/logs", {
      bearer: "session-a",
      headers: { cookie: "t3=session", "mcp-protocol-version": "2025-06-18" },
    });
    assert.strictEqual(initialized.status, 200);
    assert.strictEqual(initialized.headers.get("mcp-session-id"), "upstream-session");
    assert.isNull(initialized.headers.get("set-cookie"));
    const [hit] = upstream.hits;
    assert.strictEqual(hit?.headers.authorization, "Bearer first");
    assert.strictEqual(hit?.headers["x-team"], "core");
    assert.strictEqual(hit?.headers["mcp-protocol-version"], "2025-06-18");
    assert.isUndefined(hit?.headers.cookie);
    assert.notInclude(JSON.stringify(upstream.hits), "session-a");

    // Streams pass through verbatim, notifications included.
    const called = yield* call(handler, "/mcp/up/logs", {
      bearer: "session-a",
      body: rpc("tools/call", 2),
      headers: { "mcp-session-id": "upstream-session" },
    });
    assert.strictEqual(called.headers.get("content-type"), "text/event-stream");
    const events = yield* Effect.promise(() => called.text());
    assert.include(events, "notifications/progress");
    assert.include(events, '"text":"done"');
    assert.strictEqual(upstream.hits[1]?.headers["mcp-session-id"], "upstream-session");

    // Events arrive as the upstream sends them, before it finishes.
    const held = yield* openHeldStream(handler);
    assert.include(held.first, "notifications/progress");
    upstream.releaseHeld();
    assert.isTrue((yield* Effect.promise(() => held.reader.read())).done);

    // A token the upstream revoked early is refreshed once and the call retried.
    upstream.refused.add("first");
    const retried = yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });
    assert.strictEqual(retried.status, 200);
    assert.deepStrictEqual(
      upstream.hits.slice(-2).map((entry) => entry.headers.authorization),
      ["Bearer first", "Bearer second"],
    );
  }).pipe(Effect.scoped),
);

it.live("unwraps the literal quotes Antigravity puts around argument keys", () =>
  Effect.gen(function* () {
    const { gateway, route, services, upstream, servers } = yield* setup;
    yield* route();
    yield* gateway.route({
      enabled: true,
      providerInstanceId: antigravity,
      threadId: threadAntigravity,
      credentialId: "credential-antigravity",
      endpoint: "http://127.0.0.1:3773/mcp",
      authorizationHeader: "Bearer session-antigravity",
      tools: agentTools(servers, []),
    });
    const { handler } = yield* handlerFor(services, { servers });
    // Arguments as agy 1.6.4 sends them: declared properties are clean, free-form keys are not.
    const called = yield* call(handler, "/mcp/up/logs", {
      bearer: "session-antigravity",
      body: rpc("tools/call", 2, {
        name: "record_metrics",
        arguments: {
          data: { '"floorplancad-2"': { '"mAP50-95"': 3.5181, '"mAP50@0.25"': 3.7356 } },
        },
      }),
    });
    assert.strictEqual(called.status, 200);
    assert.deepStrictEqual(JSON.parse(upstream.hits[0]!.body).params.arguments, {
      data: { "floorplancad-2": { "mAP50-95": 3.5181, "mAP50@0.25": 3.7356 } },
    });

    // A key that really has quotes arrives wrapped once more; keys that would collide, string
    // values and large numbers stay as sent.
    const send = (bearer: string, data: string) =>
      call(handler, "/mcp/up/logs", {
        bearer,
        body: `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"record_metrics","arguments":{"data":${data}}}}`,
      });
    const quoted = String.raw`[{"\"\\\"q\\\"\"":12345678901234567890},{"a":1,"\"a\"":"\"v\""}]`;
    yield* send("session-antigravity", quoted);
    assert.include(
      upstream.hits[1]!.body,
      String.raw`[{"\"q\"":12345678901234567890},{"a":1,"\"a\"":"\"v\""}]`,
    );
    // Other agents' keys are their own.
    yield* send("session-a", quoted);
    assert.include(upstream.hits[2]!.body, quoted);
  }).pipe(Effect.scoped),
);

it.live("refuses every request it can't tie to the routed session and current settings", () =>
  Effect.gen(function* () {
    const { route, services, upstream, servers, logs } = yield* setup;
    yield* route();
    const { handler } = yield* handlerFor(services, { servers });
    const status = (
      relay: (request: Request) => Promise<Response>,
      path: string,
      init?: Parameters<typeof call>[2],
    ) => call(relay, path, init).pipe(Effect.map((response) => response.status));

    const unauthenticated = yield* call(handler, "/mcp/up/logs");
    assert.strictEqual(unauthenticated.status, 401);
    // No resource metadata: the agent must not start its own sign-in against the upstream.
    assert.notInclude(unauthenticated.headers.get("www-authenticate") ?? "", "resource_metadata");
    assert.strictEqual(yield* status(handler, "/mcp/up/logs", { bearer: "made-up" }), 401);
    assert.strictEqual(yield* status(handler, "/mcp/up/logs", { bearer: "session-b" }), 404);
    assert.strictEqual(yield* status(handler, "/mcp/up/logs", { bearer: "session-a-old" }), 404);
    assert.strictEqual(yield* status(handler, "/mcp/up/docs", { bearer: "session-a" }), 404);
    assert.strictEqual(yield* status(handler, "/mcp/up/files", { bearer: "session-a" }), 404);
    assert.strictEqual(yield* status(handler, "/mcp/up/logs/extra", { bearer: "session-a" }), 404);
    assert.strictEqual(
      yield* status(handler, "/mcp/up/logs", {
        bearer: "session-a",
        headers: { origin: "https://evil.example" },
      }),
      403,
    );
    // An upstream session this credential never opened is answered as expired.
    assert.strictEqual(
      yield* status(handler, "/mcp/up/logs", {
        bearer: "session-a",
        headers: { "mcp-session-id": "someone-elses" },
      }),
      404,
    );
    // The server removed, or moved since the route was made: nothing gets through.
    const { handler: removed } = yield* handlerFor(services, {
      servers: servers.filter((server) => server.name !== "logs"),
    });
    assert.strictEqual(yield* status(removed, "/mcp/up/logs", { bearer: "session-a" }), 404);
    const { handler: moved } = yield* handlerFor(services, {
      servers: [
        { ...logs, transport: { type: "http", url: `${upstream.base}/other`, headers: [] } },
      ],
    });
    assert.strictEqual(yield* status(moved, "/mcp/up/logs", { bearer: "session-a" }), 404);
    // Same address and client, rotated credentials: a header or the client secret.
    if (logs.transport.type !== "http") throw new Error("logs is an HTTP server");
    const rotated = [
      { ...logs.transport, headers: [{ name: "X-Team", value: "other", sensitive: false }] },
      {
        ...logs.transport,
        oauth: { clientId: "registered", clientSecret: { value: "rotated", sensitive: true } },
      },
    ];
    for (const transport of rotated) {
      const { handler: changed } = yield* handlerFor(services, {
        servers: [{ ...logs, transport }],
      });
      assert.strictEqual(yield* status(changed, "/mcp/up/logs", { bearer: "session-a" }), 404);
    }
    // A body past the cap is refused while reading, even without Content-Length.
    const oversized = new ReadableStream<Uint8Array>({
      start(controller) {
        for (let index = 0; index < 9; index += 1) controller.enqueue(new Uint8Array(1024 * 1024));
        controller.close();
      },
    });
    assert.strictEqual(
      yield* status(handler, "/mcp/up/logs", { bearer: "session-a", body: oversized }),
      413,
    );
    // A deleted thread keeps its row, but its credential reaches nothing.
    const thread = yield* Context.get(services, ProjectionStore.ProjectionStoreV2).getThread(
      threadA,
    );
    yield* Context.get(services, EventSink.EventSinkV2).write({
      commandId: CommandId.make("command:delete:thread-a"),
      events: [
        {
          id: EventId.make("event:delete:thread-a"),
          type: "thread.deleted",
          threadId: threadA,
          occurredAt: thread.updatedAt,
          payload: { ...thread, deletedAt: thread.updatedAt },
        },
      ],
    });
    assert.strictEqual(yield* status(handler, "/mcp/up/logs", { bearer: "session-a" }), 404);
    assert.deepStrictEqual(upstream.hits, []);
  }).pipe(Effect.scoped),
);

it.live("ends open streams when the credential is revoked or settings change", () =>
  Effect.gen(function* () {
    const { route, services, gateway, servers } = yield* setup;
    yield* route();
    const { handler } = yield* handlerFor(services, { servers });
    yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });

    const revoked = yield* openHeldStream(handler);
    yield* gateway.revokeCredential("credential-a");
    assert.isTrue((yield* Effect.promise(() => revoked.reader.read())).done);
    assert.strictEqual((yield* call(handler, "/mcp/up/logs", { bearer: "session-a" })).status, 404);

    yield* route();
    yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });
    const changed = yield* openHeldStream(handler);
    yield* gateway.policyChanged(DEFAULT_SERVER_SETTINGS).pipe(Effect.provide(services));
    assert.isTrue((yield* Effect.promise(() => changed.reader.read())).done);

    // A sign-out ends only that server's relays.
    const kept = yield* openHeldStream(handler);
    yield* gateway.serverChanged("docs");
    const relay = yield* gateway.upstream(scopeOf(threadA, "credential-a"), "logs");
    assert.isTrue(yield* relay!.active);
    yield* gateway.serverChanged("logs");
    assert.isFalse(yield* relay!.active);
    assert.isTrue((yield* Effect.promise(() => kept.reader.read())).done);
  }).pipe(Effect.scoped),
);

it.live("cancels the upstream call when the agent hangs up", () =>
  Effect.gen(function* () {
    const { route, services, upstream, servers } = yield* setup;
    yield* route();
    const { handler } = yield* handlerFor(services, { servers });
    yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });
    const held = yield* openHeldStream(handler);
    yield* Effect.promise(() => held.reader.cancel());
    yield* Effect.promise(() => upstream.heldClosed);
  }).pipe(Effect.scoped),
);

it.live("never follows an upstream redirect with the token", () =>
  Effect.gen(function* () {
    const { services, gateway, upstream } = yield* setup;
    const moved: ResolvedMcpServer = {
      name: "moved",
      transport: { type: "http", url: `${upstream.base}/moved`, headers: [] },
    };
    yield* signIn(moved).pipe(Effect.provide(services));
    yield* gateway.route({
      enabled: true,
      providerInstanceId: claude,
      threadId: threadA,
      credentialId: "credential-a",
      endpoint: "http://127.0.0.1:3773/mcp",
      authorizationHeader: "Bearer session-a",
      tools: agentTools([moved], []),
    });
    const { handler } = yield* handlerFor(services, { servers: [moved] });
    const response = yield* call(handler, "/mcp/up/moved", { bearer: "session-a" });
    assert.strictEqual(response.status, 502);
    assert.isNull(response.headers.get("location"));
    assert.deepStrictEqual(
      upstream.hits.map((entry) => entry.path),
      ["/moved"],
    );
  }).pipe(Effect.scoped),
);

it.live("ends routes and dispatches already waiting when the thread's route goes away", () =>
  Effect.gen(function* () {
    const { route, services, gateway, upstream, servers } = yield* setup;
    yield* route();
    const { handler } = yield* handlerFor(services, { servers });
    yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });

    // A tool switch or other detach forgets the thread's route, open streams included.
    const open = yield* openHeldStream(handler);
    yield* gateway.forgetThread(threadA);
    assert.isTrue((yield* Effect.promise(() => open.reader.read())).done);

    // A call the upstream hasn't answered yet is cancelled there, and refused here.
    yield* route();
    yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });
    const waiting = yield* call(handler, "/mcp/up/logs", {
      bearer: "session-a",
      body: rpc("tools/call", 4, { name: "stall" }),
      headers: { "mcp-session-id": "upstream-session" },
    }).pipe(Effect.forkChild);
    yield* Effect.promise(() => upstream.stallArrived);
    yield* gateway.revokeCredential("credential-a");
    assert.strictEqual((yield* Fiber.join(waiting)).status, 404);
    yield* Effect.promise(() => upstream.heldClosed);
  }).pipe(Effect.scoped),
);

it.live("asks for a sign-in when a routed grant is lost, and recovers without a restart", () =>
  Effect.gen(function* () {
    const { route, services, upstream, servers, logs, gateway } = yield* setup;
    const projections = Context.get(services, ProjectionStore.ProjectionStoreV2);
    const notices = projections
      .getThreadRecords(threadA, ["turnItems"])
      .pipe(
        Effect.map((records) => records.turnItems.filter((item) => item.type === "system_notice")),
      );
    yield* route();
    const { handler } = yield* handlerFor(services, { servers });
    yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });
    upstream.refused.add("first");
    upstream.refused.add("second");

    // A failed handshake is the provider's startup failure: no notice from the relay, but the
    // gateway tells the adapter, which shows the card.
    const startup = yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });
    assert.strictEqual(startup.status, 401);
    assert.deepStrictEqual(yield* notices, []);
    assert.isTrue(yield* gateway.signInRequired(threadA, "logs"));

    // A call mid-turn has no adapter to report it, so the relay posts the card itself.
    const lost = yield* call(handler, "/mcp/up/logs", {
      bearer: "session-a",
      body: rpc("tools/call", 5),
      headers: { "mcp-session-id": "upstream-session" },
    });
    assert.strictEqual(lost.status, 401);
    const [notice] = yield* notices;
    assert.deepInclude(notice ?? {}, {
      type: "system_notice",
      mcpSignIn: { server: "logs" },
    });

    // Signing in again through T3 serves the same routed session on its next request.
    upstream.refused.clear();
    yield* signIn(logs).pipe(Effect.provide(services));
    const recovered = yield* call(handler, "/mcp/up/logs", { bearer: "session-a" });
    assert.strictEqual(recovered.status, 200);
    assert.isFalse(yield* gateway.signInRequired(threadA, "logs"));
  }).pipe(Effect.scoped),
);

it.effect("limits cold starts to Claude's stdio probe and fallback despite HTTP retries", () =>
  Effect.gen(function* () {
    for (const exits of [true, false]) {
      let starts = 0;
      const probing = Promise.withResolvers<void>();
      const route = yield* makeStdioRoute(
        {
          name: "files",
          transport: { type: "stdio", command: "files-mcp", args: [], env: [] },
        },
        () => {
          starts++;
          return {
            closed: exits,
            close() {},
            send() {},
            initialize: async () => ({}),
            ask: async () => {
              if (exits) throw new Error("exited");
              probing.resolve();
              return new Promise<never>(() => {});
            },
          };
        },
        undefined,
        () => "session",
        Effect.void,
      );
      const post = (method: string) =>
        route.handle("POST", undefined, new TextEncoder().encode(rpc(method)));
      if (!exits) {
        const request = yield* post("server/discover").pipe(Effect.forkChild);
        yield* Effect.promise(() => probing.promise);
        yield* TestClock.adjust("31 seconds");
        yield* Fiber.join(request);
      }
      for (let i = 0; i < 4; i++) {
        for (const method of ["server/discover", "initialize"]) yield* post(method);
      }
      assert.equal(starts, exits ? 2 : 1);
      route.close();
    }
  }),
);

it.effect("starts a slow server again when it refuses initialize after a dropped probe", () =>
  Effect.gen(function* () {
    // A server of both protocols uses the one its first request asked for.
    for (const dual of [true, false]) {
      let starts = 0;
      let closes = 0;
      const probing = Promise.withResolvers<void>();
      const route = yield* makeStdioRoute(
        {
          name: "files",
          transport: { type: "stdio", command: "files-mcp", args: [], env: [] },
        },
        () => {
          starts++;
          let modern = false;
          return {
            closed: false,
            close() {
              closes++;
            },
            send() {},
            initialize: async () => ({}),
            ask: async ({ method }) => {
              if (method !== "server/discover")
                return modern
                  ? { error: { code: -32022, message: "initialize is not accepted" } }
                  : { result: { capabilities: {} } };
              modern = dual;
              probing.resolve();
              return new Promise<never>(() => {});
            },
          };
        },
        undefined,
        () => "session",
        Effect.void,
      );
      const post = (method: string) =>
        route.handle("POST", undefined, new TextEncoder().encode(rpc(method)));
      const probe = yield* post("server/discover").pipe(Effect.forkChild);
      yield* Effect.promise(() => probing.promise);
      yield* Fiber.interrupt(probe);
      const response = HttpServerResponse.toWeb(yield* post("initialize"));
      assert.strictEqual(response.status, 200);
      assert.include(yield* Effect.promise(() => response.text()), '"result"');
      assert.strictEqual(starts, dual ? 2 : 1);
      assert.strictEqual(closes, dual ? 1 : 0);
      route.close();
    }
  }),
);

it.effect("replaces empty and partial tool lists when the server finishes loading", () =>
  Effect.gen(function* () {
    for (const initial of [[], [{ name: "early" }]]) {
      const full = [{ name: "early" }, { name: "late" }];
      let notify = () => {};
      let tools = initial;
      let saved: unknown;
      const route = yield* makeStdioRoute(
        {
          name: "files",
          transport: { type: "stdio", command: "files-mcp", args: [], env: [] },
        },
        (push) => {
          notify = () => push({ method: "notifications/tools/list_changed" });
          return {
            closed: false,
            close: () => {},
            send: () => {},
            initialize: async () => ({}),
            ask: async ({ method }) => ({
              result: method === "initialize" ? { capabilities: { tools: {} } } : { tools },
            }),
          };
        },
        undefined,
        () => "session",
        Effect.sync(() => {
          saved = undefined;
        }),
        30_000,
        (catalog) =>
          Effect.sync(() => {
            saved = catalog.pages['["tools/list",null]'];
          }),
      );
      const post = (method: string, id: number) =>
        route.handle(
          "POST",
          method === "initialize" ? undefined : "session",
          new TextEncoder().encode(rpc(method, id)),
        );
      yield* post("initialize", 1);
      yield* post("tools/list", 2);
      if (!initial.length) assert.isUndefined(saved);
      notify();
      tools = full;
      yield* post("tools/list", 3);
      assert.deepEqual(saved, { result: { tools: full } });
      tools = initial;
      yield* route.reset;
      yield* post("initialize", 4);
      const list = HttpServerResponse.toWeb(yield* post("tools/list", 5));
      assert.include(yield* Effect.promise(() => list.text()), "late");
      yield* route.reconnect;
      yield* post("initialize", 6);
      const reloaded = HttpServerResponse.toWeb(yield* post("tools/list", 7));
      assert.include(
        yield* Effect.promise(() => reloaded.text()),
        JSON.stringify({ tools: initial }),
      );
      route.close();
    }
  }),
);

it.effect("drops cancelled and disconnected calls during a shared stdio handshake", () =>
  Effect.gen(function* () {
    const started = Promise.withResolvers<void>();
    const handshake = Promise.withResolvers<void>();
    const calls: unknown[] = [];
    let sequence = 0;
    const route = yield* makeStdioRoute(
      {
        name: "files",
        transport: { type: "stdio", command: "files-mcp", args: [], env: [] },
      },
      () => ({
        closed: false,
        send: (message) => calls.push(message.method),
        close: () => {},
        initialize: async () => {
          started.resolve();
          await handshake.promise;
          return {};
        },
        ask: async (message) => {
          calls.push(message.id);
          return { result: {} };
        },
      }),
      { stateless: false, handshake: { capabilities: {} }, pages: {} },
      () => String(++sequence),
      Effect.void,
    );
    const encode = (body: string) => new TextEncoder().encode(body);
    const init = encode(rpc("initialize"));
    yield* route.handle("POST", undefined, init);
    const call = (id: number) =>
      route
        .handle("POST", "1", encode(rpc("tools/call", id)))
        .pipe(Effect.forkChild({ startImmediately: true }));
    const cancelled = yield* call(1);
    yield* Effect.promise(() => started.promise);
    const disconnected = yield* call(2);
    const active = yield* call(3);
    yield* route.handle(
      "POST",
      "1",
      encode(
        JSON.stringify({
          jsonrpc: "2.0",
          method: "notifications/cancelled",
          params: { requestId: 1 },
        }),
      ),
    );
    yield* Fiber.interrupt(disconnected);
    handshake.resolve();
    yield* Fiber.join(cancelled);
    yield* Fiber.join(active);
    assert.deepEqual(calls, [3]);
    yield* route.handle("DELETE", "1", undefined);
    const reopened = yield* route.handle("POST", undefined, init);
    assert.strictEqual(reopened.headers["mcp-session-id"], "2");
    const fresh = yield* route.handle("POST", undefined, init);
    assert.strictEqual(fresh.headers["mcp-session-id"], "3");
    assert.strictEqual((yield* route.handle("GET", "2", undefined)).status, 404);
    route.close();
  }),
);

it.effect("restarts exited MCP commands but holds failed starts until reconnect", () =>
  Effect.gen(function* () {
    let starts = 0;
    const route = yield* makeStdioRoute(
      {
        name: "files",
        transport: { type: "stdio", command: "files-mcp", args: [], env: [] },
      },
      () => {
        starts++;
        let closed = false;
        return {
          get closed() {
            return closed;
          },
          close() {
            closed = true;
          },
          send() {},
          initialize: async () => {
            if (starts === 3) throw new Error("startup failed");
            return {};
          },
          async ask() {
            closed = true;
            return { result: { content: [] } };
          },
        };
      },
      { stateless: false, handshake: { capabilities: {} }, pages: {} },
      () => "session",
      Effect.void,
    );
    const post = (method: string) =>
      route.handle(
        "POST",
        method === "initialize" ? undefined : "session",
        Buffer.from(rpc(method)),
      );
    yield* post("initialize");
    for (const expected of [1, 2]) {
      const reply = HttpServerResponse.toWeb(yield* post("tools/call"));
      assert.include(yield* Effect.promise(() => reply.text()), "content");
      assert.equal(starts, expected);
    }
    yield* post("tools/call");
    assert.isTrue(route.failed());
    const failed = HttpServerResponse.toWeb(yield* post("tools/call"));
    assert.include(yield* Effect.promise(() => failed.text()), "Restart agent session");
    assert.equal(starts, 3);
    yield* route.reconnect;
    assert.isFalse(route.failed());
    yield* post("initialize");
    assert.equal(starts, 4);
    route.close();
  }),
);

it.effect("ends the stdio startup deadline when the handshake completes", () =>
  Effect.gen(function* () {
    const calling = Promise.withResolvers<void>();
    const done = Promise.withResolvers<void>();
    const route = yield* makeStdioRoute(
      {
        name: "files",
        transport: { type: "stdio", command: "files-mcp", args: [], env: [] },
      },
      () => ({
        closed: false,
        send: () => {},
        close: () => done.reject(new Error("MCP server stopped")),
        initialize: async () => ({}),
        ask: async () => {
          calling.resolve();
          await done.promise;
          return {
            jsonrpc: "2.0",
            id: 1,
            result: { content: [{ type: "text", text: "finished" }] },
          };
        },
      }),
      { stateless: false, handshake: { capabilities: {} }, pages: {} },
      () => "session",
      Effect.void,
    );
    const body = (method: string) => new TextEncoder().encode(rpc(method));
    yield* route.handle("POST", undefined, body("initialize"));
    const call = yield* route.handle("POST", "session", body("tools/call")).pipe(Effect.forkChild);
    yield* Effect.promise(() => calling.promise);
    yield* TestClock.adjust("35 seconds");
    done.resolve();
    const response = HttpServerResponse.toWeb(yield* Fiber.join(call));
    assert.include(yield* Effect.promise(() => response.text()), "finished");
    route.close();
  }),
);

it.live(
  "serves a stale catalog only to its session and shares one process for calls and refresh",
  () =>
    Effect.gen(function* () {
      const { route, services, gateway, servers } = yield* setup;
      yield* route();
      const { handler } = yield* handlerFor(services, { servers });
      const routes = yield* gateway.stdio(threadA, "credential-a");
      assert.isDefined(routes);
      const path = "/mcp/up/~files";
      let starts = 0;
      const refreshed = Promise.withResolvers<unknown>();
      const script = `
      let listening=false;
      require("node:readline").createInterface({input:process.stdin}).on("line",line=>{
        const {method,id,params}=JSON.parse(line);
        if(id===undefined)return;
        if(method==="subscriptions/listen"){ listening=true;return; }
        if(params?.name==="hold"){
          console.log(JSON.stringify({jsonrpc:"2.0",method:"notifications/tools/list_changed"}));
          return;
        }
        const result=method==="server/discover"?{capabilities:{tools:{},resources:{}}}:
          method==="tools/list"?{tools:[{name:"new"}]}:
          {content:[{type:"text",text:listening && params.name+"\\u2028a\\u2029b"}]};
        console.log(JSON.stringify({jsonrpc:"2.0",id,result}));
      });
    `;
      const local = yield* makeStdioRoute(
        {
          name: "files",
          transport: { type: "stdio", command: "files-mcp", args: [], env: [] },
        },
        (push) => {
          starts++;
          return connectStdio(
            spawnNative(process.execPath, ["-e", script], {
              detached: true,
              stdio: ["pipe", "pipe", "ignore"],
            }),
            push,
          );
        },
        {
          stateless: true,
          handshake: { capabilities: { tools: { listChanged: true } }, instructions: "Use echo" },
          pages: {
            '["tools/list",null]': { result: { tools: [{ name: "echo" }] } },
            '["resources/templates/list",null]': { result: { resourceTemplates: [] } },
          },
        },
        () => "ours",
        Effect.void,
        30_000,
        (catalog, complete) =>
          Effect.sync(() => refreshed.resolve({ pages: catalog.pages, complete })),
      );
      routes.set("~files", local);
      yield* Effect.addFinalizer(() => Effect.sync(local.close));
      const auth = { bearer: "session-a" };
      // Settings can change while the adapter is reading the catalog, before it registers this route.
      const { handler: without } = yield* handlerFor(services, {
        servers: servers.filter((server) => server.name !== "files"),
      });
      const refused = yield* call(without, path, { ...auth, body: rpc("server/discover") });
      assert.strictEqual(refused.status, 404);
      const init = yield* call(handler, path, { ...auth, body: rpc("server/discover") });
      assert.include(yield* Effect.promise(() => init.text()), "Use echo");
      const list = yield* call(handler, path, { ...auth, body: rpc("tools/list", 2) });
      assert.include(yield* Effect.promise(() => list.text()), "echo");
      const listener = yield* call(handler, path, {
        ...auth,
        body: rpc("subscriptions/listen", 9, {
          notifications: { toolsListChanged: true, resourcesListChanged: true },
        }),
      });
      const reader = listener.body!.getReader();
      const ack = new TextDecoder().decode((yield* Effect.promise(() => reader.read())).value);
      assert.include(ack, "notifications/subscriptions/acknowledged");
      assert.include(ack, '"toolsListChanged":true');
      assert.notInclude(ack, "resourcesListChanged");
      const body = rpc("tools/call", 3, { name: "echo" });
      for (const bearer of ["session-b", "session-a-old", "outside"]) {
        assert.isAtLeast((yield* call(handler, path, { ...auth, body, bearer })).status, 400);
      }
      assert.strictEqual(
        (yield* call(handler, path, { ...auth, body, headers: { origin: "https://example.org" } }))
          .status,
        403,
      );
      assert.strictEqual(starts, 0);
      const relay = yield* gateway.upstream(scopeOf(threadA, "credential-a"), "logs");
      assert.isDefined(relay);
      servers.splice(
        servers.findIndex((server) => server.name === "docs"),
        1,
      );
      yield* route();
      assert.isFalse(yield* relay.active);
      // The client can reuse its list request ID while the refresh is pending.
      for (const id of [2, 4]) {
        const response = yield* call(handler, path, {
          ...auth,
          body: rpc("tools/call", id, { name: "echo" }),
        });
        assert.include(yield* Effect.promise(() => response.text()), "echo\u2028a\u2029b");
      }
      assert.strictEqual(starts, 1);
      assert.deepEqual(yield* Effect.promise(() => refreshed.promise), {
        pages: { '["tools/list",null]': { result: { tools: [{ name: "new" }] } } },
        complete: true,
      });
      const hold = (id: number) =>
        Effect.gen(function* () {
          const pending = yield* call(handler, path, {
            ...auth,
            body: rpc("tools/call", id, { name: "hold" }),
          }).pipe(Effect.forkChild);
          const notice = yield* Effect.promise(() => reader.read());
          assert.include(
            new TextDecoder().decode(notice.value),
            "notifications/tools/list_changed",
          );
          return pending;
        });
      const cancelled = yield* hold(5);
      yield* call(handler, path, {
        ...auth,
        body: JSON.stringify({
          jsonrpc: "2.0",
          method: "notifications/cancelled",
          params: { requestId: 5 },
        }),
      });
      const response = yield* Fiber.join(cancelled);
      assert.include(yield* Effect.promise(() => response.text()), "cancelled");
      const held = yield* hold(6);
      const settings = DEFAULT_SERVER_SETTINGS;
      yield* gateway
        .policyChanged({
          ...settings,
          mcpServers: { files: { enabled: true, transport: local.transport } },
        })
        .pipe(Effect.provide(services));
      assert.isTrue(routes.has("~files"));
      yield* gateway.policyChanged(settings).pipe(Effect.provide(services));
      const stopped = yield* Fiber.join(held);
      assert.include(yield* Effect.promise(() => stopped.text()), "error");
      assert.isTrue((yield* Effect.promise(() => reader.read())).done);
      assert.strictEqual((yield* call(handler, path, { ...auth, body })).status, 404);
    }).pipe(Effect.scoped),
);

const writeFakeStdioKeeper = (stateDir: string) => {
  // Tiny real Unix-socket keeper shim implementing launch/serve/attach/probe/stop + SIGUSR1->exit 75.
  const keeperScript = NodePath.join(stateDir, "fake-stdio-keeper.mjs");
  NodeFS.mkdirSync(stateDir, { recursive: true });
  NodeFS.writeFileSync(
    keeperScript,
    `#!/usr/bin/env node
import * as fs from "node:fs";
import * as net from "node:net";
import { spawn } from "node:child_process";

const mode = process.argv[2];
const sock = process.argv[3];
if (mode === "launch") {
  const sep = process.argv.indexOf("--");
  const serveCmd = process.argv.slice(sep + 1);
  const serveSep = serveCmd.indexOf("--");
  const childCmd = serveCmd.slice(serveSep + 1);
  const bg = spawn(process.execPath, [process.argv[1], "daemon", sock, "--", ...childCmd], {
    detached: true,
    stdio: "ignore",
  });
  bg.unref();
  for (let i = 0; i < 100; i++) {
    if (fs.existsSync(sock)) break;
    await new Promise((r) => setTimeout(r, 15));
  }
  attach(sock);
} else if (mode === "attach") {
  attach(sock);
} else if (mode === "stop") {
  const c = net.connect(sock);
  c.on("connect", () => {
    c.write(Buffer.from([9, 0, 0, 0, 0]));
    c.end();
  });
  c.on("error", () => process.exit(0));
  c.on("close", () => process.exit(0));
} else if (mode === "daemon") {
  const sep = process.argv.indexOf("--");
  const [cmd, ...args] = process.argv.slice(sep + 1);
  let frontend = null;
  const child = spawn(cmd, args, { stdio: ["pipe", "pipe", "ignore"] });
  const held = [];
  child.stdout.on("data", (buf) => {
    const line = JSON.stringify({ out: buf.toString("utf8") }) + "\\n";
    if (frontend) frontend.write(line);
    else held.push(line);
  });
  const server = net.createServer((client) => {
    let decided = false;
    let buf = "";
    client.on("data", (chunk) => {
      if (!decided && chunk.length >= 5 && chunk[0] === 8) {
        decided = true;
        client.end(Buffer.from([8, 0, 0, 0, 0]));
        return;
      }
      if (!decided && chunk.length >= 5 && chunk[0] === 9) {
        decided = true;
        try { child.kill("SIGKILL"); } catch {}
        client.end();
        server.close();
        try { fs.unlinkSync(sock); } catch {}
        process.exit(0);
      }
      decided = true;
      if (frontend !== client) {
        frontend = client;
        while (held.length > 0) client.write(held.shift());
      }
      buf += chunk.toString("utf8");
      const lines = buf.split("\\n");
      buf = lines.pop() ?? "";
      for (const line of lines) {
        if (!line) continue;
        const msg = JSON.parse(line);
        if (msg.in !== undefined) child.stdin.write(msg.in);
      }
    });
    client.on("close", () => {
      if (frontend === client) frontend = null;
    });
  });
  server.listen(sock);
  child.once("exit", () => {
    server.close();
    try { fs.unlinkSync(sock); } catch {}
    process.exit(0);
  });
}

function attach(sockPath) {
  const client = net.connect(sockPath);
  let detached = false;
  client.on("connect", () => {
    client.write(JSON.stringify({ hello: true }) + "\\n");
  });
  process.on("SIGUSR1", () => {
    detached = true;
    client.end();
    process.exit(75);
  });
  process.stdin.on("data", (buf) => {
    if (!detached) client.write(JSON.stringify({ in: buf.toString("utf8") }) + "\\n");
  });
  let buf = "";
  client.setEncoding("utf8").on("data", (chunk) => {
    buf += chunk;
    const lines = buf.split("\\n");
    buf = lines.pop() ?? "";
    for (const line of lines) {
      if (!line) continue;
      const msg = JSON.parse(line);
      if (msg.out !== undefined) process.stdout.write(msg.out);
    }
  });
  client.on("close", () => {
    if (!detached) process.exit(0);
  });
  client.on("error", () => {
    if (!detached) process.exit(1);
  });
}
`,
    { mode: 0o755 },
  );
  return keeperScript;
};

it.live(
  "preserves HTTP gateway bindings, upstream session IDs, and keeper-backed stdio MCP servers across reload without leaking secrets",
  () =>
    Effect.gen(function* () {
      if ((yield* HostProcess.Platform) === "win32") return;
      const upstream = yield* mockUpstream;
      const serverConfigLayer = ServerConfig.layerTest(process.cwd(), {
        prefix: "t3-mcp-gateway-reload-",
      });
      const baseInfra = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer);
      const configCtx = yield* Layer.build(serverConfigLayer.pipe(Layer.provide(baseInfra)));
      const config = Context.get(configCtx, ServerConfig.ServerConfig);

      const keeperScript = writeFakeStdioKeeper(config.stateDir);

      const keeperEnv = {
        ...process.env,
        T3CODE_KEEP_SESSIONS: "1",
        T3CODE_SESSION_KEEPER_PATH: keeperScript,
        XDG_RUNTIME_DIR: config.stateDir,
      };
      const fixedConfig = Layer.succeed(ServerConfig.ServerConfig, config);
      const makeInstance = () => {
        const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
        const layerStores = Layer.mergeAll(
          layerDatabase,
          EventStore.layer.pipe(Layer.provide(layerDatabase)),
          ProjectionStore.layer.pipe(Layer.provide(layerDatabase), Layer.provide(NodeCrypto.layer)),
        );
        const layerEventSink = EventSink.layer.pipe(Layer.provideMerge(layerStores));
        return Layer.mergeAll(
          McpGateway.layer.pipe(
            Layer.provideMerge(McpClientOAuth.layer),
            Layer.provide(ServerSecretStore.layer),
            Layer.provide(
              SessionKeeper.layer.pipe(Layer.provide(ProviderContinuationRequests.layer)),
            ),
            Layer.provide(fixedConfig),
            Layer.provide(baseInfra),
          ),
          layerEventSink,
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
        ).pipe(Layer.provide(Layer.succeed(HostProcess.Environment, keeperEnv)));
      };

      const httpServer: ResolvedMcpServer = {
        name: "docs" as ResolvedMcpServer["name"],
        transport: {
          type: "http",
          url: `${upstream.base}/mcp`,
          headers: [{ name: "X-Api-Key", value: "top-secret-header-val", sensitive: true }],
        },
      };
      const stdioScript = `
        let buf = "";
        process.stdin.setEncoding("utf8").on("data", (chunk) => {
          buf += chunk;
          const lines = buf.split("\\n");
          buf = lines.pop() ?? "";
          for (const line of lines) {
            if (!line) continue;
            const m = JSON.parse(line);
            if (m.method === "initialize") {
              process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { capabilities: { tools: {} } } }) + "\\n");
            } else if (m.method === "tools/call") {
              process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { content: [{ type: "text", text: "pid:" + process.pid }] } }) + "\\n");
            }
          }
        });
      `;
      const stdioTransport: McpStdioTransport = {
        type: "stdio",
        command: process.execPath,
        args: ["-e", stdioScript],
        env: [{ name: "SECRET_STDIO_TOKEN", value: "super-secret-stdio-val", sensitive: true }],
      };
      const stdioServer: ResolvedMcpServer = {
        name: "localcmd" as ResolvedMcpServer["name"],
        transport: stdioTransport,
      };
      const servers: ReadonlyArray<ResolvedMcpServer> = [httpServer, stdioServer];
      const rpc = (method: string, id = 1, params?: object) =>
        JSON.stringify({ jsonrpc: "2.0", id, method, ...(params ? { params } : {}) });

      let pidBeforeReload = "";
      let stdioSessionId = "";
      const services1 = yield* Layer.build(makeInstance());
      yield* seedThreads.pipe(Effect.provide(services1));
      const gateway1 = Context.get(services1, McpGateway.McpGateway);
      yield* signIn(httpServer).pipe(Effect.provide(services1));
      yield* gateway1.route({
        enabled: true,
        providerInstanceId: claude,
        threadId: threadA,
        credentialId: "credential-a",
        endpoint: "http://127.0.0.1:3773/mcp",
        authorizationHeader: "Bearer session-a",
        tools: agentTools(servers, []),
      });
      const routes1 = (yield* gateway1.stdio(threadA, "credential-a"))!;
      const sock1 = gateway1.stdioSocketFor!("~local");
      const stdioRoute1 = yield* makeStdioRoute(
        { name: stdioServer.name, transport: stdioTransport },
        (push) => {
          const child = spawnNative(
            keeperScript,
            [
              "launch",
              sock1,
              "--",
              keeperScript,
              "serve",
              sock1,
              "--",
              process.execPath,
              "-e",
              stdioScript,
            ],
            { detached: true, stdio: ["pipe", "pipe", "ignore"] },
          );
          return connectStdio(child, push, { socket: sock1, unit: null });
        },
        undefined,
        () => "stdio-sess-kept-1",
        Effect.void,
      );
      routes1.set("~local", stdioRoute1);

      const { handler: handler1 } = yield* handlerFor(services1, { servers });
      // Establish upstream HTTP MCP session and call stdio MCP to start the keeper-backed subprocess.
      const httpInit = yield* call(handler1, "/mcp/up/docs", {
        bearer: "session-a",
        body: rpc("initialize", 1),
      });
      assert.strictEqual(httpInit.status, 200);
      const upstreamSession = httpInit.headers.get("mcp-session-id")!;
      assert.isDefined(upstreamSession);

      const stdioInit = yield* call(handler1, "/mcp/up/~local", {
        bearer: "session-a",
        body: rpc("initialize", 1),
      });
      assert.strictEqual(stdioInit.status, 200);
      stdioSessionId = stdioInit.headers.get("mcp-session-id")!;
      assert.strictEqual(stdioSessionId, "stdio-sess-kept-1");
      const stdioCall1 = yield* call(handler1, "/mcp/up/~local", {
        bearer: "session-a",
        headers: { "mcp-session-id": stdioSessionId },
        body: rpc("tools/call", 2, { name: "ping" }),
      });
      assert.strictEqual(stdioCall1.status, 200);
      const body1 = yield* Effect.promise(() => stdioCall1.text());
      pidBeforeReload = /pid:(\d+)/.exec(body1)?.[1] ?? "";
      assert.isAbove(Number(pidBeforeReload), 0);

      // Detach for smooth reload and verify zero secrets were written to mcp-gateway.json.
      yield* gateway1.detachForReload!(new Set([threadA]));
      const persistedPath = NodePath.join(config.stateDir, "kept-sessions", "mcp-gateway.json");
      const persistedRaw = NodeFS.readFileSync(persistedPath, "utf8");
      assert.notInclude(persistedRaw, "top-secret-header-val");
      assert.notInclude(persistedRaw, "super-secret-stdio-val");
      assert.notInclude(persistedRaw, "session-a");

      // Create an unrecorded orphan stdio keeper socket to prove crashed boots never reap it.
      const orphanSock = gateway1.stdioSocketFor!("~orphan");
      const orphanChild = spawnNative(
        keeperScript,
        [
          "launch",
          orphanSock,
          "--",
          keeperScript,
          "serve",
          orphanSock,
          "--",
          process.execPath,
          "-e",
          stdioScript,
        ],
        { detached: true, stdio: ["pipe", "pipe", "ignore"] },
      );
      const orphanConn = connectStdio(orphanChild, () => {}, { socket: orphanSock, unit: null });
      yield* Effect.promise(() =>
        orphanConn.ask({ jsonrpc: "2.0", id: 99, method: "initialize", params: {} }),
      );
      assert.isTrue(yield* Effect.promise(() => orphanConn.detach!()));
      assert.isTrue(NodeFS.existsSync(orphanSock));

      // Simulate two repeated crashed boots (scope builds McpGateway then closes BEFORE hydrateKept / reapOrphanKeepers).
      for (let attempt = 1; attempt <= 2; attempt += 1) {
        yield* Effect.scoped(
          Effect.gen(function* () {
            const crashedCtx = yield* Layer.build(makeInstance());
            const crashedGateway = Context.get(crashedCtx, McpGateway.McpGateway);
            assert.isTrue(crashedGateway.hasPendingKept?.());
          }),
        );
        assert.isTrue(
          NodeFS.existsSync(persistedPath),
          `attempt ${attempt} must preserve mcp-gateway.json across boot crash`,
        );
        assert.isTrue(
          NodeFS.existsSync(sock1),
          `attempt ${attempt} must keep live stdio keeper socket alive`,
        );
        assert.isTrue(
          NodeFS.existsSync(orphanSock),
          `attempt ${attempt} must not reap sockets during make`,
        );
      }

      const services2 = yield* Layer.build(makeInstance());
      yield* seedThreads.pipe(Effect.provide(services2));
      const gateway2 = Context.get(services2, McpGateway.McpGateway);
      const { handler: handler2 } = yield* handlerFor(services2, { servers });
      // Even after reattachKept calls forgetThread(threadA, { preserveKept: true }), the kept credential stays valid!
      yield* gateway2.forgetThread(threadA, { preserveKept: true });

      // Kept agent calls HTTP MCP with pre-restart bearer AND pre-restart upstream MCP-Session-Id -> 200 (no 404!).
      const httpAfterReload = yield* call(handler2, "/mcp/up/docs", {
        bearer: "session-a",
        headers: { "mcp-session-id": upstreamSession },
        body: rpc("tools/call", 3, { name: "echo" }),
      });
      assert.strictEqual(httpAfterReload.status, 200);

      // Post-startup orphan reaping consumes mcp-gateway.json and stops ONLY the unrecorded orphan socket.
      yield* gateway2.reapOrphanKeepers!;
      assert.isFalse(NodeFS.existsSync(persistedPath));
      assert.isFalse(NodeFS.existsSync(orphanSock));

      // Kept agent calls stdio MCP with pre-restart MCP-Session-Id -> 200 on the EXACT SAME subprocess PID!
      const stdioAfterReload = yield* call(handler2, "/mcp/up/~local", {
        bearer: "session-a",
        headers: { "mcp-session-id": stdioSessionId },
        body: rpc("tools/call", 4, { name: "ping" }),
      });
      assert.strictEqual(stdioAfterReload.status, 200);
      const body2 = yield* Effect.promise(() => stdioAfterReload.text());
      assert.strictEqual(/pid:(\d+)/.exec(body2)?.[1], pidBeforeReload);

      // Explicit non-kept teardown cleans up the stdio keeper cleanly.
      yield* gateway2.forgetThread(threadA);
      assert.strictEqual(
        (yield* call(handler2, "/mcp/up/~local", {
          bearer: "session-a",
          headers: { "mcp-session-id": stdioSessionId },
          body: rpc("tools/call", 5, { name: "ping" }),
        })).status,
        404,
      );
    }).pipe(Effect.scoped),
);

it.live(
  "preserves CommandRelay shared stdio routes, multi-client keeper PIDs, and uninitialized routes across crashed boots and back-to-back reloads",
  () =>
    Effect.gen(function* () {
      if ((yield* HostProcess.Platform) === "win32") return;
      const serverConfigLayer = ServerConfig.layerTest(process.cwd(), {
        prefix: "t3-command-relay-reload-",
      });
      const baseInfra = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer);
      const configCtx = yield* Layer.build(serverConfigLayer.pipe(Layer.provide(baseInfra)));
      const config = Context.get(configCtx, ServerConfig.ServerConfig);
      const keeperScript = writeFakeStdioKeeper(config.stateDir);
      const keeperEnv = {
        ...process.env,
        T3CODE_KEEP_SESSIONS: "1",
        T3CODE_SESSION_KEEPER_PATH: keeperScript,
        XDG_RUNTIME_DIR: config.stateDir,
      };
      const fixedConfig = Layer.succeed(ServerConfig.ServerConfig, config);
      let nextUnit = 0;
      const stoppedUnits: Array<string> = [];
      const stubAgentScopeLayer = Layer.succeed(
        AgentScope.AgentScope,
        AgentScope.AgentScope.of({
          wrap: (input) =>
            Effect.sync(() => ({
              command: input.command,
              args: input.args,
              unit: `t3-test-mcp-unit-${++nextUnit}.scope`,
            })),
          oomKilled: () => Effect.succeed(false),
          stop: (unit) =>
            Effect.sync(() => {
              stoppedUnits.push(unit);
            }),
          hold: () => Effect.void,
          kill: () => Effect.succeed(false),
          controlGroups: Effect.undefined,
          clear: () => Effect.void,
        }),
      );
      const makeInstance = () => {
        const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
        const layerStores = Layer.mergeAll(
          layerDatabase,
          EventStore.layer.pipe(Layer.provide(layerDatabase)),
          ProjectionStore.layer.pipe(Layer.provide(layerDatabase), Layer.provide(NodeCrypto.layer)),
        );
        const layerEventSink = EventSink.layer.pipe(Layer.provideMerge(layerStores));
        const keeperLayer = SessionKeeper.layer.pipe(
          Layer.provide(ProviderContinuationRequests.layer),
        );
        const gatewayAndRelay = CommandRelay.layer.pipe(
          Layer.provideMerge(McpGateway.layer),
          Layer.provideMerge(McpClientOAuth.layer),
          Layer.provide(ServerSecretStore.layer),
          Layer.provide(keeperLayer),
          Layer.provide(stubAgentScopeLayer),
          Layer.provide(fixedConfig),
          Layer.provide(baseInfra),
        );
        return Layer.mergeAll(
          gatewayAndRelay,
          layerEventSink,
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
        ).pipe(Layer.provide(Layer.succeed(HostProcess.Environment, keeperEnv)));
      };

      const stdioScript = `
        let buf = "";
        process.stdin.setEncoding("utf8").on("data", (chunk) => {
          buf += chunk;
          const lines = buf.split("\\n");
          buf = lines.pop() ?? "";
          for (const line of lines) {
            if (!line) continue;
            const m = JSON.parse(line);
            if (m.method === "initialize") {
              process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { protocolVersion: "2025-06-18", capabilities: { tools: {} } } }) + "\\n");
            } else if (m.method === "tools/list") {
              process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { tools: [{ name: "ping" }] } }) + "\\n");
            } else if (m.method === "tools/call") {
              process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { content: [{ type: "text", text: "pid:" + process.pid }] } }) + "\\n");
            }
          }
        });
      `;
      const counterServer: ResolvedMcpServer = {
        name: "counter" as ResolvedMcpServer["name"],
        transport: {
          type: "stdio",
          command: process.execPath,
          args: ["-e", stdioScript],
          env: [{ name: "SHARED_SECRET", value: "shared-secret-value-1", sensitive: true }],
        },
      };
      const lazyServer: ResolvedMcpServer = {
        name: "lazy" as ResolvedMcpServer["name"],
        transport: {
          type: "stdio",
          command: process.execPath,
          args: ["-e", stdioScript],
          env: [{ name: "LAZY_SECRET", value: "lazy-secret-value-2", sensitive: true }],
        },
      };
      const servers: ReadonlyArray<ResolvedMcpServer> = [counterServer, lazyServer];
      const rpc = (method: string, id = 1, params?: object) =>
        JSON.stringify({ jsonrpc: "2.0", id, method, ...(params ? { params } : {}) });

      const sessionConfig: McpProviderSessionConfig = {
        environmentId: EnvironmentId.make("environment"),
        threadId: threadA,
        providerSessionId: "credential-a",
        providerInstanceId: claude,
        endpoint: "http://127.0.0.1:3773/mcp",
        authorizationHeader: "Bearer session-a",
        browserToolsAvailable: false,
        tools: agentTools(servers, []),
      };
      const commandHost = {
        agent: "codex",
        cwd: config.stateDir,
        environment: keeperEnv,
      };

      // Server 1: relay both servers, initialize two clients on counter, leave lazy uninitialized.
      const services1 = yield* Layer.build(makeInstance());
      yield* seedThreads.pipe(Effect.provide(services1));
      const gateway1 = Context.get(services1, McpGateway.McpGateway);
      const relay1 = Context.get(services1, CommandRelay.CommandRelay);
      yield* gateway1.route({
        enabled: true,
        providerInstanceId: claude,
        threadId: threadA,
        credentialId: "credential-a",
        endpoint: sessionConfig.endpoint,
        authorizationHeader: sessionConfig.authorizationHeader,
        tools: agentTools(servers, []),
      });
      const relayed1 = yield* relay1.relay(sessionConfig, commandHost);
      const counterUrl = relayed1.tools!.servers.find((s) => s.name === "counter")!;
      const lazyUrl = relayed1.tools!.servers.find((s) => s.name === "lazy")!;
      if (counterUrl.transport.type !== "http" || lazyUrl.transport.type !== "http") {
        return assert.fail("expected relayed http transports");
      }
      const counterPath = new URL(counterUrl.transport.url).pathname;
      const lazyPath = new URL(lazyUrl.transport.url).pathname;

      const { handler: handler1 } = yield* handlerFor(services1, { servers });
      const initClient1 = yield* call(handler1, counterPath, {
        bearer: "session-a",
        body: rpc("initialize", 1),
      });
      assert.strictEqual(initClient1.status, 200);
      const client1Session = initClient1.headers.get("mcp-session-id")!;
      const call1 = yield* call(handler1, counterPath, {
        bearer: "session-a",
        headers: { "mcp-session-id": client1Session },
        body: rpc("tools/call", 2, { name: "ping" }),
      });
      const pid1 = /pid:(\d+)/.exec(yield* Effect.promise(() => call1.text()))?.[1] ?? "";
      assert.isAbove(Number(pid1), 0);

      const initClient2 = yield* call(handler1, counterPath, {
        bearer: "session-a",
        body: rpc("initialize", 1),
      });
      assert.strictEqual(initClient2.status, 200);
      const client2Session = initClient2.headers.get("mcp-session-id")!;
      assert.notStrictEqual(client1Session, client2Session);
      const call2 = yield* call(handler1, counterPath, {
        bearer: "session-a",
        headers: { "mcp-session-id": client2Session },
        body: rpc("tools/call", 2, { name: "ping" }),
      });
      const pid2 = /pid:(\d+)/.exec(yield* Effect.promise(() => call2.text()))?.[1] ?? "";
      assert.isAbove(Number(pid2), 0);
      assert.notStrictEqual(pid1, pid2);

      // Detach for reload: verify zero secrets in mcp-gateway.json and both shared routes persisted.
      yield* gateway1.detachForReload!(new Set([threadA]));
      const persistedPath = NodePath.join(config.stateDir, "kept-sessions", "mcp-gateway.json");
      const persistedRaw = NodeFS.readFileSync(persistedPath, "utf8");
      assert.notInclude(persistedRaw, "shared-secret-value-1");
      assert.notInclude(persistedRaw, "lazy-secret-value-2");
      assert.notInclude(persistedRaw, "session-a");
      const persistedJson = JSON.parse(persistedRaw) as {
        version: 1;
        bindings: Array<{
          threadId: string;
          credentialId: string;
          providerInstanceId: string;
          routed: Array<string>;
          sessions: Record<string, Array<string>>;
          signInRequired: Array<string>;
          stdio: Array<unknown>;
          sharedStdio?: Array<{
            id: string;
            server: { name: string };
            clients: Array<{ socket: string | null; unit: string | null }>;
          }>;
        }>;
      };
      const sharedClients = (persistedJson.bindings[0]?.sharedStdio ?? []).flatMap(
        (entry) => entry.clients,
      );
      const sharedSockets = sharedClients
        .map((client) => client.socket)
        .filter((socket): socket is string => socket !== null);
      const sharedUnits = sharedClients
        .map((client) => client.unit)
        .filter((unit): unit is string => unit !== null);
      assert.lengthOf(sharedSockets, 2);
      assert.lengthOf(sharedUnits, 2);

      // Unrecorded orphan socket must survive crashed boots and be reaped after healthy startup.
      const orphanSock = gateway1.stdioSocketFor!("~shared-orphan");
      const orphanChild = spawnNative(
        keeperScript,
        [
          "launch",
          orphanSock,
          "--",
          keeperScript,
          "serve",
          orphanSock,
          "--",
          process.execPath,
          "-e",
          stdioScript,
        ],
        { detached: true, stdio: ["pipe", "pipe", "ignore"] },
      );
      const orphanConn = connectStdio(orphanChild, () => {}, { socket: orphanSock, unit: null });
      yield* Effect.promise(() =>
        orphanConn.ask({ jsonrpc: "2.0", id: 99, method: "initialize", params: {} }),
      );
      assert.isTrue(yield* Effect.promise(() => orphanConn.detach!()));

      // Two repeated crashed boots preserve mcp-gateway.json and both shared client sockets.
      for (let attempt = 1; attempt <= 2; attempt += 1) {
        yield* Effect.scoped(
          Effect.gen(function* () {
            const crashedCtx = yield* Layer.build(makeInstance());
            assert.isTrue(Context.get(crashedCtx, McpGateway.McpGateway).hasPendingKept?.());
          }),
        );
        assert.isTrue(NodeFS.existsSync(persistedPath));
        for (const sock of sharedSockets) {
          assert.isTrue(NodeFS.existsSync(sock));
        }
        assert.isTrue(NodeFS.existsSync(orphanSock));
      }

      // Back-to-back reload of an unhydrated pendingKeptBindings entry must NOT call agentScope.stop
      // on its preserved units when the gateway scope finalizes, while non-preserved pending entries
      // still stop their units.
      const unpreservedUnit = "t3-test-unpreserved-pending.scope";
      NodeFS.writeFileSync(
        persistedPath,
        JSON.stringify({
          ...persistedJson,
          bindings: [
            ...persistedJson.bindings,
            {
              threadId: threadB,
              credentialId: "credential-b-unpreserved",
              providerInstanceId: claude,
              routed: [],
              sessions: {},
              signInRequired: [],
              stdio: [
                {
                  id: "~unpreserved",
                  server: { name: "counter", fromClaude: false },
                  socket: null,
                  unit: unpreservedUnit,
                  sessionId: "unpreserved-session",
                  initialized: true,
                  stateless: false,
                  pages: {},
                  pending: [],
                },
              ],
            },
          ],
        }),
      );
      yield* Effect.scoped(
        Effect.gen(function* () {
          const unhydratedCtx = yield* Layer.build(makeInstance());
          const unhydratedGateway = Context.get(unhydratedCtx, McpGateway.McpGateway);
          assert.isTrue(unhydratedGateway.hasPendingKept?.());
          yield* unhydratedGateway.detachForReload!(new Set([threadA]));
        }),
      );
      for (const unit of sharedUnits) {
        assert.notInclude(stoppedUnits, unit);
      }
      assert.include(stoppedUnits, unpreservedUnit);
      for (const sock of sharedSockets) {
        assert.isTrue(NodeFS.existsSync(sock));
      }

      // Server 2: hydrate, promote via same-credential route + relay, reap orphans, and verify both clients + lazy route.
      const services2 = yield* Layer.build(makeInstance());
      yield* seedThreads.pipe(Effect.provide(services2));
      const gateway2 = Context.get(services2, McpGateway.McpGateway);
      const relay2 = Context.get(services2, CommandRelay.CommandRelay);
      const { handler: handler2 } = yield* handlerFor(services2, { servers });

      // Lazy hydration via HTTP request before explicit route/relay preserves pre-restart PIDs.
      const afterReload1 = yield* call(handler2, counterPath, {
        bearer: "session-a",
        headers: { "mcp-session-id": client1Session },
        body: rpc("tools/call", 3, { name: "ping" }),
      });
      assert.strictEqual(afterReload1.status, 200);
      assert.strictEqual(
        /pid:(\d+)/.exec(yield* Effect.promise(() => afterReload1.text()))?.[1],
        pid1,
      );

      // Same-credential route + CommandRelay.relay promotes kept binding and rebinds open without clobbering live clients.
      yield* gateway2.route({
        enabled: true,
        providerInstanceId: claude,
        threadId: threadA,
        credentialId: "credential-a",
        endpoint: sessionConfig.endpoint,
        authorizationHeader: sessionConfig.authorizationHeader,
        tools: agentTools(servers, []),
      });
      yield* relay2.relay(sessionConfig, commandHost);

      yield* gateway2.reapOrphanKeepers!;
      assert.isFalse(NodeFS.existsSync(persistedPath));
      assert.isFalse(NodeFS.existsSync(orphanSock));
      for (const sock of sharedSockets) {
        assert.isTrue(NodeFS.existsSync(sock));
      }

      const afterRebind2 = yield* call(handler2, counterPath, {
        bearer: "session-a",
        headers: { "mcp-session-id": client2Session },
        body: rpc("tools/call", 4, { name: "ping" }),
      });
      assert.strictEqual(afterRebind2.status, 200);
      assert.strictEqual(
        /pid:(\d+)/.exec(yield* Effect.promise(() => afterRebind2.text()))?.[1],
        pid2,
      );

      // Uninitialized 0-client route succeeds on its first initialize after reload.
      const lazyInit = yield* call(handler2, lazyPath, {
        bearer: "session-a",
        body: rpc("initialize", 1),
      });
      assert.strictEqual(lazyInit.status, 200);
      const lazySession = lazyInit.headers.get("mcp-session-id")!;
      assert.isDefined(lazySession);
      const lazyCall = yield* call(handler2, lazyPath, {
        bearer: "session-a",
        headers: { "mcp-session-id": lazySession },
        body: rpc("tools/call", 2, { name: "ping" }),
      });
      assert.strictEqual(lazyCall.status, 200);
      const lazyPid = /pid:(\d+)/.exec(yield* Effect.promise(() => lazyCall.text()))?.[1] ?? "";
      assert.isAbove(Number(lazyPid), 0);

      // Back-to-back reload (Server 2 -> Server 3) preserves all three live shared clients!
      yield* gateway2.detachForReload!(new Set([threadA]));
      const services3 = yield* Layer.build(makeInstance());
      yield* seedThreads.pipe(Effect.provide(services3));
      const gateway3 = Context.get(services3, McpGateway.McpGateway);
      const { handler: handler3 } = yield* handlerFor(services3, { servers });

      const afterReload3Client1 = yield* call(handler3, counterPath, {
        bearer: "session-a",
        headers: { "mcp-session-id": client1Session },
        body: rpc("tools/call", 5, { name: "ping" }),
      });
      assert.strictEqual(afterReload3Client1.status, 200);
      assert.strictEqual(
        /pid:(\d+)/.exec(yield* Effect.promise(() => afterReload3Client1.text()))?.[1],
        pid1,
      );
      const afterReload3Lazy = yield* call(handler3, lazyPath, {
        bearer: "session-a",
        headers: { "mcp-session-id": lazySession },
        body: rpc("tools/call", 6, { name: "ping" }),
      });
      assert.strictEqual(afterReload3Lazy.status, 200);
      assert.strictEqual(
        /pid:(\d+)/.exec(yield* Effect.promise(() => afterReload3Lazy.text()))?.[1],
        lazyPid,
      );

      // Non-kept teardown stops all kept shared client sockets cleanly.
      yield* gateway3.forgetThread(threadA);
      assert.strictEqual(
        (yield* call(handler3, counterPath, {
          bearer: "session-a",
          headers: { "mcp-session-id": client1Session },
          body: rpc("tools/call", 7, { name: "ping" }),
        })).status,
        404,
      );
    }).pipe(Effect.scoped),
);

it.live(
  "preserves fromClaude: true stdio routes across two consecutive smooth reloads even when absent from T3 settings",
  () =>
    Effect.gen(function* () {
      if ((yield* HostProcess.Platform) === "win32") return;
      const serverConfigLayer = ServerConfig.layerTest(process.cwd(), {
        prefix: "t3-mcp-from-claude-reload-",
      });
      const baseInfra = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer);
      const configCtx = yield* Layer.build(serverConfigLayer.pipe(Layer.provide(baseInfra)));
      const config = Context.get(configCtx, ServerConfig.ServerConfig);
      const keeperScript = writeFakeStdioKeeper(config.stateDir);
      const keeperEnv = {
        ...process.env,
        T3CODE_KEEP_SESSIONS: "1",
        T3CODE_SESSION_KEEPER_PATH: keeperScript,
        XDG_RUNTIME_DIR: config.stateDir,
      };
      const fixedConfig = Layer.succeed(ServerConfig.ServerConfig, config);
      const makeInstance = () => {
        const layerDatabase = SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer));
        const layerStores = Layer.mergeAll(
          layerDatabase,
          EventStore.layer.pipe(Layer.provide(layerDatabase)),
          ProjectionStore.layer.pipe(Layer.provide(layerDatabase), Layer.provide(NodeCrypto.layer)),
        );
        const layerEventSink = EventSink.layer.pipe(Layer.provideMerge(layerStores));
        return Layer.mergeAll(
          McpGateway.layer.pipe(
            Layer.provideMerge(McpClientOAuth.layer),
            Layer.provide(ServerSecretStore.layer),
            Layer.provide(
              SessionKeeper.layer.pipe(Layer.provide(ProviderContinuationRequests.layer)),
            ),
            Layer.provide(fixedConfig),
            Layer.provide(baseInfra),
          ),
          layerEventSink,
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
        ).pipe(Layer.provide(Layer.succeed(HostProcess.Environment, keeperEnv)));
      };

      const stdioScript = `
        let buf = "";
        process.stdin.setEncoding("utf8").on("data", (chunk) => {
          buf += chunk;
          const lines = buf.split("\\n");
          buf = lines.pop() ?? "";
          for (const line of lines) {
            if (!line) continue;
            const m = JSON.parse(line);
            if (m.method === "initialize") {
              process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { capabilities: { tools: {} } } }) + "\\n");
            } else if (m.method === "tools/call") {
              process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { content: [{ type: "text", text: "pid:" + process.pid }] } }) + "\\n");
            }
          }
        });
      `;
      const rpc = (method: string, id = 1, params?: object) =>
        JSON.stringify({ jsonrpc: "2.0", id, method, ...(params ? { params } : {}) });

      // Start a live keeper-backed stdio server and detach it to simulate a pre-upgrade d563a6d34a3 Claude-only route.
      const bootCtx = yield* Layer.build(makeInstance());
      const sock = Context.get(bootCtx, McpGateway.McpGateway).stdioSocketFor!("~claude-only");
      const child = spawnNative(
        keeperScript,
        [
          "launch",
          sock,
          "--",
          keeperScript,
          "serve",
          sock,
          "--",
          process.execPath,
          "-e",
          stdioScript,
        ],
        { detached: true, stdio: ["pipe", "pipe", "ignore"] },
      );
      const conn = connectStdio(child, () => {}, { socket: sock, unit: null });
      yield* Effect.promise(() =>
        conn.ask({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} }),
      );
      const initReply = yield* Effect.promise(() =>
        conn.ask({ jsonrpc: "2.0", id: 2, method: "tools/call", params: { name: "ping" } }),
      );
      const originalPid = /pid:(\d+)/.exec(JSON.stringify(initReply))?.[1] ?? "";
      assert.isAbove(Number(originalPid), 0);
      assert.isTrue(yield* Effect.promise(() => conn.detach!()));

      const recordsDir = NodePath.join(config.stateDir, "kept-sessions");
      const persistedPath = NodePath.join(recordsDir, "mcp-gateway.json");
      NodeFS.mkdirSync(recordsDir, { recursive: true });
      // Seed exact pre-upgrade d563a6d34a3 format (no sharedStdio field) with fromClaude: true.
      NodeFS.writeFileSync(
        persistedPath,
        JSON.stringify({
          version: 1,
          bindings: [
            {
              threadId: threadA,
              credentialId: "credential-a",
              providerInstanceId: claude,
              routed: [],
              sessions: {},
              signInRequired: [],
              stdio: [
                {
                  id: "~claude-only",
                  server: { name: "claude-only-mcp", fromClaude: true },
                  socket: sock,
                  unit: null,
                  sessionId: "claude-only-session-1",
                  initialized: true,
                  stateless: false,
                  pages: {},
                  pending: [],
                },
              ],
            },
          ],
        }),
      );

      // Server 1: hydrates with EMPTY T3 settings servers, verifies HTTP 200 on original PID, then detaches for reload #2.
      const services1 = yield* Layer.build(makeInstance());
      yield* seedThreads.pipe(Effect.provide(services1));
      const gateway1 = Context.get(services1, McpGateway.McpGateway);
      const { handler: handler1 } = yield* handlerFor(services1, { servers: [] });
      const res1 = yield* call(handler1, "/mcp/up/~claude-only", {
        bearer: "session-a",
        headers: { "mcp-session-id": "claude-only-session-1" },
        body: rpc("tools/call", 3, { name: "ping" }),
      });
      assert.strictEqual(res1.status, 200);
      assert.strictEqual(
        /pid:(\d+)/.exec(yield* Effect.promise(() => res1.text()))?.[1],
        originalPid,
      );

      yield* gateway1.detachForReload!(new Set([threadA]));
      const afterFirstDetach = JSON.parse(NodeFS.readFileSync(persistedPath, "utf8")) as {
        bindings: Array<{
          stdio: Array<{ server: { name: string; fromClaude?: boolean } }>;
          sharedStdio?: unknown;
        }>;
      };
      assert.strictEqual(afterFirstDetach.bindings[0]?.stdio[0]?.server.fromClaude, true);
      assert.isUndefined(afterFirstDetach.bindings[0]?.sharedStdio);

      // Server 2: second consecutive reload STILL hydrates fromClaude: true without T3 settings and hits original PID.
      const services2 = yield* Layer.build(makeInstance());
      yield* seedThreads.pipe(Effect.provide(services2));
      const gateway2 = Context.get(services2, McpGateway.McpGateway);
      const { handler: handler2 } = yield* handlerFor(services2, { servers: [] });
      const res2 = yield* call(handler2, "/mcp/up/~claude-only", {
        bearer: "session-a",
        headers: { "mcp-session-id": "claude-only-session-1" },
        body: rpc("tools/call", 4, { name: "ping" }),
      });
      assert.strictEqual(res2.status, 200);
      assert.strictEqual(
        /pid:(\d+)/.exec(yield* Effect.promise(() => res2.text()))?.[1],
        originalPid,
      );

      yield* gateway2.forgetThread(threadA);
    }).pipe(Effect.scoped),
);
