import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ORCHESTRATION_PROTOCOL_VERSION } from "@t3tools/contracts/environment";
import {
  QUIC_RPC_STREAM_PATH,
  QUIC_RPC_TICKET_HEADER,
  type QuicRpcStreamEvent,
  type QuicRpcStreamOpenRequest,
} from "@t3tools/contracts/quicTransport";
import { WS_METHODS, WsRpcGroup } from "@t3tools/contracts/rpc";
import { type ServerConfig, ServerConfigStreamEvent } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import type { TerminalAttachStreamEvent } from "@t3tools/contracts/terminal";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as HttpClient from "effect/http/HttpClient";
import * as Rpc from "effect/rpc/Rpc";
import * as RpcClient from "effect/rpc/RpcClient";
import * as RpcGroup from "effect/rpc/RpcGroup";
import * as RpcSerialization from "effect/rpc/RpcSerialization";
import * as Socket from "effect/socket/Socket";

import {
  AVAILABLE_CONNECTION_STATE,
  BearerConnectionTarget,
  type PreparedConnection,
  type SupervisorConnectionState,
} from "../connection/model.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import * as ClientCapabilities from "../platform/capabilities.ts";
import { subscribeDedicatedTerminalWithFallback } from "../state/terminalSocket.ts";
import { makeProtocolQuicStreams } from "./quicProtocol.ts";
import * as RpcSession from "./session.ts";

const ENVIRONMENT_ID = EnvironmentId.make("env-quic-proto");
const TUNNEL_KEY = `papa.example.ts.net:3773:${"a".repeat(64)}`;
const encodeConfigEvent = Schema.encodeSync(Schema.toCodecJson(ServerConfigStreamEvent));

const TestRpcGroup = RpcGroup.make(
  Rpc.make(WS_METHODS.serverProbe, {
    payload: Schema.Struct({}),
    success: Schema.Struct({ ok: Schema.Boolean }),
  }),
  Rpc.make(WS_METHODS.projectsReadFile, {
    payload: Schema.Struct({ path: Schema.String }),
    success: Schema.Struct({ content: Schema.String }),
  }),
  Rpc.make(WS_METHODS.subscribeServerConfig, {
    payload: Schema.Struct({}),
    success: Schema.Struct({ rev: Schema.Number }),
    stream: true,
  }),
  Rpc.make(WS_METHODS.terminalAttach, {
    payload: Schema.Struct({ id: Schema.String }),
    success: Schema.Struct({ chunk: Schema.String }),
    stream: true,
  }),
  Rpc.make("orchestration.getTurnDiff", {
    payload: Schema.Struct({ threadId: Schema.String }),
    success: Schema.Struct({ diff: Schema.String }),
  }),
  Rpc.make("orchestration.subscribeThread", {
    payload: Schema.Struct({ threadId: Schema.String }),
    success: Schema.Struct({ delta: Schema.String }),
    stream: true,
  }),
);

const PREPARED_QUIC_CONNECTION: PreparedConnection = {
  environmentId: ENVIRONMENT_ID,
  label: "Papa",
  target: new BearerConnectionTarget({
    environmentId: ENVIRONMENT_ID,
    label: "Papa",
    connectionId: "conn-quic",
  }),
  httpBaseUrl: "http://127.0.0.1:41234",
  socketUrl: `ws://127.0.0.1:41234/ws?orchestrationProtocol=${ORCHESTRATION_PROTOCOL_VERSION}`,
  httpAuthorization: { _tag: "Bearer", token: "secret-token" },
  quicRpc: {
    tunnelKey: TUNNEL_KEY,
    httpBaseUrl: "https://papa.example.ts.net",
  },
  descriptor: {
    environmentId: ENVIRONMENT_ID,
    label: "Papa",
    platform: { os: "linux", arch: "x64" },
    serverVersion: "0.1.18",
    orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
    capabilities: {
      repositoryIdentity: true,
      dedicatedTerminalStream: true,
      quicTransport: {
        port: 3773,
        fingerprintSha256: "a".repeat(64),
        alpn: "t3-quic/2",
        adaptiveRedundancy: true,
        quicRpcStreams: true,
      },
    },
  },
};

const makeFakeQuicTransport = Effect.fn("test.makeFakeQuicTransport")(function* () {
  let nextStreamId = 1;
  const listeners = new Set<(event: QuicRpcStreamEvent) => void>();
  const opened: Array<{
    readonly streamId: number;
    readonly request: QuicRpcStreamOpenRequest;
    readonly decodedBody: { readonly _tag: string; readonly id: string; readonly tag?: string };
  }> = [];
  const openedQueue = yield* Queue.unbounded<number>();
  const closedStreamIds: Array<number> = [];

  const emit = (event: QuicRpcStreamEvent) => {
    for (const listener of listeners) {
      listener(event);
    }
  };

  const emitNdjson = (streamId: number, payload: unknown) => {
    emit({
      kind: "data",
      streamId,
      data: `${JSON.stringify(payload)}\n`,
    });
  };

  const transport: ClientCapabilities.QuicRpcTransportService = {
    available: true,
    openStream: (request) =>
      Effect.sync(() => {
        const streamId = nextStreamId++;
        const firstLine = request.body.trim().split("\n")[0] ?? "{}";
        opened.push({
          streamId,
          request,
          decodedBody: JSON.parse(firstLine) as {
            readonly _tag: string;
            readonly id: string;
            readonly tag?: string;
          },
        });
        Queue.offerUnsafe(openedQueue, streamId);
        return streamId;
      }),
    closeStream: (streamId) =>
      Effect.sync(() => {
        closedStreamIds.push(streamId);
      }),
    subscribeEvents: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
  };

  const awaitOpenedCount = Effect.fn("fakeQuicTransport.awaitOpenedCount")(function* (
    count: number,
  ) {
    while (opened.length < count) {
      yield* Queue.take(openedQueue);
    }
  });

  return { transport, opened, closedStreamIds, emit, emitNdjson, awaitOpenedCount };
});

describe("makeProtocolQuicStreams", () => {
  it.effect(
    "isolates concurrent logical lanes, lets actions finish while reads stall, and cancels only the interrupted stream",
    () =>
      Effect.gen(function* () {
        const fake = yield* makeFakeQuicTransport();
        let disconnects = 0;
        const disconnectedDeferred = yield* Deferred.make<void>();
        let inboundFrames = 0;
        let requestsSent = 0;

        const protocolLayer = Layer.effect(
          RpcClient.Protocol,
          makeProtocolQuicStreams({
            connection: PREPARED_QUIC_CONNECTION,
            tunnelKey: TUNNEL_KEY,
            transport: fake.transport,
            signer: Option.none(),
            remoteAuthorization: Option.none(),
            hooks: {
              onConnect: Effect.void,
              onDisconnect: Effect.sync(() => {
                disconnects += 1;
              }).pipe(Effect.andThen(Deferred.succeed(disconnectedDeferred, undefined))),
            },
            onInboundFrame: () => {
              inboundFrames += 1;
            },
            onRequestSent: () => {
              requestsSent += 1;
            },
          }),
        );

        const protocolContext = yield* Layer.build(protocolLayer);
        const client = yield* RpcClient.make(TestRpcGroup).pipe(Effect.provide(protocolContext));

        // 1. Start a slow read on rpc-reads that intentionally stalls.
        const slowReadFiber = yield* Effect.forkChild(
          client[WS_METHODS.projectsReadFile]({ path: "/slow.txt" }),
        );
        yield* fake.awaitOpenedCount(1);
        expect(fake.opened).toHaveLength(1);
        const readStream = fake.opened[0]!;
        expect(readStream.request.lane).toBe("rpc-reads");
        expect(readStream.request.path.startsWith(`${QUIC_RPC_STREAM_PATH}?`)).toBe(true);
        expect(readStream.request.headers.authorization).toBe("Bearer secret-token");
        expect(readStream.request.headers.host).toBe("papa.example.ts.net");
        expect(readStream.request.headers["x-forwarded-proto"]).toBe("https");

        // 2. Send a high-priority action on rpc-actions while the read is still blocked.
        const actionFiber = yield* Effect.forkChild(client[WS_METHODS.serverProbe]({}));
        yield* fake.awaitOpenedCount(2);
        expect(fake.opened).toHaveLength(2);
        const actionStream = fake.opened[1]!;
        expect(actionStream.request.lane).toBe("rpc-actions");
        expect(actionStream.streamId).not.toBe(readStream.streamId);

        // Complete ONLY the action stream; it finishes immediately without waiting for the stalled read.
        fake.emit({ kind: "open", streamId: actionStream.streamId, status: 200 });
        fake.emitNdjson(actionStream.streamId, {
          _tag: "Exit",
          requestId: actionStream.decodedBody.id,
          exit: { _tag: "Success", value: { ok: true } },
        });
        fake.emit({ kind: "end", streamId: actionStream.streamId });

        expect(yield* Fiber.join(actionFiber)).toEqual({ ok: true });
        expect(inboundFrames).toBeGreaterThanOrEqual(1);
        expect(requestsSent).toBe(2);

        // Now complete the slow read independently.
        fake.emit({ kind: "open", streamId: readStream.streamId, status: 200 });
        fake.emitNdjson(readStream.streamId, {
          _tag: "Exit",
          requestId: readStream.decodedBody.id,
          exit: { _tag: "Success", value: { content: "loaded" } },
        });
        fake.emit({ kind: "end", streamId: readStream.streamId });
        expect(yield* Fiber.join(slowReadFiber)).toEqual({ content: "loaded" });

        // 3. Open two independent streaming subscriptions (rpc-config + rpc-terminal).
        const configReceived = yield* Queue.unbounded<number>();
        const terminalReceived = yield* Queue.unbounded<string>();

        const configFiber = yield* client[WS_METHODS.subscribeServerConfig]({}).pipe(
          Stream.runForEach((item) => Queue.offer(configReceived, item.rev)),
          Effect.forkChild,
        );
        const terminalFiber = yield* client[WS_METHODS.terminalAttach]({ id: "t-1" }).pipe(
          Stream.runForEach((item) => Queue.offer(terminalReceived, item.chunk)),
          Effect.forkChild,
        );
        yield* fake.awaitOpenedCount(4);

        expect(fake.opened).toHaveLength(4);
        const configStream = fake.opened[2]!;
        const terminalStream = fake.opened[3]!;
        expect(configStream.request.lane).toBe("rpc-config");
        expect(terminalStream.request.lane).toBe("rpc-terminal");

        fake.emit({ kind: "open", streamId: configStream.streamId, status: 200 });
        fake.emit({ kind: "open", streamId: terminalStream.streamId, status: 200 });

        fake.emitNdjson(configStream.streamId, {
          _tag: "Chunk",
          requestId: configStream.decodedBody.id,
          values: [{ rev: 1 }],
        });
        fake.emitNdjson(terminalStream.streamId, {
          _tag: "Chunk",
          requestId: terminalStream.decodedBody.id,
          values: [{ chunk: "hello" }],
        });

        expect(yield* Queue.take(configReceived)).toBe(1);
        expect(yield* Queue.take(terminalReceived)).toBe("hello");

        // Interrupt ONLY the terminal stream -> closeStream called only for terminalStream.
        yield* Fiber.interrupt(terminalFiber);
        expect(fake.closedStreamIds).toEqual([terminalStream.streamId]);

        // Sibling config stream continues receiving chunks cleanly.
        fake.emitNdjson(configStream.streamId, {
          _tag: "Chunk",
          requestId: configStream.decodedBody.id,
          values: [{ rev: 2 }],
        });
        expect(yield* Queue.take(configReceived)).toBe(2);

        // 4. Tunnel closed fails active streams and invokes onDisconnect.
        const configExitFiber = yield* Effect.forkChild(Fiber.await(configFiber));
        fake.emit({
          kind: "tunnel_closed",
          tunnelKey: TUNNEL_KEY,
          error: "network path lost",
        });
        const configExit = yield* Fiber.join(configExitFiber);
        expect(Exit.isFailure(configExit)).toBe(true);
        yield* Deferred.await(disconnectedDeferred);
        expect(disconnects).toBe(1);
      }).pipe(Effect.scoped),
  );

  it.effect(
    "preserves strict FIFO ordering for early native events and closes streams interrupted mid-open",
    () =>
      Effect.gen(function* () {
        const fake = yield* makeFakeQuicTransport();
        const releaseOpen1 = yield* Deferred.make<void>();
        const releaseOpen2 = yield* Deferred.make<void>();
        const open2Started = yield* Deferred.make<void>();
        let callIndex = 0;

        const delayedTransport: ClientCapabilities.QuicRpcTransportService = {
          ...fake.transport,
          openStream: (request) =>
            Effect.gen(function* () {
              const idx = ++callIndex;
              const streamId = yield* fake.transport.openStream(request);
              const entry = fake.opened.find((item) => item.streamId === streamId)!;
              if (idx === 1) {
                // Emit open + split NDJSON chunk BEFORE openStream resolves, then wait.
                const full = `${JSON.stringify({
                  _tag: "Exit",
                  requestId: entry.decodedBody.id,
                  exit: { _tag: "Success", value: { ok: true } },
                })}\n`;
                const split = Math.floor(full.length / 2);
                fake.emit({ kind: "open", streamId, status: 200 });
                fake.emit({ kind: "data", streamId, data: full.slice(0, split) });
                yield* Deferred.await(releaseOpen1);
                // Immediately enqueue the second half + end while Register runs.
                fake.emit({ kind: "data", streamId, data: full.slice(split) });
                fake.emit({ kind: "end", streamId });
              } else if (idx === 2) {
                yield* Deferred.succeed(open2Started, undefined);
                yield* Deferred.await(releaseOpen2);
              }
              return streamId;
            }),
        };

        const protocolLayer = Layer.effect(
          RpcClient.Protocol,
          makeProtocolQuicStreams({
            connection: PREPARED_QUIC_CONNECTION,
            tunnelKey: TUNNEL_KEY,
            transport: delayedTransport,
            signer: Option.none(),
            remoteAuthorization: Option.none(),
            hooks: { onConnect: Effect.void, onDisconnect: Effect.void },
          }),
        );

        const protocolContext = yield* Layer.build(protocolLayer);
        const client = yield* RpcClient.make(TestRpcGroup).pipe(Effect.provide(protocolContext));

        // 1. Early split NDJSON chunk + post-resolve tail must decode in exact FIFO order.
        const firstFiber = yield* Effect.forkChild(client[WS_METHODS.serverProbe]({}));
        yield* fake.awaitOpenedCount(1);
        yield* Deferred.succeed(releaseOpen1, undefined);
        expect(yield* Fiber.join(firstFiber)).toEqual({ ok: true });

        // 2. Interrupting while openStream is still pending must close the native stream once it resolves.
        const secondFiber = yield* Effect.forkChild(
          client[WS_METHODS.projectsReadFile]({ path: "/cancelled.txt" }),
        );
        yield* Deferred.await(open2Started);
        const stream2Id = fake.opened[1]!.streamId;
        yield* Fiber.interrupt(secondFiber);
        yield* Deferred.succeed(releaseOpen2, undefined);
        // Yield to let the late-open cleanup fiber run closeStream.
        yield* Effect.yieldNow;
        yield* Effect.yieldNow;
        expect(fake.closedStreamIds).toContain(stream2Id);
      }).pipe(Effect.scoped),
  );

  it.effect(
    "attaches x-t3-rpc-ticket for cookie-backed sessions and triggers onDisconnect on 401 ticket failure",
    () =>
      Effect.gen(function* () {
        const fake = yield* makeFakeQuicTransport();
        let rejectTicket = false;
        const disconnected = yield* Deferred.make<void>();
        const cookieConnection: PreparedConnection = {
          ...PREPARED_QUIC_CONNECTION,
          httpBaseUrl: "https://papa.example.ts.net",
          httpAuthorization: null,
        };
        const transportWithCookieTicket: ClientCapabilities.QuicRpcTransportService = {
          ...fake.transport,
          resolveCookieRpcTicket: (httpBaseUrl) =>
            rejectTicket
              ? Effect.fail(
                  new ClientCapabilities.QuicRpcTransportError({
                    message: "Unauthorized",
                    cause: { status: 401 },
                  }),
                )
              : Effect.succeed(`ticket-for-${httpBaseUrl}`),
        };

        const protocolLayer = Layer.effect(
          RpcClient.Protocol,
          makeProtocolQuicStreams({
            connection: cookieConnection,
            tunnelKey: TUNNEL_KEY,
            transport: transportWithCookieTicket,
            signer: Option.none(),
            remoteAuthorization: Option.none(),
            hooks: {
              onConnect: Effect.void,
              onDisconnect: Deferred.succeed(disconnected, undefined).pipe(Effect.asVoid),
            },
          }),
        );

        const protocolContext = yield* Layer.build(protocolLayer);
        const client = yield* RpcClient.make(TestRpcGroup).pipe(Effect.provide(protocolContext));

        const probeFiber = yield* Effect.forkChild(client[WS_METHODS.serverProbe]({}));
        yield* fake.awaitOpenedCount(1);
        const stream = fake.opened[0]!;
        expect(stream.request.headers[QUIC_RPC_TICKET_HEADER]).toBe(
          "ticket-for-https://papa.example.ts.net",
        );
        expect(stream.request.headers.authorization).toBeUndefined();

        fake.emit({ kind: "open", streamId: stream.streamId, status: 200 });
        fake.emitNdjson(stream.streamId, {
          _tag: "Exit",
          requestId: stream.decodedBody.id,
          exit: { _tag: "Success", value: { ok: true } },
        });
        fake.emit({ kind: "end", streamId: stream.streamId });
        expect(yield* Fiber.join(probeFiber)).toEqual({ ok: true });

        rejectTicket = true;
        const failExit = yield* Effect.exit(client[WS_METHODS.serverProbe]({}));
        expect(Exit.isFailure(failExit)).toBe(true);
        yield* Deferred.await(disconnected);
      }).pipe(Effect.scoped),
  );

  it.effect(
    "routes pooled RPC channels by affiliation, retries once on reclaimRequired, and falls back when disabled",
    () =>
      Effect.gen(function* () {
        const fake = yield* makeFakeQuicTransport();
        const pooledConnection: PreparedConnection = {
          ...PREPARED_QUIC_CONNECTION,
          quicRpc: {
            tunnelKey: TUNNEL_KEY,
            httpBaseUrl: "https://papa.example.ts.net",
            quicChannelPool: true,
          },
        };

        const protocolLayer = Layer.effect(
          RpcClient.Protocol,
          makeProtocolQuicStreams({
            connection: pooledConnection,
            tunnelKey: TUNNEL_KEY,
            transport: fake.transport,
            signer: Option.none(),
            remoteAuthorization: Option.none(),
            hooks: { onConnect: Effect.void, onDisconnect: Effect.void },
          }),
        );
        const protocolContext = yield* Layer.build(protocolLayer);
        const client = yield* RpcClient.make(TestRpcGroup).pipe(Effect.provide(protocolContext));

        // 1. Global control RPC goes to channel 0 with claim: true, then warm reuse claim: false
        const g1Fiber = yield* Effect.forkChild(client[WS_METHODS.serverProbe]({}));
        yield* fake.awaitOpenedCount(1);
        const g1 = fake.opened[0]!;
        expect(g1.request.channel).toEqual({
          channelId: 0,
          scope: "global",
          purpose: "control",
          claim: true,
          priority: 115,
        });
        fake.emit({ kind: "open", streamId: g1.streamId, status: 200 });
        fake.emitNdjson(g1.streamId, {
          _tag: "Exit",
          requestId: g1.decodedBody.id,
          exit: { _tag: "Success", value: { ok: true } },
        });
        fake.emit({ kind: "end", streamId: g1.streamId });
        expect(yield* Fiber.join(g1Fiber)).toEqual({ ok: true });

        // 2. Chat history RPC on thread-A claims channel 32, then second call reuses channel 32
        const h1Fiber = yield* Effect.forkChild(
          client["orchestration.getTurnDiff"]({ threadId: "thread-A" }),
        );
        yield* fake.awaitOpenedCount(2);
        const h1 = fake.opened[1]!;
        expect(h1.request.channel).toEqual({
          channelId: 32,
          scope: "chat",
          purpose: "history",
          threadId: "thread-A",
          claim: true,
          priority: 60,
        });
        fake.emit({ kind: "open", streamId: h1.streamId, status: 200 });
        fake.emitNdjson(h1.streamId, {
          _tag: "Exit",
          requestId: h1.decodedBody.id,
          exit: { _tag: "Success", value: { diff: "diff-1" } },
        });
        fake.emit({ kind: "end", streamId: h1.streamId });
        expect(yield* Fiber.join(h1Fiber)).toEqual({ diff: "diff-1" });

        // 3. Hot reuse hits reclaimRequired before RESP_HEAD -> transparently retries ONCE with claim: true
        const h2Fiber = yield* Effect.forkChild(
          client["orchestration.getTurnDiff"]({ threadId: "thread-A" }),
        );
        yield* fake.awaitOpenedCount(3);
        const h2Attempt1 = fake.opened[2]!;
        expect(h2Attempt1.request.channel?.channelId).toBe(32);
        expect(h2Attempt1.request.channel?.claim).toBe(false);

        fake.emit({
          kind: "error",
          streamId: h2Attempt1.streamId,
          error: "channel unaffiliated",
          reclaimRequired: true,
        });

        yield* fake.awaitOpenedCount(4);
        const h2Attempt2 = fake.opened[3]!;
        expect(h2Attempt2.request.channel?.channelId).toBe(32);
        expect(h2Attempt2.request.channel?.claim).toBe(true);
        fake.emit({ kind: "open", streamId: h2Attempt2.streamId, status: 200 });
        fake.emitNdjson(h2Attempt2.streamId, {
          _tag: "Exit",
          requestId: h2Attempt2.decodedBody.id,
          exit: { _tag: "Success", value: { diff: "diff-2" } },
        });
        fake.emit({ kind: "end", streamId: h2Attempt2.streamId });
        expect(yield* Fiber.join(h2Fiber)).toEqual({ diff: "diff-2" });

        // 4. Never retries after RESP_HEAD (open) has already arrived (non-idempotent invariant)
        const h3Fiber = yield* Effect.forkChild(
          client["orchestration.getTurnDiff"]({ threadId: "thread-A" }),
        );
        yield* fake.awaitOpenedCount(5);
        const h3 = fake.opened[4]!;
        fake.emit({ kind: "open", streamId: h3.streamId, status: 200 });
        fake.emit({
          kind: "error",
          streamId: h3.streamId,
          error: "late error",
          reclaimRequired: true,
        });
        const h3Exit = yield* Fiber.await(h3Fiber);
        expect(Exit.isFailure(h3Exit)).toBe(true);
        expect(fake.opened).toHaveLength(5);

        // 5. Concurrent subscriptions on different chats get distinct channelIds; interrupting one spares the other
        const subAQueue = yield* Queue.unbounded<string>();
        const subBQueue = yield* Queue.unbounded<string>();
        const subAFiber = yield* client["orchestration.subscribeThread"]({
          threadId: "thread-A",
        }).pipe(
          Stream.runForEach((item) => Queue.offer(subAQueue, item.delta)),
          Effect.forkChild,
        );
        const subBFiber = yield* client["orchestration.subscribeThread"]({
          threadId: "thread-B",
        }).pipe(
          Stream.runForEach((item) => Queue.offer(subBQueue, item.delta)),
          Effect.forkChild,
        );
        yield* fake.awaitOpenedCount(7);
        const subA = fake.opened[5]!;
        const subB = fake.opened[6]!;
        expect(subA.request.channel?.scope).toBe("chat");
        expect(subB.request.channel?.scope).toBe("chat");
        expect(subA.request.channel?.channelId).not.toBe(subB.request.channel?.channelId);

        fake.emit({ kind: "open", streamId: subA.streamId, status: 200 });
        fake.emit({ kind: "open", streamId: subB.streamId, status: 200 });
        yield* Fiber.interrupt(subAFiber);
        expect(fake.closedStreamIds).toEqual([subA.streamId]);

        fake.emitNdjson(subB.streamId, {
          _tag: "Chunk",
          requestId: subB.decodedBody.id,
          values: [{ delta: "still-alive" }],
        });
        expect(yield* Queue.take(subBQueue)).toBe("still-alive");
        yield* Fiber.interrupt(subBFiber);
      }).pipe(Effect.scoped),
  );
});

describe("RpcSessionFactory zero-WebSocket QUIC transport", () => {
  it.effect("uses QUIC RPC streams with zero WebSocket creation when quicRpc is active", () =>
    Effect.gen(function* () {
      const fake = yield* makeFakeQuicTransport();
      let webSocketCalls = 0;

      const wsCtorLayer = Layer.succeed(Socket.WebSocketConstructor, () => {
        webSocketCalls += 1;
        throw new Error("WebSocket must NOT be constructed when QUIC RPC is active");
      });

      const openedConfig = yield* Deferred.make<{
        readonly streamId: number;
        readonly requestId: string;
      }>();

      const fakeWithHook: ClientCapabilities.QuicRpcTransportService = {
        ...fake.transport,
        openStream: (request) =>
          fake.transport.openStream(request).pipe(
            Effect.tap((streamId) => {
              const entry = fake.opened.find((item) => item.streamId === streamId);
              if (entry?.decodedBody.tag === WS_METHODS.subscribeServerConfig) {
                return Deferred.succeed(openedConfig, {
                  streamId,
                  requestId: entry.decodedBody.id,
                });
              }
              return Effect.void;
            }),
          ),
      };

      const factoryLayer = RpcSession.layer({}).pipe(
        Layer.provide(
          Layer.mergeAll(
            wsCtorLayer,
            Layer.succeed(ClientCapabilities.QuicRpcTransport, fakeWithHook),
          ),
        ),
      );

      const session = yield* Effect.gen(function* () {
        const factory = yield* RpcSession.RpcSessionFactory;
        return yield* factory.connect(PREPARED_QUIC_CONNECTION);
      }).pipe(Effect.provide(factoryLayer));

      const initialConfigFiber = yield* Effect.forkChild(session.initialConfig);
      const { streamId, requestId } = yield* Deferred.await(openedConfig);

      const snapshotConfig: ServerConfig = {
        environment: PREPARED_QUIC_CONNECTION.descriptor!,
        auth: {
          policy: "loopback-browser",
          bootstrapMethods: ["one-time-token"],
          sessionMethods: ["bearer-access-token"],
          sessionCookieName: "t3_session",
        },
        cwd: "/repo",
        keybindingsConfigPath: "/repo/keybindings.json",
        keybindings: [],
        issues: [],
        providers: [],
        availableEditors: [],
        observability: {
          logsDirectoryPath: "/repo/logs",
          localTracingEnabled: false,
          otlpTracesEnabled: false,
          otlpMetricsEnabled: false,
          otlpLogsEnabled: false,
        },
        settings: DEFAULT_SERVER_SETTINGS,
      };
      fake.emit({ kind: "open", streamId, status: 200 });
      fake.emitNdjson(streamId, {
        _tag: "Chunk",
        requestId,
        values: [
          encodeConfigEvent({
            version: 1,
            type: "snapshot",
            config: snapshotConfig,
          }),
        ],
      });

      const config = yield* Fiber.join(initialConfigFiber);
      expect(config.cwd).toBe("/repo");
      expect(webSocketCalls).toBe(0);
    }).pipe(Effect.scoped),
  );

  it.effect("falls back to WebSocket when quicRpc is absent on PreparedConnection", () =>
    Effect.gen(function* () {
      let webSocketCalls = 0;
      const wsAttempted = yield* Deferred.make<void>();
      const wsCtorLayer = Layer.succeed(Socket.WebSocketConstructor, (url) => {
        webSocketCalls += 1;
        Deferred.doneUnsafe(wsAttempted, Exit.void);
        throw new Error(`ws fallback attempted: ${url}`);
      });

      const factoryLayer = RpcSession.layer({}).pipe(
        Layer.provide(
          Layer.mergeAll(
            wsCtorLayer,
            Layer.succeed(
              ClientCapabilities.QuicRpcTransport,
              ClientCapabilities.QuicRpcTransport.defaultValue(),
            ),
          ),
        ),
      );

      const { quicRpc: _quicRpc, ...wsOnlyConnection }: PreparedConnection =
        PREPARED_QUIC_CONNECTION;

      const connectFiber = yield* Effect.gen(function* () {
        const factory = yield* RpcSession.RpcSessionFactory;
        return yield* factory.connect(wsOnlyConnection);
      }).pipe(Effect.provide(factoryLayer), Effect.forkChild);

      yield* Deferred.await(wsAttempted);
      yield* Fiber.interrupt(connectFiber);
      expect(webSocketCalls).toBe(1);
    }).pipe(Effect.scoped),
  );
});

describe("subscribeDedicatedTerminalWithFallback under QUIC RPC", () => {
  it.effect("skips /api/terminals/ws and uses the rpc-terminal QUIC RPC fallback", () =>
    Effect.gen(function* () {
      let httpCalls = 0;
      let fallbackCalls = 0;
      const state = yield* SubscriptionRef.make<SupervisorConnectionState>(
        AVAILABLE_CONNECTION_STATE,
      );
      const session = yield* SubscriptionRef.make<Option.Option<RpcSession.RpcSession>>(
        Option.none(),
      );
      const prepared = yield* SubscriptionRef.make<Option.Option<PreparedConnection>>(
        Option.some(PREPARED_QUIC_CONNECTION),
      );

      const supervisor = EnvironmentSupervisor.EnvironmentSupervisor.of({
        target: PREPARED_QUIC_CONNECTION.target,
        state,
        session,
        prepared,
        connect: Effect.void,
        disconnect: Effect.void,
        retryNow: Effect.void,
      });

      const httpClient = HttpClient.make(() => {
        httpCalls += 1;
        return Effect.die("must not mint /api/terminals/ws ticket when QUIC RPC is active");
      });

      const expectedEvent: TerminalAttachStreamEvent = {
        type: "output",
        threadId: ThreadId.make("thread-1"),
        terminalId: "term-1",
        data: "via-quic-rpc",
      };

      const collected = yield* subscribeDedicatedTerminalWithFallback({
        mode: "attach",
        sessionKey: "env:thread-1:term-1",
        makeInput: () =>
          Effect.succeed({
            threadId: ThreadId.make("thread-1"),
            terminalId: "term-1",
            cols: 80,
            rows: 24,
          }),
        fallback: () => {
          fallbackCalls += 1;
          return Stream.succeed([null, expectedEvent] as const);
        },
      }).pipe(
        Stream.runCollect,
        Effect.provide(
          Layer.mergeAll(
            Layer.succeed(EnvironmentSupervisor.EnvironmentSupervisor, supervisor),
            Layer.succeed(HttpClient.HttpClient, httpClient),
          ),
        ),
      );

      expect(httpCalls).toBe(0);
      expect(fallbackCalls).toBe(1);
      expect(collected).toEqual([[null, expectedEvent]]);
    }),
  );
});

// Keep WsRpcGroup referenced to ensure schema/contract alignment stays intact.
void WsRpcGroup;
void RpcSerialization;
