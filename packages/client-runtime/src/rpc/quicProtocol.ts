import {
  ORCHESTRATION_PROTOCOL_QUERY_PARAM,
  ORCHESTRATION_PROTOCOL_VERSION_TEXT,
} from "@t3tools/contracts/environment";
import {
  classifyRpcLane,
  QUIC_RPC_STREAM_PATH,
  QUIC_RPC_TICKET_HEADER,
  type QuicRpcLane,
  type QuicRpcStreamEvent,
} from "@t3tools/contracts/quicTransport";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as RpcClient from "effect/rpc/RpcClient";
import * as RpcClientError from "effect/rpc/RpcClientError";
import type * as RpcMessage from "effect/rpc/RpcMessage";
import * as RpcSerialization from "effect/rpc/RpcSerialization";
import * as Stream from "effect/Stream";

import type * as RemoteEnvironmentAuthorization from "../authorization/service.ts";
import type { PreparedConnection } from "../connection/model.ts";
import * as ClientCapabilities from "../platform/capabilities.ts";
import type * as ManagedRelay from "../relay/managedRelay.ts";

const WS_ONLY_QUERY_PARAMS = new Set([
  "wsTicket",
  "dpop",
  "frameParts",
  "framePartsV2",
  "ackWindow",
]);

const SKIP_SOCKET_HEADERS = new Set([
  "upgrade",
  "connection",
  "sec-websocket-key",
  "sec-websocket-version",
  "sec-websocket-extensions",
  "sec-websocket-protocol",
]);

const MAX_ERROR_BODY_CHARS = 4_096;

interface ActiveQuicStream {
  readonly clientId: number;
  readonly requestKey: string;
  readonly rawRequestId: string | number;
  readonly tag: string;
  readonly lane: QuicRpcLane;
  readonly streamId: number;
  readonly parser: RpcSerialization.Parser;
  status: number | undefined;
  receivedExit: boolean;
  errorBody: string;
}

export interface MakeProtocolQuicStreamsOptions {
  readonly connection: PreparedConnection;
  readonly tunnelKey: string;
  readonly transport: ClientCapabilities.QuicRpcTransportService;
  readonly signer: Option.Option<ManagedRelay.ManagedRelayDpopSigner["Service"]>;
  readonly remoteAuthorization: Option.Option<
    RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization["Service"]
  >;
  readonly hooks: RpcClient.ConnectionHooks["Service"];
  readonly onInboundFrame?: () => void;
  readonly onRequestSent?: () => void;
}

function buildQuicRpcEndpointUrl(connection: PreparedConnection): URL {
  const rpcUrl = new URL(
    QUIC_RPC_STREAM_PATH,
    connection.quicRpc?.httpBaseUrl ?? connection.httpBaseUrl,
  );
  const socketUrl = URL.parse(connection.socketUrl);
  if (socketUrl !== null) {
    for (const [key, value] of socketUrl.searchParams.entries()) {
      if (WS_ONLY_QUERY_PARAMS.has(key)) continue;
      rpcUrl.searchParams.append(key, value);
    }
  }
  if (!rpcUrl.searchParams.has(ORCHESTRATION_PROTOCOL_QUERY_PARAM)) {
    rpcUrl.searchParams.set(
      ORCHESTRATION_PROTOCOL_QUERY_PARAM,
      ORCHESTRATION_PROTOCOL_VERSION_TEXT,
    );
  }
  return rpcUrl;
}

function makeRpcDefectError(message: string, cause?: unknown): RpcClientError.RpcClientError {
  return new RpcClientError.RpcClientError({
    reason: new RpcClientError.RpcClientDefect({
      message,
      cause: cause ?? new Error(message),
    }),
  });
}

/**
 * Effect `RpcClient.Protocol` running every logical RPC request/subscription on its own
 * independent native QUIC bidirectional stream (`STREAM_KIND_RPC_STREAM = 0x07`) with
 * per-lane RFC 9218 / Quinn priority isolation and zero WebSockets.
 */
export const makeProtocolQuicStreams = (options: MakeProtocolQuicStreamsOptions) =>
  RpcClient.Protocol.make(
    Effect.fnUntraced(function* (writeResponse) {
      const serialization = yield* RpcSerialization.RpcSerialization;
      const rpcUrl = buildQuicRpcEndpointUrl(options.connection);
      const rpcUrlString = rpcUrl.toString();
      const rpcPath = `${rpcUrl.pathname}${rpcUrl.search}`;
      const forwardedProto = rpcUrl.protocol === "https:" ? "https" : undefined;

      const activeByRequestKey = new Map<string, ActiveQuicStream>();
      const activeByStreamId = new Map<number, ActiveQuicStream>();
      const earlyEventsByStreamId = new Map<number, Array<QuicRpcStreamEvent>>();
      const cancelledRequestKeys = new Set<string>();
      const activeClientIds = new Set<number>();
      let disconnectNotified = false;
      let closed = false;

      type ProtocolQueueItem =
        | { readonly _tag: "Event"; readonly event: QuicRpcStreamEvent }
        | {
            readonly _tag: "Register";
            readonly entry: ActiveQuicStream;
            readonly done: Deferred.Deferred<void>;
          }
        | {
            readonly _tag: "Unregister";
            readonly requestKey: string;
            readonly done: Deferred.Deferred<void>;
          };

      const eventQueue = yield* Queue.unbounded<ProtocolQueueItem>();

      const unsubscribe = options.transport.subscribeEvents((event) => {
        if (closed) return;
        Queue.offerUnsafe(eventQueue, { _tag: "Event", event });
      });

      const notifyDisconnect = () =>
        Effect.suspend(() => {
          if (disconnectNotified) return Effect.void;
          disconnectNotified = true;
          return options.hooks.onDisconnect;
        });

      const removeStream = (entry: ActiveQuicStream) => {
        if (activeByStreamId.get(entry.streamId) === entry) {
          activeByStreamId.delete(entry.streamId);
        }
        if (activeByRequestKey.get(entry.requestKey) === entry) {
          activeByRequestKey.delete(entry.requestKey);
        }
      };

      const failStream = (entry: ActiveQuicStream, message: string, cause?: unknown) => {
        removeStream(entry);
        return writeResponse(entry.clientId, {
          _tag: "ClientProtocolError",
          error: makeRpcDefectError(message, cause),
          requestIds: [entry.rawRequestId],
        });
      };

      const handleStreamEvent = Effect.fnUntraced(function* (
        entry: ActiveQuicStream,
        event: Exclude<QuicRpcStreamEvent, { readonly kind: "tunnel_closed" }>,
      ) {
        switch (event.kind) {
          case "open": {
            entry.status = event.status;
            return;
          }
          case "data": {
            if (entry.status !== undefined && entry.status >= 400) {
              if (entry.errorBody.length < MAX_ERROR_BODY_CHARS) {
                entry.errorBody += event.data.slice(
                  0,
                  MAX_ERROR_BODY_CHARS - entry.errorBody.length,
                );
              }
              return;
            }
            const decodedResult = yield* Effect.try({
              try: () => entry.parser.decode(event.data),
              catch: (cause) =>
                new ClientCapabilities.QuicRpcTransportError({
                  message: `Failed to decode QUIC RPC frame on ${entry.lane}.`,
                  cause,
                }),
            }).pipe(Effect.result);
            if (decodedResult._tag === "Failure") {
              yield* options.transport.closeStream(entry.streamId);
              yield* failStream(entry, decodedResult.failure.message, decodedResult.failure.cause);
              return;
            }
            const decoded = decodedResult.success;
            for (let i = 0; i < decoded.length; i++) {
              const message = decoded[i] as RpcMessage.FromServerEncoded;
              options.onInboundFrame?.();
              if (message._tag === "Exit") {
                entry.receivedExit = true;
                removeStream(entry);
              }
              yield* writeResponse(entry.clientId, message);
            }
            return;
          }
          case "end": {
            if (entry.status !== undefined && entry.status >= 400) {
              const detail = entry.errorBody.trim();
              const msg =
                detail.length > 0
                  ? `QUIC RPC HTTP ${entry.status} (${entry.tag}): ${detail}`
                  : `QUIC RPC HTTP ${entry.status} (${entry.tag})`;
              yield* failStream(entry, msg, { status: entry.status });
              if (entry.status === 401 || entry.status === 403 || entry.status === 426) {
                yield* notifyDisconnect();
              }
              return;
            }
            if (!entry.receivedExit) {
              yield* failStream(entry, `QUIC RPC stream ended before Exit (${entry.tag}).`);
              return;
            }
            removeStream(entry);
            return;
          }
          case "error": {
            yield* failStream(entry, `QUIC RPC stream error (${entry.tag}): ${event.error}`, event);
            return;
          }
        }
      });

      const processQueueItem = Effect.fnUntraced(function* (item: ProtocolQueueItem) {
        if (item._tag === "Register") {
          const { entry, done } = item;
          try {
            if (closed || cancelledRequestKeys.delete(entry.requestKey)) {
              earlyEventsByStreamId.delete(entry.streamId);
              yield* options.transport.closeStream(entry.streamId).pipe(Effect.ignore);
              return;
            }
            activeByStreamId.set(entry.streamId, entry);
            activeByRequestKey.set(entry.requestKey, entry);
            const early = earlyEventsByStreamId.get(entry.streamId);
            if (early !== undefined) {
              earlyEventsByStreamId.delete(entry.streamId);
              for (const buffered of early) {
                if (
                  buffered.kind !== "tunnel_closed" &&
                  activeByStreamId.get(entry.streamId) === entry
                ) {
                  yield* handleStreamEvent(entry, buffered);
                }
              }
            }
          } finally {
            Deferred.doneUnsafe(done, Exit.void);
          }
          return;
        }

        if (item._tag === "Unregister") {
          try {
            const entry = activeByRequestKey.get(item.requestKey);
            if (entry !== undefined) {
              removeStream(entry);
              earlyEventsByStreamId.delete(entry.streamId);
              yield* options.transport.closeStream(entry.streamId).pipe(Effect.ignore);
            } else if (!closed) {
              cancelledRequestKeys.add(item.requestKey);
            }
          } finally {
            Deferred.doneUnsafe(item.done, Exit.void);
          }
          return;
        }

        const event = item.event;
        if (event.kind === "tunnel_closed") {
          if (event.tunnelKey !== options.tunnelKey) return;
          const entries = Array.from(activeByStreamId.values());
          activeByStreamId.clear();
          activeByRequestKey.clear();
          earlyEventsByStreamId.clear();
          cancelledRequestKeys.clear();
          const message = event.error
            ? `QUIC tunnel closed: ${event.error}`
            : "QUIC tunnel closed.";
          const byClient = new Map<number, Array<string | number>>();
          for (const entry of entries) {
            const list = byClient.get(entry.clientId) ?? [];
            list.push(entry.rawRequestId);
            byClient.set(entry.clientId, list);
          }
          for (const [clientId, requestIds] of byClient) {
            yield* writeResponse(clientId, {
              _tag: "ClientProtocolError",
              error: makeRpcDefectError(message),
              requestIds,
            });
          }
          for (const clientId of activeClientIds) {
            if (!byClient.has(clientId)) {
              yield* writeResponse(clientId, {
                _tag: "ClientProtocolError",
                error: makeRpcDefectError(message),
              });
            }
          }
          yield* notifyDisconnect();
          return;
        }

        const entry = activeByStreamId.get(event.streamId);
        if (entry === undefined) {
          // Native event arrived before openStream Promise resolved; buffer briefly.
          let pending = earlyEventsByStreamId.get(event.streamId);
          if (pending === undefined) {
            pending = [];
            earlyEventsByStreamId.set(event.streamId, pending);
          }
          pending.push(event);
          return;
        }
        yield* handleStreamEvent(entry, event);
      });

      yield* Stream.fromQueue(eventQueue).pipe(
        Stream.runForEach(processQueueItem),
        Effect.ignoreCause,
        Effect.forkScoped({ startImmediately: true }),
      );

      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          closed = true;
          unsubscribe();
          const streamIds = Array.from(activeByStreamId.keys());
          activeByStreamId.clear();
          activeByRequestKey.clear();
          earlyEventsByStreamId.clear();
          cancelledRequestKeys.clear();
          Queue.shutdownUnsafe(eventQueue);
          yield* Effect.forEach(
            streamIds,
            (streamId) => options.transport.closeStream(streamId).pipe(Effect.ignore),
            { concurrency: "unbounded", discard: true },
          );
        }),
      );

      yield* options.hooks.onConnect;

      const buildRequestHeaders = Effect.fnUntraced(function* (): Effect.fn.Return<
        Record<string, string>,
        RpcClientError.RpcClientError
      > {
        const headers: Record<string, string> = {
          host: rpcUrl.host,
          "content-type": serialization.contentType,
          ...(forwardedProto !== undefined ? { "x-forwarded-proto": forwardedProto } : {}),
        };
        if (options.connection.socketHeaders !== undefined) {
          for (const [key, value] of Object.entries(options.connection.socketHeaders)) {
            const lower = key.toLowerCase();
            if (SKIP_SOCKET_HEADERS.has(lower)) continue;
            headers[lower] = value;
          }
        }
        const authorization = options.connection.httpAuthorization;
        if (authorization === null) {
          if (options.transport.resolveCookieRpcTicket !== undefined) {
            const ticketResult = yield* options.transport
              .resolveCookieRpcTicket(
                options.connection.quicRpc?.httpBaseUrl ?? options.connection.httpBaseUrl,
              )
              .pipe(Effect.result);
            if (ticketResult._tag === "Failure") {
              const cause = ticketResult.failure.cause as { readonly status?: unknown } | undefined;
              const status = typeof cause?.status === "number" ? cause.status : undefined;
              if (status === 401 || status === 403) {
                yield* notifyDisconnect();
              }
              return yield* makeRpcDefectError(
                `Could not resolve cookie RPC ticket for QUIC RPC request: ${ticketResult.failure.message}`,
                ticketResult.failure,
              );
            }
            headers[QUIC_RPC_TICKET_HEADER] = ticketResult.success;
          }
          return headers;
        }
        if (authorization._tag === "Bearer") {
          headers.authorization = `Bearer ${authorization.token}`;
          return headers;
        }
        if (Option.isNone(options.signer)) {
          return yield* makeRpcDefectError(
            "No DPoP signer is available to authorize the QUIC RPC request.",
          );
        }
        let accessToken = authorization.accessToken;
        if (Option.isSome(options.remoteAuthorization)) {
          const refreshed =
            authorization.directConnection !== undefined
              ? yield* options.remoteAuthorization.value
                  .authorizeDirectDpopHttp(authorization.directConnection)
                  .pipe(
                    Effect.map((auth) => auth.accessToken),
                    Effect.mapError((cause) =>
                      makeRpcDefectError("Could not renew direct DPoP token for QUIC RPC.", cause),
                    ),
                  )
              : yield* options.remoteAuthorization.value
                  .authorizeDpopHttp({
                    expectedEnvironmentId: options.connection.environmentId,
                    ...(options.connection.target._tag === "RelayConnectionTarget"
                      ? {}
                      : { directHttpBaseUrl: options.connection.httpBaseUrl }),
                  })
                  .pipe(
                    Effect.map((auth) => auth.httpAuthorization.accessToken),
                    Effect.mapError((cause) =>
                      makeRpcDefectError("Could not renew DPoP token for QUIC RPC.", cause),
                    ),
                  );
          accessToken = refreshed;
        }
        const proof = yield* options.signer.value
          .createProof({
            method: "POST",
            url: rpcUrlString,
            accessToken,
          })
          .pipe(
            Effect.mapError((cause) =>
              makeRpcDefectError("Could not create DPoP proof for QUIC RPC request.", cause),
            ),
          );
        headers.authorization = `DPoP ${accessToken}`;
        headers.dpop = proof;
        return headers;
      });

      const protocolScope = yield* Effect.scope;

      const send: RpcClient.Protocol["Service"]["send"] = Effect.fnUntraced(
        function* (clientId, request) {
          activeClientIds.add(clientId);
          if (request._tag === "Interrupt") {
            const requestKey = String(request.requestId);
            if (closed) return;
            const done = yield* Deferred.make<void>();
            if (!Queue.offerUnsafe(eventQueue, { _tag: "Unregister", requestKey, done })) {
              return;
            }
            yield* Deferred.await(done);
            return;
          }
          if (request._tag !== "Request") {
            return;
          }
          if (closed) {
            return yield* makeRpcDefectError("QUIC RPC protocol is closed.");
          }

          options.onRequestSent?.();
          const lane = classifyRpcLane(request.tag);
          const parser = serialization.makeUnsafe();
          const encoded = parser.encode(request);
          const body =
            typeof encoded === "string"
              ? encoded
              : encoded === undefined
                ? ""
                : new TextDecoder().decode(encoded);
          const headers = yield* buildRequestHeaders();

          const streamId = yield* Effect.uninterruptibleMask((restore) =>
            Effect.gen(function* () {
              const openFiber = yield* Effect.forkIn(
                options.transport.openStream({
                  tunnelKey: options.tunnelKey,
                  lane,
                  path: rpcPath,
                  headers,
                  body,
                }),
                protocolScope,
                { startImmediately: true },
              );
              const exit = yield* restore(Fiber.await(openFiber)).pipe(
                Effect.onInterrupt(() =>
                  // If the caller interrupts while native openStream is in flight over IPC,
                  // close the native stream once it resolves so it never leaks.
                  Fiber.await(openFiber).pipe(
                    Effect.flatMap((lateExit) =>
                      Exit.isSuccess(lateExit)
                        ? options.transport.closeStream(lateExit.value).pipe(Effect.ignore)
                        : Effect.void,
                    ),
                    Effect.forkIn(protocolScope),
                  ),
                ),
              );
              if (Exit.isFailure(exit)) {
                return yield* Effect.failCause(exit.cause).pipe(
                  Effect.mapError((cause) =>
                    makeRpcDefectError(
                      `Failed to open QUIC RPC stream (${request.tag} on ${lane}): ${cause.message}`,
                      cause,
                    ),
                  ),
                );
              }
              return exit.value;
            }),
          );

          if (closed) {
            yield* options.transport.closeStream(streamId).pipe(Effect.ignore);
            return yield* makeRpcDefectError("QUIC RPC protocol is closed.");
          }

          const requestKey = String(request.id);
          const entry: ActiveQuicStream = {
            clientId,
            requestKey,
            rawRequestId: request.id,
            tag: request.tag,
            lane,
            streamId,
            parser,
            status: undefined,
            receivedExit: false,
            errorBody: "",
          };
          const done = yield* Deferred.make<void>();
          if (!Queue.offerUnsafe(eventQueue, { _tag: "Register", entry, done })) {
            yield* options.transport.closeStream(streamId).pipe(Effect.ignore);
            return yield* makeRpcDefectError("QUIC RPC protocol is closed.");
          }
          yield* Deferred.await(done);
        },
      );

      return {
        send,
        supportsAck: false,
        supportsTransferables: false,
        codecFor: serialization.codecFor,
      };
    }),
  ).pipe(Effect.provide(RpcSerialization.layerNdjson));

export const makeQuicRpcProtocolLayer = (
  options: MakeProtocolQuicStreamsOptions,
): Layer.Layer<RpcClient.Protocol> =>
  Layer.effect(RpcClient.Protocol, makeProtocolQuicStreams(options));
