import {
  DEDICATED_TERMINAL_WS_PATH,
  DedicatedTerminalWsClientMessage,
  DedicatedTerminalWsServerMessage,
} from "@t3tools/contracts/quicTransport";
import type {
  TerminalAttachInput,
  TerminalAttachStreamEvent,
  TerminalObserveInput,
  TerminalResizeInput,
  TerminalWriteInput,
} from "@t3tools/contracts/terminal";
import type * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as HttpClient from "effect/http/HttpClient";

import * as RemoteEnvironmentAuthorization from "../authorization/service.ts";
import type { PreparedConnection } from "../connection/model.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import * as ManagedRelay from "../relay/managedRelay.ts";
import { executeAuthenticatedEnvironmentHttpRequest } from "./environmentHttpAuth.ts";

const DEDICATED_SOCKET_OPEN_TIMEOUT_MS = 8_000;
const DEDICATED_COMMAND_ACK_TIMEOUT_MS = 15_000;

export class DedicatedTerminalSocketError extends Schema.TaggedError<DedicatedTerminalSocketError>()(
  "DedicatedTerminalSocketError",
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

const encodeClientMessage = Schema.encodeSync(
  Schema.fromJsonString(DedicatedTerminalWsClientMessage),
);
const decodeServerMessage = Schema.decodeUnknownOption(
  Schema.fromJsonString(DedicatedTerminalWsServerMessage),
);

interface PendingCommandAck {
  readonly resolve: () => void;
  readonly reject: (error: DedicatedTerminalSocketError) => void;
}

export interface DedicatedTerminalSocketHandle {
  readonly isOpen: () => boolean;
  readonly write: (input: TerminalWriteInput) => Effect.Effect<void, DedicatedTerminalSocketError>;
  readonly resize: (
    input: TerminalResizeInput,
  ) => Effect.Effect<void, DedicatedTerminalSocketError>;
}

const activeDedicatedSockets = new Map<string, DedicatedTerminalSocketHandle>();

/** Return the active dedicated `/api/terminals/ws` handle for a terminal session, if open. */
export function getActiveDedicatedTerminalSocket(
  sessionKey: string,
): DedicatedTerminalSocketHandle | undefined {
  const handle = activeDedicatedSockets.get(sessionKey);
  if (handle === undefined || !handle.isOpen()) return undefined;
  return handle;
}

const mintDedicatedTerminalWsUrl = Effect.fn("clientRuntime.state.mintDedicatedTerminalWsUrl")(
  function* (prepared: PreparedConnection) {
    let ticketEndpoint = prepared.httpBaseUrl;
    const signer = yield* Effect.serviceOption(ManagedRelay.ManagedRelayDpopSigner);
    const remoteAuthorization = yield* Effect.serviceOption(
      RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization,
    );
    const { ticket } = yield* executeAuthenticatedEnvironmentHttpRequest({
      group: "auth",
      prepared,
      signer,
      remoteAuthorization,
      method: "POST",
      url: (urls) => {
        ticketEndpoint = urls.webSocketTicketFor({ params: { use: "media" } });
        return ticketEndpoint;
      },
      timeoutMs: DEDICATED_SOCKET_OPEN_TIMEOUT_MS,
      request: ({ client, headers }) =>
        client.webSocketTicketFor({ headers, params: { use: "media" } }),
    });
    const url = new URL(DEDICATED_TERMINAL_WS_PATH, ticketEndpoint);
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    url.searchParams.set("wsTicket", Redacted.value(ticket));
    return url.toString();
  },
);

const openDedicatedSocketStream = <TInput extends TerminalAttachInput | TerminalObserveInput>(
  mode: "attach" | "observe",
  sessionKey: string,
  wsUrl: string,
  attempt: TInput,
): Stream.Stream<readonly [TInput, TerminalAttachStreamEvent], DedicatedTerminalSocketError> =>
  Stream.unwrap(
    Effect.gen(function* () {
      const WebSocketCtor = globalThis.WebSocket;
      if (typeof WebSocketCtor !== "function") {
        return yield* new DedicatedTerminalSocketError({
          message: "WebSocket is not available in this runtime.",
        });
      }
      const events = yield* Queue.unbounded<TerminalAttachStreamEvent, Cause.Done>();
      const opened = yield* Deferred.make<void, DedicatedTerminalSocketError>();
      const ended = yield* Deferred.make<void, DedicatedTerminalSocketError>();
      const pendingAcks = new Map<string, PendingCommandAck>();
      let requestCounter = 0;
      let socketOpen = false;
      let closedByCleanup = false;
      let receivedAnyEvent = false;

      const ws = new WebSocketCtor(wsUrl);

      const failPendingAcks = (reason: string) => {
        for (const [id, pending] of pendingAcks) {
          pending.reject(new DedicatedTerminalSocketError({ message: reason }));
          pendingAcks.delete(id);
        }
      };

      const sendCommandWithAck = (
        payload:
          | { readonly type: "write"; readonly input: TerminalWriteInput }
          | { readonly type: "resize"; readonly input: TerminalResizeInput },
      ): Effect.Effect<void, DedicatedTerminalSocketError> =>
        Effect.callback<void, DedicatedTerminalSocketError>((resume) => {
          if (!socketOpen || ws.readyState !== WebSocketCtor.OPEN) {
            resume(
              Effect.fail(
                new DedicatedTerminalSocketError({
                  message: "Dedicated terminal WebSocket is not open.",
                }),
              ),
            );
            return;
          }
          const requestId = `req-${++requestCounter}`;
          pendingAcks.set(requestId, {
            resolve: () => resume(Effect.void),
            reject: (error) => resume(Effect.fail(error)),
          });
          const frame: DedicatedTerminalWsClientMessage = {
            ...payload,
            requestId,
          };
          try {
            ws.send(encodeClientMessage(frame));
          } catch (cause) {
            pendingAcks.delete(requestId);
            resume(
              Effect.fail(
                new DedicatedTerminalSocketError({
                  message: "Failed to send dedicated terminal frame.",
                  cause,
                }),
              ),
            );
          }
          return Effect.sync(() => {
            pendingAcks.delete(requestId);
          });
        }).pipe(
          Effect.timeoutOrElse({
            duration: Duration.millis(DEDICATED_COMMAND_ACK_TIMEOUT_MS),
            orElse: () =>
              Effect.fail(
                new DedicatedTerminalSocketError({
                  message: `Dedicated terminal ${payload.type} timed out.`,
                }),
              ),
          }),
        );

      const handle: DedicatedTerminalSocketHandle = {
        isOpen: () => socketOpen && ws.readyState === WebSocketCtor.OPEN,
        write: (input) => sendCommandWithAck({ type: "write", input }),
        resize: (input) => sendCommandWithAck({ type: "resize", input }),
      };

      ws.addEventListener("open", () => {
        socketOpen = true;
        if (mode === "attach") {
          activeDedicatedSockets.set(sessionKey, handle);
        }
        const startFrame: DedicatedTerminalWsClientMessage =
          mode === "attach"
            ? { type: "attach", input: attempt as TerminalAttachInput }
            : { type: "observe", input: attempt as TerminalObserveInput };
        try {
          ws.send(encodeClientMessage(startFrame));
          Deferred.doneUnsafe(opened, Exit.void);
        } catch (cause) {
          Deferred.doneUnsafe(
            opened,
            Exit.fail(
              new DedicatedTerminalSocketError({
                message: "Failed to start dedicated terminal.",
                cause,
              }),
            ),
          );
        }
      });

      ws.addEventListener("message", (event) => {
        const text = typeof event.data === "string" ? event.data : "";
        const decoded = decodeServerMessage(text);
        if (Option.isNone(decoded)) return;
        const message = decoded.value;
        switch (message.type) {
          case "event": {
            receivedAnyEvent = true;
            Queue.offerUnsafe(events, message.event);
            return;
          }
          case "ack": {
            const pending = pendingAcks.get(message.requestId);
            if (pending !== undefined) {
              pendingAcks.delete(message.requestId);
              pending.resolve();
            }
            return;
          }
          case "error": {
            if (message.requestId !== undefined) {
              const pending = pendingAcks.get(message.requestId);
              if (pending !== undefined) {
                pendingAcks.delete(message.requestId);
                pending.reject(new DedicatedTerminalSocketError({ message: message.message }));
                return;
              }
            }
            Deferred.doneUnsafe(
              ended,
              Exit.fail(new DedicatedTerminalSocketError({ message: message.message })),
            );
            return;
          }
        }
      });

      const handleDisconnect = (reason: string) => {
        socketOpen = false;
        if (activeDedicatedSockets.get(sessionKey) === handle) {
          activeDedicatedSockets.delete(sessionKey);
        }
        failPendingAcks(reason);
        if (!closedByCleanup) {
          const error = new DedicatedTerminalSocketError({
            message: receivedAnyEvent
              ? `Dedicated terminal socket closed: ${reason}`
              : `Dedicated terminal socket failed before first event: ${reason}`,
          });
          Deferred.doneUnsafe(opened, Exit.fail(error));
          Deferred.doneUnsafe(ended, Exit.fail(error));
        } else {
          Deferred.doneUnsafe(ended, Exit.void);
        }
        Queue.endUnsafe(events);
      };

      ws.addEventListener("error", () => {
        handleDisconnect("transport error");
      });

      ws.addEventListener("close", (closeEvent) => {
        handleDisconnect(closeEvent.reason || `code ${closeEvent.code}`);
      });

      const cleanup = Effect.sync(() => {
        closedByCleanup = true;
        socketOpen = false;
        if (activeDedicatedSockets.get(sessionKey) === handle) {
          activeDedicatedSockets.delete(sessionKey);
        }
        failPendingAcks("terminal detached");
        Queue.endUnsafe(events);
        if (ws.readyState === WebSocketCtor.OPEN || ws.readyState === WebSocketCtor.CONNECTING) {
          ws.close(1000, "detached");
        }
      });

      const openOutcome = yield* Deferred.await(opened).pipe(
        Effect.timeoutOrElse({
          duration: Duration.millis(DEDICATED_SOCKET_OPEN_TIMEOUT_MS),
          orElse: () =>
            Effect.fail(
              new DedicatedTerminalSocketError({
                message: "Dedicated terminal WebSocket open timed out.",
              }),
            ),
        }),
        Effect.result,
      );
      if (openOutcome._tag === "Failure") {
        yield* cleanup;
        return yield* openOutcome.failure;
      }

      return Stream.fromQueue(events).pipe(
        Stream.map((event) => [attempt, event] as const),
        Stream.concat(Stream.fromEffect(Deferred.await(ended)).pipe(Stream.drain)),
        Stream.ensuring(cleanup),
      );
    }),
  );

/**
 * Subscribe to `/api/terminals/ws` (QUIC priority 85) when advertised by
 * `capabilities.dedicatedTerminalStream`, falling back cleanly to `/ws` RPC.
 */
export function subscribeDedicatedTerminalWithFallback<
  TInput extends TerminalAttachInput | TerminalObserveInput,
  FallbackError,
>(options: {
  readonly mode: "attach" | "observe";
  readonly sessionKey: string;
  readonly makeInput: () => Effect.Effect<TInput>;
  readonly fallback: () => Stream.Stream<
    readonly [unknown, TerminalAttachStreamEvent],
    FallbackError,
    EnvironmentSupervisor.EnvironmentSupervisor
  >;
}): Stream.Stream<
  readonly [unknown, TerminalAttachStreamEvent],
  FallbackError,
  EnvironmentSupervisor.EnvironmentSupervisor
> {
  return Stream.unwrap(
    Effect.gen(function* () {
      const httpClientOption = yield* Effect.serviceOption(HttpClient.HttpClient);
      if (Option.isNone(httpClientOption) || typeof globalThis.WebSocket !== "function") {
        return options.fallback();
      }
      const supervisor = yield* EnvironmentSupervisor.EnvironmentSupervisor;
      const prepared = yield* SubscriptionRef.get(supervisor.prepared);
      if (
        Option.isNone(prepared) ||
        prepared.value.quicRpc !== undefined ||
        prepared.value.descriptor?.capabilities.dedicatedTerminalStream !== true
      ) {
        return options.fallback();
      }

      const wsUrlResult = yield* mintDedicatedTerminalWsUrl(prepared.value).pipe(
        Effect.provideService(HttpClient.HttpClient, httpClientOption.value),
        Effect.result,
      );
      if (wsUrlResult._tag === "Failure") {
        return options.fallback();
      }

      const attempt = yield* options.makeInput();
      return openDedicatedSocketStream(
        options.mode,
        options.sessionKey,
        wsUrlResult.success,
        attempt,
      ).pipe(Stream.catch(() => options.fallback()));
    }),
  );
}
