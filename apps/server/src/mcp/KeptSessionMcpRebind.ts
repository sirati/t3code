import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as Types from "effect/Types";
import * as McpProtocol from "effect/ai/McpProtocol";
import * as Headers from "effect/http/Headers";
import * as HttpEffect from "effect/http/HttpEffect";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import type * as HttpServerResponse from "effect/http/HttpServerResponse";

import { requestUrl } from "../requestUrl.ts";
import { rememberBoundedMap, rememberBoundedSet } from "../util/boundedCollection.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";

const encodeJsonText = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const KEPT_REBIND_PROTOCOL_VERSION = McpProtocol.v2025_06_18.protocolVersion;
const MAX_REBOUND_KEPT_SESSIONS = 2_048;
const HOP_BY_HOP_REQUEST_HEADERS = new Set([
  "connection",
  "content-length",
  "host",
  "keep-alive",
  "origin",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
]);

const buildSyntheticMcpRequest = (
  baseRequest: HttpServerRequest.HttpServerRequest,
  input: {
    readonly body: string;
    readonly omitHeaders?: ReadonlySet<string>;
    readonly setHeaders?: Readonly<Record<string, string>>;
  },
): HttpServerRequest.HttpServerRequest => {
  const url = Option.getOrElse(
    requestUrl(baseRequest),
    () => new URL(baseRequest.url, "http://127.0.0.1"),
  );
  const headers = new globalThis.Headers();
  for (const [key, value] of Object.entries(baseRequest.headers)) {
    const lower = key.toLowerCase();
    if (HOP_BY_HOP_REQUEST_HEADERS.has(lower) || input.omitHeaders?.has(lower) === true) {
      continue;
    }
    if (value !== undefined) {
      headers.set(lower, value);
    }
  }
  for (const [key, value] of Object.entries(input.setHeaders ?? {})) {
    headers.set(key.toLowerCase(), value);
  }
  return HttpServerRequest.fromWeb(
    new Request(url.toString(), {
      method: "POST",
      headers,
      body: input.body,
    }),
  );
};

export type AuthenticatedMcpHttpEffect = Effect.Effect<
  HttpServerResponse.HttpServerResponse,
  Types.unhandled,
  McpInvocationContext.McpInvocationContext | HttpServerRequest.HttpServerRequest
>;

/**
 * Rebinds stale pre-restart `MCP-Session-Id` headers for kept provider subprocesses onto a fresh
 * stateful MCP session on the new server so already-running CLIs never get stuck on HTTP 404.
 */
export function makeKeptSessionMcpRebinder(serverVersion: string) {
  const reboundKeptSessions = new Map<string, string>();
  const terminatedKeptSessions = new Set<string>();
  const rebindKeptInFlight = new Map<string, Deferred.Deferred<string | undefined>>();

  // Untraced: invoked on the hot MCP HTTP middleware path covered by the HTTP server span.
  const handle = Effect.fnUntraced(function* (params: {
    readonly request: HttpServerRequest.HttpServerRequest;
    readonly admitted: McpInvocationContext.McpInvocationScope;
    readonly httpEffect: AuthenticatedMcpHttpEffect;
    readonly runEffectWithRequest: (
      targetRequest: HttpServerRequest.HttpServerRequest,
    ) => Effect.Effect<
      HttpServerResponse.HttpServerResponse,
      Types.unhandled,
      HttpServerRequest.HttpServerRequest
    >;
    readonly finalizeResponse: (
      response: HttpServerResponse.HttpServerResponse,
    ) => HttpServerResponse.HttpServerResponse;
  }) {
    const { request, admitted, httpEffect, runEffectWithRequest, finalizeResponse } = params;
    const clientSessionId = request.headers["mcp-session-id"];
    if (admitted.thread?.keptAcrossRestart !== true || clientSessionId === undefined) {
      return undefined;
    }

    const runSyntheticRequest = Effect.fnUntraced(function* (
      syntheticRequest: HttpServerRequest.HttpServerRequest,
    ) {
      let captured: HttpServerResponse.HttpServerResponse | undefined;
      // Run inside a child fiber so HttpEffect.toHandled's RequestFrame, Scope, and
      // uninterruptible entry stay isolated from the outer request fiber.
      const fiber = yield* HttpEffect.toHandled(
        httpEffect.pipe(Effect.provideService(McpInvocationContext.McpInvocationContext, admitted)),
        (_req, response) =>
          Effect.sync(() => {
            captured = response;
          }),
      ).pipe(
        Effect.provideService(HttpServerRequest.HttpServerRequest, syntheticRequest),
        Effect.forkChild,
      );
      yield* Fiber.await(fiber);
      return captured;
    });

    const rebindKeptSession = (rebindKey: string): Effect.Effect<string | undefined> =>
      Effect.suspend(() => {
        const existing = reboundKeptSessions.get(rebindKey);
        if (existing !== undefined) return Effect.succeed(existing);
        const pending = rebindKeptInFlight.get(rebindKey);
        if (pending !== undefined) return Deferred.await(pending);
        return Effect.uninterruptible(
          Effect.gen(function* () {
            const deferred = yield* Deferred.make<string | undefined>();
            rebindKeptInFlight.set(rebindKey, deferred);
            let reboundSessionId: string | undefined;
            return yield* Effect.gen(function* () {
              const initRequest = buildSyntheticMcpRequest(request, {
                omitHeaders: new Set([
                  "mcp-session-id",
                  "mcp-protocol-version",
                  "mcp-method",
                  "mcp-name",
                ]),
                setHeaders: {
                  "content-type": "application/json",
                  accept: "application/json, text/event-stream",
                },
                body: encodeJsonText({
                  jsonrpc: "2.0",
                  id: "t3-kept-rebind-init",
                  method: "initialize",
                  params: {
                    protocolVersion: KEPT_REBIND_PROTOCOL_VERSION,
                    capabilities: {},
                    clientInfo: { name: "t3-code-kept-session", version: serverVersion },
                  },
                }),
              });
              const initResponse = yield* runSyntheticRequest(initRequest);
              const nextSessionId =
                initResponse?.status === 200 ? initResponse.headers["mcp-session-id"] : undefined;
              if (nextSessionId === undefined) return undefined;
              const negotiatedVersion =
                initResponse?.headers["mcp-protocol-version"] ?? KEPT_REBIND_PROTOCOL_VERSION;
              const initializedRequest = buildSyntheticMcpRequest(request, {
                omitHeaders: new Set(["mcp-method", "mcp-name"]),
                setHeaders: {
                  "content-type": "application/json",
                  accept: "application/json, text/event-stream",
                  "mcp-session-id": nextSessionId,
                  "mcp-protocol-version": negotiatedVersion,
                },
                body: encodeJsonText({
                  jsonrpc: "2.0",
                  method: "notifications/initialized",
                }),
              });
              yield* runSyntheticRequest(initializedRequest);
              rememberBoundedMap(
                reboundKeptSessions,
                rebindKey,
                nextSessionId,
                MAX_REBOUND_KEPT_SESSIONS,
              );
              reboundSessionId = nextSessionId;
              yield* Effect.logDebug("rebound kept MCP session across restart", {
                threadId: admitted.thread?.threadId,
                providerSessionId: admitted.thread?.providerSessionId,
              });
              return nextSessionId;
            }).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  rebindKeptInFlight.delete(rebindKey);
                }).pipe(
                  Effect.andThen(
                    Effect.suspend(() => Deferred.succeed(deferred, reboundSessionId)).pipe(
                      Effect.ignore,
                    ),
                  ),
                ),
              ),
            );
          }),
        );
      });

    const rebindKey = `${admitted.thread.providerSessionId}\0${clientSessionId}`;
    if (request.method === "DELETE") {
      rememberBoundedSet(terminatedKeptSessions, rebindKey, MAX_REBOUND_KEPT_SESSIONS);
      const mapped = reboundKeptSessions.get(rebindKey);
      if (mapped !== undefined) {
        reboundKeptSessions.delete(rebindKey);
        const deleteRequest = request.modify({
          headers: Headers.set(request.headers, "mcp-session-id", mapped),
        });
        return finalizeResponse(yield* runEffectWithRequest(deleteRequest));
      }
      return finalizeResponse(yield* runEffectWithRequest(request));
    }
    if (request.method === "GET" && !terminatedKeptSessions.has(rebindKey)) {
      const mapped = reboundKeptSessions.get(rebindKey);
      let fallbackResponse: HttpServerResponse.HttpServerResponse;
      if (mapped !== undefined) {
        const mappedRequest = request.modify({
          headers: Headers.set(request.headers, "mcp-session-id", mapped),
        });
        const mappedResponse = yield* runEffectWithRequest(mappedRequest);
        if (mappedResponse.status !== 404) {
          return finalizeResponse(mappedResponse);
        }
        reboundKeptSessions.delete(rebindKey);
        fallbackResponse = mappedResponse;
      } else {
        const firstResponse = yield* runEffectWithRequest(request);
        if (firstResponse.status !== 404) {
          return finalizeResponse(firstResponse);
        }
        fallbackResponse = firstResponse;
      }
      const reboundSessionId = yield* rebindKeptSession(rebindKey);
      if (reboundSessionId === undefined) {
        return finalizeResponse(fallbackResponse);
      }
      const retryRequest = request.modify({
        headers: Headers.set(request.headers, "mcp-session-id", reboundSessionId),
      });
      return finalizeResponse(yield* runEffectWithRequest(retryRequest));
    }
    if (request.method === "POST" && !terminatedKeptSessions.has(rebindKey)) {
      const mapped = reboundKeptSessions.get(rebindKey);
      const bodyText = yield* request.text.pipe(Effect.orElseSucceed(() => undefined));
      let fallbackResponse: HttpServerResponse.HttpServerResponse;
      if (mapped !== undefined) {
        const mappedRequest =
          bodyText !== undefined
            ? buildSyntheticMcpRequest(request, {
                setHeaders: { "mcp-session-id": mapped },
                body: bodyText,
              })
            : request.modify({
                headers: Headers.set(request.headers, "mcp-session-id", mapped),
              });
        const mappedResponse = yield* runEffectWithRequest(mappedRequest);
        if (mappedResponse.status !== 404) {
          return finalizeResponse(mappedResponse);
        }
        reboundKeptSessions.delete(rebindKey);
        fallbackResponse = mappedResponse;
      } else {
        const initialRequest =
          bodyText !== undefined ? buildSyntheticMcpRequest(request, { body: bodyText }) : request;
        const firstResponse = yield* runEffectWithRequest(initialRequest);
        if (firstResponse.status !== 404) {
          return finalizeResponse(firstResponse);
        }
        fallbackResponse = firstResponse;
      }
      if (bodyText === undefined) {
        return finalizeResponse(fallbackResponse);
      }
      const reboundSessionId = yield* rebindKeptSession(rebindKey);
      if (reboundSessionId === undefined) {
        return finalizeResponse(fallbackResponse);
      }
      const retryRequest = buildSyntheticMcpRequest(request, {
        setHeaders: { "mcp-session-id": reboundSessionId },
        body: bodyText,
      });
      return finalizeResponse(yield* runEffectWithRequest(retryRequest));
    }

    return undefined;
  });

  return { handle };
}
