import {
  type AuthSessionId,
  ORCHESTRATION_PROTOCOL_HEADER,
  ORCHESTRATION_PROTOCOL_VERSION,
  QUIC_RPC_STREAM_PATH,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import {
  HttpRouter,
  HttpServerRequest,
  HttpServerRespondable,
  HttpServerResponse,
} from "effect/http";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import { RpcSerialization, RpcServer } from "effect/rpc";
import * as Scope from "effect/Scope";

import * as PostboxVanillaProjection from "../agentCity/PostboxVanillaProjection.ts";
import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import { failEnvironmentAuthInvalid, failEnvironmentInternal } from "../auth/http.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ProxyLimitRecoveryWire from "../orchestration-v2/ProxyLimitRecoveryWire.ts";
import type * as ServerSettings from "../serverSettings.ts";
import * as AnalyticsService from "../telemetry/AnalyticsService.ts";
import type { ClientLinkProfile } from "../terminal/OutputProtocol.ts";
import type { WsConnectionContext } from "../ws.ts";
import { CurrentClientLinkProfile } from "../wsLinkProfile.ts";

const QUIC_RPC_SESSION_IDLE_TTL_MS = 60_000;

interface CachedQuicRpcSession {
  readonly key: string;
  readonly sessionId: AuthSessionId;
  readonly scope: Scope.Closeable;
  readonly httpEffect: Effect.Effect<
    HttpServerResponse.HttpServerResponse,
    never,
    Scope.Scope | HttpServerRequest.HttpServerRequest
  >;
  activeStreams: number;
  idleEvictFiber: Fiber.Fiber<void, never> | undefined;
  closed: boolean;
}

function hasCompatibleRpcHttpProtocol(
  url: URL,
  request: HttpServerRequest.HttpServerRequest,
  hasCompatibleOrchestrationProtocol: (url: URL) => boolean,
): boolean {
  return (
    hasCompatibleOrchestrationProtocol(url) ||
    request.headers[ORCHESTRATION_PROTOCOL_HEADER] === String(ORCHESTRATION_PROTOCOL_VERSION)
  );
}

// Per-session cached NDJSON HTTP RPC endpoint for multi-stream QUIC (`STREAM_KIND_RPC_STREAM`).
// One cached `RpcServer` per session serves unlimited concurrent streams with independent cancellation.
export const makeQuicRpcPostRoute = <E, R>(deps: {
  readonly startRpcServer: (
    connection: WsConnectionContext,
  ) => Effect.Effect<
    unknown,
    E,
    R | RpcServer.Protocol | RpcSerialization.RpcSerialization | Scope.Scope
  >;
  readonly buildConnectionContext: (
    request: HttpServerRequest.HttpServerRequest,
    url: URL,
    session: EnvironmentAuth.AuthenticatedSession,
    analytics: AnalyticsService.AnalyticsService["Service"],
  ) => {
    readonly connection: WsConnectionContext;
    readonly linkState: { readonly profile: ClientLinkProfile };
  };
  readonly hasCompatibleOrchestrationProtocol: (url: URL) => boolean;
  readonly requestUrl: (request: HttpServerRequest.HttpServerRequest) => Option.Option<URL>;
  readonly readSettingsClient: (url: URL) => ServerSettings.SettingsClient;
  readonly readClientOwners: (
    request: HttpServerRequest.HttpServerRequest,
  ) => Parameters<AnalyticsService.AnalyticsService["Service"]["recordOwners"]>[0];
  readonly isDirectRouteRequest: (request: HttpServerRequest.HttpServerRequest) => boolean;
  readonly isTailscalePeerRequest: (request: HttpServerRequest.HttpServerRequest) => boolean;
}) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const cachedSessions = new Map<string, CachedQuicRpcSession>();
      const pendingSessions = new Map<string, Deferred.Deferred<CachedQuicRpcSession, E>>();

      const evictAndClose = Effect.fn("Ws.quicRpc.evictAndClose")(function* (
        key: string,
        expected?: CachedQuicRpcSession,
      ) {
        const entry = cachedSessions.get(key);
        if (entry === undefined || (expected !== undefined && entry !== expected)) {
          return;
        }
        cachedSessions.delete(key);
        const idleFiber = entry.idleEvictFiber;
        entry.idleEvictFiber = undefined;
        if (idleFiber !== undefined) {
          yield* Fiber.interrupt(idleFiber);
        }
        if (entry.closed) return;
        entry.closed = true;
        yield* Scope.close(entry.scope, Exit.void).pipe(Effect.ignore);
      });

      yield* Effect.addFinalizer(() =>
        Effect.forEach(Array.from(cachedSessions.keys()), (key) => evictAndClose(key), {
          concurrency: "unbounded",
          discard: true,
        }),
      );

      return HttpRouter.add(
        "POST",
        QUIC_RPC_STREAM_PATH,
        Effect.gen(function* () {
          const request = yield* HttpServerRequest.HttpServerRequest;
          const url = deps.requestUrl(request);
          if (
            Option.isNone(url) ||
            !hasCompatibleRpcHttpProtocol(
              url.value,
              request,
              deps.hasCompatibleOrchestrationProtocol,
            )
          ) {
            return HttpServerResponse.jsonUnsafe(
              {
                code: "orchestration_protocol_incompatible",
                message: `Update this client to one that supports orchestration protocol ${ORCHESTRATION_PROTOCOL_VERSION}.`,
                orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
              },
              { status: 426 },
            );
          }
          const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
          const sessions = yield* SessionStore.SessionStore;
          const analytics = yield* AnalyticsService.AnalyticsService;
          const authResult = yield* serverAuth.authenticateHttpRequest(request).pipe(
            Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, (error) =>
              failEnvironmentAuthInvalid(
                EnvironmentAuth.serverAuthCredentialReason(error),
                EnvironmentAuth.serverAuthDpopFailureReason(error),
                EnvironmentAuth.serverAuthCredentialFailureReason(error),
              ),
            ),
            Effect.catchIf(EnvironmentAuth.isServerAuthInternalError, (error) =>
              failEnvironmentInternal("internal_error", error),
            ),
            Effect.result,
          );
          if (authResult._tag === "Failure") {
            return yield* HttpServerRespondable.toResponse(authResult.failure);
          }
          const session = authResult.success;

          const settingsClient = deps.readSettingsClient(url.value);
          const wireCapabilities = ProxyLimitRecoveryWire.readWireCapabilities(
            url.value,
            request.headers,
          );
          const settingsClientKey = `${settingsClient.secretReferences ? 1 : 0}:${settingsClient.httpUsageLimitSources ? 1 : 0}:${settingsClient.workspaceProfiles ? 1 : 0}:${settingsClient.clickableAgentSender ? 1 : 0}:${settingsClient.postboxUi ? 1 : 0}:${settingsClient.providerErrorRecovery ? 1 : 0}:${settingsClient.scheduledTaskForkRejoin ? 1 : 0}`;
          const directKey = deps.isDirectRouteRequest(request)
            ? deps.isTailscalePeerRequest(request)
              ? "ts"
              : "dir"
            : "none";
          const cacheKey = `${session.sessionId}\0${settingsClientKey}\0${session.proofKeyThumbprint ?? ""}\0${wireCapabilities.proxyLimitRecovery ? "1" : "0"}:${wireCapabilities.providerErrorRecovery ? "1" : "0"}\0${directKey}`;

          const getOrCreateSession = Effect.fn("Ws.quicRpc.getOrCreateSession")(function* () {
            const existing = cachedSessions.get(cacheKey);
            if (existing !== undefined && !existing.closed) {
              return existing;
            }
            const inflight = pendingSessions.get(cacheKey);
            if (inflight !== undefined) {
              return yield* Deferred.await(inflight);
            }
            const deferred = yield* Deferred.make<CachedQuicRpcSession, E>();
            pendingSessions.set(cacheKey, deferred);
            return yield* Effect.gen(function* () {
              yield* analytics.recordOwners(deps.readClientOwners(request), "client");
              const { connection, linkState } = deps.buildConnectionContext(
                request,
                url.value,
                session,
                analytics,
              );
              const sessionScope = yield* Scope.make();
              const { protocol, httpEffect } = yield* RpcServer.makeProtocolWithHttpEffect({
                streamBufferSize: 64,
              }).pipe(
                Effect.provide(RpcSerialization.layerNdjson),
                Effect.provideService(Scope.Scope, sessionScope),
              );
              yield* deps
                .startRpcServer(connection)
                .pipe(
                  Effect.provideService(
                    RpcServer.Protocol,
                    PostboxVanillaProjection.forClientUrl(
                      url.value,
                      ProxyLimitRecoveryWire.forClientUrl(url.value, protocol),
                    ),
                  ),
                  Effect.provideService(CurrentClientLinkProfile, linkState.profile),
                  Effect.provide(RpcSerialization.layerNdjson),
                  Effect.forkIn(sessionScope, { startImmediately: true }),
                );
              const entry: CachedQuicRpcSession = {
                key: cacheKey,
                sessionId: session.sessionId,
                scope: sessionScope,
                httpEffect,
                activeStreams: 0,
                idleEvictFiber: undefined,
                closed: false,
              };
              cachedSessions.set(cacheKey, entry);
              yield* sessions
                .awaitInvalidation(session.sessionId, session.proofKeyThumbprint)
                .pipe(
                  Effect.ignore,
                  Effect.andThen(evictAndClose(cacheKey, entry)),
                  Effect.forkIn(sessionScope),
                );
              return entry;
            }).pipe(
              Effect.tap((entry) => Deferred.succeed(deferred, entry)),
              Effect.onError((cause) => Deferred.failCause(deferred, cause)),
              Effect.ensuring(Effect.sync(() => pendingSessions.delete(cacheKey))),
            );
          });

          let cached = yield* getOrCreateSession();
          if (cached.closed) {
            cached = yield* getOrCreateSession();
          }

          const existingIdleFiber = cached.idleEvictFiber;
          if (existingIdleFiber !== undefined) {
            cached.idleEvictFiber = undefined;
            yield* Fiber.interrupt(existingIdleFiber);
          }
          const wasIdle = cached.activeStreams === 0;
          cached.activeStreams += 1;
          if (wasIdle) {
            yield* sessions.markConnected(session.sessionId);
          }

          yield* Effect.addFinalizer(() =>
            Effect.gen(function* () {
              cached.activeStreams = Math.max(0, cached.activeStreams - 1);
              if (cached.activeStreams > 0) {
                return;
              }
              if (!cached.closed && cached.idleEvictFiber === undefined) {
                cached.idleEvictFiber = yield* Effect.sleep(
                  Duration.millis(QUIC_RPC_SESSION_IDLE_TTL_MS),
                ).pipe(
                  Effect.andThen(
                    Effect.suspend(() => {
                      cached.idleEvictFiber = undefined;
                      return cached.activeStreams === 0 && !cached.closed
                        ? evictAndClose(cached.key, cached)
                        : Effect.void;
                    }),
                  ),
                  Effect.forkIn(cached.scope),
                );
              }
              yield* sessions.markDisconnected(session.sessionId);
            }),
          );

          return yield* cached.httpEffect;
        }),
      );
    }),
  );
