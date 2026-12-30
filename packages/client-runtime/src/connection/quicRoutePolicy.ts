import type { ExecutionEnvironmentDescriptor } from "@t3tools/contracts/environment";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";

import type * as RemoteEnvironmentAuthorization from "../authorization/service.ts";
import { fetchRemoteEnvironmentDescriptor } from "../environment/descriptor.ts";
import type * as ClientCapabilities from "../platform/capabilities.ts";
import type { BearerConnectionProfile, ConnectionCatalogEntry } from "./catalog.ts";
import type * as ConnectionCredentialStore from "./credentialStore.ts";
import { credentialMissingError, mapRemoteEnvironmentError } from "./errors.ts";
import type {
  BearerConnectionTarget,
  ConnectionAttemptError,
  PreparedConnection,
} from "./model.ts";
import { credentialConnectionId } from "./routes.ts";

const QUIC_PIN_HEAD_START_MS = 100;
const QUIC_PREFERENCE_GRACE_MS = 300;
const PARALLEL_HTTP_PROBE_TIMEOUT_MS = 2_500;

export function isLoopbackHttpBaseUrl(httpBaseUrl: string): boolean {
  const parsed = URL.parse(httpBaseUrl);
  return parsed !== null && isLocalLoopbackHost(parsed.hostname);
}

type PinnedQuicHttpRaceResult<Q, H> =
  | { readonly _tag: "QuicHeadStart"; readonly quic: Q }
  | { readonly _tag: "QuicFirst"; readonly quic: Q; readonly httpFiber: Fiber.Fiber<H> }
  | { readonly _tag: "HttpFirst"; readonly http: H; readonly quicFiber: Fiber.Fiber<Q> };

const racePinnedQuicAndHttp = Effect.fn("clientRuntime.connection.racePinnedQuicAndHttp")(
  function* <Q, H, R = never>(input: {
    readonly quic: Effect.Effect<Q, never, R>;
    readonly http: () => Effect.Effect<H, never, R>;
    readonly headStartMs?: number;
  }): Effect.fn.Return<PinnedQuicHttpRaceResult<Q, H>, never, R> {
    const quicFiber = yield* Effect.forkChild(input.quic);
    const headStart = yield* Fiber.join(quicFiber).pipe(
      Effect.map((quic) => ({ _tag: "QuicHeadStart" as const, quic })),
      Effect.timeoutOrElse({
        duration: input.headStartMs ?? QUIC_PIN_HEAD_START_MS,
        orElse: () => Effect.succeed({ _tag: "HeadStartExpired" as const }),
      }),
    );
    if (headStart._tag === "QuicHeadStart") {
      return headStart;
    }

    const httpFiber = yield* Effect.forkChild(input.http());
    return yield* Effect.raceFirst(
      Fiber.join(quicFiber).pipe(
        Effect.map((quic) => ({ _tag: "QuicFirst" as const, quic, httpFiber })),
      ),
      Fiber.join(httpFiber).pipe(
        Effect.map((http) => ({ _tag: "HttpFirst" as const, http, quicFiber })),
      ),
    );
  },
);

type QuicTunnelGatewayService = Effect.Success<typeof ClientCapabilities.QuicTunnelGateway>;

export const checkRouteWithQuic = Effect.fnUntraced(function* (input: {
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly environmentId: string;
  readonly keepsItsHost: boolean;
  readonly resolvePinned: NonNullable<QuicTunnelGatewayService["resolvePinned"]>;
  readonly fetchRouteDescriptor: (
    httpBaseUrl: string,
  ) => Effect.Effect<Option.Option<ExecutionEnvironmentDescriptor>>;
  readonly checkDescriptor: (
    httpBaseUrl: string,
    environmentId: string,
    keepsItsHost: boolean,
  ) => Effect.Effect<"answered" | "silent" | "unchecked">;
  readonly remote: RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization["Service"];
}): Effect.fn.Return<"answered" | "silent" | "unchecked"> {
  const {
    httpBaseUrl,
    wsBaseUrl,
    environmentId,
    keepsItsHost,
    resolvePinned,
    fetchRouteDescriptor,
    checkDescriptor,
    remote,
  } = input;

  const rememberQuicMatch = (
    tunneled: ClientCapabilities.QuicTunneledEndpoint,
    descriptor: Option.Option<ExecutionEnvironmentDescriptor>,
  ) =>
    remote
      .rememberCheckedDescriptor(tunneled.httpBaseUrl, descriptor, true)
      .pipe(
        Effect.andThen(remote.rememberCheckedDescriptor(httpBaseUrl, descriptor, keepsItsHost)),
        Effect.as("answered" as const),
      );

  const isMatchingQuic = (res: {
    readonly tunneled: Option.Option<ClientCapabilities.QuicTunneledEndpoint>;
    readonly descriptor: Option.Option<ExecutionEnvironmentDescriptor>;
  }): boolean =>
    Option.isSome(res.tunneled) &&
    Option.exists(res.descriptor, (value) => value.environmentId === environmentId);

  const raced = yield* racePinnedQuicAndHttp({
    quic: Effect.gen(function* () {
      const tunneled = yield* resolvePinned({ httpBaseUrl, wsBaseUrl });
      if (Option.isNone(tunneled)) {
        return {
          tunneled: Option.none<ClientCapabilities.QuicTunneledEndpoint>(),
          descriptor: Option.none<ExecutionEnvironmentDescriptor>(),
        };
      }
      const descriptor = yield* fetchRouteDescriptor(tunneled.value.httpBaseUrl);
      return { tunneled, descriptor };
    }),
    http: () => fetchRouteDescriptor(httpBaseUrl),
  });

  if (raced._tag === "QuicHeadStart") {
    if (isMatchingQuic(raced.quic)) {
      return yield* rememberQuicMatch(
        Option.getOrThrow(raced.quic.tunneled),
        raced.quic.descriptor,
      );
    }
    return yield* checkDescriptor(httpBaseUrl, environmentId, keepsItsHost);
  }

  if (raced._tag === "QuicFirst") {
    if (isMatchingQuic(raced.quic)) {
      yield* Fiber.interrupt(raced.httpFiber);
      return yield* rememberQuicMatch(
        Option.getOrThrow(raced.quic.tunneled),
        raced.quic.descriptor,
      );
    }
    const httpDescriptor = yield* Fiber.join(raced.httpFiber);
    yield* remote.rememberCheckedDescriptor(httpBaseUrl, httpDescriptor, keepsItsHost);
    return Option.exists(httpDescriptor, (value) => value.environmentId === environmentId)
      ? ("answered" as const)
      : ("silent" as const);
  }

  if (Option.exists(raced.http, (value) => value.environmentId === environmentId)) {
    yield* Fiber.interrupt(raced.quicFiber);
    yield* remote.rememberCheckedDescriptor(httpBaseUrl, raced.http, keepsItsHost);
    return "answered" as const;
  }

  const quicRes = yield* Fiber.join(raced.quicFiber);
  if (isMatchingQuic(quicRes)) {
    return yield* rememberQuicMatch(Option.getOrThrow(quicRes.tunneled), quicRes.descriptor);
  }
  yield* remote.rememberCheckedDescriptor(httpBaseUrl, raced.http, keepsItsHost);
  return "silent" as const;
});

export const resolveBearerWithQuic = Effect.fnUntraced(function* (input: {
  readonly entry: ConnectionCatalogEntry & { readonly target: BearerConnectionTarget };
  readonly profile: BearerConnectionProfile;
  readonly quicGateway: QuicTunnelGatewayService;
  readonly httpClient: HttpClient.HttpClient;
  readonly remote: RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization["Service"];
  readonly credentials: ConnectionCredentialStore.ConnectionCredentialStore["Service"];
  readonly authorizeWithEndpoint: (
    httpBaseUrl: string,
    wsBaseUrl: string,
    tunneled: boolean,
  ) => Effect.Effect<PreparedConnection, ConnectionAttemptError>;
}): Effect.fn.Return<PreparedConnection, ConnectionAttemptError> {
  const { entry, profile, quicGateway, httpClient, remote, credentials, authorizeWithEndpoint } =
    input;
  const target = entry.target;
  const keepsItsHost = profile.httpBaseUrl.startsWith("https:");

  const probeHttpDescriptor = () =>
    fetchRemoteEnvironmentDescriptor({
      httpBaseUrl: profile.httpBaseUrl,
      timeoutMs: PARALLEL_HTTP_PROBE_TIMEOUT_MS,
      hedge: false,
    }).pipe(
      Effect.result,
      Effect.provideService(FetchHttpClient.RequestInit, { cache: "no-store" }),
      Effect.provideService(HttpClient.HttpClient, httpClient),
    );

  const failFromProbeError = Effect.fnUntraced(function* (
    httpFailure: Parameters<typeof mapRemoteEnvironmentError>[0],
  ) {
    if (profile.authorization !== "t3-connect") {
      const savedCredential = yield* credentials.get(credentialConnectionId(target.connectionId));
      if (Option.isNone(savedCredential)) {
        return yield* credentialMissingError(target.connectionId);
      }
    }
    return yield* mapRemoteEnvironmentError(httpFailure, "direct");
  });

  const authorizeQuicWithFallback = (
    tunneled: ClientCapabilities.QuicTunneledEndpoint,
    tcpAlreadyFailed: boolean,
  ) =>
    authorizeWithEndpoint(tunneled.httpBaseUrl, tunneled.wsBaseUrl, true).pipe(
      // Only fall back to direct TCP when direct TCP is actually reachable; if TCP already
      // failed or does not answer a bounded probe, preserve the QUIC error without stalling.
      Effect.catchTags({
        ConnectionTransientError: (quicError) => {
          if (tcpAlreadyFailed) {
            return Effect.fail(quicError);
          }
          return probeHttpDescriptor().pipe(
            Effect.flatMap((probe) => {
              if (Result.isFailure(probe)) {
                return Effect.fail(quicError);
              }
              return remote
                .rememberCheckedDescriptor(
                  profile.httpBaseUrl,
                  Option.some(probe.success),
                  keepsItsHost,
                )
                .pipe(
                  Effect.andThen(
                    authorizeWithEndpoint(profile.httpBaseUrl, profile.wsBaseUrl, false),
                  ),
                );
            }),
          );
        },
      }),
    );

  const handleHttpFallbackResult = Effect.fnUntraced(function* (
    httpResult: Result.Result<
      ExecutionEnvironmentDescriptor,
      Parameters<typeof mapRemoteEnvironmentError>[0]
    >,
  ) {
    if (Result.isFailure(httpResult)) {
      return yield* failFromProbeError(httpResult.failure);
    }
    const descriptor = httpResult.success;
    yield* remote.rememberCheckedDescriptor(
      profile.httpBaseUrl,
      Option.some(descriptor),
      keepsItsHost,
    );
    if (descriptor.capabilities.quicTransport !== undefined) {
      const discovered = yield* quicGateway.resolve({
        httpBaseUrl: profile.httpBaseUrl,
        wsBaseUrl: profile.wsBaseUrl,
      });
      if (Option.isSome(discovered)) {
        yield* remote.rememberCheckedDescriptor(
          discovered.value.httpBaseUrl,
          Option.some(descriptor),
          true,
        );
        return yield* authorizeQuicWithFallback(discovered.value, false);
      }
    }
    return yield* authorizeWithEndpoint(profile.httpBaseUrl, profile.wsBaseUrl, false);
  });

  const resolvePinned = quicGateway.resolvePinned;
  if (resolvePinned === undefined) {
    const tunneled = yield* quicGateway.resolve({
      httpBaseUrl: profile.httpBaseUrl,
      wsBaseUrl: profile.wsBaseUrl,
    });
    if (Option.isSome(tunneled)) {
      return yield* authorizeQuicWithFallback(tunneled.value, false);
    }
    return yield* authorizeWithEndpoint(profile.httpBaseUrl, profile.wsBaseUrl, false);
  }

  const raced = yield* racePinnedQuicAndHttp({
    quic: resolvePinned({
      httpBaseUrl: profile.httpBaseUrl,
      wsBaseUrl: profile.wsBaseUrl,
    }),
    http: probeHttpDescriptor,
  });

  if (raced._tag === "QuicHeadStart") {
    if (Option.isSome(raced.quic)) {
      return yield* authorizeQuicWithFallback(raced.quic.value, false);
    }
    return yield* handleHttpFallbackResult(yield* probeHttpDescriptor());
  }

  if (raced._tag === "QuicFirst") {
    if (Option.isSome(raced.quic)) {
      yield* Fiber.interrupt(raced.httpFiber);
      return yield* authorizeQuicWithFallback(raced.quic.value, false);
    }
    return yield* handleHttpFallbackResult(yield* Fiber.join(raced.httpFiber));
  }

  if (Result.isSuccess(raced.http)) {
    const descriptor = raced.http.success;
    yield* remote.rememberCheckedDescriptor(
      profile.httpBaseUrl,
      Option.some(descriptor),
      keepsItsHost,
    );
    // If pinned QUIC is nearly ready right behind HTTPS, prefer QUIC within a brief grace window.
    const gracedQuic = yield* Fiber.join(raced.quicFiber).pipe(
      Effect.timeoutOrElse({
        duration: QUIC_PREFERENCE_GRACE_MS,
        orElse: () => Effect.succeedNone,
      }),
    );
    if (Option.isSome(gracedQuic)) {
      yield* remote.rememberCheckedDescriptor(
        gracedQuic.value.httpBaseUrl,
        Option.some(descriptor),
        true,
      );
      return yield* authorizeQuicWithFallback(gracedQuic.value, false);
    }
    yield* Fiber.interrupt(raced.quicFiber);
    if (descriptor.capabilities.quicTransport !== undefined) {
      // Warm up / refresh the QUIC pin in the background so subsequent reconnects dial 0-RTT QUIC.
      yield* quicGateway
        .resolve({
          httpBaseUrl: profile.httpBaseUrl,
          wsBaseUrl: profile.wsBaseUrl,
        })
        .pipe(Effect.ignore, Effect.forkDetach);
    }
    return yield* authorizeWithEndpoint(profile.httpBaseUrl, profile.wsBaseUrl, false);
  }

  const quicFallback = yield* Fiber.join(raced.quicFiber);
  if (Option.isSome(quicFallback)) {
    return yield* authorizeQuicWithFallback(quicFallback.value, true);
  }
  return yield* failFromProbeError(raced.http.failure);
});
