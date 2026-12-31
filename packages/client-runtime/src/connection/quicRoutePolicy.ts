import type { ExecutionEnvironmentDescriptor } from "@t3tools/contracts/environment";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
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
import { connectionRouteId, connectionRoutes, credentialConnectionId } from "./routes.ts";

const QUIC_PIN_HEAD_START_MS = 100;
const QUIC_PREFERENCE_GRACE_MS = 300;
// High-RTT WAN links (e.g. 300ms+ RTT with packet loss) need >1 RTT beyond a warm HTTPS probe
// for a fresh QUIC handshake to finish without silently falling back to direct HTTPS/WSS.
const QUIC_ADVERTISED_PREFERENCE_GRACE_MS = 2_000;
const PARALLEL_HTTP_PROBE_TIMEOUT_MS = 2_500;
export const QUIC_UPGRADE_INITIAL_CHECK_DELAY_MS = 3_000;

export function isLoopbackHttpBaseUrl(httpBaseUrl: string): boolean {
  const parsed = URL.parse(httpBaseUrl);
  return parsed !== null && isLocalLoopbackHost(parsed.hostname);
}

export type PinnedQuicHttpRaceResult<Q, H> =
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
  }) =>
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
    quicTunnelKey?: string,
    quicRpcEligible?: boolean,
    quicChannelPoolEligible?: boolean,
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
    authorizeWithEndpoint(
      tunneled.httpBaseUrl,
      tunneled.wsBaseUrl,
      true,
      tunneled.tunnelKey,
      tunneled.quicRpcStreams !== false,
      tunneled.quicChannelPool === true,
    ).pipe(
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
    const advertisesQuic = descriptor.capabilities.quicTransport !== undefined;
    const graceMs = advertisesQuic ? QUIC_ADVERTISED_PREFERENCE_GRACE_MS : QUIC_PREFERENCE_GRACE_MS;
    const gracedQuic = yield* Fiber.join(raced.quicFiber).pipe(
      Effect.map((tunneled) => ({ _tag: "Resolved" as const, tunneled })),
      Effect.timeoutOrElse({
        duration: graceMs,
        orElse: () => Effect.succeed({ _tag: "TimedOut" as const }),
      }),
    );
    if (gracedQuic._tag === "Resolved" && Option.isSome(gracedQuic.tunneled)) {
      yield* remote.rememberCheckedDescriptor(
        gracedQuic.tunneled.value.httpBaseUrl,
        Option.some(descriptor),
        true,
      );
      return yield* authorizeQuicWithFallback(gracedQuic.tunneled.value, false);
    }
    if (gracedQuic._tag === "Resolved") {
      // Pinned dial failed (e.g. rotated cert/port or no pin yet); dial the advertised pin now.
      if (advertisesQuic) {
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
    } else {
      yield* Fiber.interrupt(raced.quicFiber);
      if (advertisesQuic) {
        // Warm up / refresh the QUIC pin in the background so the live session upgrades.
        yield* quicGateway
          .resolve({
            httpBaseUrl: profile.httpBaseUrl,
            wsBaseUrl: profile.wsBaseUrl,
          })
          .pipe(Effect.ignore, Effect.forkDetach);
      }
    }
    return yield* authorizeWithEndpoint(profile.httpBaseUrl, profile.wsBaseUrl, false);
  }

  const quicFallback = yield* Fiber.join(raced.quicFiber);
  if (Option.isSome(quicFallback)) {
    return yield* authorizeQuicWithFallback(quicFallback.value, true);
  }
  return yield* failFromProbeError(raced.http.failure);
});

export function isQuicActive(prepared: PreparedConnection): boolean {
  return isLoopbackHttpBaseUrl(prepared.httpBaseUrl) || prepared.quicRpc !== undefined;
}

export function canUpgradeLeaseToQuic(prepared: PreparedConnection): boolean {
  return (
    (prepared.target._tag === "BearerConnectionTarget" ||
      prepared.target._tag === "PrimaryConnectionTarget") &&
    prepared.descriptor?.capabilities.quicTransport !== undefined &&
    !isQuicActive(prepared)
  );
}

export const checkQuicUpgrade = Effect.fnUntraced(function* <S>(input: {
  readonly prepared: PreparedConnection;
  readonly latest: ConnectionCatalogEntry;
  readonly quicGateway: QuicTunnelGatewayService;
  readonly routeCooldowns: Ref.Ref<ReadonlyMap<string, bigint>>;
  readonly silentRoutes: Ref.Ref<{
    readonly generation: number;
    readonly routes: ReadonlyMap<string, S>;
  }>;
  readonly backOffSilentRoute: (previous: S | undefined, now: bigint) => S;
  readonly silentUntil: (entry: S) => bigint;
  readonly isLiveLease: Effect.Effect<boolean>;
  readonly upgradeTo: (
    routeId: string,
    options: { readonly cooldownKey: string; readonly requireQuicLoopback: true },
  ) => Effect.Effect<void>;
}) {
  if (!canUpgradeLeaseToQuic(input.prepared)) return;
  const activeId = connectionRouteId(input.prepared.target);
  const activeRoute = connectionRoutes(input.latest).find(
    (route) => connectionRouteId(route.target) === activeId,
  );
  if (activeRoute === undefined) {
    return;
  }
  const endpoint =
    activeRoute.target._tag === "PrimaryConnectionTarget"
      ? {
          httpBaseUrl: activeRoute.target.httpBaseUrl,
          wsBaseUrl: activeRoute.target.wsBaseUrl,
        }
      : Option.isSome(activeRoute.profile) &&
          activeRoute.profile.value._tag === "BearerConnectionProfile"
        ? {
            httpBaseUrl: activeRoute.profile.value.httpBaseUrl,
            wsBaseUrl: activeRoute.profile.value.wsBaseUrl,
          }
        : null;
  if (endpoint === null) {
    return;
  }
  const upgradeKey = `${activeId}\0quic`;
  const now = yield* Clock.monotonicTimeNanos;
  const cooldowns = yield* Ref.get(input.routeCooldowns);
  const silent = yield* Ref.get(input.silentRoutes);
  const silentEntry = silent.routes.get(upgradeKey);
  if (
    (cooldowns.get(upgradeKey) ?? 0n) > now ||
    (silentEntry !== undefined && input.silentUntil(silentEntry) > now)
  ) {
    return;
  }
  const probe =
    input.quicGateway.resolvePinned !== undefined
      ? input.quicGateway
          .resolvePinned(endpoint)
          .pipe(Effect.filterOrElse(Option.isSome, () => input.quicGateway.resolve(endpoint)))
      : input.quicGateway.resolve(endpoint);
  const tunneled = yield* probe;
  yield* Ref.update(input.silentRoutes, (previous) => {
    if (previous.generation !== silent.generation) return previous;
    const routes = new Map(previous.routes);
    if (Option.isSome(tunneled)) routes.delete(upgradeKey);
    else routes.set(upgradeKey, input.backOffSilentRoute(previous.routes.get(upgradeKey), now));
    return { generation: previous.generation, routes };
  });
  if (Option.isNone(tunneled)) return;
  if (!(yield* input.isLiveLease)) return;
  yield* input.upgradeTo(activeId, { cooldownKey: upgradeKey, requireQuicLoopback: true });
});
