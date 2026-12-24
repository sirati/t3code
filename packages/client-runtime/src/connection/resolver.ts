import { msg } from "gt-i18n";
import { translatableDetail } from "../errors/translatable.ts";
import type {
  AuthClientPresentationMetadata,
  ExecutionEnvironmentDescriptor,
} from "@t3tools/contracts";
import { withRelayClientTracing } from "@t3tools/shared/relayTracing";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";

import {
  appendClientConnectionParams,
  type ClientOwnerParams,
  readClientOwnerParams,
} from "../authorization/remote.ts";
import * as RemoteEnvironmentAuthorization from "../authorization/service.ts";
import * as ClientCapabilities from "../platform/capabilities.ts";
import {
  BearerConnectionCredential,
  BearerConnectionProfile,
  type ConnectionCatalogEntry,
  SshConnectionProfile,
} from "./catalog.ts";
import * as ConnectionCredentialStore from "./credentialStore.ts";
import {
  credentialMissingError,
  environmentMismatchError,
  mapRemoteEnvironmentError,
  profileMissingError,
} from "./errors.ts";
import {
  PullRequestRoutingPermissions,
  pullRequestRoutingConnectionKey,
} from "./pullRequestRoutingPermissions.ts";
import type {
  BearerConnectionTarget,
  ConnectionTarget,
  PreparedConnection,
  PrimaryConnectionTarget,
  RelayConnectionTarget,
  SshConnectionTarget,
} from "./model.ts";
import { ConnectionBlockedError, type ConnectionAttemptError } from "./model.ts";
import * as ConnectionProfileStore from "./profileStore.ts";
import {
  appendOrchestrationProtocol,
  orchestrationProtocolCompatibilityError,
} from "./compatibility.ts";
import { credentialConnectionId } from "./routes.ts";
import { fetchRemoteEnvironmentDescriptor } from "../environment/descriptor.ts";

export class ConnectionResolver extends Context.Service<
  ConnectionResolver,
  {
    readonly prepare: (
      entry: ConnectionCatalogEntry,
    ) => Effect.Effect<PreparedConnection, ConnectionAttemptError>;
    /**
     * Authorizes a socket without the orchestration protocol gate, for hosts
     * too old to connect normally. Only update RPCs may run over it.
     */
    readonly prepareForUpdate: (entry: ConnectionCatalogEntry) => Effect.Effect<
      {
        readonly prepared: PreparedConnection;
        readonly descriptor: ExecutionEnvironmentDescriptor;
      },
      ConnectionAttemptError
    >;
  }
>()("@t3tools/client-runtime/connection/resolver/ConnectionResolver") {}

const isBearerProfile = Schema.is(BearerConnectionProfile);
const isSshProfile = Schema.is(SshConnectionProfile);
const isBearerCredential = Schema.is(BearerConnectionCredential);

function primarySocketUrl(
  target: PrimaryConnectionTarget,
  clientMetadata: AuthClientPresentationMetadata | undefined,
  owners: ClientOwnerParams,
): string {
  const url = new URL(target.wsBaseUrl);
  if (url.pathname === "" || url.pathname === "/") {
    url.pathname = "/ws";
  }
  appendClientConnectionParams(url, clientMetadata, "direct", owners);
  return url.toString();
}

const makePrimaryBroker = Effect.fn("clientRuntime.connection.broker.makePrimary")(function* () {
  const auth = yield* ClientCapabilities.PrimaryEnvironmentAuth;
  const presentation = yield* ClientCapabilities.ClientPresentation;
  const remote = yield* RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization;

  return Effect.fn("clientRuntime.connection.broker.primary")(function* (
    target: PrimaryConnectionTarget,
  ) {
    const bearerToken = yield* auth.bearerToken;
    if (Option.isNone(bearerToken)) {
      return {
        environmentId: target.environmentId,
        label: target.label,
        httpBaseUrl: target.httpBaseUrl,
        socketUrl: primarySocketUrl(target, presentation.metadata, yield* readClientOwnerParams),
        httpAuthorization: null,
        target,
      } satisfies PreparedConnection;
    }

    const authorized = yield* remote.authorizeBearer({
      expectedEnvironmentId: target.environmentId,
      httpBaseUrl: target.httpBaseUrl,
      wsBaseUrl: target.wsBaseUrl,
      bearerToken: bearerToken.value,
      connectionMethod: "direct",
    });
    return {
      ...authorized,
      target,
    } satisfies PreparedConnection;
  });
});

const QUIC_PIN_HEAD_START_MS = 100;
const QUIC_PREFERENCE_GRACE_MS = 300;
// High-RTT WAN links (e.g. 300ms+ RTT with packet loss) need >1 RTT beyond a warm HTTPS probe
// for a fresh QUIC handshake to finish without silently falling back to direct HTTPS/WSS.
const QUIC_ADVERTISED_PREFERENCE_GRACE_MS = 2_000;
const PARALLEL_HTTP_PROBE_TIMEOUT_MS = 2_500;

const makeBearerBroker = Effect.fn("clientRuntime.connection.broker.makeBearer")(function* () {
  const credentials = yield* ConnectionCredentialStore.ConnectionCredentialStore;
  const remote = yield* RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization;
  const quicGateway = yield* ClientCapabilities.QuicTunnelGateway;
  const httpClient = yield* HttpClient.HttpClient;

  const authorizeWithEndpoint = Effect.fn("clientRuntime.connection.broker.authorizeWithEndpoint")(
    function* (
      entry: ConnectionCatalogEntry & { readonly target: BearerConnectionTarget },
      profile: BearerConnectionProfile,
      httpBaseUrl: string,
      wsBaseUrl: string,
      tunneled: boolean,
      quicTunnelKey?: string,
      quicRpcEligible = true,
    ) {
      const target = entry.target;
      const quicRpc =
        tunneled && quicTunnelKey !== undefined && quicRpcEligible
          ? { tunnelKey: quicTunnelKey, httpBaseUrl }
          : undefined;
      if (profile.authorization === "t3-connect") {
        const authorized = yield* remote.authorizeDpop({
          expectedEnvironmentId: target.environmentId,
          directEndpoint: { httpBaseUrl, wsBaseUrl, ...(tunneled ? { tunneled: true } : {}) },
        });
        return {
          ...authorized,
          target,
          ...(quicRpc === undefined ? {} : { quicRpc }),
        } satisfies PreparedConnection;
      }
      const credential = yield* credentials.get(credentialConnectionId(target.connectionId)).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => Effect.fail(credentialMissingError(target.connectionId)),
            onSome: Effect.succeed,
          }),
        ),
      );
      const authorized =
        credential._tag === "DpopConnectionCredential"
          ? yield* remote.authorizeDirectDpop({
              expectedEnvironmentId: target.environmentId,
              connectionId: credentialConnectionId(target.connectionId),
              httpBaseUrl,
              wsBaseUrl,
              ...(tunneled ? { tunneled: true } : {}),
            })
          : yield* remote.authorizeBearer({
              expectedEnvironmentId: target.environmentId,
              httpBaseUrl,
              wsBaseUrl,
              bearerToken: credential.token,
              connectionMethod: "direct",
              ...(tunneled ? { tunneled: true } : {}),
            });
      return {
        ...authorized,
        target,
        ...(quicRpc === undefined ? {} : { quicRpc }),
      } satisfies PreparedConnection;
    },
  );

  return Effect.fn("clientRuntime.connection.broker.bearer")(function* (
    entry: ConnectionCatalogEntry & { readonly target: BearerConnectionTarget },
  ) {
    const target = entry.target;
    const profile = yield* Effect.fromOption(entry.profile, () =>
      profileMissingError(target.connectionId),
    );
    if (!isBearerProfile(profile)) {
      return yield* new ConnectionBlockedError({
        reason: "configuration",
        ...translatableDetail(
          msg`Connection profile ${{ connectionId: target.connectionId }} is not a bearer connection.`,
        ),
      });
    }
    if (profile.environmentId !== target.environmentId) {
      return yield* environmentMismatchError({
        expected: target.environmentId,
        actual: profile.environmentId,
      });
    }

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
        entry,
        profile,
        tunneled.httpBaseUrl,
        tunneled.wsBaseUrl,
        true,
        tunneled.tunnelKey,
        tunneled.quicRpcStreams !== false,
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
                      authorizeWithEndpoint(
                        entry,
                        profile,
                        profile.httpBaseUrl,
                        profile.wsBaseUrl,
                        false,
                      ),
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
      return yield* authorizeWithEndpoint(
        entry,
        profile,
        profile.httpBaseUrl,
        profile.wsBaseUrl,
        false,
      );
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
      return yield* authorizeWithEndpoint(
        entry,
        profile,
        profile.httpBaseUrl,
        profile.wsBaseUrl,
        false,
      );
    }

    const quicFiber = yield* Effect.forkChild(
      resolvePinned({
        httpBaseUrl: profile.httpBaseUrl,
        wsBaseUrl: profile.wsBaseUrl,
      }),
    );

    const headStart = yield* Fiber.join(quicFiber).pipe(
      Effect.map((tunneled) => ({ _tag: "Quic" as const, tunneled })),
      Effect.timeoutOrElse({
        duration: QUIC_PIN_HEAD_START_MS,
        orElse: () => Effect.succeed({ _tag: "HeadStartExpired" as const }),
      }),
    );

    if (headStart._tag === "Quic") {
      if (Option.isSome(headStart.tunneled)) {
        return yield* authorizeQuicWithFallback(headStart.tunneled.value, false);
      }
      return yield* handleHttpFallbackResult(yield* probeHttpDescriptor());
    }

    const httpFiber = yield* Effect.forkChild(probeHttpDescriptor());

    const first = yield* Effect.raceFirst(
      Fiber.join(quicFiber).pipe(Effect.map((tunneled) => ({ _tag: "Quic" as const, tunneled }))),
      Fiber.join(httpFiber).pipe(Effect.map((result) => ({ _tag: "Http" as const, result }))),
    );

    if (first._tag === "Quic") {
      if (Option.isSome(first.tunneled)) {
        yield* Fiber.interrupt(httpFiber);
        return yield* authorizeQuicWithFallback(first.tunneled.value, false);
      }
      return yield* handleHttpFallbackResult(yield* Fiber.join(httpFiber));
    }

    if (Result.isSuccess(first.result)) {
      const descriptor = first.result.success;
      yield* remote.rememberCheckedDescriptor(
        profile.httpBaseUrl,
        Option.some(descriptor),
        keepsItsHost,
      );
      const advertisesQuic = descriptor.capabilities.quicTransport !== undefined;
      const graceMs = advertisesQuic
        ? QUIC_ADVERTISED_PREFERENCE_GRACE_MS
        : QUIC_PREFERENCE_GRACE_MS;
      const gracedQuic = yield* Fiber.join(quicFiber).pipe(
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
        yield* Fiber.interrupt(quicFiber);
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
      return yield* authorizeWithEndpoint(
        entry,
        profile,
        profile.httpBaseUrl,
        profile.wsBaseUrl,
        false,
      );
    }

    const quicFallback = yield* Fiber.join(quicFiber);
    if (Option.isSome(quicFallback)) {
      return yield* authorizeQuicWithFallback(quicFallback.value, true);
    }
    return yield* failFromProbeError(first.result.failure);
  });
});

const makeRelayBroker = Effect.fn("clientRuntime.connection.broker.makeRelay")(function* () {
  const remote = yield* RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization;

  return Effect.fnUntraced(
    function* (target: RelayConnectionTarget) {
      const authorized = yield* remote.authorizeDpop({
        expectedEnvironmentId: target.environmentId,
      });
      return {
        ...authorized,
        target,
      } satisfies PreparedConnection;
    },
    Effect.withSpan("clientRuntime.connection.broker.relay"),
    withRelayClientTracing,
  );
});

const makeSshBroker = Effect.fn("clientRuntime.connection.broker.makeSsh")(function* () {
  const profiles = yield* ConnectionProfileStore.ConnectionProfileStore;
  const credentials = yield* ConnectionCredentialStore.ConnectionCredentialStore;
  const ssh = yield* ClientCapabilities.SshEnvironmentGateway;
  const remote = yield* RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization;

  return Effect.fn("clientRuntime.connection.broker.ssh")(function* (
    entry: ConnectionCatalogEntry & { readonly target: SshConnectionTarget },
  ) {
    const target = entry.target;
    const profile = yield* Effect.fromOption(entry.profile, () =>
      profileMissingError(target.connectionId),
    );
    if (!isSshProfile(profile)) {
      return yield* new ConnectionBlockedError({
        reason: "configuration",
        ...translatableDetail(
          msg`Connection profile ${{ connectionId: target.connectionId }} is not an SSH connection.`,
        ),
      });
    }
    if (profile.environmentId !== target.environmentId) {
      return yield* environmentMismatchError({
        expected: target.environmentId,
        actual: profile.environmentId,
      });
    }
    // Each pairing adds a session on the host, so connects reuse the saved token.
    const saved = Option.getOrUndefined(yield* credentials.get(target.connectionId));
    const savedToken = saved !== undefined && isBearerCredential(saved) ? saved.token : undefined;
    const prepared = yield* ssh.prepare({
      connectionId: target.connectionId,
      expectedEnvironmentId: target.environmentId,
      target: profile.target,
      ...(savedToken === undefined ? {} : { bearerToken: savedToken }),
    });
    if (prepared.bearerToken !== savedToken) {
      yield* credentials.put(
        target.connectionId,
        new BearerConnectionCredential({ token: prepared.bearerToken }),
      );
    }
    const preparedProfile = new SshConnectionProfile({
      connectionId: profile.connectionId,
      environmentId: profile.environmentId,
      label: profile.label,
      target: prepared.bootstrap.target,
    });
    if (
      pullRequestRoutingConnectionKey(entry) !==
      pullRequestRoutingConnectionKey({ ...entry, profile: Option.some(preparedProfile) })
    ) {
      const permissions = yield* PullRequestRoutingPermissions;
      yield* permissions.forget(target.environmentId);
    }
    yield* profiles.put(preparedProfile);
    const authorized = yield* remote.authorizeBearer({
      expectedEnvironmentId: target.environmentId,
      httpBaseUrl: prepared.bootstrap.httpBaseUrl,
      wsBaseUrl: prepared.bootstrap.wsBaseUrl,
      bearerToken: prepared.bearerToken,
      connectionMethod: "ssh",
    });
    return {
      ...authorized,
      target,
    } satisfies PreparedConnection;
  });
});

/** @public */
export const make = Effect.gen(function* () {
  const primary = yield* makePrimaryBroker();
  const bearer = yield* makeBearerBroker();
  const relay = yield* makeRelayBroker();
  const ssh = yield* makeSshBroker();
  const httpClient = yield* HttpClient.HttpClient;
  const quicRpcTransport = yield* ClientCapabilities.QuicRpcTransport;

  const authorize = Effect.fn("clientRuntime.connection.broker.authorize")(function* (
    entry: ConnectionCatalogEntry,
  ) {
    const target: ConnectionTarget = entry.target;
    yield* Effect.annotateCurrentSpan({
      "connection.environment.id": target.environmentId,
      "connection.target.kind": target._tag,
    });
    const authorized: PreparedConnection & {
      readonly descriptor?: ExecutionEnvironmentDescriptor;
    } = yield* (() => {
      switch (target._tag) {
        case "PrimaryConnectionTarget":
          return primary(target);
        case "BearerConnectionTarget":
          return bearer({ ...entry, target });
        case "RelayConnectionTarget":
          return relay(target);
        case "SshConnectionTarget":
          return ssh({ ...entry, target });
      }
    })();
    const { descriptor: authorizedDescriptor, ...prepared } = authorized;
    const descriptor =
      authorizedDescriptor ??
      (yield* fetchRemoteEnvironmentDescriptor({
        httpBaseUrl: prepared.httpBaseUrl,
      }).pipe(
        Effect.mapError(mapRemoteEnvironmentError),
        Effect.provideService(HttpClient.HttpClient, httpClient),
      ));
    if (descriptor.environmentId !== target.environmentId) {
      return yield* environmentMismatchError({
        expected: target.environmentId,
        actual: descriptor.environmentId,
      });
    }
    return { prepared, descriptor };
  });

  const prepare = Effect.fn("clientRuntime.connection.broker.prepare")(function* (
    entry: ConnectionCatalogEntry,
  ) {
    const { prepared, descriptor } = yield* authorize(entry);
    const compatibilityError = orchestrationProtocolCompatibilityError(descriptor);
    if (compatibilityError !== null) {
      return yield* compatibilityError;
    }
    const { quicRpc: candidateQuicRpc, ...restPrepared } = prepared;
    const quicRpc =
      candidateQuicRpc !== undefined &&
      quicRpcTransport.available &&
      descriptor.capabilities.quicTransport?.quicRpcStreams === true
        ? candidateQuicRpc
        : undefined;
    return {
      ...restPrepared,
      descriptor,
      socketUrl: appendOrchestrationProtocol(prepared.socketUrl),
      ...(quicRpc === undefined ? {} : { quicRpc }),
    };
  });

  return ConnectionResolver.of({ prepare, prepareForUpdate: authorize });
});

export const layer = Layer.effect(ConnectionResolver, make);
