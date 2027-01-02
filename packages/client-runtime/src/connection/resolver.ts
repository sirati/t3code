import { msg } from "gt-i18n";
import { translatableDetail } from "../errors/translatable.ts";
import type { ExecutionEnvironmentDescriptor } from "@t3tools/contracts/environment";
import { withRelayClientTracing } from "@t3tools/shared/relayTracing";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";

import {
  clientAnalyticsParams,
  currentClientAnalyticsParams,
  rpcSocketUrl,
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
import { isLoopbackHttpBaseUrl, resolveBearerWithQuic } from "./quicRoutePolicy.ts";
import { fetchRemoteEnvironmentDescriptor } from "../environment/descriptor.ts";

export class ConnectionResolver extends Context.Service<
  ConnectionResolver,
  {
    readonly prepare: (
      entry: ConnectionCatalogEntry,
    ) => Effect.Effect<PreparedSocket, ConnectionAttemptError>;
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

type HeadersOrTicketOr<A> = A | RemoteEnvironmentAuthorization.HeadersOrTicket<A>;
export type PreparedSocket = HeadersOrTicketOr<PreparedConnection>;

/** Prepares a socket the host is known to accept: its ticket request asks about the credential. */
export const withTicket = (socket: PreparedSocket) =>
  "withTicket" in socket ? socket.withTicket : Effect.succeed(socket);

const isBearerProfile = Schema.is(BearerConnectionProfile);
const isSshProfile = Schema.is(SshConnectionProfile);
const isBearerCredential = Schema.is(BearerConnectionCredential);

const makePrimaryBroker = Effect.fn("clientRuntime.connection.broker.makePrimary")(function* () {
  const auth = yield* ClientCapabilities.PrimaryEnvironmentAuth;
  const presentation = yield* ClientCapabilities.ClientPresentation;
  const remote = yield* RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization;
  const quicGateway = yield* ClientCapabilities.QuicTunnelGateway;

  return Effect.fn("clientRuntime.connection.broker.primary")(function* (
    target: PrimaryConnectionTarget,
  ) {
    const tunneled = !isLoopbackHttpBaseUrl(target.httpBaseUrl)
      ? yield* quicGateway.resolvePinned !== undefined
          ? quicGateway
              .resolvePinned({
                httpBaseUrl: target.httpBaseUrl,
                wsBaseUrl: target.wsBaseUrl,
              })
              .pipe(
                Effect.filterOrElse(Option.isSome, () =>
                  quicGateway.resolve({
                    httpBaseUrl: target.httpBaseUrl,
                    wsBaseUrl: target.wsBaseUrl,
                  }),
                ),
              )
          : quicGateway.resolve({
              httpBaseUrl: target.httpBaseUrl,
              wsBaseUrl: target.wsBaseUrl,
            })
      : Option.none<ClientCapabilities.QuicTunneledEndpoint>();
    const httpBaseUrl = Option.isSome(tunneled) ? tunneled.value.httpBaseUrl : target.httpBaseUrl;
    const wsBaseUrl = Option.isSome(tunneled) ? tunneled.value.wsBaseUrl : target.wsBaseUrl;
    const quicRpc =
      Option.isSome(tunneled) &&
      tunneled.value.tunnelKey !== undefined &&
      tunneled.value.quicRpcStreams !== false
        ? {
            tunnelKey: tunneled.value.tunnelKey,
            httpBaseUrl: tunneled.value.httpBaseUrl,
            ...(tunneled.value.quicChannelPool === true ? { quicChannelPool: true } : {}),
          }
        : undefined;

    const bearerToken = yield* auth.bearerToken;
    if (Option.isNone(bearerToken)) {
      const params = yield* clientAnalyticsParams(presentation.metadata, "direct");
      return {
        environmentId: target.environmentId,
        label: target.label,
        httpBaseUrl,
        socketUrl: rpcSocketUrl(wsBaseUrl, params),
        httpAuthorization: null,
        target,
        ...(quicRpc === undefined ? {} : { quicRpc }),
      } satisfies PreparedConnection;
    }

    const authorized = yield* remote.authorizeBearer({
      expectedEnvironmentId: target.environmentId,
      httpBaseUrl,
      wsBaseUrl,
      bearerToken: bearerToken.value,
      connectionMethod: "direct",
      ...(Option.isSome(tunneled) ? { tunneled: true } : {}),
    });
    return {
      ...authorized,
      target,
      ...(quicRpc === undefined ? {} : { quicRpc }),
    } satisfies PreparedConnection;
  });
});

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
      quicChannelPoolEligible = false,
    ): Effect.fn.Return<
      HeadersOrTicketOr<Omit<PreparedConnection, "target">>,
      ConnectionAttemptError
    > {
      const target = entry.target;
      const quicRpc =
        tunneled && quicTunnelKey !== undefined && quicRpcEligible
          ? {
              tunnelKey: quicTunnelKey,
              httpBaseUrl,
              ...(quicChannelPoolEligible ? { quicChannelPool: true } : {}),
            }
          : undefined;
      const attachQuicRpc = (
        socket: RemoteEnvironmentAuthorization.AuthorizedSocket,
      ): HeadersOrTicketOr<Omit<PreparedConnection, "target">> => {
        if (quicRpc === undefined) return socket;
        const withQuicRpc = (
          authorized: RemoteEnvironmentAuthorization.AuthorizedRemoteEnvironment,
        ): Omit<PreparedConnection, "target"> => ({ ...authorized, quicRpc });
        return "withTicket" in socket
          ? {
              withHeaders: Effect.map(socket.withHeaders, withQuicRpc),
              withTicket: Effect.map(socket.withTicket, withQuicRpc),
            }
          : withQuicRpc(socket);
      };
      if (profile.authorization === "t3-connect") {
        return attachQuicRpc(
          yield* remote.authorizeDpop({
            expectedEnvironmentId: target.environmentId,
            directEndpoint: { httpBaseUrl, wsBaseUrl, ...(tunneled ? { tunneled: true } : {}) },
          }),
        );
      }
      const credential = yield* credentials.get(credentialConnectionId(target.connectionId)).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => Effect.fail(credentialMissingError(target.connectionId)),
            onSome: Effect.succeed,
          }),
        ),
      );
      return attachQuicRpc(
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
            }),
      );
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
    return yield* resolveBearerWithQuic({
      entry,
      profile,
      quicGateway,
      httpClient,
      remote,
      credentials,
      authorizeWithEndpoint: (
        httpBaseUrl,
        wsBaseUrl,
        tunneled,
        quicTunnelKey,
        quicRpcEligible,
        quicChannelPoolEligible,
      ) =>
        authorizeWithEndpoint(
          entry,
          profile,
          httpBaseUrl,
          wsBaseUrl,
          tunneled,
          quicTunnelKey,
          quicRpcEligible,
          quicChannelPoolEligible,
        ),
    });
  });
});

const makeRelayBroker = Effect.fn("clientRuntime.connection.broker.makeRelay")(function* () {
  const remote = yield* RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization;

  return Effect.fnUntraced(
    function* (target: RelayConnectionTarget) {
      return yield* remote.authorizeDpop({ expectedEnvironmentId: target.environmentId });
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
  ): Effect.fn.Return<
    HeadersOrTicketOr<Omit<PreparedConnection, "target">>,
    ConnectionAttemptError
  > {
    const target: ConnectionTarget = entry.target;
    yield* Effect.annotateCurrentSpan({
      "connection.environment.id": target.environmentId,
      "connection.target.kind": target._tag,
    });
    return yield* (() => {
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
  });

  const complete = Effect.fnUntraced(function* (
    target: ConnectionTarget,
    authorized: Omit<PreparedConnection, "target">,
  ) {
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
    // The descriptor fetch takes time, and the user can turn telemetry off during it.
    const socketUrl = yield* currentClientAnalyticsParams(prepared.socketUrl);
    return { prepared: { ...prepared, target, socketUrl }, descriptor };
  });

  const completeForOrchestration = Effect.fnUntraced(function* (
    target: ConnectionTarget,
    authorized: Omit<PreparedConnection, "target">,
  ) {
    const { prepared, descriptor } = yield* complete(target, authorized);
    const compatibilityError = orchestrationProtocolCompatibilityError(descriptor);
    if (compatibilityError !== null) {
      return yield* compatibilityError;
    }
    const { quicRpc: candidateQuicRpc, ...restPrepared } = prepared;
    const quicRpc =
      candidateQuicRpc !== undefined &&
      quicRpcTransport.available &&
      descriptor.capabilities.quicTransport?.quicRpcStreams === true
        ? {
            tunnelKey: candidateQuicRpc.tunnelKey,
            httpBaseUrl: candidateQuicRpc.httpBaseUrl,
            ...(candidateQuicRpc.quicChannelPool === true &&
            descriptor.capabilities.quicTransport?.quicChannelPool === true
              ? { quicChannelPool: true }
              : {}),
          }
        : undefined;
    return {
      ...restPrepared,
      descriptor,
      socketUrl: appendOrchestrationProtocol(prepared.socketUrl),
      ...(quicRpc === undefined ? {} : { quicRpc }),
    };
  });

  const prepare = Effect.fn("clientRuntime.connection.broker.prepare")(function* (
    entry: ConnectionCatalogEntry,
  ) {
    const authorized = yield* authorize(entry);
    const finish = (socket: Omit<PreparedConnection, "target">) =>
      completeForOrchestration(entry.target, socket);
    return "withTicket" in authorized
      ? {
          withHeaders: Effect.flatMap(authorized.withHeaders, finish),
          withTicket: Effect.flatMap(authorized.withTicket, finish),
        }
      : yield* finish(authorized);
  });

  return ConnectionResolver.of({
    prepare,
    // The updater opens one socket and has no second attempt for a refused upgrade.
    prepareForUpdate: Effect.fnUntraced(function* (entry) {
      const authorized = yield* authorize(entry);
      const { quicRpc: _quicRpc, ...socket } =
        "withTicket" in authorized ? yield* authorized.withTicket : authorized;
      return yield* complete(entry.target, socket);
    }),
  });
});

export const layer = Layer.effect(ConnectionResolver, make);
