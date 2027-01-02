import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  ExecutionEnvironmentDescriptor,
  ORCHESTRATION_PROTOCOL_VERSION,
} from "@t3tools/contracts/environment";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import * as RemoteEnvironmentAuthorization from "../authorization/service.ts";
import * as ClientCapabilities from "../platform/capabilities.ts";
import {
  BearerConnectionCredential,
  BearerConnectionProfile,
  type ConnectionCatalogEntry,
} from "./catalog.ts";
import * as Connectivity from "./connectivity.ts";
import * as ConnectionCredentialStore from "./credentialStore.ts";
import * as ConnectionDriver from "./driver.ts";
import {
  BearerConnectionTarget,
  ConnectionBlockedError,
  ConnectionTransientError,
  PrimaryConnectionTarget,
} from "./model.ts";
import { canUpgradeLeaseToQuic } from "./quicRoutePolicy.ts";
import * as ConnectionProfileStore from "./profileStore.ts";
import * as ConnectionResolver from "./resolver.ts";
import * as EnvironmentSupervisor from "./supervisor.ts";
import * as ConnectionWakeups from "./wakeups.ts";
import * as RpcSession from "../rpc/session.ts";

const ENVIRONMENT_ID = EnvironmentId.make("env-quic-race");
const REMOTE_HTTP = "https://papa.example.ts.net";
const REMOTE_WS = "wss://papa.example.ts.net";
const QUIC_LOCAL_HTTP = "http://127.0.0.1:41234";
const QUIC_LOCAL_WS = "ws://127.0.0.1:41234";

const DESCRIPTOR: ExecutionEnvironmentDescriptor = {
  environmentId: ENVIRONMENT_ID,
  label: "Papa",
  platform: { os: "linux", arch: "x64" },
  serverVersion: "0.1.17",
  orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
  capabilities: {
    repositoryIdentity: true,
    quicTransport: {
      port: 3773,
      fingerprintSha256: "a".repeat(64),
      alpn: "t3-quic/2",
      adaptiveRedundancy: true,
    },
  },
};

const encodeDescriptor = Schema.encodeSync(Schema.fromJsonString(ExecutionEnvironmentDescriptor));

const ENTRY: ConnectionCatalogEntry = {
  target: new BearerConnectionTarget({
    environmentId: ENVIRONMENT_ID,
    label: "Papa",
    connectionId: "conn-1",
  }),
  profile: Option.some(
    new BearerConnectionProfile({
      connectionId: "conn-1",
      environmentId: ENVIRONMENT_ID,
      label: "Papa",
      httpBaseUrl: REMOTE_HTTP,
      wsBaseUrl: REMOTE_WS,
    }),
  ),
  enabled: true,
  pinned: false,
};

type QuicGatewayService = ReturnType<typeof ClientCapabilities.QuicTunnelGateway.defaultValue>;

const unsupportedInTest = (feature: string) =>
  Effect.fail(
    new ConnectionBlockedError({
      reason: "unsupported",
      detail: `${feature} is not enabled in this test`,
    }),
  );

function makeTestLayers(input: {
  readonly httpClient: HttpClient.HttpClient;
  readonly quicGateway: QuicGatewayService;
  readonly quicRpcTransport?: ClientCapabilities.QuicRpcTransportService;
  readonly descriptor?: ExecutionEnvironmentDescriptor;
  readonly onAuthorize?: (httpBaseUrl: string, tunneled?: boolean) => void;
  readonly failAuthorizeFor?: (httpBaseUrl: string) => ConnectionTransientError | undefined;
}) {
  const remembered: Array<{ readonly url: string; readonly keepsItsHost: boolean }> = [];
  const credentials = new Map([["conn-1", new BearerConnectionCredential({ token: "tok" })]]);
  const profiles = new Map([["conn-1", Option.getOrThrow(ENTRY.profile)]]);

  const remoteAuth = RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization.of({
    authorizeBearer: (args) =>
      Effect.suspend(() => {
        input.onAuthorize?.(args.httpBaseUrl, args.tunneled);
        const failure = input.failAuthorizeFor?.(args.httpBaseUrl);
        if (failure !== undefined) {
          return Effect.fail(failure);
        }
        return Effect.succeed({
          environmentId: ENVIRONMENT_ID,
          label: "Papa",
          httpBaseUrl: args.httpBaseUrl,
          socketUrl: `${args.wsBaseUrl}/ws`,
          descriptor: input.descriptor ?? DESCRIPTOR,
          httpAuthorization: { _tag: "Bearer", token: args.bearerToken },
        });
      }),
    rememberCheckedDescriptor: (url, _descriptor, keepsItsHost) =>
      Effect.sync(() => {
        remembered.push({ url, keepsItsHost });
      }),
    authorizeDpop: () => unsupportedInTest("dpop"),
    authorizeDirectDpop: () => unsupportedInTest("direct-dpop"),
    authorizeDirectDpopHttp: () => unsupportedInTest("direct-dpop-http"),
    authorizeDpopHttp: () => unsupportedInTest("dpop-http"),
    renewDpopBeforeExpiry: () => Effect.void,
  });

  const baseLayer = Layer.mergeAll(
    Layer.succeed(HttpClient.HttpClient, input.httpClient),
    Layer.succeed(ClientCapabilities.QuicTunnelGateway, input.quicGateway),
    Layer.succeed(
      ClientCapabilities.QuicRpcTransport,
      input.quicRpcTransport ?? ClientCapabilities.QuicRpcTransport.defaultValue(),
    ),
    Layer.succeed(RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization, remoteAuth),
    Layer.succeed(
      ConnectionCredentialStore.ConnectionCredentialStore,
      ConnectionCredentialStore.ConnectionCredentialStore.of({
        get: (id) => Effect.sync(() => Option.fromNullishOr(credentials.get(id))),
        put: (id, value) =>
          Effect.sync(() => {
            if (value._tag === "BearerConnectionCredential") credentials.set(id, value);
          }),
        remove: (id) =>
          Effect.sync(() => {
            credentials.delete(id);
          }),
      }),
    ),
    Layer.succeed(
      ConnectionProfileStore.ConnectionProfileStore,
      ConnectionProfileStore.ConnectionProfileStore.of({
        get: (id) => Effect.sync(() => Option.fromNullishOr(profiles.get(id))),
        put: (profile) =>
          Effect.sync(() => {
            if (profile._tag === "BearerConnectionProfile") {
              profiles.set(profile.connectionId, profile);
            }
          }),
        remove: (id) =>
          Effect.sync(() => {
            profiles.delete(id);
          }),
      }),
    ),
    Layer.succeed(
      ClientCapabilities.PrimaryEnvironmentAuth,
      ClientCapabilities.PrimaryEnvironmentAuth.of({ bearerToken: Effect.succeedNone }),
    ),
    Layer.succeed(
      ClientCapabilities.ClientPresentation,
      ClientCapabilities.ClientPresentation.of({
        metadata: {
          label: "Test",
          deviceType: "desktop",
          surface: "desktop",
        },
      }),
    ),
    Layer.succeed(
      ClientCapabilities.SshEnvironmentGateway,
      ClientCapabilities.SshEnvironmentGateway.of({
        provision: () => unsupportedInTest("ssh-provision"),
        prepare: () => unsupportedInTest("ssh-prepare"),
        disconnect: () => Effect.void,
      }),
    ),
    Layer.succeed(
      RpcSession.RpcSessionFactory,
      RpcSession.RpcSessionFactory.of({
        connect: () => unsupportedInTest("rpc-connect"),
      }),
    ),
    Connectivity.layer({
      status: Effect.succeed("online"),
      changes: Stream.empty,
    }),
    ConnectionWakeups.layer({
      changes: Stream.empty,
    }),
  );

  const resolverLayer = ConnectionResolver.layer.pipe(Layer.provide(baseLayer));
  const driverLayer = ConnectionDriver.layer.pipe(
    Layer.provide(Layer.merge(baseLayer, resolverLayer)),
  );

  return {
    layer: Layer.mergeAll(baseLayer, resolverLayer, driverLayer),
    remembered,
  };
}

describe("parallel QUIC + HTTP reconnect", () => {
  it.effect("connects over pinned QUIC immediately without hitting dead/stalled direct HTTPS", () =>
    Effect.gen(function* () {
      const authorizedCalls: Array<{ readonly url: string; readonly tunneled?: boolean }> = [];
      const remoteHttpRequests: Array<string> = [];
      const httpClient = HttpClient.make((req) => {
        if (req.url.startsWith(REMOTE_HTTP)) {
          remoteHttpRequests.push(req.url);
          // Simulate a blackholed HTTPS path that never completes within the test window.
          return Effect.never;
        }
        return Effect.succeed(
          HttpClientResponse.fromWeb(
            req,
            new Response(encodeDescriptor(DESCRIPTOR), {
              status: 200,
              headers: { "content-type": "application/json" },
            }),
          ),
        );
      });

      const { layer, remembered } = makeTestLayers({
        httpClient,
        quicGateway: {
          resolvePinned: () =>
            Effect.succeedSome({
              httpBaseUrl: QUIC_LOCAL_HTTP,
              wsBaseUrl: QUIC_LOCAL_WS,
            }),
          resolve: () => Effect.succeedNone,
        },
        onAuthorize: (url, tunneled) =>
          authorizedCalls.push({ url, ...(tunneled === undefined ? {} : { tunneled }) }),
      });

      const { preflight, prepared } = yield* Effect.gen(function* () {
        const driver = yield* ConnectionDriver.ConnectionDriver;
        const resolver = yield* ConnectionResolver.ConnectionResolver;
        const preflight = yield* driver.preflight(ENTRY, {
          target: ENTRY.target,
          profile: ENTRY.profile,
        });
        const prepared = yield* ConnectionResolver.withTicket(yield* resolver.prepare(ENTRY));
        return { preflight, prepared };
      }).pipe(Effect.provide(layer));

      expect(preflight).toBe("ready");
      expect(prepared.httpBaseUrl).toBe(QUIC_LOCAL_HTTP);
      expect(authorizedCalls).toEqual([
        { url: QUIC_LOCAL_HTTP, tunneled: true },
        { url: QUIC_LOCAL_HTTP, tunneled: true },
      ]);
      // Fast pinned QUIC must win the head-start without ever opening a TCP probe.
      expect(remoteHttpRequests).toEqual([]);
      expect(remembered.some((entry) => entry.url === QUIC_LOCAL_HTTP && entry.keepsItsHost)).toBe(
        true,
      );
    }),
  );

  it.effect(
    "connects over slower WAN pinned QUIC when direct TCP fails fast with ECONNREFUSED",
    () =>
      Effect.gen(function* () {
        const authorizedUrls: Array<string> = [];
        const httpClient = HttpClient.make((req) => {
          if (req.url.startsWith(REMOTE_HTTP)) {
            return Effect.fail(
              new HttpClientError.HttpClientError({
                reason: new HttpClientError.TransportError({
                  request: req,
                  cause: new Error("ECONNREFUSED"),
                }),
              }),
            );
          }
          return Effect.succeed(
            HttpClientResponse.fromWeb(
              req,
              new Response(encodeDescriptor(DESCRIPTOR), {
                status: 200,
                headers: { "content-type": "application/json" },
              }),
            ),
          );
        });

        const { layer } = makeTestLayers({
          httpClient,
          quicGateway: {
            resolvePinned: () =>
              Effect.sleep("220 millis").pipe(
                Effect.as(
                  Option.some({
                    httpBaseUrl: QUIC_LOCAL_HTTP,
                    wsBaseUrl: QUIC_LOCAL_WS,
                  }),
                ),
              ),
            resolve: () => Effect.succeedNone,
          },
          onAuthorize: (url) => authorizedUrls.push(url),
        });

        const fiber = yield* Effect.forkChild(
          Effect.gen(function* () {
            const driver = yield* ConnectionDriver.ConnectionDriver;
            const resolver = yield* ConnectionResolver.ConnectionResolver;
            const preflight = yield* driver.preflight(ENTRY, {
              target: ENTRY.target,
              profile: ENTRY.profile,
            });
            const prepared = yield* ConnectionResolver.withTicket(yield* resolver.prepare(ENTRY));
            return { preflight, prepared };
          }).pipe(Effect.provide(layer)),
        );

        // Advance TestClock past both the 100ms head-start and the 220ms WAN QUIC dial (3 calls:
        // preflight checkRoute, preflight prepare, and resolver.prepare).
        yield* TestClock.adjust("1 second");
        const { preflight, prepared } = yield* Fiber.join(fiber);

        expect(preflight).toBe("ready");
        expect(prepared.httpBaseUrl).toBe(QUIC_LOCAL_HTTP);
        expect(authorizedUrls).toEqual([QUIC_LOCAL_HTTP, QUIC_LOCAL_HTTP]);
      }),
  );

  it.effect(
    "preserves QUIC transient error without retrying dead TCP when TCP already failed",
    () =>
      Effect.gen(function* () {
        const authorizedUrls: Array<string> = [];
        let remoteAttempts = 0;
        const httpClient = HttpClient.make((req) => {
          if (req.url.startsWith(REMOTE_HTTP)) {
            remoteAttempts += 1;
            return Effect.fail(
              new HttpClientError.HttpClientError({
                reason: new HttpClientError.TransportError({
                  request: req,
                  cause: new Error("ECONNREFUSED"),
                }),
              }),
            );
          }
          return Effect.succeed(
            HttpClientResponse.fromWeb(
              req,
              new Response(encodeDescriptor(DESCRIPTOR), {
                status: 200,
                headers: { "content-type": "application/json" },
              }),
            ),
          );
        });

        const quicError = new ConnectionTransientError({
          reason: "remote-unavailable",
          detail: "QUIC session transiently interrupted",
        });

        const { layer } = makeTestLayers({
          httpClient,
          quicGateway: {
            resolvePinned: () =>
              Effect.sleep("200 millis").pipe(
                Effect.as(
                  Option.some({
                    httpBaseUrl: QUIC_LOCAL_HTTP,
                    wsBaseUrl: QUIC_LOCAL_WS,
                  }),
                ),
              ),
            resolve: () => Effect.succeedNone,
          },
          onAuthorize: (url) => authorizedUrls.push(url),
          failAuthorizeFor: (url) => (url === QUIC_LOCAL_HTTP ? quicError : undefined),
        });

        const fiber = yield* Effect.forkChild(
          Effect.gen(function* () {
            const resolver = yield* ConnectionResolver.ConnectionResolver;
            return yield* resolver.prepare(ENTRY).pipe(Effect.flip);
          }).pipe(Effect.provide(layer)),
        );

        yield* TestClock.adjust("500 millis");
        const error = yield* Fiber.join(fiber);

        expect(error).toBe(quicError);
        // Must NOT have called authorizeBearer on dead REMOTE_HTTP after TCP already failed.
        expect(authorizedUrls).toEqual([QUIC_LOCAL_HTTP]);
        expect(remoteAttempts).toBe(1);
      }),
  );

  it.effect("checkHost keeps descriptor cache for QUIC loopback connections", () =>
    Effect.gen(function* () {
      const requestedUrls: Array<string> = [];
      const httpClient = HttpClient.make((req) => {
        requestedUrls.push(req.url);
        if (req.url.startsWith(QUIC_LOCAL_HTTP)) {
          return Effect.succeed(
            HttpClientResponse.fromWeb(
              req,
              new Response(encodeDescriptor(DESCRIPTOR), {
                status: 200,
                headers: { "content-type": "application/json" },
              }),
            ),
          );
        }
        return Effect.never;
      });

      const { layer, remembered } = makeTestLayers({
        httpClient,
        quicGateway: {
          resolvePinned: () => Effect.succeedNone,
          resolve: () => Effect.succeedNone,
        },
      });

      const check = yield* Effect.gen(function* () {
        const driver = yield* ConnectionDriver.ConnectionDriver;
        return yield* driver.checkHost({
          environmentId: ENVIRONMENT_ID,
          label: "Papa",
          httpBaseUrl: QUIC_LOCAL_HTTP,
          socketUrl: `${QUIC_LOCAL_WS}/ws`,
          httpAuthorization: { _tag: "Bearer", token: "tok" },
          target: ENTRY.target,
        });
      }).pipe(Effect.provide(layer));

      expect(check).toBe("answered");
      expect(requestedUrls).toEqual([`${QUIC_LOCAL_HTTP}/.well-known/t3/environment`]);
      expect(remembered).toEqual([{ url: QUIC_LOCAL_HTTP, keepsItsHost: true }]);
    }),
  );

  it("does not apply the 3-second LAN timeout to a tunneled QUIC loopback endpoint", () => {
    expect(
      RemoteEnvironmentAuthorization.directEndpointDescriptorTimeoutMs({
        httpBaseUrl: QUIC_LOCAL_HTTP,
        connectionMethod: "direct",
        tunneled: true,
      }),
    ).toBeUndefined();
    expect(
      RemoteEnvironmentAuthorization.directEndpointDescriptorTimeoutMs({
        httpBaseUrl: QUIC_LOCAL_HTTP,
        connectionMethod: "direct",
      }),
    ).toBe(3_000);
    expect(
      RemoteEnvironmentAuthorization.directEndpointDescriptorTimeoutMs({
        httpBaseUrl: REMOTE_HTTP,
        connectionMethod: "direct",
      }),
    ).toBeUndefined();
  });

  it.effect("falls back to direct HTTPS in parallel when pinned QUIC fails", () =>
    Effect.gen(function* () {
      const authorizedUrls: Array<string> = [];
      const httpClient = HttpClient.make((req) => {
        if (req.url.startsWith(REMOTE_HTTP)) {
          return Effect.succeed(
            HttpClientResponse.fromWeb(
              req,
              new Response(encodeDescriptor(DESCRIPTOR), {
                status: 200,
                headers: { "content-type": "application/json" },
              }),
            ),
          );
        }
        return Effect.fail(
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({
              request: req,
              cause: new Error("unreachable"),
            }),
          }),
        );
      });

      const { layer } = makeTestLayers({
        httpClient,
        quicGateway: {
          resolvePinned: () => Effect.succeedNone,
          resolve: () => Effect.succeedNone,
        },
        onAuthorize: (url) => authorizedUrls.push(url),
      });

      const prepared = yield* Effect.gen(function* () {
        const resolver = yield* ConnectionResolver.ConnectionResolver;
        return yield* ConnectionResolver.withTicket(yield* resolver.prepare(ENTRY));
      }).pipe(Effect.provide(layer));

      expect(prepared.httpBaseUrl).toBe(REMOTE_HTTP);
      expect(authorizedUrls).toEqual([REMOTE_HTTP]);
    }),
  );

  it.effect(
    "attaches prepared.quicRpc only when tunnelKey, QuicRpcTransport, and server quicRpcStreams are all enabled",
    () =>
      Effect.gen(function* () {
        const tunnelKey = `papa.example.ts.net:3773:${"a".repeat(64)}`;
        const descriptorWithRpcStreams: ExecutionEnvironmentDescriptor = {
          ...DESCRIPTOR,
          capabilities: {
            ...DESCRIPTOR.capabilities,
            quicTransport: {
              ...DESCRIPTOR.capabilities.quicTransport!,
              quicRpcStreams: true,
            },
          },
        };
        const httpClient = HttpClient.make((req) =>
          req.url.startsWith(REMOTE_HTTP)
            ? Effect.never
            : Effect.succeed(
                HttpClientResponse.fromWeb(
                  req,
                  new Response(encodeDescriptor(descriptorWithRpcStreams), {
                    status: 200,
                    headers: { "content-type": "application/json" },
                  }),
                ),
              ),
        );
        const makeWithRpcDescriptor = (available: boolean, serverSupports: boolean) =>
          makeTestLayers({
            httpClient,
            descriptor: serverSupports ? descriptorWithRpcStreams : DESCRIPTOR,
            quicGateway: {
              resolvePinned: () =>
                Effect.succeedSome({
                  httpBaseUrl: QUIC_LOCAL_HTTP,
                  wsBaseUrl: QUIC_LOCAL_WS,
                  tunnelKey,
                  quicRpcStreams: serverSupports,
                }),
              resolve: () => Effect.succeedNone,
            },
            quicRpcTransport: {
              available,
              openStream: () => Effect.succeed(1),
              closeStream: () => Effect.void,
              subscribeEvents: () => () => {},
            },
          }).layer;

        const enabled = yield* Effect.gen(function* () {
          const resolver = yield* ConnectionResolver.ConnectionResolver;
          return yield* ConnectionResolver.withTicket(yield* resolver.prepare(ENTRY));
        }).pipe(Effect.provide(makeWithRpcDescriptor(true, true)));
        expect(enabled.quicRpc).toEqual({
          tunnelKey,
          httpBaseUrl: QUIC_LOCAL_HTTP,
        });

        const noClientTransport = yield* Effect.gen(function* () {
          const resolver = yield* ConnectionResolver.ConnectionResolver;
          return yield* ConnectionResolver.withTicket(yield* resolver.prepare(ENTRY));
        }).pipe(Effect.provide(makeWithRpcDescriptor(false, true)));
        expect(noClientTransport.quicRpc).toBeUndefined();

        const noServerSupport = yield* Effect.gen(function* () {
          const resolver = yield* ConnectionResolver.ConnectionResolver;
          return yield* ConnectionResolver.withTicket(yield* resolver.prepare(ENTRY));
        }).pipe(Effect.provide(makeWithRpcDescriptor(true, false)));
        expect(noServerSupport.quicRpc).toBeUndefined();

        // Strict intersection for quicChannelPool: enabled ONLY when both client tunnel and server descriptor advertise it.
        const descriptorWithPool: ExecutionEnvironmentDescriptor = {
          ...descriptorWithRpcStreams,
          capabilities: {
            ...descriptorWithRpcStreams.capabilities,
            quicTransport: {
              ...descriptorWithRpcStreams.capabilities.quicTransport!,
              quicChannelPool: true,
            },
          },
        };
        const makePoolCase = (clientPool: boolean | undefined, serverPool: boolean) => {
          const activeDescriptor = serverPool ? descriptorWithPool : descriptorWithRpcStreams;
          const poolHttpClient = HttpClient.make((req) =>
            req.url.startsWith(REMOTE_HTTP)
              ? Effect.never
              : Effect.succeed(
                  HttpClientResponse.fromWeb(
                    req,
                    new Response(encodeDescriptor(activeDescriptor), {
                      status: 200,
                      headers: { "content-type": "application/json" },
                    }),
                  ),
                ),
          );
          return makeTestLayers({
            httpClient: poolHttpClient,
            descriptor: activeDescriptor,
            quicGateway: {
              resolvePinned: () =>
                Effect.succeedSome({
                  httpBaseUrl: QUIC_LOCAL_HTTP,
                  wsBaseUrl: QUIC_LOCAL_WS,
                  tunnelKey,
                  quicRpcStreams: true,
                  ...(clientPool === undefined ? {} : { quicChannelPool: clientPool }),
                }),
              resolve: () => Effect.succeedNone,
            },
            quicRpcTransport: {
              available: true,
              openStream: () => Effect.succeed(1),
              closeStream: () => Effect.void,
              subscribeEvents: () => () => {},
            },
          }).layer;
        };

        const bothPool = yield* Effect.gen(function* () {
          const resolver = yield* ConnectionResolver.ConnectionResolver;
          return yield* resolver.prepare(ENTRY).pipe(Effect.flatMap(ConnectionResolver.withTicket));
        }).pipe(Effect.provide(makePoolCase(true, true)));
        expect(bothPool.quicRpc).toEqual({
          tunnelKey,
          httpBaseUrl: QUIC_LOCAL_HTTP,
          quicChannelPool: true,
        });

        const clientOnlyPool = yield* Effect.gen(function* () {
          const resolver = yield* ConnectionResolver.ConnectionResolver;
          return yield* resolver.prepare(ENTRY).pipe(Effect.flatMap(ConnectionResolver.withTicket));
        }).pipe(Effect.provide(makePoolCase(true, false)));
        expect(clientOnlyPool.quicRpc).toEqual({
          tunnelKey,
          httpBaseUrl: QUIC_LOCAL_HTTP,
        });

        const serverOnlyPool = yield* Effect.gen(function* () {
          const resolver = yield* ConnectionResolver.ConnectionResolver;
          return yield* resolver.prepare(ENTRY).pipe(Effect.flatMap(ConnectionResolver.withTicket));
        }).pipe(Effect.provide(makePoolCase(undefined, true)));
        expect(serverOnlyPool.quicRpc).toEqual({
          tunnelKey,
          httpBaseUrl: QUIC_LOCAL_HTTP,
        });
      }),
  );

  it.effect(
    "waits for a high-RTT QUIC dial (650ms) behind a fast HTTPS probe (150ms) when the server advertises QUIC",
    () =>
      Effect.gen(function* () {
        const tunnelKey = `papa.example.ts.net:3773:${"a".repeat(64)}`;
        const descriptorWithRpcStreams: ExecutionEnvironmentDescriptor = {
          ...DESCRIPTOR,
          capabilities: {
            ...DESCRIPTOR.capabilities,
            quicTransport: {
              ...DESCRIPTOR.capabilities.quicTransport!,
              quicRpcStreams: true,
            },
          },
        };
        const httpClient = HttpClient.make((req) =>
          Effect.sleep(req.url.startsWith(REMOTE_HTTP) ? "150 millis" : "10 millis").pipe(
            Effect.as(
              HttpClientResponse.fromWeb(
                req,
                new Response(encodeDescriptor(descriptorWithRpcStreams), {
                  status: 200,
                  headers: { "content-type": "application/json" },
                }),
              ),
            ),
          ),
        );

        const { layer } = makeTestLayers({
          httpClient,
          descriptor: descriptorWithRpcStreams,
          quicGateway: {
            resolvePinned: () =>
              Effect.sleep("650 millis").pipe(
                Effect.as(
                  Option.some({
                    httpBaseUrl: QUIC_LOCAL_HTTP,
                    wsBaseUrl: QUIC_LOCAL_WS,
                    tunnelKey,
                    quicRpcStreams: true,
                  }),
                ),
              ),
            resolve: () => Effect.succeedNone,
          },
          quicRpcTransport: {
            available: true,
            openStream: () => Effect.succeed(1),
            closeStream: () => Effect.void,
            subscribeEvents: () => () => {},
          },
        });

        const fiber = yield* Effect.forkChild(
          Effect.gen(function* () {
            const resolver = yield* ConnectionResolver.ConnectionResolver;
            return yield* ConnectionResolver.withTicket(yield* resolver.prepare(ENTRY));
          }).pipe(Effect.provide(layer)),
        );

        yield* TestClock.adjust("1 second");
        const prepared = yield* Fiber.join(fiber);

        expect(prepared.httpBaseUrl).toBe(QUIC_LOCAL_HTTP);
        expect(prepared.quicRpc).toEqual({
          tunnelKey,
          httpBaseUrl: QUIC_LOCAL_HTTP,
        });
      }),
  );

  it.effect(
    "dials advertised QUIC via resolve() immediately when resolvePinned() misses after a cert rotation",
    () =>
      Effect.gen(function* () {
        const tunnelKey = `papa.example.ts.net:3773:${"b".repeat(64)}`;
        const descriptorWithRpcStreams: ExecutionEnvironmentDescriptor = {
          ...DESCRIPTOR,
          capabilities: {
            ...DESCRIPTOR.capabilities,
            quicTransport: {
              port: 3773,
              fingerprintSha256: "b".repeat(64),
              alpn: "t3-quic/2",
              adaptiveRedundancy: true,
              quicRpcStreams: true,
            },
          },
        };
        const httpClient = HttpClient.make((req) =>
          Effect.sleep("50 millis").pipe(
            Effect.as(
              HttpClientResponse.fromWeb(
                req,
                new Response(encodeDescriptor(descriptorWithRpcStreams), {
                  status: 200,
                  headers: { "content-type": "application/json" },
                }),
              ),
            ),
          ),
        );

        const { layer } = makeTestLayers({
          httpClient,
          descriptor: descriptorWithRpcStreams,
          quicGateway: {
            // Fails after the 100ms head-start (e.g. rotated cert pin rejected during handshake).
            resolvePinned: () => Effect.sleep("200 millis").pipe(Effect.as(Option.none())),
            resolve: () =>
              Effect.succeedSome({
                httpBaseUrl: QUIC_LOCAL_HTTP,
                wsBaseUrl: QUIC_LOCAL_WS,
                tunnelKey,
                quicRpcStreams: true,
              }),
          },
          quicRpcTransport: {
            available: true,
            openStream: () => Effect.succeed(1),
            closeStream: () => Effect.void,
            subscribeEvents: () => () => {},
          },
        });

        const fiber = yield* Effect.forkChild(
          Effect.gen(function* () {
            const resolver = yield* ConnectionResolver.ConnectionResolver;
            return yield* ConnectionResolver.withTicket(yield* resolver.prepare(ENTRY));
          }).pipe(Effect.provide(layer)),
        );

        yield* TestClock.adjust("500 millis");
        const prepared = yield* Fiber.join(fiber);
        expect(prepared.httpBaseUrl).toBe(QUIC_LOCAL_HTTP);
        expect(prepared.quicRpc).toEqual({
          tunnelKey,
          httpBaseUrl: QUIC_LOCAL_HTTP,
        });
      }),
  );

  it.effect(
    "supervisor upgrades a direct HTTPS bearer session to QUIC seamlessly once QUIC becomes ready",
    () =>
      Effect.gen(function* () {
        let quicReady = false;
        const tunnelKey = `papa.example.ts.net:3773:${"a".repeat(64)}`;
        const descriptorWithRpcStreams: ExecutionEnvironmentDescriptor = {
          ...DESCRIPTOR,
          capabilities: {
            ...DESCRIPTOR.capabilities,
            quicTransport: {
              ...DESCRIPTOR.capabilities.quicTransport!,
              quicRpcStreams: true,
            },
          },
        };

        const makeDummySession = (): RpcSession.RpcSession =>
          ({
            ready: Effect.void,
            closed: Effect.never,
            probe: Effect.void,
            inboundFrames: Effect.succeed(1),
            awaitingReply: Effect.succeed(false),
            initialConfig: Effect.never,
            client: {} as RpcSession.RpcSession["client"],
            subscribeServerConfig: () => Stream.empty,
          }) as unknown as RpcSession.RpcSession;

        const connectedUrls: Array<string> = [];
        const upgraded = yield* Deferred.make<void>();
        const driver = ConnectionDriver.ConnectionDriver.of({
          connect: (_entry, reportProgress) =>
            Effect.gen(function* () {
              const useQuic = quicReady;
              const prepared = {
                environmentId: ENVIRONMENT_ID,
                label: "Papa",
                httpBaseUrl: useQuic ? QUIC_LOCAL_HTTP : REMOTE_HTTP,
                socketUrl: useQuic ? `${QUIC_LOCAL_WS}/ws` : `${REMOTE_WS}/ws`,
                httpAuthorization: { _tag: "Bearer" as const, token: "tok" },
                target: ENTRY.target,
                descriptor: descriptorWithRpcStreams,
                ...(useQuic ? { quicRpc: { tunnelKey, httpBaseUrl: QUIC_LOCAL_HTTP } } : {}),
              };
              connectedUrls.push(prepared.httpBaseUrl);
              const session = makeDummySession();
              yield* reportProgress({ stage: "opening", prepared });
              yield* reportProgress({ stage: "synchronizing", prepared, session });
              return { prepared, session, refusedRouteIds: [] };
            }),
          preflight: () => Effect.succeed("ready"),
          checkHost: () => Effect.succeed("answered"),
        });

        const supervisorLayer = Layer.mergeAll(
          Layer.succeed(ConnectionDriver.ConnectionDriver, driver),
          Connectivity.layer({ status: Effect.succeed("online"), changes: Stream.empty }),
          ConnectionWakeups.layer({ changes: Stream.empty }),
          Layer.succeed(ClientCapabilities.QuicTunnelGateway, {
            resolvePinned: () =>
              Effect.sync(() =>
                quicReady
                  ? Option.some({
                      httpBaseUrl: QUIC_LOCAL_HTTP,
                      wsBaseUrl: QUIC_LOCAL_WS,
                      tunnelKey,
                      quicRpcStreams: true,
                    })
                  : Option.none(),
              ),
            resolve: () => Effect.succeedNone,
          }),
        );

        const supervisor = yield* EnvironmentSupervisor.make(ENTRY, {
          initiallyDesired: true,
        }).pipe(Effect.provide(supervisorLayer));

        const initialConnected = yield* Deferred.make<void>();
        yield* SubscriptionRef.changes(supervisor.state).pipe(
          Stream.runForEach((st) =>
            st.phase === "connected"
              ? Deferred.succeed(initialConnected, undefined).pipe(Effect.asVoid)
              : Effect.void,
          ),
          Effect.forkScoped({ startImmediately: true }),
        );

        // Watch prepared changes until the initial direct HTTPS session upgrades to QUIC loopback.
        yield* SubscriptionRef.changes(supervisor.prepared).pipe(
          Stream.runForEach((value) =>
            Option.exists(value, (p) => p.httpBaseUrl === QUIC_LOCAL_HTTP)
              ? Deferred.succeed(upgraded, undefined).pipe(Effect.asVoid)
              : Effect.void,
          ),
          Effect.forkScoped({ startImmediately: true }),
        );

        // Wait until the initial direct HTTPS session is connected, then bring QUIC online.
        yield* Deferred.await(initialConnected);
        yield* Effect.yieldNow;
        yield* Effect.yieldNow;
        const initialPrepared = yield* SubscriptionRef.get(supervisor.prepared);
        expect(Option.getOrNull(initialPrepared)?.httpBaseUrl).toBe(REMOTE_HTTP);

        quicReady = true;
        yield* TestClock.adjust("4 seconds");
        yield* Deferred.await(upgraded);

        const finalPrepared = yield* SubscriptionRef.get(supervisor.prepared);
        expect(Option.getOrNull(finalPrepared)?.httpBaseUrl).toBe(QUIC_LOCAL_HTTP);
        expect(Option.getOrNull(finalPrepared)?.quicRpc).toEqual({
          tunnelKey,
          httpBaseUrl: QUIC_LOCAL_HTTP,
        });
        expect(connectedUrls).toEqual([REMOTE_HTTP, QUIC_LOCAL_HTTP]);
      }).pipe(Effect.scoped),
  );

  it.effect(
    "resolves WebTransport QUIC on non-loopback PrimaryConnectionTarget while skipping loopback",
    () =>
      Effect.gen(function* () {
        const wtTunnelKey = `wt:papa.example.ts.net:3773:${"e".repeat(64)}`;
        const descriptorWithWt: ExecutionEnvironmentDescriptor = {
          ...DESCRIPTOR,
          capabilities: {
            ...DESCRIPTOR.capabilities,
            quicTransport: {
              ...DESCRIPTOR.capabilities.quicTransport!,
              webTransportFingerprintSha256: "e".repeat(64),
              quicRpcStreams: true,
            },
          },
        };
        const gatewayCalls: Array<string> = [];
        const httpClient = HttpClient.make((req) =>
          Effect.succeed(
            HttpClientResponse.fromWeb(
              req,
              new Response(encodeDescriptor(descriptorWithWt), {
                status: 200,
                headers: { "content-type": "application/json" },
              }),
            ),
          ),
        );

        const { layer } = makeTestLayers({
          httpClient,
          descriptor: descriptorWithWt,
          quicGateway: {
            resolvePinned: () => Effect.succeedNone,
            resolve: ({ httpBaseUrl, wsBaseUrl }) => {
              gatewayCalls.push(httpBaseUrl);
              return Effect.succeedSome({
                httpBaseUrl,
                wsBaseUrl,
                tunnelKey: wtTunnelKey,
                quicRpcStreams: true,
              });
            },
          },
          quicRpcTransport: {
            available: true,
            openStream: () => Effect.succeed(1),
            closeStream: () => Effect.void,
            subscribeEvents: () => () => {},
          },
        });

        const remotePrimaryEntry: ConnectionCatalogEntry = {
          target: new PrimaryConnectionTarget({
            environmentId: ENVIRONMENT_ID,
            label: "Papa",
            httpBaseUrl: REMOTE_HTTP,
            wsBaseUrl: REMOTE_WS,
          }),
          profile: Option.none(),
          enabled: true,
          pinned: false,
        };
        const loopbackPrimaryEntry: ConnectionCatalogEntry = {
          target: new PrimaryConnectionTarget({
            environmentId: ENVIRONMENT_ID,
            label: "Local",
            httpBaseUrl: "http://127.0.0.1:3773",
            wsBaseUrl: "ws://127.0.0.1:3773",
          }),
          profile: Option.none(),
          enabled: true,
          pinned: false,
        };

        const { remotePrepared, loopbackPrepared } = yield* Effect.gen(function* () {
          const resolver = yield* ConnectionResolver.ConnectionResolver;
          return {
            remotePrepared: yield* resolver
              .prepare(remotePrimaryEntry)
              .pipe(Effect.flatMap(ConnectionResolver.withTicket)),
            loopbackPrepared: yield* resolver
              .prepare(loopbackPrimaryEntry)
              .pipe(Effect.flatMap(ConnectionResolver.withTicket)),
          };
        }).pipe(Effect.provide(layer));

        expect(gatewayCalls).toEqual([REMOTE_HTTP]);
        expect(remotePrepared.httpBaseUrl).toBe(REMOTE_HTTP);
        expect(remotePrepared.quicRpc).toEqual({
          tunnelKey: wtTunnelKey,
          httpBaseUrl: REMOTE_HTTP,
        });
        expect(canUpgradeLeaseToQuic(remotePrepared)).toBe(false);
        expect(loopbackPrepared.quicRpc).toBeUndefined();
        expect(canUpgradeLeaseToQuic(loopbackPrepared)).toBe(false);
      }),
  );

  it.effect(
    "supervisor upgrades a non-loopback PrimaryConnectionTarget to WebTransport without loopback URL loop",
    () =>
      Effect.gen(function* () {
        let wtReady = false;
        const wtTunnelKey = `wt:papa.example.ts.net:3773:${"e".repeat(64)}`;
        const primaryEntry: ConnectionCatalogEntry = {
          target: new PrimaryConnectionTarget({
            environmentId: ENVIRONMENT_ID,
            label: "Papa",
            httpBaseUrl: REMOTE_HTTP,
            wsBaseUrl: REMOTE_WS,
          }),
          profile: Option.none(),
          enabled: true,
          pinned: false,
        };
        const descriptorWithWt: ExecutionEnvironmentDescriptor = {
          ...DESCRIPTOR,
          capabilities: {
            ...DESCRIPTOR.capabilities,
            quicTransport: {
              ...DESCRIPTOR.capabilities.quicTransport!,
              webTransportFingerprintSha256: "e".repeat(64),
              quicRpcStreams: true,
            },
          },
        };

        const makeDummySession = (): RpcSession.RpcSession =>
          ({
            ready: Effect.void,
            closed: Effect.never,
            probe: Effect.void,
            inboundFrames: Effect.succeed(1),
            awaitingReply: Effect.succeed(false),
            initialConfig: Effect.never,
            client: {} as RpcSession.RpcSession["client"],
            subscribeServerConfig: () => Stream.empty,
          }) as unknown as RpcSession.RpcSession;

        let connectAttempts = 0;
        const upgraded = yield* Deferred.make<void>();
        const driver = ConnectionDriver.ConnectionDriver.of({
          connect: (_entry, reportProgress) =>
            Effect.gen(function* () {
              connectAttempts += 1;
              const prepared = {
                environmentId: ENVIRONMENT_ID,
                label: "Papa",
                httpBaseUrl: REMOTE_HTTP,
                socketUrl: `${REMOTE_WS}/ws`,
                httpAuthorization: null,
                target: primaryEntry.target,
                descriptor: descriptorWithWt,
                ...(wtReady
                  ? { quicRpc: { tunnelKey: wtTunnelKey, httpBaseUrl: REMOTE_HTTP } }
                  : {}),
              };
              const session = makeDummySession();
              yield* reportProgress({ stage: "opening", prepared });
              yield* reportProgress({ stage: "synchronizing", prepared, session });
              return { prepared, session, refusedRouteIds: [] };
            }),
          preflight: () => Effect.succeed("ready"),
          checkHost: () => Effect.succeed("answered"),
        });

        const supervisorLayer = Layer.mergeAll(
          Layer.succeed(ConnectionDriver.ConnectionDriver, driver),
          Connectivity.layer({ status: Effect.succeed("online"), changes: Stream.empty }),
          ConnectionWakeups.layer({ changes: Stream.empty }),
          Layer.succeed(ClientCapabilities.QuicTunnelGateway, {
            resolvePinned: () =>
              Effect.sync(() =>
                wtReady
                  ? Option.some({
                      httpBaseUrl: REMOTE_HTTP,
                      wsBaseUrl: REMOTE_WS,
                      tunnelKey: wtTunnelKey,
                      quicRpcStreams: true,
                    })
                  : Option.none(),
              ),
            resolve: () => Effect.succeedNone,
          }),
        );

        const supervisor = yield* EnvironmentSupervisor.make(primaryEntry, {
          initiallyDesired: true,
        }).pipe(Effect.provide(supervisorLayer));

        const initialConnected = yield* Deferred.make<void>();
        yield* SubscriptionRef.changes(supervisor.state).pipe(
          Stream.runForEach((st) =>
            st.phase === "connected"
              ? Deferred.succeed(initialConnected, undefined).pipe(Effect.asVoid)
              : Effect.void,
          ),
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* SubscriptionRef.changes(supervisor.prepared).pipe(
          Stream.runForEach((value) =>
            Option.exists(value, (p) => p.quicRpc?.tunnelKey === wtTunnelKey)
              ? Deferred.succeed(upgraded, undefined).pipe(Effect.asVoid)
              : Effect.void,
          ),
          Effect.forkScoped({ startImmediately: true }),
        );

        yield* Deferred.await(initialConnected);
        yield* Effect.yieldNow;
        yield* Effect.yieldNow;
        expect(
          Option.getOrNull(yield* SubscriptionRef.get(supervisor.prepared))?.quicRpc,
        ).toBeUndefined();

        wtReady = true;
        yield* TestClock.adjust("4 seconds");
        yield* Deferred.await(upgraded);

        // Advance past another periodic better-route tick to verify zero re-upgrade loops.
        yield* TestClock.adjust("2 minutes");
        const finalPrepared = Option.getOrNull(yield* SubscriptionRef.get(supervisor.prepared));
        expect(finalPrepared?.httpBaseUrl).toBe(REMOTE_HTTP);
        expect(finalPrepared?.quicRpc).toEqual({
          tunnelKey: wtTunnelKey,
          httpBaseUrl: REMOTE_HTTP,
        });
        expect(connectAttempts).toBe(2);
      }).pipe(Effect.scoped),
  );
});
