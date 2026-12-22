import {
  EnvironmentId,
  ExecutionEnvironmentDescriptor,
  ORCHESTRATION_PROTOCOL_VERSION,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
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
import * as ConnectionCredentialStore from "./credentialStore.ts";
import * as ConnectionDriver from "./driver.ts";
import { BearerConnectionTarget, ConnectionBlockedError } from "./model.ts";
import * as ConnectionProfileStore from "./profileStore.ts";
import * as ConnectionResolver from "./resolver.ts";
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
  readonly onAuthorize?: (httpBaseUrl: string) => void;
}) {
  const remembered: Array<{ readonly url: string; readonly keepsItsHost: boolean }> = [];
  const credentials = new Map([["conn-1", new BearerConnectionCredential({ token: "tok" })]]);
  const profiles = new Map([["conn-1", Option.getOrThrow(ENTRY.profile)]]);

  const remoteAuth = RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization.of({
    authorizeBearer: (args) =>
      Effect.sync(() => {
        input.onAuthorize?.(args.httpBaseUrl);
        return {
          environmentId: ENVIRONMENT_ID,
          label: "Papa",
          httpBaseUrl: args.httpBaseUrl,
          socketUrl: `${args.wsBaseUrl}/ws`,
          descriptor: DESCRIPTOR,
          httpAuthorization: { _tag: "Bearer", token: args.bearerToken },
        };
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
  it.effect("connects over pinned QUIC immediately even when direct HTTPS stalls", () =>
    Effect.gen(function* () {
      const authorizedUrls: Array<string> = [];
      const httpClient = HttpClient.make((req) => {
        if (req.url.startsWith(REMOTE_HTTP)) {
          // Simulate a stalled HTTPS path that never completes within the test window.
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
        onAuthorize: (url) => authorizedUrls.push(url),
      });

      const { preflight, prepared } = yield* Effect.gen(function* () {
        const driver = yield* ConnectionDriver.ConnectionDriver;
        const resolver = yield* ConnectionResolver.ConnectionResolver;
        const preflight = yield* driver.preflight(ENTRY, {
          target: ENTRY.target,
          profile: ENTRY.profile,
        });
        const prepared = yield* resolver.prepare(ENTRY);
        return { preflight, prepared };
      }).pipe(Effect.provide(layer));

      expect(preflight).toBe("ready");
      expect(prepared.httpBaseUrl).toBe(QUIC_LOCAL_HTTP);
      expect(authorizedUrls).toEqual([QUIC_LOCAL_HTTP, QUIC_LOCAL_HTTP]);
      expect(remembered.some((entry) => entry.url === QUIC_LOCAL_HTTP && entry.keepsItsHost)).toBe(
        true,
      );
    }),
  );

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
        return yield* resolver.prepare(ENTRY);
      }).pipe(Effect.provide(layer));

      expect(prepared.httpBaseUrl).toBe(REMOTE_HTTP);
      expect(authorizedUrls).toEqual([REMOTE_HTTP]);
    }),
  );
});
