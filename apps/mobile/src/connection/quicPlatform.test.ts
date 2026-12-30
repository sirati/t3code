import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  ExecutionEnvironmentDescriptor,
  ORCHESTRATION_PROTOCOL_VERSION,
  type QuicTransportCapability,
} from "@t3tools/contracts/environment";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import { canonicalMobileQuicPinKey, createMobileQuicTunnelGateway } from "./quicGateway";

const encodeDescriptor = Schema.encodeSync(Schema.fromJsonString(ExecutionEnvironmentDescriptor));
const OLD_FP = "a".repeat(64);
const NEW_FP = "b".repeat(64);

describe("mobile QUIC tunnel gateway when TCP is dead", () => {
  it.effect(
    "matches legacy trailing-slash pins canonically and refreshes pins over the QUIC tunnel without touching TCP",
    () =>
      Effect.gen(function* () {
        let persisted: Record<string, QuicTransportCapability> = {
          "https://PAPA.example.ts.net:443/": {
            port: 3773,
            fingerprintSha256: OLD_FP,
            alpn: "t3-quic/1",
            adaptiveRedundancy: true,
          },
        };
        const pinSaved = yield* Deferred.make<void>();
        const requestedUrls: Array<string> = [];
        const localHttp = "http://127.0.0.1:43210";
        const localWs = "ws://127.0.0.1:43210";

        const updatedDescriptor: ExecutionEnvironmentDescriptor = {
          environmentId: EnvironmentId.make("env-mobile-quic"),
          label: "Papa",
          platform: { os: "linux", arch: "x64" },
          serverVersion: "0.1.18",
          orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
          capabilities: {
            repositoryIdentity: true,
            quicTransport: {
              port: 3773,
              fingerprintSha256: NEW_FP,
              alpn: "t3-quic/2",
              adaptiveRedundancy: true,
            },
          },
        };

        const httpLayer = Layer.succeed(
          HttpClient.HttpClient,
          HttpClient.make((req) => {
            requestedUrls.push(req.url);
            if (req.url.startsWith(localHttp)) {
              return Effect.succeed(
                HttpClientResponse.fromWeb(
                  req,
                  new Response(encodeDescriptor(updatedDescriptor), {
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
                  cause: new Error("TCP is dead"),
                }),
              }),
            );
          }),
        );

        const gateway = createMobileQuicTunnelGateway({
          loadPins: Effect.sync(() => persisted),
          savePins: (next) =>
            Effect.sync(() => {
              persisted = { ...next };
            }).pipe(Effect.andThen(Deferred.succeed(pinSaved, undefined)), Effect.asVoid),
          loadPreferences: Effect.succeed({}),
          isAvailable: () => true,
          platformOs: "android",
          httpLayer,
          ensureTunnel: async () => ({
            localHttpBaseUrl: localHttp,
            localWsBaseUrl: localWs,
          }),
        });

        expect(canonicalMobileQuicPinKey("https://PAPA.example.ts.net:443/")).toBe(
          "https://papa.example.ts.net",
        );

        // Look up WITHOUT trailing slash against a pin saved WITH trailing slash + uppercase host.
        const resolved = yield* gateway.resolvePinned({
          httpBaseUrl: "https://papa.example.ts.net",
          wsBaseUrl: "wss://papa.example.ts.net",
        });

        expect(Option.getOrNull(resolved)).toEqual({
          httpBaseUrl: localHttp,
          wsBaseUrl: localWs,
          tunnelKey: `papa.example.ts.net:3773:${OLD_FP}`,
        });

        yield* Deferred.await(pinSaved);

        expect(requestedUrls).toEqual([`${localHttp}/.well-known/t3/environment`]);
        expect(persisted["https://papa.example.ts.net"]?.fingerprintSha256).toBe(NEW_FP);
        expect(persisted["https://papa.example.ts.net"]?.alpn).toBe("t3-quic/2");
      }),
  );
});
