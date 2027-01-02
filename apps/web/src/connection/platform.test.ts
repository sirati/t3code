import { AuthStandardClientScopes } from "@t3tools/contracts/auth";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  ExecutionEnvironmentDescriptor,
  ORCHESTRATION_PROTOCOL_VERSION,
} from "@t3tools/contracts/environment";
import {
  PRIMARY_LOCAL_ENVIRONMENT_ID,
  type DesktopBridge,
  type DesktopEnvironmentBootstrap,
  type DesktopSshEnvironmentBootstrap,
  type DesktopSshEnvironmentTarget,
} from "@t3tools/contracts/ipc";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as TestClock from "effect/testing/TestClock";
import { afterEach, vi } from "vite-plus/test";
import {
  ConnectionBlockedError,
  ConnectionTransientError,
} from "@t3tools/client-runtime/connection";

import {
  canRetainCachedPlatformRegistrationAfterRefreshFailure,
  canReuseCachedPlatformRegistration,
  isRejectedSecondaryBootstrap,
  nextRejectedSecondaryBootstrap,
  prepareDesktopSshEnvironment,
  provisionDesktopSshEnvironment,
  resolveDesktopPrimaryBearerToken,
  secondaryRegistrationsToRetainAfterTopologyRead,
} from "./platform.ts";
import {
  canonicalQuicPinKey,
  createDesktopQuicRpcTransport,
  createDesktopQuicTunnelGateway,
} from "./quicPlatform.ts";
import {
  BrowserWebTransportManager,
  STREAM_KIND_WT_PING,
  type WebTransportLike,
} from "@t3tools/client-runtime/connection/webtransport-quic";
import { APP_VERSION } from "../branding.ts";

const TARGET: DesktopSshEnvironmentTarget = {
  alias: "devbox",
  hostname: "devbox.example.test",
  username: "developer",
  port: 22,
};

const SSH_BOOTSTRAP = {
  target: TARGET,
  httpBaseUrl: "http://127.0.0.1:3201/",
  wsBaseUrl: "ws://127.0.0.1:3201/",
  pairingToken: "abandoned-token",
};

function pendingSetup() {
  let resolve!: (bootstrap: DesktopSshEnvironmentBootstrap) => void;
  let reject!: (cause: unknown) => void;
  const promise = new Promise<DesktopSshEnvironmentBootstrap>((onResolve, onReject) => {
    resolve = onResolve;
    reject = onReject;
  });
  return { promise, resolve, reject };
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

function makeBridge(
  calls: string[],
  options?: {
    readonly failDescriptor?: boolean;
    readonly savedTokenRejected?: boolean;
    readonly savedTokenPermissions?: ReadonlyArray<string>;
  },
): DesktopBridge {
  return {
    getClientPlatform: () => "linux",
    getLocalEnvironmentEnabled: () => true,
    ensureSshEnvironment: async (
      target: DesktopSshEnvironmentTarget,
      ensureOptions?: { issuePairingToken?: boolean; claimTunnel?: boolean },
    ) => {
      calls.push("ensure");
      return {
        target,
        httpBaseUrl: "http://127.0.0.1:3201/",
        wsBaseUrl: "ws://127.0.0.1:3201/",
        pairingToken: ensureOptions?.issuePairingToken === true ? "pairing-token" : null,
        ...(ensureOptions?.claimTunnel === true ? { tunnelClaim: "claim" } : {}),
      };
    },
    releaseSshTunnelClaim: async (claim: string) => {
      calls.push(`release:${claim}`);
    },
    disconnectSshEnvironment: async () => {
      calls.push("disconnect");
    },
    fetchSshSessionState: async () => {
      calls.push("session");
      return {
        authenticated: options?.savedTokenRejected !== true,
        permissions: options?.savedTokenPermissions ?? AuthStandardClientScopes,
      };
    },
    fetchSshEnvironmentDescriptor: async () => {
      calls.push("descriptor");
      if (options?.failDescriptor === true) {
        throw new Error("descriptor unavailable");
      }
      return {
        environmentId: EnvironmentId.make("environment-ssh"),
        label: "SSH environment",
        platform: {
          os: "linux",
          arch: "x64",
        },
        serverVersion: "0.0.0-test",
        capabilities: {
          repositoryIdentity: true,
        },
      };
    },
    bootstrapSshBearerSession: async () => {
      calls.push("token");
      return {
        access_token: "bearer-token",
        issued_token_type: "urn:ietf:params:oauth:token-type:access_token",
        token_type: "Bearer",
        expires_in: 3_600,
        scope: AuthStandardClientScopes.join(" "),
      };
    },
  } as unknown as DesktopBridge;
}

describe("desktop SSH pairing", () => {
  it.effect(
    "releases the tunnel without consuming the credential when adding a route to a different machine",
    () =>
      Effect.gen(function* () {
        const calls: string[] = [];

        const error = yield* provisionDesktopSshEnvironment(
          makeBridge(calls),
          TARGET,
          EnvironmentId.make("some-other-machine"),
          true,
        ).pipe(Effect.flip);

        expect(error).toMatchObject({ reason: "configuration" });
        expect(calls).toEqual(["ensure", "descriptor", "release:claim"]);
      }),
  );

  it.effect.each(["fetchSshEnvironmentDescriptor"] as const)(
    "releases the tunnel when interrupted during %s",
    (operation) =>
      Effect.gen(function* () {
        const calls: string[] = [];
        const bridge = makeBridge(calls);
        const reached = Promise.withResolvers<void>();
        vi.spyOn(bridge, operation).mockImplementation(() => {
          reached.resolve();
          return new Promise<never>(() => {});
        });
        const pending = yield* Effect.forkChild(
          provisionDesktopSshEnvironment(bridge, TARGET, undefined, true),
        );
        yield* Effect.promise(() => reached.promise);
        yield* Fiber.interrupt(pending);
        expect(calls.at(-1)).toBe("release:claim");
      }),
  );

  it.effect("exchanges one setup credential after repeated interrupted provisions", () =>
    Effect.gen(function* () {
      const bridge = makeBridge([]);
      const setup = pendingSetup();
      const ensure = vi.spyOn(bridge, "ensureSshEnvironment").mockReturnValue(setup.promise);
      const exchange = vi.spyOn(bridge, "bootstrapSshBearerSession");
      for (let attempt = 0; attempt < 2; attempt += 1) {
        const interrupted = yield* Effect.forkChild(
          provisionDesktopSshEnvironment(bridge, TARGET),
          { startImmediately: true },
        );
        yield* Fiber.interrupt(interrupted);
      }

      const retry = yield* Effect.forkChild(provisionDesktopSshEnvironment(bridge, TARGET), {
        startImmediately: true,
      });
      setup.resolve(SSH_BOOTSTRAP);
      const provisioned = yield* Fiber.join(retry);

      expect(provisioned.bearerToken).toBe("bearer-token");
      expect(ensure).toHaveBeenCalledExactlyOnceWith(TARGET, { issuePairingToken: true });
      expect(exchange).toHaveBeenCalledExactlyOnceWith(
        SSH_BOOTSTRAP.httpBaseUrl,
        "abandoned-token",
      );
    }),
  );

  it.effect("starts fresh after an abandoned setup settles in success or failure", () =>
    Effect.gen(function* () {
      for (const outcome of ["success", "failure"]) {
        const bridge = makeBridge([]);
        const setup = pendingSetup();
        const ensure = vi.spyOn(bridge, "ensureSshEnvironment").mockReturnValueOnce(setup.promise);
        const exchange = vi.spyOn(bridge, "bootstrapSshBearerSession");
        const interrupted = yield* Effect.forkChild(
          provisionDesktopSshEnvironment(bridge, TARGET),
          { startImmediately: true },
        );
        yield* Fiber.interrupt(interrupted);
        if (outcome === "success") setup.resolve(SSH_BOOTSTRAP);
        else setup.reject(new Error("remote launch failed"));
        yield* Effect.promise(() =>
          setup.promise.then(
            () => undefined,
            () => undefined,
          ),
        );

        const provisioned = yield* provisionDesktopSshEnvironment(bridge, TARGET);

        expect(provisioned.bearerToken).toBe("bearer-token");
        expect(ensure).toHaveBeenCalledTimes(2);
        expect(exchange).toHaveBeenCalledExactlyOnceWith(
          SSH_BOOTSTRAP.httpBaseUrl,
          "pairing-token",
        );
      }
    }),
  );

  const failPairing = (serverVersion: string, message: string) => {
    const bridge = makeBridge([]);
    const fetchDescriptor = bridge.fetchSshEnvironmentDescriptor;
    vi.spyOn(bridge, "fetchSshEnvironmentDescriptor").mockImplementation(async (url) => ({
      ...(await fetchDescriptor(url)),
      serverVersion,
    }));
    vi.spyOn(bridge, "bootstrapSshBearerSession").mockRejectedValue(new Error(message));
    return provisionDesktopSshEnvironment(bridge, TARGET).pipe(Effect.flip);
  };
  const PAIRING_500 =
    "[ssh_http:500] SSH remote API request failed during bootstrap-bearer-session.";

  it.effect("blocks with both versions when a server on another build rejects pairing", () =>
    Effect.gen(function* () {
      const error = yield* failPairing("0.0.46-nightly.20261004.2652", PAIRING_500);

      expect(error).toBeInstanceOf(ConnectionBlockedError);
      expect(error.detail).toContain("0.0.46-nightly.20261004.2652");
      expect(error.detail).toContain(APP_VERSION);
    }),
  );

  it.effect("keeps retrying pairing failures that are not a version mismatch", () =>
    Effect.gen(function* () {
      expect(yield* failPairing(APP_VERSION, PAIRING_500)).toBeInstanceOf(ConnectionTransientError);
      expect(
        yield* failPairing(
          "0.0.46-nightly.20261004.2652",
          "SSH remote API request failed during bootstrap-bearer-session.",
        ),
      ).toBeInstanceOf(ConnectionTransientError);
    }),
  );

  it.effect("reconnects with the saved token while it holds every standard scope", () =>
    Effect.gen(function* () {
      const calls: string[] = [];

      const bridge = makeBridge(calls);
      const ensure = vi.spyOn(bridge, "ensureSshEnvironment");
      const prepared = yield* prepareDesktopSshEnvironment(bridge, {
        target: TARGET,
        expectedEnvironmentId: EnvironmentId.make("environment-ssh"),
        bearerToken: "saved-token",
      });

      expect(prepared.bearerToken).toBe("saved-token");
      expect(ensure).toHaveBeenCalledExactlyOnceWith(TARGET, { issuePairingToken: false });
      expect(calls).toEqual(["ensure", "descriptor", "session"]);
    }),
  );

  it.effect("pairs again when the host no longer accepts the saved token", () =>
    Effect.gen(function* () {
      const calls: string[] = [];

      const prepared = yield* prepareDesktopSshEnvironment(
        makeBridge(calls, { savedTokenRejected: true }),
        {
          target: TARGET,
          expectedEnvironmentId: EnvironmentId.make("environment-ssh"),
          bearerToken: "saved-token",
        },
      );

      expect(prepared.bearerToken).toBe("bearer-token");
      expect(calls).toEqual(["ensure", "descriptor", "session", "ensure", "descriptor", "token"]);
    }),
  );

  it.effect("pairs again when the saved token predates a standard scope", () =>
    Effect.gen(function* () {
      const calls: string[] = [];

      const prepared = yield* prepareDesktopSshEnvironment(
        makeBridge(calls, {
          savedTokenPermissions: ["orchestration:read", "orchestration:operate"],
        }),
        {
          target: TARGET,
          expectedEnvironmentId: EnvironmentId.make("environment-ssh"),
          bearerToken: "saved-token",
        },
      );

      expect(prepared.bearerToken).toBe("bearer-token");
      expect(calls).toEqual(["ensure", "descriptor", "session", "ensure", "descriptor", "token"]);
    }),
  );

  it.effect("stops before sending the saved token or pairing on a different machine", () =>
    Effect.gen(function* () {
      const calls: string[] = [];

      const error = yield* prepareDesktopSshEnvironment(makeBridge(calls), {
        target: TARGET,
        expectedEnvironmentId: EnvironmentId.make("some-other-machine"),
        bearerToken: "saved-token",
      }).pipe(Effect.flip);

      expect(error).toMatchObject({ reason: "configuration" });
      expect(calls).toEqual(["ensure", "descriptor"]);
    }),
  );
});

describe("desktop-local bearer cache", () => {
  const registration = {} as never;

  it("retains only unexpired secondaries after a topology read failure", () => {
    const valid = {
      expiresAtEpochMs: 20_000,
      signature: "valid-secondary",
      registration,
      refreshAtEpochMs: 15_000,
    };
    const previous = new Map([
      ["valid-secondary", valid],
      [
        "expired-secondary",
        {
          expiresAtEpochMs: 10_000,
          signature: "expired-secondary",
          registration,
          refreshAtEpochMs: 5_000,
        },
      ],
    ]);

    expect(
      secondaryRegistrationsToRetainAfterTopologyRead(
        previous,
        { _tag: "Failure", cause: new Error("IPC unavailable") },
        10_000,
      ),
    ).toEqual(new Map([["valid-secondary", valid]]));
  });

  it("treats a successful empty topology as authoritative removal", () => {
    const previous = new Map([
      [
        "secondary",
        {
          expiresAtEpochMs: 20_000,
          signature: "secondary",
          registration,
          refreshAtEpochMs: 15_000,
        },
      ],
    ]);

    expect(
      secondaryRegistrationsToRetainAfterTopologyRead(
        previous,
        { _tag: "Success", primary: null, secondaries: [] },
        10_000,
      ),
    ).toEqual(new Map());
  });
});

describe("rejected desktop-local bootstrap tokens", () => {
  it("retries at once when the token or endpoint changes", () => {
    const rejected = nextRejectedSecondaryBootstrap(undefined, "http://a|ws://a|old-token", 0);

    expect(isRejectedSecondaryBootstrap(rejected, "http://a|ws://a|new-token", 1)).toBe(false);
    expect(isRejectedSecondaryBootstrap(rejected, "http://b|ws://b|old-token", 1)).toBe(false);
    expect(isRejectedSecondaryBootstrap(undefined, "http://a|ws://a|old-token", 1)).toBe(false);
    expect(nextRejectedSecondaryBootstrap(rejected, "http://a|ws://a|new-token", 1).delayMs).toBe(
      60_000,
    );
  });
});

describe("desktop-local bearer cache across token changes", () => {
  it("keeps a live bearer when only the bootstrap token rotates", () => {
    const cached = {
      signature: "http://a|ws://a",
      registration: {} as never,
      expiresAtEpochMs: 20_000,
      refreshAtEpochMs: 15_000,
    };

    expect(canReuseCachedPlatformRegistration(cached, "http://a|ws://a", 10_000)).toBe(true);
    expect(
      canRetainCachedPlatformRegistrationAfterRefreshFailure(cached, "http://a|ws://a", 16_000),
    ).toBe(true);
    expect(canReuseCachedPlatformRegistration(cached, "http://b|ws://b", 10_000)).toBe(false);
  });
});

describe("desktop primary bearer refresh", () => {
  const PRIMARY_BOOTSTRAP: DesktopEnvironmentBootstrap = {
    id: PRIMARY_LOCAL_ENVIRONMENT_ID,
    label: "Local",
    httpBaseUrl: "http://127.0.0.1:3773",
    wsBaseUrl: "ws://127.0.0.1:3773",
    bootstrapToken: "desktop-bootstrap-token",
  };

  function installDesktopWindow(
    getLocalEnvironmentBootstraps: () => readonly DesktopEnvironmentBootstrap[],
    getLocalEnvironmentBearerToken: DesktopBridge["getLocalEnvironmentBearerToken"] = async () =>
      "desktop-bearer-token",
  ) {
    vi.stubGlobal("window", {
      location: { origin: "t3code://app", href: "t3code://app/" },
      desktopBridge: {
        getLocalEnvironmentEnabled: () => true,
        getLocalEnvironmentBootstraps,
        getLocalEnvironmentBearerToken,
      } as unknown as DesktopBridge,
    });
  }

  function installStalledSessionFetch() {
    const requestSignal = Promise.withResolvers<AbortSignal>();
    vi.stubGlobal(
      "fetch",
      vi.fn((_input: RequestInfo | URL, init?: RequestInit) => {
        const signal = init?.signal;
        if (signal) requestSignal.resolve(signal);
        return new Promise<Response>((_resolve, reject) => {
          signal?.addEventListener(
            "abort",
            () => reject(new DOMException("Aborted", "AbortError")),
            { once: true },
          );
        });
      }),
    );
    installDesktopWindow(() => [PRIMARY_BOOTSTRAP]);
    return requestSignal.promise;
  }

  it.effect("replaces a revoked bearer token before connecting", () =>
    Effect.gen(function* () {
      let currentToken = "desktop-bearer-token-1";
      const getBearerToken = vi.fn(async (rejectedToken?: string) => {
        if (rejectedToken === currentToken) currentToken = "desktop-bearer-token-2";
        return currentToken;
      });
      installDesktopWindow(() => [PRIMARY_BOOTSTRAP], getBearerToken);
      const sessionChecks: Array<{ authorization: string | null; authenticated: boolean }> = [];
      vi.stubGlobal(
        "fetch",
        vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
          const authorization = new Headers(init?.headers).get("authorization");
          const authenticated = authorization === "Bearer desktop-bearer-token-2";
          sessionChecks.push({ authorization, authenticated });
          return Response.json({
            authenticated,
            auth: {
              policy: "desktop-managed-local",
              bootstrapMethods: ["desktop-bootstrap"],
              sessionMethods: ["bearer-access-token"],
              sessionCookieName: "t3_session",
            },
          });
        }),
      );

      expect(yield* resolveDesktopPrimaryBearerToken()).toEqual(
        Option.some("desktop-bearer-token-2"),
      );
      expect(getBearerToken.mock.calls.filter(([rejected]) => rejected !== undefined)).toEqual([
        ["desktop-bearer-token-1"],
      ]);
      expect(sessionChecks).toEqual([
        { authorization: "Bearer desktop-bearer-token-1", authenticated: false },
        { authorization: "Bearer desktop-bearer-token-2", authenticated: true },
      ]);
    }),
  );

  it.effect(
    "returns the bearer token when the session check dies, and checks again next time",
    () =>
      Effect.gen(function* () {
        const fetchMock = vi.fn(async () => Promise.reject(new TypeError("Failed to fetch")));
        vi.stubGlobal("fetch", fetchMock);
        let bootstraps: readonly DesktopEnvironmentBootstrap[] = [];
        installDesktopWindow(() => bootstraps);

        expect(yield* resolveDesktopPrimaryBearerToken()).toEqual(
          Option.some("desktop-bearer-token"),
        );
        expect(fetchMock).not.toHaveBeenCalled();

        bootstraps = [PRIMARY_BOOTSTRAP];
        expect(yield* resolveDesktopPrimaryBearerToken()).toEqual(
          Option.some("desktop-bearer-token"),
        );
        expect(fetchMock).toHaveBeenCalled();
      }),
  );

  it.effect(
    "aborts a stalled session check after 3 seconds and still returns the bearer token",
    () =>
      Effect.gen(function* () {
        const requestSignal = installStalledSessionFetch();
        const pending = yield* Effect.forkChild(resolveDesktopPrimaryBearerToken(), {
          startImmediately: true,
        });
        const signal = yield* Effect.promise(() => requestSignal);
        expect(signal.aborted).toBe(false);

        yield* TestClock.adjust(Duration.seconds(3));
        const token = yield* Fiber.join(pending);

        expect(signal.aborted).toBe(true);
        expect(token).toEqual(Option.some("desktop-bearer-token"));
      }),
  );

  it.effect("aborts an in-flight session check when the reconnect fiber is interrupted", () =>
    Effect.gen(function* () {
      const requestSignal = installStalledSessionFetch();
      const pending = yield* Effect.forkChild(resolveDesktopPrimaryBearerToken(), {
        startImmediately: true,
      });
      const signal = yield* Effect.promise(() => requestSignal);
      expect(signal.aborted).toBe(false);

      yield* Fiber.interrupt(pending);

      expect(signal.aborted).toBe(true);
    }),
  );
});

const encodeQuicDescriptor = Schema.encodeSync(
  Schema.fromJsonString(ExecutionEnvironmentDescriptor),
);

describe("desktop QUIC tunnel gateway when TCP is dead", () => {
  it("normalizes trailing slashes, default ports, and hostname case in QUIC pin keys", () => {
    expect(canonicalQuicPinKey("https://PAPA.example.ts.net:443/")).toBe(
      "https://papa.example.ts.net",
    );
    expect(canonicalQuicPinKey("https://papa.example.ts.net")).toBe("https://papa.example.ts.net");
    expect(canonicalQuicPinKey("http://192.168.1.5:3773/")).toBe("http://192.168.1.5:3773");
  });

  it.effect(
    "matches legacy trailing-slash pins and refreshes pins over the QUIC tunnel without touching dead TCP",
    () =>
      Effect.gen(function* () {
        const oldFp = "a".repeat(64);
        const newFp = "b".repeat(64);
        const localHttp = "http://127.0.0.1:41999";
        const localWs = "ws://127.0.0.1:41999";
        const pinUpdated = yield* Deferred.make<void>();
        const store = new Map<string, string>([
          [
            "t3.quic.pins.v1",
            JSON.stringify({
              "https://papa.example.ts.net/": {
                port: 3773,
                fingerprintSha256: oldFp,
                alpn: "t3-quic/1",
                adaptiveRedundancy: true,
              },
            }),
          ],
        ]);
        const storage: Pick<Storage, "getItem" | "setItem"> = {
          getItem: (key) => store.get(key) ?? null,
          setItem: (key, value) => {
            store.set(key, value);
            Deferred.doneUnsafe(pinUpdated, Exit.void);
          },
        };
        const requestedUrls: Array<string> = [];
        const updatedDescriptor: ExecutionEnvironmentDescriptor = {
          environmentId: EnvironmentId.make("env-desktop-quic"),
          label: "Papa",
          platform: { os: "linux", arch: "x64" },
          serverVersion: "0.1.18",
          orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
          capabilities: {
            repositoryIdentity: true,
            quicTransport: {
              port: 3773,
              fingerprintSha256: newFp,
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
                  new Response(encodeQuicDescriptor(updatedDescriptor), {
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
                  cause: new Error("TCP blocked"),
                }),
              }),
            );
          }),
        );
        const bridge = {
          getClientSettings: async () => ({
            quicTransportEnabled: true,
            quicTransportRedundancy: "auto",
            quicTransportDisabledClasses: [],
          }),
          quic: {
            ensureTunnel: async () => ({
              localHttpBaseUrl: localHttp,
              localWsBaseUrl: localWs,
              remoteAddr: "100.64.0.9:3773",
              rttMs: 14,
              redundancyFactor: 1,
              bulkSidecar: true,
              bulkPipelineDepth: 8,
              negotiatedAlpn: "t3-quic/2",
            }),
          },
        } as unknown as DesktopBridge;

        const gateway = createDesktopQuicTunnelGateway({
          getBridge: () => bridge,
          storage,
          httpLayer,
        });

        // Look up WITHOUT trailing slash against a pin persisted WITH trailing slash.
        const resolved = yield* gateway.resolvePinned({
          httpBaseUrl: "https://papa.example.ts.net",
          wsBaseUrl: "wss://papa.example.ts.net",
        });

        expect(Option.getOrNull(resolved)).toEqual({
          httpBaseUrl: localHttp,
          wsBaseUrl: localWs,
          tunnelKey: `papa.example.ts.net:3773:${oldFp}`,
        });

        yield* Deferred.await(pinUpdated);

        expect(requestedUrls).toEqual([`${localHttp}/.well-known/t3/environment`]);
        const persisted = JSON.parse(store.get("t3.quic.pins.v1") ?? "{}") as Record<
          string,
          { readonly fingerprintSha256: string; readonly alpn: string }
        >;
        expect(persisted["https://papa.example.ts.net"]?.fingerprintSha256).toBe(newFp);
        expect(persisted["https://papa.example.ts.net"]?.alpn).toBe("t3-quic/2");
      }),
  );

  it.effect(
    "uses BrowserWebTransportManager in plain browsers when desktopBridge is absent and persists webTransportFingerprintSha256",
    () =>
      Effect.gen(function* () {
        const nativeFp = "a".repeat(64);
        const wtFp = "f".repeat(64);
        const store = new Map<string, string>();
        const storage: Pick<Storage, "getItem" | "setItem"> = {
          getItem: (key) => store.get(key) ?? null,
          setItem: (key, value) => {
            store.set(key, value);
          },
        };
        const wtDescriptor: ExecutionEnvironmentDescriptor = {
          environmentId: EnvironmentId.make("env-browser-wt"),
          label: "Papa",
          platform: { os: "linux", arch: "x64" },
          serverVersion: "0.1.18",
          orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
          capabilities: {
            repositoryIdentity: true,
            quicTransport: {
              port: 3773,
              fingerprintSha256: nativeFp,
              webTransportFingerprintSha256: wtFp,
              alpn: "t3-quic/2",
              adaptiveRedundancy: true,
              quicRpcStreams: true,
              quicChannelPool: true,
            },
          },
        };
        const httpLayer = Layer.succeed(
          HttpClient.HttpClient,
          HttpClient.make((req) =>
            Effect.succeed(
              HttpClientResponse.fromWeb(
                req,
                new Response(encodeQuicDescriptor(wtDescriptor), {
                  status: 200,
                  headers: { "content-type": "application/json" },
                }),
              ),
            ),
          ),
        );

        const manager = new BrowserWebTransportManager({
          webTransportCtor: class implements WebTransportLike {
            readonly ready = Promise.resolve();
            readonly closed = new Promise<void>(() => {});
            close(): void {}
            async createBidirectionalStream() {
              let respCtrl!: ReadableStreamDefaultController<Uint8Array>;
              const readable = new ReadableStream<Uint8Array>({
                start: (c) => {
                  respCtrl = c;
                },
              });
              const chunks: Array<Uint8Array> = [];
              const writable = new WritableStream<Uint8Array>({
                write: (c) => {
                  chunks.push(new Uint8Array(c));
                },
                close: () => {
                  if (chunks[0]?.[0] === STREAM_KIND_WT_PING) {
                    const reply = new Uint8Array(28);
                    const view = new DataView(reply.buffer);
                    reply.set(chunks[0].subarray(1, 9), 0);
                    view.setUint32(8, 12_000, false);
                    view.setBigUint64(20, 42n, false);
                    respCtrl.enqueue(reply);
                    respCtrl.close();
                  }
                },
              });
              return { readable, writable };
            }
          },
          isSecureContext: () => true,
          pingIntervalMs: 0,
          historySampleIntervalMs: 0,
        });

        const gateway = createDesktopQuicTunnelGateway({
          getBridge: () => undefined,
          storage,
          httpLayer,
          webTransportManager: manager,
          getClientSettings: async () => ({ quicTransportEnabled: true }),
        });

        const resolved = yield* gateway.resolve({
          httpBaseUrl: "https://papa.example.ts.net",
          wsBaseUrl: "wss://papa.example.ts.net",
        });

        expect(Option.getOrNull(resolved)).toEqual({
          httpBaseUrl: "https://papa.example.ts.net",
          wsBaseUrl: "wss://papa.example.ts.net/",
          tunnelKey: `wt:papa.example.ts.net:3773:${wtFp}`,
          quicRpcStreams: true,
          quicChannelPool: true,
        });

        const persisted = JSON.parse(store.get("t3.quic.pins.v1") ?? "{}") as Record<
          string,
          { readonly webTransportFingerprintSha256?: string; readonly quicChannelPool?: boolean }
        >;
        expect(persisted["https://papa.example.ts.net"]?.webTransportFingerprintSha256).toBe(wtFp);
        expect(persisted["https://papa.example.ts.net"]?.quicChannelPool).toBe(true);

        // Reloading pins into a fresh gateway preserves quicChannelPool without hitting TCP.
        const reloadedGateway = createDesktopQuicTunnelGateway({
          getBridge: () => undefined,
          storage,
          httpLayer,
          webTransportManager: manager,
          getClientSettings: async () => ({ quicTransportEnabled: true }),
        });
        const fromPin = yield* reloadedGateway.resolvePinned({
          httpBaseUrl: "https://papa.example.ts.net",
          wsBaseUrl: "wss://papa.example.ts.net",
        });
        expect(Option.getOrNull(fromPin)?.quicChannelPool).toBe(true);

        // Negative intersection test: when server capability/pin lacks quicChannelPool (or sets
        // it to false) while BrowserWebTransportManager.ensureSession returns quicChannelPool: true,
        // quicGateway MUST resolve quicChannelPool to false.
        const noPoolStore = new Map<string, string>();
        const noPoolStorage: Pick<Storage, "getItem" | "setItem"> = {
          getItem: (key) => noPoolStore.get(key) ?? null,
          setItem: (key, value) => {
            noPoolStore.set(key, value);
          },
        };
        const noPoolDescriptor: ExecutionEnvironmentDescriptor = {
          ...wtDescriptor,
          capabilities: {
            ...wtDescriptor.capabilities,
            quicTransport: {
              port: 3773,
              fingerprintSha256: nativeFp,
              webTransportFingerprintSha256: wtFp,
              alpn: "t3-quic/2",
              adaptiveRedundancy: true,
              quicRpcStreams: true,
            },
          },
        };
        const noPoolHttpLayer = Layer.succeed(
          HttpClient.HttpClient,
          HttpClient.make((req) =>
            Effect.succeed(
              HttpClientResponse.fromWeb(
                req,
                new Response(encodeQuicDescriptor(noPoolDescriptor), {
                  status: 200,
                  headers: { "content-type": "application/json" },
                }),
              ),
            ),
          ),
        );
        const noPoolGateway = createDesktopQuicTunnelGateway({
          getBridge: () => undefined,
          storage: noPoolStorage,
          httpLayer: noPoolHttpLayer,
          webTransportManager: manager,
          getClientSettings: async () => ({ quicTransportEnabled: true }),
        });
        const resolvedNoPool = yield* noPoolGateway.resolve({
          httpBaseUrl: "https://papa.example.ts.net",
          wsBaseUrl: "wss://papa.example.ts.net",
        });
        expect(Option.getOrNull(resolvedNoPool)?.quicChannelPool).toBe(false);

        const reloadedNoPoolGateway = createDesktopQuicTunnelGateway({
          getBridge: () => undefined,
          storage: noPoolStorage,
          httpLayer: noPoolHttpLayer,
          webTransportManager: manager,
          getClientSettings: async () => ({ quicTransportEnabled: true }),
        });
        const pinnedNoPool = yield* reloadedNoPoolGateway.resolvePinned({
          httpBaseUrl: "https://papa.example.ts.net",
          wsBaseUrl: "wss://papa.example.ts.net",
        });
        expect(Option.getOrNull(pinnedNoPool)?.quicChannelPool).toBe(false);

        const rpcTransport = createDesktopQuicRpcTransport(() => undefined, manager);
        expect(rpcTransport.available).toBe(true);

        const unavailableGateway = createDesktopQuicTunnelGateway({
          getBridge: () => undefined,
          storage,
          httpLayer,
          webTransportManager: null,
        });
        expect(
          Option.isNone(
            yield* unavailableGateway.resolve({
              httpBaseUrl: "https://papa.example.ts.net",
              wsBaseUrl: "wss://papa.example.ts.net",
            }),
          ),
        ).toBe(true);
        expect(createDesktopQuicRpcTransport(() => undefined, null).available).toBe(false);

        manager.dispose();
      }),
  );
});
