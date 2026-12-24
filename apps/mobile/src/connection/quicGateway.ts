import { fetchRemoteEnvironmentDescriptor } from "@t3tools/client-runtime/environment";
import type { ClientCapabilities } from "@t3tools/client-runtime/platform";
import type {
  QuicRedundancyMode,
  QuicTransportCapability,
  QuicTransportClass,
} from "@t3tools/contracts";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { FetchHttpClient, type HttpClient } from "effect/http";
import type * as Layer from "effect/Layer";

export interface MobileQuicTunnelEnsureInputLike {
  readonly remoteHost: string;
  readonly quicPort: number;
  readonly fingerprintSha256: string;
  readonly alpn?: string;
  readonly redundancyMode?: QuicRedundancyMode;
  readonly disabledClasses?: ReadonlyArray<QuicTransportClass>;
  readonly prefetchPaths?: ReadonlyArray<string>;
}

export interface MobileQuicTunnelEnsureResultLike {
  readonly tunnelKey?: string;
  readonly localHttpBaseUrl: string;
  readonly localWsBaseUrl: string;
  readonly negotiatedAlpn?: string;
  readonly quicRpcStreams?: boolean;
}

function mobileQuicTunnelKey(remoteHost: string, cap: QuicTransportCapability): string {
  return `${remoteHost.trim().toLowerCase()}:${cap.port}:${cap.fingerprintSha256.trim().toLowerCase()}`;
}

export interface MobileQuicPreferencesLike {
  readonly quicTransportEnabled?: boolean;
  readonly quicTransportRedundancy?: QuicRedundancyMode;
  readonly quicTransportDisabledClasses?: ReadonlyArray<QuicTransportClass>;
}

export function canonicalMobileQuicPinKey(httpBaseUrl: string): string {
  const parsed = URL.parse(httpBaseUrl);
  if (!parsed) {
    return httpBaseUrl.trim().replace(/\/+$/, "").toLowerCase();
  }
  const normalizedPath = parsed.pathname.replace(/\/+$/, "");
  return `${parsed.origin.toLowerCase()}${normalizedPath}`;
}

export interface MobileQuicGatewayDependencies {
  readonly loadPins: Effect.Effect<Readonly<Record<string, QuicTransportCapability>>>;
  readonly savePins: (
    pins: Readonly<Record<string, QuicTransportCapability>>,
  ) => Effect.Effect<void>;
  readonly loadPreferences: Effect.Effect<MobileQuicPreferencesLike>;
  readonly isAvailable: () => boolean;
  readonly ensureTunnel: (
    input: MobileQuicTunnelEnsureInputLike,
  ) => Promise<MobileQuicTunnelEnsureResultLike | null>;
  readonly platformOs: string;
  readonly httpLayer?: Layer.Layer<HttpClient.HttpClient>;
}

export function createMobileQuicTunnelGateway(deps: MobileQuicGatewayDependencies) {
  const httpLayer = deps.httpLayer ?? FetchHttpClient.layer;
  const savedPins = new Map<string, QuicTransportCapability>();
  const inFlightPinRefreshes = new Set<string>();
  let hydrated = false;
  const mobilePrefetchPaths =
    deps.platformOs === "android"
      ? ["/.well-known/t3/environment", "/api/mobile/android/update"]
      : ["/.well-known/t3/environment"];
  const hydratePins = Effect.gen(function* () {
    if (hydrated) return;
    hydrated = true;
    const loaded = yield* deps.loadPins;
    for (const [key, value] of Object.entries(loaded)) {
      savedPins.set(canonicalMobileQuicPinKey(key), value);
    }
  });
  const persistPins = () => deps.savePins(Object.fromEntries(savedPins.entries()));
  const loadDialContext = Effect.fn("mobile.connectionPlatform.quic.loadDialContext")(function* (
    httpBaseUrl: string,
  ) {
    if (!deps.isAvailable()) {
      return null;
    }
    const parsed = URL.parse(httpBaseUrl);
    const remoteHost = parsed?.hostname ?? "";
    if (!remoteHost || isLocalLoopbackHost(remoteHost)) {
      return null;
    }
    const prefs = yield* deps.loadPreferences;
    if (prefs.quicTransportEnabled === false) {
      return null;
    }
    const redundancyMode = prefs.quicTransportRedundancy ?? "auto";
    const disabledClasses = prefs.quicTransportDisabledClasses ?? [];
    const dial = (cap: QuicTransportCapability) =>
      Effect.tryPromise({
        try: () =>
          deps.ensureTunnel({
            remoteHost,
            quicPort: cap.port,
            fingerprintSha256: cap.fingerprintSha256,
            alpn: cap.alpn,
            redundancyMode,
            disabledClasses,
            prefetchPaths: mobilePrefetchPaths,
          }),
        catch: () => null,
      }).pipe(Effect.orElseSucceed(() => null));
    return { remoteHost, dial };
  });
  const refreshPinInBackground = (
    pinKey: string,
    localHttpBaseUrl: string,
    saved: QuicTransportCapability,
  ) =>
    Effect.suspend(() => {
      if (inFlightPinRefreshes.has(pinKey)) {
        return Effect.void;
      }
      inFlightPinRefreshes.add(pinKey);
      return fetchRemoteEnvironmentDescriptor({
        httpBaseUrl: localHttpBaseUrl,
        timeoutMs: 5_000,
      }).pipe(
        Effect.provide(httpLayer),
        Effect.flatMap((fresh) => {
          const advertised = fresh.capabilities.quicTransport;
          if (advertised === undefined) {
            return savedPins.delete(pinKey) ? persistPins() : Effect.void;
          }
          if (
            advertised.port === saved.port &&
            advertised.fingerprintSha256 === saved.fingerprintSha256 &&
            advertised.alpn === saved.alpn &&
            advertised.quicRpcStreams === saved.quicRpcStreams
          ) {
            return Effect.void;
          }
          savedPins.set(pinKey, advertised);
          return persistPins();
        }),
        Effect.ignore,
        Effect.ensuring(Effect.sync(() => inFlightPinRefreshes.delete(pinKey))),
      );
    }).pipe(Effect.forkDetach);
  const quicRpcStreamsOption = (
    ensured: MobileQuicTunnelEnsureResultLike,
    cap: QuicTransportCapability,
  ): { readonly quicRpcStreams?: boolean } => {
    if (ensured.quicRpcStreams === false || ensured.negotiatedAlpn === "t3-quic/1") {
      return { quicRpcStreams: false };
    }
    return cap.quicRpcStreams === true ? { quicRpcStreams: true } : {};
  };
  return {
    resolvePinned: Effect.fn("mobile.connectionPlatform.quic.resolvePinned")(function* (input: {
      readonly httpBaseUrl: string;
      readonly wsBaseUrl: string;
    }) {
      const ctx = yield* loadDialContext(input.httpBaseUrl);
      if (ctx === null) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      yield* hydratePins;
      const pinKey = canonicalMobileQuicPinKey(input.httpBaseUrl);
      const saved = savedPins.get(pinKey);
      if (saved === undefined) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      const direct = yield* ctx.dial(saved);
      if (direct === null) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      yield* refreshPinInBackground(pinKey, direct.localHttpBaseUrl, saved);
      return Option.some<ClientCapabilities.QuicTunneledEndpoint>({
        httpBaseUrl: direct.localHttpBaseUrl,
        wsBaseUrl: direct.localWsBaseUrl,
        tunnelKey: direct.tunnelKey ?? mobileQuicTunnelKey(ctx.remoteHost, saved),
        ...quicRpcStreamsOption(direct, saved),
      });
    }),
    resolve: Effect.fn("mobile.connectionPlatform.quic.resolve")(function* (input: {
      readonly httpBaseUrl: string;
      readonly wsBaseUrl: string;
    }) {
      const ctx = yield* loadDialContext(input.httpBaseUrl);
      if (ctx === null) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      yield* hydratePins;
      const pinKey = canonicalMobileQuicPinKey(input.httpBaseUrl);
      const saved = savedPins.get(pinKey);
      if (saved !== undefined) {
        const direct = yield* ctx.dial(saved);
        if (direct !== null) {
          // Refresh the stored pin over the active QUIC tunnel in the background so a pin
          // saved while the server only spoke t3-quic/1 (or before a port/cert change) gets
          // updated even when TCP is completely unreachable.
          yield* refreshPinInBackground(pinKey, direct.localHttpBaseUrl, saved);
          return Option.some<ClientCapabilities.QuicTunneledEndpoint>({
            httpBaseUrl: direct.localHttpBaseUrl,
            wsBaseUrl: direct.localWsBaseUrl,
            tunnelKey: direct.tunnelKey ?? mobileQuicTunnelKey(ctx.remoteHost, saved),
            ...quicRpcStreamsOption(direct, saved),
          });
        }
      }

      const descriptor = yield* fetchRemoteEnvironmentDescriptor({
        httpBaseUrl: input.httpBaseUrl,
        timeoutMs: 2_500,
      }).pipe(Effect.provide(httpLayer), Effect.option);
      if (Option.isNone(descriptor)) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      const advertised = descriptor.value.capabilities.quicTransport;
      if (advertised === undefined) {
        if (savedPins.delete(pinKey)) {
          yield* persistPins();
        }
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      savedPins.set(pinKey, advertised);
      yield* persistPins();
      if (
        saved !== undefined &&
        saved.port === advertised.port &&
        saved.fingerprintSha256 === advertised.fingerprintSha256 &&
        saved.alpn === advertised.alpn
      ) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      const ensured = yield* ctx.dial(advertised);
      if (ensured === null) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      return Option.some<ClientCapabilities.QuicTunneledEndpoint>({
        httpBaseUrl: ensured.localHttpBaseUrl,
        wsBaseUrl: ensured.localWsBaseUrl,
        tunnelKey: ensured.tunnelKey ?? mobileQuicTunnelKey(ctx.remoteHost, advertised),
        ...quicRpcStreamsOption(ensured, advertised),
      });
    }),
  };
}
