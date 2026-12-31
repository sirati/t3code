import type { QuicTransportCapability } from "@t3tools/contracts/environment";
import type { QuicRedundancyMode, QuicTransportClass } from "@t3tools/contracts/quicTransport";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import type * as HttpClient from "effect/http/HttpClient";
import type * as Layer from "effect/Layer";

import { fetchRemoteEnvironmentDescriptor } from "../environment/descriptor.ts";
import type * as ClientCapabilities from "../platform/capabilities.ts";

export interface PinnedQuicTunnelEnsureInput {
  readonly remoteHost: string;
  readonly quicPort: number;
  readonly fingerprintSha256: string;
  readonly webTransportFingerprintSha256?: string;
  readonly alpn?: string;
  readonly redundancyMode?: QuicRedundancyMode;
  readonly originHttpBaseUrl: string;
  readonly disabledClasses?: ReadonlyArray<QuicTransportClass>;
  readonly prefetchPaths?: ReadonlyArray<string>;
}

export interface PinnedQuicTunnelEnsureResult {
  readonly tunnelKey?: string;
  readonly localHttpBaseUrl: string;
  readonly localWsBaseUrl: string;
  readonly negotiatedAlpn?: string;
  readonly quicRpcStreams?: boolean;
  readonly quicChannelPool?: boolean;
}

export interface PinnedQuicPreferences {
  readonly quicTransportEnabled?: boolean;
  readonly quicTransportRedundancy?: QuicRedundancyMode;
  readonly quicTransportDisabledClasses?: ReadonlyArray<QuicTransportClass>;
}

export interface PinnedQuicGatewayDependencies {
  readonly spanPrefix: string;
  readonly loadPins: Effect.Effect<Readonly<Record<string, QuicTransportCapability>>>;
  readonly savePins: (
    pins: Readonly<Record<string, QuicTransportCapability>>,
  ) => Effect.Effect<void>;
  readonly loadPreferences: Effect.Effect<PinnedQuicPreferences | null>;
  readonly isAvailable: () => boolean;
  readonly ensureTunnel: (
    input: PinnedQuicTunnelEnsureInput,
  ) => Promise<PinnedQuicTunnelEnsureResult | null>;
  readonly prefetchPaths: ReadonlyArray<string>;
  readonly httpLayer?: Layer.Layer<HttpClient.HttpClient>;
}

export function canonicalQuicPinKey(httpBaseUrl: string): string {
  const parsed = URL.parse(httpBaseUrl);
  if (!parsed) {
    return httpBaseUrl.trim().replace(/\/+$/, "").toLowerCase();
  }
  const normalizedPath = parsed.pathname.replace(/\/+$/, "");
  return `${parsed.origin.toLowerCase()}${normalizedPath}`;
}

function sameQuicPin(a: QuicTransportCapability, b: QuicTransportCapability): boolean {
  return (
    a.port === b.port &&
    a.fingerprintSha256 === b.fingerprintSha256 &&
    a.webTransportFingerprintSha256 === b.webTransportFingerprintSha256 &&
    a.alpn === b.alpn &&
    a.quicRpcStreams === b.quicRpcStreams &&
    a.quicChannelPool === b.quicChannelPool
  );
}

function quicTunnelKey(remoteHost: string, cap: QuicTransportCapability): string {
  return `${remoteHost.trim().toLowerCase()}:${cap.port}:${cap.fingerprintSha256.trim().toLowerCase()}`;
}

function quicRpcStreamsOption(
  ensured: PinnedQuicTunnelEnsureResult,
  cap: QuicTransportCapability,
): { readonly quicRpcStreams?: boolean } {
  if (ensured.quicRpcStreams === false || ensured.negotiatedAlpn === "t3-quic/1") {
    return { quicRpcStreams: false };
  }
  if (ensured.quicRpcStreams === true) {
    return { quicRpcStreams: true };
  }
  return cap.quicRpcStreams === true ? { quicRpcStreams: true } : {};
}

function quicChannelPoolOption(
  ensured: PinnedQuicTunnelEnsureResult,
  cap: QuicTransportCapability,
): { readonly quicChannelPool?: boolean } {
  if (
    ensured.negotiatedAlpn === "t3-quic/1" ||
    ensured.quicRpcStreams === false ||
    ensured.quicChannelPool === false ||
    cap.quicChannelPool === false
  ) {
    return { quicChannelPool: false };
  }
  if (ensured.quicChannelPool === true) {
    return { quicChannelPool: cap.quicChannelPool === true };
  }
  return {};
}

function toTunneledEndpoint(
  remoteHost: string,
  cap: QuicTransportCapability,
  ensured: PinnedQuicTunnelEnsureResult,
): ClientCapabilities.QuicTunneledEndpoint {
  return {
    httpBaseUrl: ensured.localHttpBaseUrl,
    wsBaseUrl: ensured.localWsBaseUrl,
    tunnelKey: ensured.tunnelKey ?? quicTunnelKey(remoteHost, cap),
    ...quicRpcStreamsOption(ensured, cap),
    ...quicChannelPoolOption(ensured, cap),
  };
}

export function createPinnedQuicTunnelGateway(deps: PinnedQuicGatewayDependencies) {
  const httpLayer = deps.httpLayer ?? FetchHttpClient.layer;
  const savedPins = new Map<string, QuicTransportCapability>();
  const recentlyFailedPins = new Map<
    string,
    { readonly cap: QuicTransportCapability; readonly atMs: number }
  >();
  const inFlightPinRefreshes = new Set<string>();
  let hydrated = false;

  const hydratePins = Effect.gen(function* () {
    if (hydrated) return;
    hydrated = true;
    const loaded = yield* deps.loadPins;
    for (const [key, value] of Object.entries(loaded)) {
      savedPins.set(canonicalQuicPinKey(key), value);
    }
  });

  const persistPins = () => deps.savePins(Object.fromEntries(savedPins.entries()));

  // Re-read the server's advertised QUIC capability over the active, fingerprint-pinned QUIC
  // tunnel (never raw TCP) so port/cert/ALPN changes propagate even when TCP is unreachable.
  const refreshQuicPin = (
    pinKey: string,
    localHttpBaseUrl: string,
    current: QuicTransportCapability,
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
        Effect.flatMap((descriptor) => {
          const advertised = descriptor.capabilities.quicTransport;
          if (advertised === undefined) {
            return savedPins.delete(pinKey) ? persistPins() : Effect.void;
          }
          if (sameQuicPin(current, advertised)) {
            return Effect.void;
          }
          savedPins.set(pinKey, advertised);
          return persistPins();
        }),
        Effect.ignore,
        Effect.ensuring(Effect.sync(() => inFlightPinRefreshes.delete(pinKey))),
      );
    }).pipe(Effect.forkDetach);

  const loadDialContext = Effect.fn(`${deps.spanPrefix}.loadDialContext`)(function* (
    httpBaseUrl: string,
  ) {
    if (!deps.isAvailable()) {
      return null;
    }
    const remoteHost = URL.parse(httpBaseUrl)?.hostname ?? "";
    if (!remoteHost || isLocalLoopbackHost(remoteHost)) {
      return null;
    }
    const prefs = yield* deps.loadPreferences;
    if (prefs?.quicTransportEnabled === false) {
      return null;
    }
    const redundancyMode = prefs?.quicTransportRedundancy ?? "auto";
    const disabledClasses = prefs?.quicTransportDisabledClasses ?? [];
    const dial = (cap: QuicTransportCapability) =>
      Effect.tryPromise({
        try: () =>
          deps.ensureTunnel({
            remoteHost,
            quicPort: cap.port,
            fingerprintSha256: cap.fingerprintSha256,
            ...(cap.webTransportFingerprintSha256 === undefined
              ? {}
              : { webTransportFingerprintSha256: cap.webTransportFingerprintSha256 }),
            alpn: cap.alpn,
            redundancyMode,
            originHttpBaseUrl: httpBaseUrl,
            disabledClasses,
            prefetchPaths: deps.prefetchPaths,
          }),
        catch: () => null,
      }).pipe(Effect.orElseSucceed(() => null));
    return { remoteHost, dial };
  });

  return {
    resolvePinned: Effect.fn(`${deps.spanPrefix}.resolvePinned`)(function* (input: {
      readonly httpBaseUrl: string;
      readonly wsBaseUrl: string;
    }) {
      if (!deps.isAvailable()) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      yield* hydratePins;
      const pinKey = canonicalQuicPinKey(input.httpBaseUrl);
      const saved = savedPins.get(pinKey);
      if (saved === undefined) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      const ctx = yield* loadDialContext(input.httpBaseUrl);
      if (ctx === null) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      const direct = yield* ctx.dial(saved);
      if (direct === null) {
        recentlyFailedPins.set(pinKey, { cap: saved, atMs: yield* Clock.currentTimeMillis });
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      recentlyFailedPins.delete(pinKey);
      yield* refreshQuicPin(pinKey, direct.localHttpBaseUrl, saved);
      return Option.some(toTunneledEndpoint(ctx.remoteHost, saved, direct));
    }),
    resolve: Effect.fn(`${deps.spanPrefix}.resolve`)(function* (input: {
      readonly httpBaseUrl: string;
      readonly wsBaseUrl: string;
    }) {
      const ctx = yield* loadDialContext(input.httpBaseUrl);
      if (ctx === null) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      yield* hydratePins;
      const pinKey = canonicalQuicPinKey(input.httpBaseUrl);
      const saved = savedPins.get(pinKey);
      const recentFail = recentlyFailedPins.get(pinKey);
      const nowMs = yield* Clock.currentTimeMillis;
      const skipSavedDial =
        saved !== undefined &&
        recentFail !== undefined &&
        nowMs - recentFail.atMs < 5_000 &&
        sameQuicPin(saved, recentFail.cap);
      if (saved !== undefined && !skipSavedDial) {
        const direct = yield* ctx.dial(saved);
        if (direct !== null) {
          recentlyFailedPins.delete(pinKey);
          yield* refreshQuicPin(pinKey, direct.localHttpBaseUrl, saved);
          return Option.some(toTunneledEndpoint(ctx.remoteHost, saved, direct));
        }
        recentlyFailedPins.set(pinKey, { cap: saved, atMs: yield* Clock.currentTimeMillis });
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
      if (saved !== undefined && sameQuicPin(saved, advertised)) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      const ensured = yield* ctx.dial(advertised);
      if (ensured === null) {
        return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
      }
      return Option.some(toTunneledEndpoint(ctx.remoteHost, advertised, ensured));
    }),
  };
}
