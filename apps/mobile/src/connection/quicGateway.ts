import {
  canonicalQuicPinKey,
  createPinnedQuicTunnelGateway,
  type PinnedQuicPreferences,
  type PinnedQuicTunnelEnsureInput,
  type PinnedQuicTunnelEnsureResult,
} from "@t3tools/client-runtime/connection/quic-gateway";
import type { QuicTransportCapability } from "@t3tools/contracts/environment";
import type * as Effect from "effect/Effect";
import type * as HttpClient from "effect/http/HttpClient";
import type * as Layer from "effect/Layer";

export type MobileQuicTunnelEnsureInputLike = Omit<
  PinnedQuicTunnelEnsureInput,
  "originHttpBaseUrl"
>;
export type MobileQuicTunnelEnsureResultLike = PinnedQuicTunnelEnsureResult;
export type MobileQuicPreferencesLike = PinnedQuicPreferences;

export const canonicalMobileQuicPinKey = canonicalQuicPinKey;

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
  return createPinnedQuicTunnelGateway({
    spanPrefix: "mobile.connectionPlatform.quic",
    loadPins: deps.loadPins,
    savePins: deps.savePins,
    loadPreferences: deps.loadPreferences,
    isAvailable: deps.isAvailable,
    ensureTunnel: ({ originHttpBaseUrl: _origin, ...mobileInput }) =>
      deps.ensureTunnel(mobileInput),
    prefetchPaths:
      deps.platformOs === "android"
        ? ["/.well-known/t3/environment", "/api/mobile/android/update"]
        : ["/.well-known/t3/environment"],
    ...(deps.httpLayer === undefined ? {} : { httpLayer: deps.httpLayer }),
  });
}
