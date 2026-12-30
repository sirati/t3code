import {
  canonicalQuicPinKey,
  createPinnedQuicTunnelGateway,
} from "@t3tools/client-runtime/connection/quic-gateway";
import { ClientCapabilities } from "@t3tools/client-runtime/platform";
import type { QuicTransportCapability } from "@t3tools/contracts/environment";
import type { DesktopBridge } from "@t3tools/contracts/ipc";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as HttpClient from "effect/http/HttpClient";
import type * as Layer from "effect/Layer";

const QUIC_PIN_STORAGE_KEY = "t3.quic.pins.v1";
const DESKTOP_QUIC_PREFETCH_PATHS = ["/.well-known/t3/environment"] as const;

const decodeStoredQuicPins = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);
const encodeStoredQuicPins = Schema.encodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

export { canonicalQuicPinKey };

export interface DesktopQuicGatewayDependencies {
  readonly getBridge?: () => DesktopBridge | undefined;
  readonly storage?: Pick<Storage, "getItem" | "setItem"> | null;
  readonly httpLayer?: Layer.Layer<HttpClient.HttpClient>;
}

export function createDesktopQuicRpcTransport(
  getBridge: () => DesktopBridge | undefined = () => window.desktopBridge,
): ClientCapabilities.QuicRpcTransportService {
  const quic = getBridge()?.quic;
  const openRpcStream = quic?.openRpcStream;
  const closeRpcStream = quic?.closeRpcStream;
  const onRpcStreamEvent = quic?.onRpcStreamEvent;
  if (
    openRpcStream === undefined ||
    closeRpcStream === undefined ||
    onRpcStreamEvent === undefined
  ) {
    return {
      available: false,
      openStream: () =>
        Effect.fail(
          new ClientCapabilities.QuicRpcTransportError({
            message: "Desktop QUIC RPC stream bridge is unavailable.",
          }),
        ),
      closeStream: () => Effect.void,
      subscribeEvents: () => () => {},
    };
  }
  return {
    available: true,
    openStream: (request) =>
      Effect.tryPromise({
        try: () => openRpcStream(request),
        catch: (cause) =>
          new ClientCapabilities.QuicRpcTransportError({
            message:
              cause instanceof Error ? cause.message : "Failed to open desktop QUIC RPC stream.",
            cause,
          }),
      }),
    closeStream: (streamId) =>
      Effect.tryPromise({
        try: () => closeRpcStream(streamId),
        catch: () => undefined,
      }).pipe(Effect.ignore),
    subscribeEvents: (listener) => onRpcStreamEvent(listener),
  };
}

export function createDesktopQuicTunnelGateway(deps?: DesktopQuicGatewayDependencies) {
  const getBridge = deps?.getBridge ?? (() => window.desktopBridge);
  const getStorage = (): Pick<Storage, "getItem" | "setItem"> | null => {
    if (deps && "storage" in deps) {
      return deps.storage ?? null;
    }
    try {
      return window.localStorage;
    } catch {
      return null;
    }
  };

  const loadPins = Effect.sync((): Readonly<Record<string, QuicTransportCapability>> => {
    const out: Record<string, QuicTransportCapability> = {};
    try {
      const raw = getStorage()?.getItem(QUIC_PIN_STORAGE_KEY);
      if (!raw) return out;
      const decoded = decodeStoredQuicPins(raw);
      if (Option.isNone(decoded)) return out;
      for (const [url, rawEntry] of Object.entries(decoded.value)) {
        const entry =
          rawEntry !== null && typeof rawEntry === "object"
            ? (rawEntry as Partial<QuicTransportCapability>)
            : null;
        if (
          entry &&
          typeof entry.port === "number" &&
          typeof entry.fingerprintSha256 === "string" &&
          entry.fingerprintSha256.length === 64 &&
          typeof entry.alpn === "string"
        ) {
          out[canonicalQuicPinKey(url)] = {
            port: entry.port,
            fingerprintSha256: entry.fingerprintSha256,
            alpn: entry.alpn,
            adaptiveRedundancy: entry.adaptiveRedundancy !== false,
            ...(typeof entry.quicRpcStreams === "boolean"
              ? { quicRpcStreams: entry.quicRpcStreams }
              : {}),
          };
        }
      }
    } catch {
      // Ignore unavailable or corrupt localStorage.
    }
    return out;
  });

  const savePins = (pins: Readonly<Record<string, QuicTransportCapability>>) =>
    Effect.sync(() => {
      try {
        const encoded = encodeStoredQuicPins(pins);
        if (Option.isSome(encoded)) {
          getStorage()?.setItem(QUIC_PIN_STORAGE_KEY, encoded.value);
        }
      } catch {
        // Ignore unavailable localStorage.
      }
    });

  return createPinnedQuicTunnelGateway({
    spanPrefix: "web.connectionPlatform.quic",
    loadPins,
    savePins,
    loadPreferences: Effect.tryPromise({
      try: () => {
        const bridge = getBridge();
        return bridge ? bridge.getClientSettings() : Promise.resolve(null);
      },
      catch: () => null,
    }).pipe(Effect.orElseSucceed(() => null)),
    isAvailable: () => getBridge()?.quic !== undefined,
    ensureTunnel: (input) => {
      const quic = getBridge()?.quic;
      return quic ? quic.ensureTunnel(input) : Promise.resolve(null);
    },
    prefetchPaths: DESKTOP_QUIC_PREFETCH_PATHS,
    ...(deps?.httpLayer === undefined ? {} : { httpLayer: deps.httpLayer }),
  });
}
