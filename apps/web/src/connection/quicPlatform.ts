import {
  canonicalQuicPinKey,
  createPinnedQuicTunnelGateway,
  type PinnedQuicPreferences,
} from "@t3tools/client-runtime/connection/quic-gateway";
import {
  BrowserWebTransportManager,
  isBrowserWebTransportSupported,
} from "@t3tools/client-runtime/connection/webtransport-quic";
import { ClientCapabilities } from "@t3tools/client-runtime/platform";
import type { QuicTransportCapability } from "@t3tools/contracts/environment";
import type { DesktopBridge } from "@t3tools/contracts/ipc";
import type { QuicTransportClass } from "@t3tools/contracts/quicTransport";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as HttpClient from "effect/http/HttpClient";
import type * as Layer from "effect/Layer";

import { ensureLocalApi } from "../localApi";

const QUIC_PIN_STORAGE_KEY = "t3.quic.pins.v1";
const DESKTOP_QUIC_PREFETCH_PATHS = ["/.well-known/t3/environment"] as const;

const decodeStoredQuicPins = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);
const encodeStoredQuicPins = Schema.encodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

export { canonicalQuicPinKey };

let browserWebTransportManager: BrowserWebTransportManager | undefined;

export function getBrowserWebTransportManager(
  getBridge: () => DesktopBridge | undefined = () =>
    typeof window === "undefined" ? undefined : window.desktopBridge,
): BrowserWebTransportManager | null {
  if (getBridge()?.quic !== undefined) {
    return null;
  }
  if (!isBrowserWebTransportSupported()) {
    return null;
  }
  if (browserWebTransportManager === undefined) {
    browserWebTransportManager = new BrowserWebTransportManager();
  }
  return browserWebTransportManager;
}

export function syncBrowserWebTransportSettings(settings: {
  readonly quicTransportEnabled?: boolean;
  readonly quicTransportDisabledClasses?: ReadonlyArray<QuicTransportClass>;
}): void {
  const manager = getBrowserWebTransportManager();
  if (manager === null) return;
  if (settings.quicTransportDisabledClasses !== undefined) {
    manager.setDisabledClasses(settings.quicTransportDisabledClasses);
  }
  if (settings.quicTransportEnabled !== undefined) {
    manager.setEnabled(settings.quicTransportEnabled);
  }
}

export function wrapFetchWithBrowserWebTransport(
  baseFetch: typeof globalThis.fetch,
): typeof globalThis.fetch {
  return (input, init) => {
    const manager = getBrowserWebTransportManager();
    return manager !== null
      ? manager.fetchThroughWebTransport(input, init, baseFetch)
      : baseFetch(input, init);
  };
}

export interface DesktopQuicGatewayDependencies {
  readonly getBridge?: () => DesktopBridge | undefined;
  readonly storage?: Pick<Storage, "getItem" | "setItem"> | null;
  readonly httpLayer?: Layer.Layer<HttpClient.HttpClient>;
  readonly webTransportManager?: BrowserWebTransportManager | null;
  readonly getClientSettings?: () => Promise<PinnedQuicPreferences | null>;
}

export function createDesktopQuicRpcTransport(
  getBridge: () => DesktopBridge | undefined = () =>
    typeof window === "undefined" ? undefined : window.desktopBridge,
  webTransportManager?: BrowserWebTransportManager | null,
): ClientCapabilities.QuicRpcTransportService {
  const quic = getBridge()?.quic;
  const openRpcStream = quic?.openRpcStream;
  const closeRpcStream = quic?.closeRpcStream;
  const onRpcStreamEvent = quic?.onRpcStreamEvent;
  if (
    openRpcStream !== undefined &&
    closeRpcStream !== undefined &&
    onRpcStreamEvent !== undefined
  ) {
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

  const manager =
    webTransportManager !== undefined
      ? webTransportManager
      : getBrowserWebTransportManager(getBridge);
  if (manager !== null) {
    return manager.createRpcTransport();
  }

  return {
    available: false,
    openStream: () =>
      Effect.fail(
        new ClientCapabilities.QuicRpcTransportError({
          message: "QUIC RPC stream transport is unavailable.",
        }),
      ),
    closeStream: () => Effect.void,
    subscribeEvents: () => () => {},
  };
}

export function createDesktopQuicTunnelGateway(deps?: DesktopQuicGatewayDependencies) {
  const getBridge =
    deps?.getBridge ?? (() => (typeof window === "undefined" ? undefined : window.desktopBridge));
  const resolveManager = (): BrowserWebTransportManager | null => {
    if (deps !== undefined && "webTransportManager" in deps) {
      return deps.webTransportManager ?? null;
    }
    return getBrowserWebTransportManager(getBridge);
  };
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
            ...(typeof entry.webTransportFingerprintSha256 === "string" &&
            entry.webTransportFingerprintSha256.length === 64
              ? { webTransportFingerprintSha256: entry.webTransportFingerprintSha256 }
              : {}),
            alpn: entry.alpn,
            adaptiveRedundancy: entry.adaptiveRedundancy !== false,
            ...(typeof entry.quicRpcStreams === "boolean"
              ? { quicRpcStreams: entry.quicRpcStreams }
              : {}),
            ...(typeof entry.quicChannelPool === "boolean"
              ? { quicChannelPool: entry.quicChannelPool }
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
      try: async (): Promise<PinnedQuicPreferences | null> => {
        if (deps?.getClientSettings !== undefined) {
          return deps.getClientSettings();
        }
        const bridge = getBridge();
        if (bridge !== undefined) {
          return bridge.getClientSettings();
        }
        const manager = resolveManager();
        if (manager === null) {
          return null;
        }
        let persisted: PinnedQuicPreferences | null = null;
        try {
          persisted = await ensureLocalApi().persistence.getClientSettings();
        } catch {
          persisted = null;
        }
        const prefs: PinnedQuicPreferences = persisted ?? { quicTransportEnabled: true };
        if (prefs.quicTransportDisabledClasses !== undefined) {
          manager.setDisabledClasses(prefs.quicTransportDisabledClasses);
        }
        if (prefs.quicTransportEnabled !== undefined) {
          manager.setEnabled(prefs.quicTransportEnabled);
        }
        return prefs;
      },
      catch: () => ({ quicTransportEnabled: true }),
    }).pipe(Effect.orElseSucceed(() => ({ quicTransportEnabled: true }))),
    isAvailable: () => getBridge()?.quic !== undefined || resolveManager() !== null,
    ensureTunnel: (input) => {
      const quic = getBridge()?.quic;
      if (quic !== undefined) {
        return quic.ensureTunnel(input);
      }
      const manager = resolveManager();
      return manager !== null ? manager.ensureSession(input) : Promise.resolve(null);
    },
    prefetchPaths: DESKTOP_QUIC_PREFETCH_PATHS,
    ...(deps?.httpLayer === undefined ? {} : { httpLayer: deps.httpLayer }),
  });
}
