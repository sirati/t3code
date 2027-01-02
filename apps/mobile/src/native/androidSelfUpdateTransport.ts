import type { QuicTransportCapability } from "@t3tools/contracts/environment";

import type {
  MobileQuicTunnelEnsureInputLike,
  MobileQuicTunnelEnsureResultLike,
} from "../connection/quicGateway";

export const SELF_UPDATE_QUIC_PREFETCH_PATHS = [
  "/.well-known/t3/environment",
  "/api/mobile/android/update",
] as const;

export async function readPersistedQuicPinForHost(
  originHost: string,
  readPinJson: () => Promise<string | null>,
): Promise<QuicTransportCapability | null> {
  try {
    const raw = await readPinJson();
    if (!raw?.trim()) return null;
    const parsed = JSON.parse(raw) as Record<string, Partial<QuicTransportCapability>>;
    const normalizedHost = originHost.trim().toLowerCase().replace(/\.+$/, "");
    for (const [key, entry] of Object.entries(parsed)) {
      if (
        !entry ||
        typeof entry.port !== "number" ||
        typeof entry.fingerprintSha256 !== "string" ||
        entry.fingerprintSha256.length !== 64 ||
        typeof entry.alpn !== "string"
      ) {
        continue;
      }
      const keyHost = URL.parse(key)?.hostname.trim().toLowerCase().replace(/\.+$/, "");
      if (keyHost === normalizedHost) {
        return {
          port: entry.port,
          fingerprintSha256: entry.fingerprintSha256,
          alpn: entry.alpn,
          adaptiveRedundancy: entry.adaptiveRedundancy !== false,
        };
      }
    }
  } catch {
    // Ignore unreadable or corrupt persisted QUIC pins.
  }
  return null;
}

export interface ResolveUpdateTransportDeps {
  readonly getExistingQuicLocalBaseUrl: (host: string) => string | null | undefined;
  readonly isQuicAvailable: () => boolean;
  readonly ensureQuicTunnel: (
    input: MobileQuicTunnelEnsureInputLike,
  ) => Promise<MobileQuicTunnelEnsureResultLike | null>;
  readonly readPersistedPinsJson: () => Promise<string | null>;
  readonly fetchFn: typeof fetch;
}

export async function resolveUpdateTransportBaseUrlWithDeps(
  originHost: string,
  deps: ResolveUpdateTransportDeps,
): Promise<{
  readonly baseUrl: string;
  readonly viaQuic: boolean;
}> {
  const existingLocal = deps.getExistingQuicLocalBaseUrl(originHost);
  if (existingLocal) {
    return { baseUrl: existingLocal.replace(/\/+$/, ""), viaQuic: true };
  }

  if (deps.isQuicAvailable()) {
    // 1. Dial persisted QUIC pin directly over UDP first so update checks work even when TCP is dead.
    const persistedPin = await readPersistedQuicPinForHost(originHost, deps.readPersistedPinsJson);
    if (persistedPin) {
      try {
        const tunnel = await deps.ensureQuicTunnel({
          remoteHost: originHost,
          quicPort: persistedPin.port,
          fingerprintSha256: persistedPin.fingerprintSha256,
          alpn: persistedPin.alpn,
          redundancyMode: "auto",
          prefetchPaths: SELF_UPDATE_QUIC_PREFETCH_PATHS,
        });
        if (tunnel) {
          return {
            baseUrl: tunnel.localHttpBaseUrl.replace(/\/+$/, ""),
            viaQuic: true,
          };
        }
      } catch {
        // Fall through to HTTPS discovery in case the server rotated its QUIC certificate.
      }
    }

    // 2. First connect or cert rotation: discover QUIC capability via HTTPS.
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 3_000);
      const res = await deps
        .fetchFn(`https://${originHost}/.well-known/t3/environment`, {
          signal: controller.signal,
        })
        .finally(() => clearTimeout(timer));
      if (res.ok) {
        const descriptor = (await res.json()) as {
          readonly capabilities?: {
            readonly quicTransport?: {
              readonly port: number;
              readonly fingerprintSha256: string;
              readonly alpn: string;
            };
          };
        };
        const quic = descriptor.capabilities?.quicTransport;
        if (quic && typeof quic.port === "number" && typeof quic.fingerprintSha256 === "string") {
          const tunnel = await deps.ensureQuicTunnel({
            remoteHost: originHost,
            quicPort: quic.port,
            fingerprintSha256: quic.fingerprintSha256,
            alpn: quic.alpn,
            redundancyMode: "auto",
            prefetchPaths: SELF_UPDATE_QUIC_PREFETCH_PATHS,
          });
          if (tunnel) {
            return {
              baseUrl: tunnel.localHttpBaseUrl.replace(/\/+$/, ""),
              viaQuic: true,
            };
          }
        }
      }
    } catch {
      // Fall back to direct HTTPS on the whitelisted host.
    }
  }

  return { baseUrl: `https://${originHost}`, viaQuic: false };
}
