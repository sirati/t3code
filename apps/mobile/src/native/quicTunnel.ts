import { requireOptionalNativeModule } from "expo";

export interface MobileQuicTunnelEnsureInput {
  readonly remoteHost: string;
  readonly quicPort: number;
  readonly fingerprintSha256: string;
  readonly alpn?: string;
  readonly redundancyMode?: "auto" | "1" | "2" | "3" | "off";
}

export interface MobileQuicTunnelEnsureResult {
  readonly localHttpBaseUrl: string;
  readonly localWsBaseUrl: string;
  readonly remoteAddr: string;
  readonly rttMs: number;
  readonly redundancyFactor: number;
  readonly bulkSidecar?: boolean;
  readonly bulkPipelineDepth?: number;
}

interface NativeT3QuicTunnelModule {
  isAvailable(): boolean;
  ensureTunnel(requestJson: string): Promise<string | null>;
  getTunnelStatuses(): Promise<string>;
  migrateTunnels(): void;
  setRedundancyMode(mode: string): boolean;
  closeAllTunnels(): void;
}

const nativeModule = requireOptionalNativeModule<NativeT3QuicTunnelModule>("T3QuicTunnel");

export function isMobileQuicAvailable(): boolean {
  return nativeModule?.isAvailable() === true;
}

export async function ensureMobileQuicTunnel(
  input: MobileQuicTunnelEnsureInput,
): Promise<MobileQuicTunnelEnsureResult | null> {
  if (!nativeModule?.isAvailable()) return null;
  try {
    const raw = await nativeModule.ensureTunnel(JSON.stringify(input));
    if (!raw) return null;
    return JSON.parse(raw) as MobileQuicTunnelEnsureResult;
  } catch {
    return null;
  }
}

export function migrateMobileQuicTunnels(): void {
  try {
    nativeModule?.migrateTunnels();
  } catch {
    // Ignore native handover errors.
  }
}
