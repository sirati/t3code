import type {
  DesktopQuicTunnelStatus,
  QuicRedundancyMode,
  QuicTransportClass,
} from "@t3tools/contracts/quicTransport";
import { requireOptionalNativeModule } from "expo";

export interface MobileQuicTunnelEnsureInput {
  readonly remoteHost: string;
  readonly quicPort: number;
  readonly fingerprintSha256: string;
  readonly alpn?: string;
  readonly redundancyMode?: QuicRedundancyMode;
  readonly disabledClasses?: ReadonlyArray<QuicTransportClass>;
  readonly prefetchPaths?: ReadonlyArray<string>;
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

export interface MobileQuicDirectFileDownloadInput {
  readonly tunnelKey?: string;
  readonly remoteHost?: string;
  readonly path: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly destPath: string;
  readonly priority?: number;
}

export interface MobileQuicDirectFileDownloadResult {
  readonly status: number;
  readonly bytesWritten: number;
  readonly blake3Hex: string;
  readonly goodputMbps: number;
  readonly destPath: string;
}

interface NativeT3QuicTunnelModule {
  isAvailable(): boolean;
  ensureTunnel(requestJson: string): Promise<string | null>;
  getTunnelStatuses(includeHistory?: boolean): Promise<string>;
  migrateTunnels(): void;
  setRedundancyMode(mode: string): boolean;
  setDisabledClasses?(classesJson: string): boolean;
  closeAllTunnels(): void;
  downloadFileToPath?(requestJson: string): Promise<string | null>;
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

export async function getMobileQuicTunnelStatuses(options?: {
  readonly includeHistory?: boolean;
}): Promise<readonly DesktopQuicTunnelStatus[]> {
  if (!nativeModule?.isAvailable()) return [];
  try {
    const raw = await nativeModule.getTunnelStatuses(options?.includeHistory ?? false);
    if (!raw) return [];
    const parsed = JSON.parse(raw) as unknown;
    return Array.isArray(parsed) ? (parsed as readonly DesktopQuicTunnelStatus[]) : [];
  } catch {
    return [];
  }
}

export function migrateMobileQuicTunnels(): void {
  try {
    nativeModule?.migrateTunnels();
  } catch {
    // Ignore native handover errors.
  }
}

export function setMobileQuicRedundancyMode(mode: QuicRedundancyMode): void {
  try {
    nativeModule?.setRedundancyMode(mode);
  } catch {
    // Ignore native redundancy mode errors.
  }
}

export function setMobileQuicDisabledClasses(classes: ReadonlyArray<QuicTransportClass>): void {
  try {
    nativeModule?.setDisabledClasses?.(JSON.stringify(classes));
  } catch {
    // Ignore native disabled-classes errors.
  }
}

export function closeAllMobileQuicTunnels(): void {
  try {
    nativeModule?.closeAllTunnels();
  } catch {
    // Ignore native close errors.
  }
}

export async function downloadMobileQuicFileToPath(
  input: MobileQuicDirectFileDownloadInput,
): Promise<MobileQuicDirectFileDownloadResult | null> {
  if (!nativeModule?.isAvailable() || !nativeModule.downloadFileToPath) return null;
  try {
    const raw = await nativeModule.downloadFileToPath(JSON.stringify(input));
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<MobileQuicDirectFileDownloadResult> & {
      readonly error?: unknown;
    };
    if (typeof parsed.error === "string") return null;
    return parsed as MobileQuicDirectFileDownloadResult;
  } catch {
    return null;
  }
}
