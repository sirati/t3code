import {
  QuicRpcStreamEventSchema,
  type DesktopQuicTunnelStatus,
  type QuicRedundancyMode,
  type QuicRpcStreamEvent,
  type QuicRpcStreamOpenRequest,
  type QuicTransportClass,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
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
  readonly tunnelKey?: string;
  readonly localHttpBaseUrl: string;
  readonly localWsBaseUrl: string;
  readonly remoteAddr: string;
  readonly rttMs: number;
  readonly redundancyFactor: number;
  readonly bulkSidecar?: boolean;
  readonly bulkPipelineDepth?: number;
  readonly negotiatedAlpn?: string;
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

export interface MobileQuicDirectFileUploadInput {
  readonly tunnelKey?: string;
  readonly remoteHost?: string;
  readonly method?: string;
  readonly path: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly srcPath: string;
  readonly priority?: number;
}

export interface MobileQuicDirectFileUploadResult {
  readonly status: number;
  readonly bytesSent: number;
  readonly goodputMbps: number;
  readonly bodyUtf8: string | null;
}

export interface MobileQuicBulkBatchItemInput {
  readonly objectId: number;
  readonly method?: string;
  readonly path: string;
  readonly headers?: Readonly<Record<string, string>>;
  readonly priority?: number;
  readonly deps?: ReadonlyArray<number>;
}

export interface MobileQuicBulkBatchInput {
  readonly tunnelKey?: string;
  readonly remoteHost?: string;
  readonly items: ReadonlyArray<MobileQuicBulkBatchItemInput>;
}

export interface MobileQuicBulkBatchItemResult {
  readonly objectId: number;
  readonly status: number;
  readonly contentType: string | null;
  readonly bodyLen: number;
  readonly bodyUtf8: string | null;
  readonly bodyBase64: string | null;
  readonly error: string | null;
}

export interface MobileQuicBulkBatchResult {
  readonly items: ReadonlyArray<MobileQuicBulkBatchItemResult>;
  readonly totalBytes: number;
  readonly goodputMbps: number;
}

interface NativeEventSubscription {
  remove(): void;
}

interface NativeT3QuicTunnelModule {
  isAvailable(): boolean;
  ensureTunnel(requestJson: string): Promise<string | null>;
  getTunnelStatuses(): Promise<string>;
  migrateTunnels(): void;
  setRedundancyMode(mode: string): boolean;
  setDisabledClasses?(classesJson: string): boolean;
  closeAllTunnels(): void;
  downloadFileToPath?(requestJson: string): Promise<string | null>;
  uploadFileFromPath?(requestJson: string): Promise<string | null>;
  fetchBulkBatch?(requestJson: string): Promise<string | null>;
  openRpcStream?(requestJson: string): Promise<string | null>;
  closeRpcStream?(streamId: number): void;
  addListener?(
    eventName: "onQuicRpcEvent",
    listener: (event: { readonly payload?: unknown }) => void,
  ): NativeEventSubscription;
}

const decodeRpcStreamEventJson = Schema.decodeUnknownOption(
  Schema.fromJsonString(QuicRpcStreamEventSchema),
);

const nativeModule = requireOptionalNativeModule<NativeT3QuicTunnelModule>("T3QuicTunnel");

export function isMobileQuicAvailable(): boolean {
  return nativeModule?.isAvailable() === true;
}

export function isMobileQuicRpcSupported(): boolean {
  return (
    nativeModule?.isAvailable() === true &&
    typeof nativeModule.openRpcStream === "function" &&
    typeof nativeModule.closeRpcStream === "function" &&
    typeof nativeModule.addListener === "function"
  );
}

export async function openMobileQuicRpcStream(input: QuicRpcStreamOpenRequest): Promise<number> {
  if (!nativeModule?.isAvailable() || !nativeModule.openRpcStream) {
    throw new Error("Mobile QUIC RPC stream API is unavailable.");
  }
  const raw = await nativeModule.openRpcStream(JSON.stringify(input));
  if (!raw) {
    throw new Error("Mobile QUIC RPC stream open returned empty response.");
  }
  const parsed = JSON.parse(raw) as { readonly streamId?: unknown; readonly error?: unknown };
  if (typeof parsed.error === "string") {
    throw new Error(parsed.error);
  }
  if (typeof parsed.streamId !== "number" || !Number.isFinite(parsed.streamId)) {
    throw new Error("Mobile QUIC RPC stream open returned invalid streamId.");
  }
  return parsed.streamId;
}

export function closeMobileQuicRpcStream(streamId: number): void {
  try {
    nativeModule?.closeRpcStream?.(streamId);
  } catch {
    // Ignore native stream close errors.
  }
}

export function subscribeMobileQuicRpcEvents(
  listener: (event: QuicRpcStreamEvent) => void,
): () => void {
  if (!nativeModule?.addListener) {
    return () => {};
  }
  const subscription = nativeModule.addListener("onQuicRpcEvent", (envelope) => {
    if (typeof envelope?.payload !== "string") return;
    const parsed = decodeRpcStreamEventJson(envelope.payload);
    if (Option.isSome(parsed)) {
      listener(parsed.value);
    }
  });
  return () => {
    subscription.remove();
  };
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

export async function getMobileQuicTunnelStatuses(): Promise<readonly DesktopQuicTunnelStatus[]> {
  if (!nativeModule?.isAvailable()) return [];
  try {
    const raw = await nativeModule.getTunnelStatuses();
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

export async function uploadMobileQuicFileFromPath(
  input: MobileQuicDirectFileUploadInput,
): Promise<MobileQuicDirectFileUploadResult | null> {
  if (!nativeModule?.isAvailable() || !nativeModule.uploadFileFromPath) return null;
  try {
    const raw = await nativeModule.uploadFileFromPath(JSON.stringify(input));
    if (!raw) return null;
    return JSON.parse(raw) as MobileQuicDirectFileUploadResult;
  } catch {
    return null;
  }
}

export async function fetchMobileQuicBulkBatch(
  input: MobileQuicBulkBatchInput,
): Promise<MobileQuicBulkBatchResult | null> {
  if (!nativeModule?.isAvailable() || !nativeModule.fetchBulkBatch) return null;
  try {
    const raw = await nativeModule.fetchBulkBatch(JSON.stringify(input));
    if (!raw) return null;
    return JSON.parse(raw) as MobileQuicBulkBatchResult;
  } catch {
    return null;
  }
}
