import { requireOptionalNativeModule } from "expo";
import * as SecureStore from "expo-secure-store";
import { Platform } from "react-native";

import {
  type PendingAndroidUpdateProfileEntry,
  deriveUploadBaseUrl,
  flushPendingAndroidUpdateProfilesWithDeps,
  runProfiledAndroidDownloadWithDeps,
  uploadOrQueueAndroidUpdateProfileWithDeps,
} from "./androidSelfUpdateProfile";
import { resolveUpdateTransportBaseUrlWithDeps } from "./androidSelfUpdateTransport";
import { ensureMobileQuicTunnel, isMobileQuicAvailable } from "./quicTunnel";

const QUIC_CERT_PINS_STORAGE_KEY = "t3code.quic.pins.v1";

export interface AndroidSelfUpdateConfig {
  readonly enabled: boolean;
  readonly allowedHosts: ReadonlyArray<string>;
  readonly packageName: string;
  readonly installedVersionCode: number;
  readonly installedVersionName: string;
  readonly canRequestPackageInstalls: boolean;
}

export interface AndroidServerApkManifest {
  readonly available: boolean;
  readonly packageName: string;
  readonly versionCode: number;
  readonly versionName: string;
  readonly sha256: string;
  readonly sizeBytes: number;
  readonly builtAt: string;
  readonly fileName: string;
  readonly downloadPath: string;
  readonly quinnBulk?: boolean;
}

export type AndroidSelfUpdateTransport = "quic-bulk" | "quic" | "https";

export interface AndroidSelfUpdateProgressEvent {
  readonly bytesDownloaded: number;
  readonly totalBytes: number;
  readonly transport: AndroidSelfUpdateTransport;
  readonly goodputMbps?: number;
}

export interface CachedAndroidSelfUpdate {
  readonly versionCode: number;
  readonly versionName: string;
  readonly sha256: string;
  readonly sizeBytes: number;
  readonly originHost: string;
  readonly transport: AndroidSelfUpdateTransport;
  readonly downloadedAtMs: number;
  readonly goodputMbps?: number;
}

export interface AndroidSelfUpdateDownloadResult extends CachedAndroidSelfUpdate {
  readonly status: "downloaded" | "already_cached";
  readonly bytesDownloaded: number;
}

export interface AndroidSelfUpdateInstallResult {
  readonly status: "installer_launched" | "needs_permission";
  readonly transport: AndroidSelfUpdateTransport;
  readonly bytesDownloaded: number;
  readonly sha256: string;
  readonly versionCode: number;
  readonly versionName?: string;
  readonly goodputMbps?: number;
}

interface NativeT3AndroidSelfUpdateModule {
  getSelfUpdateConfig(): string;
  getQuicLocalBaseUrl(host: string): string | null;
  openInstallPermissionSettings(): boolean;
  takeTransferProfile?(transferId: string): string | null;
  savePendingProfile?(transferId: string, payloadJson: string): boolean;
  listPendingProfiles?(): string;
  deletePendingProfile?(transferId: string): boolean;
  getCachedUpdate(): Promise<string | null>;
  downloadApk(requestJson: string): Promise<string>;
  installCachedApk(expectedSha256: string | null): Promise<string>;
  downloadAndInstallApk(requestJson: string): Promise<string>;
  addListener?: (
    eventName: "onSelfUpdateProgress",
    listener: (event: AndroidSelfUpdateProgressEvent) => void,
  ) => { remove(): void };
}

const nativeUpdater =
  Platform.OS === "android"
    ? requireOptionalNativeModule<NativeT3AndroidSelfUpdateModule>("T3AndroidSelfUpdate")
    : null;

const DISABLED_CONFIG: AndroidSelfUpdateConfig = {
  enabled: false,
  allowedHosts: [],
  packageName: "",
  installedVersionCode: 0,
  installedVersionName: "",
  canRequestPackageInstalls: false,
};

function parseTransport(value: unknown): AndroidSelfUpdateTransport {
  return value === "quic-bulk" || value === "quic" || value === "https" ? value : "https";
}

function parseCachedUpdate(raw: unknown): CachedAndroidSelfUpdate | null {
  if (typeof raw !== "object" || raw === null) return null;
  const record = raw as Record<string, unknown>;
  if (
    typeof record.versionCode !== "number" ||
    record.versionCode <= 0 ||
    typeof record.sha256 !== "string" ||
    record.sha256.length !== 64
  ) {
    return null;
  }
  const goodput =
    typeof record.goodputMbps === "number" && Number.isFinite(record.goodputMbps)
      ? record.goodputMbps
      : undefined;
  return {
    versionCode: record.versionCode,
    versionName: typeof record.versionName === "string" ? record.versionName : "",
    sha256: record.sha256,
    sizeBytes: typeof record.sizeBytes === "number" ? record.sizeBytes : 0,
    originHost: typeof record.originHost === "string" ? record.originHost : "",
    transport: parseTransport(record.transport),
    downloadedAtMs: typeof record.downloadedAtMs === "number" ? record.downloadedAtMs : 0,
    ...(goodput !== undefined ? { goodputMbps: goodput } : {}),
  };
}

export function getAndroidSelfUpdateConfig(): AndroidSelfUpdateConfig {
  if (!nativeUpdater) return DISABLED_CONFIG;
  try {
    const raw = nativeUpdater.getSelfUpdateConfig();
    const parsed = JSON.parse(raw) as Partial<AndroidSelfUpdateConfig>;
    const allowedHosts = Array.isArray(parsed.allowedHosts)
      ? parsed.allowedHosts.filter((entry): entry is string => typeof entry === "string")
      : [];
    return {
      enabled: parsed.enabled === true && allowedHosts.length > 0,
      allowedHosts,
      packageName: typeof parsed.packageName === "string" ? parsed.packageName : "",
      installedVersionCode:
        typeof parsed.installedVersionCode === "number" ? parsed.installedVersionCode : 0,
      installedVersionName:
        typeof parsed.installedVersionName === "string" ? parsed.installedVersionName : "",
      canRequestPackageInstalls: parsed.canRequestPackageInstalls === true,
    };
  } catch {
    return DISABLED_CONFIG;
  }
}

export async function getCachedAndroidSelfUpdate(): Promise<CachedAndroidSelfUpdate | null> {
  if (!nativeUpdater) return null;
  try {
    const raw = await nativeUpdater.getCachedUpdate();
    if (!raw) return null;
    return parseCachedUpdate(JSON.parse(raw));
  } catch {
    return null;
  }
}

export function openAndroidInstallPermissionSettings(): boolean {
  if (!nativeUpdater) return false;
  try {
    return nativeUpdater.openInstallPermissionSettings();
  } catch {
    return false;
  }
}

export function subscribeAndroidSelfUpdateProgress(
  listener: (event: AndroidSelfUpdateProgressEvent) => void,
): () => void {
  const sub = nativeUpdater?.addListener?.("onSelfUpdateProgress", listener);
  return () => {
    sub?.remove();
  };
}

async function resolveUpdateTransportBaseUrl(originHost: string): Promise<{
  readonly baseUrl: string;
  readonly viaQuic: boolean;
}> {
  return resolveUpdateTransportBaseUrlWithDeps(originHost, {
    getExistingQuicLocalBaseUrl: (host) => nativeUpdater?.getQuicLocalBaseUrl(host),
    isQuicAvailable: isMobileQuicAvailable,
    ensureQuicTunnel: ensureMobileQuicTunnel,
    readPersistedPinsJson: () => SecureStore.getItemAsync(QUIC_CERT_PINS_STORAGE_KEY),
    fetchFn: fetch,
  });
}

export interface CheckedAndroidUpdate {
  readonly originHost: string;
  readonly manifest: AndroidServerApkManifest;
  readonly transport: AndroidSelfUpdateTransport;
  readonly downloadUrl: string;
  readonly baseUrl?: string;
  readonly viaQuic: boolean;
  readonly isNewer: boolean;
  readonly ensureTunnelStartMs?: number;
  readonly ensureTunnelDoneMs?: number;
}

let activeProfileFlushPromise: Promise<void> | null = null;

function nativeProfileStorageDeps() {
  return {
    fetchFn: fetch,
    savePendingProfile: (transferId: string, payloadJson: string) =>
      nativeUpdater?.savePendingProfile?.(transferId, payloadJson) ?? false,
    listPendingProfiles: (): ReadonlyArray<PendingAndroidUpdateProfileEntry> => {
      const raw = nativeUpdater?.listPendingProfiles?.();
      if (!raw) return [];
      try {
        const parsed = JSON.parse(raw) as unknown;
        if (!Array.isArray(parsed)) return [];
        return parsed.filter(
          (entry): entry is PendingAndroidUpdateProfileEntry =>
            typeof entry === "object" &&
            entry !== null &&
            typeof (entry as { readonly transferId?: unknown }).transferId === "string" &&
            typeof (entry as { readonly payloadJson?: unknown }).payloadJson === "string",
        );
      } catch {
        return [];
      }
    },
    deletePendingProfile: (transferId: string) =>
      nativeUpdater?.deletePendingProfile?.(transferId) ?? false,
  };
}

export function flushPendingAndroidUpdateProfiles(
  originHost?: string,
  preferredBaseUrl?: string,
): Promise<void> {
  if (!nativeUpdater) return Promise.resolve();
  if (activeProfileFlushPromise !== null) return activeProfileFlushPromise;
  const promise = flushPendingAndroidUpdateProfilesWithDeps({
    ...(originHost ? { originHost } : {}),
    ...(preferredBaseUrl ? { preferredBaseUrl } : {}),
    deps: nativeProfileStorageDeps(),
  })
    .then(() => undefined)
    .catch(() => undefined)
    .finally(() => {
      if (activeProfileFlushPromise === promise) {
        activeProfileFlushPromise = null;
      }
    });
  activeProfileFlushPromise = promise;
  return promise;
}

export async function checkAndroidSelfUpdate(
  originHost?: string,
): Promise<CheckedAndroidUpdate | null> {
  const config = getAndroidSelfUpdateConfig();
  if (!config.enabled || config.allowedHosts.length === 0) return null;

  const targetHost = (originHost ?? config.allowedHosts[0] ?? "").trim().toLowerCase();
  if (!targetHost || !config.allowedHosts.includes(targetHost)) {
    throw new Error(`Host "${targetHost}" is not in the compile-time self-update allowlist.`);
  }

  const ensureStart = Date.now();
  const { baseUrl, viaQuic } = await resolveUpdateTransportBaseUrl(targetHost);
  const ensureDurationMs = Math.max(0, Date.now() - ensureStart);
  void flushPendingAndroidUpdateProfiles(targetHost, baseUrl);

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 8_000);
  const res = await fetch(`${baseUrl}/api/mobile/android/update`, {
    headers: { Accept: "application/json" },
    signal: controller.signal,
  }).finally(() => clearTimeout(timer));

  if (res.status === 404) return null;
  if (!res.ok) {
    throw new Error(`Update check failed with HTTP ${res.status}.`);
  }

  const manifest = (await res.json()) as AndroidServerApkManifest;
  if (
    !manifest.available ||
    typeof manifest.versionCode !== "number" ||
    typeof manifest.sha256 !== "string"
  ) {
    return null;
  }

  const downloadPath =
    manifest.downloadPath === "/android.apk" ? "/android.apk" : "/api/mobile/android/apk";
  return {
    originHost: targetHost,
    manifest,
    transport: viaQuic ? (manifest.quinnBulk ? "quic-bulk" : "quic") : "https",
    downloadUrl: `${baseUrl}${downloadPath}`,
    baseUrl,
    viaQuic,
    isNewer: manifest.versionCode > config.installedVersionCode,
    ensureTunnelStartMs: 0,
    ensureTunnelDoneMs: ensureDurationMs,
  };
}

export async function downloadAndroidSelfUpdate(
  checked: CheckedAndroidUpdate,
): Promise<AndroidSelfUpdateDownloadResult> {
  if (!nativeUpdater) {
    throw new Error("Android self-updater native module is unavailable.");
  }
  const config = getAndroidSelfUpdateConfig();
  const updater = nativeUpdater;
  return runProfiledAndroidDownloadWithDeps({
    originHost: checked.originHost,
    downloadUrl: checked.downloadUrl,
    baseUrl: checked.baseUrl ?? deriveUploadBaseUrl(checked.downloadUrl, checked.originHost),
    transport: checked.transport,
    expectedSha256: checked.manifest.sha256,
    expectedVersionCode: checked.manifest.versionCode,
    expectedVersionName: checked.manifest.versionName,
    expectedSizeBytes: checked.manifest.sizeBytes,
    viaQuic: checked.viaQuic,
    ...(checked.ensureTunnelStartMs !== undefined
      ? { ensureTunnelStartMs: checked.ensureTunnelStartMs }
      : {}),
    ...(checked.ensureTunnelDoneMs !== undefined
      ? { ensureTunnelDoneMs: checked.ensureTunnelDoneMs }
      : {}),
    fromVersionCode: config.installedVersionCode,
    fromVersionName: config.installedVersionName,
    executeNative: (requestJson) => updater.downloadApk(requestJson),
    takeNativeProfile: (transferId) => updater.takeTransferProfile?.(transferId) ?? null,
    shouldSkipProfileUpload: (parsed) => parsed.status === "already_cached",
    parseSuccess: (parsed) => {
      const meta = parseCachedUpdate(parsed);
      if (!meta) {
        throw new Error("Invalid native self-update download response.");
      }
      return {
        ...meta,
        status: parsed.status === "already_cached" ? "already_cached" : "downloaded",
        bytesDownloaded:
          typeof parsed.bytesDownloaded === "number" ? parsed.bytesDownloaded : meta.sizeBytes,
      };
    },
    scheduleProfileUpload: ({ originHost, baseUrl, profile }) => {
      void uploadOrQueueAndroidUpdateProfileWithDeps({
        originHost,
        baseUrl,
        profile,
        deps: nativeProfileStorageDeps(),
      });
    },
  });
}

export async function installCachedAndroidSelfUpdate(
  expectedSha256?: string | null,
): Promise<AndroidSelfUpdateInstallResult> {
  if (!nativeUpdater) {
    throw new Error("Android self-updater native module is unavailable.");
  }
  const raw = await nativeUpdater.installCachedApk(expectedSha256 ?? null);
  return JSON.parse(raw) as AndroidSelfUpdateInstallResult;
}

export async function downloadAndInstallAndroidSelfUpdate(
  checked: CheckedAndroidUpdate,
): Promise<AndroidSelfUpdateInstallResult> {
  if (!nativeUpdater) {
    throw new Error("Android self-updater native module is unavailable.");
  }
  const config = getAndroidSelfUpdateConfig();
  const updater = nativeUpdater;
  return runProfiledAndroidDownloadWithDeps({
    originHost: checked.originHost,
    downloadUrl: checked.downloadUrl,
    baseUrl: checked.baseUrl ?? deriveUploadBaseUrl(checked.downloadUrl, checked.originHost),
    transport: checked.transport,
    expectedSha256: checked.manifest.sha256,
    expectedVersionCode: checked.manifest.versionCode,
    expectedVersionName: checked.manifest.versionName,
    expectedSizeBytes: checked.manifest.sizeBytes,
    viaQuic: checked.viaQuic,
    ...(checked.ensureTunnelStartMs !== undefined
      ? { ensureTunnelStartMs: checked.ensureTunnelStartMs }
      : {}),
    ...(checked.ensureTunnelDoneMs !== undefined
      ? { ensureTunnelDoneMs: checked.ensureTunnelDoneMs }
      : {}),
    fromVersionCode: config.installedVersionCode,
    fromVersionName: config.installedVersionName,
    executeNative: (requestJson) => updater.downloadAndInstallApk(requestJson),
    takeNativeProfile: (transferId) => updater.takeTransferProfile?.(transferId) ?? null,
    parseSuccess: (parsed) => parsed as unknown as AndroidSelfUpdateInstallResult,
    scheduleProfileUpload: ({ originHost, baseUrl, profile }) => {
      void uploadOrQueueAndroidUpdateProfileWithDeps({
        originHost,
        baseUrl,
        profile,
        deps: nativeProfileStorageDeps(),
      });
    },
  });
}
