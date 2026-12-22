import { requireOptionalNativeModule } from "expo";
import { Platform } from "react-native";

import { ensureMobileQuicTunnel, isMobileQuicAvailable } from "./quicTunnel";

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

export interface AndroidSelfUpdateInstallResult {
  readonly status: "installer_launched" | "needs_permission";
  readonly transport: AndroidSelfUpdateTransport;
  readonly bytesDownloaded: number;
  readonly sha256: string;
  readonly versionCode: number;
  readonly goodputMbps?: number;
}

interface NativeT3AndroidSelfUpdateModule {
  getSelfUpdateConfig(): string;
  getQuicLocalBaseUrl(host: string): string | null;
  openInstallPermissionSettings(): boolean;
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
  const existingLocal = nativeUpdater?.getQuicLocalBaseUrl(originHost);
  if (existingLocal) {
    return { baseUrl: existingLocal.replace(/\/+$/, ""), viaQuic: true };
  }

  if (isMobileQuicAvailable()) {
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 3_000);
      const res = await fetch(`https://${originHost}/.well-known/t3/environment`, {
        signal: controller.signal,
      }).finally(() => clearTimeout(timer));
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
          const tunnel = await ensureMobileQuicTunnel({
            remoteHost: originHost,
            quicPort: quic.port,
            fingerprintSha256: quic.fingerprintSha256,
            alpn: quic.alpn,
            redundancyMode: "auto",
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

export interface CheckedAndroidUpdate {
  readonly originHost: string;
  readonly manifest: AndroidServerApkManifest;
  readonly transport: AndroidSelfUpdateTransport;
  readonly downloadUrl: string;
  readonly viaQuic: boolean;
  readonly isNewer: boolean;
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

  const { baseUrl, viaQuic } = await resolveUpdateTransportBaseUrl(targetHost);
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
    viaQuic,
    isNewer: manifest.versionCode > config.installedVersionCode,
  };
}

export async function downloadAndInstallAndroidSelfUpdate(
  checked: CheckedAndroidUpdate,
): Promise<AndroidSelfUpdateInstallResult> {
  if (!nativeUpdater) {
    throw new Error("Android self-updater native module is unavailable.");
  }
  const raw = await nativeUpdater.downloadAndInstallApk(
    JSON.stringify({
      originHost: checked.originHost,
      downloadUrl: checked.downloadUrl,
      expectedSha256: checked.manifest.sha256,
      expectedVersionCode: checked.manifest.versionCode,
      expectedSizeBytes: checked.manifest.sizeBytes,
      viaQuic: checked.viaQuic,
    }),
  );
  return JSON.parse(raw) as AndroidSelfUpdateInstallResult;
}
