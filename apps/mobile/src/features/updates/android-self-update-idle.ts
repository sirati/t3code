import type {
  AndroidServerApkManifest,
  CachedAndroidSelfUpdate,
} from "../../native/androidSelfUpdate";

export type AndroidUpdateIdleReason =
  | "idle"
  | "backgrounded"
  | "disconnected"
  | "connecting"
  | "syncing"
  | "loading_thread"
  | "uploading"
  | "quic_reconnecting"
  | "bulk_transfer_active"
  | "link_busy"
  | "high_loss";

export interface AndroidUpdateCapacitySnapshot {
  readonly appState: string;
  readonly connectedEnvironmentCount: number;
  readonly connectingEnvironmentCount: number;
  readonly syncingEnvironmentCount: number;
  readonly steadyShellsHolding: boolean;
  readonly loadingThreadCount: number;
  readonly activeUploadCount: number;
  readonly quicTunnel: {
    readonly connected: boolean;
    readonly bulkActiveTransfers: number;
    readonly recentTotalBytesPerSec: number;
    readonly lossPct: number;
  } | null;
}

export interface AndroidUpdateIdleDecision {
  readonly canDownload: boolean;
  readonly reason: AndroidUpdateIdleReason;
}

/** Max recent QUIC throughput (up + down) considered idle enough for background APK download. */
export const ANDROID_UPDATE_IDLE_MAX_BYTES_PER_SEC = 256 * 1024;
/** Max packet loss percentage considered healthy enough for opportunistic background pre-download. */
export const ANDROID_UPDATE_IDLE_MAX_LOSS_PCT = 25;
/** Continuous quiet dwell required before starting a background APK pre-download. */
export const ANDROID_UPDATE_IDLE_DWELL_MS = 4_000;

export function evaluateAndroidUpdateIdleCapacity(
  snapshot: AndroidUpdateCapacitySnapshot,
): AndroidUpdateIdleDecision {
  if (snapshot.appState !== "active") {
    return { canDownload: false, reason: "backgrounded" };
  }
  if (snapshot.connectedEnvironmentCount <= 0) {
    return { canDownload: false, reason: "disconnected" };
  }
  if (snapshot.connectingEnvironmentCount > 0) {
    return { canDownload: false, reason: "connecting" };
  }
  if (snapshot.syncingEnvironmentCount > 0 || snapshot.steadyShellsHolding) {
    return { canDownload: false, reason: "syncing" };
  }
  if (snapshot.loadingThreadCount > 0) {
    return { canDownload: false, reason: "loading_thread" };
  }
  if (snapshot.activeUploadCount > 0) {
    return { canDownload: false, reason: "uploading" };
  }
  if (snapshot.quicTunnel !== null) {
    if (!snapshot.quicTunnel.connected) {
      return { canDownload: false, reason: "quic_reconnecting" };
    }
    if (snapshot.quicTunnel.bulkActiveTransfers > 0) {
      return { canDownload: false, reason: "bulk_transfer_active" };
    }
    if (snapshot.quicTunnel.recentTotalBytesPerSec >= ANDROID_UPDATE_IDLE_MAX_BYTES_PER_SEC) {
      return { canDownload: false, reason: "link_busy" };
    }
    if (snapshot.quicTunnel.lossPct >= ANDROID_UPDATE_IDLE_MAX_LOSS_PCT) {
      return { canDownload: false, reason: "high_loss" };
    }
  }
  return { canDownload: true, reason: "idle" };
}

export interface IdleDwellTracker {
  sample(decision: AndroidUpdateIdleDecision, nowMs: number): boolean;
  reset(): void;
}

export function createIdleDwellTracker(
  dwellMs: number = ANDROID_UPDATE_IDLE_DWELL_MS,
): IdleDwellTracker {
  let idleSinceMs: number | null = null;
  return {
    sample(decision, nowMs) {
      if (!decision.canDownload) {
        idleSinceMs = null;
        return false;
      }
      if (idleSinceMs === null) {
        idleSinceMs = nowMs;
      }
      return nowMs - idleSinceMs >= dwellMs;
    },
    reset() {
      idleSinceMs = null;
    },
  };
}

/**
 * True when an already-verified cached APK on disk satisfies the server manifest
 * (same SHA-256 or strictly newer versionCode), so no re-download is needed.
 */
export function doesCachedUpdateSatisfyManifest(
  cached: Pick<CachedAndroidSelfUpdate, "sha256" | "versionCode"> | null,
  manifest: Pick<AndroidServerApkManifest, "sha256" | "versionCode">,
): boolean {
  if (cached === null) return false;
  return (
    cached.sha256.toLowerCase() === manifest.sha256.toLowerCase() ||
    cached.versionCode > manifest.versionCode
  );
}

/**
 * True when the coordinator should auto-prompt the user to install a ready downloaded APK.
 */
export function shouldAutoPromptForCachedUpdate(input: {
  readonly cached: Pick<CachedAndroidSelfUpdate, "sha256" | "versionCode"> | null;
  readonly installedVersionCode: number;
  readonly promptedSha256: string | null;
  readonly appActive: boolean;
}): boolean {
  if (!input.appActive || input.cached === null) return false;
  if (input.cached.versionCode <= input.installedVersionCode) return false;
  return input.promptedSha256 !== input.cached.sha256;
}
