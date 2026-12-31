import {
  ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
  type AndroidUpdateSideProfile,
  T3_UPDATE_TRANSFER_ID_HEADER,
} from "@t3tools/contracts/androidUpdateProfile";

export const ANDROID_UPDATE_PROFILE_UPLOAD_PATH = "/api/mobile/android/update-profile" as const;
export const ANDROID_UPDATE_PROFILE_UPLOAD_TIMEOUT_MS = 10_000;
export const ANDROID_UPDATE_MAX_PENDING_PROFILES = 5;

export interface PendingAndroidUpdateProfileRecord {
  readonly transferId: string;
  readonly originHost: string;
  readonly baseUrl: string;
  readonly queuedAtMs: number;
  readonly profile: AndroidUpdateSideProfile;
}

export interface PendingAndroidUpdateProfileEntry {
  readonly transferId: string;
  readonly payloadJson: string;
}

export interface AndroidUpdateProfileStorageDeps {
  readonly savePendingProfile: (transferId: string, payloadJson: string) => boolean;
  readonly listPendingProfiles: () => ReadonlyArray<PendingAndroidUpdateProfileEntry>;
  readonly deletePendingProfile: (transferId: string) => boolean;
}

export interface AndroidUpdateProfileUploadDeps extends AndroidUpdateProfileStorageDeps {
  readonly fetchFn: typeof fetch;
  readonly timeoutMs?: number;
}

function randomHexBytes(length: number): Uint8Array {
  const bytes = new Uint8Array(length);
  const cryptoObj = globalThis.crypto;
  if (cryptoObj && typeof cryptoObj.getRandomValues === "function") {
    cryptoObj.getRandomValues(bytes);
    return bytes;
  }
  for (let i = 0; i < length; i += 1) {
    bytes[i] = Math.floor(Math.random() * 256);
  }
  return bytes;
}

export function generateAndroidUpdateTransferId(): string {
  const bytes = randomHexBytes(16);
  // RFC 4122 version 4 UUID bits.
  bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x40;
  bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

export function deriveUploadBaseUrl(downloadUrl: string, originHost: string): string {
  const parsed = URL.parse(downloadUrl);
  if (parsed && (parsed.protocol === "http:" || parsed.protocol === "https:")) {
    return parsed.origin.replace(/\/+$/, "");
  }
  return `https://${originHost.trim().toLowerCase().replace(/\.+$/, "")}`;
}

export function buildFallbackClientErrorProfile(input: {
  readonly transferId: string;
  readonly startedAtMs: number;
  readonly finishedAtMs: number;
  readonly transport: "quic-bulk" | "quic" | "https";
  readonly path: string;
  readonly expectedBytes: number;
  readonly originHost: string;
  readonly toVersionCode: number;
  readonly toVersionName: string;
  readonly targetSha256: string;
  readonly fromVersionCode?: number;
  readonly fromVersionName?: string;
  readonly ensureTunnelStartMs?: number;
  readonly ensureTunnelDoneMs?: number;
  readonly error: string;
}): AndroidUpdateSideProfile {
  const durationMs = Math.max(0, input.finishedAtMs - input.startedAtMs);
  return {
    schemaVersion: ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
    transferId: input.transferId,
    role: "client",
    startedAtMs: input.startedAtMs,
    finishedAtMs: input.finishedAtMs,
    durationMs,
    status: "failed",
    error: input.error.slice(0, 1_000),
    transport: input.transport,
    path: input.path,
    ...(input.expectedBytes > 0 ? { expectedBytes: input.expectedBytes } : {}),
    transferredBytes: 0,
    avgGoodputMbps: 0,
    peakSampleMbps: 0,
    stallCount250ms: 0,
    stallCount1000ms: 0,
    maxStallMs: 0,
    totalStalledMs: 0,
    milestones: {
      ...(input.ensureTunnelStartMs !== undefined
        ? { ensureTunnelStartMs: input.ensureTunnelStartMs }
        : {}),
      ...(input.ensureTunnelDoneMs !== undefined
        ? { ensureTunnelDoneMs: input.ensureTunnelDoneMs }
        : {}),
    },
    device: {
      ...(input.fromVersionCode !== undefined ? { fromVersionCode: input.fromVersionCode } : {}),
      ...(input.fromVersionName !== undefined ? { fromVersionName: input.fromVersionName } : {}),
      ...(input.toVersionCode > 0 ? { toVersionCode: input.toVersionCode } : {}),
      ...(input.toVersionName ? { toVersionName: input.toVersionName } : {}),
      ...(input.targetSha256 ? { targetSha256: input.targetSha256 } : {}),
      originHost: input.originHost,
    },
    samples: [],
    stalls: [],
    events: [
      {
        atMs: durationMs,
        kind: "download_error",
        detail: input.error.slice(0, 400),
      },
    ],
  };
}

function candidateUploadBaseUrls(
  originHost: string,
  primaryBaseUrl: string | undefined,
  secondaryBaseUrl?: string,
): ReadonlyArray<string> {
  const urls: Array<string> = [];
  const add = (raw: string | undefined) => {
    if (!raw) return;
    const normalized = raw.trim().replace(/\/+$/, "");
    if (!normalized) return;
    if (!urls.includes(normalized)) {
      urls.push(normalized);
    }
  };
  add(primaryBaseUrl);
  add(secondaryBaseUrl);
  const host = originHost.trim().toLowerCase().replace(/\.+$/, "");
  if (host) {
    add(`https://${host}`);
  }
  return urls;
}

type PostOutcome = "uploaded" | "permanent_reject" | "retryable_error";

async function postProfileOnce(
  baseUrl: string,
  profile: AndroidUpdateSideProfile,
  fetchFn: typeof fetch,
  timeoutMs: number,
): Promise<PostOutcome> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetchFn(`${baseUrl}${ANDROID_UPDATE_PROFILE_UPLOAD_PATH}`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json",
        [T3_UPDATE_TRANSFER_ID_HEADER]: profile.transferId,
      },
      body: JSON.stringify(profile),
      signal: controller.signal,
    });
    if (res.ok) return "uploaded";
    if (res.status === 400 || res.status === 413) return "permanent_reject";
    return "retryable_error";
  } catch {
    return "retryable_error";
  } finally {
    clearTimeout(timer);
  }
}

export async function uploadOrQueueAndroidUpdateProfileWithDeps(input: {
  readonly originHost: string;
  readonly baseUrl: string;
  readonly profile: AndroidUpdateSideProfile;
  readonly deps: AndroidUpdateProfileUploadDeps;
}): Promise<{ readonly uploaded: boolean; readonly queued: boolean }> {
  const { originHost, baseUrl, profile, deps } = input;
  const timeoutMs = deps.timeoutMs ?? ANDROID_UPDATE_PROFILE_UPLOAD_TIMEOUT_MS;
  const candidates = candidateUploadBaseUrls(originHost, baseUrl);

  for (const candidate of candidates) {
    const outcome = await postProfileOnce(candidate, profile, deps.fetchFn, timeoutMs);
    if (outcome === "uploaded") {
      try {
        deps.deletePendingProfile(profile.transferId);
      } catch {
        // Ignore cleanup errors.
      }
      return { uploaded: true, queued: false };
    }
    if (outcome === "permanent_reject") {
      try {
        deps.deletePendingProfile(profile.transferId);
      } catch {
        // Ignore cleanup errors.
      }
      return { uploaded: false, queued: false };
    }
  }

  try {
    const record: PendingAndroidUpdateProfileRecord = {
      transferId: profile.transferId,
      originHost,
      baseUrl,
      queuedAtMs: Date.now(),
      profile,
    };
    const queued = deps.savePendingProfile(profile.transferId, JSON.stringify(record));
    return { uploaded: false, queued };
  } catch {
    return { uploaded: false, queued: false };
  }
}

export async function flushPendingAndroidUpdateProfilesWithDeps(input: {
  readonly originHost?: string;
  readonly preferredBaseUrl?: string;
  readonly deps: AndroidUpdateProfileUploadDeps;
}): Promise<{ readonly flushedCount: number; readonly remainingCount: number }> {
  const { originHost, preferredBaseUrl, deps } = input;
  const normalizedTargetHost = originHost?.trim().toLowerCase().replace(/\.+$/, "");
  const timeoutMs = deps.timeoutMs ?? ANDROID_UPDATE_PROFILE_UPLOAD_TIMEOUT_MS;

  let entries: ReadonlyArray<PendingAndroidUpdateProfileEntry>;
  try {
    entries = deps.listPendingProfiles();
  } catch {
    return { flushedCount: 0, remainingCount: 0 };
  }

  let flushedCount = 0;
  let remainingCount = 0;

  for (const entry of entries.slice(0, ANDROID_UPDATE_MAX_PENDING_PROFILES)) {
    let parsed: PendingAndroidUpdateProfileRecord | null = null;
    try {
      const raw = JSON.parse(entry.payloadJson) as Partial<PendingAndroidUpdateProfileRecord>;
      if (
        raw &&
        typeof raw.originHost === "string" &&
        typeof raw.baseUrl === "string" &&
        typeof raw.profile === "object" &&
        raw.profile !== null &&
        typeof raw.profile.transferId === "string"
      ) {
        parsed = raw as PendingAndroidUpdateProfileRecord;
      }
    } catch {
      parsed = null;
    }

    if (parsed === null) {
      try {
        deps.deletePendingProfile(entry.transferId);
      } catch {
        // Ignore corrupt entry removal errors.
      }
      continue;
    }

    const entryHost = parsed.originHost.trim().toLowerCase().replace(/\.+$/, "");
    if (normalizedTargetHost && entryHost && entryHost !== normalizedTargetHost) {
      remainingCount += 1;
      continue;
    }

    const candidates = candidateUploadBaseUrls(
      parsed.originHost,
      preferredBaseUrl,
      parsed.baseUrl.startsWith("https://") ? parsed.baseUrl : undefined,
    );
    let settled = false;
    for (const candidate of candidates) {
      const outcome = await postProfileOnce(candidate, parsed.profile, deps.fetchFn, timeoutMs);
      if (outcome === "uploaded") {
        try {
          deps.deletePendingProfile(entry.transferId);
        } catch {
          // Ignore delete errors.
        }
        flushedCount += 1;
        settled = true;
        break;
      }
      if (outcome === "permanent_reject") {
        try {
          deps.deletePendingProfile(entry.transferId);
        } catch {
          // Ignore delete errors.
        }
        settled = true;
        break;
      }
    }
    if (!settled) {
      remainingCount += 1;
    }
  }

  return { flushedCount, remainingCount };
}

export interface ProfiledDownloadExecutionInput<TResult> {
  readonly originHost: string;
  readonly downloadUrl: string;
  readonly baseUrl?: string;
  readonly transport: "quic-bulk" | "quic" | "https";
  readonly expectedSha256: string;
  readonly expectedVersionCode: number;
  readonly expectedVersionName: string;
  readonly expectedSizeBytes: number;
  readonly viaQuic: boolean;
  readonly ensureTunnelStartMs?: number;
  readonly ensureTunnelDoneMs?: number;
  readonly fromVersionCode?: number;
  readonly fromVersionName?: string;
  readonly generateTransferId?: () => string;
  readonly executeNative: (requestJson: string) => Promise<string>;
  readonly takeNativeProfile?: (transferId: string) => string | null | undefined;
  readonly parseSuccess: (parsed: Record<string, unknown>) => TResult;
  readonly shouldSkipProfileUpload?: (parsed: Record<string, unknown>) => boolean;
  readonly scheduleProfileUpload: (input: {
    readonly originHost: string;
    readonly baseUrl: string;
    readonly profile: AndroidUpdateSideProfile;
  }) => void;
}

function parseProfileObject(raw: unknown): AndroidUpdateSideProfile | null {
  if (typeof raw === "string") {
    try {
      return parseProfileObject(JSON.parse(raw));
    } catch {
      return null;
    }
  }
  if (typeof raw !== "object" || raw === null) return null;
  const candidate = raw as Partial<AndroidUpdateSideProfile>;
  if (
    candidate.schemaVersion !== ANDROID_UPDATE_PROFILE_SCHEMA_VERSION ||
    typeof candidate.transferId !== "string" ||
    candidate.role !== "client"
  ) {
    return null;
  }
  return candidate as AndroidUpdateSideProfile;
}

export async function runProfiledAndroidDownloadWithDeps<TResult>(
  input: ProfiledDownloadExecutionInput<TResult>,
): Promise<TResult> {
  const transferId = (input.generateTransferId ?? generateAndroidUpdateTransferId)();
  const startedAtMs = Date.now();
  const uploadBaseUrl = input.baseUrl ?? deriveUploadBaseUrl(input.downloadUrl, input.originHost);
  const path = URL.parse(input.downloadUrl)?.pathname ?? "/api/mobile/android/apk";

  const requestPayload = JSON.stringify({
    originHost: input.originHost,
    downloadUrl: input.downloadUrl,
    expectedSha256: input.expectedSha256,
    expectedVersionCode: input.expectedVersionCode,
    expectedVersionName: input.expectedVersionName,
    expectedSizeBytes: input.expectedSizeBytes,
    viaQuic: input.viaQuic,
    transferId,
    ...(input.ensureTunnelStartMs !== undefined
      ? { ensureTunnelStartMs: input.ensureTunnelStartMs }
      : {}),
    ...(input.ensureTunnelDoneMs !== undefined
      ? { ensureTunnelDoneMs: input.ensureTunnelDoneMs }
      : {}),
  });

  try {
    const raw = await input.executeNative(requestPayload);
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const result = input.parseSuccess(parsed);

    if (!input.shouldSkipProfileUpload?.(parsed)) {
      const profile =
        parseProfileObject(parsed.profile) ??
        parseProfileObject(input.takeNativeProfile?.(transferId));
      if (profile !== null) {
        try {
          input.scheduleProfileUpload({
            originHost: input.originHost,
            baseUrl: uploadBaseUrl,
            profile,
          });
        } catch {
          // Never fail download completion on background telemetry upload.
        }
      }
    }
    return result;
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    const nativeProfile = parseProfileObject(input.takeNativeProfile?.(transferId));
    const profile =
      nativeProfile ??
      buildFallbackClientErrorProfile({
        transferId,
        startedAtMs,
        finishedAtMs: Date.now(),
        transport: input.transport,
        path,
        expectedBytes: input.expectedSizeBytes,
        originHost: input.originHost,
        toVersionCode: input.expectedVersionCode,
        toVersionName: input.expectedVersionName,
        targetSha256: input.expectedSha256,
        ...(input.fromVersionCode !== undefined ? { fromVersionCode: input.fromVersionCode } : {}),
        ...(input.fromVersionName !== undefined ? { fromVersionName: input.fromVersionName } : {}),
        ...(input.ensureTunnelStartMs !== undefined
          ? { ensureTunnelStartMs: input.ensureTunnelStartMs }
          : {}),
        ...(input.ensureTunnelDoneMs !== undefined
          ? { ensureTunnelDoneMs: input.ensureTunnelDoneMs }
          : {}),
        error: message,
      });
    try {
      input.scheduleProfileUpload({
        originHost: input.originHost,
        baseUrl: uploadBaseUrl,
        profile,
      });
    } catch {
      // Never mask original download error.
    }
    throw error;
  }
}
