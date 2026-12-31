import {
  ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
  type AndroidUpdateSideProfile,
  isValidAndroidUpdateTransferId,
  T3_UPDATE_TRANSFER_ID_HEADER,
} from "@t3tools/contracts/androidUpdateProfile";
import { describe, expect, it } from "@effect/vitest";

import {
  type PendingAndroidUpdateProfileEntry,
  flushPendingAndroidUpdateProfilesWithDeps,
  generateAndroidUpdateTransferId,
  runProfiledAndroidDownloadWithDeps,
  uploadOrQueueAndroidUpdateProfileWithDeps,
} from "./androidSelfUpdateProfile";
import { resolveUpdateTransportBaseUrlWithDeps } from "./androidSelfUpdateTransport";

const FP = "c".repeat(64);
const SHA = "a".repeat(64);

function createMemoryPendingStore() {
  const map = new Map<string, string>();
  return {
    map,
    savePendingProfile: (transferId: string, payloadJson: string) => {
      map.set(transferId, payloadJson);
      return true;
    },
    listPendingProfiles: (): ReadonlyArray<PendingAndroidUpdateProfileEntry> =>
      Array.from(map.entries()).map(([transferId, payloadJson]) => ({
        transferId,
        payloadJson,
      })),
    deletePendingProfile: (transferId: string) => map.delete(transferId),
  };
}

function makeClientProfile(
  transferId: string,
  status: "completed" | "failed" = "completed",
): AndroidUpdateSideProfile {
  return {
    schemaVersion: ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
    transferId,
    role: "client",
    startedAtMs: 1_700_000_000_000,
    finishedAtMs: 1_700_000_002_500,
    durationMs: 2_500,
    status,
    error: status === "failed" ? "stream reset" : null,
    transport: "quic-bulk",
    path: "/api/mobile/android/apk",
    expectedBytes: 120_000_000,
    transferredBytes: status === "completed" ? 120_000_000 : 12_000_000,
    avgGoodputMbps: status === "completed" ? 384 : 38.4,
    peakSampleMbps: 420,
    stallCount250ms: 1,
    stallCount1000ms: 0,
    maxStallMs: 320,
    totalStalledMs: 320,
    samples: [],
    stalls: [],
    events: [],
  };
}

describe("androidSelfUpdate QUIC-first transport resolution", () => {
  it("dials persisted QUIC pin over UDP without touching dead TCP when no tunnel is open yet", async () => {
    const fetchCalls: Array<string> = [];
    const ensureCalls: Array<{
      readonly remoteHost: string;
      readonly quicPort: number;
      readonly fingerprintSha256: string;
    }> = [];

    const resolved = await resolveUpdateTransportBaseUrlWithDeps("papa.example.ts.net", {
      getExistingQuicLocalBaseUrl: () => null,
      isQuicAvailable: () => true,
      readPersistedPinsJson: async () =>
        JSON.stringify({
          "https://papa.example.ts.net/": {
            port: 3773,
            fingerprintSha256: FP,
            alpn: "t3-quic/2",
            adaptiveRedundancy: true,
          },
        }),
      ensureQuicTunnel: async (input) => {
        ensureCalls.push({
          remoteHost: input.remoteHost,
          quicPort: input.quicPort,
          fingerprintSha256: input.fingerprintSha256,
        });
        return {
          localHttpBaseUrl: "http://127.0.0.1:42345/",
          localWsBaseUrl: "ws://127.0.0.1:42345/",
        };
      },
      fetchFn: (async (url) => {
        fetchCalls.push(String(url));
        throw new Error("ECONNREFUSED: TCP is dead");
      }) as typeof fetch,
    });

    expect(resolved).toEqual({
      baseUrl: "http://127.0.0.1:42345",
      viaQuic: true,
    });
    expect(ensureCalls).toEqual([
      {
        remoteHost: "papa.example.ts.net",
        quicPort: 3773,
        fingerprintSha256: FP,
      },
    ]);
    expect(fetchCalls).toEqual([]);
  });

  it("reuses an already-open QUIC tunnel immediately with zero TCP calls", async () => {
    const fetchCalls: Array<string> = [];
    const resolved = await resolveUpdateTransportBaseUrlWithDeps("papa.example.ts.net", {
      getExistingQuicLocalBaseUrl: () => "http://127.0.0.1:42999/",
      isQuicAvailable: () => true,
      ensureQuicTunnel: async () => null,
      readPersistedPinsJson: async () => null,
      fetchFn: (async (url) => {
        fetchCalls.push(String(url));
        throw new Error("TCP dead");
      }) as typeof fetch,
    });

    expect(resolved).toEqual({
      baseUrl: "http://127.0.0.1:42999",
      viaQuic: true,
    });
    expect(fetchCalls).toEqual([]);
  });
});

describe("androidSelfUpdate transfer profiling & reliable upload", () => {
  it("generates valid transferIds, passes them to native download, and uploads profiles on success without breaking completion", async () => {
    const generated = generateAndroidUpdateTransferId();
    expect(isValidAndroidUpdateTransferId(generated)).toBe(true);

    let capturedReqJson = "";
    const uploaded: Array<{
      readonly originHost: string;
      readonly baseUrl: string;
      readonly profile: AndroidUpdateSideProfile;
    }> = [];

    const result = await runProfiledAndroidDownloadWithDeps({
      originHost: "papa.example.ts.net",
      downloadUrl: "http://127.0.0.1:42345/api/mobile/android/apk",
      baseUrl: "http://127.0.0.1:42345",
      transport: "quic-bulk",
      expectedSha256: SHA,
      expectedVersionCode: 29956202,
      expectedVersionName: "2.5.2",
      expectedSizeBytes: 120_000_000,
      viaQuic: true,
      ensureTunnelStartMs: 0,
      ensureTunnelDoneMs: 42,
      generateTransferId: () => "android-test-transfer-01",
      executeNative: async (reqJson) => {
        capturedReqJson = reqJson;
        return JSON.stringify({
          status: "downloaded",
          versionCode: 29956202,
          sha256: SHA,
          sizeBytes: 120_000_000,
          transferId: "android-test-transfer-01",
          profile: makeClientProfile("android-test-transfer-01", "completed"),
        });
      },
      parseSuccess: (parsed) => ({
        status: String(parsed.status),
        sha256: String(parsed.sha256),
      }),
      scheduleProfileUpload: (entry) => {
        uploaded.push(entry);
        throw new Error("simulated sync scheduler failure must not break download completion");
      },
    });

    expect(result).toEqual({ status: "downloaded", sha256: SHA });
    expect(JSON.parse(capturedReqJson)).toMatchObject({
      transferId: "android-test-transfer-01",
      ensureTunnelStartMs: 0,
      ensureTunnelDoneMs: 42,
    });
    expect(uploaded).toHaveLength(1);
    expect(uploaded[0]?.profile.transferId).toBe("android-test-transfer-01");
    expect(uploaded[0]?.baseUrl).toBe("http://127.0.0.1:42345");
  });

  it("uploads native (or fallback) client profile on download failure while preserving original error", async () => {
    const uploaded: Array<AndroidUpdateSideProfile> = [];

    await expect(
      runProfiledAndroidDownloadWithDeps({
        originHost: "papa.example.ts.net",
        downloadUrl: "https://papa.example.ts.net/api/mobile/android/apk",
        transport: "https",
        expectedSha256: SHA,
        expectedVersionCode: 29956202,
        expectedVersionName: "2.5.2",
        expectedSizeBytes: 120_000_000,
        viaQuic: false,
        generateTransferId: () => "android-fail-transfer-02",
        executeNative: async () => {
          throw new Error("socket timed out");
        },
        takeNativeProfile: () => null,
        parseSuccess: (parsed) => parsed,
        scheduleProfileUpload: ({ profile }) => {
          uploaded.push(profile);
        },
      }),
    ).rejects.toThrow("socket timed out");

    expect(uploaded).toHaveLength(1);
    expect(uploaded[0]).toMatchObject({
      schemaVersion: ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
      transferId: "android-fail-transfer-02",
      role: "client",
      status: "failed",
      error: "socket timed out",
      transport: "https",
    });
  });

  it("skips profile upload when APK is already cached", async () => {
    let uploadCalls = 0;
    const result = await runProfiledAndroidDownloadWithDeps({
      originHost: "papa.example.ts.net",
      downloadUrl: "http://127.0.0.1:42345/api/mobile/android/apk",
      transport: "quic-bulk",
      expectedSha256: SHA,
      expectedVersionCode: 29956202,
      expectedVersionName: "2.5.2",
      expectedSizeBytes: 120_000_000,
      viaQuic: true,
      executeNative: async () =>
        JSON.stringify({
          status: "already_cached",
          versionCode: 29956202,
          sha256: SHA,
          sizeBytes: 120_000_000,
        }),
      shouldSkipProfileUpload: (parsed) => parsed.status === "already_cached",
      parseSuccess: (parsed) => parsed.status,
      scheduleProfileUpload: () => {
        uploadCalls += 1;
      },
    });
    expect(result).toBe("already_cached");
    expect(uploadCalls).toBe(0);
  });

  it("persists failed profile uploads and flushes them on retry / next update check", async () => {
    const store = createMemoryPendingStore();
    const profile = makeClientProfile("android-retry-transfer-03", "failed");

    const attemptedUrls: Array<string> = [];
    const firstAttempt = await uploadOrQueueAndroidUpdateProfileWithDeps({
      originHost: "papa.example.ts.net",
      baseUrl: "http://127.0.0.1:42345",
      profile,
      deps: {
        ...store,
        fetchFn: (async (url) => {
          attemptedUrls.push(String(url));
          throw new Error("network offline");
        }) as typeof fetch,
      },
    });

    expect(firstAttempt).toEqual({ uploaded: false, queued: true });
    expect(attemptedUrls).toEqual([
      "http://127.0.0.1:42345/api/mobile/android/update-profile",
      "https://papa.example.ts.net/api/mobile/android/update-profile",
    ]);
    expect(store.map.size).toBe(1);

    // Next update check succeeds over active QUIC tunnel and clears pending cache.
    const flushedHeaders: Array<string | null> = [];
    const flushRes = await flushPendingAndroidUpdateProfilesWithDeps({
      originHost: "papa.example.ts.net",
      preferredBaseUrl: "http://127.0.0.1:45555",
      deps: {
        ...store,
        fetchFn: (async (url, init) => {
          expect(String(url)).toBe("http://127.0.0.1:45555/api/mobile/android/update-profile");
          const headers = init?.headers as Record<string, string> | undefined;
          flushedHeaders.push(headers?.[T3_UPDATE_TRANSFER_ID_HEADER] ?? null);
          return new Response(JSON.stringify({ ok: true }), { status: 200 });
        }) as typeof fetch,
      },
    });

    expect(flushRes).toEqual({ flushedCount: 1, remainingCount: 0 });
    expect(flushedHeaders).toEqual(["android-retry-transfer-03"]);
    expect(store.map.size).toBe(0);
  });
});
