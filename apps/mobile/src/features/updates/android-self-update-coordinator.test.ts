import type { DesktopQuicTunnelStatus } from "@t3tools/contracts/quicTransport";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  ANDROID_UPDATE_IDLE_DWELL_MS,
  ANDROID_UPDATE_IDLE_MAX_BYTES_PER_SEC,
  ANDROID_UPDATE_IDLE_MAX_LOSS_PCT,
  type AndroidUpdateCapacitySnapshot,
  createIdleDwellTracker,
  doesCachedUpdateSatisfyManifest,
  evaluateAndroidUpdateIdleCapacity,
  sampleQuicTunnelCapacityForUpdate,
  shouldAutoPromptForCachedUpdate,
} from "./android-self-update-idle";

function idleSnapshot(
  overrides: Partial<AndroidUpdateCapacitySnapshot> = {},
): AndroidUpdateCapacitySnapshot {
  return {
    appState: "active",
    connectedEnvironmentCount: 1,
    connectingEnvironmentCount: 0,
    syncingEnvironmentCount: 0,
    steadyShellsHolding: false,
    loadingThreadCount: 0,
    activeUploadCount: 0,
    quicTunnel: {
      connected: true,
      bulkActiveTransfers: 0,
      recentTotalBytesPerSec: 16 * 1024,
      lossPct: 0.4,
    },
    ...overrides,
  };
}

describe("evaluateAndroidUpdateIdleCapacity", () => {
  it("allows background download when active, connected, not syncing, and QUIC link is quiet", () => {
    expect(evaluateAndroidUpdateIdleCapacity(idleSnapshot())).toEqual({
      canDownload: true,
      reason: "idle",
    });
  });

  it("defers when backgrounded, disconnected, or connecting", () => {
    expect(evaluateAndroidUpdateIdleCapacity(idleSnapshot({ appState: "background" }))).toEqual({
      canDownload: false,
      reason: "backgrounded",
    });
    expect(
      evaluateAndroidUpdateIdleCapacity(idleSnapshot({ connectedEnvironmentCount: 0 })),
    ).toEqual({
      canDownload: false,
      reason: "disconnected",
    });
    expect(
      evaluateAndroidUpdateIdleCapacity(idleSnapshot({ connectingEnvironmentCount: 1 })),
    ).toEqual({
      canDownload: false,
      reason: "connecting",
    });
  });

  it("defers while syncing shells, holding steady rows, loading a thread, or uploading attachments", () => {
    expect(evaluateAndroidUpdateIdleCapacity(idleSnapshot({ syncingEnvironmentCount: 1 }))).toEqual(
      {
        canDownload: false,
        reason: "syncing",
      },
    );
    expect(evaluateAndroidUpdateIdleCapacity(idleSnapshot({ steadyShellsHolding: true }))).toEqual({
      canDownload: false,
      reason: "syncing",
    });
    expect(evaluateAndroidUpdateIdleCapacity(idleSnapshot({ loadingThreadCount: 1 }))).toEqual({
      canDownload: false,
      reason: "loading_thread",
    });
    expect(evaluateAndroidUpdateIdleCapacity(idleSnapshot({ activeUploadCount: 1 }))).toEqual({
      canDownload: false,
      reason: "uploading",
    });
  });

  it("defers when QUIC is reconnecting, running another bulk transfer, saturated, or high-loss", () => {
    expect(
      evaluateAndroidUpdateIdleCapacity(
        idleSnapshot({
          quicTunnel: {
            connected: false,
            bulkActiveTransfers: 0,
            recentTotalBytesPerSec: 0,
            lossPct: 0,
          },
        }),
      ),
    ).toEqual({ canDownload: false, reason: "quic_reconnecting" });

    expect(
      evaluateAndroidUpdateIdleCapacity(
        idleSnapshot({
          quicTunnel: {
            connected: true,
            bulkActiveTransfers: 1,
            recentTotalBytesPerSec: 0,
            lossPct: 0,
          },
        }),
      ),
    ).toEqual({ canDownload: false, reason: "bulk_transfer_active" });

    expect(
      evaluateAndroidUpdateIdleCapacity(
        idleSnapshot({
          quicTunnel: {
            connected: true,
            bulkActiveTransfers: 0,
            recentTotalBytesPerSec: ANDROID_UPDATE_IDLE_MAX_BYTES_PER_SEC,
            lossPct: 0,
          },
        }),
      ),
    ).toEqual({ canDownload: false, reason: "link_busy" });

    expect(
      evaluateAndroidUpdateIdleCapacity(
        idleSnapshot({
          quicTunnel: {
            connected: true,
            bulkActiveTransfers: 0,
            recentTotalBytesPerSec: 0,
            lossPct: ANDROID_UPDATE_IDLE_MAX_LOSS_PCT,
          },
        }),
      ),
    ).toEqual({ canDownload: false, reason: "high_loss" });
  });
});

describe("sampleQuicTunnelCapacityForUpdate", () => {
  it("requests tunnel history and trips link_busy when recent throughput meets threshold", async () => {
    const baseTunnel: DesktopQuicTunnelStatus = {
      key: "pinned.tailnet.ts.net:3773",
      remoteHost: "pinned.tailnet.ts.net",
      quicPort: 3773,
      localHttpBaseUrl: "http://127.0.0.1:41000",
      remoteAddr: "100.64.0.1:3773",
      connected: true,
      rttMs: 18,
      rawLossRate: 0,
      quicLossRate: 0.005,
      redundancyFactor: 1,
      packetsSent: 100,
      duplicatesSent: 0,
      duplicatesDroppedRx: 0,
      reconnects: 0,
      migrations: 0,
      bulkActiveTransfers: 0,
    };

    const getStatuses = vi.fn(
      async (options: {
        readonly includeHistory: boolean;
      }): Promise<readonly DesktopQuicTunnelStatus[]> => [
        options.includeHistory
          ? {
              ...baseTunnel,
              history5m: [
                {
                  tsMs: 1_700_000_000_000,
                  connected: true,
                  rttMs: 18,
                  lossPct: 0.5,
                  redundancyFactor: 1,
                  bulkGoodputMbps: 0,
                  bulkBytesPerSec: 0,
                  videoFps: 0,
                  videoDropPct: 0,
                  deltaControl: 0,
                  deltaTerminal: 0,
                  deltaRealtimeAudio: 0,
                  deltaRealtimeMedia: 0,
                  deltaPreviewTunnel: 0,
                  deltaBulkTransfers: 0,
                  deltaVideoDelivered: 0,
                  deltaVideoDropped: 0,
                  deltaVideoFecRecovered: 0,
                  upBytesPerSec: ANDROID_UPDATE_IDLE_MAX_BYTES_PER_SEC / 2,
                  downBytesPerSec: ANDROID_UPDATE_IDLE_MAX_BYTES_PER_SEC / 2,
                },
              ],
            }
          : baseTunnel,
      ],
    );

    const sampled = await sampleQuicTunnelCapacityForUpdate("PINNED.tailnet.ts.net", getStatuses);
    expect(getStatuses).toHaveBeenCalledWith({ includeHistory: true });
    expect(sampled).toEqual({
      connected: true,
      bulkActiveTransfers: 0,
      recentTotalBytesPerSec: ANDROID_UPDATE_IDLE_MAX_BYTES_PER_SEC,
      lossPct: 0.5,
    });
    expect(evaluateAndroidUpdateIdleCapacity(idleSnapshot({ quicTunnel: sampled }))).toEqual({
      canDownload: false,
      reason: "link_busy",
    });
  });
});

describe("createIdleDwellTracker", () => {
  it("requires continuous idle capacity for the dwell window and resets when busy", () => {
    const tracker = createIdleDwellTracker(ANDROID_UPDATE_IDLE_DWELL_MS);
    const idle = { canDownload: true, reason: "idle" } as const;
    const busy = { canDownload: false, reason: "loading_thread" } as const;

    expect(tracker.sample(idle, 1_000)).toBe(false);
    expect(tracker.sample(idle, 3_500)).toBe(false);
    // Interrupting with a thread load resets the dwell window.
    expect(tracker.sample(busy, 4_000)).toBe(false);
    expect(tracker.sample(idle, 5_000)).toBe(false);
    expect(tracker.sample(idle, 8_999)).toBe(false);
    expect(tracker.sample(idle, 9_000)).toBe(true);
  });
});

describe("persistent APK cache and prompt rules", () => {
  it("reuses a cached APK when SHA-256 matches or cached versionCode is newer, and replaces only on newer version", () => {
    const cached = { sha256: "a".repeat(64), versionCode: 105 };
    expect(
      doesCachedUpdateSatisfyManifest(cached, { sha256: "a".repeat(64), versionCode: 105 }),
    ).toBe(true);
    expect(
      doesCachedUpdateSatisfyManifest(cached, { sha256: "b".repeat(64), versionCode: 104 }),
    ).toBe(true);
    expect(
      doesCachedUpdateSatisfyManifest(cached, { sha256: "c".repeat(64), versionCode: 106 }),
    ).toBe(false);
    expect(
      doesCachedUpdateSatisfyManifest(null, { sha256: "a".repeat(64), versionCode: 105 }),
    ).toBe(false);
  });

  it("prompts once per cached SHA-256 when newer than installed and app is active", () => {
    const cached = { sha256: "a".repeat(64), versionCode: 105 };
    expect(
      shouldAutoPromptForCachedUpdate({
        cached,
        installedVersionCode: 104,
        promptedSha256: null,
        appActive: true,
      }),
    ).toBe(true);
    expect(
      shouldAutoPromptForCachedUpdate({
        cached,
        installedVersionCode: 104,
        promptedSha256: "a".repeat(64),
        appActive: true,
      }),
    ).toBe(false);
    expect(
      shouldAutoPromptForCachedUpdate({
        cached: { sha256: "b".repeat(64), versionCode: 106 },
        installedVersionCode: 104,
        promptedSha256: "a".repeat(64),
        appActive: true,
      }),
    ).toBe(true);
    expect(
      shouldAutoPromptForCachedUpdate({
        cached,
        installedVersionCode: 105,
        promptedSha256: null,
        appActive: true,
      }),
    ).toBe(false);
    expect(
      shouldAutoPromptForCachedUpdate({
        cached,
        installedVersionCode: 104,
        promptedSha256: null,
        appActive: false,
      }),
    ).toBe(false);
  });
});
