import { describe, expect, it } from "@effect/vitest";

import { QuicChannelPool } from "./quicChannelPool.ts";

describe("QuicChannelPool", () => {
  it("handles warm reuse (<25s), proactive claim (25s..30s), 30s idle expiry, and send/recv touch", () => {
    let nowMs = 10_000;
    const pool = new QuicChannelPool({ poolSize: 8, now: () => nowMs });
    const aff = {
      scope: "chat" as const,
      purpose: "control" as const,
      threadId: "thread-1",
      lane: "rpc-actions" as const,
    };

    // First acquire allocates channel 32 with claim: true
    const first = pool.acquire(aff, "req-1");
    expect(first).toEqual({
      channelId: 32,
      scope: "chat",
      purpose: "control",
      threadId: "thread-1",
      claim: true,
      priority: 115,
    });
    pool.release(first.channelId, "req-1");

    // 10s later (< 25s): warm hit with claim: false
    nowMs += 10_000;
    const warm = pool.acquire(aff, "req-2");
    expect(warm.channelId).toBe(32);
    expect(warm.claim).toBe(false);

    // Receiving data 20s later touches activity so 10s after that (30s since send, 10s since touch) is still warm!
    nowMs += 20_000;
    pool.touch(warm.channelId, nowMs);
    pool.release(warm.channelId, "req-2");

    nowMs += 10_000;
    const afterTouch = pool.acquire(aff, "req-3");
    expect(afterTouch.channelId).toBe(32);
    expect(afterTouch.claim).toBe(false);
    pool.release(afterTouch.channelId, "req-3");

    // 25s later (25s..30s proactive window): claim: true, idleExpiries stays 0
    nowMs += 25_000;
    const proactive = pool.acquire(aff, "req-4");
    expect(proactive.channelId).toBe(32);
    expect(proactive.claim).toBe(true);
    expect(pool.snapshotStats(nowMs).idleExpiries).toBe(0);
    pool.release(proactive.channelId, "req-4");

    // 30s later (>= 30s idle expiry): claim: true, idleExpiries increments
    nowMs += 30_000;
    const expired = pool.acquire(aff, "req-5");
    expect(expired.channelId).toBe(32);
    expect(expired.claim).toBe(true);
    expect(pool.snapshotStats(nowMs).idleExpiries).toBe(1);
    pool.release(expired.channelId, "req-5");
  });

  it("evicts idle LRU channels on pool exhaustion and reuses >=30s expired channels before growing", () => {
    let nowMs = 1_000;
    const pool = new QuicChannelPool({ poolSize: 4, now: () => nowMs });

    const chat = (threadId: string, purpose: "control" | "history" = "history") => ({
      scope: "chat" as const,
      purpose,
      threadId,
      lane: purpose === "control" ? ("rpc-actions" as const) : ("rpc-reads" as const),
    });

    // Allocate 2 channels then let channel 32 expire (>= 30s idle)
    const c1 = pool.acquire(chat("t-1"), "r1");
    pool.release(c1.channelId, "r1");
    nowMs += 5_000;
    const c2 = pool.acquire(chat("t-2"), "r2");
    pool.release(c2.channelId, "r2");

    nowMs += 26_000; // t-1 is 31s idle, t-2 is 26s idle
    const c3 = pool.acquire(chat("t-3"), "r3");
    expect(c3.channelId).toBe(32); // Reused expired channel 32 instead of opening 34
    expect(c3.claim).toBe(true);
    expect(pool.snapshotStats(nowMs).opened).toBe(2);
    expect(pool.snapshotStats(nowMs).lruEvictions).toBe(0);
    pool.release(c3.channelId, "r3");

    // Fill all 4 slots cleanly within < 30s
    nowMs += 1_000;
    const c4 = pool.acquire(chat("t-4"), "r4");
    pool.release(c4.channelId, "r4");
    nowMs += 1_000;
    const c5 = pool.acquire(chat("t-5"), "r5");
    pool.release(c5.channelId, "r5");
    expect(pool.snapshotStats(nowMs).opened).toBe(4);

    // Pool is now full: t-2 (channel 33) is the oldest idle slot (touched at 6_000)
    nowMs += 1_000;
    const c6 = pool.acquire(chat("t-6"), "r6");
    expect(c6.channelId).toBe(33);
    expect(c6.claim).toBe(true);
    expect(pool.snapshotStats(nowMs).lruEvictions).toBe(1);
    pool.release(c6.channelId, "r6");
  });

  it("handles emergency in-flight-safe LRU eviction without losing in-flight tracking", () => {
    let nowMs = 1_000;
    const pool = new QuicChannelPool({ poolSize: 2, now: () => nowMs });

    // Both slots active at the same timestamp, one control (115) and one history (60)
    const ctrl = pool.acquire(
      { scope: "chat", purpose: "control", threadId: "t-ctrl", lane: "rpc-actions" },
      "req-ctrl",
    );
    const hist = pool.acquire(
      { scope: "chat", purpose: "history", threadId: "t-hist", lane: "rpc-reads" },
      "req-hist",
    );
    expect(ctrl.channelId).toBe(32);
    expect(hist.channelId).toBe(33);

    // Tie on lastUsedAtMs and inFlightCount (1): lower priority (history=60) evicted before control (115)
    nowMs += 500;
    const third = pool.acquire(
      { scope: "chat", purpose: "stream", threadId: "t-stream", lane: "rpc-thread" },
      "req-stream",
    );
    expect(third.channelId).toBe(33);
    expect(third.claim).toBe(true);
    expect(pool.snapshotStats(nowMs).inFlight).toBe(3);
    expect(pool.snapshotStats(nowMs).lruEvictions).toBe(1);

    // Release original history request: req-stream is still tracked on channel 33
    pool.release(33, "req-hist");
    expect(pool.snapshotStats(nowMs).inFlight).toBe(2);

    // Release remaining requests -> inFlight drops cleanly to 0
    pool.release(33, "req-stream");
    pool.release(32, "req-ctrl");
    expect(pool.snapshotStats(nowMs).inFlight).toBe(0);
  });

  it("isolates reserved global channels (0..31) from chat eviction and never idle-expires them", () => {
    let nowMs = 1_000;
    const pool = new QuicChannelPool({ poolSize: 2, now: () => nowMs });

    const g1 = pool.acquire({ scope: "global", purpose: "control", lane: "rpc-actions" }, "g-1");
    expect(g1.channelId).toBe(0);
    expect(g1.claim).toBe(true);
    pool.release(g1.channelId, "g-1");

    // 120s later: global channel does NOT idle-expire
    nowMs += 120_000;
    const g2 = pool.acquire({ scope: "global", purpose: "control", lane: "rpc-actions" }, "g-2");
    expect(g2.channelId).toBe(0);
    expect(g2.claim).toBe(false);
    pool.release(g2.channelId, "g-2");

    // Global sub-range boundaries
    const gConfig = pool.acquire({ scope: "global", purpose: "config", lane: "rpc-config" }, "gc");
    const gShell = pool.acquire({ scope: "global", purpose: "shell", lane: "rpc-shell" }, "gs");
    const gReads = pool.acquire({ scope: "global", purpose: "reads", lane: "rpc-reads" }, "gr");
    const gTele = pool.acquire(
      { scope: "global", purpose: "telemetry", lane: "rpc-telemetry" },
      "gt",
    );
    expect(gConfig.channelId).toBe(8);
    expect(gShell.channelId).toBe(12);
    expect(gReads.channelId).toBe(18);
    expect(gTele.channelId).toBe(28);

    // Exhaust chat pool -> never touches 0..31
    for (let i = 0; i < 6; i++) {
      nowMs += 100;
      const ch = pool.acquire(
        { scope: "chat", purpose: "history", threadId: `t-${i}`, lane: "rpc-reads" },
        `c-${i}`,
      );
      expect(ch.channelId).toBeGreaterThanOrEqual(32);
      expect(ch.channelId).toBeLessThan(34);
      pool.release(ch.channelId, `c-${i}`);
    }

    // markUnaffiliated / markStreamClosed / reset
    pool.markUnaffiliated(0);
    const gReclaim = pool.acquire(
      { scope: "global", purpose: "control", lane: "rpc-actions" },
      "g-3",
    );
    expect(gReclaim.channelId).toBe(0);
    expect(gReclaim.claim).toBe(true);

    pool.reset();
    expect(pool.snapshotStats(nowMs).opened).toBe(0);
    expect(pool.snapshotStats(nowMs).inFlight).toBe(0);
  });
});
