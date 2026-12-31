import { afterEach, expect, it, vi } from "vite-plus/test";
import type {
  DesktopDictationEvent,
  DesktopDictationSessionSnapshot,
} from "@t3tools/contracts/ipc";
import { DesktopDictationRoutes } from "./DesktopDictationRoutes.ts";

afterEach(() => {
  vi.useRealTimers();
});

function makeSnapshot(
  session: string,
  overrides?: Partial<DesktopDictationSessionSnapshot>,
): DesktopDictationSessionSnapshot {
  return {
    session,
    provider: "Provider",
    features: ["visualization", "live_transcript", "end_intent", "context"],
    status: { phase: "capturing", state: "ok", stalled: false },
    latest_transcript: null,
    ...overrides,
  };
}

it("moves an accepted dictation across windows only on request, clamps visualization bands to 16, and freezes ownership during delivery", () => {
  const events: Array<{ window: number; event: DesktopDictationEvent }> = [];
  const router = new DesktopDictationRoutes(
    (window, event) => events.push({ window, event }),
    () => {},
  );
  try {
    router.listen(1);
    router.listen(2);
    router.offer("session", 1, "Provider", ["visualization", "live_transcript", "end_intent"]);
    expect(() => router.move("session", 2)).toThrow();
    router.activateFromSnapshot(makeSnapshot("session"), 1);
    router.listen(3);
    expect(events.at(-1)).toMatchObject({
      window: 3,
      event: { kind: "active", owned: false, phase: "capturing", canMove: true },
    });

    router.visualization("session", {
      level: 0.7,
      bands: Array.from({ length: 20 }, (_, i) => i / 10),
    });
    expect(events.at(-1)?.event).toMatchObject({
      kind: "visualization",
      session: "session",
      frame: {
        level: 0.7,
        bands: expect.arrayContaining([0, 0.5, 1]),
      },
    });
    const lastViz = events.at(-1)?.event;
    if (lastViz?.kind === "visualization") {
      expect(lastViz.frame.bands).toHaveLength(16);
    }

    // Monotonic live transcript revisions; out-of-order revisions are ignored.
    router.liveTranscript("session", { revision: 2, stable: "Hello ", tentative: "wor" });
    expect(events.at(-1)?.event).toMatchObject({
      kind: "live_transcript",
      transcript: { revision: 2, stable: "Hello ", tentative: "wor" },
    });
    const beforeStale = events.length;
    router.liveTranscript("session", { revision: 1, stable: "stale", tentative: "" });
    router.liveTranscript("session", { revision: 2, stable: "dup", tentative: "" });
    expect(events).toHaveLength(beforeStale);

    expect(router.move("session", 2).revision).toBe(1);

    // Status transition to processing freezes move and ignores subsequent visualization frames.
    router.status("session", {
      phase: "processing",
      state: "ok",
      stalled: false,
      code: "uploading",
    });
    expect(
      events.some(
        (e) => e.event.kind === "active" && e.event.phase === "processing" && !e.event.canMove,
      ),
    ).toBe(true);
    expect(() => router.move("session", 1)).toThrow();
    const count = events.length;
    router.visualization("session", { level: 1, bands: [1] });
    // Backward phase transition processing -> capturing is ignored.
    router.status("session", { phase: "capturing", state: "ok", stalled: false });
    expect(events).toHaveLength(count);

    router.listen(4);
    expect(events.at(-1)?.event).toMatchObject({
      kind: "active",
      phase: "processing",
      canMove: false,
    });

    // Deliver transcript and require ack only during delivering phase from owner.
    expect(() => router.acknowledge("session", 2, true)).toThrow();
    expect(router.deliver("session", { text: "destination", submit: true })).toBe(true);
    expect(events.at(-1)).toEqual({
      window: 2,
      event: {
        kind: "transcript",
        session: "session",
        transcript: { text: "destination", submit: true },
      },
    });
    expect(() => router.move("session", 1)).toThrow();
    expect(() => router.acknowledge("session", 1, true)).toThrow();
    router.acknowledge("session", 2, true);
    expect(events.at(-1)?.event).toMatchObject({ kind: "ended", session: "session" });
  } finally {
    router.clear();
  }
});

it("drops a closed window's ownership and allows another window to explicitly recover the session", () => {
  const router = new DesktopDictationRoutes(
    () => {},
    () => {},
  );
  try {
    router.listen(1);
    router.listen(2);
    router.activateFromSnapshot(makeSnapshot("session"), 1);
    router.unlisten(1);
    expect(router.deliver("session", { text: "late", submit: false })).toBe(false);
    router.move("session", 2);
    expect(router.deliver("session", { text: "recovered", submit: false })).toBe(true);
  } finally {
    router.clear();
  }
});

it("keeps active sessions alive indefinitely without any local idle timeout", async () => {
  vi.useFakeTimers();
  const errors: Array<{ session: string; error: string }> = [];
  const router = new DesktopDictationRoutes(
    () => {},
    (session, error) => errors.push({ session, error }),
  );
  try {
    router.listen(1);
    router.activateFromSnapshot(makeSnapshot("long"), 1);
    await vi.advanceTimersByTimeAsync(12 * 60 * 60 * 1000);
    expect(errors).toEqual([]);
    expect(router.visibleTo("long", 1)).toBe(true);
    expect(router.deliver("long", { text: "still alive", submit: false })).toBe(true);
    router.acknowledge("long", 1, true);
    expect(errors).toEqual([]);
  } finally {
    router.clear();
  }
});

it("tracks externalActive and clears all sessions cleanly on broker disconnect", () => {
  const events: Array<{ window: number; event: DesktopDictationEvent }> = [];
  const router = new DesktopDictationRoutes(
    (window, event) => events.push({ window, event }),
    () => {},
  );
  try {
    router.listen(1);
    router.setExternalActive(true);
    expect(events.at(-1)).toEqual({ window: 1, event: { kind: "external_active", active: true } });

    router.listen(2);
    expect(
      events.some((e) => e.window === 2 && e.event.kind === "external_active" && e.event.active),
    ).toBe(true);

    router.clearExternalActive(true);
    expect(events.at(-1)?.event).toEqual({ kind: "active_cleared" });
    expect(router.isExternalActive()).toBe(false);

    router.activateFromSnapshot(makeSnapshot("s1"), 1);
    router.handleDisconnected("broker_shutdown", "restarting");
    expect(router.visibleTo("s1", 1)).toBe(false);
    expect(events.at(-1)?.event).toEqual({
      kind: "disconnected",
      code: "broker_shutdown",
      message: "restarting",
    });
  } finally {
    router.clear();
  }
});

it("permits asymmetric context/live_transcript_edit routing and forwards lastEditRevision and acked_edit_revision", () => {
  const events: Array<{ window: number; event: DesktopDictationEvent }> = [];
  const router = new DesktopDictationRoutes(
    (window, event) => events.push({ window, event }),
    () => {},
  );
  try {
    router.listen(1);
    router.activateFromSnapshot(
      makeSnapshot("asym", {
        features: ["visualization", "live_transcript"],
        last_edit_revision: 7,
      }),
      1,
    );
    expect(router.canUpdateContext("asym", 1)).toBe(true);
    expect(router.canSendLiveTranscriptEdit("asym", 1)).toBe(true);
    expect(router.canUpdateContext("asym", 2)).toBe(false);
    expect(router.canSendLiveTranscriptEdit("asym", 2)).toBe(false);
    expect(events.at(-1)?.event).toMatchObject({
      kind: "active",
      session: "asym",
      lastEditRevision: 7,
    });

    router.recordLiveEditRevision("asym", 9);
    router.liveTranscript("asym", {
      revision: 1,
      stable: "edited",
      tentative: "",
      acked_edit_revision: 9,
    });
    expect(events.at(-1)?.event).toEqual({
      kind: "live_transcript",
      session: "asym",
      transcript: {
        revision: 1,
        stable: "edited",
        tentative: "",
        acked_edit_revision: 9,
      },
    });

    expect(
      router.deliver("asym", {
        text: "edited.",
        submit: false,
        acked_edit_revision: 9,
      }),
    ).toBe(true);
    expect(events.at(-1)).toEqual({
      window: 1,
      event: {
        kind: "transcript",
        session: "asym",
        transcript: {
          text: "edited.",
          submit: false,
          acked_edit_revision: 9,
        },
      },
    });
    expect(router.canUpdateContext("asym", 1)).toBe(false);
    expect(router.canSendLiveTranscriptEdit("asym", 1)).toBe(false);
  } finally {
    router.clear();
  }
});
