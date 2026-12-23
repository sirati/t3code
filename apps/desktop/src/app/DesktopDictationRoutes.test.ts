import { afterEach, expect, it, vi } from "vite-plus/test";
import type { DesktopDictationEvent } from "@t3tools/contracts";
import { DICTATION_SESSION_IDLE_TIMEOUT_MS } from "@t3tools/shared/dictationSessionTargets";
import { DesktopDictationRoutes } from "./DesktopDictationRoutes.ts";

afterEach(() => {
  vi.useRealTimers();
});

it("moves an accepted dictation across windows only on request, and freezes ownership during delivery", () => {
  const events: Array<{ window: number; event: DesktopDictationEvent }> = [];
  const router = new DesktopDictationRoutes(
    (window, event) => events.push({ window, event }),
    () => {},
  );
  try {
    router.listen(1);
    router.listen(2);
    router.offer("session", 1, "Provider", { level: true, spectrum: true });
    expect(() => router.move("session", 2)).toThrow();
    router.accept("session", 1, true);
    router.listen(3);
    expect(events.at(-1)).toMatchObject({ window: 3, event: { kind: "active", owned: false } });
    router.audio("session", { level: 0.7, spectrum: [0.2, 0.8] });
    expect(events.at(-1)?.event).toMatchObject({ kind: "audio", level: 0.7 });
    router.move("session", 2);
    router.processing("session");
    expect(events.at(-1)?.event).toMatchObject({
      kind: "active",
      phase: "processing",
      canMove: false,
    });
    expect(() => router.move("session", 1)).toThrow();
    const count = events.length;
    router.processing("session");
    router.audio("session", { level: 1, spectrum: [1] });
    expect(events).toHaveLength(count);
    router.listen(4);
    expect(events.at(-1)?.event).toMatchObject({
      kind: "active",
      phase: "processing",
      canMove: false,
    });
    router.offer("next", 1, "Provider", { level: true, spectrum: false });
    router.accept("next", 1, true);
    router.move("next", 2);
    expect(router.deliver("session", "destination", true)).toBe(true);
    expect(events.at(-1)).toEqual({
      window: 2,
      event: { kind: "transcript", session: "session", text: "destination", submit: true },
    });
    expect(() => router.move("session", 1)).toThrow();
    expect(() => router.acknowledge("session", 1, true)).toThrow();
    router.acknowledge("session", 2, true);
    expect(events.at(-1)?.event.kind).toBe("cancelled");
    expect(() => router.move("session", 1)).toThrow();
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
    router.offer("session", 1, "Provider", { level: false, spectrum: false });
    router.accept("session", 1, true);
    router.unlisten(1);
    expect(router.deliver("session", "late", false)).toBe(false);
    router.move("session", 2);
    expect(router.deliver("session", "recovered", false)).toBe(true);
  } finally {
    router.clear();
  }
});

it("lets any listening window cancel a session only after it was accepted", () => {
  const router = new DesktopDictationRoutes(
    () => {},
    () => {},
  );
  try {
    router.listen(1);
    router.listen(2);
    router.offer("session", 1, "Provider", { level: false, spectrum: false });
    expect(router.visibleTo("session", 1)).toBe(false);
    router.accept("session", 1, true);
    expect(router.visibleTo("session", 2)).toBe(true);
    expect(router.visibleTo("session", 3)).toBe(false);
    router.end("session");
    expect(router.visibleTo("session", 1)).toBe(false);
  } finally {
    router.clear();
  }
});

it("never times out a long dictation while audio updates keep arriving, and times out only after stalling", async () => {
  vi.useFakeTimers();
  const events: Array<{ window: number; event: DesktopDictationEvent }> = [];
  const errors: Array<{ session: string; error: string }> = [];
  const router = new DesktopDictationRoutes(
    (window, event) => events.push({ window, event }),
    (session, error) => errors.push({ session, error }),
  );
  try {
    router.listen(1);
    router.offer("long", 1, "Provider", { level: true, spectrum: true });
    router.accept("long", 1, true);

    // 90 minutes (3x the 30-minute idle threshold) of ongoing audio/waveform updates.
    for (let step = 0; step < 9; step += 1) {
      await vi.advanceTimersByTimeAsync(10 * 60 * 1000);
      router.audio("long", { level: 0.4, spectrum: [0.1, 0.5, 0.2] });
      expect(errors).toEqual([]);
      expect(router.visibleTo("long", 1)).toBe(true);
    }

    // Entering processing also refreshes the watchdog before transcript delivery.
    await vi.advanceTimersByTimeAsync(20 * 60 * 1000);
    router.processing("long");
    await vi.advanceTimersByTimeAsync(20 * 60 * 1000);
    expect(errors).toEqual([]);
    expect(router.deliver("long", "very long dictation", false)).toBe(true);
    router.acknowledge("long", 1, true);
    expect(errors).toEqual([]);

    // A genuinely stalled session with no updates expires after the idle timeout.
    router.offer("stalled", 1, "Provider", { level: true, spectrum: false });
    router.accept("stalled", 1, true);
    await vi.advanceTimersByTimeAsync(20 * 60 * 1000);
    router.audio("stalled", { level: 0.2, spectrum: null });
    await vi.advanceTimersByTimeAsync(DICTATION_SESSION_IDLE_TIMEOUT_MS - 1);
    expect(errors).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(errors).toHaveLength(1);
    expect(errors[0]?.session).toBe("stalled");
    expect(events.at(-1)?.event).toMatchObject({ kind: "timeout", session: "stalled" });
  } finally {
    router.clear();
  }
});
