import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import {
  DICTATION_SESSION_IDLE_TIMEOUT_MS,
  DictationSessionTargets,
} from "./dictationSessionTargets.ts";

describe("DictationSessionTargets", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("keeps a long session alive past the idle timeout while touch updates arrive, and expires only after stalling", async () => {
    vi.useFakeTimers();
    const release = vi.fn();
    const expired = vi.fn();
    const sessions = new DictationSessionTargets<{ id: string }>(release, expired);
    try {
      sessions.set("long", { id: "long" });

      // Simulate 2 hours (4x the 30-minute idle threshold) of continuous updates every 10 minutes.
      for (let step = 0; step < 12; step += 1) {
        await vi.advanceTimersByTimeAsync(10 * 60 * 1000);
        sessions.touch("long");
        expect(expired).not.toHaveBeenCalled();
        expect(release).not.toHaveBeenCalled();
        expect(sessions.get("long")).toEqual({ id: "long" });
      }

      // After updates stop, the session remains alive until the full idle timeout elapses.
      await vi.advanceTimersByTimeAsync(DICTATION_SESSION_IDLE_TIMEOUT_MS - 1);
      expect(expired).not.toHaveBeenCalled();
      expect(release).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(1);
      expect(release).toHaveBeenCalledExactlyOnceWith({ id: "long" }, true);
      expect(expired).toHaveBeenCalledExactlyOnceWith("long", { id: "long" });
      expect(sessions.get("long")).toBeUndefined();
    } finally {
      sessions.clear();
    }
  });

  it("releases manually deleted sessions with timedOut=false and cancels their timer", async () => {
    vi.useFakeTimers();
    const release = vi.fn();
    const expired = vi.fn();
    const sessions = new DictationSessionTargets<{ id: string }>(release, expired);
    try {
      sessions.set("done", { id: "done" });
      sessions.delete("done");
      expect(release).toHaveBeenCalledExactlyOnceWith({ id: "done" }, false);
      expect(expired).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(DICTATION_SESSION_IDLE_TIMEOUT_MS * 2);
      expect(expired).not.toHaveBeenCalled();
      expect(release).toHaveBeenCalledOnce();
    } finally {
      sessions.clear();
    }
  });
});
