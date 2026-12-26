import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import {
  DICTATION_DELIVERY_TIMEOUT_MS,
  DictationSessionTargets,
} from "./dictationSessionTargets.ts";

describe("DictationSessionTargets", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("keeps active sessions alive indefinitely during Capturing/Processing without any local idle timer", async () => {
    vi.useFakeTimers();
    const release = vi.fn();
    const expired = vi.fn();
    const sessions = new DictationSessionTargets<{ id: string }>(release, expired);
    try {
      sessions.set("long", { id: "long" });
      expect(vi.getTimerCount()).toBe(0);

      // Advance 24 hours without any local touches; Broker owns PROVIDER_TIMEOUT / STALL_TIMEOUT.
      await vi.advanceTimersByTimeAsync(24 * 60 * 60 * 1000);
      expect(expired).not.toHaveBeenCalled();
      expect(release).not.toHaveBeenCalled();
      expect(sessions.get("long")).toEqual({ id: "long" });

      sessions.delete("long");
      expect(release).toHaveBeenCalledExactlyOnceWith({ id: "long" }, false);
      expect(expired).not.toHaveBeenCalled();
    } finally {
      sessions.clear();
    }
  });

  it("only expires when an explicit delivery timeout is armed and elapses", async () => {
    vi.useFakeTimers();
    const release = vi.fn();
    const expired = vi.fn();
    const sessions = new DictationSessionTargets<{ id: string }>(release, expired);
    try {
      sessions.set("delivering", { id: "delivering" });
      sessions.armDeliveryTimeout("delivering");

      await vi.advanceTimersByTimeAsync(DICTATION_DELIVERY_TIMEOUT_MS - 1);
      expect(expired).not.toHaveBeenCalled();
      expect(release).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(1);
      expect(release).toHaveBeenCalledExactlyOnceWith({ id: "delivering" }, true);
      expect(expired).toHaveBeenCalledExactlyOnceWith("delivering", { id: "delivering" });
      expect(sessions.get("delivering")).toBeUndefined();
    } finally {
      sessions.clear();
    }
  });

  it("cancels an armed delivery timeout on delete or disarmTimeout", async () => {
    vi.useFakeTimers();
    const release = vi.fn();
    const expired = vi.fn();
    const sessions = new DictationSessionTargets<{ id: string }>(release, expired);
    try {
      sessions.set("a", { id: "a" });
      sessions.armDeliveryTimeout("a");
      sessions.disarmTimeout("a");
      await vi.advanceTimersByTimeAsync(DICTATION_DELIVERY_TIMEOUT_MS * 2);
      expect(expired).not.toHaveBeenCalled();
      expect(release).not.toHaveBeenCalled();

      sessions.armDeliveryTimeout("a");
      sessions.delete("a");
      expect(release).toHaveBeenCalledExactlyOnceWith({ id: "a" }, false);
      await vi.advanceTimersByTimeAsync(DICTATION_DELIVERY_TIMEOUT_MS * 2);
      expect(expired).not.toHaveBeenCalled();
    } finally {
      sessions.clear();
    }
  });
});
