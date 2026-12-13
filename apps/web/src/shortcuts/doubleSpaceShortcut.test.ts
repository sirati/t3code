import { describe, expect, it } from "vite-plus/test";
import { createDoubleSpaceDetector, DOUBLE_SPACE_WINDOW_MS } from "./doubleSpaceShortcut";

describe("createDoubleSpaceDetector", () => {
  const space = (
    now: number,
    overrides: Partial<
      Parameters<ReturnType<typeof createDoubleSpaceDetector>["onKeyDown"]>[0]
    > = {},
  ) => ({
    isSpace: true,
    repeat: false,
    hasModifiers: false,
    composing: false,
    eligible: true,
    now,
    ...overrides,
  });

  it("triggers on two rapid unmodified Space taps within the window", () => {
    const detector = createDoubleSpaceDetector(300);
    expect(detector.onKeyDown(space(1000))).toBe("armed");
    expect(detector.onKeyDown(space(1200))).toBe("trigger");
    // A third tap starts a fresh sequence rather than firing immediately.
    expect(detector.onKeyDown(space(1250))).toBe("armed");
  });

  it("re-arms instead of triggering when the second Space is too slow", () => {
    const detector = createDoubleSpaceDetector(DOUBLE_SPACE_WINDOW_MS);
    expect(detector.onKeyDown(space(1000))).toBe("armed");
    expect(detector.onKeyDown(space(1000 + DOUBLE_SPACE_WINDOW_MS + 1))).toBe("armed");
    expect(detector.onKeyDown(space(1000 + DOUBLE_SPACE_WINDOW_MS + 120))).toBe("trigger");
  });

  it("resets on held repeats, modifiers, non-Space keys, ineligible focus, or manual reset", () => {
    const detector = createDoubleSpaceDetector(300);

    expect(detector.onKeyDown(space(1000))).toBe("armed");
    expect(detector.onKeyDown(space(1050, { repeat: true }))).toBe("ignore");
    expect(detector.onKeyDown(space(1100))).toBe("armed");

    expect(detector.onKeyDown(space(1120, { isSpace: false }))).toBe("ignore");
    expect(detector.onKeyDown(space(1150))).toBe("armed");

    expect(detector.onKeyDown(space(1170, { hasModifiers: true }))).toBe("ignore");
    expect(detector.onKeyDown(space(1200))).toBe("armed");

    expect(detector.onKeyDown(space(1220, { eligible: false }))).toBe("ignore");
    expect(detector.onKeyDown(space(1250))).toBe("armed");

    detector.reset();
    expect(detector.onKeyDown(space(1280))).toBe("armed");
  });
});
