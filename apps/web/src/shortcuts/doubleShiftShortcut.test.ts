import { describe, expect, it } from "vite-plus/test";

import {
  createDoubleShiftDetector,
  DOUBLE_SHIFT_MAX_TAP_MS,
  DOUBLE_SHIFT_WINDOW_MS,
  type DoubleShiftKeySample,
} from "./doubleShiftShortcut";

function shiftSample(
  now: number,
  overrides: Partial<DoubleShiftKeySample> = {},
): DoubleShiftKeySample {
  return {
    isShift: true,
    code: "ShiftLeft",
    repeat: false,
    hasOtherModifiers: false,
    composing: false,
    eligible: true,
    now,
    ...overrides,
  };
}

describe("createDoubleShiftDetector", () => {
  it("triggers on two quick bare Shift taps within the double-tap window and resets after triggering", () => {
    const detector = createDoubleShiftDetector();

    expect(detector.onKeyDown(shiftSample(1000))).toBe("ignore");
    expect(detector.onKeyUp(shiftSample(1050))).toBe("armed");

    expect(detector.onKeyDown(shiftSample(1050 + DOUBLE_SHIFT_WINDOW_MS))).toBe("ignore");
    expect(detector.onKeyUp(shiftSample(1050 + DOUBLE_SHIFT_WINDOW_MS + 40))).toBe("trigger");

    // A third tap starts a fresh sequence instead of re-triggering immediately.
    expect(detector.onKeyDown(shiftSample(1500))).toBe("ignore");
    expect(detector.onKeyUp(shiftSample(1540))).toBe("armed");
  });

  it("ignores slow taps, long holds, and non-Shift keys in between", () => {
    const detector = createDoubleShiftDetector();

    // Gap too wide between tap 1 release and tap 2 press.
    detector.onKeyDown(shiftSample(1000));
    expect(detector.onKeyUp(shiftSample(1050))).toBe("armed");
    detector.onKeyDown(shiftSample(1050 + DOUBLE_SHIFT_WINDOW_MS + 1));
    expect(detector.onKeyUp(shiftSample(1050 + DOUBLE_SHIFT_WINDOW_MS + 50))).toBe("armed");

    // Holding Shift past max tap duration does not count as a bare tap.
    detector.reset();
    detector.onKeyDown(shiftSample(2000));
    expect(detector.onKeyUp(shiftSample(2000 + DOUBLE_SHIFT_MAX_TAP_MS + 1))).toBe("ignore");

    // Typing Shift+A then Shift+B must never trigger.
    detector.reset();
    detector.onKeyDown(shiftSample(3000));
    detector.onKeyDown(shiftSample(3020, { isShift: false, code: "KeyA" }));
    expect(detector.onKeyUp(shiftSample(3050))).toBe("ignore");
    detector.onKeyDown(shiftSample(3100));
    detector.onKeyDown(shiftSample(3120, { isShift: false, code: "KeyB" }));
    expect(detector.onKeyUp(shiftSample(3150))).toBe("ignore");
  });

  it("ignores simultaneous left and right Shift holds, other modifiers, repeats, IME, and ineligible targets", () => {
    const detector = createDoubleShiftDetector();

    // Pressing both Shift keys together (SnapShot shortcut) must not trigger double-Shift.
    detector.onKeyDown(shiftSample(1000, { code: "ShiftLeft" }));
    detector.onKeyDown(shiftSample(1020, { code: "ShiftRight" }));
    expect(detector.onKeyUp(shiftSample(1060, { code: "ShiftRight" }))).toBe("ignore");
    expect(detector.onKeyUp(shiftSample(1080, { code: "ShiftLeft" }))).toBe("ignore");

    // Other modifiers or composing reset the sequence.
    detector.onKeyDown(shiftSample(2000));
    expect(detector.onKeyUp(shiftSample(2040))).toBe("armed");
    detector.onKeyDown(shiftSample(2100, { hasOtherModifiers: true }));
    expect(detector.onKeyUp(shiftSample(2140, { hasOtherModifiers: true }))).toBe("ignore");

    detector.onKeyDown(shiftSample(3000));
    expect(detector.onKeyUp(shiftSample(3040))).toBe("armed");
    detector.onKeyDown(shiftSample(3100, { composing: true }));
    expect(detector.onKeyUp(shiftSample(3140, { composing: true }))).toBe("ignore");

    // Ineligible state resets any pending tap.
    detector.onKeyDown(shiftSample(4000));
    expect(detector.onKeyUp(shiftSample(4040))).toBe("armed");
    detector.onKeyDown(shiftSample(4100, { eligible: false }));
    expect(detector.onKeyUp(shiftSample(4140, { eligible: false }))).toBe("ignore");
  });
});
