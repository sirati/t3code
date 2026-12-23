import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import { describe, expect, it, vi } from "vite-plus/test";
import {
  computeLocalTabSlotRect,
  computeTabSlotWindowRect,
  configureTabSlotLongPressPanGesture,
  isTouchInsideTabSlot,
  TAB_SLOT_LONG_PRESS_DURATION_MS,
  type TabSlotGesturePoint,
  type TabSlotPanGestureBuilder,
} from "./mobileTabLongPress";

const WORKSPACE_DIR = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));

class RecordedPanGesture implements TabSlotPanGestureBuilder<RecordedPanGesture> {
  readonly config: {
    activateAfterLongPress?: number;
    minDist?: number;
    shouldCancelWhenOutside?: boolean;
    cancelsTouchesInView?: boolean;
    runOnJS?: boolean;
  } = {};
  readonly callbacks: {
    onStart?: (event: TabSlotGesturePoint) => void;
    onUpdate?: (event: TabSlotGesturePoint) => void;
    onEnd?: (event: TabSlotGesturePoint, success: boolean) => void;
    onFinalize?: (event: TabSlotGesturePoint, success: boolean) => void;
  } = {};

  activateAfterLongPress(durationMs: number) {
    this.config.activateAfterLongPress = durationMs;
    return this;
  }
  minDistance(distance: number) {
    this.config.minDist = distance;
    return this;
  }
  shouldCancelWhenOutside(value: boolean) {
    this.config.shouldCancelWhenOutside = value;
    return this;
  }
  cancelsTouchesInView(value: boolean) {
    this.config.cancelsTouchesInView = value;
    return this;
  }
  runOnJS(value: boolean) {
    this.config.runOnJS = value;
    return this;
  }
  onStart(callback: (event: TabSlotGesturePoint) => void) {
    this.callbacks.onStart = callback;
    return this;
  }
  onUpdate(callback: (event: TabSlotGesturePoint) => void) {
    this.callbacks.onUpdate = callback;
    return this;
  }
  onEnd(callback: (event: TabSlotGesturePoint, success: boolean) => void) {
    this.callbacks.onEnd = callback;
    return this;
  }
  onFinalize(callback: (event: TabSlotGesturePoint, success: boolean) => void) {
    this.callbacks.onFinalize = callback;
    return this;
  }
}

describe("isTouchInsideTabSlot", () => {
  it("detects long-press on the Chats (threads) button in horizontal tab bars", () => {
    const tabs = ["threads", "pullRequests", "issues", "settings"];
    // Slot 0 spans [0, 100) on a 400px-wide bar.
    expect(
      isTouchInsideTabSlot({
        x: 50,
        y: 40,
        containerWidth: 400,
        containerHeight: 80,
        tabs,
        targetTab: "threads",
      }),
    ).toBe(true);
    // Slot 1 spans [100, 200) -> not threads.
    expect(
      isTouchInsideTabSlot({
        x: 150,
        y: 40,
        containerWidth: 400,
        containerHeight: 80,
        tabs,
        targetTab: "threads",
      }),
    ).toBe(false);
  });

  it("respects custom tab order, compose trailing inset, bottom band, and vertical rail orientation", () => {
    // Reordered tabs where threads is index 1 with a 64px compose button on the right.
    expect(
      isTouchInsideTabSlot({
        x: 120,
        y: 90,
        containerWidth: 364,
        containerHeight: 128,
        tabs: ["pullRequests", "threads", "settings"],
        targetTab: "threads",
        trailingInset: 64,
      }),
    ).toBe(true);

    // iOS system tab bar band: ignores touches in the main content area above the bottom band.
    expect(
      isTouchInsideTabSlot({
        x: 40,
        y: 200,
        containerWidth: 390,
        containerHeight: 844,
        tabs: ["threads", "pullRequests", "settings"],
        targetTab: "threads",
        bandHeightFromBottom: 92,
      }),
    ).toBe(false);
    expect(
      isTouchInsideTabSlot({
        x: 40,
        y: 800,
        containerWidth: 390,
        containerHeight: 844,
        tabs: ["threads", "pullRequests", "settings"],
        targetTab: "threads",
        bandHeightFromBottom: 92,
      }),
    ).toBe(true);

    // Android vertical navigation rail.
    expect(
      isTouchInsideTabSlot({
        x: 36,
        y: 120,
        containerWidth: 72,
        containerHeight: 500,
        tabs: ["threads", "pullRequests", "issues", "settings"],
        targetTab: "threads",
        orientation: "vertical",
        topInset: 100,
      }),
    ).toBe(true);
  });
});

describe("computeLocalTabSlotRect & computeTabSlotWindowRect", () => {
  it("computes the exact window rect for the Chats slot in horizontal and floating tab bars", () => {
    const local = computeLocalTabSlotRect({
      containerWidth: 400,
      containerHeight: 80,
      tabs: ["threads", "pullRequests", "issues", "settings"],
      targetTab: "threads",
    });
    expect(local).toEqual({ x: 0, y: 0, width: 100, height: 80 });

    const windowRect = computeTabSlotWindowRect({
      x: 42,
      y: 38,
      absoluteX: 54,
      absoluteY: 798,
      containerWidth: 320,
      containerHeight: 72,
      tabs: ["threads", "pullRequests", "issues", "settings"],
      targetTab: "threads",
      leadingInset: 8,
      trailingInset: 8,
    });
    // Container origin is (54 - 42, 798 - 38) = (12, 760); slot 0 starts at x = 8 with width 76.
    expect(windowRect).toEqual({ x: 20, y: 760, width: 76, height: 72 });
  });

  it("computes the exact window rect for the vertical Android rail", () => {
    const windowRect = computeTabSlotWindowRect({
      x: 30,
      y: 140,
      absoluteX: 30,
      absoluteY: 140,
      containerWidth: 72,
      containerHeight: 500,
      tabs: ["threads", "pullRequests", "issues", "settings"],
      targetTab: "threads",
      orientation: "vertical",
      topInset: 100,
    });
    expect(windowRect).toEqual({ x: 0, y: 100, width: 72, height: 100 });
  });
});

describe("configureTabSlotLongPressPanGesture (Android crash regression)", () => {
  it("configures a pure JS-thread Pan gesture that stays active outside the tab bar", () => {
    const onStart = vi.fn();
    const onUpdate = vi.fn();
    const onEnd = vi.fn();
    const onFinalize = vi.fn();

    const gesture = configureTabSlotLongPressPanGesture(new RecordedPanGesture(), {
      onStart,
      onUpdate,
      onEnd,
      onFinalize,
    });

    expect(gesture.config.runOnJS).toBe(true);
    expect(gesture.config.shouldCancelWhenOutside).toBe(false);
    expect(gesture.config.cancelsTouchesInView).toBe(true);
    expect(gesture.config.activateAfterLongPress).toBe(TAB_SLOT_LONG_PRESS_DURATION_MS);
    expect(gesture.config.minDist).toBeGreaterThanOrEqual(1_000);

    gesture.callbacks.onStart?.({ x: 40, y: 30, absoluteX: 52, absoluteY: 790 });
    gesture.callbacks.onUpdate?.({ x: 40, y: -60, absoluteX: 52, absoluteY: 700 });
    gesture.callbacks.onEnd?.({ x: 40, y: -110, absoluteX: 52, absoluteY: 650 }, true);
    gesture.callbacks.onFinalize?.({ x: 40, y: -110, absoluteX: 52, absoluteY: 650 }, true);

    expect(onStart).toHaveBeenCalledWith({ x: 40, y: 30, absoluteX: 52, absoluteY: 790 });
    expect(onUpdate).toHaveBeenCalledWith({ x: 40, y: -60, absoluteX: 52, absoluteY: 700 });
    expect(onEnd).toHaveBeenCalledWith({ x: 40, y: -110, absoluteX: 52, absoluteY: 650 }, true);
    expect(onFinalize).toHaveBeenCalledWith(
      { x: 40, y: -110, absoluteX: 52, absoluteY: 650 },
      true,
    );
  });

  it("never composes Gesture.Native() or Gesture.Simultaneous() in useTabSlotLongPressGesture.ts", () => {
    const source = NodeFS.readFileSync(
      NodePath.join(WORKSPACE_DIR, "useTabSlotLongPressGesture.ts"),
      "utf8",
    );
    const codeOnly = source.replace(/\/\*[\s\S]*?\*\/|\/\/.*$/gm, "");
    expect(codeOnly).toContain("configureTabSlotLongPressPanGesture(Gesture.Pan()");
    expect(codeOnly).not.toContain("Gesture.Native");
    expect(codeOnly).not.toContain("Gesture.Simultaneous");
  });
});
