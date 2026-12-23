import { describe, expect, it } from "vite-plus/test";
import { isTouchInsideTabSlot } from "./mobileTabLongPress";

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
