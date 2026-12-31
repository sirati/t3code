import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import { describe, expect, it } from "vite-plus/test";
import {
  dispatchThreadViewPopupGestureRelease,
  dispatchThreadViewPopupPointerMove,
  registerThreadViewPopupGestureController,
} from "./threadViewPopupController";
import {
  computeThreadViewPopupFrame,
  getThreadViewPopupActions,
  resolvePopupMenuHit,
  resolvePopupReleaseOutcome,
  viewPopupTargetId,
  type PopupPoint,
  type ThreadViewPopupTargetBox,
} from "./threadViewPopupGeometry";

const WORKSPACE_DIR = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const MOBILE_SRC_DIR = NodePath.resolve(WORKSPACE_DIR, "../../..");

const SAMPLE_TARGETS: ReadonlyArray<ThreadViewPopupTargetBox> = [
  {
    target: { kind: "edit-current", id: "action:edit-current" },
    rect: { x: 20, y: 500, width: 100, height: 40 },
  },
  {
    target: { kind: "new-view", id: "action:new-view" },
    rect: { x: 130, y: 500, width: 100, height: 40 },
  },
  {
    target: { kind: "view", id: viewPopupTargetId("default"), viewId: "default" },
    rect: { x: 20, y: 552, width: 210, height: 44 },
  },
  {
    target: { kind: "view", id: viewPopupTargetId("view-mailbox"), viewId: "view-mailbox" },
    rect: { x: 20, y: 600, width: 210, height: 44 },
  },
  {
    target: { kind: "view", id: viewPopupTargetId("view-reviews"), viewId: "view-reviews" },
    rect: { x: 20, y: 648, width: 210, height: 44 },
  },
];

describe("computeThreadViewPopupFrame", () => {
  it("anchors directly above the Chats tab slot and clamps safely within horizontal insets", () => {
    const frame = computeThreadViewPopupFrame({
      anchor: {
        rect: { x: 0, y: 760, width: 96, height: 80 },
        placement: "above",
      },
      windowWidth: 412,
      windowHeight: 892,
      insets: { top: 44, bottom: 24, left: 0, right: 0 },
    });

    // Clamped to left screen margin (12) instead of going off-screen left.
    expect(frame.left).toBe(12);
    // Positioned 10dp above the tab bar top (892 - 760 + 10 = 142).
    expect(frame.bottom).toBe(142);
    expect(frame.top).toBeUndefined();
    expect(frame.width).toBe(228);
    expect(frame.maxHeight).toBe(892 - 56 - 142);
  });

  it("anchors to the right of an Android vertical navigation rail", () => {
    const frame = computeThreadViewPopupFrame({
      anchor: {
        rect: { x: 0, y: 200, width: 72, height: 52 },
        placement: "right",
      },
      windowWidth: 900,
      windowHeight: 700,
      insets: { top: 24, bottom: 16, left: 0, right: 0 },
      estimatedHeight: 200,
    });

    expect(frame.left).toBe(82);
    expect(frame.bottom).toBeUndefined();
    expect(frame.top).toBe(126);
  });
});

describe("getThreadViewPopupActions (icon-only header buttons)", () => {
  it("defines icon-only Edit current view (pencil) and New view (plus.square) with no visible text", () => {
    const customActions = getThreadViewPopupActions(true);
    expect(customActions).toEqual([
      {
        kind: "edit-current",
        id: "action:edit-current",
        testID: "thread-view-popup-edit-current",
        symbolName: "pencil",
        visibleLabel: null,
        disabled: false,
      },
      {
        kind: "new-view",
        id: "action:new-view",
        testID: "thread-view-popup-new-view",
        symbolName: "plus.square",
        visibleLabel: null,
        disabled: false,
      },
    ]);

    const defaultActions = getThreadViewPopupActions(false);
    expect(defaultActions[0].disabled).toBe(true);
    expect(defaultActions[1].disabled).toBe(false);
  });

  it("wires icon-only accessibility labels, Android IconSquarePlus mapping, and modal-free overlays", () => {
    const popupSource = NodeFS.readFileSync(
      NodePath.join(WORKSPACE_DIR, "ThreadViewPopupMenu.tsx"),
      "utf8",
    );
    const switcherSource = NodeFS.readFileSync(
      NodePath.join(WORKSPACE_DIR, "ThreadViewSwitcherSheet.tsx"),
      "utf8",
    );
    const androidSymbolSource = NodeFS.readFileSync(
      NodePath.join(MOBILE_SRC_DIR, "components/ui/AppSymbol.android.tsx"),
      "utf8",
    );

    expect(popupSource).toContain("accessibilityLabel={gt`Edit current view`}");
    expect(popupSource).toContain("accessibilityLabel={gt`New view`}");
    expect(popupSource).toContain("getThreadViewPopupActions(canEditCurrent)");
    expect(popupSource).not.toContain("<Modal");

    // Ensure neither action button renders any <Text> child (strictly icon-only).
    const actionHeaderMatch = popupSource.match(
      /onLayout=\{handleActionRowLayout\}[\s\S]*?<\/View>\s*<View collapsable=\{false\} onLayout=\{handleListContainerLayout\}/,
    );
    expect(actionHeaderMatch).not.toBeNull();
    expect(actionHeaderMatch?.[0]).not.toContain("<Text");

    expect(androidSymbolSource).toContain('"plus.square": IconSquarePlus');
    expect(switcherSource).not.toContain("<Modal");
    expect(switcherSource).not.toContain("<SafeAreaProvider");
  });
});

describe("resolvePopupMenuHit", () => {
  it("highlights each view item as the finger swipes straight up from the Chats tab", () => {
    // Still resting on the Chats tab below the menu -> no hit.
    expect(resolvePopupMenuHit({ x: 50, y: 780 }, SAMPLE_TARGETS)).toBeNull();

    // Swiping up through the stacked views.
    expect(resolvePopupMenuHit({ x: 60, y: 670 }, SAMPLE_TARGETS)).toEqual({
      kind: "view",
      id: "view:view-reviews",
      viewId: "view-reviews",
    });
    expect(resolvePopupMenuHit({ x: 60, y: 620 }, SAMPLE_TARGETS)).toEqual({
      kind: "view",
      id: "view:view-mailbox",
      viewId: "view-mailbox",
    });
    expect(resolvePopupMenuHit({ x: 60, y: 572 }, SAMPLE_TARGETS)).toEqual({
      kind: "view",
      id: "view:default",
      viewId: "default",
    });
  });

  it("highlights icon-only edit-current and new-view targets distinctly and skips disabled edit-current", () => {
    expect(resolvePopupMenuHit({ x: 65, y: 520 }, SAMPLE_TARGETS)).toEqual({
      kind: "edit-current",
      id: "action:edit-current",
    });
    expect(resolvePopupMenuHit({ x: 185, y: 520 }, SAMPLE_TARGETS)).toEqual({
      kind: "new-view",
      id: "action:new-view",
    });

    const withDisabledEdit = SAMPLE_TARGETS.map((entry) =>
      entry.target.kind === "edit-current" ? { ...entry, disabled: true } : entry,
    );
    expect(resolvePopupMenuHit({ x: 65, y: 520 }, withDisabledEdit)).toBeNull();
    expect(resolvePopupMenuHit({ x: 185, y: 520 }, withDisabledEdit)).toEqual({
      kind: "new-view",
      id: "action:new-view",
    });
  });

  it("applies generous horizontal slop while swiping up slightly off-edge", () => {
    // 14px left of the menu card edge, within the Mailbox row vertical band.
    expect(resolvePopupMenuHit({ x: 6, y: 622 }, SAMPLE_TARGETS)).toEqual({
      kind: "view",
      id: "view:view-mailbox",
      viewId: "view-mailbox",
    });
    // Far outside horizontally -> no hit.
    expect(resolvePopupMenuHit({ x: 350, y: 622 }, SAMPLE_TARGETS)).toBeNull();
  });
});

describe("resolvePopupReleaseOutcome & live gesture controller bridge", () => {
  it("triggers the hovered view or action icon, or keeps menu open when released without a target", () => {
    expect(
      resolvePopupReleaseOutcome({
        kind: "view",
        id: "view:view-mailbox",
        viewId: "view-mailbox",
      }),
    ).toEqual({ action: "select-view", viewId: "view-mailbox" });

    expect(
      resolvePopupReleaseOutcome({
        kind: "edit-current",
        id: "action:edit-current",
      }),
    ).toEqual({ action: "edit-current" });

    expect(
      resolvePopupReleaseOutcome({
        kind: "new-view",
        id: "action:new-view",
      }),
    ).toEqual({ action: "new-view" });

    expect(resolvePopupReleaseOutcome(null)).toEqual({ action: "keep-open" });
  });

  it("routes continuous hold-and-swipe-up pointer updates and releases through the controller", () => {
    const hoveredSequence: Array<string | null> = [];
    const outcomes: Array<ReturnType<typeof resolvePopupReleaseOutcome>> = [];
    let latestPoint: PopupPoint | null = null;

    const unregister = registerThreadViewPopupGestureController({
      onPointerMove: (point) => {
        latestPoint = point;
        hoveredSequence.push(resolvePopupMenuHit(point, SAMPLE_TARGETS)?.id ?? null);
      },
      onGestureRelease: (point) => {
        const finalHit = resolvePopupMenuHit(point ?? latestPoint, SAMPLE_TARGETS);
        outcomes.push(resolvePopupReleaseOutcome(finalHit));
      },
    });

    try {
      // Swipe up from tab trigger -> Reviews -> Mailbox -> release on Mailbox.
      dispatchThreadViewPopupPointerMove({ x: 60, y: 780 });
      dispatchThreadViewPopupPointerMove({ x: 60, y: 670 });
      dispatchThreadViewPopupPointerMove({ x: 60, y: 620 });
      dispatchThreadViewPopupGestureRelease({ x: 60, y: 620 }, false);

      // Release on Edit current view icon.
      dispatchThreadViewPopupGestureRelease({ x: 65, y: 520 }, false);

      // Release on New view (plus-in-square) icon.
      dispatchThreadViewPopupGestureRelease({ x: 185, y: 520 }, false);

      // Release directly on the tab bar trigger without sliding onto any menu item.
      dispatchThreadViewPopupGestureRelease({ x: 60, y: 780 }, false);

      expect(hoveredSequence).toEqual([null, "view:view-reviews", "view:view-mailbox"]);
      expect(outcomes).toEqual([
        { action: "select-view", viewId: "view-mailbox" },
        { action: "edit-current" },
        { action: "new-view" },
        { action: "keep-open" },
      ]);
    } finally {
      unregister();
    }

    // After unregistering (e.g. backdrop tap dismiss), further events are ignored.
    dispatchThreadViewPopupGestureRelease({ x: 60, y: 620 }, false);
    expect(outcomes).toHaveLength(4);
  });
});
