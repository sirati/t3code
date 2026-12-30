import { describe, expect, it } from "vite-plus/test";
import {
  analyzeThreadListShelves,
  areCollapsedShelvesVisibleInViewport,
  COLLAPSED_SHELVES_REVEAL_SWIPE_PX,
  computeThreadListShelfMetrics,
  isAtThreadListBottom,
  isThreadListShelfHeaderItem,
  shouldHideCollapsedShelvesFromList,
  shouldHideRevealedCollapsedShelves,
  shouldRevealCollapsedShelvesOnOverscroll,
  shouldRevealCollapsedShelvesOnSwipe,
  shouldScrollToRestAfterCollapsingShelves,
  sliceVisibleThreadListItems,
} from "./collapsedShelvesReveal";

type TestListItem =
  | { readonly type: "list-thread"; readonly key: string }
  | { readonly type: "list-show-more"; readonly key: string }
  | {
      readonly type:
        | "list-working-shelf"
        | "list-not-settled-shelf"
        | "list-snoozed-shelf"
        | "list-settled-shelf"
        | "list-other-workspaces-shelf"
        | "list-hidden-shelf";
      readonly key: string;
      readonly expanded: boolean;
    };

function threadItem(id: string): TestListItem {
  return { type: "list-thread", key: `list-thread:${id}` };
}

function shelfItem(
  type: Extract<TestListItem, { readonly expanded: boolean }>["type"],
  expanded = false,
): TestListItem {
  return { type, key: type, expanded };
}

describe("collapsedShelvesReveal", () => {
  describe("analyzeThreadListShelves", () => {
    it("recognizes all six shelf header types when collapsed", () => {
      const shelves: ReadonlyArray<TestListItem> = [
        shelfItem("list-working-shelf"),
        shelfItem("list-not-settled-shelf"),
        shelfItem("list-snoozed-shelf"),
        shelfItem("list-settled-shelf"),
        shelfItem("list-other-workspaces-shelf"),
        shelfItem("list-hidden-shelf"),
      ];
      for (const shelf of shelves) {
        expect(isThreadListShelfHeaderItem(shelf)).toBe(true);
      }

      const summary = analyzeThreadListShelves([threadItem("1"), ...shelves]);
      expect(summary).toEqual({
        firstShelfIndex: 1,
        hasShelves: true,
        allShelvesCollapsed: true,
      });
    });

    it("marks Inbox Zero (0 active threads, only collapsed shelves) as allShelvesCollapsed", () => {
      const summary = analyzeThreadListShelves([
        shelfItem("list-snoozed-shelf"),
        shelfItem("list-settled-shelf"),
      ]);
      expect(summary).toEqual({
        firstShelfIndex: 0,
        hasShelves: true,
        allShelvesCollapsed: true,
      });
      expect(
        shouldHideCollapsedShelvesFromList({
          summary,
          listOverflowsViewport: true,
          revealed: false,
        }),
      ).toBe(false);
    });

    it("disables below-fold hiding when any shelf is expanded and restores it when the last expanded shelf collapses", () => {
      const shelfTypes = [
        "list-working-shelf",
        "list-not-settled-shelf",
        "list-snoozed-shelf",
        "list-settled-shelf",
        "list-other-workspaces-shelf",
        "list-hidden-shelf",
      ] as const;

      for (const expandedType of shelfTypes) {
        const items = [
          threadItem("1"),
          ...shelfTypes.map((type) => shelfItem(type, type === expandedType)),
        ];
        const expandedSummary = analyzeThreadListShelves(items);
        expect(expandedSummary.allShelvesCollapsed, expandedType).toBe(false);
        expect(
          shouldHideCollapsedShelvesFromList({
            summary: expandedSummary,
            listOverflowsViewport: true,
            revealed: false,
          }),
        ).toBe(false);
      }

      const collapsedSummary = analyzeThreadListShelves([
        threadItem("1"),
        ...shelfTypes.map((type) => shelfItem(type, false)),
      ]);
      expect(collapsedSummary.allShelvesCollapsed).toBe(true);
      expect(
        shouldHideCollapsedShelvesFromList({
          summary: collapsedSummary,
          listOverflowsViewport: true,
          revealed: false,
        }),
      ).toBe(true);
    });

    it("keeps a collapsed shelf visible when it contains a route-pinned thread row", () => {
      const summary = analyzeThreadListShelves([
        threadItem("active-1"),
        shelfItem("list-settled-shelf", false),
        threadItem("selected-settled"),
      ]);
      expect(summary).toEqual({
        firstShelfIndex: 1,
        hasShelves: true,
        allShelvesCollapsed: false,
      });
    });

    it("bypasses below-fold hiding while searching", () => {
      const items = [threadItem("1"), shelfItem("list-settled-shelf", false)];
      const summary = analyzeThreadListShelves(items, { searching: true });
      expect(summary.allShelvesCollapsed).toBe(false);
      expect(
        shouldHideCollapsedShelvesFromList({
          summary,
          listOverflowsViewport: true,
          revealed: false,
        }),
      ).toBe(false);
    });
  });

  describe("short list layout", () => {
    it("places collapsed shelves strictly below the visible bottom edge for Inbox Zero", () => {
      const metrics = computeThreadListShelfMetrics({
        scrollLength: 700,
        contentLength: 16 + 0 + 0 + 64 + 100,
        spacerInContent: 0,
        shelvesItemsHeight: 64,
        activeItemsHeight: 0,
        nativeTopInset: 0,
        paddingTop: 0,
        paddingBottom: 100,
        headerSize: 16,
        allShelvesCollapsed: true,
        shelvesHidden: false,
      });

      expect(metrics.listOverflowsViewport).toBe(false);
      expect(metrics.spacerHeight).toBe(684);
      // At resting scrollY = 0, first shelf starts strictly at viewport bottom (0px visible).
      expect(metrics.firstShelfOffset).toBe(700);
      expect(
        areCollapsedShelvesVisibleInViewport({
          scrollOffset: 0,
          firstShelfOffset: metrics.firstShelfOffset,
          scrollLength: 700,
        }),
      ).toBe(false);
    });

    it("places collapsed shelves strictly below the visible bottom edge for a few active threads, including fractional viewports and iOS insets", () => {
      const androidMetrics = computeThreadListShelfMetrics({
        scrollLength: 700.4,
        contentLength: 16 + 144.2 + 0 + 96 + 100,
        spacerInContent: 0,
        shelvesItemsHeight: 96,
        activeItemsHeight: 144.2,
        nativeTopInset: 0,
        paddingTop: 0,
        paddingBottom: 100,
        headerSize: 16,
        allShelvesCollapsed: true,
        shelvesHidden: false,
      });

      expect(androidMetrics.listOverflowsViewport).toBe(false);
      expect(androidMetrics.spacerHeight).toBe(541);
      expect(androidMetrics.firstShelfOffset).toBeGreaterThanOrEqual(700.4);
      expect(
        areCollapsedShelvesVisibleInViewport({
          scrollOffset: 0,
          firstShelfOffset: androidMetrics.firstShelfOffset,
          scrollLength: 700.4,
        }),
      ).toBe(false);

      // Fixed-point stability after spacer grows to 541.
      const settledAndroidMetrics = computeThreadListShelfMetrics({
        scrollLength: 700.4,
        contentLength: 16 + 144.2 + 541 + 96 + 100,
        spacerInContent: 541,
        shelvesItemsHeight: 96,
        activeItemsHeight: 144.2,
        nativeTopInset: 0,
        paddingTop: 0,
        paddingBottom: 100,
        headerSize: 16,
        allShelvesCollapsed: true,
        shelvesHidden: false,
      });
      expect(settledAndroidMetrics.spacerHeight).toBe(541);

      // iOS sidebar with native top and bottom insets.
      const iosSidebarMetrics = computeThreadListShelfMetrics({
        scrollLength: 800,
        contentLength: 6 + 128 + 0 + 64 + 40 + 34,
        spacerInContent: 0,
        shelvesItemsHeight: 64,
        activeItemsHeight: 128,
        nativeTopInset: 60,
        paddingTop: 6,
        paddingBottom: 40,
        nativeBottomInset: 34,
        headerSize: 0,
        allShelvesCollapsed: true,
        shelvesHidden: false,
      });
      expect(iosSidebarMetrics.listOverflowsViewport).toBe(false);
      expect(iosSidebarMetrics.spacerHeight).toBe(606);
      // At iOS resting scrollOffset = -60, screenY = 740 - (-60) = 800 (0px visible).
      expect(
        areCollapsedShelvesVisibleInViewport({
          scrollOffset: -60,
          firstShelfOffset: iosSidebarMetrics.firstShelfOffset,
          scrollLength: 800,
        }),
      ).toBe(false);
    });

    it("anchors expanded shelves inside the bottom of a short viewport instead of hiding them below the fold", () => {
      const metrics = computeThreadListShelfMetrics({
        scrollLength: 700,
        contentLength: 16 + 144 + 0 + 200 + 100,
        spacerInContent: 0,
        shelvesItemsHeight: 200,
        activeItemsHeight: 144,
        nativeTopInset: 0,
        paddingTop: 0,
        paddingBottom: 100,
        headerSize: 16,
        allShelvesCollapsed: false,
        shelvesHidden: false,
      });

      expect(metrics.spacerHeight).toBe(240);
      expect(metrics.firstShelfOffset).toBe(400);
      expect(
        areCollapsedShelvesVisibleInViewport({
          scrollOffset: 0,
          firstShelfOffset: metrics.firstShelfOffset,
          scrollLength: 700,
        }),
      ).toBe(true);
    });

    it("scrolls back to resting top when collapsing the last expanded shelf on a scrolled short list", () => {
      expect(
        shouldScrollToRestAfterCollapsingShelves({
          wasAllShelvesCollapsed: false,
          allShelvesCollapsed: true,
          listOverflowsViewport: false,
          scrollOffset: 132,
          nativeTopInset: 0,
        }),
      ).toBe(true);

      expect(
        shouldScrollToRestAfterCollapsingShelves({
          wasAllShelvesCollapsed: false,
          allShelvesCollapsed: true,
          listOverflowsViewport: true,
          scrollOffset: 856,
          nativeTopInset: 0,
        }),
      ).toBe(false);

      expect(
        shouldScrollToRestAfterCollapsingShelves({
          wasAllShelvesCollapsed: true,
          allShelvesCollapsed: true,
          listOverflowsViewport: false,
          scrollOffset: 132,
          nativeTopInset: 0,
        }),
      ).toBe(false);
    });
  });

  describe("long list and borderline reveal lifecycle", () => {
    it("agrees on listOverflowsViewport whether shelves are hidden or mounted (no oscillation)", () => {
      // Borderline case: active items (656px) fit under 700px, but active + bottom clearance (756px) overflows.
      const withShelvesMounted = computeThreadListShelfMetrics({
        scrollLength: 700,
        contentLength: 16 + 640 + 44 + 64 + 100,
        spacerInContent: 44,
        shelvesItemsHeight: 64,
        activeItemsHeight: 640,
        nativeTopInset: 0,
        paddingTop: 0,
        paddingBottom: 100,
        headerSize: 16,
        allShelvesCollapsed: true,
        shelvesHidden: false,
      });
      const withShelvesHidden = computeThreadListShelfMetrics({
        scrollLength: 700,
        contentLength: 16 + 640 + 100,
        spacerInContent: 0,
        shelvesItemsHeight: 0,
        activeItemsHeight: 0,
        nativeTopInset: 0,
        paddingTop: 0,
        paddingBottom: 100,
        headerSize: 16,
        allShelvesCollapsed: true,
        shelvesHidden: true,
      });

      expect(withShelvesMounted.listOverflowsViewport).toBe(true);
      expect(withShelvesHidden.listOverflowsViewport).toBe(true);
      expect(withShelvesMounted.activeRestingHeight).toBe(756);
      expect(withShelvesHidden.activeRestingHeight).toBe(756);
      // When revealed on a borderline list, spacer keeps shelves off-screen at scrollY = 0.
      expect(withShelvesMounted.spacerHeight).toBe(44);
      expect(withShelvesMounted.firstShelfOffset).toBe(700);
    });

    it("omits collapsed shelves until revealed on a long list and reveals only on an intentional upward swipe while already at bottom", () => {
      const items = [
        threadItem("1"),
        threadItem("2"),
        shelfItem("list-working-shelf"),
        shelfItem("list-settled-shelf"),
      ];
      const summary = analyzeThreadListShelves(items);
      expect(
        shouldHideCollapsedShelvesFromList({
          summary,
          listOverflowsViewport: true,
          revealed: false,
        }),
      ).toBe(true);
      expect(sliceVisibleThreadListItems(items, summary.firstShelfIndex, true)).toEqual([
        threadItem("1"),
        threadItem("2"),
      ]);

      // Mid-list is not at bottom, so even a strong upward swipe will not reveal shelves.
      const atBottomMidList = isAtThreadListBottom({
        scrollOffset: 500,
        contentLength: 1556,
        scrollLength: 700,
        nativeTopInset: 0,
      });
      expect(atBottomMidList).toBe(false);
      expect(
        shouldRevealCollapsedShelvesOnSwipe({
          armedAtBottom: atBottomMidList,
          translationX: 0,
          translationY: -120,
          velocityY: -900,
          phase: "update",
        }),
      ).toBe(false);

      // Resting at the bottom of active threads arms the reveal gesture.
      const atBottom = isAtThreadListBottom({
        scrollOffset: 856,
        contentLength: 1556,
        scrollLength: 700,
        nativeTopInset: 0,
      });
      expect(atBottom).toBe(true);

      // Horizontal row swipe and downward drag never reveal collapsed shelves.
      expect(
        shouldRevealCollapsedShelvesOnSwipe({
          armedAtBottom: atBottom,
          translationX: -48,
          translationY: -30,
          phase: "update",
        }),
      ).toBe(false);
      expect(
        shouldRevealCollapsedShelvesOnSwipe({
          armedAtBottom: atBottom,
          translationX: 0,
          translationY: 40,
          phase: "update",
        }),
      ).toBe(false);

      // Deliberate upward drag or crisp upward flick while at bottom reveals collapsed shelves.
      expect(
        shouldRevealCollapsedShelvesOnSwipe({
          armedAtBottom: atBottom,
          translationX: -4,
          translationY: -COLLAPSED_SHELVES_REVEAL_SWIPE_PX,
          phase: "update",
        }),
      ).toBe(true);
      expect(
        shouldRevealCollapsedShelvesOnSwipe({
          armedAtBottom: atBottom,
          translationX: 0,
          translationY: -16,
          velocityY: -600,
          phase: "release",
        }),
      ).toBe(true);

      // iOS overscroll past bottom while armed also triggers reveal.
      expect(
        shouldRevealCollapsedShelvesOnOverscroll({
          armedAtBottom: true,
          scrollOffset: 856 + COLLAPSED_SHELVES_REVEAL_SWIPE_PX,
          contentLength: 1556,
          scrollLength: 700,
          nativeTopInset: 0,
        }),
      ).toBe(true);
    });

    it("hides revealed collapsed shelves again once scrolled cleanly back out of view", () => {
      // Long list: firstShelfOffset = 1456, scrollLength = 700 -> off-screen at scrollY <= 756, rehide <= 748.
      expect(
        shouldHideRevealedCollapsedShelves({
          scrollOffset: 740,
          firstShelfOffset: 1456,
          scrollLength: 700,
          nativeTopInset: 0,
          revealScrollInFlight: true,
        }),
      ).toBe(false);

      expect(
        shouldHideRevealedCollapsedShelves({
          scrollOffset: 856,
          firstShelfOffset: 1456,
          scrollLength: 700,
          nativeTopInset: 0,
          revealScrollInFlight: false,
        }),
      ).toBe(false);

      expect(
        shouldHideRevealedCollapsedShelves({
          scrollOffset: 748,
          firstShelfOffset: 1456,
          scrollLength: 700,
          nativeTopInset: 0,
          revealScrollInFlight: false,
        }),
      ).toBe(true);

      // Borderline list (firstShelfOffset = 700, scrollLength = 700): scrolling back to top (0) rehides cleanly.
      expect(
        shouldHideRevealedCollapsedShelves({
          scrollOffset: 20,
          firstShelfOffset: 700,
          scrollLength: 700,
          nativeTopInset: 0,
          revealScrollInFlight: false,
        }),
      ).toBe(false);

      expect(
        shouldHideRevealedCollapsedShelves({
          scrollOffset: 0,
          firstShelfOffset: 700,
          scrollLength: 700,
          nativeTopInset: 0,
          revealScrollInFlight: false,
        }),
      ).toBe(true);
    });
  });
});
