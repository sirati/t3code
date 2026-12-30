import type { LegendListRef, LegendListState } from "@legendapp/list/react-native";
import {
  memo,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
  type RefObject,
} from "react";
import { View, type NativeScrollEvent, type NativeSyntheticEvent } from "react-native";
import {
  usePanGesture,
  useSimultaneousGestures,
  type NativeGesture,
} from "react-native-gesture-handler";
import { useStableCallback } from "../../lib/useStableCallback";
import {
  analyzeThreadListShelves,
  areCollapsedShelvesVisibleInViewport,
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

const THREAD_LIST_SHELF_SPACER_KEY = "list-shelf-spacer";

export interface ThreadListShelfSpacerItem {
  readonly type: "list-shelf-spacer";
  readonly key: typeof THREAD_LIST_SHELF_SPACER_KEY;
}

const SHELF_SPACER_ITEM: ThreadListShelfSpacerItem = {
  type: "list-shelf-spacer",
  key: THREAD_LIST_SHELF_SPACER_KEY,
};

const REVEAL_PAN_FAIL_OFFSET_X: [number, number] = [-12, 12];

/** Places a single anchor spacer right before the first shelf header. */
function insertThreadListShelfSpacer<T extends { readonly type: string }>(
  items: ReadonlyArray<T>,
): ReadonlyArray<T | ThreadListShelfSpacerItem> {
  const firstShelfIndex = items.findIndex(isThreadListShelfHeaderItem);
  if (firstShelfIndex < 0) return items;
  return [...items.slice(0, firstShelfIndex), SHELF_SPACER_ITEM, ...items.slice(firstShelfIndex)];
}

export interface ThreadListShelfAnchorStore {
  readonly getSnapshot: () => number;
  readonly subscribe: (listener: () => void) => () => void;
  readonly setHeight: (height: number) => void;
}

function createThreadListShelfAnchorStore(): ThreadListShelfAnchorStore {
  let height = 0;
  const listeners = new Set<() => void>();
  return {
    getSnapshot: () => height,
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    setHeight: (nextHeight) => {
      if (nextHeight === height) return;
      height = nextHeight;
      for (const listener of listeners) listener();
    },
  };
}

function applyShelfSpacerHeight(
  syncingRef: RefObject<boolean>,
  store: ThreadListShelfAnchorStore,
  list: LegendListRef,
  measuredSpacer: number | undefined,
  nextHeight: number,
): void {
  syncingRef.current = true;
  try {
    store.setHeight(nextHeight);
    if (measuredSpacer !== nextHeight) {
      list.setItemSize(THREAD_LIST_SHELF_SPACER_KEY, { width: 0, height: nextHeight });
    }
  } finally {
    syncingRef.current = false;
  }
}

function measureShelvesItemsHeight(
  state: LegendListState,
  spacerIndex: number,
  estimatedItemSize: number,
): number {
  const firstShelfIndex = spacerIndex + 1;
  const lastIndex = state.data.length - 1;
  if (firstShelfIndex > lastIndex) return 0;
  const firstShelfPosition = state.positionAtIndex(firstShelfIndex);
  const lastPosition = state.positionAtIndex(lastIndex);
  const lastKnownSize = state.sizeAtIndex(lastIndex);
  let lastSize: number;
  if (lastKnownSize !== undefined && Number.isFinite(lastKnownSize)) {
    lastSize = lastKnownSize;
  } else {
    const lastItem = state.data[lastIndex] as { readonly type?: string } | undefined;
    const avg = lastItem?.type ? state.getAverageItemSizes()[lastItem.type]?.average : undefined;
    lastSize = avg !== undefined && Number.isFinite(avg) ? Math.round(avg) : estimatedItemSize;
  }
  if (
    firstShelfPosition !== undefined &&
    lastPosition !== undefined &&
    Number.isFinite(firstShelfPosition) &&
    Number.isFinite(lastPosition)
  ) {
    return Math.max(0, lastPosition + lastSize - firstShelfPosition);
  }
  return Math.max(0, lastIndex - spacerIndex) * estimatedItemSize;
}

function readScrollOffset(state: LegendListState, fallback: number): number {
  return Number.isFinite(state.scroll) ? state.scroll : fallback;
}

export function useThreadListShelfAnchor<
  T extends { readonly type: string; readonly expanded?: boolean },
>(input: {
  readonly items: ReadonlyArray<T>;
  readonly searching: boolean;
  readonly resetKey: string;
  readonly listRef: RefObject<LegendListRef | null>;
  readonly listMounted: boolean;
  readonly estimatedItemSize: number;
  readonly nativeTopInset: number;
  readonly paddingTop: number;
  readonly paddingBottom: number;
  readonly nativeBottomInset?: number;
  readonly headerSize?: number;
  readonly scrollGesture: NativeGesture;
}): {
  readonly items: ReadonlyArray<T | ThreadListShelfSpacerItem>;
  readonly store: ThreadListShelfAnchorStore;
  readonly sync: () => void;
  readonly gesture: ReturnType<typeof useSimultaneousGestures>;
  readonly onScroll: (event: NativeSyntheticEvent<NativeScrollEvent>) => void;
  readonly onScrollBeginDrag: (event: NativeSyntheticEvent<NativeScrollEvent>) => void;
} {
  const {
    items: baseItems,
    searching,
    resetKey,
    listRef,
    listMounted,
    estimatedItemSize,
    nativeTopInset,
    paddingTop,
    paddingBottom,
    nativeBottomInset = 0,
    headerSize: fixedHeaderSize,
    scrollGesture,
  } = input;

  const summary = analyzeThreadListShelves(baseItems, { searching });
  const [store] = useState(createThreadListShelfAnchorStore);
  const [revealed, setRevealed] = useState(false);
  const [listOverflowsViewport, setListOverflowsViewport] = useState(false);
  const [lastResetKey, setLastResetKey] = useState(resetKey);
  const [lastAllShelvesCollapsed, setLastAllShelvesCollapsed] = useState(
    summary.allShelvesCollapsed,
  );
  if (lastResetKey !== resetKey) {
    setLastResetKey(resetKey);
    if (revealed) setRevealed(false);
    if (listOverflowsViewport) setListOverflowsViewport(false);
  }
  if (lastAllShelvesCollapsed !== summary.allShelvesCollapsed) {
    setLastAllShelvesCollapsed(summary.allShelvesCollapsed);
    if (revealed) setRevealed(false);
  }

  const shelvesHidden = shouldHideCollapsedShelvesFromList({
    summary,
    listOverflowsViewport,
    revealed,
  });

  const items = useMemo((): ReadonlyArray<T | ThreadListShelfSpacerItem> => {
    if (shelvesHidden) {
      return sliceVisibleThreadListItems(baseItems, summary.firstShelfIndex, true);
    }
    return insertThreadListShelfSpacer(baseItems);
  }, [baseItems, shelvesHidden, summary.firstShelfIndex]);

  const syncingRef = useRef(false);
  const measuredHeaderSizeRef = useRef<number | undefined>(undefined);
  const firstShelfOffsetRef = useRef(0);
  const lastScrollOffsetRef = useRef(-nativeTopInset);
  const prevResetKeyRef = useRef(resetKey);
  const prevAllShelvesCollapsedRef = useRef(summary.allShelvesCollapsed);

  const panActiveRef = useRef(false);
  const armedAtBottomRef = useRef(false);
  const scrollDragArmedAtBottomRef = useRef(false);
  const triggeredRevealInPanRef = useRef(false);
  const lastPanTranslationYRef = useRef(0);
  const pendingScrollToRevealedRef = useRef(false);
  const revealScrollInFlightRef = useRef(false);
  const revealScrollTokenRef = useRef(0);

  const isCurrentlyAtBottom = useStableCallback((): boolean => {
    const state = listRef.current?.getState();
    if (!state) return false;
    return isAtThreadListBottom({
      scrollOffset: readScrollOffset(state, lastScrollOffsetRef.current),
      contentLength: state.contentLength,
      scrollLength: state.scrollLength,
      nativeTopInset,
    });
  });

  const sync = useStableCallback(() => {
    if (syncingRef.current) return;
    const list = listRef.current;
    if (!list) return;
    if (!listMounted || !summary.hasShelves) {
      store.setHeight(0);
      firstShelfOffsetRef.current = 0;
      if (listOverflowsViewport) setListOverflowsViewport(false);
      return;
    }
    const state = list.getState();
    if (!(state.scrollLength > 0)) return;

    const spacerIndex = state.indexByKey(THREAD_LIST_SHELF_SPACER_KEY);
    const stateHasSpacer = spacerIndex !== undefined;
    if (!stateHasSpacer && !shelvesHidden) return;

    let spacerInContent = 0;
    let shelvesItemsHeight = 0;
    let activeItemsHeight = 0;
    let measuredSpacer: number | undefined;
    if (stateHasSpacer) {
      measuredSpacer = state.sizes.get(THREAD_LIST_SHELF_SPACER_KEY);
      const spacerStart = state.positionAtIndex(spacerIndex);
      const nextItemStart = state.positionAtIndex(spacerIndex + 1);
      spacerInContent =
        measuredSpacer !== undefined
          ? measuredSpacer
          : spacerStart !== undefined && nextItemStart !== undefined
            ? Math.max(0, nextItemStart - spacerStart)
            : estimatedItemSize;
      activeItemsHeight =
        spacerStart !== undefined && Number.isFinite(spacerStart) ? Math.max(0, spacerStart) : 0;
      shelvesItemsHeight = measureShelvesItemsHeight(state, spacerIndex, estimatedItemSize);
    }

    const effectiveHeaderSize =
      fixedHeaderSize !== undefined ? fixedHeaderSize : measuredHeaderSizeRef.current;
    const metrics = computeThreadListShelfMetrics({
      scrollLength: state.scrollLength,
      contentLength: state.contentLength,
      spacerInContent,
      shelvesItemsHeight,
      activeItemsHeight,
      nativeTopInset,
      paddingTop,
      paddingBottom,
      nativeBottomInset,
      ...(effectiveHeaderSize === undefined ? {} : { headerSize: effectiveHeaderSize }),
      allShelvesCollapsed: summary.allShelvesCollapsed,
      shelvesHidden: !stateHasSpacer,
    });

    const previousFirstShelfOffset = firstShelfOffsetRef.current;
    if (stateHasSpacer) {
      firstShelfOffsetRef.current = metrics.firstShelfOffset;
    }

    if (metrics.listOverflowsViewport !== listOverflowsViewport) {
      if (
        metrics.listOverflowsViewport &&
        summary.allShelvesCollapsed &&
        !revealed &&
        stateHasSpacer &&
        previousFirstShelfOffset > 0 &&
        areCollapsedShelvesVisibleInViewport({
          scrollOffset: readScrollOffset(state, lastScrollOffsetRef.current),
          firstShelfOffset: previousFirstShelfOffset,
          scrollLength: state.scrollLength,
        })
      ) {
        setRevealed(true);
      } else if (!metrics.listOverflowsViewport && revealed) {
        setRevealed(false);
      }
      setListOverflowsViewport(metrics.listOverflowsViewport);
    }

    if (!stateHasSpacer) {
      store.setHeight(0);
      return;
    }

    const nextHeight = metrics.spacerHeight;
    if (measuredSpacer === nextHeight && store.getSnapshot() === nextHeight) return;
    applyShelfSpacerHeight(syncingRef, store, list, measuredSpacer, nextHeight);
  });

  const flushPendingRevealScroll = useStableCallback(() => {
    if (!pendingScrollToRevealedRef.current || panActiveRef.current || shelvesHidden) return;
    pendingScrollToRevealedRef.current = false;
    sync();
    const list = listRef.current;
    if (!list) {
      revealScrollInFlightRef.current = false;
      return;
    }
    const token = ++revealScrollTokenRef.current;
    revealScrollInFlightRef.current = true;
    void list.scrollToEnd({ animated: true }).finally(() => {
      if (revealScrollTokenRef.current === token) {
        revealScrollInFlightRef.current = false;
      }
    });
  });

  const triggerReveal = useStableCallback(() => {
    if (!shelvesHidden) return;
    pendingScrollToRevealedRef.current = true;
    revealScrollInFlightRef.current = true;
    setRevealed(true);
  });

  const handlePanBegin = useStableCallback(() => {
    panActiveRef.current = true;
    lastPanTranslationYRef.current = 0;
    triggeredRevealInPanRef.current = false;
    armedAtBottomRef.current = shelvesHidden && isCurrentlyAtBottom();
  });

  const handlePanUpdate = useStableCallback(
    (event: {
      readonly translationX: number;
      readonly translationY: number;
      readonly velocityY: number;
    }) => {
      lastPanTranslationYRef.current = event.translationY;
      if (
        !triggeredRevealInPanRef.current &&
        shelvesHidden &&
        shouldRevealCollapsedShelvesOnSwipe({
          armedAtBottom: armedAtBottomRef.current,
          translationX: event.translationX,
          translationY: event.translationY,
          velocityY: event.velocityY,
          phase: "update",
        })
      ) {
        triggeredRevealInPanRef.current = true;
        triggerReveal();
      }
    },
  );

  const handlePanDeactivate = useStableCallback(
    (event: {
      readonly canceled: boolean;
      readonly translationX: number;
      readonly translationY: number;
      readonly velocityY: number;
    }) => {
      lastPanTranslationYRef.current = event.translationY;
      if (
        !event.canceled &&
        !triggeredRevealInPanRef.current &&
        shelvesHidden &&
        shouldRevealCollapsedShelvesOnSwipe({
          armedAtBottom: armedAtBottomRef.current,
          translationX: event.translationX,
          translationY: event.translationY,
          velocityY: event.velocityY,
          phase: "release",
        })
      ) {
        triggeredRevealInPanRef.current = true;
        triggerReveal();
      }
    },
  );

  const handlePanFinalize = useStableCallback(() => {
    panActiveRef.current = false;
    armedAtBottomRef.current = false;
    if (triggeredRevealInPanRef.current || pendingScrollToRevealedRef.current) {
      if (triggeredRevealInPanRef.current && lastPanTranslationYRef.current >= 0) {
        pendingScrollToRevealedRef.current = false;
        revealScrollInFlightRef.current = false;
        const state = listRef.current?.getState();
        if (
          state &&
          summary.allShelvesCollapsed &&
          revealed &&
          listOverflowsViewport &&
          firstShelfOffsetRef.current > 0 &&
          shouldHideRevealedCollapsedShelves({
            scrollOffset: readScrollOffset(state, lastScrollOffsetRef.current),
            firstShelfOffset: firstShelfOffsetRef.current,
            scrollLength: state.scrollLength,
            nativeTopInset,
            revealScrollInFlight: false,
          })
        ) {
          setRevealed(false);
        }
      } else {
        flushPendingRevealScroll();
      }
    }
    triggeredRevealInPanRef.current = false;
  });

  // Keep enabled independent of `revealed` so toggling revealed mid-drag never cancels the active pan.
  const canSwipeReveal =
    summary.allShelvesCollapsed && listOverflowsViewport && summary.firstShelfIndex > 0;
  const revealPanGesture = usePanGesture({
    enabled: canSwipeReveal,
    runOnJS: true,
    disableReanimated: true,
    cancelsTouchesInView: false,
    enableTrackpadTwoFingerGesture: true,
    activeOffsetY: -12,
    failOffsetY: 12,
    failOffsetX: REVEAL_PAN_FAIL_OFFSET_X,
    onBegin: handlePanBegin,
    onUpdate: handlePanUpdate,
    onDeactivate: handlePanDeactivate,
    onFinalize: handlePanFinalize,
  });
  const gesture = useSimultaneousGestures(scrollGesture, revealPanGesture);

  const onScrollBeginDrag = useStableCallback((event: NativeSyntheticEvent<NativeScrollEvent>) => {
    const { contentOffset, contentSize, layoutMeasurement } = event.nativeEvent;
    lastScrollOffsetRef.current = contentOffset.y;
    revealScrollTokenRef.current += 1;
    revealScrollInFlightRef.current = false;
    if (!panActiveRef.current) {
      pendingScrollToRevealedRef.current = false;
    }
    scrollDragArmedAtBottomRef.current =
      shelvesHidden &&
      isAtThreadListBottom({
        scrollOffset: contentOffset.y,
        contentLength: contentSize.height,
        scrollLength: layoutMeasurement.height,
        nativeTopInset,
      });
  });

  const onScroll = useStableCallback((event: NativeSyntheticEvent<NativeScrollEvent>) => {
    const { contentOffset, contentSize, layoutMeasurement } = event.nativeEvent;
    lastScrollOffsetRef.current = contentOffset.y;
    if (
      shelvesHidden &&
      shouldRevealCollapsedShelvesOnOverscroll({
        armedAtBottom: scrollDragArmedAtBottomRef.current,
        scrollOffset: contentOffset.y,
        contentLength: contentSize.height,
        scrollLength: layoutMeasurement.height,
        nativeTopInset,
      })
    ) {
      scrollDragArmedAtBottomRef.current = false;
      triggerReveal();
      return;
    }
    if (
      summary.allShelvesCollapsed &&
      revealed &&
      listOverflowsViewport &&
      firstShelfOffsetRef.current > 0 &&
      shouldHideRevealedCollapsedShelves({
        scrollOffset: contentOffset.y,
        firstShelfOffset: firstShelfOffsetRef.current,
        scrollLength: layoutMeasurement.height,
        nativeTopInset,
        revealScrollInFlight: revealScrollInFlightRef.current,
      })
    ) {
      setRevealed(false);
    }
  });

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- flushes the reveal scroll and resets scroll to rest when the user collapses the last expanded shelf on a short list
  useLayoutEffect(() => {
    const resetChanged = prevResetKeyRef.current !== resetKey;
    const wasAllShelvesCollapsed = prevAllShelvesCollapsedRef.current;
    prevResetKeyRef.current = resetKey;
    prevAllShelvesCollapsedRef.current = summary.allShelvesCollapsed;

    if (resetChanged) {
      pendingScrollToRevealedRef.current = false;
      revealScrollInFlightRef.current = false;
      firstShelfOffsetRef.current = 0;
      return;
    }
    if (!shelvesHidden && pendingScrollToRevealedRef.current && !panActiveRef.current) {
      flushPendingRevealScroll();
      return;
    }
    const state = listRef.current?.getState();
    if (
      state &&
      shouldScrollToRestAfterCollapsingShelves({
        wasAllShelvesCollapsed,
        allShelvesCollapsed: summary.allShelvesCollapsed,
        listOverflowsViewport,
        scrollOffset: readScrollOffset(state, lastScrollOffsetRef.current),
        nativeTopInset,
      })
    ) {
      void listRef.current?.scrollToOffset({ offset: -nativeTopInset, animated: true });
    }
  }, [
    flushPendingRevealScroll,
    listOverflowsViewport,
    listRef,
    nativeTopInset,
    resetKey,
    shelvesHidden,
    summary.allShelvesCollapsed,
  ]);

  const layoutSyncKey = `${nativeTopInset}:${nativeBottomInset}:${paddingTop}:${paddingBottom}:${summary.allShelvesCollapsed}:${shelvesHidden}:${resetKey}`;

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- re-syncs shelf spacer and overflow metrics after insets, padding, or shelf visibility change
  useLayoutEffect(() => {
    if (!(layoutSyncKey.length > 0) || !listMounted || !summary.hasShelves) return;
    let disposed = false;
    queueMicrotask(() => {
      if (!disposed) sync();
    });
    return () => {
      disposed = true;
    };
  }, [layoutSyncKey, listMounted, summary.hasShelves, sync]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- subscribes to LegendList size changes so the shelf spacer tracks viewport and content height without per-frame scroll work
  useLayoutEffect(() => {
    if (!listMounted || !summary.hasShelves) {
      store.setHeight(0);
      firstShelfOffsetRef.current = 0;
      return;
    }
    const state = listRef.current?.getState();
    if (!state) return;
    let pending = false;
    let disposed = false;
    // LegendList publishes size signals inside its layout batch. Resize after the batch completes.
    const scheduleSync = () => {
      if (pending || syncingRef.current) return;
      pending = true;
      queueMicrotask(() => {
        pending = false;
        if (!disposed) sync();
      });
    };
    scheduleSync();
    const stops = [
      state.listen("totalSize", scheduleSync),
      state.listen("headerSize", (value) => {
        measuredHeaderSizeRef.current = value;
        scheduleSync();
      }),
      state.listen("footerSize", scheduleSync),
    ];
    return () => {
      disposed = true;
      for (const stop of stops) stop();
    };
  }, [listMounted, listRef, store, summary.hasShelves, sync]);

  return { items, store, sync, gesture, onScroll, onScrollBeginDrag };
}

export const ThreadListShelfSpacer = memo(function ThreadListShelfSpacer(props: {
  readonly store: ThreadListShelfAnchorStore;
}) {
  const height = useSyncExternalStore(props.store.subscribe, props.store.getSnapshot);
  return (
    <View
      accessible={false}
      accessibilityElementsHidden
      importantForAccessibility="no-hide-descendants"
      pointerEvents="none"
      style={{ height }}
    />
  );
});
