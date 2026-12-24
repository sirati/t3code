const COLLAPSED_SHELVES_BOTTOM_THRESHOLD_PX = 8;
export const COLLAPSED_SHELVES_REVEAL_SWIPE_PX = 28;
const COLLAPSED_SHELVES_REVEAL_FLICK_PX = 14;
const COLLAPSED_SHELVES_REVEAL_FLICK_VELOCITY = -450;
const COLLAPSED_SHELVES_REHIDE_HYSTERESIS_PX = 8;

export interface ThreadListShelvesSummary {
  readonly firstShelfIndex: number;
  readonly hasShelves: boolean;
  readonly allShelvesCollapsed: boolean;
}

export interface ThreadListShelfMetricsInput {
  readonly scrollLength: number;
  readonly contentLength: number;
  readonly spacerInContent: number;
  readonly shelvesItemsHeight: number;
  readonly activeItemsHeight: number;
  readonly nativeTopInset: number;
  readonly paddingTop: number;
  readonly paddingBottom: number;
  readonly nativeBottomInset?: number;
  readonly headerSize?: number;
  readonly allShelvesCollapsed: boolean;
  readonly shelvesHidden: boolean;
}

export interface ThreadListShelfMetrics {
  readonly availableHeight: number;
  readonly leadingContentHeight: number;
  readonly activeRestingHeight: number;
  readonly listOverflowsViewport: boolean;
  readonly spacerHeight: number;
  readonly firstShelfOffset: number;
}

export function isThreadListShelfHeaderItem(item: { readonly type: string }): boolean {
  return (
    item.type === "list-working-shelf" ||
    item.type === "list-not-settled-shelf" ||
    item.type === "list-snoozed-shelf" ||
    item.type === "list-settled-shelf" ||
    item.type === "list-other-workspaces-shelf" ||
    item.type === "list-hidden-shelf"
  );
}

/**
 * Summarizes trailing shelves in a thread list. `allShelvesCollapsed` is only true when not
 * searching, at least one shelf header exists, and every item from the first shelf onward is a
 * collapsed shelf header (no expanded shelves, show-more rows, or route-pinned shelf threads).
 */
export function analyzeThreadListShelves<
  T extends { readonly type: string; readonly expanded?: boolean },
>(items: ReadonlyArray<T>, options?: { readonly searching?: boolean }): ThreadListShelvesSummary {
  const firstShelfIndex = items.findIndex(isThreadListShelfHeaderItem);
  const hasShelves = firstShelfIndex >= 0;
  if (!hasShelves || options?.searching === true) {
    return { firstShelfIndex, hasShelves, allShelvesCollapsed: false };
  }
  for (let index = firstShelfIndex; index < items.length; index += 1) {
    const item = items[index];
    if (item === undefined || !isThreadListShelfHeaderItem(item) || item.expanded === true) {
      return { firstShelfIndex, hasShelves, allShelvesCollapsed: false };
    }
  }
  return { firstShelfIndex, hasShelves, allShelvesCollapsed: true };
}

/**
 * On overflowing lists whose trailing shelves are all collapsed, omit the collapsed shelves from
 * the scroll extent until the user is at the bottom and swipes up again so flings down active
 * threads stop cleanly before the shelves. Short lists (including Inbox Zero) keep shelves mounted
 * below the fold via the spacer so a swipe up tracks 1:1 under the finger.
 */
export function shouldHideCollapsedShelvesFromList(input: {
  readonly summary: ThreadListShelvesSummary;
  readonly listOverflowsViewport: boolean;
  readonly revealed: boolean;
}): boolean {
  return (
    input.summary.allShelvesCollapsed &&
    input.summary.firstShelfIndex > 0 &&
    input.listOverflowsViewport &&
    !input.revealed
  );
}

export function sliceVisibleThreadListItems<T>(
  items: ReadonlyArray<T>,
  firstShelfIndex: number,
  hideCollapsedShelves: boolean,
): ReadonlyArray<T> {
  if (!hideCollapsedShelves || firstShelfIndex <= 0) return items;
  return items.slice(0, firstShelfIndex);
}

export function computeThreadListShelfMetrics(
  input: ThreadListShelfMetricsInput,
): ThreadListShelfMetrics {
  if (!(input.scrollLength > 0)) {
    return {
      availableHeight: 0,
      leadingContentHeight: 0,
      activeRestingHeight: 0,
      listOverflowsViewport: false,
      spacerHeight: 0,
      firstShelfOffset: 0,
    };
  }
  const availableHeight = Math.max(0, input.scrollLength - input.nativeTopInset);
  const nativeBottomInset = input.nativeBottomInset ?? 0;
  const activeRestingHeight = input.shelvesHidden
    ? Math.max(0, input.contentLength)
    : Math.max(0, input.contentLength - input.spacerInContent - input.shelvesItemsHeight);
  const derivedHeaderOffset = Math.max(
    input.paddingTop,
    activeRestingHeight - input.activeItemsHeight - input.paddingBottom - nativeBottomInset,
  );
  const headerOffset =
    input.headerSize !== undefined ? input.headerSize + input.paddingTop : derivedHeaderOffset;
  const leadingContentHeight = Math.max(0, headerOffset + input.activeItemsHeight);
  const listOverflowsViewport = activeRestingHeight > availableHeight;

  let spacerHeight: number;
  if (input.shelvesHidden) {
    spacerHeight = 0;
  } else if (input.allShelvesCollapsed) {
    // Ceil so subpixel viewport heights never leave a 1px sliver peeking into view at rest.
    spacerHeight = Math.max(0, Math.ceil(availableHeight - leadingContentHeight));
  } else {
    const nonSpacerContent = Math.max(0, input.contentLength - input.spacerInContent);
    spacerHeight = Math.max(0, Math.floor(availableHeight - nonSpacerContent));
  }

  return {
    availableHeight,
    leadingContentHeight,
    activeRestingHeight,
    listOverflowsViewport,
    spacerHeight,
    firstShelfOffset: leadingContentHeight + spacerHeight,
  };
}

export function isAtThreadListBottom(input: {
  readonly scrollOffset: number;
  readonly contentLength: number;
  readonly scrollLength: number;
  readonly nativeTopInset: number;
  readonly threshold?: number;
}): boolean {
  if (!(input.scrollLength > 0)) return false;
  const threshold = input.threshold ?? COLLAPSED_SHELVES_BOTTOM_THRESHOLD_PX;
  const maxScrollOffset = Math.max(-input.nativeTopInset, input.contentLength - input.scrollLength);
  return maxScrollOffset - input.scrollOffset <= threshold;
}

export function shouldRevealCollapsedShelvesOnSwipe(input: {
  readonly armedAtBottom: boolean;
  readonly translationX: number;
  readonly translationY: number;
  readonly velocityY?: number;
  readonly phase: "update" | "release";
}): boolean {
  if (!input.armedAtBottom) return false;
  if (!(input.translationY < 0)) return false;
  if (Math.abs(input.translationY) <= Math.abs(input.translationX)) return false;
  if (input.translationY <= -COLLAPSED_SHELVES_REVEAL_SWIPE_PX) return true;
  if (
    input.phase === "release" &&
    input.translationY <= -COLLAPSED_SHELVES_REVEAL_FLICK_PX &&
    (input.velocityY ?? 0) <= COLLAPSED_SHELVES_REVEAL_FLICK_VELOCITY
  ) {
    return true;
  }
  return false;
}

export function shouldRevealCollapsedShelvesOnOverscroll(input: {
  readonly armedAtBottom: boolean;
  readonly scrollOffset: number;
  readonly contentLength: number;
  readonly scrollLength: number;
  readonly nativeTopInset: number;
}): boolean {
  if (!input.armedAtBottom || !(input.scrollLength > 0)) return false;
  const maxScrollOffset = Math.max(-input.nativeTopInset, input.contentLength - input.scrollLength);
  return input.scrollOffset >= maxScrollOffset + COLLAPSED_SHELVES_REVEAL_SWIPE_PX;
}

export function shouldHideRevealedCollapsedShelves(input: {
  readonly scrollOffset: number;
  readonly firstShelfOffset: number;
  readonly scrollLength: number;
  readonly nativeTopInset: number;
  readonly revealScrollInFlight: boolean;
}): boolean {
  if (input.revealScrollInFlight || !(input.scrollLength > 0)) return false;
  const minScrollOffset = -input.nativeTopInset;
  const shelfOffscreenOffset = input.firstShelfOffset - input.scrollLength;
  const rehideThreshold = Math.max(
    minScrollOffset,
    shelfOffscreenOffset - COLLAPSED_SHELVES_REHIDE_HYSTERESIS_PX,
  );
  return input.scrollOffset <= rehideThreshold;
}

export function areCollapsedShelvesVisibleInViewport(input: {
  readonly scrollOffset: number;
  readonly firstShelfOffset: number;
  readonly scrollLength: number;
}): boolean {
  if (!(input.scrollLength > 0)) return false;
  return input.firstShelfOffset - input.scrollOffset < input.scrollLength;
}

export function shouldScrollToRestAfterCollapsingShelves(input: {
  readonly wasAllShelvesCollapsed: boolean;
  readonly allShelvesCollapsed: boolean;
  readonly listOverflowsViewport: boolean;
  readonly scrollOffset: number;
  readonly nativeTopInset: number;
}): boolean {
  if (input.wasAllShelvesCollapsed || !input.allShelvesCollapsed || input.listOverflowsViewport) {
    return false;
  }
  return input.scrollOffset > -input.nativeTopInset + 1;
}
