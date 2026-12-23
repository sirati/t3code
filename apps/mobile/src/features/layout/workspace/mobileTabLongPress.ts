/**
 * Hit-tests a long-press coordinate against an ordered list of workspace navigation tabs so
 * long-pressing the Chats ("threads") button opens the thread view switcher across both native
 * Android navigation surfaces (bottom bar, floating pill, rail) and iOS tab bars/docks.
 */
export function isTouchInsideTabSlot(input: {
  readonly x: number;
  readonly y: number;
  readonly containerWidth: number;
  readonly containerHeight: number;
  readonly tabs: ReadonlyArray<string>;
  readonly targetTab: string;
  readonly orientation?: "horizontal" | "vertical";
  readonly leadingInset?: number;
  readonly trailingInset?: number;
  readonly topInset?: number;
  readonly bottomInset?: number;
  readonly bandHeightFromBottom?: number;
}): boolean {
  const {
    x,
    y,
    containerWidth,
    containerHeight,
    tabs,
    targetTab,
    orientation = "horizontal",
    leadingInset = 0,
    trailingInset = 0,
    topInset = 0,
    bottomInset = 0,
    bandHeightFromBottom,
  } = input;

  if (tabs.length === 0 || containerWidth <= 0 || containerHeight <= 0) {
    return false;
  }
  const slotIndex = tabs.indexOf(targetTab);
  if (slotIndex === -1) return false;

  if (bandHeightFromBottom !== undefined && y < containerHeight - bandHeightFromBottom) {
    return false;
  }

  if (orientation === "vertical") {
    const usableHeight = containerHeight - topInset - bottomInset;
    if (usableHeight <= 0) return false;
    const relativeY = y - topInset;
    if (relativeY < 0 || relativeY > usableHeight) return false;
    const slotHeight = usableHeight / tabs.length;
    const hitIndex = Math.min(tabs.length - 1, Math.floor(relativeY / slotHeight));
    return hitIndex === slotIndex;
  }

  const usableWidth = containerWidth - leadingInset - trailingInset;
  if (usableWidth <= 0) return false;
  const relativeX = x - leadingInset;
  if (relativeX < 0 || relativeX > usableWidth) return false;
  const slotWidth = usableWidth / tabs.length;
  const hitIndex = Math.min(tabs.length - 1, Math.floor(relativeX / slotWidth));
  return hitIndex === slotIndex;
}
