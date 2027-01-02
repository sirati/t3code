export const TAB_SLOT_LONG_PRESS_DURATION_MS = 300;
export const TAB_SLOT_LONG_PRESS_ONLY_MIN_DISTANCE = 10_000;

export interface TabSlotGesturePoint {
  readonly x: number;
  readonly y: number;
  readonly absoluteX: number;
  readonly absoluteY: number;
}

export interface TabSlotPanGestureBuilder<Self> {
  activateAfterLongPress(durationMs: number): Self;
  minDistance(distance: number): Self;
  shouldCancelWhenOutside(value: boolean): Self;
  cancelsTouchesInView(value: boolean): Self;
  runOnJS(value: boolean): Self;
  onStart(callback: (event: TabSlotGesturePoint) => void): Self;
  onUpdate(callback: (event: TabSlotGesturePoint) => void): Self;
  onEnd(callback: (event: TabSlotGesturePoint, success: boolean) => void): Self;
  onFinalize(callback: (event: TabSlotGesturePoint, success: boolean) => void): Self;
}

function toTabSlotGesturePoint(event: TabSlotGesturePoint): TabSlotGesturePoint {
  return {
    x: event.x,
    y: event.y,
    absoluteX: event.absoluteX,
    absoluteY: event.absoluteY,
  };
}

/**
 * Configures a Pan gesture to activate only on hold (`minDurationMs`), stream pointer moves past
 * container bounds, and execute every callback strictly on the JS thread (`runOnJS(true)`).
 */
export function configureTabSlotLongPressPanGesture<Self extends TabSlotPanGestureBuilder<Self>>(
  panGesture: Self,
  callbacks: {
    readonly onStart: (point: TabSlotGesturePoint) => void;
    readonly onUpdate: (point: TabSlotGesturePoint) => void;
    readonly onEnd: (point: TabSlotGesturePoint, success: boolean) => void;
    readonly onFinalize: (point: TabSlotGesturePoint, success: boolean) => void;
    readonly minDurationMs?: number;
    readonly cancelsTouchesInView?: boolean;
  },
): Self {
  return panGesture
    .activateAfterLongPress(callbacks.minDurationMs ?? TAB_SLOT_LONG_PRESS_DURATION_MS)
    .minDistance(TAB_SLOT_LONG_PRESS_ONLY_MIN_DISTANCE)
    .shouldCancelWhenOutside(false)
    .cancelsTouchesInView(callbacks.cancelsTouchesInView ?? true)
    .runOnJS(true)
    .onStart((event) => {
      callbacks.onStart(toTabSlotGesturePoint(event));
    })
    .onUpdate((event) => {
      callbacks.onUpdate(toTabSlotGesturePoint(event));
    })
    .onEnd((event, success) => {
      callbacks.onEnd(toTabSlotGesturePoint(event), success);
    })
    .onFinalize((event, success) => {
      callbacks.onFinalize(toTabSlotGesturePoint(event), success);
    });
}

export interface TabSlotScreenRect {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

export interface TabSlotLayoutInput {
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
}

/**
 * Computes the local bounding rectangle of `targetTab` inside a workspace navigation container
 * (bottom bar, floating pill, vertical rail, or iOS tab bar/dock).
 */
export function computeLocalTabSlotRect(input: TabSlotLayoutInput): TabSlotScreenRect | null {
  const {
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
    return null;
  }
  const slotIndex = tabs.indexOf(targetTab);
  if (slotIndex === -1) return null;

  if (orientation === "vertical") {
    const usableHeight = containerHeight - topInset - bottomInset;
    if (usableHeight <= 0) return null;
    const slotHeight = usableHeight / tabs.length;
    return {
      x: leadingInset,
      y: topInset + slotIndex * slotHeight,
      width: Math.max(0, containerWidth - leadingInset - trailingInset),
      height: slotHeight,
    };
  }

  const usableWidth = containerWidth - leadingInset - trailingInset;
  if (usableWidth <= 0) return null;
  const slotWidth = usableWidth / tabs.length;
  const y =
    bandHeightFromBottom !== undefined
      ? Math.max(0, containerHeight - bandHeightFromBottom)
      : topInset;
  const height =
    bandHeightFromBottom !== undefined
      ? Math.min(containerHeight, bandHeightFromBottom)
      : Math.max(0, containerHeight - topInset - bottomInset);

  return {
    x: leadingInset + slotIndex * slotWidth,
    y,
    width: slotWidth,
    height,
  };
}

/**
 * Computes the window-space bounding rectangle of `targetTab` given a touch point inside the
 * navigation container (`containerLeft = absoluteX - x`, `containerTop = absoluteY - y`).
 */
export function computeTabSlotWindowRect(
  input: TabSlotLayoutInput & {
    readonly x: number;
    readonly y: number;
    readonly absoluteX: number;
    readonly absoluteY: number;
  },
): TabSlotScreenRect | null {
  const local = computeLocalTabSlotRect(input);
  if (local === null) return null;
  const containerLeft = input.absoluteX - input.x;
  const containerTop = input.absoluteY - input.y;
  return {
    x: containerLeft + local.x,
    y: containerTop + local.y,
    width: local.width,
    height: local.height,
  };
}

/**
 * Hit-tests a long-press coordinate against an ordered list of workspace navigation tabs so
 * long-pressing the Chats ("threads") button opens the thread view switcher across both native
 * Android navigation surfaces (bottom bar, floating pill, rail) and iOS tab bars/docks.
 */
export function isTouchInsideTabSlot(
  input: TabSlotLayoutInput & {
    readonly x: number;
    readonly y: number;
  },
): boolean {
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
