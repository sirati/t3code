export interface PopupPoint {
  readonly x: number;
  readonly y: number;
}

export interface PopupRect {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

export type ThreadViewPopupTarget =
  | { readonly kind: "view"; readonly id: string; readonly viewId: string }
  | { readonly kind: "edit-current"; readonly id: "action:edit-current" }
  | { readonly kind: "new-view"; readonly id: "action:new-view" };

export interface ThreadViewPopupTargetBox {
  readonly target: ThreadViewPopupTarget;
  readonly rect: PopupRect;
  readonly disabled?: boolean;
}

export interface ThreadViewPopupAnchor {
  readonly rect: PopupRect;
  readonly placement: "above" | "right";
}

export interface ThreadViewPopupFrame {
  readonly left: number;
  readonly bottom?: number;
  readonly top?: number;
  readonly width: number;
  readonly maxHeight: number;
}

const DEFAULT_MENU_WIDTH = 228;
const MIN_MENU_WIDTH = 196;
const SCREEN_MARGIN = 12;
const ANCHOR_GAP = 10;
const DEFAULT_VERTICAL_SLOP = 3;
const DEFAULT_HORIZONTAL_SLOP = 28;

export function viewPopupTargetId(viewId: string): string {
  return `view:${viewId}`;
}

export function computeThreadViewPopupFrame(input: {
  readonly anchor: ThreadViewPopupAnchor | null;
  readonly windowWidth: number;
  readonly windowHeight: number;
  readonly insets: {
    readonly top: number;
    readonly bottom: number;
    readonly left: number;
    readonly right: number;
  };
  readonly estimatedHeight?: number;
}): ThreadViewPopupFrame {
  const safeLeft = Math.max(SCREEN_MARGIN, input.insets.left + SCREEN_MARGIN);
  const safeRight = Math.max(SCREEN_MARGIN, input.insets.right + SCREEN_MARGIN);
  const safeTop = Math.max(SCREEN_MARGIN, input.insets.top + SCREEN_MARGIN);
  const safeBottom = Math.max(SCREEN_MARGIN, input.insets.bottom + SCREEN_MARGIN);
  const availableWidth = Math.max(120, input.windowWidth - safeLeft - safeRight);
  const width = Math.min(Math.max(MIN_MENU_WIDTH, DEFAULT_MENU_WIDTH), availableWidth);
  const maxLeft = Math.max(safeLeft, input.windowWidth - safeRight - width);

  if (input.anchor === null) {
    const bottom = safeBottom + 64;
    return {
      left: safeLeft,
      bottom,
      width,
      maxHeight: Math.max(160, input.windowHeight - safeTop - bottom),
    };
  }

  const { rect, placement } = input.anchor;

  if (placement === "right") {
    const desiredLeft = rect.x + rect.width + ANCHOR_GAP;
    const left = Math.min(Math.max(safeLeft, desiredLeft), maxLeft);
    const maxHeight = Math.max(160, input.windowHeight - safeTop - safeBottom);
    const estimated = Math.min(input.estimatedHeight ?? 240, maxHeight);
    const anchorCenterY = rect.y + rect.height / 2;
    const maxTop = Math.max(safeTop, input.windowHeight - safeBottom - estimated);
    const top = Math.min(Math.max(safeTop, anchorCenterY - estimated / 2), maxTop);
    return {
      left,
      top,
      width,
      maxHeight,
    };
  }

  // Anchor directly above the Chats tab slot, aligned to its horizontal center and clamped inside screen margins.
  const anchorCenterX = rect.x + rect.width / 2;
  const desiredLeft = anchorCenterX - width / 2;
  const left = Math.min(Math.max(safeLeft, desiredLeft), maxLeft);
  const bottom = Math.max(safeBottom, input.windowHeight - rect.y + ANCHOR_GAP);
  const maxHeight = Math.max(160, input.windowHeight - safeTop - bottom);

  return {
    left,
    bottom,
    width,
    maxHeight,
  };
}

function pointInsideRect(
  point: PopupPoint,
  rect: PopupRect,
  slopX: number,
  slopY: number,
): boolean {
  return (
    rect.width > 0 &&
    rect.height > 0 &&
    point.x >= rect.x - slopX &&
    point.x <= rect.x + rect.width + slopX &&
    point.y >= rect.y - slopY &&
    point.y <= rect.y + rect.height + slopY
  );
}

function distanceSquaredToRectCenter(point: PopupPoint, rect: PopupRect): number {
  const cx = rect.x + rect.width / 2;
  const cy = rect.y + rect.height / 2;
  const dx = point.x - cx;
  const dy = point.y - cy;
  return dx * dx + dy * dy;
}

export interface ThreadViewPopupActionDescriptor {
  readonly kind: "edit-current" | "new-view";
  readonly id: "action:edit-current" | "action:new-view";
  readonly testID: "thread-view-popup-edit-current" | "thread-view-popup-new-view";
  readonly symbolName: "pencil" | "plus.square";
  readonly visibleLabel: null;
  readonly disabled: boolean;
}

export function getThreadViewPopupActions(
  canEditCurrent: boolean,
): readonly [ThreadViewPopupActionDescriptor, ThreadViewPopupActionDescriptor] {
  return [
    {
      kind: "edit-current",
      id: "action:edit-current",
      testID: "thread-view-popup-edit-current",
      symbolName: "pencil",
      visibleLabel: null,
      disabled: !canEditCurrent,
    },
    {
      kind: "new-view",
      id: "action:new-view",
      testID: "thread-view-popup-new-view",
      symbolName: "plus.square",
      visibleLabel: null,
      disabled: false,
    },
  ];
}

/**
 * Hit-tests a live pointer coordinate against popup targets: exact hits win, full-width view rows
 * allow horizontal swipe slop within their vertical band, and disabled targets are skipped.
 */
export function resolvePopupMenuHit(
  point: PopupPoint | null,
  targets: ReadonlyArray<ThreadViewPopupTargetBox>,
  options?: {
    readonly horizontalSlop?: number;
    readonly verticalSlop?: number;
  },
): ThreadViewPopupTarget | null {
  if (point === null || targets.length === 0) return null;
  const horizontalSlop = options?.horizontalSlop ?? DEFAULT_HORIZONTAL_SLOP;
  const verticalSlop = options?.verticalSlop ?? DEFAULT_VERTICAL_SLOP;

  let exactMatch: ThreadViewPopupTargetBox | null = null;
  let exactDist = Number.POSITIVE_INFINITY;

  for (const box of targets) {
    if (box.disabled) continue;
    if (pointInsideRect(point, box.rect, 0, verticalSlop)) {
      const dist = distanceSquaredToRectCenter(point, box.rect);
      if (dist < exactDist) {
        exactDist = dist;
        exactMatch = box;
      }
    }
  }

  if (exactMatch !== null) {
    return exactMatch.target;
  }

  // Fallback with horizontal slop: only match if the finger is within the item's vertical band
  // and within horizontal forgiveness of the item (or row). Closest horizontal center wins.
  let slopMatch: ThreadViewPopupTargetBox | null = null;
  let slopDist = Number.POSITIVE_INFINITY;

  for (const box of targets) {
    if (box.disabled) continue;
    if (pointInsideRect(point, box.rect, horizontalSlop, verticalSlop)) {
      const dist = distanceSquaredToRectCenter(point, box.rect);
      if (dist < slopDist) {
        slopDist = dist;
        slopMatch = box;
      }
    }
  }

  return slopMatch?.target ?? null;
}

export type ThreadViewPopupReleaseOutcome =
  | { readonly action: "select-view"; readonly viewId: string }
  | { readonly action: "edit-current" }
  | { readonly action: "new-view" }
  | { readonly action: "keep-open" };

/**
 * Determines what happens when the user lifts their finger at the end of a hold-and-swipe-up
 * gesture. Releasing over a view or action icon triggers it immediately; releasing without
 * sliding onto any menu item keeps the pop-up menu open in tap mode.
 */
export function resolvePopupReleaseOutcome(
  hoveredTarget: ThreadViewPopupTarget | null,
): ThreadViewPopupReleaseOutcome {
  if (hoveredTarget === null) {
    return { action: "keep-open" };
  }
  switch (hoveredTarget.kind) {
    case "view":
      return { action: "select-view", viewId: hoveredTarget.viewId };
    case "edit-current":
      return { action: "edit-current" };
    case "new-view":
      return { action: "new-view" };
  }
}
