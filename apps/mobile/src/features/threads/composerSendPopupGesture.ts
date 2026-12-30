import {
  COMPOSER_SEND_LONG_PRESS_DURATION_MS,
  resolveComposerSendPopupHit,
  resolveComposerSendPopupReleaseOutcome,
  type ComposerSendOption,
  type ComposerSendPopupOptionBox,
  type ComposerSendPopupPoint,
  type ComposerSendPopupRect,
} from "@t3tools/client-runtime/state/composer-dispatch";

const COMPOSER_SEND_LONG_PRESS_ONLY_MIN_DISTANCE = 10_000;

export interface ComposerSendGesturePoint {
  readonly x: number;
  readonly y: number;
  readonly absoluteX: number;
  readonly absoluteY: number;
}

export interface ComposerSendPanGestureBuilder<Self> {
  activateAfterLongPress(durationMs: number): Self;
  minDistance(distance: number): Self;
  shouldCancelWhenOutside(value: boolean): Self;
  cancelsTouchesInView(value: boolean): Self;
  runOnJS(value: boolean): Self;
  onBegin(callback: () => void): Self;
  onStart(callback: (event: ComposerSendGesturePoint) => void): Self;
  onUpdate(callback: (event: ComposerSendGesturePoint) => void): Self;
  onEnd(callback: (event: ComposerSendGesturePoint, success: boolean) => void): Self;
  onFinalize(callback: (event: ComposerSendGesturePoint, success: boolean) => void): Self;
}

function toGesturePoint(event: ComposerSendGesturePoint): ComposerSendGesturePoint {
  return {
    x: event.x,
    y: event.y,
    absoluteX: event.absoluteX,
    absoluteY: event.absoluteY,
  };
}

/**
 * Configures a JS-thread hold-and-slide Pan gesture without `Gesture.Native()` so quick taps stay
 * instant on `Pressable`, while holding activates at 250ms and tracks pointer movement above Send.
 */
export function configureComposerSendLongPressGesture<
  Self extends ComposerSendPanGestureBuilder<Self>,
>(
  panGesture: Self,
  callbacks: {
    readonly onBegin: () => void;
    readonly onStart: (point: ComposerSendGesturePoint) => void;
    readonly onUpdate: (point: ComposerSendGesturePoint) => void;
    readonly onEnd: (point: ComposerSendGesturePoint, success: boolean) => void;
    readonly onFinalize: (point: ComposerSendGesturePoint, success: boolean) => void;
    readonly minDurationMs?: number;
  },
): Self {
  return panGesture
    .activateAfterLongPress(callbacks.minDurationMs ?? COMPOSER_SEND_LONG_PRESS_DURATION_MS)
    .minDistance(COMPOSER_SEND_LONG_PRESS_ONLY_MIN_DISTANCE)
    .shouldCancelWhenOutside(false)
    .cancelsTouchesInView(true)
    .runOnJS(true)
    .onBegin(() => {
      callbacks.onBegin();
    })
    .onStart((event) => {
      callbacks.onStart(toGesturePoint(event));
    })
    .onUpdate((event) => {
      callbacks.onUpdate(toGesturePoint(event));
    })
    .onEnd((event, success) => {
      callbacks.onEnd(toGesturePoint(event), success);
    })
    .onFinalize((event, success) => {
      callbacks.onFinalize(toGesturePoint(event), success);
    });
}

export function computeAnchorWindowRectFromGesture(
  point: ComposerSendGesturePoint,
  size: { readonly width: number; readonly height: number },
): ComposerSendPopupRect {
  return {
    x: point.absoluteX - point.x,
    y: point.absoluteY - point.y,
    width: size.width,
    height: size.height,
  };
}

interface ComposerSendGestureSessionCallbacks<
  Option extends { readonly id: string } = ComposerSendOption,
> {
  readonly readAnchorSize: () => { readonly width: number; readonly height: number };
  readonly readOptionBoxes: () => ReadonlyArray<ComposerSendPopupOptionBox<Option>>;
  readonly onOpen: (
    anchor: ComposerSendPopupRect,
    initialPoint: ComposerSendPopupPoint,
    refineAnchor: (nextAnchor: ComposerSendPopupRect) => void,
  ) => void;
  readonly onHoverChange: (option: Option | null) => void;
  readonly onSelect: (option: Option) => void;
  readonly onKeepOpen: () => void;
  readonly onDismiss: () => void;
  readonly onQuickTap: () => void;
}

/**
 * Pure state machine for composer action tap + hold-and-slide-up gesture so tap suppression,
 * hover changes, and release outcomes stay deterministic across Android and iOS.
 */
export function createComposerSendGestureSession<
  Option extends { readonly id: string } = ComposerSendOption,
>(callbacks: ComposerSendGestureSessionCallbacks<Option>) {
  let open = false;
  let gestureActive = false;
  let released = false;
  let suppressNextPress = false;
  let anchorRect: ComposerSendPopupRect | null = null;
  let lastPoint: ComposerSendPopupPoint | null = null;
  let hoveredOption: Option | null = null;

  const setHovered = (next: Option | null) => {
    if (hoveredOption?.id === next?.id) return;
    hoveredOption = next;
    callbacks.onHoverChange(next);
  };

  const resetGestureTracking = () => {
    gestureActive = false;
    released = false;
    lastPoint = null;
    setHovered(null);
  };

  const finishRelease = (point: ComposerSendPopupPoint | null, cancelled: boolean) => {
    if (!gestureActive || released) return;
    released = true;
    const finalPoint = point ?? lastPoint;
    const currentAnchor = anchorRect ?? { x: 0, y: 0, width: 0, height: 0 };
    const currentHovered = hoveredOption;
    resetGestureTracking();

    const outcome = resolveComposerSendPopupReleaseOutcome({
      point: finalPoint,
      hoveredOption: currentHovered,
      anchorRect: currentAnchor,
      optionBoxes: callbacks.readOptionBoxes(),
      cancelled,
    });

    switch (outcome.action) {
      case "select":
        open = false;
        anchorRect = null;
        callbacks.onSelect(outcome.option);
        return;
      case "keep-open":
        open = true;
        callbacks.onKeepOpen();
        return;
      case "dismiss":
        open = false;
        anchorRect = null;
        callbacks.onDismiss();
        return;
    }
  };

  return {
    onBegin: () => {
      suppressNextPress = false;
    },
    onStart: (point: ComposerSendGesturePoint) => {
      suppressNextPress = true;
      open = true;
      gestureActive = true;
      released = false;
      const windowPoint: ComposerSendPopupPoint = { x: point.absoluteX, y: point.absoluteY };
      lastPoint = windowPoint;
      anchorRect = computeAnchorWindowRectFromGesture(point, callbacks.readAnchorSize());
      callbacks.onOpen(anchorRect, windowPoint, (nextAnchor) => {
        if (!open) return;
        anchorRect = nextAnchor;
      });
    },
    onUpdate: (point: ComposerSendGesturePoint) => {
      if (!gestureActive) return;
      const windowPoint: ComposerSendPopupPoint = { x: point.absoluteX, y: point.absoluteY };
      lastPoint = windowPoint;
      setHovered(resolveComposerSendPopupHit(windowPoint, callbacks.readOptionBoxes()));
    },
    onEnd: (point: ComposerSendGesturePoint, success: boolean) => {
      finishRelease({ x: point.absoluteX, y: point.absoluteY }, !success);
    },
    onFinalize: (point: ComposerSendGesturePoint, success: boolean) => {
      finishRelease({ x: point.absoluteX, y: point.absoluteY }, !success);
    },
    onRefineAnchor: (nextAnchor: ComposerSendPopupRect) => {
      if (!open) return;
      anchorRect = nextAnchor;
    },
    onOptionBoxesChanged: () => {
      if (!gestureActive || lastPoint === null) return;
      setHovered(resolveComposerSendPopupHit(lastPoint, callbacks.readOptionBoxes()));
    },
    onPress: () => {
      if (suppressNextPress || open) {
        suppressNextPress = false;
        return;
      }
      callbacks.onQuickTap();
    },
    onSelectTap: (option: Option) => {
      open = false;
      anchorRect = null;
      resetGestureTracking();
      callbacks.onSelect(option);
    },
    onClose: () => {
      open = false;
      anchorRect = null;
      resetGestureTracking();
      callbacks.onDismiss();
    },
  };
}
