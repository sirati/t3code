import { useMemo, useRef } from "react";
import { Gesture } from "react-native-gesture-handler";

import { useStableCallback } from "../../../lib/useStableCallback";
import {
  configureTabSlotLongPressPanGesture,
  TAB_SLOT_LONG_PRESS_DURATION_MS,
  type TabSlotGesturePoint,
} from "./mobileTabLongPress";

export { TAB_SLOT_LONG_PRESS_DURATION_MS, type TabSlotGesturePoint };

export interface TabSlotLongPressGestureHandlers {
  readonly onActivate: (point: TabSlotGesturePoint) => boolean;
  readonly onMove?: (point: TabSlotGesturePoint) => void;
  readonly onRelease?: (point: TabSlotGesturePoint | null, cancelled: boolean) => void;
  readonly minDurationMs?: number;
  readonly cancelsTouchesInView?: boolean;
}

/**
 * Builds a JS-thread hold-and-swipe Pan gesture without `Gesture.Native()` so Android never enters
 * Reanimated's UI-thread worklet wrapper on the Compose navigation bar.
 */
export function createTabSlotLongPressGesture(callbacks: {
  readonly onStart: (point: TabSlotGesturePoint) => void;
  readonly onUpdate: (point: TabSlotGesturePoint) => void;
  readonly onEnd: (point: TabSlotGesturePoint, success: boolean) => void;
  readonly onFinalize: (point: TabSlotGesturePoint, success: boolean) => void;
  readonly minDurationMs?: number;
  readonly cancelsTouchesInView?: boolean;
}) {
  return configureTabSlotLongPressPanGesture(Gesture.Pan(), callbacks);
}

/**
 * Wraps a native navigation bar/dock with a JS-thread hold-and-swipe gesture so short taps still
 * pass directly to native tabs with zero delay, while holding on the Chats tab opens an anchored
 * pop-up menu and continuously tracks finger movement until release.
 */
export function useTabSlotLongPressGesture(handlers: TabSlotLongPressGestureHandlers) {
  const activeRef = useRef(false);
  const releasedRef = useRef(false);
  const lastPointRef = useRef<TabSlotGesturePoint | null>(null);

  const handleStart = useStableCallback((point: TabSlotGesturePoint) => {
    const started = handlers.onActivate(point);
    activeRef.current = started;
    releasedRef.current = false;
    lastPointRef.current = started ? point : null;
  });

  const handleUpdate = useStableCallback((point: TabSlotGesturePoint) => {
    if (!activeRef.current) return;
    lastPointRef.current = point;
    handlers.onMove?.(point);
  });

  const handleEnd = useStableCallback((point: TabSlotGesturePoint, success: boolean) => {
    if (!activeRef.current || releasedRef.current) return;
    releasedRef.current = true;
    activeRef.current = false;
    lastPointRef.current = null;
    handlers.onRelease?.(point, !success);
  });

  const handleFinalize = useStableCallback((point: TabSlotGesturePoint, success: boolean) => {
    if (!activeRef.current || releasedRef.current) return;
    releasedRef.current = true;
    activeRef.current = false;
    const finalPoint = lastPointRef.current ?? point;
    lastPointRef.current = null;
    handlers.onRelease?.(finalPoint, !success);
  });

  const minDurationMs = handlers.minDurationMs;
  const cancelsTouchesInView = handlers.cancelsTouchesInView;

  return useMemo(
    () =>
      createTabSlotLongPressGesture({
        onStart: handleStart,
        onUpdate: handleUpdate,
        onEnd: handleEnd,
        onFinalize: handleFinalize,
        minDurationMs,
        cancelsTouchesInView,
      }),
    [handleStart, handleUpdate, handleEnd, handleFinalize, minDurationMs, cancelsTouchesInView],
  );
}
