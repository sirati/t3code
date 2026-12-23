import { useMemo } from "react";
import { Gesture } from "react-native-gesture-handler";

import { useStableCallback } from "../../../lib/useStableCallback";

function createSimultaneousLongPressGesture(onLongPress: (x: number, y: number) => void) {
  return Gesture.Simultaneous(
    Gesture.Native(),
    Gesture.LongPress()
      .minDuration(380)
      .runOnJS(true)
      .onStart((event) => {
        onLongPress(event.x, event.y);
      }),
  );
}

/**
 * Wraps a native navigation bar/dock with a simultaneous long-press detector so long-pressing a
 * tab slot triggers an action without interfering with native taps or React Compiler memoization.
 */
export function useTabSlotLongPressGesture(onLongPress: (x: number, y: number) => void) {
  const onLongPressStable = useStableCallback(onLongPress);
  return useMemo(() => createSimultaneousLongPressGesture(onLongPressStable), [onLongPressStable]);
}
