import type { PopupPoint } from "./threadViewPopupGeometry";

export interface ThreadViewPopupGestureController {
  readonly onPointerMove: (point: PopupPoint) => void;
  readonly onGestureRelease: (point: PopupPoint | null, cancelled: boolean) => void;
}

let registeredController: ThreadViewPopupGestureController | null = null;
let latestGesturePointer: PopupPoint | null = null;

export function registerThreadViewPopupGestureController(
  controller: ThreadViewPopupGestureController,
): () => void {
  registeredController = controller;
  if (latestGesturePointer !== null) {
    controller.onPointerMove(latestGesturePointer);
  }
  return () => {
    if (registeredController === controller) {
      registeredController = null;
    }
  };
}

export function setInitialThreadViewPopupGesturePointer(point: PopupPoint | null): void {
  latestGesturePointer = point;
}

export function clearThreadViewPopupGesturePointer(): void {
  latestGesturePointer = null;
}

export function dispatchThreadViewPopupPointerMove(point: PopupPoint): void {
  latestGesturePointer = point;
  registeredController?.onPointerMove(point);
}

export function dispatchThreadViewPopupGestureRelease(
  point: PopupPoint | null,
  cancelled = false,
): boolean {
  const finalPoint = point ?? latestGesturePointer;
  latestGesturePointer = null;
  if (registeredController === null) {
    return false;
  }
  registeredController.onGestureRelease(finalPoint, cancelled);
  return true;
}
