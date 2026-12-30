import {
  dispatchCommandPalette,
  isCommandPaletteMounted,
  useCommandPaletteStore,
} from "../commandPaletteStore";
import { TYPE_TO_FOCUS_FLOATING_LAYER_SELECTOR } from "../components/chat/composerFocusRedirect";
import { eventDocument } from "../lib/ownerWindow";
import { isPreviewFocused } from "../lib/previewFocus";
import { isTerminalFocused } from "../lib/terminalFocus";
import { isModelPickerOpen } from "../modelPickerVisibility";
import { isInsideKeybindingCapture } from "./dispatcher";

export const DOUBLE_SHIFT_WINDOW_MS = 350;
export const DOUBLE_SHIFT_MAX_TAP_MS = 300;

export interface DoubleShiftKeySample {
  readonly isShift: boolean;
  readonly code: string;
  readonly repeat: boolean;
  readonly hasOtherModifiers: boolean;
  readonly composing: boolean;
  readonly eligible: boolean;
  readonly now: number;
}

export function createDoubleShiftDetector(
  windowMs = DOUBLE_SHIFT_WINDOW_MS,
  maxTapMs = DOUBLE_SHIFT_MAX_TAP_MS,
) {
  const activeShiftCodes = new Set<string>();
  let tapDownAt: number | null = null;
  let tapClean = false;
  let lastBareTapAt: number | null = null;

  const reset = () => {
    activeShiftCodes.clear();
    tapDownAt = null;
    tapClean = false;
    lastBareTapAt = null;
  };

  return {
    onKeyDown(sample: DoubleShiftKeySample): "ignore" {
      if (sample.composing) {
        reset();
        return "ignore";
      }
      if (!sample.isShift || sample.hasOtherModifiers) {
        tapClean = false;
        lastBareTapAt = null;
        return "ignore";
      }
      if (sample.repeat) {
        return "ignore";
      }

      activeShiftCodes.add(sample.code || "Shift");
      if (activeShiftCodes.size > 1 || !sample.eligible) {
        tapClean = false;
        lastBareTapAt = null;
        return "ignore";
      }

      tapDownAt = sample.now;
      tapClean = true;
      return "ignore";
    },
    onKeyUp(sample: DoubleShiftKeySample): "ignore" | "armed" | "trigger" {
      if (!sample.isShift) {
        return "ignore";
      }

      activeShiftCodes.delete(sample.code || "Shift");
      if (activeShiftCodes.size > 0) {
        tapClean = false;
        lastBareTapAt = null;
        return "ignore";
      }

      const downAt = tapDownAt;
      const isCleanTap =
        tapClean &&
        downAt !== null &&
        sample.eligible &&
        !sample.composing &&
        !sample.hasOtherModifiers &&
        sample.now >= downAt &&
        sample.now - downAt <= maxTapMs;

      tapDownAt = null;
      tapClean = false;

      if (!isCleanTap) {
        lastBareTapAt = null;
        return "ignore";
      }

      if (lastBareTapAt !== null && downAt >= lastBareTapAt && downAt - lastBareTapAt <= windowMs) {
        lastBareTapAt = null;
        return "trigger";
      }

      lastBareTapAt = sample.now;
      return "armed";
    },
    reset,
  };
}

function isShiftKeyEvent(event: KeyboardEvent): boolean {
  return event.key === "Shift" || event.code === "ShiftLeft" || event.code === "ShiftRight";
}

function isDoubleShiftEligible(event: KeyboardEvent): boolean {
  if (!isCommandPaletteMounted()) return false;
  if (isInsideKeybindingCapture(event.target)) return false;

  const { open, mode } = useCommandPaletteStore.getState();
  if (open) {
    // Allow Shift-Shift again to close quick thread search without interfering with other overlays.
    return mode === "threads";
  }

  const doc = eventDocument(event);
  if (doc.querySelector(TYPE_TO_FOCUS_FLOATING_LAYER_SELECTOR) !== null) return false;
  if (isModelPickerOpen(doc)) return false;
  if (isTerminalFocused(doc)) return false;
  if (isPreviewFocused(doc)) return false;
  return true;
}

export function installDoubleShiftShortcut(
  options: {
    readonly view?: Window;
    readonly now?: () => number;
    readonly windowMs?: number;
    readonly maxTapMs?: number;
  } = {},
): () => void {
  if (typeof window === "undefined") return () => {};
  const view = options.view ?? window;
  const readNow = options.now ?? (() => performance.now());
  const detector = createDoubleShiftDetector(options.windowMs, options.maxTapMs);

  const toSample = (event: KeyboardEvent): DoubleShiftKeySample => ({
    isShift: isShiftKeyEvent(event),
    code: event.code,
    repeat: event.repeat,
    hasOtherModifiers: event.metaKey || event.ctrlKey || event.altKey,
    composing: event.isComposing || event.keyCode === 229,
    eligible: isDoubleShiftEligible(event),
    now: readNow(),
  });

  const onKeyDown = (event: KeyboardEvent) => {
    detector.onKeyDown(toSample(event));
  };

  const onKeyUp = (event: KeyboardEvent) => {
    if (detector.onKeyUp(toSample(event)) !== "trigger") return;

    event.preventDefault();
    event.stopPropagation();
    dispatchCommandPalette({ _tag: "ToggleMode", mode: "threads" });
  };

  const reset = () => {
    detector.reset();
  };

  view.addEventListener("keydown", onKeyDown, true);
  view.addEventListener("keyup", onKeyUp, true);
  view.addEventListener("pointerdown", reset, true);
  view.addEventListener("blur", reset);

  return () => {
    detector.reset();
    view.removeEventListener("keydown", onKeyDown, true);
    view.removeEventListener("keyup", onKeyUp, true);
    view.removeEventListener("pointerdown", reset, true);
    view.removeEventListener("blur", reset);
  };
}
