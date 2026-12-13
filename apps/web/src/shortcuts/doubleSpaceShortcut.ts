import {
  dispatchCommandPalette,
  isCommandPaletteMounted,
  useCommandPaletteStore,
} from "../commandPaletteStore";
import {
  eventPathContainsSelector,
  TYPE_TO_FOCUS_FLOATING_LAYER_SELECTOR,
} from "../components/chat/composerFocusRedirect";
import { isEditableFocused } from "../lib/editableFocus";
import { eventDocument, isElementOfAnyWindow } from "../lib/ownerWindow";
import { isPreviewFocused } from "../lib/previewFocus";
import { isTerminalFocused } from "../lib/terminalFocus";
import { isModelPickerOpen } from "../modelPickerVisibility";
import { isInsideKeybindingCapture } from "./dispatcher";

export const DOUBLE_SPACE_WINDOW_MS = 300;

const CHAT_COMPOSER_SELECTOR = '[data-workspace-area="composer"], [data-dictation-composer-editor]';
const INTERACTIVE_SPACE_SELECTOR = [
  "button",
  "a[href]",
  "summary",
  "audio[controls]",
  "video[controls]",
  "select",
  '[role="application"]',
  '[role="button"]',
  '[role="checkbox"]',
  '[role="menuitem"]',
  '[role="option"]',
  '[role="radio"]',
  '[role="switch"]',
  '[role="tab"]',
].join(",");

export interface DoubleSpaceKeySample {
  readonly isSpace: boolean;
  readonly repeat: boolean;
  readonly hasModifiers: boolean;
  readonly composing: boolean;
  readonly eligible: boolean;
  readonly now: number;
}

export function createDoubleSpaceDetector(windowMs = DOUBLE_SPACE_WINDOW_MS) {
  let lastTapAt: number | null = null;
  return {
    onKeyDown(sample: DoubleSpaceKeySample): "ignore" | "armed" | "trigger" {
      if (
        sample.composing ||
        sample.repeat ||
        sample.hasModifiers ||
        !sample.isSpace ||
        !sample.eligible
      ) {
        lastTapAt = null;
        return "ignore";
      }
      if (lastTapAt !== null && sample.now >= lastTapAt && sample.now - lastTapAt <= windowMs) {
        lastTapAt = null;
        return "trigger";
      }
      lastTapAt = sample.now;
      return "armed";
    },
    reset(): void {
      lastTapAt = null;
    },
  };
}

function isSpaceKeyEvent(event: KeyboardEvent): boolean {
  return event.key === " " || event.code === "Space";
}

function isInsideChatComposer(target: EventTarget | null): boolean {
  return isElementOfAnyWindow(target) && target.closest(CHAT_COMPOSER_SELECTOR) !== null;
}

function isSpaceChar(char: string | undefined): boolean {
  return char === " " || char === "\u00a0";
}

function lastTextNode(node: Node): Text | null {
  if (node instanceof Text) return node;
  for (let index = node.childNodes.length - 1; index >= 0; index -= 1) {
    const child = node.childNodes[index];
    if (!child) continue;
    const found = lastTextNode(child);
    if (found && found.data.length > 0) return found;
  }
  return null;
}

function hasPrecedingSpaceAtSelection(selection: Selection): boolean {
  if (!selection.isCollapsed || selection.anchorNode === null) return false;
  const { anchorNode, anchorOffset } = selection;
  if (anchorNode instanceof Text) {
    return anchorOffset > 0 && isSpaceChar(anchorNode.data[anchorOffset - 1]);
  }
  if (anchorNode instanceof Element && anchorOffset > 0) {
    const previous = anchorNode.childNodes[anchorOffset - 1];
    const text = previous ? lastTextNode(previous) : null;
    return text !== null && isSpaceChar(text.data.at(-1));
  }
  return false;
}

/**
 * Removes the single space inserted by the first Space press when double-Space triggers
 * inside the chat composer (including after type-to-focus redirected the first Space).
 */
function removePrecedingComposerSpace(doc: Document): void {
  const active = doc.activeElement;
  if (!isInsideChatComposer(active)) return;

  if (active instanceof HTMLTextAreaElement || active instanceof HTMLInputElement) {
    const start = active.selectionStart;
    const end = active.selectionEnd;
    if (start === null || start !== end || start <= 0 || active.value[start - 1] !== " ") return;
    if (typeof doc.execCommand === "function" && doc.execCommand("delete")) return;
    const nextValue = active.value.slice(0, start - 1) + active.value.slice(end);
    const prototype =
      active instanceof HTMLInputElement
        ? HTMLInputElement.prototype
        : HTMLTextAreaElement.prototype;
    Object.getOwnPropertyDescriptor(prototype, "value")?.set?.call(active, nextValue);
    active.setSelectionRange(start - 1, start - 1);
    active.dispatchEvent(
      new InputEvent("input", { bubbles: true, inputType: "deleteContentBackward" }),
    );
    return;
  }

  const selection = doc.getSelection();
  if (
    selection &&
    hasPrecedingSpaceAtSelection(selection) &&
    typeof doc.execCommand === "function"
  ) {
    doc.execCommand("delete");
  }
}

function isDoubleSpaceEligible(event: KeyboardEvent): boolean {
  if (!isCommandPaletteMounted()) return false;
  if (useCommandPaletteStore.getState().open) return false;
  if (isInsideKeybindingCapture(event.target)) return false;

  const doc = eventDocument(event);
  if (doc.querySelector(TYPE_TO_FOCUS_FLOATING_LAYER_SELECTOR) !== null) return false;
  if (isModelPickerOpen(doc)) return false;
  if (isTerminalFocused(doc)) return false;
  if (isPreviewFocused(doc)) return false;
  if (eventPathContainsSelector(event, INTERACTIVE_SPACE_SELECTOR)) return false;

  if (isEditableFocused(event.target) && !isInsideChatComposer(event.target)) {
    return false;
  }
  return true;
}

export function installDoubleSpaceShortcut(
  options: {
    readonly view?: Window;
    readonly now?: () => number;
    readonly windowMs?: number;
  } = {},
): () => void {
  if (typeof window === "undefined") return () => {};
  const view = options.view ?? window;
  const readNow = options.now ?? (() => performance.now());
  const detector = createDoubleSpaceDetector(options.windowMs);

  const onKeyDown = (event: KeyboardEvent) => {
    const result = detector.onKeyDown({
      isSpace: isSpaceKeyEvent(event),
      repeat: event.repeat,
      hasModifiers: event.metaKey || event.ctrlKey || event.altKey || event.shiftKey,
      composing: event.isComposing || event.keyCode === 229,
      eligible: isDoubleSpaceEligible(event),
      now: readNow(),
    });
    if (result !== "trigger") return;

    event.preventDefault();
    event.stopPropagation();
    removePrecedingComposerSpace(eventDocument(event));
    dispatchCommandPalette({ _tag: "OpenThreadSearch" });
  };

  const reset = () => {
    detector.reset();
  };

  view.addEventListener("keydown", onKeyDown, true);
  view.addEventListener("pointerdown", reset, true);
  view.addEventListener("blur", reset);

  return () => {
    detector.reset();
    view.removeEventListener("keydown", onKeyDown, true);
    view.removeEventListener("pointerdown", reset, true);
    view.removeEventListener("blur", reset);
  };
}
