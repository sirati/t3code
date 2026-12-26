import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import {
  COMPOSER_SEND_LONG_PRESS_DURATION_MS,
  resolveComposerRequeueOptions,
  shouldAdvanceMailboxOnSend,
  type ComposerRequeueOption,
  type ComposerSendOption,
  type ComposerSendPopupOptionBox,
} from "@t3tools/client-runtime/state/composer-dispatch";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  computeAnchorWindowRectFromGesture,
  configureComposerSendLongPressGesture,
  createComposerSendGestureSession,
  type ComposerSendGesturePoint,
  type ComposerSendPanGestureBuilder,
} from "./composerSendPopupGesture";
import {
  resolveComposerRequeueMode,
  resolveComposerRequeueOptionIcon,
  resolveComposerSendOptionIcon,
  resolveComposerSendPresentation,
} from "./composerSendPresentation";

const THREADS_DIR = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));

class RecordedSendPanGesture implements ComposerSendPanGestureBuilder<RecordedSendPanGesture> {
  readonly config: {
    activateAfterLongPress?: number;
    minDistance?: number;
    shouldCancelWhenOutside?: boolean;
    cancelsTouchesInView?: boolean;
    runOnJS?: boolean;
  } = {};
  readonly callbacks: {
    onBegin?: () => void;
    onStart?: (event: ComposerSendGesturePoint) => void;
    onUpdate?: (event: ComposerSendGesturePoint) => void;
    onEnd?: (event: ComposerSendGesturePoint, success: boolean) => void;
    onFinalize?: (event: ComposerSendGesturePoint, success: boolean) => void;
  } = {};

  activateAfterLongPress(durationMs: number) {
    this.config.activateAfterLongPress = durationMs;
    return this;
  }
  minDistance(distance: number) {
    this.config.minDistance = distance;
    return this;
  }
  shouldCancelWhenOutside(value: boolean) {
    this.config.shouldCancelWhenOutside = value;
    return this;
  }
  cancelsTouchesInView(value: boolean) {
    this.config.cancelsTouchesInView = value;
    return this;
  }
  runOnJS(value: boolean) {
    this.config.runOnJS = value;
    return this;
  }
  onBegin(callback: () => void) {
    this.callbacks.onBegin = callback;
    return this;
  }
  onStart(callback: (event: ComposerSendGesturePoint) => void) {
    this.callbacks.onStart = callback;
    return this;
  }
  onUpdate(callback: (event: ComposerSendGesturePoint) => void) {
    this.callbacks.onUpdate = callback;
    return this;
  }
  onEnd(callback: (event: ComposerSendGesturePoint, success: boolean) => void) {
    this.callbacks.onEnd = callback;
    return this;
  }
  onFinalize(callback: (event: ComposerSendGesturePoint, success: boolean) => void) {
    this.callbacks.onFinalize = callback;
    return this;
  }
}

const idle = {
  editingQueuedMessage: false,
  running: false,
  canSteer: false,
  followUpBehavior: "queue",
  deliveryDeferred: false,
} as const;

const emptyMailboxComposer = {
  isMailboxMode: true,
  isDraft: false,
  queueable: true,
  hasContent: false,
  editingQueuedMessage: false,
  dictationActive: false,
  pendingInput: false,
  interactionLocked: false,
  primaryActionOccupied: false,
  compactRowWidth: 390,
} as const;

describe("resolveComposerSendPresentation", () => {
  it("never promises steering the provider cannot do", () => {
    const presentation = resolveComposerSendPresentation({
      ...idle,
      running: true,
      canSteer: false,
      followUpBehavior: "steer",
    });

    expect(presentation.label).toBe("Queue");
    expect(presentation.action).toBe("queue");
    expect(presentation.alternate).toBeNull();
    expect(presentation.offersFollowUpChoice).toBe(false);
    expect(presentation.options).toEqual([]);
  });

  it("populates mailbox stay and follow-up options matching the Telegram popup model", () => {
    const idleMailbox = resolveComposerSendPresentation({
      ...idle,
      isMailboxMode: true,
      isMailboxAdvanceEligible: true,
    });
    expect(idleMailbox.options.map((option) => option.id)).toEqual(["send-stay"]);

    const runningMailboxSteer = resolveComposerSendPresentation({
      ...idle,
      running: true,
      canSteer: true,
      followUpBehavior: "steer",
      isMailboxMode: true,
      isMailboxAdvanceEligible: true,
    });
    expect(runningMailboxSteer.options.map((option) => option.id)).toEqual([
      "queue-stay",
      "queue",
      "steer-stay",
    ]);

    for (const kind of ["send_stay", "steer", "queue", "steer_stay", "queue_stay"] as const) {
      expect(resolveComposerSendOptionIcon(kind)).toBeTruthy();
    }
  });
});

describe("shouldAdvanceMailboxOnSend", () => {
  it("advances connected non-draft mailbox sends unless stayInThread is true", () => {
    expect(
      shouldAdvanceMailboxOnSend({
        draftMode: false,
        isMailboxMode: true,
        connected: true,
      }),
    ).toBe(true);
    expect(
      shouldAdvanceMailboxOnSend({
        draftMode: false,
        isMailboxMode: true,
        connected: true,
        stayInThread: true,
      }),
    ).toBe(false);
    expect(
      shouldAdvanceMailboxOnSend({
        draftMode: true,
        isMailboxMode: true,
        connected: true,
      }),
    ).toBe(false);
    expect(
      shouldAdvanceMailboxOnSend({
        draftMode: false,
        isMailboxMode: true,
        connected: false,
      }),
    ).toBe(false);
    expect(
      shouldAdvanceMailboxOnSend({
        draftMode: false,
        isMailboxMode: false,
        connected: true,
      }),
    ).toBe(false);
  });
});

describe("composerSendPopupGesture", () => {
  const options: ReadonlyArray<ComposerSendOption> = [
    {
      id: "queue-stay",
      kind: "queue_stay",
      followUp: "queue",
      stayInThread: true,
      isAlternateFollowUp: true,
    },
    {
      id: "steer-stay",
      kind: "steer_stay",
      followUp: "steer",
      stayInThread: true,
      isAlternateFollowUp: false,
    },
  ];
  const optionBoxes: ReadonlyArray<ComposerSendPopupOptionBox> = [
    { option: options[0]!, rect: { x: 140, y: 600, width: 244, height: 48 } },
    { option: options[1]!, rect: { x: 140, y: 652, width: 244, height: 48 } },
  ];

  it("configures a pure JS-thread Pan gesture without Gesture.Native or Gesture.Simultaneous", () => {
    const callbacks = {
      onBegin: vi.fn(),
      onStart: vi.fn(),
      onUpdate: vi.fn(),
      onEnd: vi.fn(),
      onFinalize: vi.fn(),
    };
    const gesture = configureComposerSendLongPressGesture(new RecordedSendPanGesture(), callbacks);
    expect(gesture.config.runOnJS).toBe(true);
    expect(gesture.config.shouldCancelWhenOutside).toBe(false);
    expect(gesture.config.cancelsTouchesInView).toBe(true);
    expect(gesture.config.activateAfterLongPress).toBe(COMPOSER_SEND_LONG_PRESS_DURATION_MS);
    expect(gesture.config.minDistance).toBeGreaterThanOrEqual(1_000);

    expect(
      computeAnchorWindowRectFromGesture(
        { x: 20, y: 22, absoluteX: 354, absoluteY: 762 },
        { width: 44, height: 44 },
      ),
    ).toEqual({ x: 334, y: 740, width: 44, height: 44 });

    const source = NodeFS.readFileSync(
      NodePath.join(THREADS_DIR, "ComposerSendOptionsButton.tsx"),
      "utf8",
    );
    const codeOnly = source.replace(/\/\*[\s\S]*?\*\/|\/\/.*$/gm, "");
    expect(codeOnly).not.toContain("Gesture.Native");
    expect(codeOnly).not.toContain("Gesture.Simultaneous");
    expect(codeOnly).not.toContain("<Modal");
  });

  it("runs quick tap immediately, selects on slide-up release, keeps open on Send release, and dismisses when slid off", () => {
    const onOpen = vi.fn();
    const onHoverChange = vi.fn();
    const onSelect = vi.fn();
    const onKeepOpen = vi.fn();
    const onDismiss = vi.fn();
    const onQuickTap = vi.fn();

    const session = createComposerSendGestureSession({
      readAnchorSize: () => ({ width: 44, height: 44 }),
      readOptionBoxes: () => optionBoxes,
      onOpen,
      onHoverChange,
      onSelect,
      onKeepOpen,
      onDismiss,
      onQuickTap,
    });

    // Quick tap (< 250ms, onStart never fires) triggers immediate default send.
    session.onBegin();
    session.onPress();
    expect(onQuickTap).toHaveBeenCalledTimes(1);
    expect(onOpen).not.toHaveBeenCalled();

    // Long-press -> slide up onto bottom option -> release executes it and suppresses Pressable tap.
    session.onBegin();
    session.onStart({ x: 22, y: 22, absoluteX: 356, absoluteY: 762 });
    expect(onOpen).toHaveBeenCalledTimes(1);
    session.onUpdate({ x: 22, y: -64, absoluteX: 356, absoluteY: 676 });
    session.onUpdate({ x: 20, y: -68, absoluteX: 354, absoluteY: 672 });
    expect(onHoverChange).toHaveBeenCalledTimes(1);
    expect(onHoverChange).toHaveBeenLastCalledWith(options[1]);
    session.onEnd({ x: 20, y: -68, absoluteX: 354, absoluteY: 672 }, true);
    session.onPress();
    expect(onSelect).toHaveBeenCalledExactlyOnceWith(options[1]);
    expect(onQuickTap).toHaveBeenCalledTimes(1);

    // Long-press -> slide onto option -> slide far off -> release cancels without sending.
    onSelect.mockClear();
    onDismiss.mockClear();
    session.onBegin();
    session.onStart({ x: 22, y: 22, absoluteX: 356, absoluteY: 762 });
    session.onUpdate({ x: 22, y: -64, absoluteX: 356, absoluteY: 676 });
    session.onUpdate({ x: -300, y: -200, absoluteX: 34, absoluteY: 540 });
    session.onEnd({ x: -300, y: -200, absoluteX: 34, absoluteY: 540 }, true);
    expect(onSelect).not.toHaveBeenCalled();
    expect(onDismiss).toHaveBeenCalledTimes(1);

    // Long-press -> release directly on Send keeps popup open in tap mode, then tap selects option.
    onKeepOpen.mockClear();
    session.onBegin();
    session.onStart({ x: 22, y: 22, absoluteX: 356, absoluteY: 762 });
    session.onEnd({ x: 22, y: 22, absoluteX: 356, absoluteY: 762 }, true);
    expect(onKeepOpen).toHaveBeenCalledTimes(1);
    expect(onSelect).not.toHaveBeenCalled();
    session.onSelectTap(options[0]!);
    expect(onSelect).toHaveBeenCalledExactlyOnceWith(options[0]);

    // Cancelled gesture dismisses without sending.
    onSelect.mockClear();
    onDismiss.mockClear();
    session.onBegin();
    session.onStart({ x: 22, y: 22, absoluteX: 356, absoluteY: 762 });
    session.onUpdate({ x: 22, y: -64, absoluteX: 356, absoluteY: 676 });
    session.onFinalize({ x: 22, y: -64, absoluteX: 356, absoluteY: 676 }, false);
    expect(onSelect).not.toHaveBeenCalled();
    expect(onDismiss).toHaveBeenCalledTimes(1);
  });

  it("maps every Requeue popup option icon on Android and resolves slide-up releases for Mark read, Settle, and Archive", () => {
    const androidSymbolSource = NodeFS.readFileSync(
      NodePath.join(THREADS_DIR, "../../components/ui/AppSymbol.android.tsx"),
      "utf8",
    );
    for (const kind of ["mark_read", "settle", "archive"] as const) {
      const symbol = resolveComposerRequeueOptionIcon(kind);
      expect(symbol).toBeTruthy();
      expect(androidSymbolSource).toMatch(
        new RegExp(`(?:"${symbol.replace(/\./g, "\\.")}"|\\b${symbol.replace(/\./g, "\\.")})\\s*:`),
      );
    }

    const requeueOptions = resolveComposerRequeueOptions({
      isMailboxMode: true,
      isDraft: false,
      canOperateThread: true,
      isSettled: false,
      isArchived: false,
    });
    const requeueBoxes: ReadonlyArray<ComposerSendPopupOptionBox<ComposerRequeueOption>> =
      requeueOptions.map((option, index) => ({
        option,
        rect: { x: 140, y: 548 + index * 52, width: 244, height: 48 },
      }));
    const onSelect = vi.fn();
    const onQuickTap = vi.fn();
    const onKeepOpen = vi.fn();
    const onDismiss = vi.fn();
    const session = createComposerSendGestureSession<ComposerRequeueOption>({
      readAnchorSize: () => ({ width: 104, height: 44 }),
      readOptionBoxes: () => requeueBoxes,
      onOpen: vi.fn(),
      onHoverChange: vi.fn(),
      onSelect,
      onKeepOpen,
      onDismiss,
      onQuickTap,
    });

    // Slide up slightly from Requeue -> Mark read (bottom row).
    session.onBegin();
    session.onStart({ x: 52, y: 22, absoluteX: 332, absoluteY: 762 });
    session.onUpdate({ x: 52, y: -68, absoluteX: 332, absoluteY: 672 });
    session.onEnd({ x: 52, y: -68, absoluteX: 332, absoluteY: 672 }, true);
    expect(onSelect).toHaveBeenLastCalledWith({ id: "mark-read", kind: "mark_read" });

    // Slide up to middle row -> Settle.
    session.onBegin();
    session.onStart({ x: 52, y: 22, absoluteX: 332, absoluteY: 762 });
    session.onUpdate({ x: 52, y: -120, absoluteX: 332, absoluteY: 620 });
    session.onEnd({ x: 52, y: -120, absoluteX: 332, absoluteY: 620 }, true);
    expect(onSelect).toHaveBeenLastCalledWith({ id: "settle", kind: "settle" });

    // Slide up to top row -> Archive (destructive).
    session.onBegin();
    session.onStart({ x: 52, y: 22, absoluteX: 332, absoluteY: 762 });
    session.onUpdate({ x: 52, y: -172, absoluteX: 332, absoluteY: 568 });
    session.onEnd({ x: 52, y: -172, absoluteX: 332, absoluteY: 568 }, true);
    expect(onSelect).toHaveBeenLastCalledWith({
      id: "archive",
      kind: "archive",
      destructive: true,
    });

    expect(onQuickTap).not.toHaveBeenCalled();
  });
});

describe("resolveComposerRequeueMode", () => {
  it("shows a primary Requeue pill when empty and idle in mailbox mode, and sits beside Stop when working", () => {
    expect(resolveComposerRequeueMode(emptyMailboxComposer)).toBe("primary-pill");
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, compactRowWidth: 0 })).toBe(
      "primary-pill",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, compactRowWidth: 300 })).toBe(
      "primary-icon",
    );
    // Preserves Stop/Resume in the primary slot while still offering Requeue when working/held.
    expect(
      resolveComposerRequeueMode({ ...emptyMailboxComposer, primaryActionOccupied: true }),
    ).toBe("beside-primary");
  });

  it("hides Requeue outside mailbox mode or when text, attachments, drafts, dictation, or edits are active", () => {
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, isMailboxMode: false })).toBe(
      "hidden",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, isDraft: true })).toBe("hidden");
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, queueable: false })).toBe(
      "hidden",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, hasContent: true })).toBe(
      "hidden",
    );
    expect(
      resolveComposerRequeueMode({ ...emptyMailboxComposer, editingQueuedMessage: true }),
    ).toBe("hidden");
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, dictationActive: true })).toBe(
      "hidden",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, pendingInput: true })).toBe(
      "hidden",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, interactionLocked: true })).toBe(
      "hidden",
    );
  });
});
