import {
  isClearComposerCommand,
  isForkComposerCommand,
  parseCaptainCommand,
  parseSideChatCommand,
} from "@t3tools/shared/composerTrigger";
import { isUsageLimitsCommand } from "@t3tools/shared/usageLimits";
import { msg, type Msg } from "gt-i18n";

import { parseCodexFeedbackCommand } from "./threadFeedback.ts";
import { threadWokeAt, type ThreadSnoozeShell } from "./threadSettled.ts";

export const FORK_UNAVAILABLE = msg("Cannot fork from the last response.");

/** History can load after navigation or another edit. Only consume the original command. */
export type ForkLatest = (consumeCommand: () => boolean) => Promise<void>;

export type ComposerDispatchMode = "auto" | "queue" | "steer" | "restart";
export type ActiveTurnComposerAction = Exclude<ComposerDispatchMode, "auto">;
export type ComposerFollowUpBehavior = Extract<ActiveTurnComposerAction, "queue" | "steer">;

export type ComposerSendOptionKind = "send_stay" | "steer" | "queue" | "steer_stay" | "queue_stay";

export type ComposerRequeueOptionKind = "mark_read" | "settle" | "archive";

export interface ComposerRequeueOption {
  readonly id: string;
  readonly kind: ComposerRequeueOptionKind;
  readonly destructive?: boolean | undefined;
}

export interface ResolveComposerRequeueOptionsInput {
  readonly isMailboxMode: boolean;
  readonly isDraft: boolean;
  readonly canOperateThread: boolean;
  readonly isSettled: boolean;
  readonly isArchived: boolean;
  readonly canArchive?: boolean | undefined;
  readonly canSettle?: boolean | undefined;
}

export type MailboxMarkReadShell = ThreadSnoozeShell & {
  readonly updatedAt?: string | null | undefined;
};

/**
 * Advances a mailbox mark-read watermark past any server-stamped completion or snooze wake
 * so client/server clock skew never leaves the row unread.
 */
export function resolveMailboxMarkReadVisitedAt(
  shell: MailboxMarkReadShell | null | undefined,
  nowIso: string,
): string {
  const candidates = [
    nowIso,
    shell?.updatedAt,
    shell?.latestRun?.completedAt,
    shell ? threadWokeAt(shell, { now: nowIso }) : null,
  ];
  let visitedAt = nowIso;
  let visitedAtMs = Date.parse(nowIso);
  for (const candidate of candidates) {
    if (!candidate) continue;
    const ms = Date.parse(candidate);
    if (Number.isFinite(ms) && (!Number.isFinite(visitedAtMs) || ms > visitedAtMs)) {
      visitedAt = candidate;
      visitedAtMs = ms;
    }
  }
  return visitedAt;
}

export const COMPOSER_REQUEUE_OPTION_LABEL: Record<ComposerRequeueOptionKind, string | Msg> = {
  mark_read: msg("Mark read"),
  settle: msg({ context: "verb, thread action" })`Settle`,
  archive: msg({ context: "verb, thread action" })`Archive`,
};

export const COMPOSER_REQUEUE_OPTION_SUBTITLE: Record<ComposerRequeueOptionKind, string | Msg> = {
  mark_read: msg("Clear unread and move to next"),
  settle: msg("Move to Settled and open next"),
  archive: msg("Move thread to Archive"),
};

/** Resolves Requeue popup options top-to-bottom (Mark read nearest the button, Archive at top). */
export function resolveComposerRequeueOptions(
  input: ResolveComposerRequeueOptionsInput,
): ReadonlyArray<ComposerRequeueOption> {
  if (!input.isMailboxMode || input.isDraft) return [];

  const options: ComposerRequeueOption[] = [];
  if (input.canOperateThread && !input.isArchived && input.canArchive !== false) {
    options.push({
      id: "archive",
      kind: "archive",
      destructive: true,
    });
  }
  if (input.canOperateThread && !input.isSettled && input.canSettle !== false) {
    options.push({
      id: "settle",
      kind: "settle",
    });
  }
  options.push({
    id: "mark-read",
    kind: "mark_read",
  });
  return options;
}

export interface ComposerSendOption {
  readonly id: string;
  readonly kind: ComposerSendOptionKind;
  readonly followUp: ActiveTurnComposerAction | undefined;
  readonly stayInThread: boolean;
  readonly isAlternateFollowUp: boolean;
}

export interface ComposerSendRequest {
  readonly followUp?: ActiveTurnComposerAction | undefined;
  readonly stayInThread?: boolean | undefined;
}

export interface ResolveComposerSendOptionsInput {
  readonly editingQueuedMessage: boolean;
  readonly running: boolean;
  readonly canSteer: boolean;
  readonly followUpBehavior: ComposerFollowUpBehavior;
  readonly isMailboxMode: boolean;
  readonly isMailboxAdvanceEligible: boolean;
  readonly deliveryDeferred: boolean;
}

export const COMPOSER_SEND_LONG_PRESS_DURATION_MS = 250;
export const COMPOSER_SEND_LONG_PRESS_MOVE_SLOP_PX = 10;

export const COMPOSER_SEND_OPTION_LABEL: Record<ComposerSendOptionKind, string | Msg> = {
  send_stay: msg("Send & stay"),
  steer: msg({ context: "verb, sends the message into the running turn" })`Steer`,
  queue: msg({ context: "verb, sends the message after the current turn" })`Queue`,
  steer_stay: msg("Steer & stay"),
  queue_stay: msg("Queue & stay"),
};

export const COMPOSER_SEND_OPTION_SUBTITLE: Record<ComposerSendOptionKind, string | Msg> = {
  send_stay: msg("Stay in this thread"),
  steer: msg("Interrupt what the agent is doing"),
  queue: msg("Run after the current turn"),
  steer_stay: msg("Interrupt turn and stay in this thread"),
  queue_stay: msg("Run after turn and stay in this thread"),
};

/** Resolves secondary Send popup options ordered top-to-bottom (most common target nearest Send). */
export function resolveComposerSendOptions(
  input: ResolveComposerSendOptionsInput,
): ReadonlyArray<ComposerSendOption> {
  if (input.editingQueuedMessage) return [];
  const canAdvanceMailbox = input.isMailboxMode && input.isMailboxAdvanceEligible;

  if (!input.running) {
    if (!canAdvanceMailbox) return [];
    if (input.deliveryDeferred) {
      return [
        {
          id: "queue-stay",
          kind: "queue_stay",
          followUp: undefined,
          stayInThread: true,
          isAlternateFollowUp: false,
        },
      ];
    }
    return [
      {
        id: "send-stay",
        kind: "send_stay",
        followUp: undefined,
        stayInThread: true,
        isAlternateFollowUp: false,
      },
    ];
  }

  if (!input.canSteer) {
    if (!canAdvanceMailbox) return [];
    return [
      {
        id: "queue-stay",
        kind: "queue_stay",
        followUp: "queue",
        stayInThread: true,
        isAlternateFollowUp: false,
      },
    ];
  }

  if (input.followUpBehavior === "steer") {
    if (!canAdvanceMailbox) {
      return [
        {
          id: "queue",
          kind: "queue",
          followUp: "queue",
          stayInThread: false,
          isAlternateFollowUp: true,
        },
      ];
    }
    return [
      {
        id: "queue-stay",
        kind: "queue_stay",
        followUp: "queue",
        stayInThread: true,
        isAlternateFollowUp: true,
      },
      {
        id: "queue",
        kind: "queue",
        followUp: "queue",
        stayInThread: false,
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
  }

  if (!canAdvanceMailbox) {
    return [
      {
        id: "steer",
        kind: "steer",
        followUp: "steer",
        stayInThread: false,
        isAlternateFollowUp: true,
      },
    ];
  }

  return [
    {
      id: "steer-stay",
      kind: "steer_stay",
      followUp: "steer",
      stayInThread: true,
      isAlternateFollowUp: true,
    },
    {
      id: "steer",
      kind: "steer",
      followUp: "steer",
      stayInThread: false,
      isAlternateFollowUp: true,
    },
    {
      id: "queue-stay",
      kind: "queue_stay",
      followUp: "queue",
      stayInThread: true,
      isAlternateFollowUp: false,
    },
  ];
}

export interface ComposerSendPopupPoint {
  readonly x: number;
  readonly y: number;
}

export interface ComposerSendPopupRect {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

export interface ComposerSendPopupOptionBox<
  Option extends { readonly id: string } = ComposerSendOption,
> {
  readonly option: Option;
  readonly rect: ComposerSendPopupRect;
}

export interface ComposerSendPopupFrame {
  readonly left: number;
  readonly bottom: number;
  readonly width: number;
  readonly maxHeight: number;
}

export type ComposerSendPopupReleaseOutcome<
  Option extends { readonly id: string } = ComposerSendOption,
> =
  | { readonly action: "select"; readonly option: Option }
  | { readonly action: "keep-open" }
  | { readonly action: "dismiss" };

const DEFAULT_POPUP_MARGIN = 12;
const DEFAULT_POPUP_GAP = 8;
const DEFAULT_HORIZONTAL_SLOP = 28;
const DEFAULT_VERTICAL_SLOP = 3;
const DEFAULT_ANCHOR_KEEP_OPEN_SLOP = 14;

function pointInsideRect(
  point: ComposerSendPopupPoint,
  rect: ComposerSendPopupRect,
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

function distanceSquaredToRectCenter(
  point: ComposerSendPopupPoint,
  rect: ComposerSendPopupRect,
): number {
  const cx = rect.x + rect.width / 2;
  const cy = rect.y + rect.height / 2;
  const dx = point.x - cx;
  const dy = point.y - cy;
  return dx * dx + dy * dy;
}

/**
 * Computes a viewport-clamped frame directly above and right-aligned to the Send button.
 */
export function computeComposerSendPopupFrame(input: {
  readonly anchor: ComposerSendPopupRect;
  readonly viewportWidth: number;
  readonly viewportHeight: number;
  readonly desiredWidth: number;
  readonly margin?: number;
  readonly gap?: number;
  readonly insets?: {
    readonly top?: number;
    readonly bottom?: number;
    readonly left?: number;
    readonly right?: number;
  };
  readonly hinge?: { readonly x: number; readonly width: number } | null;
}): ComposerSendPopupFrame {
  const margin = input.margin ?? DEFAULT_POPUP_MARGIN;
  const gap = input.gap ?? DEFAULT_POPUP_GAP;
  const safeTop = Math.max(margin, (input.insets?.top ?? 0) + margin);
  const safeBottom = Math.max(margin, (input.insets?.bottom ?? 0) + margin);
  const safeLeftInset = Math.max(margin, (input.insets?.left ?? 0) + margin);
  const safeRightInset = Math.max(margin, (input.insets?.right ?? 0) + margin);

  let regionStart = 0;
  let regionEnd = input.viewportWidth;
  if (input.hinge) {
    const anchorCenterX = input.anchor.x + input.anchor.width / 2;
    if (anchorCenterX < input.hinge.x) regionEnd = input.hinge.x;
    else regionStart = input.hinge.x + input.hinge.width;
  }

  const minLeft = regionStart + (regionStart === 0 ? safeLeftInset : margin);
  const maxRight = regionEnd - (regionEnd === input.viewportWidth ? safeRightInset : margin);
  const availableWidth = Math.max(120, maxRight - minLeft);
  const width = Math.min(input.desiredWidth, availableWidth);
  const maxLeft = Math.max(minLeft, maxRight - width);
  const preferredLeft = input.anchor.x + input.anchor.width - width;
  const left = Math.min(Math.max(preferredLeft, minLeft), maxLeft);
  const bottom = Math.max(safeBottom, input.viewportHeight - input.anchor.y + gap);
  const maxHeight = Math.max(120, input.viewportHeight - safeTop - bottom);

  return { left, bottom, width, maxHeight };
}

/**
 * Hit-tests a live pointer coordinate against rendered composer popup option rows.
 * Exact hits win; horizontal swipe slop catches slight thumb drift within a row's vertical band.
 */
export function resolveComposerSendPopupHit<
  Option extends { readonly id: string } = ComposerSendOption,
>(
  point: ComposerSendPopupPoint | null,
  boxes: ReadonlyArray<ComposerSendPopupOptionBox<Option>>,
  options?: {
    readonly horizontalSlop?: number;
    readonly verticalSlop?: number;
  },
): Option | null {
  if (point === null || boxes.length === 0) return null;
  const horizontalSlop = options?.horizontalSlop ?? DEFAULT_HORIZONTAL_SLOP;
  const verticalSlop = options?.verticalSlop ?? DEFAULT_VERTICAL_SLOP;

  let exactMatch: ComposerSendPopupOptionBox<Option> | null = null;
  let exactDist = Number.POSITIVE_INFINITY;
  for (const box of boxes) {
    if (pointInsideRect(point, box.rect, 0, verticalSlop)) {
      const dist = distanceSquaredToRectCenter(point, box.rect);
      if (dist < exactDist) {
        exactDist = dist;
        exactMatch = box;
      }
    }
  }
  if (exactMatch !== null) return exactMatch.option;

  let slopMatch: ComposerSendPopupOptionBox<Option> | null = null;
  let slopDist = Number.POSITIVE_INFINITY;
  for (const box of boxes) {
    if (pointInsideRect(point, box.rect, horizontalSlop, verticalSlop)) {
      const dist = distanceSquaredToRectCenter(point, box.rect);
      if (dist < slopDist) {
        slopDist = dist;
        slopMatch = box;
      }
    }
  }
  return slopMatch?.option ?? null;
}

/** Resolves long-press-and-slide release: over option selects, over anchor keeps open, else dismisses. */
export function resolveComposerSendPopupReleaseOutcome<
  Option extends { readonly id: string } = ComposerSendOption,
>(input: {
  readonly point: ComposerSendPopupPoint | null;
  readonly hoveredOption: Option | null;
  readonly anchorRect: ComposerSendPopupRect;
  readonly optionBoxes: ReadonlyArray<ComposerSendPopupOptionBox<Option>>;
  readonly cancelled: boolean;
  readonly anchorKeepOpenSlop?: number;
  readonly horizontalSlop?: number;
  readonly verticalSlop?: number;
}): ComposerSendPopupReleaseOutcome<Option> {
  if (input.cancelled) return { action: "dismiss" };

  const hit =
    input.point !== null
      ? resolveComposerSendPopupHit(input.point, input.optionBoxes, {
          ...(input.horizontalSlop === undefined ? {} : { horizontalSlop: input.horizontalSlop }),
          ...(input.verticalSlop === undefined ? {} : { verticalSlop: input.verticalSlop }),
        })
      : input.hoveredOption;

  if (hit !== null) {
    return { action: "select", option: hit };
  }

  const keepOpenSlop = input.anchorKeepOpenSlop ?? DEFAULT_ANCHOR_KEEP_OPEN_SLOP;
  if (
    input.point !== null &&
    pointInsideRect(input.point, input.anchorRect, keepOpenSlop, keepOpenSlop)
  ) {
    return { action: "keep-open" };
  }

  return { action: "dismiss" };
}

export function shouldAdvanceMailboxOnSend(input: {
  readonly draftMode: boolean;
  readonly isMailboxMode: boolean;
  readonly connected?: boolean | undefined;
  readonly stayInThread?: boolean | undefined;
}): boolean {
  return (
    !input.draftMode &&
    input.isMailboxMode &&
    input.connected !== false &&
    input.stayInThread !== true
  );
}

export function resolveComposerDispatchMode(input: {
  readonly running: boolean;
  readonly alternateModifier: boolean;
  readonly activeTurnDefault?: ActiveTurnComposerAction;
  /** False while the active turn cannot take steering input, such as an explicit /compact. */
  readonly canSteer?: boolean;
}): ComposerDispatchMode {
  if (!input.running) return "auto";
  if (input.canSteer === false) return "queue";
  const defaultAction = input.activeTurnDefault ?? "steer";
  if (input.alternateModifier) return defaultAction === "queue" ? "steer" : "queue";
  return defaultAction;
}

// Automatic compaction takes steers only where the provider says a steer leaves it running.
export function compactionBlocksSteering(input: {
  readonly compactCommandIsActive: boolean;
  readonly compactionRunning: boolean;
  readonly steersDuringCompaction: boolean;
  readonly run: { readonly userMessageId: string } | undefined;
  readonly messages:
    | ReadonlyArray<{
        readonly id: string;
        readonly text: string;
        readonly attachments?: ReadonlyArray<unknown>;
      }>
    | undefined;
}): boolean {
  if (input.compactCommandIsActive) return true;
  if (!input.compactionRunning) return false;
  if (!input.steersDuringCompaction) return true;
  if (input.run === undefined) return false;
  const message = input.messages?.find((message) => message.id === input.run?.userMessageId);
  return (
    (message?.attachments?.length ?? 0) === 0 &&
    /^\/compact(?:\s|$)/i.test(message?.text.trim() ?? "")
  );
}

export function alternateComposerDispatchAction(
  activeTurnDefault?: ActiveTurnComposerAction,
): ActiveTurnComposerAction {
  return resolveComposerDispatchMode({
    running: true,
    alternateModifier: true,
    ...(activeTurnDefault === undefined ? {} : { activeTurnDefault }),
  }) as ActiveTurnComposerAction;
}

const SEND_REPEAT_STOP_GUARD_MS = 500;
// Wider than the jitter of a double click or double tap, narrower than the button Stop appears in.
const SEND_REPEAT_STOP_GUARD_DISTANCE = 10;

export interface ComposerPress {
  readonly at: number;
  readonly x: number;
  readonly y: number;
  /** The input that pressed, such as mouse, pen or touch. */
  readonly source: string | null;
}

/**
 * Stop takes Send's place once the draft is sent. A press on it repeats the send when the same
 * input lands in the same spot this soon after; any other press was aimed at Stop.
 */
export function stopPressRepeatsSend(send: ComposerPress, stop: ComposerPress): boolean {
  return (
    stop.at - send.at < SEND_REPEAT_STOP_GUARD_MS &&
    stop.source === send.source &&
    Math.hypot(stop.x - send.x, stop.y - send.y) <= SEND_REPEAT_STOP_GUARD_DISTANCE
  );
}

/** The composer runs these drafts itself, so they never queue for or steer a running turn. */
export function composerRunsDraftLocally(input: {
  readonly text: string;
  /** The text a send reads commands from, when it strips more than `text`. */
  readonly commandText?: string;
  readonly holdsOnlyText: boolean;
  readonly sideChat: boolean;
  readonly usageLimits: boolean;
  readonly codexFeedback: boolean;
  readonly freshSession: boolean;
  readonly fork: boolean;
  readonly captain: boolean;
}): boolean {
  if (input.sideChat && parseSideChatCommand(input.text) !== null) return true;
  if (!input.holdsOnlyText) return false;
  const commandText = input.commandText ?? input.text;
  return (
    (input.usageLimits && isUsageLimitsCommand(input.text)) ||
    (input.codexFeedback && parseCodexFeedbackCommand(commandText) !== null) ||
    (input.fork && isForkComposerCommand(commandText)) ||
    (input.captain && parseCaptainCommand(commandText)?.prompt === "") ||
    (input.freshSession && isClearComposerCommand(commandText))
  );
}
