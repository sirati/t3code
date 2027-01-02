import type { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type UrgentThreadEntry,
  type UrgentThreadMap,
  urgentThreadMapKey,
  type UserMessageRecord,
} from "@t3tools/contracts/userMessage";
import { msg, mSource } from "gt-react";

import type { MessageResolver } from "../i18n/messages";

export const DEFAULT_NON_URGENT_AUTO_DISMISS_MS = 5_000;

export function urgentNotificationId(input: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly messageId: MessageId;
}): string {
  return `${input.environmentId}:${input.threadId}:${input.messageId}`;
}

export interface UrgentNotificationItem {
  readonly id: string;
  readonly messageId: MessageId;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly threadTitle: string;
  readonly executiveSummary: string;
  readonly problem: string;
  readonly why: string;
  readonly suggestedSolution: string;
  readonly details: string;
  readonly deliveredAt: string;
  readonly onOpenThread?: (() => void) | undefined;
  readonly onDismiss?: (() => void) | undefined;
}

export type QueuedNonUrgentNotificationKind = "status_update" | "requesting_feedback" | "standard";

export interface QueuedNonUrgentNotification {
  readonly id: string;
  readonly kind: QueuedNonUrgentNotificationKind;
  readonly messageId?: MessageId | undefined;
  readonly environmentId?: EnvironmentId | undefined;
  readonly threadId?: ThreadId | undefined;
  readonly threadTitle?: string | undefined;
  readonly title: string;
  readonly executiveSummary?: string | undefined;
  readonly body?: string | undefined;
  readonly mainAchievement?: string | undefined;
  readonly problem?: string | undefined;
  readonly why?: string | undefined;
  readonly suggestedSolution?: string | undefined;
  readonly details?: string | undefined;
  readonly deliveredAt?: string | undefined;
  /** Visible auto-dismiss duration in ms. Defaults to DEFAULT_NON_URGENT_AUTO_DISMISS_MS. <= 0 or Infinity disables auto-dismiss. */
  readonly autoDismissMs?: number | undefined;
  readonly onOpenThread?: (() => void) | undefined;
  readonly onDismiss?: (() => void) | undefined;
  readonly onAutoDismiss?: (() => void) | undefined;
  /** Invoked when a deferred non-urgent notification first becomes visible after urgent notifications clear. */
  readonly onBecomeVisible?: (() => void) | undefined;
}

export interface NotificationQueueSnapshot {
  /** Active urgent notifications ordered newest-first (index 0 overlays older urgent notifications). */
  readonly activeUrgent: ReadonlyArray<UrgentNotificationItem>;
  /** Frontmost active urgent notification, or null when no urgent notification is active. */
  readonly frontUrgent: UrgentNotificationItem | null;
  readonly hasActiveUrgent: boolean;
  /** Currently visible non-urgent notifications (always empty while any urgent notification is active). */
  readonly visibleNonUrgent: ReadonlyArray<QueuedNonUrgentNotification>;
  /** Non-urgent notifications held behind active urgent notifications with auto-dismiss timers paused/unstarted. */
  readonly queuedNonUrgent: ReadonlyArray<QueuedNonUrgentNotification>;
  /** Active urgent threads keyed by `${environmentId}:${threadId}` for mailbox top-priority sorting. */
  readonly urgentThreadMap: UrgentThreadMap;
}

export interface EnqueueUserMessageInput {
  readonly environmentId: EnvironmentId;
  readonly record: UserMessageRecord;
  readonly autoDismissMs?: number | undefined;
  readonly resolveMessage?: MessageResolver | undefined;
  readonly onOpenThread?: (() => void) | undefined;
  readonly onDismiss?: (() => void) | undefined;
  readonly onAutoDismiss?: (() => void) | undefined;
  readonly onBecomeVisible?: (() => void) | undefined;
}

export interface NotificationQueueClock {
  readonly now: () => number;
  readonly setTimeout: (callback: () => void, delayMs: number) => ReturnType<typeof setTimeout>;
  readonly clearTimeout: (handle: ReturnType<typeof setTimeout>) => void;
}

export interface NotificationQueueController {
  readonly getSnapshot: () => NotificationQueueSnapshot;
  readonly subscribe: (listener: () => void) => () => void;
  readonly enqueueUrgent: (notification: UrgentNotificationItem) => void;
  readonly dismissUrgent: (id: string) => boolean;
  readonly enqueueNonUrgent: (notification: QueuedNonUrgentNotification) => void;
  readonly dismissNonUrgent: (id: string) => boolean;
  readonly enqueueUserMessage: (input: EnqueueUserMessageInput) => string;
  readonly getRemainingAutoDismissMs: (id: string) => number | null;
  readonly clear: () => void;
}

interface NonUrgentRuntimeEntry {
  notification: QueuedNonUrgentNotification;
  remainingMs: number;
  startedAtMs: number | null;
  timerId: ReturnType<typeof setTimeout> | null;
  hasBeenVisible: boolean;
}

const DEFAULT_CLOCK: NotificationQueueClock = {
  now: () => Date.now(),
  setTimeout: (callback, delayMs) => globalThis.setTimeout(callback, delayMs),
  clearTimeout: (handle) => globalThis.clearTimeout(handle),
};

export function buildUrgentThreadMap(
  activeUrgent: ReadonlyArray<UrgentNotificationItem>,
): UrgentThreadMap {
  const map = new Map<string, UrgentThreadEntry>();
  // activeUrgent is newest-first, so the first entry seen per thread is the latest urgent alert.
  for (const item of activeUrgent) {
    const key = urgentThreadMapKey({
      environmentId: item.environmentId,
      threadId: item.threadId,
    });
    if (map.has(key)) continue;
    map.set(key, {
      messageId: item.messageId,
      threadId: item.threadId,
      environmentId: item.environmentId,
      executiveSummary: item.executiveSummary,
      urgentAt: item.deliveredAt,
    });
  }
  return map;
}

function shouldAutoDismiss(autoDismissMs: number): boolean {
  return Number.isFinite(autoDismissMs) && autoDismissMs > 0;
}

/**
 * Blocking urgent queue: urgent alerts require explicit dismissal and overlay only other urgent
 * alerts; non-urgent alerts stay behind urgent with paused/unstarted timers until all urgent clear.
 */
export function createNotificationQueueController(
  clock: NotificationQueueClock = DEFAULT_CLOCK,
): NotificationQueueController {
  // Map insertion order is oldest -> newest; snapshot exposes newest-first so newest overlays older.
  const urgentEntries = new Map<string, UrgentNotificationItem>();
  const nonUrgentEntries = new Map<string, NonUrgentRuntimeEntry>();
  const listeners = new Set<() => void>();

  const buildSnapshot = (): NotificationQueueSnapshot => {
    const activeUrgent = Array.from(urgentEntries.values()).toReversed();
    const hasActiveUrgent = activeUrgent.length > 0;
    const allNonUrgent = Array.from(nonUrgentEntries.values(), (entry) => entry.notification);
    return {
      activeUrgent,
      frontUrgent: activeUrgent[0] ?? null,
      hasActiveUrgent,
      visibleNonUrgent: hasActiveUrgent ? [] : allNonUrgent,
      queuedNonUrgent: hasActiveUrgent ? allNonUrgent : [],
      urgentThreadMap: buildUrgentThreadMap(activeUrgent),
    };
  };

  let snapshot: NotificationQueueSnapshot = buildSnapshot();

  const publish = () => {
    snapshot = buildSnapshot();
    for (const listener of listeners) {
      listener();
    }
  };

  const cancelTimer = (entry: NonUrgentRuntimeEntry) => {
    if (entry.timerId === null) return;
    clock.clearTimeout(entry.timerId);
    entry.timerId = null;
  };

  const pauseAllNonUrgent = () => {
    const nowMs = clock.now();
    for (const entry of nonUrgentEntries.values()) {
      cancelTimer(entry);
      if (entry.startedAtMs !== null) {
        const elapsed = Math.max(0, nowMs - entry.startedAtMs);
        entry.remainingMs = Math.max(0, entry.remainingMs - elapsed);
        entry.startedAtMs = null;
      }
    }
  };

  const startNonUrgentTimer = (entry: NonUrgentRuntimeEntry) => {
    const configuredMs = entry.notification.autoDismissMs ?? DEFAULT_NON_URGENT_AUTO_DISMISS_MS;
    if (!shouldAutoDismiss(configuredMs)) return;
    if (entry.timerId !== null) return;

    const delayMs = Math.max(0, entry.remainingMs);
    entry.startedAtMs = clock.now();
    entry.timerId = clock.setTimeout(() => {
      entry.timerId = null;
      entry.startedAtMs = null;
      entry.remainingMs = 0;
      const current = nonUrgentEntries.get(entry.notification.id);
      if (current !== entry) return;
      nonUrgentEntries.delete(entry.notification.id);
      publish();
      entry.notification.onAutoDismiss?.();
    }, delayMs);
  };

  const resumeAllNonUrgent = (): ReadonlyArray<() => void> => {
    const becameVisibleCallbacks: Array<() => void> = [];
    for (const entry of nonUrgentEntries.values()) {
      if (!entry.hasBeenVisible) {
        entry.hasBeenVisible = true;
        if (entry.notification.onBecomeVisible !== undefined) {
          becameVisibleCallbacks.push(entry.notification.onBecomeVisible);
        }
      }
      startNonUrgentTimer(entry);
    }
    return becameVisibleCallbacks;
  };

  const enqueueUrgent: NotificationQueueController["enqueueUrgent"] = (notification) => {
    const wasBlocked = urgentEntries.size > 0;
    if (!wasBlocked && nonUrgentEntries.size > 0) {
      pauseAllNonUrgent();
    }
    // Move to the end of map order so newest urgent overlays previous urgent notifications.
    urgentEntries.delete(notification.id);
    urgentEntries.set(notification.id, notification);
    publish();
  };

  const dismissUrgent: NotificationQueueController["dismissUrgent"] = (id) => {
    const existing = urgentEntries.get(id);
    if (existing === undefined) return false;
    urgentEntries.delete(id);

    const becameVisibleCallbacks = urgentEntries.size === 0 ? resumeAllNonUrgent() : [];
    publish();

    existing.onDismiss?.();
    for (const callback of becameVisibleCallbacks) {
      callback();
    }
    return true;
  };

  const enqueueNonUrgent: NotificationQueueController["enqueueNonUrgent"] = (notification) => {
    const existing = nonUrgentEntries.get(notification.id);
    if (existing !== undefined) {
      cancelTimer(existing);
      nonUrgentEntries.delete(notification.id);
    }

    const autoDismissMs = notification.autoDismissMs ?? DEFAULT_NON_URGENT_AUTO_DISMISS_MS;
    const entry: NonUrgentRuntimeEntry = {
      notification,
      remainingMs: autoDismissMs,
      startedAtMs: null,
      timerId: null,
      hasBeenVisible: false,
    };
    nonUrgentEntries.set(notification.id, entry);

    if (urgentEntries.size === 0) {
      entry.hasBeenVisible = true;
      startNonUrgentTimer(entry);
      publish();
      notification.onBecomeVisible?.();
      return;
    }

    // Active urgent notification present: stay behind urgent without starting the timer.
    publish();
  };

  const dismissNonUrgent: NotificationQueueController["dismissNonUrgent"] = (id) => {
    const existing = nonUrgentEntries.get(id);
    if (existing === undefined) return false;
    cancelTimer(existing);
    nonUrgentEntries.delete(id);
    publish();
    existing.notification.onDismiss?.();
    return true;
  };

  const enqueueUserMessage: NotificationQueueController["enqueueUserMessage"] = ({
    environmentId,
    record,
    autoDismissMs,
    resolveMessage = mSource,
    onOpenThread,
    onDismiss,
    onAutoDismiss,
    onBecomeVisible,
  }) => {
    const id = urgentNotificationId({
      environmentId,
      threadId: record.threadId,
      messageId: record.messageId,
    });
    if (record.content.kind === "urgent") {
      enqueueUrgent({
        id,
        messageId: record.messageId,
        environmentId,
        threadId: record.threadId,
        threadTitle: record.threadTitle,
        executiveSummary: record.content.executiveSummary,
        problem: record.content.problem,
        why: record.content.why,
        suggestedSolution: record.content.suggestedSolution,
        details: record.content.details,
        deliveredAt: record.deliveredAt,
        onOpenThread,
        onDismiss,
      });
      return id;
    }

    if (record.content.kind === "status_update") {
      enqueueNonUrgent({
        id,
        kind: "status_update",
        messageId: record.messageId,
        environmentId,
        threadId: record.threadId,
        threadTitle: record.threadTitle,
        title: resolveMessage(msg("Status update")),
        executiveSummary: record.content.executiveSummary,
        mainAchievement: record.content.mainAchievement,
        ...(record.content.details === undefined ? {} : { details: record.content.details }),
        deliveredAt: record.deliveredAt,
        autoDismissMs,
        onOpenThread,
        onDismiss,
        onAutoDismiss,
        onBecomeVisible,
      });
      return id;
    }

    enqueueNonUrgent({
      id,
      kind: "requesting_feedback",
      messageId: record.messageId,
      environmentId,
      threadId: record.threadId,
      threadTitle: record.threadTitle,
      title: resolveMessage(msg("Feedback requested")),
      executiveSummary: record.content.executiveSummary,
      problem: record.content.problem,
      why: record.content.why,
      suggestedSolution: record.content.suggestedSolution,
      details: record.content.details,
      deliveredAt: record.deliveredAt,
      autoDismissMs,
      onOpenThread,
      onDismiss,
      onAutoDismiss,
      onBecomeVisible,
    });
    return id;
  };

  const getRemainingAutoDismissMs: NotificationQueueController["getRemainingAutoDismissMs"] = (
    id,
  ) => {
    const entry = nonUrgentEntries.get(id);
    if (entry === undefined) return null;
    if (entry.startedAtMs === null) return entry.remainingMs;
    const elapsed = Math.max(0, clock.now() - entry.startedAtMs);
    return Math.max(0, entry.remainingMs - elapsed);
  };

  const clear: NotificationQueueController["clear"] = () => {
    const hadAny = urgentEntries.size > 0 || nonUrgentEntries.size > 0;
    for (const entry of nonUrgentEntries.values()) {
      cancelTimer(entry);
    }
    urgentEntries.clear();
    nonUrgentEntries.clear();
    if (hadAny) publish();
  };

  return {
    getSnapshot: () => snapshot,
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    enqueueUrgent,
    dismissUrgent,
    enqueueNonUrgent,
    dismissNonUrgent,
    enqueueUserMessage,
    getRemainingAutoDismissMs,
    clear,
  };
}

export const notificationQueueController: NotificationQueueController =
  createNotificationQueueController();
