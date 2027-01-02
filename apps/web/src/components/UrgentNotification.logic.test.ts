import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";

import {
  USER_MESSAGE_ID_PREFIX,
  urgentThreadMapKey,
} from "../../../../packages/contracts/src/userMessage";
import {
  createNotificationQueueController,
  DEFAULT_NON_URGENT_AUTO_DISMISS_MS,
  urgentNotificationId,
  type QueuedNonUrgentNotification,
  type UrgentNotificationItem,
} from "./UrgentNotification.logic";

const envId = EnvironmentId.make("env-1");
const threadA = ThreadId.make("thread-a");
const threadB = ThreadId.make("thread-b");

function makeUrgent(
  suffix: string,
  overrides: Partial<UrgentNotificationItem> = {},
): UrgentNotificationItem {
  const messageId =
    overrides.messageId ?? MessageId.make(`${USER_MESSAGE_ID_PREFIX}urgent-${suffix}`);
  const threadId = overrides.threadId ?? threadA;
  return {
    id: urgentNotificationId({ environmentId: envId, threadId, messageId }),
    messageId,
    environmentId: envId,
    threadId,
    threadTitle: `Thread ${suffix}`,
    executiveSummary: `Urgent summary ${suffix}`,
    problem: `Problem ${suffix}`,
    why: `Why ${suffix}`,
    suggestedSolution: `Solution ${suffix}`,
    details: `Details ${suffix}`,
    deliveredAt: "2026-12-23T11:00:00.000Z",
    ...overrides,
  };
}

function makeNonUrgent(
  id: string,
  overrides: Partial<QueuedNonUrgentNotification> = {},
): QueuedNonUrgentNotification {
  return {
    id,
    kind: "status_update",
    environmentId: envId,
    threadId: threadB,
    threadTitle: "Background task",
    title: "Status update",
    executiveSummary: `Summary ${id}`,
    mainAchievement: `Achievement ${id}`,
    autoDismissMs: DEFAULT_NON_URGENT_AUTO_DISMISS_MS,
    ...overrides,
  };
}

describe("UrgentNotification.logic", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("never auto-dismisses urgent notifications across arbitrarily long elapsed time", () => {
    vi.useFakeTimers();
    const controller = createNotificationQueueController();
    const urgent = makeUrgent("1");

    controller.enqueueUrgent(urgent);
    expect(controller.getSnapshot().hasActiveUrgent).toBe(true);
    expect(controller.getSnapshot().frontUrgent?.id).toBe(urgent.id);

    // Advance 24 hours: urgent notification MUST remain active.
    vi.advanceTimersByTime(24 * 60 * 60 * 1_000);
    expect(controller.getSnapshot().activeUrgent).toHaveLength(1);
    expect(controller.getSnapshot().frontUrgent?.id).toBe(urgent.id);

    // Explicit dismissal removes it immediately.
    expect(controller.dismissUrgent(urgent.id)).toBe(true);
    expect(controller.getSnapshot().activeUrgent).toHaveLength(0);
    expect(controller.getSnapshot().frontUrgent).toBeNull();
  });

  it("overlays a second urgent notification on top of the first, revealing the first on dismissal", () => {
    vi.useFakeTimers();
    const controller = createNotificationQueueController();
    const urgent1 = makeUrgent("1", {
      threadId: threadA,
      deliveredAt: "2026-12-23T11:00:00.000Z",
    });
    const urgent2 = makeUrgent("2", {
      threadId: threadB,
      deliveredAt: "2026-12-23T11:01:00.000Z",
    });

    controller.enqueueUrgent(urgent1);
    controller.enqueueUrgent(urgent2);

    const snapshot = controller.getSnapshot();
    expect(snapshot.activeUrgent.map((item) => item.id)).toEqual([urgent2.id, urgent1.id]);
    expect(snapshot.frontUrgent?.id).toBe(urgent2.id);
    expect(
      snapshot.urgentThreadMap.has(urgentThreadMapKey({ environmentId: envId, threadId: threadA })),
    ).toBe(true);
    expect(
      snapshot.urgentThreadMap.has(urgentThreadMapKey({ environmentId: envId, threadId: threadB })),
    ).toBe(true);

    // Dismissing the front urgent uncovers urgent1, which remains blocking.
    controller.dismissUrgent(urgent2.id);
    expect(controller.getSnapshot().activeUrgent.map((item) => item.id)).toEqual([urgent1.id]);
    expect(controller.getSnapshot().frontUrgent?.id).toBe(urgent1.id);

    // Dismissing urgent1 clears the urgent stack completely.
    controller.dismissUrgent(urgent1.id);
    expect(controller.getSnapshot().hasActiveUrgent).toBe(false);
    expect(controller.getSnapshot().urgentThreadMap.size).toBe(0);
  });

  it("keeps non-urgent notifications queued behind urgent without starting their auto-dismiss timer, even after >10x timeout", () => {
    vi.useFakeTimers();
    const controller = createNotificationQueueController();
    const onBecomeVisible = vi.fn();
    const onAutoDismiss = vi.fn();

    const urgent1 = makeUrgent("1");
    const urgent2 = makeUrgent("2");
    const nonUrgent = makeNonUrgent("status-1", {
      autoDismissMs: 5_000,
      onBecomeVisible,
      onAutoDismiss,
    });

    controller.enqueueUrgent(urgent1);
    controller.enqueueNonUrgent(nonUrgent);

    // Queued behind urgent, NOT visible, timer NOT started.
    expect(controller.getSnapshot().visibleNonUrgent).toEqual([]);
    expect(controller.getSnapshot().queuedNonUrgent.map((item) => item.id)).toEqual(["status-1"]);
    expect(controller.getRemainingAutoDismissMs("status-1")).toBe(5_000);
    expect(onBecomeVisible).not.toHaveBeenCalled();

    // Advance 60 seconds (12x the 5_000ms autoDismissMs) while urgent sits on screen.
    vi.advanceTimersByTime(60_000);
    expect(controller.getSnapshot().visibleNonUrgent).toEqual([]);
    expect(controller.getSnapshot().queuedNonUrgent.map((item) => item.id)).toEqual(["status-1"]);
    expect(controller.getRemainingAutoDismissMs("status-1")).toBe(5_000);
    expect(onAutoDismiss).not.toHaveBeenCalled();

    // A second urgent overlays the first; dismissing only the second still keeps non-urgent paused.
    controller.enqueueUrgent(urgent2);
    controller.dismissUrgent(urgent2.id);
    vi.advanceTimersByTime(30_000);
    expect(controller.getSnapshot().visibleNonUrgent).toEqual([]);
    expect(controller.getSnapshot().queuedNonUrgent.map((item) => item.id)).toEqual(["status-1"]);
    expect(controller.getRemainingAutoDismissMs("status-1")).toBe(5_000);
    expect(onBecomeVisible).not.toHaveBeenCalled();

    // Explicitly dismissing the last urgent promotes non-urgent to visible and ONLY NOW starts its 5_000ms timer.
    controller.dismissUrgent(urgent1.id);
    expect(onBecomeVisible).toHaveBeenCalledTimes(1);
    expect(controller.getSnapshot().queuedNonUrgent).toEqual([]);
    expect(controller.getSnapshot().visibleNonUrgent.map((item) => item.id)).toEqual(["status-1"]);

    // Still visible after 4_999ms.
    vi.advanceTimersByTime(4_999);
    expect(controller.getSnapshot().visibleNonUrgent.map((item) => item.id)).toEqual(["status-1"]);
    expect(onAutoDismiss).not.toHaveBeenCalled();

    // Auto-dismisses at exactly 5_000ms of visible time.
    vi.advanceTimersByTime(1);
    expect(controller.getSnapshot().visibleNonUrgent).toEqual([]);
    expect(onAutoDismiss).toHaveBeenCalledTimes(1);
  });

  it("pauses an already-visible non-urgent notification's remaining timeout when an urgent arrives and resumes after urgent dismissal", () => {
    vi.useFakeTimers();
    const controller = createNotificationQueueController();
    const onAutoDismiss = vi.fn();
    const nonUrgent = makeNonUrgent("toast-live", {
      kind: "standard",
      title: "Thread completed",
      body: "Build finished cleanly.",
      autoDismissMs: 5_000,
      onAutoDismiss,
    });

    // No urgent active -> visible immediately and timer runs.
    controller.enqueueNonUrgent(nonUrgent);
    expect(controller.getSnapshot().visibleNonUrgent.map((item) => item.id)).toEqual([
      "toast-live",
    ]);

    // Consume 2_000ms of its 5_000ms timeout (3_000ms remaining).
    vi.advanceTimersByTime(2_000);
    expect(controller.getRemainingAutoDismissMs("toast-live")).toBe(3_000);

    // Urgent arrives -> non-urgent moves behind urgent and timer pauses at 3_000ms.
    const urgent = makeUrgent("interrupt");
    controller.enqueueUrgent(urgent);
    expect(controller.getSnapshot().visibleNonUrgent).toEqual([]);
    expect(controller.getSnapshot().queuedNonUrgent.map((item) => item.id)).toEqual(["toast-live"]);
    expect(controller.getRemainingAutoDismissMs("toast-live")).toBe(3_000);

    // Advance 10 minutes while urgent stays open -> remaining stays frozen at 3_000ms.
    vi.advanceTimersByTime(10 * 60 * 1_000);
    expect(controller.getRemainingAutoDismissMs("toast-live")).toBe(3_000);
    expect(onAutoDismiss).not.toHaveBeenCalled();

    // Dismiss urgent -> non-urgent becomes visible again with 3_000ms remaining.
    controller.dismissUrgent(urgent.id);
    expect(controller.getSnapshot().visibleNonUrgent.map((item) => item.id)).toEqual([
      "toast-live",
    ]);

    vi.advanceTimersByTime(2_999);
    expect(controller.getSnapshot().visibleNonUrgent.map((item) => item.id)).toEqual([
      "toast-live",
    ]);
    expect(onAutoDismiss).not.toHaveBeenCalled();

    vi.advanceTimersByTime(1);
    expect(controller.getSnapshot().visibleNonUrgent).toEqual([]);
    expect(onAutoDismiss).toHaveBeenCalledTimes(1);
  });
});
