import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { USER_MESSAGE_ID_PREFIX } from "@t3tools/contracts/userMessage";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { act, fakeTimers, render } from "../../test/render";
import { startUrgentNotificationPortal, UrgentNotificationHost } from "./UrgentNotification";
import {
  createNotificationQueueController,
  urgentNotificationId,
  type UrgentNotificationItem,
} from "./UrgentNotification.logic";

const envId = EnvironmentId.make("env-urgent-ui");
const thread1 = ThreadId.make("thread-urgent-1");
const thread2 = ThreadId.make("thread-urgent-2");

function makeUrgentItem(
  suffix: string,
  overrides: Partial<UrgentNotificationItem> = {},
): UrgentNotificationItem {
  const messageId =
    overrides.messageId ?? MessageId.make(`${USER_MESSAGE_ID_PREFIX}browser-${suffix}`);
  const threadId = overrides.threadId ?? thread1;
  return {
    id: urgentNotificationId({ environmentId: envId, threadId, messageId }),
    messageId,
    environmentId: envId,
    threadId,
    threadTitle: `Production thread ${suffix}`,
    executiveSummary: `Urgent alert ${suffix}`,
    problem: `Problem description ${suffix}`,
    why: `Why this matters ${suffix}`,
    suggestedSolution: `Suggested fix ${suffix}`,
    details: `Detailed stack trace for ${suffix}`,
    deliveredAt: "2026-12-23T11:00:00.000Z",
    ...overrides,
  };
}

describe("UrgentNotification UI", () => {
  it("renders structured fields, keeps urgent open on Open thread, holds non-urgent behind urgent, overlays only other urgent alerts, and reveals non-urgent after explicit Dismiss", async () => {
    const controller = createNotificationQueueController();
    const onOpenThread1 = vi.fn();
    const onDismiss1 = vi.fn();
    const onDismiss2 = vi.fn();
    const onAutoDismissNonUrgent = vi.fn();

    await using _screen = await render(<UrgentNotificationHost controller={controller} />, {
      router: false,
    });

    const urgent1 = makeUrgentItem("1", {
      onOpenThread: onOpenThread1,
      onDismiss: onDismiss1,
    });
    const urgent2 = makeUrgentItem("2", {
      threadId: thread2,
      deliveredAt: "2026-12-23T11:02:00.000Z",
      onDismiss: onDismiss2,
    });

    // 1. Enqueue urgent1 and verify structured fields + expandable details.
    await act(() => {
      controller.enqueueUrgent(urgent1);
    });
    await expect.element(page.getByText("Urgent alert 1")).toBeVisible();
    await expect.element(page.getByText("Problem description 1")).toBeVisible();
    await expect.element(page.getByText("Why this matters 1")).toBeVisible();
    await expect.element(page.getByText("Suggested fix 1")).toBeVisible();
    await expect.element(page.getByText("Detailed stack trace for 1")).not.toBeInTheDocument();

    // Expand details.
    await userEvent.click(page.getByRole("button", { name: "Show details" }));
    await expect.element(page.getByText("Detailed stack trace for 1")).toBeVisible();

    // 2. Clicking "Open thread" navigates WITHOUT dismissing the urgent notification.
    await userEvent.click(page.getByRole("button", { name: "Open thread" }));
    expect(onOpenThread1).toHaveBeenCalledTimes(1);
    expect(onDismiss1).not.toHaveBeenCalled();
    await expect.element(page.getByText("Urgent alert 1")).toBeVisible();

    // 3. Enqueue a non-urgent notification while urgent1 is active: stays hidden behind urgent and never expires.
    {
      using _timers = fakeTimers();
      await act(() => {
        controller.enqueueNonUrgent({
          id: "status-behind-urgent",
          kind: "status_update",
          environmentId: envId,
          threadId: thread2,
          threadTitle: "Background indexing",
          title: "Status update",
          executiveSummary: "Search index refreshed.",
          mainAchievement: "All customer documents are now searchable.",
          autoDismissMs: 5_000,
          onAutoDismiss: onAutoDismissNonUrgent,
        });
      });

      await expect.element(page.getByText("Search index refreshed.")).not.toBeInTheDocument();
      await expect.element(page.getByText("Urgent alert 1")).toBeVisible();

      // Advance 60 seconds (12x timeout): urgent stays open and queued non-urgent never auto-dismisses.
      await act(() => {
        vi.advanceTimersByTime(60_000);
      });
      await expect.element(page.getByText("Urgent alert 1")).toBeVisible();
      await expect.element(page.getByText("Search index refreshed.")).not.toBeInTheDocument();
      expect(onAutoDismissNonUrgent).not.toHaveBeenCalled();
      expect(controller.getRemainingAutoDismissMs("status-behind-urgent")).toBe(5_000);
    }

    // 4. Second urgent notification overlays urgent1 with stacked badge count.
    await act(() => {
      controller.enqueueUrgent(urgent2);
    });
    await expect.element(page.getByText("Urgent alert 2")).toBeVisible();
    await expect.element(page.getByText("2 urgent")).toBeVisible();
    await expect.element(page.getByText("Urgent alert 1")).not.toBeInTheDocument();
    await expect.element(page.getByText("Search index refreshed.")).not.toBeInTheDocument();

    // 5. Explicitly dismissing urgent2 reveals urgent1 (non-urgent still hidden behind urgent1).
    await userEvent.click(page.getByRole("button", { name: "Dismiss", exact: true }));
    expect(onDismiss2).toHaveBeenCalledTimes(1);
    await expect.element(page.getByText("Urgent alert 1")).toBeVisible();
    await expect.element(page.getByText("Search index refreshed.")).not.toBeInTheDocument();

    // 6. Explicitly dismissing urgent1 reveals the queued non-urgent notification and ONLY THEN starts its timer.
    await userEvent.click(page.getByRole("button", { name: "Dismiss", exact: true }));
    expect(onDismiss1).toHaveBeenCalledTimes(1);
    await expect.element(page.getByText("Urgent alert 1")).not.toBeInTheDocument();
    await expect.element(page.getByText("Search index refreshed.")).toBeVisible();
    await expect
      .element(page.getByText("All customer documents are now searchable."))
      .toBeVisible();

    // Explicit close on non-urgent removes it cleanly.
    await userEvent.click(page.getByRole("button", { name: "Dismiss notification" }));
    await expect.element(page.getByText("Search index refreshed.")).not.toBeInTheDocument();
  });

  it("mounts and unmounts the imperative document.body portal automatically when no UrgentNotificationHost is present", async () => {
    const controller = createNotificationQueueController();
    const stopPortal = startUrgentNotificationPortal(controller);
    try {
      expect(document.querySelector('[data-slot="urgent-notification-portal"]')).toBeNull();

      await act(() => {
        controller.enqueueUrgent(makeUrgentItem("portal"));
      });
      expect(document.querySelector('[data-slot="urgent-notification-portal"]')).not.toBeNull();
      await expect.element(page.getByText("Urgent alert portal")).toBeVisible();

      await userEvent.click(page.getByRole("button", { name: "Dismiss", exact: true }));
      await expect.element(page.getByText("Urgent alert portal")).not.toBeInTheDocument();
      expect(document.querySelector('[data-slot="urgent-notification-portal"]')).toBeNull();
    } finally {
      stopPortal();
      controller.clear();
    }
  });
});
