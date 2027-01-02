import { MessageId } from "@t3tools/contracts/baseSchemas";
import type { MailboxQueueDeferral } from "@t3tools/contracts/threadViews";
import { mSource } from "gt-react";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  MAILBOX_WORKING_REQUEUE_BANNER_ID,
  findLastUserMessageAnchor,
  mailboxWorkingRequeueBannerItem,
} from "./MailboxWorkingReminderBanner";

describe("findLastUserMessageAnchor", () => {
  it("prefers optimistic sends, then user-authored turn items, then projection messages", () => {
    expect(
      findLastUserMessageAnchor({
        optimisticUserMessages: [{ id: MessageId.make("opt-1"), text: "Optimistic follow-up" }],
        visibleTurnItems: [
          {
            item: {
              type: "user_message",
              messageId: MessageId.make("srv-1"),
              text: "Earlier server prompt",
            },
          },
        ],
      }),
    ).toEqual({
      id: MessageId.make("opt-1"),
      text: "Optimistic follow-up",
    });

    expect(
      findLastUserMessageAnchor({
        visibleTurnItems: [
          {
            item: {
              type: "user_message",
              messageId: MessageId.make("u-1"),
              text: "Direct user prompt",
            },
          },
          {
            item: {
              type: "user_message",
              messageId: MessageId.make("sub-1"),
              text: "Delegated child handoff",
              senderThreadId: "child-thread",
            },
          },
        ],
      }),
    ).toEqual({
      id: MessageId.make("u-1"),
      text: "Direct user prompt",
    });

    expect(
      findLastUserMessageAnchor({
        projectionMessages: [
          { id: MessageId.make("p-1"), role: "user", text: "First prompt" },
          { id: MessageId.make("p-2"), role: "assistant", text: "Reply" },
          { id: MessageId.make("p-3"), role: "user", text: "Latest prompt" },
        ],
      }),
    ).toEqual({
      id: MessageId.make("p-3"),
      text: "Latest prompt",
    });
  });
});

describe("mailboxWorkingRequeueBannerItem", () => {
  it("builds a clickable composer banner item referencing the anchored user message", () => {
    const onJumpToMessage = vi.fn();
    const reminder: MailboxQueueDeferral = {
      threadKey: "env-1:t-1",
      deferredAt: "2026-04-10T12:00:00.000Z",
      runCompletedAt: null,
      requeuedWhileWorking: true,
      anchorMessageId: "msg-7",
      anchorMessageSnippet: "Fix the sidebar highlight",
    };
    const item = mailboxWorkingRequeueBannerItem({
      reminder,
      onJumpToMessage,
      m: mSource,
    });
    expect(item.id).toBe(MAILBOX_WORKING_REQUEUE_BANNER_ID);
    expect(item.variant).toBe("info");
    expect(item.actions).toBeDefined();
    expect(item.description).toBeDefined();
  });
});
