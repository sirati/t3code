import type { MailboxQueueDeferral, MessageId } from "@t3tools/contracts";
import { ArrowUpIcon, InboxIcon } from "lucide-react";
import { msg, type M } from "gt-react";

import { Button } from "../ui/button";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";

export interface MailboxUserMessageAnchor {
  readonly id: MessageId;
  readonly text: string;
}

interface UserMessageTurnItemLike {
  readonly item:
    | {
        readonly type: "user_message";
        readonly messageId: MessageId;
        readonly text: string;
        readonly senderThreadId?: unknown;
      }
    | { readonly type: string };
}

interface UserMessageRecordLike {
  readonly id: MessageId;
  readonly role: string;
  readonly text: string;
  readonly senderThreadId?: unknown;
}

/**
 * Resolves the last user message on the thread for anchoring a working-requeue reminder.
 * Prefers user-authored messages (`senderThreadId === undefined`) over delegated/system turns,
 * checking optimistic sends first so swiping back immediately after sending still captures it.
 */
export function findLastUserMessageAnchor(input: {
  readonly optimisticUserMessages?:
    | ReadonlyArray<Pick<UserMessageRecordLike, "id" | "text">>
    | undefined;
  readonly visibleTurnItems?: ReadonlyArray<UserMessageTurnItemLike> | undefined;
  readonly projectionMessages?: ReadonlyArray<UserMessageRecordLike> | undefined;
}): MailboxUserMessageAnchor | null {
  const optimistic = input.optimisticUserMessages?.at(-1);
  if (optimistic) {
    return { id: optimistic.id, text: optimistic.text };
  }
  if (input.visibleTurnItems && input.visibleTurnItems.length > 0) {
    let fallback: MailboxUserMessageAnchor | null = null;
    for (let index = input.visibleTurnItems.length - 1; index >= 0; index -= 1) {
      const item = input.visibleTurnItems[index]?.item;
      if (!item || item.type !== "user_message" || !("messageId" in item)) continue;
      const anchor = { id: item.messageId, text: item.text };
      if (item.senderThreadId === undefined) return anchor;
      fallback ??= anchor;
    }
    if (fallback !== null) return fallback;
  }
  if (input.projectionMessages && input.projectionMessages.length > 0) {
    let fallback: MailboxUserMessageAnchor | null = null;
    for (let index = input.projectionMessages.length - 1; index >= 0; index -= 1) {
      const message = input.projectionMessages[index];
      if (!message || message.role !== "user") continue;
      const anchor = { id: message.id, text: message.text };
      if (message.senderThreadId === undefined) return anchor;
      fallback ??= anchor;
    }
    if (fallback !== null) return fallback;
  }
  return null;
}

export const MAILBOX_WORKING_REQUEUE_BANNER_ID = "mailbox-working-requeue-reminder";

export function mailboxWorkingRequeueBannerItem(input: {
  readonly reminder: MailboxQueueDeferral;
  readonly onJumpToMessage: () => void;
  readonly m: M;
}): ComposerBannerStackItem {
  const { reminder, onJumpToMessage, m } = input;
  const snippet = reminder.anchorMessageSnippet;
  return {
    id: MAILBOX_WORKING_REQUEUE_BANNER_ID,
    variant: "info",
    icon: <InboxIcon />,
    title: (
      <button
        type="button"
        className="cursor-pointer text-left hover:underline"
        data-testid="mailbox-working-reminder-title"
        onClick={onJumpToMessage}
      >
        {m(msg("Requeued while working"))}
      </button>
    ),
    description: (
      <button
        type="button"
        className="max-w-full cursor-pointer truncate text-left hover:text-foreground"
        data-testid="mailbox-working-reminder-snippet"
        onClick={onJumpToMessage}
      >
        {snippet
          ? m(msg`Last sent: “${{ snippet }}”`)
          : m(msg("Jump back to the last message you sent"))}
      </button>
    ),
    actions: (
      <Button
        type="button"
        size="xs"
        variant="outline"
        data-testid="mailbox-working-reminder-jump"
        onClick={onJumpToMessage}
      >
        <ArrowUpIcon className="size-3" />
        {m(msg("Last message"))}
      </Button>
    ),
  };
}
