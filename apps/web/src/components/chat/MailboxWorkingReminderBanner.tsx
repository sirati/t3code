import type { MailboxQueueDeferral } from "@t3tools/contracts/threadViews";
import {
  findLastUserMessageAnchor,
  type MailboxUserMessageAnchor,
} from "@t3tools/client-runtime/state/thread-list";
import { ArrowUpIcon, InboxIcon } from "lucide-react";
import { msg, type M } from "gt-react";

import { Button } from "../ui/button";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";

export { findLastUserMessageAnchor, type MailboxUserMessageAnchor };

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
