import * as Schema from "effect/Schema";

import {
  MessageId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TrimmedNonEmptyString,
  TurnItemId,
} from "./baseSchemas.ts";

export const SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL = "t3_reminder_notify_agent";
export const SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL = "t3_reminder_message_human";

export const SCHEDULED_REMINDER_TOOL_NAMES = [
  SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL,
  SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL,
] as const;

export const SCHEDULED_REMINDER_TOOL_NAME_SET: ReadonlySet<string> = new Set(
  SCHEDULED_REMINDER_TOOL_NAMES,
);

export const SCHEDULED_REMINDER_FORK_THREAD_ID_PREFIX = "t3-reminder-fork:";
export const SCHEDULED_REMINDER_HUMAN_NOTICE_ID_PREFIX = "t3-reminder-human:";
export const SCHEDULED_REMINDER_AGENT_WAKE_MESSAGE_PREFIX = "t3-reminder-wake:";

export const FORK_SCHEDULED_REMINDERS_ENV = "T3_FORK_SCHEDULED_REMINDERS";
export const DEFAULT_FORK_SCHEDULED_REMINDERS = true;

export function isScheduledReminderForkThreadId(threadId: string): boolean {
  return threadId.startsWith(SCHEDULED_REMINDER_FORK_THREAD_ID_PREFIX);
}

export function isScheduledReminderHumanNoticeId(id: string): boolean {
  return id.startsWith(SCHEDULED_REMINDER_HUMAN_NOTICE_ID_PREFIX);
}

export function isScheduledReminderAgentWakeMessageId(id: string): boolean {
  return id.startsWith(SCHEDULED_REMINDER_AGENT_WAKE_MESSAGE_PREFIX);
}

/**
 * Canonical guard for excluding human-only out-of-band reminder notices from any provider
 * handoff, recovery replay, fork digest, or agent-facing transcript read.
 */
export function isHumanOnlyExcludedFromProviderContextItem(item: {
  readonly id?: string | null | undefined;
  readonly messageId?: string | null | undefined;
  readonly humanOnly?: boolean | undefined;
  readonly excludeFromProviderContext?: boolean | undefined;
}): boolean {
  if (item.humanOnly === true || item.excludeFromProviderContext === true) {
    return true;
  }
  if (typeof item.id === "string" && isScheduledReminderHumanNoticeId(item.id)) {
    return true;
  }
  if (typeof item.messageId === "string" && isScheduledReminderHumanNoticeId(item.messageId)) {
    return true;
  }
  return false;
}

export const ScheduledReminderForkConfig = Schema.Struct({
  enabled: Schema.Boolean,
});
export type ScheduledReminderForkConfig = typeof ScheduledReminderForkConfig.Type;

export const DEFAULT_SCHEDULED_REMINDER_FORK_CONFIG: ScheduledReminderForkConfig = {
  enabled: DEFAULT_FORK_SCHEDULED_REMINDERS,
};

export const ScheduledReminderHumanNoticeUrgency = Schema.Literals(["info", "attention", "urgent"]);
export type ScheduledReminderHumanNoticeUrgency = typeof ScheduledReminderHumanNoticeUrgency.Type;

export const ScheduledReminderHumanNoticeMetadata = Schema.Struct({
  humanOnly: Schema.Literal(true),
  excludeFromProviderContext: Schema.Literal(true),
  scheduledTaskId: ScheduledTaskId,
  reminderTitle: TrimmedNonEmptyString,
  forkThreadId: ThreadId,
  urgency: Schema.optional(ScheduledReminderHumanNoticeUrgency),
});
export type ScheduledReminderHumanNoticeMetadata = typeof ScheduledReminderHumanNoticeMetadata.Type;

const HUMAN_NOTICE_TITLE_PREFIX = "Scheduled reminder";
const HUMAN_NOTICE_URGENCY_TAG: Record<ScheduledReminderHumanNoticeUrgency, string> = {
  info: "info",
  attention: "attention",
  urgent: "urgent",
};

/**
 * Formats a concise, human-readable `turnItem.title` that vanilla clients accept verbatim
 * and custom T3 clients can parse alongside `isScheduledReminderHumanNoticeId(item.id)`.
 */
export function formatScheduledReminderHumanNoticeTitle(
  reminderTitle: string,
  urgency: ScheduledReminderHumanNoticeUrgency = "info",
): string {
  const cleanTitle = reminderTitle.trim();
  const base =
    cleanTitle.length > 0
      ? `${HUMAN_NOTICE_TITLE_PREFIX}: ${cleanTitle}`
      : HUMAN_NOTICE_TITLE_PREFIX;
  return urgency === "info" ? base : `${base} [${HUMAN_NOTICE_URGENCY_TAG[urgency]}]`;
}

export function parseScheduledReminderHumanNoticeTitle(
  title: string | null | undefined,
): {
  readonly reminderTitle: string;
  readonly urgency: ScheduledReminderHumanNoticeUrgency;
} | null {
  if (!title) return null;
  const trimmed = title.trim();
  if (!trimmed.startsWith(HUMAN_NOTICE_TITLE_PREFIX)) return null;
  let rest = trimmed.slice(HUMAN_NOTICE_TITLE_PREFIX.length);
  if (rest.startsWith(":")) {
    rest = rest.slice(1).trim();
  } else if (rest.length > 0 && !rest.startsWith("[")) {
    return null;
  }
  let urgency: ScheduledReminderHumanNoticeUrgency = "info";
  const urgencyMatch = /\s*\[(info|attention|urgent)\]$/u.exec(rest);
  if (urgencyMatch !== null) {
    urgency = urgencyMatch[1] as ScheduledReminderHumanNoticeUrgency;
    rest = rest.slice(0, urgencyMatch.index).trim();
  }
  return {
    reminderTitle: rest || HUMAN_NOTICE_TITLE_PREFIX,
    urgency,
  };
}

export interface ScheduledReminderForkPromptInput {
  readonly taskTitle: string;
  readonly parentThreadId: ThreadId;
  readonly reminderPrompt: string;
  readonly notifyAgentTool?: string;
  readonly messageHumanTool?: string;
}

export function buildScheduledReminderForkPrompt(input: ScheduledReminderForkPromptInput): string {
  const notifyAgentTool = input.notifyAgentTool ?? SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL;
  const messageHumanTool = input.messageHumanTool ?? SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL;
  return [
    `[Scheduled Reminder Check: ${input.taskTitle}]`,
    `You are running in an isolated forked reminder check for main thread ${input.parentThreadId}.`,
    "Evaluate the reminder below first.",
    `- If everything is green and no update or action is needed, do NOT call ${notifyAgentTool} or ${messageHumanTool}. Finish quietly; neither the main agent nor the user will be notified, and this reminder fork will be archived automatically.`,
    `- Call ${notifyAgentTool} ONLY when the main agent needs to know something or take action on the main thread.`,
    `- Call ${messageHumanTool} ONLY when you want to post an out-of-band update directly to the human user in chat without waking the main agent or adding it to the main agent's conversation context.`,
    "Do not repeat a message sent through these tools in your final text.",
    "",
    "Reminder:",
    input.reminderPrompt,
  ].join("\n");
}

export const ScheduledReminderNotifyAgentInput = Schema.Struct({
  message: TrimmedNonEmptyString.annotate({
    description:
      "Concise update or action request to send to the main thread so the main agent wakes up and acts.",
  }),
  urgency: Schema.optional(Schema.Literals(["normal", "urgent"])).annotate({
    description:
      "Use 'urgent' to steer an active turn on the main thread when supported; 'normal' follows the task's send mode.",
  }),
});
export type ScheduledReminderNotifyAgentInput = typeof ScheduledReminderNotifyAgentInput.Type;

export const ScheduledReminderNotifyAgentResult = Schema.Struct({
  status: Schema.Literals(["sent", "already_sent", "parent_unavailable"]),
  parentThreadId: ThreadId,
  messageId: Schema.NullOr(MessageId),
  runId: Schema.NullOr(RunId),
  delivery: Schema.NullOr(Schema.Literals(["started", "queued", "steered", "restarted"])),
});
export type ScheduledReminderNotifyAgentResult = typeof ScheduledReminderNotifyAgentResult.Type;

export const ScheduledReminderMessageHumanInput = Schema.Struct({
  message: TrimmedNonEmptyString.annotate({
    description:
      "Markdown update shown to the human in the main thread's chat UI without entering the main agent's conversation context.",
  }),
  title: Schema.optional(TrimmedNonEmptyString).annotate({
    description: "Optional short label for this reminder update. Defaults to the reminder title.",
  }),
  urgency: Schema.optional(ScheduledReminderHumanNoticeUrgency).annotate({
    description: "Optional visual urgency hint ('info', 'attention', or 'urgent').",
  }),
});
export type ScheduledReminderMessageHumanInput = typeof ScheduledReminderMessageHumanInput.Type;

export const ScheduledReminderMessageHumanResult = Schema.Struct({
  status: Schema.Literals(["posted", "parent_unavailable"]),
  parentThreadId: ThreadId,
  messageId: Schema.NullOr(MessageId),
  turnItemId: Schema.NullOr(TurnItemId),
  humanOnly: Schema.Literal(true),
  excludeFromProviderContext: Schema.Literal(true),
});
export type ScheduledReminderMessageHumanResult = typeof ScheduledReminderMessageHumanResult.Type;
