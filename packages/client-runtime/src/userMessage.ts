import {
  type ChatAttachment,
  type ChatFileAttachment,
  type ComposerContextRecord,
  type EnvironmentId,
  type GuestMessageAttribution,
  type OrchestrationMessageContext,
  type OrchestrationV2Actor,
  type OrchestrationV2CreationSource,
  type OrchestrationV2IdleCompaction,
  type OrchestrationV2LinkedSender,
  type OrchestrationV2UserMessageInputIntent,
  type PostboxMessageAttribution,
  RESUME_AFTER_FORK_PROMPT,
  type ReviewCommentContextRecord,
  ScheduledTaskId,
  type ScopedThreadRef,
  type ThreadId,
  YIELD_TO_FORK_PROMPT,
} from "@t3tools/contracts";
import { scopeThreadRef } from "./environment/scoped.ts";
import {
  collectComposerContextReferences,
  isAttachmentOnlyBootstrapPrompt,
  replaceComposerContextReferences,
} from "@t3tools/shared/composerContextReferences";
import { filePreviewKind } from "@t3tools/shared/filePreview";
import { imageMimeType } from "@t3tools/shared/image";
import { isFileQuoteReviewComment } from "@t3tools/shared/reviewCommentFormat";
import { voiceMessageDuration } from "@t3tools/shared/speech";
import { videoMimeType } from "@t3tools/shared/video";
import { msg } from "gt-i18n";

/** The working row while T3 Code's own compaction runs. */
export const IDLE_COMPACTING_LABELS = {
  beforeCacheExpires: msg("Compacting before the cache expires…"),
  onReturn: msg("Compacting…"),
} satisfies Record<OrchestrationV2IdleCompaction, string>;

/** Leads the finished compaction's token counts, in place of "Context compacted". */
export const IDLE_COMPACTION_TITLES = {
  beforeCacheExpires: msg("Auto-compacted before cache expiry"),
  onReturn: msg("Context compacted before sending"),
} satisfies Record<OrchestrationV2IdleCompaction, string>;

const LEGACY_AUTOMATION_PREFIX = /^\[Triggered by schedule task: [^\r\n]+\]\r?\n\r?\n/;
const LEGACY_AUTOMATION_MESSAGE_ID = /^scheduled-task-message:(.+):\d+:(?:scheduled|manual)$/;

const FORK_YIELD_MESSAGE_ID_PREFIXES = [
  "cache-fork:yield-msg:",
  "side-chat-fork:yield-msg:",
] as const;

const FORK_CONTINUE_MESSAGE_ID_PREFIXES = [
  "cache-fork:continue-msg:",
  "side-chat-fork:continue-msg:",
] as const;

export const FORK_DISRUPTION_LABELS = {
  yieldActive: msg("Disrupting thread to fork…"),
  yieldSettled: msg("Disrupted thread to fork"),
  yieldContinued: msg("Disrupted thread to fork · Continued"),
  orphanContinue: msg("Continued after fork"),
  queuedYield: msg("Disrupting thread to fork"),
  queuedContinue: msg("Continuing after fork"),
} as const;

export interface ForkDisruptionMessageLike {
  readonly id?: string | undefined;
  readonly role: string;
  readonly text: string;
  readonly createdBy?: OrchestrationV2Actor | undefined;
  readonly creationSource?: OrchestrationV2CreationSource | undefined;
}

export interface ForkDisruptionAttribution {
  readonly kind: "yield" | "continue";
}

export interface ForkDisruptionTimelineMessage extends ForkDisruptionMessageLike {
  readonly id: string;
  readonly createdAt?: string | undefined;
}

export interface ForkDisruptionYieldState {
  readonly continued: boolean;
  readonly continueMessageId?: string | undefined;
  readonly continueCreatedAt?: string | undefined;
}

export interface ForkDisruptionTimelineState {
  readonly byYieldMessageId: ReadonlyMap<string, ForkDisruptionYieldState>;
  readonly absorbedContinueMessageIds: ReadonlySet<string>;
  readonly openYieldMessageId: string | null;
}

export function isForkYieldMessage(message: ForkDisruptionMessageLike): boolean {
  if (message.role !== "user") return false;
  if (FORK_YIELD_MESSAGE_ID_PREFIXES.some((prefix) => message.id?.startsWith(prefix) === true)) {
    return true;
  }
  return message.text.trim() === YIELD_TO_FORK_PROMPT;
}

export function isForkContinueMessage(message: ForkDisruptionMessageLike): boolean {
  if (message.role !== "user") return false;
  if (FORK_CONTINUE_MESSAGE_ID_PREFIXES.some((prefix) => message.id?.startsWith(prefix) === true)) {
    return true;
  }
  return (
    message.createdBy === "system" &&
    message.creationSource === "server" &&
    message.text.trim() === RESUME_AFTER_FORK_PROMPT
  );
}

export function forkDisruptionTimelineLabelKey(state: {
  readonly kind: "yield" | "continue";
  readonly continued: boolean;
  readonly active: boolean;
}): string {
  if (state.kind === "continue") return FORK_DISRUPTION_LABELS.orphanContinue;
  if (state.continued) return FORK_DISRUPTION_LABELS.yieldContinued;
  return state.active ? FORK_DISRUPTION_LABELS.yieldActive : FORK_DISRUPTION_LABELS.yieldSettled;
}

export function forkDisruptionQueuedLabelKey(kind: "yield" | "continue"): string {
  return kind === "continue"
    ? FORK_DISRUPTION_LABELS.queuedContinue
    : FORK_DISRUPTION_LABELS.queuedYield;
}

export function deriveForkDisruptionTimelineState(
  messages: ReadonlyArray<ForkDisruptionTimelineMessage>,
): ForkDisruptionTimelineState {
  const byYieldMessageId = new Map<string, ForkDisruptionYieldState>();
  const absorbedContinueMessageIds = new Set<string>();
  let openYieldMessageId: string | null = null;

  for (const message of messages) {
    if (isForkYieldMessage(message)) {
      byYieldMessageId.set(message.id, { continued: false });
      openYieldMessageId = message.id;
      continue;
    }
    if (isForkContinueMessage(message) && openYieldMessageId !== null) {
      byYieldMessageId.set(openYieldMessageId, {
        continued: true,
        continueMessageId: message.id,
        ...(message.createdAt === undefined ? {} : { continueCreatedAt: message.createdAt }),
      });
      absorbedContinueMessageIds.add(message.id);
      openYieldMessageId = null;
    }
  }

  return {
    byYieldMessageId,
    absorbedContinueMessageIds,
    openYieldMessageId,
  };
}

/** A recording shown as a player already has a visible attachment. Hide its inline file reference. */
export function withoutVoiceReferences(
  text: string,
  context: OrchestrationMessageContext | undefined,
  attachments: readonly { readonly id: string }[],
): string {
  const ids = context?.records.flatMap((record) =>
    record.kind === "file" &&
    "attachmentId" in record &&
    voiceMessageDuration(record) !== null &&
    attachments.some((attachment) => attachment.id === record.attachmentId)
      ? [record.contextId]
      : [],
  );
  if (!ids?.length) return text;
  let result = "";
  let cursor = 0;
  for (const ref of collectComposerContextReferences(text)) {
    if (!ids.includes(ref.contextId)) continue;
    result += text.slice(cursor, ref.start);
    cursor = ref.end;
    if (text[cursor] === " " && (!result || result.endsWith(" "))) cursor++;
    if (cursor === text.length && result.endsWith(" ")) result = result.slice(0, -1);
  }
  return result + text.slice(cursor);
}

export function fileQuotePreview(record: ReviewCommentContextRecord) {
  // A selection within an excerpt can have a zero-based index relative to that excerpt.
  const firstLine = Number(/^L(\d+)/u.exec(record.rangeLabel)?.[1]) || record.startIndex + 1;
  const lines = record.diff.split(/\r?\n/, 2).map((text, offset) => ({
    number: firstLine + offset,
    text,
  }));
  return {
    lines,
    code: lines.some((line) => line.text.length > 1_000)
      ? null
      : lines.map((line) => line.text).join("\n"),
  };
}

export function splitUserMessageFileQuotes(
  source: string,
  records?: readonly ComposerContextRecord[],
) {
  const quotes: { record: ReviewCommentContextRecord; start: number }[] = [];
  if (!records?.some((record) => record.kind === "review-comment")) {
    return { text: source, quotes };
  }
  let text = "";
  let cursor = 0;
  for (const ref of collectComposerContextReferences(source)) {
    if (ref.kind !== "review-comment") continue;
    const record = records.find((item) => item.contextId === ref.contextId);
    if (
      record?.kind !== "review-comment" ||
      !("sectionId" in record) ||
      record.pullRequest ||
      !isFileQuoteReviewComment(record)
    ) {
      continue;
    }
    quotes.push({ record, start: ref.start });
    text += source.slice(cursor, ref.start);
    cursor = ref.end;
    if (source[cursor] === " " && (!text || text.endsWith(" "))) cursor++;
  }
  return { text: text + source.slice(cursor), quotes };
}

export function resolveUserMessageFileCards(message: {
  readonly text: string;
  readonly attachments: ReadonlyArray<ChatAttachment>;
  readonly context?: OrchestrationMessageContext | undefined;
}): ReadonlyArray<ChatFileAttachment> | null {
  const files = message.attachments.filter(
    (attachment): attachment is ChatFileAttachment =>
      attachment.type === "file" &&
      imageMimeType(attachment) === null &&
      videoMimeType(attachment) === null &&
      filePreviewKind(attachment) !== "audio",
  );
  if (files.length === 0 || files.length !== message.attachments.length) return null;
  const fileIds = new Set(files.map((file) => file.id));
  const remaining = replaceComposerContextReferences(message.text, (reference) => {
    const record = message.context?.records.find((item) => item.contextId === reference.contextId);
    return reference.kind === "file" &&
      record?.kind === "file" &&
      "attachmentId" in record &&
      fileIds.has(record.attachmentId)
      ? ""
      : reference.label || reference.kind;
  });
  return remaining.trim() === "" ? files : null;
}

export function resolveUserMessagePresentation(message: {
  readonly id?: string;
  readonly role: string;
  readonly text: string;
  readonly createdBy?: OrchestrationV2Actor;
  readonly creationSource?: OrchestrationV2CreationSource;
  readonly scheduledTaskId?: ScheduledTaskId | undefined;
  readonly context?:
    | {
        readonly guest?: GuestMessageAttribution | undefined;
        readonly postbox?: PostboxMessageAttribution | undefined;
      }
    | undefined;
}): {
  readonly text: string;
  readonly attribution:
    | "automation"
    | "agent"
    | "t3code"
    | "guest"
    | "postbox"
    | "fork-disruption"
    | null;
  readonly scheduledTaskId: ScheduledTaskId | undefined;
  /** Set when `attribution` is "guest". */
  readonly guestName?: string;
  /** Set when `attribution` is "postbox". */
  readonly postbox?: PostboxMessageAttribution;
  /** Set when `attribution` is "fork-disruption". */
  readonly forkDisruption?: ForkDisruptionAttribution;
} {
  if (message.role !== "user") {
    return { text: message.text, attribution: null, scheduledTaskId: undefined };
  }
  // The stored text names the guest for the agent; people see the guest's own words.
  const guest = message.context?.guest;
  if (guest !== undefined) {
    return {
      text: guest.text,
      attribution: "guest",
      scheduledTaskId: undefined,
      guestName: guest.name,
    };
  }
  const postbox = message.context?.postbox;
  if (postbox !== undefined) {
    return {
      text: postbox.displayBody,
      attribution: "postbox",
      scheduledTaskId: undefined,
      postbox,
    };
  }
  if (message.scheduledTaskId !== undefined) {
    return {
      text: message.text,
      attribution: "automation",
      scheduledTaskId: message.scheduledTaskId,
    };
  }
  const legacyPrefix = LEGACY_AUTOMATION_PREFIX.exec(message.text);
  const legacyTaskId = legacyPrefix
    ? LEGACY_AUTOMATION_MESSAGE_ID.exec(message.id ?? "")?.[1]
    : undefined;
  if (legacyPrefix !== null && (legacyTaskId !== undefined || message.createdBy === "agent")) {
    return {
      text: message.text.slice(legacyPrefix[0].length),
      attribution: "automation",
      scheduledTaskId: legacyTaskId === undefined ? undefined : ScheduledTaskId.make(legacyTaskId),
    };
  }
  if (isForkYieldMessage(message)) {
    return {
      text: message.text,
      attribution: "fork-disruption",
      scheduledTaskId: undefined,
      forkDisruption: { kind: "yield" },
    };
  }
  if (isForkContinueMessage(message)) {
    return {
      text: message.text,
      attribution: "fork-disruption",
      scheduledTaskId: undefined,
      forkDisruption: { kind: "continue" },
    };
  }
  return {
    // The agent needs words to start a turn; people sent only the attachments.
    text: isAttachmentOnlyBootstrapPrompt(message.text) ? "" : message.text,
    attribution:
      message.createdBy !== "agent"
        ? null
        : message.creationSource === "server"
          ? "t3code"
          : "agent",
    scheduledTaskId: undefined,
  };
}

type GroupableUserMessage = Parameters<typeof resolveUserMessagePresentation>[0] & {
  readonly inputIntent?: OrchestrationV2UserMessageInputIntent;
};

export function resolveUserMessageGrouping(
  message: GroupableUserMessage | undefined,
  previous: GroupableUserMessage | undefined,
  next: GroupableUserMessage | undefined,
) {
  const isOwnMessage = (value: GroupableUserMessage | undefined) =>
    value?.role === "user" && resolveUserMessagePresentation(value).attribution === null;
  const isSteer = (value: GroupableUserMessage | undefined) =>
    value?.inputIntent === "steer" || value?.inputIntent === "promoted_queued_to_steer";
  const groupedWithPrevious = isOwnMessage(message) && isOwnMessage(previous);
  return {
    groupedWithPrevious,
    groupedWithNext: isOwnMessage(message) && isOwnMessage(next),
    continuesSteer: groupedWithPrevious && isSteer(message) && isSteer(previous),
  };
}

export interface InterAgentSenderTarget {
  readonly ref: ScopedThreadRef;
  readonly linked: boolean;
  readonly fallbackTitle: string | undefined;
}

/** Resolves the thread that sent an inter-agent message, in this environment or a linked one. */
export function resolveInterAgentSenderTarget(
  environmentId: EnvironmentId,
  message:
    | {
        readonly senderThreadId?: ThreadId | undefined;
        readonly linkedSender?: OrchestrationV2LinkedSender | undefined;
      }
    | null
    | undefined,
): InterAgentSenderTarget | null {
  if (message == null) return null;
  if (message.linkedSender !== undefined) {
    return {
      ref: scopeThreadRef(message.linkedSender.environmentId, message.linkedSender.threadId),
      linked: true,
      fallbackTitle: message.linkedSender.title.trim() || undefined,
    };
  }
  if (message.senderThreadId !== undefined) {
    return {
      ref: scopeThreadRef(environmentId, message.senderThreadId),
      linked: false,
      fallbackTitle: undefined,
    };
  }
  return null;
}

/** A same-environment sender always opens; a linked sender opens only when this client reaches it. */
export function canOpenInterAgentSender(
  sender: InterAgentSenderTarget | null,
  hasLinkedEnvironment: boolean,
): sender is InterAgentSenderTarget {
  return sender !== null && (!sender.linked || hasLinkedEnvironment);
}
