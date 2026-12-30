import * as Schema from "effect/Schema";

import {
  EnvironmentId,
  IsoDateTime,
  MessageId,
  NonNegativeInt,
  PositiveInt,
  ThreadId,
  TrimmedNonEmptyString,
  TurnItemId,
} from "./baseSchemas.ts";

export const USER_MESSAGE_TOOL_NAME = "t3_message_user";
export const USER_MESSAGE_EDIT_TOOL_NAME = "t3_message_user_edit";

export const USER_MESSAGE_TOOL_NAMES = [
  USER_MESSAGE_TOOL_NAME,
  USER_MESSAGE_EDIT_TOOL_NAME,
] as const;

export const USER_MESSAGE_TOOL_NAME_SET: ReadonlySet<string> = new Set(USER_MESSAGE_TOOL_NAMES);

export const USER_MESSAGE_ID_PREFIX = "t3-user-msg:";
export const USER_MESSAGE_DRAFT_ID_PREFIX = "t3-user-msg-draft:";

export function isUserMessageId(id: string): boolean {
  return id.startsWith(USER_MESSAGE_ID_PREFIX);
}

export const UserMessageDraftId = TrimmedNonEmptyString.pipe(Schema.brand("UserMessageDraftId"));
export type UserMessageDraftId = typeof UserMessageDraftId.Type;

export const UserMessageKind = Schema.Literals(["status_update", "requesting_feedback", "urgent"]);
export type UserMessageKind = typeof UserMessageKind.Type;

export const UserMessageConstrainedFieldName = Schema.Literals([
  "executiveSummary",
  "mainAchievement",
  "problem",
  "why",
  "suggestedSolution",
]);
export type UserMessageConstrainedFieldName = typeof UserMessageConstrainedFieldName.Type;

export const UserMessageFieldName = Schema.Literals([
  "executiveSummary",
  "mainAchievement",
  "problem",
  "why",
  "suggestedSolution",
  "details",
]);
export type UserMessageFieldName = typeof UserMessageFieldName.Type;

export const USER_MESSAGE_HARD_LIMIT_MULTIPLIER = 2;

export interface UserMessageFieldLimit {
  readonly targetMaxWords: number;
  readonly hardMaxWords: number;
  readonly targetMaxSentences: number;
  readonly hardMaxSentences: number;
}

export const USER_MESSAGE_FIELD_LIMITS: Readonly<
  Record<UserMessageConstrainedFieldName, UserMessageFieldLimit>
> = {
  executiveSummary: {
    targetMaxWords: 10,
    hardMaxWords: 10 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
    targetMaxSentences: 1,
    hardMaxSentences: 1 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
  },
  mainAchievement: {
    targetMaxWords: 40,
    hardMaxWords: 40 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
    targetMaxSentences: 3,
    hardMaxSentences: 3 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
  },
  problem: {
    targetMaxWords: 40,
    hardMaxWords: 40 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
    targetMaxSentences: 3,
    hardMaxSentences: 3 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
  },
  why: {
    targetMaxWords: 40,
    hardMaxWords: 40 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
    targetMaxSentences: 3,
    hardMaxSentences: 3 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
  },
  suggestedSolution: {
    targetMaxWords: 40,
    hardMaxWords: 40 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
    targetMaxSentences: 3,
    hardMaxSentences: 3 * USER_MESSAGE_HARD_LIMIT_MULTIPLIER,
  },
};

export const StructuredStatusUpdateContent = Schema.Struct({
  kind: Schema.Literal("status_update"),
  executiveSummary: TrimmedNonEmptyString,
  mainAchievement: TrimmedNonEmptyString,
  details: Schema.optional(TrimmedNonEmptyString),
});
export type StructuredStatusUpdateContent = typeof StructuredStatusUpdateContent.Type;

export const StructuredRequestingFeedbackContent = Schema.Struct({
  kind: Schema.Literal("requesting_feedback"),
  executiveSummary: TrimmedNonEmptyString,
  problem: TrimmedNonEmptyString,
  why: TrimmedNonEmptyString,
  suggestedSolution: TrimmedNonEmptyString,
  details: TrimmedNonEmptyString,
});
export type StructuredRequestingFeedbackContent = typeof StructuredRequestingFeedbackContent.Type;

export const StructuredUrgentContent = Schema.Struct({
  kind: Schema.Literal("urgent"),
  executiveSummary: TrimmedNonEmptyString,
  problem: TrimmedNonEmptyString,
  why: TrimmedNonEmptyString,
  suggestedSolution: TrimmedNonEmptyString,
  details: TrimmedNonEmptyString,
});
export type StructuredUrgentContent = typeof StructuredUrgentContent.Type;

export const StructuredUserMessageContent = Schema.Union([
  StructuredStatusUpdateContent,
  StructuredRequestingFeedbackContent,
  StructuredUrgentContent,
]);
export type StructuredUserMessageContent = typeof StructuredUserMessageContent.Type;

export const UserMessageFieldViolation = Schema.Struct({
  field: UserMessageConstrainedFieldName,
  wordCount: NonNegativeInt,
  targetMaxWords: PositiveInt,
  hardMaxWords: PositiveInt,
  sentenceCount: NonNegativeInt,
  targetMaxSentences: PositiveInt,
  hardMaxSentences: PositiveInt,
  reason: Schema.String,
});
export type UserMessageFieldViolation = typeof UserMessageFieldViolation.Type;

export const UserMessageToolInput = Schema.Struct({
  kind: UserMessageKind.annotate({
    description:
      "Message kind: 'status_update', 'requesting_feedback', or 'urgent'. 'urgent' places the thread at the top of every mailbox view and shows a persistent blocking alert requiring explicit dismissal.",
  }),
  executiveSummary: TrimmedNonEmptyString.annotate({
    description:
      "Required for all kinds. Target: max 1 sentence and 10 words (hard rejected above 2 sentences or 20 words). For 'status_update', use plain human language with no internal task language, internal IDs, or project-specific abbreviations.",
  }),
  mainAchievement: Schema.optional(TrimmedNonEmptyString).annotate({
    description:
      "Required for 'status_update'. Target: max 3 sentences and 40 words (hard rejected above 6 sentences or 80 words). Use plain human language understandable in the field without project-specific context.",
  }),
  problem: Schema.optional(TrimmedNonEmptyString).annotate({
    description:
      "Required for 'requesting_feedback' and 'urgent'. Target: max 3 sentences and 40 words (hard rejected above 6 sentences or 80 words).",
  }),
  why: Schema.optional(TrimmedNonEmptyString).annotate({
    description:
      "Required for 'requesting_feedback' and 'urgent'. Explains why this matters or needs attention. Target: max 3 sentences and 40 words (hard rejected above 6 sentences or 80 words).",
  }),
  suggestedSolution: Schema.optional(TrimmedNonEmptyString).annotate({
    description:
      "Required for 'requesting_feedback' and 'urgent'. Target: max 3 sentences and 40 words (hard rejected above 6 sentences or 80 words).",
  }),
  details: Schema.optional(Schema.String).annotate({
    description:
      "Unrestricted content (no word or sentence limit). Required non-empty for 'requesting_feedback' and 'urgent'; optional for 'status_update'.",
  }),
});
export type UserMessageToolInput = typeof UserMessageToolInput.Type;

export const UserMessageEditToolInput = Schema.Struct({
  draftMessageId: UserMessageDraftId.annotate({
    description:
      "The draftMessageId returned by `t3_message_user` (or an earlier `t3_message_user_edit`) with status 'needs_edit'.",
  }),
  executiveSummary: Schema.optional(TrimmedNonEmptyString).annotate({
    description: "Shortened replacement for executiveSummary (target: max 1 sentence, 10 words).",
  }),
  mainAchievement: Schema.optional(TrimmedNonEmptyString).annotate({
    description: "Shortened replacement for mainAchievement (target: max 3 sentences, 40 words).",
  }),
  problem: Schema.optional(TrimmedNonEmptyString).annotate({
    description: "Shortened replacement for problem (target: max 3 sentences, 40 words).",
  }),
  why: Schema.optional(TrimmedNonEmptyString).annotate({
    description: "Shortened replacement for why (target: max 3 sentences, 40 words).",
  }),
  suggestedSolution: Schema.optional(TrimmedNonEmptyString).annotate({
    description: "Shortened replacement for suggestedSolution (target: max 3 sentences, 40 words).",
  }),
  details: Schema.optional(Schema.String).annotate({
    description: "Optional replacement for unrestricted details.",
  }),
});
export type UserMessageEditToolInput = typeof UserMessageEditToolInput.Type;

export const UserMessageNeedsEditResult = Schema.Struct({
  status: Schema.Literal("needs_edit"),
  draftMessageId: UserMessageDraftId,
  rejectedFields: Schema.Array(UserMessageFieldViolation),
  acceptedFields: Schema.Array(UserMessageFieldName),
  message: Schema.String,
});
export type UserMessageNeedsEditResult = typeof UserMessageNeedsEditResult.Type;

export const UserMessageSentResult = Schema.Struct({
  status: Schema.Literal("sent"),
  messageId: MessageId,
  turnItemId: TurnItemId,
  kind: UserMessageKind,
  threadId: ThreadId,
  urgent: Schema.Boolean,
  deliveredAt: IsoDateTime,
  softLimitWarnings: Schema.optional(Schema.Array(UserMessageFieldViolation)),
});
export type UserMessageSentResult = typeof UserMessageSentResult.Type;

export const UserMessageToolResult = Schema.Union([
  UserMessageSentResult,
  UserMessageNeedsEditResult,
]);
export type UserMessageToolResult = typeof UserMessageToolResult.Type;

export const UserMessageRecord = Schema.Struct({
  messageId: MessageId,
  turnItemId: TurnItemId,
  threadId: ThreadId,
  threadTitle: Schema.String,
  kind: UserMessageKind,
  urgent: Schema.Boolean,
  content: StructuredUserMessageContent,
  markdown: Schema.String,
  deliveredAt: IsoDateTime,
});
export type UserMessageRecord = typeof UserMessageRecord.Type;

/**
 * Ready-to-wire ServerLifecycleStreamEvent variant for `packages/contracts/src/server.ts`.
 * Add this schema to `ServerLifecycleStreamEvent` and forward `UserMessageService` deliveries
 * into `ServerLifecycleEvents.publish` to push structured notifications to connected clients.
 */
export const ServerLifecycleStreamUserMessageEvent = Schema.Struct({
  version: Schema.Literal(1),
  sequence: NonNegativeInt,
  type: Schema.Literal("userMessage"),
  payload: UserMessageRecord,
});
export type ServerLifecycleStreamUserMessageEvent =
  typeof ServerLifecycleStreamUserMessageEvent.Type;

const DOT_PLACEHOLDER = "\uE000";
const QUESTION_PLACEHOLDER = "\uE001";
const EXCLAMATION_PLACEHOLDER = "\uE002";

const WORD_CHAR_PATTERN = /[\p{L}\p{N}]/u;

const NON_TERMINATING_ABBREVIATIONS =
  /\b(?:e\.g|i\.e|vs|cf|al|mr|mrs|ms|dr|prof|jr|sr|st|no|fig|eq|ref|approx|est|min|max|inc|ltd|corp|a\.m|p\.m|u\.s|u\.k|vol|pp|ch|sec|dept|jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec)\.(?=\s+\S)/giu;

const URL_PATTERN = /\b(?:https?:\/\/|www\.)[^\s<>()]+/giu;
const EMAIL_PATTERN = /\b[\w.%+-]+@[\w.-]+\.[A-Za-z]{2,}\b/gu;
const DECIMAL_OR_VERSION_PATTERN = /\d+(?:\.\d+)+/gu;
const NUMBERED_LIST_MARKER_PATTERN = /(^|\n)(\s*\d+)\.(?=\s+\S)/gu;
const INITIAL_PATTERN = /\b([A-Z])\.(?=\s+[A-Z](?:\.|\p{Ll}))/gu;
const MID_SENTENCE_ELLIPSIS_PATTERN = /\.{3}(?=\s+\p{Ll})/gu;
const ETC_BEFORE_CONTINUATION_PATTERN = /\betc\.(?=\s+[^\p{Lu}\n])/giu;

function maskTokenPunctuation(token: string): string {
  // Keep a genuine sentence-ending terminator at the very end of a URL (e.g. "See https://example.com.").
  let core = token;
  let trailing = "";
  while (core.length > 0 && /[.!?)\]}"'”’]/u.test(core[core.length - 1]!)) {
    trailing = core[core.length - 1]! + trailing;
    core = core.slice(0, -1);
  }
  const maskedCore = core
    .replaceAll(".", DOT_PLACEHOLDER)
    .replaceAll("?", QUESTION_PLACEHOLDER)
    .replaceAll("!", EXCLAMATION_PLACEHOLDER);
  return maskedCore + trailing;
}

function unmaskPunctuation(text: string): string {
  return text
    .replaceAll(DOT_PLACEHOLDER, ".")
    .replaceAll(QUESTION_PLACEHOLDER, "?")
    .replaceAll(EXCLAMATION_PLACEHOLDER, "!");
}

/**
 * Counts human-readable words in a structured message field.
 * Tokens without any letter or digit (such as standalone dashes or bullets) are ignored;
 * dotted numbers (`0.1.17`), hyphenated compounds, contractions, and URLs count as one word each.
 */
export function countUserMessageWords(text: string): number {
  const trimmed = text.trim();
  if (trimmed.length === 0) return 0;
  let count = 0;
  for (const token of trimmed.split(/\s+/u)) {
    if (WORD_CHAR_PATTERN.test(token)) {
      count += 1;
    }
  }
  return count;
}

/**
 * Splits a text block into sentences without falsely splitting on decimals (`0.1.17`),
 * abbreviations (`e.g.`, `i.e.`, `Dr.`, `vs.`), URLs, emails, dotted file paths, or initials.
 */
export function splitUserMessageSentences(text: string): ReadonlyArray<string> {
  const normalized = text.replace(/\r\n?/g, "\n").trim();
  if (normalized.length === 0 || !WORD_CHAR_PATTERN.test(normalized)) {
    return [];
  }

  const paragraphs = normalized
    .split(/\n\s*\n+/u)
    .map((paragraph) => paragraph.trim())
    .filter((paragraph) => paragraph.length > 0 && WORD_CHAR_PATTERN.test(paragraph));

  const sentences: Array<string> = [];
  for (const paragraph of paragraphs) {
    let protectedText = paragraph;
    protectedText = protectedText.replace(URL_PATTERN, (match) => maskTokenPunctuation(match));
    protectedText = protectedText.replace(EMAIL_PATTERN, (match) =>
      match.replaceAll(".", DOT_PLACEHOLDER),
    );
    protectedText = protectedText.replace(DECIMAL_OR_VERSION_PATTERN, (match) =>
      match.replaceAll(".", DOT_PLACEHOLDER),
    );
    protectedText = protectedText.replace(NON_TERMINATING_ABBREVIATIONS, (match) =>
      match.replaceAll(".", DOT_PLACEHOLDER),
    );
    protectedText = protectedText.replace(ETC_BEFORE_CONTINUATION_PATTERN, (match) =>
      match.replaceAll(".", DOT_PLACEHOLDER),
    );
    protectedText = protectedText.replace(
      NUMBERED_LIST_MARKER_PATTERN,
      (_, prefix: string, num: string) => `${prefix}${num}${DOT_PLACEHOLDER}`,
    );
    protectedText = protectedText.replace(INITIAL_PATTERN, (_, letter: string) => {
      return `${letter}${DOT_PLACEHOLDER}`;
    });
    protectedText = protectedText.replace(MID_SENTENCE_ELLIPSIS_PATTERN, () =>
      DOT_PLACEHOLDER.repeat(3),
    );

    const boundaryRegex = /(?:[.!?]+(?:["')\]”’]+)?(?=\s+|$)|[。！？]+(?:[」』）】”’]+)?)/gu;
    let lastIndex = 0;
    for (const match of protectedText.matchAll(boundaryRegex)) {
      const end = match.index + match[0].length;
      const chunk = unmaskPunctuation(protectedText.slice(lastIndex, end)).trim();
      if (chunk.length > 0 && WORD_CHAR_PATTERN.test(chunk)) {
        sentences.push(chunk);
      }
      lastIndex = end;
    }
    const tail = unmaskPunctuation(protectedText.slice(lastIndex)).trim();
    if (tail.length > 0 && WORD_CHAR_PATTERN.test(tail)) {
      sentences.push(tail);
    }
  }

  return sentences;
}

export function countUserMessageSentences(text: string): number {
  return splitUserMessageSentences(text).length;
}

function buildViolationReason(input: {
  readonly field: UserMessageConstrainedFieldName;
  readonly wordCount: number;
  readonly sentenceCount: number;
  readonly limit: UserMessageFieldLimit;
  readonly severity: "hard" | "soft";
}): string {
  const parts: Array<string> = [];
  if (input.severity === "hard") {
    if (input.wordCount > input.limit.hardMaxWords) {
      parts.push(
        `${input.wordCount} words (hard limit ${input.limit.hardMaxWords}, target ${input.limit.targetMaxWords})`,
      );
    }
    if (input.sentenceCount > input.limit.hardMaxSentences) {
      parts.push(
        `${input.sentenceCount} sentences (hard limit ${input.limit.hardMaxSentences}, target ${input.limit.targetMaxSentences})`,
      );
    }
    return `${input.field} exceeds 2x limit: ${parts.join(" and ")}.`;
  }
  if (input.wordCount > input.limit.targetMaxWords) {
    parts.push(`${input.wordCount} words (target ${input.limit.targetMaxWords})`);
  }
  if (input.sentenceCount > input.limit.targetMaxSentences) {
    parts.push(`${input.sentenceCount} sentences (target ${input.limit.targetMaxSentences})`);
  }
  return `${input.field} is slightly above the soft target: ${parts.join(" and ")}.`;
}

export interface UserMessageValidationResult {
  readonly valid: boolean;
  readonly rejectedFields: ReadonlyArray<UserMessageFieldViolation>;
  readonly acceptedFields: ReadonlyArray<UserMessageFieldName>;
  readonly softLimitWarnings: ReadonlyArray<UserMessageFieldViolation>;
}

/**
 * Validates structured user-message fields against soft target limits and 2x hard rejection limits.
 * Soft-limit overages (<= 2x) are accepted and surfaced as `softLimitWarnings`.
 * Strict > 2x overages fail validation and populate `rejectedFields`.
 * `details` is unrestricted and always accepted when present.
 */
export function validateUserMessageFields(
  content: StructuredUserMessageContent,
): UserMessageValidationResult {
  const constrainedEntries: Array<readonly [UserMessageConstrainedFieldName, string]> =
    content.kind === "status_update"
      ? [
          ["executiveSummary", content.executiveSummary],
          ["mainAchievement", content.mainAchievement],
        ]
      : [
          ["executiveSummary", content.executiveSummary],
          ["problem", content.problem],
          ["why", content.why],
          ["suggestedSolution", content.suggestedSolution],
        ];

  const rejectedFields: Array<UserMessageFieldViolation> = [];
  const acceptedFields: Array<UserMessageFieldName> = [];
  const softLimitWarnings: Array<UserMessageFieldViolation> = [];

  for (const [field, value] of constrainedEntries) {
    const limit = USER_MESSAGE_FIELD_LIMITS[field];
    const wordCount = countUserMessageWords(value);
    const sentenceCount = countUserMessageSentences(value);

    const exceedsHardWords = wordCount > limit.hardMaxWords;
    const exceedsHardSentences = sentenceCount > limit.hardMaxSentences;
    if (exceedsHardWords || exceedsHardSentences) {
      rejectedFields.push({
        field,
        wordCount,
        targetMaxWords: limit.targetMaxWords,
        hardMaxWords: limit.hardMaxWords,
        sentenceCount,
        targetMaxSentences: limit.targetMaxSentences,
        hardMaxSentences: limit.hardMaxSentences,
        reason: buildViolationReason({
          field,
          wordCount,
          sentenceCount,
          limit,
          severity: "hard",
        }),
      });
      continue;
    }

    acceptedFields.push(field);

    const exceedsSoftWords = wordCount > limit.targetMaxWords;
    const exceedsSoftSentences = sentenceCount > limit.targetMaxSentences;
    if (exceedsSoftWords || exceedsSoftSentences) {
      softLimitWarnings.push({
        field,
        wordCount,
        targetMaxWords: limit.targetMaxWords,
        hardMaxWords: limit.hardMaxWords,
        sentenceCount,
        targetMaxSentences: limit.targetMaxSentences,
        hardMaxSentences: limit.hardMaxSentences,
        reason: buildViolationReason({
          field,
          wordCount,
          sentenceCount,
          limit,
          severity: "soft",
        }),
      });
    }
  }

  if (content.details !== undefined && content.details.trim().length > 0) {
    acceptedFields.push("details");
  }

  return {
    valid: rejectedFields.length === 0,
    rejectedFields,
    acceptedFields,
    softLimitWarnings,
  };
}

const USER_MESSAGE_KIND_TITLE_PREFIX: Readonly<Record<UserMessageKind, string>> = {
  status_update: "Status update",
  requesting_feedback: "Feedback requested",
  urgent: "URGENT",
};

/**
 * Formats a concise human-readable `turnItem.title` compatible with vanilla T3 clients.
 */
export function formatUserMessageTitle(kind: UserMessageKind, executiveSummary: string): string {
  const prefix = USER_MESSAGE_KIND_TITLE_PREFIX[kind];
  const cleanSummary = executiveSummary.replace(/\s+/gu, " ").trim();
  return cleanSummary.length > 0 ? `${prefix}: ${cleanSummary}` : prefix;
}

/**
 * Formats a clean Markdown body for thread timelines and vanilla clients.
 */
export function formatUserMessageMarkdown(content: StructuredUserMessageContent): string {
  const prefix = USER_MESSAGE_KIND_TITLE_PREFIX[content.kind];
  if (content.kind === "status_update") {
    const sections = [
      `**${prefix}:** ${content.executiveSummary}`,
      `### Main achievement\n${content.mainAchievement}`,
    ];
    if (content.details !== undefined && content.details.trim().length > 0) {
      sections.push(`### Details\n${content.details}`);
    }
    return sections.join("\n\n");
  }

  return [
    `**${prefix}:** ${content.executiveSummary}`,
    `### Problem\n${content.problem}`,
    `### Why\n${content.why}`,
    `### Suggested solution\n${content.suggestedSolution}`,
    `### Details\n${content.details}`,
  ].join("\n\n");
}

export interface UrgentThreadEntry {
  readonly messageId: MessageId;
  readonly threadId: ThreadId;
  readonly environmentId?: EnvironmentId | undefined;
  readonly executiveSummary: string;
  readonly urgentAt: IsoDateTime;
}

/**
 * Lookup keyed by canonical `${environmentId}:${threadId}` (or bare `threadId` for single-environment callers).
 */
export type UrgentThreadMap = ReadonlyMap<string, UrgentThreadEntry>;

export function urgentThreadMapKey(input: {
  readonly environmentId?: string | null | undefined;
  readonly threadId: string;
}): string {
  return input.environmentId ? `${input.environmentId}:${input.threadId}` : input.threadId;
}

export function getUrgentThreadEntry(
  thread: { readonly environmentId?: string | null | undefined; readonly id: string },
  urgentThreads: UrgentThreadMap | undefined,
): UrgentThreadEntry | undefined {
  if (!urgentThreads || urgentThreads.size === 0) return undefined;
  if (thread.environmentId) {
    const scoped = urgentThreads.get(`${thread.environmentId}:${thread.id}`);
    if (scoped !== undefined) return scoped;
  }
  return urgentThreads.get(thread.id);
}

export function isThreadUrgentInMailbox(
  thread: {
    readonly environmentId?: string | null | undefined;
    readonly id: string;
    readonly archivedAt?: string | null | undefined;
    readonly settledOverride?: "settled" | "active" | null | undefined;
    readonly settledAt?: string | null | undefined;
  },
  urgentThreads: UrgentThreadMap | undefined,
): boolean {
  const entry = getUrgentThreadEntry(thread, urgentThreads);
  if (entry === undefined) return false;
  if ((thread.archivedAt ?? null) !== null) return false;
  if (thread.settledOverride === "settled") {
    if (thread.settledAt == null) return false;
    const settledAtMs = Date.parse(thread.settledAt);
    const urgentAtMs = Date.parse(entry.urgentAt);
    if (!Number.isNaN(settledAtMs) && !Number.isNaN(urgentAtMs)) {
      return urgentAtMs > settledAtMs;
    }
    return false;
  }
  return true;
}

/**
 * Comparator placing urgent threads strictly above non-urgent threads in every mailbox view.
 * Among multiple urgent threads, more recent `urgentAt` sorts first; equal or non-urgent pairs return 0.
 */
export function compareMailboxUrgentPriority(
  left: { readonly environmentId?: string | null | undefined; readonly id: string },
  right: { readonly environmentId?: string | null | undefined; readonly id: string },
  urgentThreads: UrgentThreadMap | undefined,
): number {
  const leftUrgent = getUrgentThreadEntry(left, urgentThreads);
  const rightUrgent = getUrgentThreadEntry(right, urgentThreads);
  if (leftUrgent === undefined && rightUrgent === undefined) return 0;
  if (leftUrgent !== undefined && rightUrgent === undefined) return -1;
  if (leftUrgent === undefined && rightUrgent !== undefined) return 1;
  const leftMs = Date.parse(leftUrgent!.urgentAt);
  const rightMs = Date.parse(rightUrgent!.urgentAt);
  if (Number.isFinite(leftMs) && Number.isFinite(rightMs) && leftMs !== rightMs) {
    return rightMs - leftMs;
  }
  return rightUrgent!.urgentAt.localeCompare(leftUrgent!.urgentAt);
}

/**
 * Moves urgent threads to the top of any mailbox queue list while preserving the relative order
 * of all non-urgent threads.
 */
export function prioritizeUrgentMailboxThreads<
  T extends { readonly environmentId?: string | null | undefined; readonly id: string },
>(threads: readonly T[], urgentThreads: UrgentThreadMap | undefined): T[] {
  if (!urgentThreads || urgentThreads.size === 0 || threads.length < 2) {
    return [...threads];
  }
  const urgent: T[] = [];
  const normal: T[] = [];
  for (const thread of threads) {
    if (isThreadUrgentInMailbox(thread, urgentThreads)) {
      urgent.push(thread);
    } else {
      normal.push(thread);
    }
  }
  if (urgent.length === 0) return [...threads];
  urgent.sort((left, right) => compareMailboxUrgentPriority(left, right, urgentThreads));
  return [...urgent, ...normal];
}
