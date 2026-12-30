import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import { EnvironmentId, MessageId, ThreadId } from "./baseSchemas.ts";
import {
  compareMailboxUrgentPriority,
  countUserMessageSentences,
  countUserMessageWords,
  formatUserMessageMarkdown,
  formatUserMessageTitle,
  isThreadUrgentInMailbox,
  isUserMessageId,
  prioritizeUrgentMailboxThreads,
  ServerLifecycleStreamUserMessageEvent,
  splitUserMessageSentences,
  USER_MESSAGE_FIELD_LIMITS,
  USER_MESSAGE_ID_PREFIX,
  urgentThreadMapKey,
  UserMessageEditToolInput,
  UserMessageToolInput,
  validateUserMessageFields,
  type UrgentThreadEntry,
} from "./userMessage.ts";

const decodeUserMessageToolInput = Schema.decodeSync(UserMessageToolInput);
const decodeUserMessageEditToolInput = Schema.decodeSync(UserMessageEditToolInput);
const decodeUserMessageEvent = Schema.decodeSync(ServerLifecycleStreamUserMessageEvent);

function words(count: number, prefix = "word"): string {
  return Array.from({ length: count }, (_, index) => `${prefix}${index + 1}`).join(" ");
}

function sentences(count: number): string {
  return Array.from({ length: count }, (_, index) => `Sentence ${index + 1} works.`).join(" ");
}

describe("userMessage contracts", () => {
  it("counts words and splits sentences accurately across decimals, abbreviations, URLs, and filenames", () => {
    expect(countUserMessageWords("")).toBe(0);
    expect(countUserMessageWords("   ---   ")).toBe(0);
    expect(countUserMessageWords("Released v0.1.17 cleanly.")).toBe(3);

    expect(countUserMessageSentences("")).toBe(0);
    expect(countUserMessageSentences("Released version 0.1.17 today.")).toBe(1);
    expect(countUserMessageSentences("Updated v0.1.17, e.g. fixed sync latency.")).toBe(1);
    expect(
      countUserMessageSentences("Dr. Smith checked i.e. 3.14 ms latency in UserMessageService.ts."),
    ).toBe(1);
    expect(
      countUserMessageSentences("Check https://example.com/v0.1.17?a=1&b=2. It loads quickly."),
    ).toBe(2);
    expect(
      splitUserMessageSentences("First sentence. Second sentence! Third sentence?"),
    ).toHaveLength(3);
    expect(countUserMessageSentences("Wait... really? Yes!")).toBe(2);
    expect(countUserMessageSentences("First paragraph without period\n\nSecond paragraph")).toBe(2);
  });

  it("accepts fields within soft target limits without warnings", () => {
    const result = validateUserMessageFields({
      kind: "status_update",
      executiveSummary: "Payment checkout now handles retries reliably.",
      mainAchievement:
        "Checkout now recovers automatically from brief payment gateway timeouts. Customers no longer lose their cart or see duplicate charges.",
    });

    expect(result.valid).toBe(true);
    expect(result.rejectedFields).toEqual([]);
    expect(result.softLimitWarnings).toEqual([]);
    expect(result.acceptedFields).toEqual(["executiveSummary", "mainAchievement"]);
  });

  it("accepts soft-limit overages up to 2x with softLimitWarnings", () => {
    const result = validateUserMessageFields({
      kind: "requesting_feedback",
      // 12 words, 2 sentences -> exceeds soft target (10 words, 1 sentence) but <= 2x (20 words, 2 sentences).
      executiveSummary: "We found a billing retry issue. Should we switch providers now?",
      // 55 words, 4 sentences -> exceeds soft target (40 words, 3 sentences) but <= 2x (80 words, 6 sentences).
      problem: `${words(50, "term")}. Extra one. Extra two. Extra three.`,
      why: "This delays invoicing for active accounts.",
      suggestedSolution: "Enable fallback routing for failed webhook deliveries.",
      details: words(500, "detail"),
    });

    expect(result.valid).toBe(true);
    expect(result.rejectedFields).toEqual([]);
    expect(result.acceptedFields).toEqual([
      "executiveSummary",
      "problem",
      "why",
      "suggestedSolution",
      "details",
    ]);
    expect(result.softLimitWarnings.map((warning) => warning.field)).toEqual([
      "executiveSummary",
      "problem",
    ]);
    expect(result.softLimitWarnings[0]).toMatchObject({
      field: "executiveSummary",
      targetMaxWords: 10,
      hardMaxWords: 20,
      targetMaxSentences: 1,
      hardMaxSentences: 2,
    });
  });

  it("accepts exact 2x boundary values and rejects strictly > 2x values", () => {
    // Exact 2x boundary: 20 words & 2 sentences for executiveSummary; 80 words & 6 sentences for problem.
    const exactBoundary = validateUserMessageFields({
      kind: "urgent",
      executiveSummary: `${words(10, "a")}. ${words(10, "b")}.`,
      problem: `${words(75, "p")}. One. Two. Three. Four. Five.`,
      why: sentences(6),
      suggestedSolution: words(80, "s"),
      details: words(600, "detail"),
    });
    expect(exactBoundary.valid).toBe(true);
    expect(exactBoundary.rejectedFields).toEqual([]);

    // Strictly > 2x on executiveSummary words (21), problem sentences (7), and why words (81).
    const overLimit = validateUserMessageFields({
      kind: "urgent",
      executiveSummary: words(USER_MESSAGE_FIELD_LIMITS.executiveSummary.hardMaxWords + 1, "sum"),
      problem: sentences(USER_MESSAGE_FIELD_LIMITS.problem.hardMaxSentences + 1),
      why: words(USER_MESSAGE_FIELD_LIMITS.why.hardMaxWords + 1, "why"),
      suggestedSolution: "Roll back the faulty release immediately.",
      details: words(1000, "unrestricted"),
    });
    expect(overLimit.valid).toBe(false);
    expect(overLimit.rejectedFields.map((violation) => violation.field)).toEqual([
      "executiveSummary",
      "problem",
      "why",
    ]);
    expect(overLimit.acceptedFields).toEqual(["suggestedSolution", "details"]);

    // > 2 sentences in executiveSummary (3 sentences, <= 10 words) is also hard rejected.
    const tooManySummarySentences = validateUserMessageFields({
      kind: "status_update",
      executiveSummary: "One. Two. Three.",
      mainAchievement: "Finished deploying the update.",
    });
    expect(tooManySummarySentences.valid).toBe(false);
    expect(tooManySummarySentences.rejectedFields).toHaveLength(1);
    expect(tooManySummarySentences.rejectedFields[0]).toMatchObject({
      field: "executiveSummary",
      sentenceCount: 3,
      hardMaxSentences: 2,
    });
  });

  it("never length-rejects details regardless of size", () => {
    const hugeDetails = Array.from(
      { length: 50 },
      (_, idx) => `Paragraph ${idx + 1}: ${words(20, "log")}.`,
    ).join("\n\n");

    const result = validateUserMessageFields({
      kind: "urgent",
      executiveSummary: "Database failover requires immediate approval.",
      problem: "Primary database node stopped accepting writes.",
      why: "Customer signups fail until failover completes.",
      suggestedSolution: "Promote the standby replica now.",
      details: hugeDetails,
    });

    expect(result.valid).toBe(true);
    expect(result.rejectedFields).toEqual([]);
    expect(result.softLimitWarnings).toEqual([]);
    expect(result.acceptedFields).toContain("details");
  });

  it("formats Markdown and titles cleanly and validates wire schemas", () => {
    expect(isUserMessageId(`${USER_MESSAGE_ID_PREFIX}123`)).toBe(true);
    expect(isUserMessageId("other:123")).toBe(false);

    const statusMd = formatUserMessageMarkdown({
      kind: "status_update",
      executiveSummary: "Search indexing finished.",
      mainAchievement: "All customer documents are now searchable with sub-second results.",
    });
    expect(statusMd).toContain("**Status update:** Search indexing finished.");
    expect(statusMd).toContain("### Main achievement");
    expect(statusMd).not.toContain("### Details");

    const urgentMd = formatUserMessageMarkdown({
      kind: "urgent",
      executiveSummary: "Production queue stalled.",
      problem: "Background workers stopped draining jobs.",
      why: "Emails and invoices are backed up.",
      suggestedSolution: "Restart the worker pool and clear dead locks.",
      details: "Full worker logs attached.",
    });
    expect(urgentMd).toContain("**URGENT:** Production queue stalled.");
    expect(urgentMd).toContain("### Problem");
    expect(urgentMd).toContain("### Why");
    expect(urgentMd).toContain("### Suggested solution");
    expect(urgentMd).toContain("### Details");

    expect(formatUserMessageTitle("requesting_feedback", "Approve schema rollout")).toBe(
      "Feedback requested: Approve schema rollout",
    );

    const decodedInput = decodeUserMessageToolInput({
      kind: "status_update",
      executiveSummary: "Done.",
      mainAchievement: "Completed rollout.",
    });
    expect(decodedInput.kind).toBe("status_update");

    const decodedEdit = decodeUserMessageEditToolInput({
      draftMessageId: "t3-user-msg-draft:1",
      executiveSummary: "Short summary.",
    });
    expect(decodedEdit.draftMessageId).toBe("t3-user-msg-draft:1");

    const decodedEvent = decodeUserMessageEvent({
      version: 1,
      sequence: 7,
      type: "userMessage",
      payload: {
        messageId: `${USER_MESSAGE_ID_PREFIX}1`,
        turnItemId: `${USER_MESSAGE_ID_PREFIX}1`,
        threadId: "thread:1",
        threadTitle: "Release work",
        kind: "urgent",
        urgent: true,
        content: {
          kind: "urgent",
          executiveSummary: "Release blocked.",
          problem: "Migration failed.",
          why: "Blocks deployment.",
          suggestedSolution: "Roll back migration.",
          details: "Stack trace here.",
        },
        markdown: urgentMd,
        deliveredAt: "2026-12-23T11:00:00.000Z",
      },
    });
    expect(decodedEvent.type).toBe("userMessage");
    expect(decodedEvent.payload.urgent).toBe(true);
  });

  it("prioritizes urgent threads to the top of mailbox queues with newest urgent first", () => {
    const envId = EnvironmentId.make("env:1");
    const t1 = { environmentId: envId, id: ThreadId.make("thread:normal-1") };
    const t2 = { environmentId: envId, id: ThreadId.make("thread:urgent-old") };
    const t3 = { environmentId: envId, id: ThreadId.make("thread:normal-2") };
    const t4 = { environmentId: envId, id: ThreadId.make("thread:urgent-new") };

    const urgentThreads = new Map<string, UrgentThreadEntry>([
      [
        urgentThreadMapKey({ environmentId: envId, threadId: t2.id }),
        {
          messageId: MessageId.make(`${USER_MESSAGE_ID_PREFIX}u1`),
          threadId: t2.id,
          environmentId: envId,
          executiveSummary: "Older urgent alert",
          urgentAt: "2026-12-23T10:00:00.000Z",
        },
      ],
      [
        urgentThreadMapKey({ environmentId: envId, threadId: t4.id }),
        {
          messageId: MessageId.make(`${USER_MESSAGE_ID_PREFIX}u2`),
          threadId: t4.id,
          environmentId: envId,
          executiveSummary: "Newer urgent alert",
          urgentAt: "2026-12-23T10:05:00.000Z",
        },
      ],
    ]);

    expect(isThreadUrgentInMailbox(t1, urgentThreads)).toBe(false);
    expect(isThreadUrgentInMailbox(t2, urgentThreads)).toBe(true);
    expect(compareMailboxUrgentPriority(t4, t2, urgentThreads)).toBeLessThan(0);
    expect(compareMailboxUrgentPriority(t2, t1, urgentThreads)).toBeLessThan(0);
    expect(compareMailboxUrgentPriority(t1, t3, urgentThreads)).toBe(0);

    const ordered = prioritizeUrgentMailboxThreads([t1, t2, t3, t4], urgentThreads);
    expect(ordered.map((thread) => thread.id)).toEqual([t4.id, t2.id, t1.id, t3.id]);

    expect(
      isThreadUrgentInMailbox({ ...t2, archivedAt: "2026-12-23T10:10:00.000Z" }, urgentThreads),
    ).toBe(false);
    expect(
      isThreadUrgentInMailbox(
        { ...t2, settledOverride: "settled", settledAt: "2026-12-23T10:00:00.000Z" },
        urgentThreads,
      ),
    ).toBe(false);
    expect(
      isThreadUrgentInMailbox(
        { ...t2, settledOverride: "settled", settledAt: null },
        urgentThreads,
      ),
    ).toBe(false);
    expect(
      isThreadUrgentInMailbox(
        { ...t2, settledOverride: "settled", settledAt: "2026-12-23T09:59:00.000Z" },
        urgentThreads,
      ),
    ).toBe(true);
  });
});
