import { describe, expect, it } from "vite-plus/test";

import { EnvironmentId, GuestMessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ComposerContextId } from "@t3tools/contracts/composerContext";
import {
  RESUME_AFTER_FORK_PROMPT,
  YIELD_TO_FORK_PROMPT,
} from "@t3tools/contracts/forkCacheMonitor";

import {
  canOpenInterAgentSender,
  deriveForkDisruptionTimelineState,
  forkDisruptionQueuedLabelKey,
  forkDisruptionTimelineLabelKey,
  isForkContinueMessage,
  isForkYieldMessage,
  isMemoryRecycleContinueMessage,
  isMemoryRecycleYieldMessage,
  resolveInterAgentSenderTarget,
  resolveUserMessageDelivery,
  resolveUserMessageFileCards,
  resolveUserMessageGrouping,
  resolveUserMessagePresentation,
  withLiteralBareMarkers,
} from "./userMessage.ts";

describe("resolveUserMessageFileCards", () => {
  const file = {
    type: "file" as const,
    id: "report",
    name: "report.pdf",
    mimeType: "application/pdf",
    sizeBytes: 1024,
  };
  const record = {
    ...file,
    version: 1 as const,
    kind: "file" as const,
    contextId: ComposerContextId.make("report"),
    label: file.name,
    attachmentId: file.id,
  };
  const context = { version: 1 as const, records: [record] };
  const reference = "[report.pdf](t3-context://v1/file/report)";

  it("shows file cards for bare attachments and bound file references", () => {
    for (const text of ["", " \n", reference]) {
      expect(resolveUserMessageFileCards({ text, attachments: [file], context })).toEqual([file]);
    }
    expect(
      resolveUserMessageFileCards({
        text: `${reference}\n${reference}`,
        attachments: [file],
        context,
      }),
    ).toEqual([file]);
  });

  it("keeps words and unavailable or non-file references in the bubble", () => {
    for (const text of [
      `read ${reference}`,
      "[missing.pdf](t3-context://v1/file/missing)",
      "[report.pdf](t3-context://v1/mention/report)",
    ]) {
      expect(resolveUserMessageFileCards({ text, attachments: [file], context })).toBeNull();
    }
    expect(resolveUserMessageFileCards({ text: reference, attachments: [file] })).toBeNull();
    expect(
      resolveUserMessageFileCards({
        text: reference,
        attachments: [file],
        context: {
          version: 1,
          records: [
            {
              version: 1,
              kind: "file",
              contextId: record.contextId,
              label: file.name,
              payload: {},
            },
          ],
        },
      }),
    ).toBeNull();
    expect(
      resolveUserMessageFileCards({
        text: reference,
        attachments: [{ ...file, id: "other" }],
        context,
      }),
    ).toBeNull();
  });
});

describe("resolveUserMessagePresentation", () => {
  it("shows a guest's own words and name, not the attributed text the agent reads", () => {
    expect(
      resolveUserMessagePresentation({
        role: "user",
        createdBy: "user",
        text: "Message from guest Sam, sent by the owner:\n\nWhy?",
        context: {
          guest: {
            guestMessageId: GuestMessageId.make("guest-message:one"),
            name: "Sam",
            text: "Why?",
          },
        },
      }),
    ).toEqual({ text: "Why?", attribution: "guest", scheduledTaskId: undefined, guestName: "Sam" });
  });
});

describe("resolveUserMessageDelivery", () => {
  const steer = (status: "pending" | "completed") => ({
    role: "user",
    text: "steer",
    inputIntent: "steer" as const,
    projectedItem: { item: { status } },
  });

  it.each([
    { previous: "completed", label: { isSteer: true, state: "unread" } },
    { previous: "pending", label: null },
  ] as const)("labels an unread steer below a $previous one: $label", ({ previous, label }) => {
    const current = steer("pending");
    expect(
      resolveUserMessageDelivery({
        intent: current.inputIntent,
        status: current.projectedItem.item.status,
        continuesSteer: resolveUserMessageGrouping(current, steer(previous), undefined)
          .continuesSteer,
      }),
    ).toEqual(label);
  });
});

describe("withLiteralBareMarkers", () => {
  it.each([
    ["1.", "1\\."],
    ["-", "\\-"],
    ["##", "\\##"],
    [">", "\\>"],
    ["1.\r\n\n2)", "1\\.\r\n\n2\\)"],
  ])("keeps the typed marker of %j visible", (text, literal) => {
    expect(withLiteralBareMarkers(text)).toBe(literal);
  });

  it.each(["1. a\n2.", "# Title", "---"])("leaves %j as Markdown", (text) => {
    expect(withLiteralBareMarkers(text)).toBe(text);
  });
});

describe("fork disruption detection and timeline melting", () => {
  it("detects yield messages by prefix or historical prompt text", () => {
    expect(
      isForkYieldMessage({
        id: "cache-fork:yield-msg:abc123",
        role: "user",
        text: "custom yield text",
      }),
    ).toBe(true);
    expect(
      isForkYieldMessage({
        id: "side-chat-fork:yield-msg:def456",
        role: "user",
        text: "custom yield text",
      }),
    ).toBe(true);
    expect(
      isForkYieldMessage({
        id: "legacy-uuid-1",
        role: "user",
        text: `  ${YIELD_TO_FORK_PROMPT}\n`,
      }),
    ).toBe(true);
    expect(
      isForkYieldMessage({
        id: "cache-fork:yield-msg:abc123",
        role: "assistant",
        text: YIELD_TO_FORK_PROMPT,
      }),
    ).toBe(false);
  });

  it("detects system fork continue messages while never matching human 'continue'", () => {
    expect(
      isForkContinueMessage({
        id: "cache-fork:continue-msg:abc123",
        role: "user",
        text: RESUME_AFTER_FORK_PROMPT,
      }),
    ).toBe(true);
    expect(
      isForkContinueMessage({
        id: "side-chat-fork:continue-msg:def456",
        role: "user",
        text: RESUME_AFTER_FORK_PROMPT,
      }),
    ).toBe(true);
    expect(
      isForkContinueMessage({
        id: "legacy-uuid-2",
        role: "user",
        text: ` ${RESUME_AFTER_FORK_PROMPT} `,
        createdBy: "system",
        creationSource: "server",
      }),
    ).toBe(true);

    expect(
      isForkContinueMessage({
        id: "user-uuid-1",
        role: "user",
        text: "continue",
        createdBy: "user",
        creationSource: "web",
      }),
    ).toBe(false);
    expect(
      isForkContinueMessage({
        id: "user-uuid-2",
        role: "user",
        text: "continue",
      }),
    ).toBe(false);
    expect(
      isForkContinueMessage({
        id: "agent-uuid-1",
        role: "user",
        text: "continue",
        createdBy: "agent",
        creationSource: "server",
      }),
    ).toBe(false);
    expect(
      isForkContinueMessage({
        id: "cache-fork:continue-msg:abc123",
        role: "assistant",
        text: RESUME_AFTER_FORK_PROMPT,
        createdBy: "system",
        creationSource: "server",
      }),
    ).toBe(false);
  });

  it("attributes fork yield and continue messages and excludes them from human grouping", () => {
    const yieldMessage = {
      id: "cache-fork:yield-msg:1",
      role: "user",
      text: YIELD_TO_FORK_PROMPT,
      createdBy: "system" as const,
      creationSource: "server" as const,
      inputIntent: "steer" as const,
    };
    const continueMessage = {
      id: "cache-fork:continue-msg:1",
      role: "user",
      text: RESUME_AFTER_FORK_PROMPT,
      createdBy: "system" as const,
      creationSource: "server" as const,
    };
    const humanContinue = {
      id: "human-1",
      role: "user",
      text: "continue",
      createdBy: "user" as const,
      creationSource: "web" as const,
    };

    expect(resolveUserMessagePresentation(yieldMessage)).toEqual({
      text: YIELD_TO_FORK_PROMPT,
      attribution: "fork-disruption",
      scheduledTaskId: undefined,
      forkDisruption: { kind: "yield" },
    });
    expect(resolveUserMessagePresentation(continueMessage)).toEqual({
      text: RESUME_AFTER_FORK_PROMPT,
      attribution: "fork-disruption",
      scheduledTaskId: undefined,
      forkDisruption: { kind: "continue" },
    });
    expect(resolveUserMessagePresentation(humanContinue)).toEqual({
      text: "continue",
      attribution: null,
      scheduledTaskId: undefined,
    });
    expect(resolveUserMessageGrouping(yieldMessage, humanContinue, humanContinue)).toEqual({
      groupedWithPrevious: false,
      groupedWithNext: false,
      continuesSteer: false,
    });
    expect(resolveUserMessageGrouping(humanContinue, yieldMessage, undefined)).toEqual({
      groupedWithPrevious: false,
      groupedWithNext: false,
      continuesSteer: false,
    });
  });

  it("melts paired yield+continue, preserves intervening assistant replies, and handles multiple cycles", () => {
    const state = deriveForkDisruptionTimelineState([
      {
        id: "user-1",
        role: "user",
        text: "Build the feature",
        createdBy: "user",
        creationSource: "web",
        createdAt: "2026-04-01T10:00:00.000Z",
      },
      {
        id: "cache-fork:yield-msg:1",
        role: "user",
        text: YIELD_TO_FORK_PROMPT,
        createdBy: "system",
        creationSource: "server",
        createdAt: "2026-04-01T10:00:10.000Z",
      },
      {
        id: "assistant-1",
        role: "assistant",
        text: "Finished step 1 before yielding.",
        createdAt: "2026-04-01T10:00:12.000Z",
      },
      {
        id: "cache-fork:continue-msg:1",
        role: "user",
        text: RESUME_AFTER_FORK_PROMPT,
        createdBy: "system",
        creationSource: "server",
        createdAt: "2026-04-01T10:00:15.000Z",
      },
      {
        id: "assistant-2",
        role: "assistant",
        text: "Continuing step 2.",
        createdAt: "2026-04-01T10:00:20.000Z",
      },
      {
        id: "legacy-yield-2",
        role: "user",
        text: YIELD_TO_FORK_PROMPT,
        createdAt: "2026-04-01T10:01:00.000Z",
      },
      {
        id: "cache-fork:yield-msg:3",
        role: "user",
        text: YIELD_TO_FORK_PROMPT,
        createdAt: "2026-04-01T10:02:00.000Z",
      },
      {
        id: "user-continue",
        role: "user",
        text: "continue",
        createdBy: "user",
        creationSource: "web",
        createdAt: "2026-04-01T10:02:05.000Z",
      },
      {
        id: "legacy-continue-3",
        role: "user",
        text: RESUME_AFTER_FORK_PROMPT,
        createdBy: "system",
        creationSource: "server",
        createdAt: "2026-04-01T10:02:10.000Z",
      },
    ]);

    expect(state.byYieldMessageId.get("cache-fork:yield-msg:1")).toEqual({
      continued: true,
      continueMessageId: "cache-fork:continue-msg:1",
      continueCreatedAt: "2026-04-01T10:00:15.000Z",
    });
    expect(state.byYieldMessageId.get("legacy-yield-2")).toEqual({
      continued: false,
    });
    expect(state.byYieldMessageId.get("cache-fork:yield-msg:3")).toEqual({
      continued: true,
      continueMessageId: "legacy-continue-3",
      continueCreatedAt: "2026-04-01T10:02:10.000Z",
    });
    expect([...state.absorbedContinueMessageIds]).toEqual([
      "cache-fork:continue-msg:1",
      "legacy-continue-3",
    ]);
    expect(state.absorbedContinueMessageIds.has("assistant-1")).toBe(false);
    expect(state.absorbedContinueMessageIds.has("user-continue")).toBe(false);
    expect(state.openYieldMessageId).toBeNull();
  });

  it("leaves an orphan continue outside the pagination window unabsorbed and tracks an open yield", () => {
    const state = deriveForkDisruptionTimelineState([
      {
        id: "cache-fork:continue-msg:orphan",
        role: "user",
        text: RESUME_AFTER_FORK_PROMPT,
        createdBy: "system",
        creationSource: "server",
        createdAt: "2026-04-01T09:59:00.000Z",
      },
      {
        id: "cache-fork:yield-msg:open",
        role: "user",
        text: YIELD_TO_FORK_PROMPT,
        createdBy: "system",
        creationSource: "server",
        createdAt: "2026-04-01T10:00:00.000Z",
      },
    ]);

    expect(state.absorbedContinueMessageIds.has("cache-fork:continue-msg:orphan")).toBe(false);
    expect(state.byYieldMessageId.get("cache-fork:yield-msg:open")).toEqual({
      continued: false,
    });
    expect(state.openYieldMessageId).toBe("cache-fork:yield-msg:open");
  });

  it("returns the expected timeline and queued labels", () => {
    expect(forkDisruptionTimelineLabelKey({ kind: "yield", continued: true, active: false })).toBe(
      "Disrupted thread to fork · Continued",
    );
    expect(forkDisruptionTimelineLabelKey({ kind: "yield", continued: false, active: true })).toBe(
      "Disrupting thread to fork…",
    );
    expect(forkDisruptionTimelineLabelKey({ kind: "yield", continued: false, active: false })).toBe(
      "Disrupted thread to fork",
    );
    expect(
      forkDisruptionTimelineLabelKey({ kind: "continue", continued: false, active: false }),
    ).toBe("Continued after fork");
    expect(forkDisruptionQueuedLabelKey("continue")).toBe("Continuing after fork");
    expect(forkDisruptionQueuedLabelKey("yield")).toBe("Disrupting thread to fork");
  });

  it("detects and melts memory-recycle yield/continue messages separately from fork messages", () => {
    const yieldMessage = {
      id: "memory-recycle:yield-msg:abc123",
      role: "user",
      text: "Please yield (end your turn) at the next clean boundary so T3 Code can recycle your Antigravity harness process (currently using 2.1 GiB memory).",
      createdBy: "system" as const,
      creationSource: "server" as const,
      createdAt: "2026-04-01T10:05:00.000Z",
    };
    const continueMessage = {
      id: "memory-recycle:continue-msg:abc123",
      role: "user",
      text: "continue",
      createdBy: "system" as const,
      creationSource: "server" as const,
      createdAt: "2026-04-01T10:05:10.000Z",
    };

    expect(isMemoryRecycleYieldMessage(yieldMessage)).toBe(true);
    expect(isMemoryRecycleYieldMessage({ ...yieldMessage, role: "assistant" })).toBe(false);
    expect(isMemoryRecycleContinueMessage(continueMessage)).toBe(true);
    expect(
      isMemoryRecycleContinueMessage({
        id: "user-1",
        role: "user",
        text: "continue",
        createdBy: "user",
      }),
    ).toBe(false);

    expect(resolveUserMessagePresentation(yieldMessage)).toEqual({
      text: yieldMessage.text,
      attribution: "fork-disruption",
      scheduledTaskId: undefined,
      forkDisruption: { kind: "yield", reason: "memory-recycle" },
    });
    expect(resolveUserMessagePresentation(continueMessage)).toEqual({
      text: "continue",
      attribution: "fork-disruption",
      scheduledTaskId: undefined,
      forkDisruption: { kind: "continue", reason: "memory-recycle" },
    });

    const state = deriveForkDisruptionTimelineState([
      yieldMessage,
      {
        id: "assistant-1",
        role: "assistant",
        text: "Yielding now.",
        createdAt: "2026-04-01T10:05:04.000Z",
      },
      continueMessage,
    ]);
    expect(state.byYieldMessageId.get(yieldMessage.id)).toEqual({
      continued: true,
      continueMessageId: continueMessage.id,
      continueCreatedAt: "2026-04-01T10:05:10.000Z",
    });
    expect(state.absorbedContinueMessageIds.has(continueMessage.id)).toBe(true);
    expect(state.openYieldMessageId).toBeNull();

    // A fork continue never absorbs an open memory-recycle yield, and vice versa.
    const mixed = deriveForkDisruptionTimelineState([
      yieldMessage,
      {
        id: "cache-fork:continue-msg:orphan",
        role: "user",
        text: RESUME_AFTER_FORK_PROMPT,
        createdBy: "system",
        creationSource: "server",
      },
    ]);
    expect(mixed.byYieldMessageId.get(yieldMessage.id)).toEqual({ continued: false });
    expect(mixed.absorbedContinueMessageIds.has("cache-fork:continue-msg:orphan")).toBe(false);
    expect(mixed.openYieldMessageId).toBe(yieldMessage.id);

    expect(
      forkDisruptionTimelineLabelKey({
        kind: "yield",
        reason: "memory-recycle",
        continued: false,
        active: true,
      }),
    ).toBe("Recycling harness (memory limit)…");
    expect(
      forkDisruptionTimelineLabelKey({
        kind: "yield",
        reason: "memory-recycle",
        continued: false,
        active: false,
      }),
    ).toBe("Recycled harness");
    expect(
      forkDisruptionTimelineLabelKey({
        kind: "yield",
        reason: "memory-recycle",
        continued: true,
        active: false,
      }),
    ).toBe("Recycled harness · Continued");
    expect(
      forkDisruptionTimelineLabelKey({
        kind: "continue",
        reason: "memory-recycle",
        continued: false,
        active: false,
      }),
    ).toBe("Continued after harness recycle");
    expect(forkDisruptionQueuedLabelKey("yield", "memory-recycle")).toBe(
      "Recycling harness (memory limit)",
    );
    expect(forkDisruptionQueuedLabelKey("continue", "memory-recycle")).toBe(
      "Continuing after harness recycle",
    );
  });
});

describe("resolveInterAgentSenderTarget", () => {
  const localEnv = EnvironmentId.make("env:local");
  const linkedEnv = EnvironmentId.make("env:linked");
  const senderThread = ThreadId.make("thread:sender");

  it("resolves same-environment and linked-environment senders and gates linked reachability", () => {
    const local = resolveInterAgentSenderTarget(localEnv, { senderThreadId: senderThread });
    expect(local).toEqual({
      ref: { environmentId: localEnv, threadId: senderThread },
      linked: false,
      fallbackTitle: undefined,
    });
    expect(canOpenInterAgentSender(local, false)).toBe(true);

    const linked = resolveInterAgentSenderTarget(localEnv, {
      linkedSender: { environmentId: linkedEnv, threadId: senderThread, title: "  Release lead  " },
    });
    expect(linked).toEqual({
      ref: { environmentId: linkedEnv, threadId: senderThread },
      linked: true,
      fallbackTitle: "Release lead",
    });
    expect(canOpenInterAgentSender(linked, false)).toBe(false);
    expect(canOpenInterAgentSender(linked, true)).toBe(true);

    const missing = resolveInterAgentSenderTarget(localEnv, {});
    expect(missing).toBeNull();
    expect(canOpenInterAgentSender(missing, true)).toBe(false);
  });
});
