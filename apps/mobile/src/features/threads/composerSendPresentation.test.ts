import { describe, expect, it } from "vite-plus/test";

import {
  resolveComposerRequeueMode,
  resolveComposerSendPresentation,
} from "./composerSendPresentation";

const idle = {
  editingQueuedMessage: false,
  running: false,
  canSteer: false,
  followUpBehavior: "queue",
  deliveryDeferred: false,
} as const;

const emptyMailboxComposer = {
  isMailboxMode: true,
  isDraft: false,
  queueable: true,
  hasContent: false,
  editingQueuedMessage: false,
  dictationActive: false,
  pendingInput: false,
  interactionLocked: false,
  primaryActionOccupied: false,
  compactRowWidth: 390,
} as const;

describe("resolveComposerSendPresentation", () => {
  it("never promises steering the provider cannot do", () => {
    const presentation = resolveComposerSendPresentation({
      ...idle,
      running: true,
      canSteer: false,
      followUpBehavior: "steer",
    });

    expect(presentation.label).toBe("Queue");
    expect(presentation.action).toBe("queue");
    expect(presentation.alternate).toBeNull();
    expect(presentation.offersFollowUpChoice).toBe(false);
  });
});

describe("resolveComposerRequeueMode", () => {
  it("shows a primary Requeue pill when empty and idle in mailbox mode, and sits beside Stop when working", () => {
    expect(resolveComposerRequeueMode(emptyMailboxComposer)).toBe("primary-pill");
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, compactRowWidth: 0 })).toBe(
      "primary-pill",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, compactRowWidth: 300 })).toBe(
      "primary-icon",
    );
    // Preserves Stop/Resume in the primary slot while still offering Requeue when working/held.
    expect(
      resolveComposerRequeueMode({ ...emptyMailboxComposer, primaryActionOccupied: true }),
    ).toBe("beside-primary");
  });

  it("hides Requeue outside mailbox mode or when text, attachments, drafts, dictation, or edits are active", () => {
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, isMailboxMode: false })).toBe(
      "hidden",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, isDraft: true })).toBe("hidden");
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, queueable: false })).toBe(
      "hidden",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, hasContent: true })).toBe(
      "hidden",
    );
    expect(
      resolveComposerRequeueMode({ ...emptyMailboxComposer, editingQueuedMessage: true }),
    ).toBe("hidden");
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, dictationActive: true })).toBe(
      "hidden",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, pendingInput: true })).toBe(
      "hidden",
    );
    expect(resolveComposerRequeueMode({ ...emptyMailboxComposer, interactionLocked: true })).toBe(
      "hidden",
    );
  });
});
