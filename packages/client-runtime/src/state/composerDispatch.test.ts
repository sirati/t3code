import { describe, expect, it } from "vite-plus/test";

import {
  compactionBlocksSteering,
  composerRunsDraftLocally,
  computeComposerSendPopupFrame,
  resolveComposerSendOptions,
  resolveComposerSendPopupHit,
  resolveComposerSendPopupReleaseOutcome,
  type ComposerSendPopupOptionBox,
  type ResolveComposerSendOptionsInput,
} from "./composerDispatch.ts";

const baseSendOptions: ResolveComposerSendOptionsInput = {
  editingQueuedMessage: false,
  running: false,
  canSteer: false,
  followUpBehavior: "steer",
  isMailboxMode: false,
  isMailboxAdvanceEligible: false,
  deliveryDeferred: false,
};

it("blocks steering for explicit compaction, and for automatic compaction unless the provider takes steers then", () => {
  const during = (
    text: string | undefined,
    attachments: ReadonlyArray<unknown> = [],
    steersDuringCompaction = true,
  ) =>
    compactionBlocksSteering({
      compactCommandIsActive: false,
      compactionRunning: true,
      steersDuringCompaction,
      run: { userMessageId: "user" },
      messages: [
        ...(text === undefined ? [] : [{ id: "user", text, attachments }]),
        { id: "later", text: "/compact" },
      ],
    });

  for (const text of ["/compact", "  /COMPACT  ", "/compact keep the debugging notes"]) {
    expect(during(text)).toBe(true);
  }
  for (const text of ["Read the code", "/compactify", "please /compact", undefined]) {
    expect(during(text)).toBe(false);
  }
  expect(during("/compact", [{}])).toBe(false);
  expect(during("Read the code", [], false)).toBe(true);

  expect(
    compactionBlocksSteering({
      compactCommandIsActive: true,
      compactionRunning: false,
      steersDuringCompaction: true,
      run: undefined,
      messages: undefined,
    }),
  ).toBe(true);
  expect(
    compactionBlocksSteering({
      compactCommandIsActive: false,
      compactionRunning: false,
      steersDuringCompaction: false,
      run: { userMessageId: "user" },
      messages: [{ id: "user", text: "/compact" }],
    }),
  ).toBe(false);
});

it("treats only the commands the composer runs itself as local", () => {
  const none = {
    holdsOnlyText: true,
    sideChat: false,
    usageLimits: false,
    codexFeedback: false,
    freshSession: false,
    fork: false,
  };
  const all = {
    ...none,
    sideChat: true,
    usageLimits: true,
    codexFeedback: true,
    freshSession: true,
    fork: true,
  };
  for (const text of ["/btw why?", "/usage-limits", "/feedback slow", "/clear", "/fork"]) {
    expect(composerRunsDraftLocally({ ...all, text })).toBe(true);
    expect(composerRunsDraftLocally({ ...none, text })).toBe(false);
  }
  expect(composerRunsDraftLocally({ ...all, text: "fix the bug" })).toBe(false);
  expect(composerRunsDraftLocally({ ...all, holdsOnlyText: false, text: "/clear" })).toBe(false);
  expect(composerRunsDraftLocally({ ...all, holdsOnlyText: false, text: "/side why?" })).toBe(true);
});

describe("resolveComposerSendOptions", () => {
  it("returns no options when editing a queued message or idle outside mailbox mode", () => {
    expect(resolveComposerSendOptions(baseSendOptions)).toEqual([]);
    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        isMailboxMode: true,
        isMailboxAdvanceEligible: true,
        running: true,
        canSteer: true,
        editingQueuedMessage: true,
      }),
    ).toEqual([]);
    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        isMailboxMode: true,
        isMailboxAdvanceEligible: false,
      }),
    ).toEqual([]);
    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        isMailboxMode: false,
        isMailboxAdvanceEligible: true,
      }),
    ).toEqual([]);
  });

  it("offers Send & stay (or Queue & stay when deferred) for idle mailbox threads", () => {
    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        isMailboxMode: true,
        isMailboxAdvanceEligible: true,
      }),
    ).toEqual([
      {
        id: "send-stay",
        kind: "send_stay",
        followUp: undefined,
        stayInThread: true,
        isAlternateFollowUp: false,
      },
    ]);

    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        isMailboxMode: true,
        isMailboxAdvanceEligible: true,
        deliveryDeferred: true,
      }),
    ).toEqual([
      {
        id: "queue-stay",
        kind: "queue_stay",
        followUp: undefined,
        stayInThread: true,
        isAlternateFollowUp: false,
      },
    ]);
  });

  it("offers only Queue & stay for running mailbox threads that cannot steer, and none outside mailbox", () => {
    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        running: true,
        canSteer: false,
        isMailboxMode: false,
        isMailboxAdvanceEligible: false,
      }),
    ).toEqual([]);

    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        running: true,
        canSteer: false,
        isMailboxMode: true,
        isMailboxAdvanceEligible: true,
      }),
    ).toEqual([
      {
        id: "queue-stay",
        kind: "queue_stay",
        followUp: "queue",
        stayInThread: true,
        isAlternateFollowUp: false,
      },
    ]);
  });

  it("offers only the alternate follow-up mode when running with steering outside mailbox mode", () => {
    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        running: true,
        canSteer: true,
        followUpBehavior: "steer",
      }),
    ).toEqual([
      {
        id: "queue",
        kind: "queue",
        followUp: "queue",
        stayInThread: false,
        isAlternateFollowUp: true,
      },
    ]);

    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        running: true,
        canSteer: true,
        followUpBehavior: "queue",
      }),
    ).toEqual([
      {
        id: "steer",
        kind: "steer",
        followUp: "steer",
        stayInThread: false,
        isAlternateFollowUp: true,
      },
    ]);
  });

  it("orders all 3 non-default options for running steerable mailbox threads with default-stay closest to Send at the bottom", () => {
    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        running: true,
        canSteer: true,
        followUpBehavior: "steer",
        isMailboxMode: true,
        isMailboxAdvanceEligible: true,
      }),
    ).toEqual([
      {
        id: "queue-stay",
        kind: "queue_stay",
        followUp: "queue",
        stayInThread: true,
        isAlternateFollowUp: true,
      },
      {
        id: "queue",
        kind: "queue",
        followUp: "queue",
        stayInThread: false,
        isAlternateFollowUp: true,
      },
      {
        id: "steer-stay",
        kind: "steer_stay",
        followUp: "steer",
        stayInThread: true,
        isAlternateFollowUp: false,
      },
    ]);

    expect(
      resolveComposerSendOptions({
        ...baseSendOptions,
        running: true,
        canSteer: true,
        followUpBehavior: "queue",
        isMailboxMode: true,
        isMailboxAdvanceEligible: true,
      }),
    ).toEqual([
      {
        id: "steer-stay",
        kind: "steer_stay",
        followUp: "steer",
        stayInThread: true,
        isAlternateFollowUp: true,
      },
      {
        id: "steer",
        kind: "steer",
        followUp: "steer",
        stayInThread: false,
        isAlternateFollowUp: true,
      },
      {
        id: "queue-stay",
        kind: "queue_stay",
        followUp: "queue",
        stayInThread: true,
        isAlternateFollowUp: false,
      },
    ]);
  });
});

describe("composer send popup geometry & release outcomes", () => {
  const options = resolveComposerSendOptions({
    ...baseSendOptions,
    running: true,
    canSteer: true,
    followUpBehavior: "steer",
    isMailboxMode: true,
    isMailboxAdvanceEligible: true,
  });
  const anchorRect = { x: 334, y: 740, width: 44, height: 44 };
  const boxes: ReadonlyArray<ComposerSendPopupOptionBox> = options.map((option, index) => ({
    option,
    rect: { x: 150, y: 560 + index * 52, width: 228, height: 48 },
  }));

  it("right-aligns the popup above Send and clamps within viewport margins and hinges", () => {
    const frame = computeComposerSendPopupFrame({
      anchor: anchorRect,
      viewportWidth: 390,
      viewportHeight: 844,
      desiredWidth: 228,
      insets: { top: 47, bottom: 34, left: 0, right: 0 },
    });
    expect(frame.left).toBe(150);
    expect(frame.width).toBe(228);
    expect(frame.bottom).toBe(844 - 740 + 8);

    const hingeFrame = computeComposerSendPopupFrame({
      anchor: { x: 640, y: 700, width: 44, height: 44 },
      viewportWidth: 840,
      viewportHeight: 844,
      desiredWidth: 240,
      hinge: { x: 400, width: 40 },
    });
    expect(hingeFrame.left).toBeGreaterThanOrEqual(452);
  });

  it("selects hovered option on release, keeps open on Send release, and dismisses when slid away or cancelled", () => {
    const bottomOption = options[2]!;
    expect(resolveComposerSendPopupHit({ x: 360, y: 688 }, boxes)).toEqual(bottomOption);
    // Horizontal drift to the right of the card within the bottom row's vertical band still hits.
    expect(resolveComposerSendPopupHit({ x: 392, y: 688 }, boxes)).toEqual(bottomOption);
    // Far off to the left misses.
    expect(resolveComposerSendPopupHit({ x: 90, y: 688 }, boxes)).toBeNull();

    expect(
      resolveComposerSendPopupReleaseOutcome({
        point: { x: 356, y: 688 },
        hoveredOption: null,
        anchorRect,
        optionBoxes: boxes,
        cancelled: false,
      }),
    ).toEqual({ action: "select", option: bottomOption });

    expect(
      resolveComposerSendPopupReleaseOutcome({
        point: { x: 356, y: 762 },
        hoveredOption: null,
        anchorRect,
        optionBoxes: boxes,
        cancelled: false,
      }),
    ).toEqual({ action: "keep-open" });

    expect(
      resolveComposerSendPopupReleaseOutcome({
        point: { x: 60, y: 400 },
        hoveredOption: bottomOption,
        anchorRect,
        optionBoxes: boxes,
        cancelled: false,
      }),
    ).toEqual({ action: "dismiss" });

    expect(
      resolveComposerSendPopupReleaseOutcome({
        point: { x: 356, y: 688 },
        hoveredOption: bottomOption,
        anchorRect,
        optionBoxes: boxes,
        cancelled: true,
      }),
    ).toEqual({ action: "dismiss" });
  });
});
