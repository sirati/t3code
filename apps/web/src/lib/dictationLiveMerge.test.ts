import { describe, expect, it } from "vite-plus/test";
import {
  computeMinimalTextPatch,
  mergeLiveTranscriptUpdate,
  reconcileLiveTranscriptUpdate,
} from "./dictationLiveMerge";

describe("dictationLiveMerge", () => {
  it("accepts provider updates verbatim when unedited or when provider acknowledged the user edit", () => {
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "We should ship ",
        currentUserText: "We should ship ",
        nextProviderText: "We should ship tonight",
      }),
    ).toBe("We should ship tonight");

    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "We should ship tonite",
        currentUserText: "They should ship tonight",
        nextProviderText: "They should ship tonight at 5pm.",
        providerAckedEdit: true,
      }),
    ).toBe("They should ship tonight at 5pm.");
  });

  it("preserves an earlier manual word correction while streaming new words at the end", () => {
    const result = reconcileLiveTranscriptUpdate({
      baseProviderText: "We should ship tonite",
      currentUserText: "They should ship tonite",
      nextProviderText: "We should ship tonight maybe",
      nextStableLength: "We should ship tonight".length,
    });
    expect(result.text).toBe("They should ship tonight maybe");
    expect(result.text.slice(0, result.stableLength)).toBe("They should ship tonight");
    expect(result.text.slice(result.stableLength)).toBe(" maybe");
  });

  it("handles provider self-correcting the same word the user fixed and appending more words", () => {
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "We should ship to nite",
        currentUserText: "I should ship tonight",
        nextProviderText: "We should ship tonight and celebrate",
      }),
    ).toBe("I should ship tonight and celebrate");
  });

  it("preserves user deletion and insertion while applying later provider updates", () => {
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "Deploy the very big update",
        currentUserText: "Deploy the update",
        nextProviderText: "Deploy the very big update tomorrow",
      }),
    ).toBe("Deploy the update tomorrow");

    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "Deploy the update",
        currentUserText: "Deploy the urgent update",
        nextProviderText: "Deploy the update tomorrow",
      }),
    ).toBe("Deploy the urgent update tomorrow");
  });

  it("merges multiple disjoint edits from both user and provider", () => {
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "teh quick brwon fox",
        currentUserText: "the quick brown fox",
        nextProviderText: "teh fast brwon fox jumps",
      }),
    ).toBe("the fast brown fox jumps");
  });

  it("preserves user replacement of the final word while retaining newly appended continuation words", () => {
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "Call Jon",
        currentUserText: "Call Jonathan",
        nextProviderText: "Call John about the release",
      }),
    ).toBe("Call Jonathan about the release");
  });

  it("refines subword edits so capitalization changes survive streaming word completion", () => {
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "transcri",
        currentUserText: "Transcri",
        nextProviderText: "transcribing now",
      }),
    ).toBe("Transcribing now");
  });

  it("preserves user edits on final delivery when unacked, including punctuation added at the end", () => {
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "Deploy to prod",
        currentUserText: "Deploy to staging",
        nextProviderText: "Deploy to prod, tomorrow.",
        providerAckedEdit: false,
      }),
    ).toBe("Deploy to staging, tomorrow.");
  });

  it("handles empty, multiline, and surrogate-pair Unicode text safely", () => {
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "Line 1\nship 🚀 now",
        currentUserText: "Line 1\nlaunch 🚀 now",
        nextProviderText: "Line 1\nship 🚀 now\nLine 3 🎉",
      }),
    ).toBe("Line 1\nlaunch 🚀 now\nLine 3 🎉");

    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "remove me",
        currentUserText: "",
        nextProviderText: "remove me later",
      }),
    ).toBe(" later");

    const patch = computeMinimalTextPatch("ship 🚀", "ship 🎉");
    expect(patch).toEqual({ start: 5, end: 7, replacement: "🎉" });
  });

  it("allows the provider to revise its own later tentative words across chained rebases while preserving an earlier user edit", () => {
    let base = "Deploy to prod";
    let user = "Deploy to staging";

    const rev2 = "Deploy to prod maybe";
    user = mergeLiveTranscriptUpdate({
      baseProviderText: base,
      currentUserText: user,
      nextProviderText: rev2,
    });
    base = rev2;
    expect(user).toBe("Deploy to staging maybe");

    const rev3 = "Deploy to prod definitely";
    user = mergeLiveTranscriptUpdate({
      baseProviderText: base,
      currentUserText: user,
      nextProviderText: rev3,
    });
    base = rev3;
    expect(user).toBe("Deploy to staging definitely");

    const finalText = mergeLiveTranscriptUpdate({
      baseProviderText: base,
      currentUserText: user,
      nextProviderText: "Deploy to prod.",
      providerAckedEdit: false,
    });
    expect(finalText).toBe("Deploy to staging.");

    // Avoid duplicating a boundary space when both the user edit and appended provider text add one.
    expect(
      mergeLiveTranscriptUpdate({
        baseProviderText: "one two",
        currentUserText: "one TWO ",
        nextProviderText: "one two three ",
      }),
    ).toBe("one TWO three ");
  });
});
