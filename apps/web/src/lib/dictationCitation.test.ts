import { describe, expect, it } from "vite-plus/test";

import { insertCitationDictationText, registerDictationCitation } from "./dictationCitation";
import { captureDictationTarget } from "./dictationTargets";

describe("insertCitationDictationText", () => {
  it("inserts directly into an empty comment", () => {
    expect(
      insertCitationDictationText({
        currentText: "",
        capturedText: "",
        selectionStart: 0,
        selectionEnd: 0,
        transcript: "check edge case",
      }),
    ).toEqual({ text: "check edge case", caret: 15 });
  });

  it("adds a single space when appending to existing comment text without leading space", () => {
    expect(
      insertCitationDictationText({
        currentText: "Initial note",
        capturedText: "Initial note",
        selectionStart: 12,
        selectionEnd: 12,
        transcript: "more detail",
      }),
    ).toEqual({ text: "Initial note more detail", caret: 24 });
  });

  it("does not double spaces when the transcript already starts with whitespace", () => {
    expect(
      insertCitationDictationText({
        currentText: "dictated on cite",
        capturedText: "dictated on cite",
        selectionStart: 16,
        selectionEnd: 16,
        transcript: " refined",
      }),
    ).toEqual({ text: "dictated on cite refined", caret: 24 });
  });

  it("adds proper spacing when Save trimmed trailing whitespace from the captured comment", () => {
    expect(
      insertCitationDictationText({
        currentText: "Check this",
        capturedText: "Check this ",
        selectionStart: 11,
        selectionEnd: 11,
        transcript: "carefully",
      }),
    ).toEqual({ text: "Check this carefully", caret: 20 });
  });

  it("avoids inserting a space before closing punctuation and preserves sentence spacing", () => {
    expect(
      insertCitationDictationText({
        currentText: "Check this",
        capturedText: "Check this",
        selectionStart: 10,
        selectionEnd: 10,
        transcript: ", please",
      }),
    ).toEqual({ text: "Check this, please", caret: 18 });

    expect(
      insertCitationDictationText({
        currentText: "Done.",
        capturedText: "Done.",
        selectionStart: 5,
        selectionEnd: 5,
        transcript: "Also add tests.",
      }),
    ).toEqual({ text: "Done. Also add tests.", caret: 21 });
  });

  it("adds spacing cleanly when inserting at the start or middle of text", () => {
    expect(
      insertCitationDictationText({
        currentText: "hello world",
        capturedText: "hello world",
        selectionStart: 5,
        selectionEnd: 5,
        transcript: "dear",
      }),
    ).toEqual({ text: "hello dear world", caret: 10 });

    expect(
      insertCitationDictationText({
        currentText: "world",
        capturedText: "world",
        selectionStart: 0,
        selectionEnd: 0,
        transcript: "hello",
      }),
    ).toEqual({ text: "hello world", caret: 6 });
  });

  it("replaces a non-empty selection without adding extra spaces", () => {
    expect(
      insertCitationDictationText({
        currentText: "hello world",
        capturedText: "hello world",
        selectionStart: 6,
        selectionEnd: 11,
        transcript: "there",
      }),
    ).toEqual({ text: "hello there", caret: 11 });
  });

  it("maps the insertion point across text typed after dictation started", () => {
    expect(
      insertCitationDictationText({
        currentText: "Context:",
        capturedText: "",
        selectionStart: 0,
        selectionEnd: 0,
        transcript: "check null handling",
      }),
    ).toEqual({ text: "Context: check null handling", caret: 28 });
  });

  it("returns unchanged text when transcript is empty", () => {
    expect(
      insertCitationDictationText({
        currentText: "existing",
        capturedText: "existing",
        selectionStart: 8,
        selectionEnd: 8,
        transcript: "",
      }),
    ).toEqual({ text: "existing", caret: 8 });
  });
});

describe("registerDictationCitation structured context (DDP 0.1 Rev2)", () => {
  it("emits field_kind comment with quoted_excerpt and thread conversation_turn items", () => {
    const textarea = {
      tagName: "TEXTAREA",
      value: "Clarify ",
      isConnected: true,
      disabled: false,
      readOnly: false,
      selectionStart: 8,
      selectionEnd: 8,
      labels: null,
      getAttribute: () => null,
      hasAttribute: () => false,
      closest: () => null,
      addEventListener: () => {},
      removeEventListener: () => {},
    } as unknown as HTMLTextAreaElement;

    const unregister = registerDictationCitation(
      "citation:test-rev2",
      {
        textarea,
        citationText: "at most one capturing session at a time",
        readContextMeta: () => ({
          title: "DDP 0.1 Protocol Revision",
          items: [
            {
              kind: "conversation_turn",
              role: "assistant",
              text: "The Broker enforces at most one capturing session at a time.",
            },
          ],
        }),
        getComment: () => textarea.value,
        updateComment: () => {},
        submitComment: () => true,
        submitAndSend: () => true,
        canSend: () => true,
      },
      null,
    );
    try {
      const target = captureDictationTarget({
        activeElement: textarea,
      } as unknown as Document);
      expect(target).not.toBeNull();
      expect(target!.readContext?.()).toEqual({
        field_kind: "comment",
        location: "Citation comment",
        title: "DDP 0.1 Protocol Revision",
        before_cursor: "Clarify ",
        selected: "",
        after_cursor: "",
        items: [
          {
            kind: "conversation_turn",
            role: "assistant",
            text: "The Broker enforces at most one capturing session at a time.",
          },
          {
            kind: "quoted_excerpt",
            role: "assistant",
            label: "Quoted passage being commented on",
            text: "at most one capturing session at a time",
          },
        ],
      });
      target!.dispose();
    } finally {
      unregister();
    }
  });
});
