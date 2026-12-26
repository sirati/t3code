import { describe, expect, it } from "vite-plus/test";
import {
  MAX_CONTEXT_IDENTIFIER_BYTES,
  MAX_CONTEXT_TEXT_BYTES,
  MAX_CONTEXT_VOCABULARY,
  buildDictationContext,
  isSecretDictationElement,
  readDomInputContext,
  sanitizeContextIdentifier,
  sanitizeContextText,
  sanitizeDisplayText,
  sanitizeVocabulary,
  truncateUtf8Prefix,
  truncateUtf8Suffix,
} from "./dictationContext";

const utf8Bytes = (value: string) => new TextEncoder().encode(value).byteLength;

function hasNoLoneSurrogates(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = i + 1 < value.length ? value.charCodeAt(i + 1) : 0;
      if (next < 0xdc00 || next > 0xdfff) return false;
      i += 1;
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return false;
    }
  }
  return true;
}

describe("dictationContext (DDP 0.1 §5.4.5 & §9.4)", () => {
  it("strips ASCII control chars except tab and newline, normalizing CRLF to LF", () => {
    expect(sanitizeContextText("hello\x00\x07\x1b\tline1\r\nline2\rline3\x7f")).toBe(
      "hello\tline1\nline2\nline3",
    );
    expect(sanitizeContextIdentifier("  Thread:\tname\n\x00here\x7f  ")).toBe("Thread: name here");
    expect(sanitizeContextIdentifier("\x00\x01\n\t")).toBeNull();
  });

  it("truncates UTF-8 safely without splitting multi-byte chars or surrogate pairs", () => {
    // 3-byte CJK char ("漢") and 4-byte emoji surrogate pair ("🚀")
    const cjk = "漢".repeat(2000); // 6000 UTF-8 bytes
    const prefixCjk = truncateUtf8Prefix(cjk, MAX_CONTEXT_TEXT_BYTES);
    expect(utf8Bytes(prefixCjk)).toBeLessThanOrEqual(MAX_CONTEXT_TEXT_BYTES);
    expect(utf8Bytes(prefixCjk)).toBe(4095); // 1365 * 3 = 4095
    expect(hasNoLoneSurrogates(prefixCjk)).toBe(true);

    const emojis = "a" + "🚀".repeat(1500) + "z"; // 1 + 6000 + 1 bytes
    const prefixEmoji = truncateUtf8Prefix(emojis, MAX_CONTEXT_TEXT_BYTES);
    expect(utf8Bytes(prefixEmoji)).toBeLessThanOrEqual(MAX_CONTEXT_TEXT_BYTES);
    expect(prefixEmoji.startsWith("a🚀")).toBe(true);
    expect(hasNoLoneSurrogates(prefixEmoji)).toBe(true);

    const suffixEmoji = truncateUtf8Suffix(emojis, MAX_CONTEXT_TEXT_BYTES);
    expect(utf8Bytes(suffixEmoji)).toBeLessThanOrEqual(MAX_CONTEXT_TEXT_BYTES);
    expect(suffixEmoji.endsWith("🚀z")).toBe(true);
    expect(hasNoLoneSurrogates(suffixEmoji)).toBe(true);

    // Lone surrogates are stripped cleanly.
    const loneHigh = "ok" + String.fromCharCode(0xd800) + "end";
    expect(truncateUtf8Prefix(loneHigh, 100)).toBe("okend");
    expect(truncateUtf8Suffix(loneHigh, 100)).toBe("okend");
  });

  it("keeps trailing suffix for before_cursor and leading prefix for after_cursor", () => {
    const before = "START_" + "x".repeat(5000) + "_NEAR_CURSOR";
    const after = "AFTER_CURSOR_" + "y".repeat(5000) + "_END";
    const ctx = buildDictationContext({
      fieldKind: "prompt",
      location: "Thread: DDP",
      beforeCursor: before,
      selected: "",
      afterCursor: after,
    });
    expect(ctx?.before_cursor?.endsWith("_NEAR_CURSOR")).toBe(true);
    expect(utf8Bytes(ctx?.before_cursor ?? "")).toBe(MAX_CONTEXT_TEXT_BYTES);
    expect(ctx?.after_cursor?.startsWith("AFTER_CURSOR_")).toBe(true);
    expect(utf8Bytes(ctx?.after_cursor ?? "")).toBe(MAX_CONTEXT_TEXT_BYTES);
    expect(ctx?.selected).toBe("");
  });

  it("deduplicates vocabulary, enforces <= 128 items, <= 256 UTF-8 bytes, and strips control chars", () => {
    const raw = [
      "DictationContext",
      "DictationContext",
      "Live\x00Transcript",
      "\x00\x01",
      "🚀".repeat(100), // 400 bytes -> truncated to <= 256 bytes
      ...Array.from({ length: 150 }, (_, i) => `term-${i}`),
    ];
    const vocab = sanitizeVocabulary(raw)!;
    expect(vocab).toHaveLength(MAX_CONTEXT_VOCABULARY);
    expect(vocab[0]).toBe("DictationContext");
    expect(vocab[1]).toBe("LiveTranscript");
    expect(utf8Bytes(vocab[2]!)).toBeLessThanOrEqual(MAX_CONTEXT_IDENTIFIER_BYTES);
    expect(hasNoLoneSurrogates(vocab[2]!)).toBe(true);
    expect(new Set(vocab).size).toBe(vocab.length);
  });

  it("sanitizes display text by removing bidi override controls and terminal control sequences", () => {
    expect(sanitizeDisplayText("safe \u202Eevil\u202C \x1b[31mred\x1b[0m \u2066iso\u2069")).toBe(
      "safe evil [31mred[0m iso",
    );
  });

  it("never reads context from password, hidden, OTP, credit-card, or secret-marked inputs", () => {
    const makeFakeInput = (attrs: Record<string, string>, value = "super-secret") => {
      const map = new Map(Object.entries(attrs));
      return {
        tagName: "INPUT",
        type: attrs.type ?? "text",
        value,
        isConnected: true,
        selectionStart: 0,
        selectionEnd: value.length,
        labels: null,
        getAttribute: (name: string) => map.get(name) ?? null,
        hasAttribute: (name: string) => map.has(name),
        closest: () => null,
      } as unknown as HTMLInputElement;
    };

    const cases = [
      makeFakeInput({ type: "password" }),
      makeFakeInput({ type: "hidden" }),
      makeFakeInput({ type: "text", autocomplete: "current-password" }),
      makeFakeInput({ type: "text", autocomplete: "new-password" }),
      makeFakeInput({ type: "text", autocomplete: "one-time-code" }),
      makeFakeInput({ type: "text", autocomplete: "section-pay cc-number" }),
      makeFakeInput({ type: "text", autocomplete: "cc-csc" }),
      makeFakeInput({ type: "text", "data-secret": "" }),
      makeFakeInput({ type: "text", "data-sensitive": "true" }),
      makeFakeInput({ type: "text", "data-dictation-no-context": "" }),
      makeFakeInput({ type: "text", hidden: "" }),
      makeFakeInput({ type: "text", "aria-hidden": "true" }),
    ];

    for (const el of cases) {
      expect(isSecretDictationElement(el)).toBe(true);
      expect(readDomInputContext(el)).toBeNull();
    }

    const normal = makeFakeInput({ type: "search", "aria-label": "Search threads" }, "hello world");
    Object.assign(normal, { selectionStart: 6, selectionEnd: 11 });
    expect(isSecretDictationElement(normal)).toBe(false);
    expect(readDomInputContext(normal)).toEqual({
      field_kind: "search",
      location: "Search threads",
      before_cursor: "hello ",
      selected: "world",
      after_cursor: "",
    });
  });
});
