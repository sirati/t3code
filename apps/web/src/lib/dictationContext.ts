import type { DesktopDictationContext } from "@t3tools/contracts";

export const MAX_CONTEXT_TEXT_BYTES = 4096;
export const MAX_CONTEXT_IDENTIFIER_BYTES = 256;
export const MAX_CONTEXT_VOCABULARY = 128;

const OPEN_CODE_RE = /^[a-z][a-z0-9_]{0,63}$/;

const SECRET_AUTOCOMPLETE_EXACT = new Set(["current-password", "new-password", "one-time-code"]);

function utf8CodePointLength(cp: number): number {
  if (cp <= 0x7f) return 1;
  if (cp <= 0x7ff) return 2;
  if (cp <= 0xffff) return 3;
  return 4;
}

/**
 * Removes unpaired UTF-16 surrogates so serialized wire payloads remain valid I-JSON (RFC 7493).
 */
export function stripLoneSurrogates(text: string): string {
  let out = "";
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = i + 1 < text.length ? text.charCodeAt(i + 1) : 0;
      if (next >= 0xdc00 && next <= 0xdfff) {
        out += text.slice(i, i + 2);
        i += 1;
      }
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      // Skip lone low surrogate.
    } else {
      out += text[i];
    }
  }
  return out;
}

/**
 * Truncates `text` from the start to at most `maxBytes` UTF-8 octets without splitting a
 * multi-byte UTF-8 sequence or UTF-16 surrogate pair.
 */
export function truncateUtf8Prefix(text: string, maxBytes: number): string {
  if (maxBytes <= 0 || text.length === 0) return "";
  const clean = stripLoneSurrogates(text);
  let bytes = 0;
  let end = 0;
  while (end < clean.length) {
    const cp = clean.codePointAt(end)!;
    const cpBytes = utf8CodePointLength(cp);
    if (bytes + cpBytes > maxBytes) break;
    bytes += cpBytes;
    end += cp > 0xffff ? 2 : 1;
  }
  return clean.slice(0, end);
}

/**
 * Truncates `text` to its trailing suffix of at most `maxBytes` UTF-8 octets without splitting
 * a multi-byte UTF-8 sequence or UTF-16 surrogate pair. Used for `before_cursor` and `surrounding`.
 */
export function truncateUtf8Suffix(text: string, maxBytes: number): string {
  if (maxBytes <= 0 || text.length === 0) return "";
  const clean = stripLoneSurrogates(text);
  let bytes = 0;
  let start = clean.length;
  while (start > 0) {
    let charStart = start - 1;
    const low = clean.charCodeAt(charStart);
    if (low >= 0xdc00 && low <= 0xdfff && charStart > 0) {
      const high = clean.charCodeAt(charStart - 1);
      if (high >= 0xd800 && high <= 0xdbff) {
        charStart -= 1;
      }
    }
    const cp = clean.codePointAt(charStart)!;
    const cpBytes = utf8CodePointLength(cp);
    if (bytes + cpBytes > maxBytes) break;
    bytes += cpBytes;
    start = charStart;
  }
  return clean.slice(start);
}

/**
 * Strips ASCII control characters except `\t` (0x09) and `\n` (0x0A), normalizes CRLF/CR to LF,
 * and removes unpaired UTF-16 surrogates (RFC §5.4.5).
 */
export function sanitizeContextText(text: string): string {
  const normalized = stripLoneSurrogates(text).replace(/\r\n?/g, "\n");
  let out = "";
  for (let i = 0; i < normalized.length; i += 1) {
    const code = normalized.charCodeAt(i);
    if (code === 0x09 || code === 0x0a || (code >= 0x20 && code !== 0x7f)) {
      out += normalized[i];
    }
  }
  return out;
}

/**
 * Sanitizes a DDP `NonEmptyIdentifier` (`1..=256` UTF-8 octets, no ASCII control characters).
 */
export function sanitizeContextIdentifier(text: string): string | null {
  const clean = stripLoneSurrogates(text);
  let out = "";
  for (let i = 0; i < clean.length; i += 1) {
    const code = clean.charCodeAt(i);
    if (code >= 0x20 && code !== 0x7f) {
      out += clean[i];
    } else if (code === 0x09 || code === 0x0a || code === 0x0d) {
      out += " ";
    }
  }
  const trimmed = out.replace(/\s+/g, " ").trim();
  if (trimmed.length === 0) return null;
  const truncated = truncateUtf8Prefix(trimmed, MAX_CONTEXT_IDENTIFIER_BYTES).trim();
  return truncated.length > 0 ? truncated : null;
}

/**
 * Sanitizes untrusted display strings (`LiveTranscript`, `DiagnosticMessage`, `SessionStatus.message`)
 * by stripping control characters and Unicode bidirectional override/isolate controls (RFC §9.4).
 */
export function sanitizeDisplayText(text: string): string {
  const clean = stripLoneSurrogates(text).replace(/\r\n?/g, "\n");
  let out = "";
  for (let i = 0; i < clean.length; i += 1) {
    const code = clean.charCodeAt(i);
    if (
      (code < 0x20 && code !== 0x09 && code !== 0x0a) ||
      (code >= 0x7f && code <= 0x9f) ||
      code === 0x061c ||
      code === 0x200e ||
      code === 0x200f ||
      (code >= 0x202a && code <= 0x202e) ||
      (code >= 0x2066 && code <= 0x2069)
    ) {
      continue;
    }
    out += clean[i];
  }
  return out;
}

/**
 * Enforces RFC §5.4.5 secret exclusion: returns true for password, hidden, OTP, credit-card,
 * or explicitly marked secret/sensitive inputs so no context is ever read from them.
 */
export function isSecretDictationElement(element: Element): boolean {
  const isInput =
    (typeof HTMLInputElement !== "undefined" && element instanceof HTMLInputElement) ||
    element.tagName.toUpperCase() === "INPUT";
  if (isInput) {
    const rawType = (
      element.getAttribute("type") ??
      ("type" in element && typeof element.type === "string" ? element.type : "")
    ).toLowerCase();
    if (rawType === "password" || rawType === "hidden") return true;
  }
  if (element.hasAttribute("hidden") || element.getAttribute("aria-hidden") === "true") {
    return true;
  }
  const autocomplete = element.getAttribute("autocomplete");
  if (autocomplete) {
    for (const token of autocomplete.toLowerCase().split(/\s+/)) {
      if (!token) continue;
      if (SECRET_AUTOCOMPLETE_EXACT.has(token) || token.startsWith("cc-")) {
        return true;
      }
    }
  }
  if (
    element.hasAttribute("data-secret") ||
    element.getAttribute("data-sensitive") === "true" ||
    element.hasAttribute("data-dictation-no-context") ||
    element.closest("[data-secret], [data-sensitive='true'], [data-dictation-no-context]") !== null
  ) {
    return true;
  }
  return false;
}

export function sanitizeFieldKind(kind?: string | null): string | null {
  if (!kind) return null;
  const trimmed = kind.trim();
  return OPEN_CODE_RE.test(trimmed) ? trimmed : null;
}

export function sanitizeVocabulary(items?: readonly string[] | null): string[] | null {
  if (!items || items.length === 0) return null;
  const seen = new Set<string>();
  const result: string[] = [];
  for (const raw of items) {
    const entry = sanitizeContextIdentifier(raw);
    if (!entry || seen.has(entry)) continue;
    seen.add(entry);
    result.push(entry);
    if (result.length >= MAX_CONTEXT_VOCABULARY) break;
  }
  return result.length > 0 ? result : null;
}

export interface DictationContextInput {
  readonly fieldKind?: string | null | undefined;
  readonly location?: string | null | undefined;
  readonly beforeCursor?: string | null | undefined;
  readonly selected?: string | null | undefined;
  readonly afterCursor?: string | null | undefined;
  readonly surrounding?: string | null | undefined;
  readonly vocabulary?: readonly string[] | null | undefined;
}

export function buildDictationContext(
  input: DictationContextInput,
): DesktopDictationContext | null {
  const field_kind = sanitizeFieldKind(input.fieldKind);
  const location = input.location ? sanitizeContextIdentifier(input.location) : null;
  const before_cursor =
    input.beforeCursor !== undefined && input.beforeCursor !== null
      ? truncateUtf8Suffix(sanitizeContextText(input.beforeCursor), MAX_CONTEXT_TEXT_BYTES)
      : null;
  const selected =
    input.selected !== undefined && input.selected !== null
      ? truncateUtf8Prefix(sanitizeContextText(input.selected), MAX_CONTEXT_TEXT_BYTES)
      : null;
  const after_cursor =
    input.afterCursor !== undefined && input.afterCursor !== null
      ? truncateUtf8Prefix(sanitizeContextText(input.afterCursor), MAX_CONTEXT_TEXT_BYTES)
      : null;
  const surrounding =
    input.surrounding !== undefined && input.surrounding !== null
      ? truncateUtf8Suffix(sanitizeContextText(input.surrounding), MAX_CONTEXT_TEXT_BYTES)
      : null;
  const vocabulary = sanitizeVocabulary(input.vocabulary);

  const ctx: {
    field_kind?: string;
    location?: string;
    before_cursor?: string;
    selected?: string;
    after_cursor?: string;
    surrounding?: string;
    vocabulary?: string[];
  } = {};

  if (field_kind !== null) ctx.field_kind = field_kind;
  if (location !== null) ctx.location = location;
  if (before_cursor !== null) ctx.before_cursor = before_cursor;
  if (selected !== null) ctx.selected = selected;
  if (after_cursor !== null) ctx.after_cursor = after_cursor;
  if (surrounding !== null) ctx.surrounding = surrounding;
  if (vocabulary !== null) ctx.vocabulary = vocabulary;

  return Object.keys(ctx).length > 0 ? ctx : null;
}

function resolveElementLocation(element: HTMLInputElement | HTMLTextAreaElement): string | null {
  const raw =
    element.getAttribute("aria-label") ??
    element.labels?.[0]?.textContent?.trim() ??
    element.getAttribute("placeholder") ??
    null;
  if (!raw) return null;
  // Avoid leaking credentialed URLs or filesystem paths in location (RFC §5.4.5).
  if (/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(raw.trim()) || /^(\/|[A-Za-z]:\\)/.test(raw.trim())) {
    return null;
  }
  return raw;
}

export function readDomInputContext(
  element: HTMLInputElement | HTMLTextAreaElement,
  overrides?: {
    readonly fieldKind?: string | null | undefined;
    readonly location?: string | null | undefined;
    readonly surrounding?: string | null | undefined;
    readonly vocabulary?: readonly string[] | null | undefined;
  },
): DesktopDictationContext | null {
  if (!element.isConnected || isSecretDictationElement(element)) return null;
  const value = element.value;
  const start = element.selectionStart ?? value.length;
  const end = element.selectionEnd ?? start;
  const clampedStart = Math.max(0, Math.min(start, value.length));
  const clampedEnd = Math.max(clampedStart, Math.min(end, value.length));

  const isInput =
    (typeof HTMLInputElement !== "undefined" && element instanceof HTMLInputElement) ||
    element.tagName.toUpperCase() === "INPUT";
  const inferredKind =
    overrides?.fieldKind ??
    element.getAttribute("data-dictation-field-kind") ??
    (isInput && element.type === "search" ? "search" : "plain_text");

  return buildDictationContext({
    fieldKind: inferredKind,
    location: overrides?.location ?? resolveElementLocation(element),
    beforeCursor: value.slice(0, clampedStart),
    selected: value.slice(clampedStart, clampedEnd),
    afterCursor: value.slice(clampedEnd),
    surrounding: overrides?.surrounding,
    vocabulary: overrides?.vocabulary,
  });
}
