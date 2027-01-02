import type { DesktopDictationContext, DesktopDictationContextItem } from "@t3tools/contracts/ipc";

export const MAX_CONTEXT_TEXT_BYTES = 4096;
export const MAX_CONTEXT_ITEMS = 32;
export const MAX_CONTEXT_TOTAL_BYTES = 65_536;
export const MAX_CONTEXT_IDENTIFIER_BYTES = 256;
export const MAX_CONTEXT_VOCABULARY = 128;

const DEFAULT_MAX_CONVERSATION_TURNS = 12;
const OPEN_CODE_RE = /^[a-z][a-z0-9_]{0,63}$/;
const SECRET_AUTOCOMPLETE_EXACT = new Set(["current-password", "new-password", "one-time-code"]);

function utf8CodePointLength(cp: number): number {
  if (cp <= 0x7f) return 1;
  if (cp <= 0x7ff) return 2;
  if (cp <= 0xffff) return 3;
  return 4;
}

/**
 * Returns the exact UTF-8 octet length of `text` (treating lone surrogates as 0 once stripped).
 */
export function utf8ByteLength(text: string): number {
  let bytes = 0;
  for (let i = 0; i < text.length;) {
    const cp = text.codePointAt(i)!;
    bytes += utf8CodePointLength(cp);
    i += cp > 0xffff ? 2 : 1;
  }
  return bytes;
}

/**
 * Removes unpaired UTF-16 surrogates so serialized wire payloads remain valid I-JSON (RFC 7493).
 */
function stripLoneSurrogates(text: string): string {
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
 * a multi-byte UTF-8 sequence or UTF-16 surrogate pair. Used for `before_cursor` and trailing items.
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

function sanitizeOpenCode(value?: string | null): string | null {
  if (!value) return null;
  const trimmed = value.trim();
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

export interface DictationContextItemInput {
  readonly kind: string;
  readonly role?: string | null | undefined;
  readonly label?: string | null | undefined;
  readonly language?: string | null | undefined;
  readonly text: string;
}

export interface DictationContextInput {
  readonly fieldKind?: string | null | undefined;
  readonly language?: string | null | undefined;
  readonly location?: string | null | undefined;
  readonly title?: string | null | undefined;
  readonly summary?: string | null | undefined;
  readonly beforeCursor?: string | null | undefined;
  readonly selected?: string | null | undefined;
  readonly afterCursor?: string | null | undefined;
  readonly items?: readonly DictationContextItemInput[] | null | undefined;
  readonly vocabulary?: readonly string[] | null | undefined;
}

export function buildConversationTurnItems(
  messages: ReadonlyArray<{ readonly role: string; readonly text: string }>,
  maxTurns = DEFAULT_MAX_CONVERSATION_TURNS,
): DictationContextItemInput[] {
  if (maxTurns <= 0 || messages.length === 0) return [];
  const turns: DictationContextItemInput[] = [];
  for (const message of messages) {
    if (message.role !== "user" && message.role !== "assistant") continue;
    const trimmed = message.text.trim();
    if (trimmed.length === 0) continue;
    turns.push({
      kind: "conversation_turn",
      role: message.role,
      text: trimmed,
    });
  }
  return turns.length > maxTurns ? turns.slice(-maxTurns) : turns;
}

function truncateItemText(kind: string, cleanText: string, maxBytes: number): string {
  return kind === "surrounding_before" || kind === "conversation_turn"
    ? truncateUtf8Suffix(cleanText, maxBytes)
    : truncateUtf8Prefix(cleanText, maxBytes);
}

export function buildDictationContext(
  input: DictationContextInput,
): DesktopDictationContext | null {
  const field_kind = sanitizeOpenCode(input.fieldKind);
  const language = sanitizeOpenCode(input.language);
  const location = input.location ? sanitizeContextIdentifier(input.location) : null;
  const title = input.title ? sanitizeContextIdentifier(input.title) : null;
  const vocabulary = sanitizeVocabulary(input.vocabulary);

  // Enforce RFC §5.4.5 per-field (4096 B) and combined (65536 B) UTF-8 byte limits.
  let remainingBytes = MAX_CONTEXT_TOTAL_BYTES;
  const takeText = (raw: string | null | undefined, mode: "prefix" | "suffix"): string | null => {
    if (raw === undefined || raw === null) return null;
    const limit = Math.min(MAX_CONTEXT_TEXT_BYTES, remainingBytes);
    const clean = sanitizeContextText(raw);
    const truncated =
      mode === "suffix" ? truncateUtf8Suffix(clean, limit) : truncateUtf8Prefix(clean, limit);
    remainingBytes = Math.max(0, remainingBytes - utf8ByteLength(truncated));
    return truncated;
  };

  // Prioritize active cursor fields first (4 * 4096 B max leaves >= 49152 B for items).
  const before_cursor = takeText(input.beforeCursor, "suffix");
  const selected = takeText(input.selected, "prefix");
  const after_cursor = takeText(input.afterCursor, "prefix");
  const summary = takeText(input.summary, "prefix");

  let items: DesktopDictationContextItem[] | null = null;
  if (input.items && input.items.length > 0) {
    // Prepare valid items in order, cap to the newest MAX_CONTEXT_ITEMS entries, then allocate the
    // remaining combined byte budget from newest to oldest so recent turns and quoted excerpts survive.
    const validCandidates: Array<{
      readonly kind: string;
      readonly role: string | null;
      readonly label: string | null;
      readonly language: string | null;
      readonly cleanText: string;
    }> = [];
    for (const raw of input.items) {
      const kind = sanitizeOpenCode(raw.kind);
      if (!kind) continue;
      validCandidates.push({
        kind,
        role: raw.role ? sanitizeContextIdentifier(raw.role) : null,
        label: raw.label ? sanitizeContextIdentifier(raw.label) : null,
        language: sanitizeOpenCode(raw.language),
        cleanText: sanitizeContextText(raw.text),
      });
    }
    const capped =
      validCandidates.length > MAX_CONTEXT_ITEMS
        ? validCandidates.slice(-MAX_CONTEXT_ITEMS)
        : validCandidates;

    const keptReversed: DesktopDictationContextItem[] = [];
    for (let i = capped.length - 1; i >= 0; i -= 1) {
      const candidate = capped[i]!;
      const limit = Math.min(MAX_CONTEXT_TEXT_BYTES, remainingBytes);
      if (candidate.cleanText.length > 0 && limit === 0) break;
      const text = truncateItemText(candidate.kind, candidate.cleanText, limit);
      if (candidate.cleanText.length > 0 && text.length === 0) break;
      remainingBytes = Math.max(0, remainingBytes - utf8ByteLength(text));
      keptReversed.push({
        kind: candidate.kind,
        ...(candidate.role !== null ? { role: candidate.role } : {}),
        ...(candidate.label !== null ? { label: candidate.label } : {}),
        ...(candidate.language !== null ? { language: candidate.language } : {}),
        text,
      });
    }
    if (keptReversed.length > 0) {
      keptReversed.reverse();
      items = keptReversed;
    }
  }

  const ctx: {
    field_kind?: string;
    language?: string;
    location?: string;
    title?: string;
    summary?: string;
    before_cursor?: string;
    selected?: string;
    after_cursor?: string;
    items?: DesktopDictationContextItem[];
    vocabulary?: string[];
  } = {};

  if (field_kind !== null) ctx.field_kind = field_kind;
  if (language !== null) ctx.language = language;
  if (location !== null) ctx.location = location;
  if (title !== null) ctx.title = title;
  if (summary !== null) ctx.summary = summary;
  if (before_cursor !== null) ctx.before_cursor = before_cursor;
  if (selected !== null) ctx.selected = selected;
  if (after_cursor !== null) ctx.after_cursor = after_cursor;
  if (items !== null) ctx.items = items;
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
    readonly language?: string | null | undefined;
    readonly location?: string | null | undefined;
    readonly title?: string | null | undefined;
    readonly summary?: string | null | undefined;
    readonly items?: readonly DictationContextItemInput[] | null | undefined;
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
    language: overrides?.language,
    location: overrides?.location ?? resolveElementLocation(element),
    title: overrides?.title,
    summary: overrides?.summary,
    beforeCursor: value.slice(0, clampedStart),
    selected: value.slice(clampedStart, clampedEnd),
    afterCursor: value.slice(clampedEnd),
    items: overrides?.items,
    vocabulary: overrides?.vocabulary,
  });
}
