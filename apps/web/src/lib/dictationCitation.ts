import { ASSISTANT_CITATION_MAX_COMMENT_LENGTH } from "@t3tools/contracts/assistantCitations";
import { useSyncExternalStore } from "react";
import { flushSync } from "react-dom";
import { readDomInputContext, type DictationContextItemInput } from "./dictationContext";
import {
  registerDictationEditor,
  type DictationTarget,
  type DictationTargetDisposeReason,
} from "./dictationTargets";

const isHighSurrogate = (code: number) => code >= 0xd800 && code <= 0xdbff;
const isLowSurrogate = (code: number) => code >= 0xdc00 && code <= 0xdfff;

function mapPosition(before: string, text: string, position: number, suffixFirst: boolean) {
  const shared = Math.min(before.length, text.length);
  const matchesFromEnd = (offset: number) =>
    before[before.length - 1 - offset] === text[text.length - 1 - offset];
  let prefix = 0;
  let suffix = 0;
  const scanSuffix = (limit: number) => {
    while (suffix < limit && matchesFromEnd(suffix)) suffix += 1;
    if (suffix > 0 && isLowSurrogate(before.charCodeAt(before.length - suffix))) suffix -= 1;
  };
  if (suffixFirst) scanSuffix(shared);
  while (prefix < shared - suffix && before[prefix] === text[prefix]) prefix += 1;
  if (prefix > 0 && isHighSurrogate(before.charCodeAt(prefix - 1))) prefix -= 1;
  if (!suffixFirst) scanSuffix(shared - prefix);
  if (position < prefix) return position;
  if (position >= before.length - suffix) return position + text.length - before.length;
  return text.length - suffix;
}

/**
 * Inserts or appends a dictated transcript into a citation comment, tracking edits
 * and whitespace trimming from Save while adding word boundaries when needed.
 */
export function insertCitationDictationText(input: {
  readonly currentText: string;
  readonly capturedText: string;
  readonly selectionStart: number;
  readonly selectionEnd: number;
  readonly transcript: string;
}): { readonly text: string; readonly caret: number } {
  const { currentText, capturedText, transcript } = input;
  const clampedStart = Math.max(0, Math.min(input.selectionStart, capturedText.length));
  const clampedEnd = Math.max(clampedStart, Math.min(input.selectionEnd, capturedText.length));

  let start: number;
  let end: number;
  if (currentText === capturedText) {
    start = clampedStart;
    end = clampedEnd;
  } else if (currentText.trim() === capturedText.trim()) {
    const leadingTrim = capturedText.length - capturedText.trimStart().length;
    start = Math.max(0, Math.min(clampedStart - leadingTrim, currentText.length));
    end = Math.max(start, Math.min(clampedEnd - leadingTrim, currentText.length));
  } else {
    const mappedEnd = Math.max(
      mapPosition(capturedText, currentText, clampedEnd, false),
      mapPosition(capturedText, currentText, clampedEnd, true),
    );
    start = mappedEnd;
    end = mappedEnd;
  }

  if (transcript.length === 0) {
    return { text: currentText, caret: end };
  }

  const before = currentText.slice(0, start);
  const after = currentText.slice(end);
  let insertion = transcript;

  if (start === end) {
    const needsLeadingSpace =
      before.length > 0 &&
      !/\s$/.test(before) &&
      !/[([{"'“‘«‹]$/.test(before) &&
      !/^\s/.test(insertion) &&
      !/^[.,!?;:)\]}"'”’»›]/.test(insertion);
    const needsTrailingSpace =
      after.length > 0 &&
      !/^\s/.test(after) &&
      !/^[.,!?;:)\]}"'”’»›]/.test(after) &&
      !/\s$/.test(insertion) &&
      !/[([{"'“‘«‹]$/.test(insertion);
    insertion = `${needsLeadingSpace ? " " : ""}${insertion}${needsTrailingSpace ? " " : ""}`;
  }

  const text = before + insertion + after;
  const caret = before.length + insertion.length;
  return { text, caret };
}

export type CitationSavedDraftTarget = {
  /** Stable identifier for this citation chip across closing and reopening its comment dialog. */
  readonly targetId: string;
  /** Reads the saved citation's current comment, or null if the saved citation no longer exists. */
  readonly readSavedComment: () => string | null;
  /** Updates the saved citation's comment in the live composer editor or stored composer draft. */
  readonly writeSavedComment: (
    comment: string,
  ) => { readonly ok: true } | { readonly ok: false; readonly reason: string };
};

export type CitationDictationTargetConfig = {
  /** Stable identifier for this citation chip across closing and reopening its comment dialog. */
  readonly targetId: string;
  /** Snapshots the saved citation destination at dictation capture time. */
  readonly captureSavedTarget: () => CitationSavedDraftTarget;
};

export type LiveCitationCommentEditor = {
  readonly textarea: HTMLTextAreaElement;
  readonly citationText?: string | undefined;
  readonly readContextMeta?:
    | (() => {
        readonly title?: string | null | undefined;
        readonly location?: string | null | undefined;
        readonly items?: readonly DictationContextItemInput[] | undefined;
      })
    | undefined;
  readonly getComment: () => string;
  readonly updateComment: (next: string) => void;
  readonly submitComment: (next: string) => boolean;
  readonly submitAndSend: (next: string) => boolean;
  readonly canSend: () => boolean;
};

export interface CitationDictationView {
  readonly active: boolean;
  readonly pendingSend: boolean;
}

const IDLE_VIEW: CitationDictationView = { active: false, pendingSend: false };

interface CitationDictationTargetRecord extends DictationTarget {
  markDiscarded(): void;
  clearDiscarded(): void;
  reattachLive(text: string): void;
}

interface CitationDictationBucket {
  readonly targets: Set<CitationDictationTargetRecord>;
  live: LiveCitationCommentEditor | null;
  captureSavedTarget: (() => CitationSavedDraftTarget | null) | null;
  pendingSend: boolean;
  snapshot: CitationDictationView;
  readonly listeners: Set<() => void>;
}

const buckets = new Map<string, CitationDictationBucket>();

function getOrCreateBucket(targetId: string): CitationDictationBucket {
  let bucket = buckets.get(targetId);
  if (!bucket) {
    bucket = {
      targets: new Set(),
      live: null,
      captureSavedTarget: null,
      pendingSend: false,
      snapshot: IDLE_VIEW,
      listeners: new Set(),
    };
    buckets.set(targetId, bucket);
  }
  return bucket;
}

function pruneBucket(targetId: string, bucket: CitationDictationBucket) {
  if (bucket.targets.size === 0 && bucket.live === null && bucket.listeners.size === 0) {
    buckets.delete(targetId);
  }
}

function notifyBucket(targetId: string, bucket: CitationDictationBucket) {
  const active = bucket.targets.size > 0;
  const pendingSend = active && bucket.pendingSend;
  bucket.pendingSend = pendingSend;
  if (bucket.snapshot.active === active && bucket.snapshot.pendingSend === pendingSend) {
    pruneBucket(targetId, bucket);
    return;
  }
  bucket.snapshot = active || pendingSend ? { active, pendingSend } : IDLE_VIEW;
  for (const listener of bucket.listeners) listener();
  pruneBucket(targetId, bucket);
}

function captureCitationTarget(
  targetId: string,
  bucket: CitationDictationBucket,
): DictationTarget | null {
  const initialLive = bucket.live;
  if (!initialLive) return null;
  const { textarea } = initialLive;
  if (!textarea.isConnected || textarea.disabled || textarea.readOnly) return null;

  let capturedText = textarea.value;
  let selectionStart = textarea.selectionStart ?? capturedText.length;
  let selectionEnd = textarea.selectionEnd ?? selectionStart;
  let savedTarget = bucket.captureSavedTarget?.() ?? null;
  let disposed = false;
  let discarded = false;
  let failure: string | null = null;

  const record: CitationDictationTargetRecord = {
    readContext() {
      if (disposed) return null;
      const live = bucket.live;
      if (!live) return null;
      const meta = live.readContextMeta?.();
      const items: DictationContextItemInput[] = [...(meta?.items ?? [])];
      if (
        live.citationText &&
        live.citationText.trim().length > 0 &&
        !items.some((item) => item.kind === "quoted_excerpt")
      ) {
        items.push({
          kind: "quoted_excerpt",
          role: "assistant",
          // oxlint-disable-next-line t3code/no-untranslated-copy -- DDP ContextItem.label sent to speech/LLM providers, not user-facing UI copy.
          label: "Quoted passage being commented on",
          text: live.citationText,
        });
      }
      return readDomInputContext(live.textarea, {
        fieldKind: "comment",
        location: meta?.location ?? "Citation comment",
        title: meta?.title,
        items: items.length > 0 ? items : undefined,
      });
    },
    subscribeContext(onChange) {
      let currentTextarea: HTMLTextAreaElement | null = bucket.live?.textarea ?? null;
      const events = ["input", "keyup", "mouseup", "select"] as const;
      const bindEl = (el: HTMLTextAreaElement | null) => {
        if (!el) return;
        for (const name of events) el.addEventListener(name, onChange);
      };
      const unbindEl = (el: HTMLTextAreaElement | null) => {
        if (!el) return;
        for (const name of events) el.removeEventListener(name, onChange);
      };
      bindEl(currentTextarea);
      const onBucketChange = () => {
        const nextTextarea = bucket.live?.textarea ?? null;
        if (nextTextarea === currentTextarea) return;
        unbindEl(currentTextarea);
        currentTextarea = nextTextarea;
        bindEl(currentTextarea);
      };
      bucket.listeners.add(onBucketChange);
      return () => {
        bucket.listeners.delete(onBucketChange);
        unbindEl(currentTextarea);
        currentTextarea = null;
      };
    },
    apply(text, submit) {
      failure = null;
      if (disposed) {
        failure = "The captured citation comment editor was disposed before delivery.";
        return false;
      }

      const live = bucket.live;
      if (live) {
        const input = live.textarea;
        if (!input.isConnected) {
          failure = "The original citation comment field was removed from the page.";
          return false;
        }
        if (input.disabled || input.readOnly) {
          failure = "The original citation comment field is now disabled or read-only.";
          return false;
        }
        const currentText = live.getComment();
        const shouldSendNow = bucket.pendingSend && bucket.targets.size === 1;
        if (shouldSendNow) {
          bucket.pendingSend = false;
          notifyBucket(targetId, bucket);
        }
        // RFC §5.4.4: empty text with submit=true submits existing comment without mutating selection.
        let nextText = currentText;
        if (text.length > 0) {
          const inserted = insertCitationDictationText({
            currentText,
            capturedText,
            selectionStart,
            selectionEnd,
            transcript: text,
          });
          nextText = inserted.text;
          flushSync(() => {
            live.updateComment(nextText);
          });
          if (input.isConnected && input.value === nextText) {
            input.setSelectionRange(inserted.caret, inserted.caret);
          }
        }
        if (shouldSendNow) {
          if (live.canSend() && nextText.length <= ASSISTANT_CITATION_MAX_COMMENT_LENGTH) {
            flushSync(() => {
              live.submitAndSend(nextText);
            });
          }
        } else if (
          submit &&
          !bucket.pendingSend &&
          bucket.targets.size === 1 &&
          nextText.length <= ASSISTANT_CITATION_MAX_COMMENT_LENGTH
        ) {
          flushSync(() => {
            live.submitComment(nextText);
          });
        }
        return true;
      }

      if (discarded) {
        failure = "The citation comment editor was cancelled before delivery.";
        return false;
      }
      const detached = savedTarget;
      if (!detached) {
        failure = "The citation comment editor closed without a saved citation destination.";
        return false;
      }
      const savedComment = detached.readSavedComment();
      if (savedComment === null) {
        failure = "The saved citation was removed before dictation finished.";
        return false;
      }
      if (text.length === 0) {
        return true;
      }
      const { text: nextText } = insertCitationDictationText({
        currentText: savedComment,
        capturedText,
        selectionStart,
        selectionEnd,
        transcript: text,
      });
      let writeResult: { readonly ok: true } | { readonly ok: false; readonly reason: string } = {
        ok: false,
        reason: "Could not update the saved citation comment.",
      };
      flushSync(() => {
        writeResult = detached.writeSavedComment(nextText);
      });
      if (!writeResult.ok) {
        failure = writeResult.reason;
        return false;
      }
      return true;
    },
    failureReason: () => failure,
    markDiscarded() {
      discarded = true;
    },
    clearDiscarded() {
      discarded = false;
    },
    reattachLive(text) {
      discarded = false;
      const mapped = insertCitationDictationText({
        currentText: text,
        capturedText,
        selectionStart,
        selectionEnd,
        transcript: "",
      });
      if (text !== capturedText) {
        capturedText = text;
        selectionStart = mapped.caret;
        selectionEnd = mapped.caret;
      }
      const refreshed = bucket.captureSavedTarget?.() ?? null;
      if (refreshed) savedTarget = refreshed;
    },
    dispose(reason?: DictationTargetDisposeReason) {
      if (disposed) return;
      disposed = true;
      const wasPendingSend = bucket.pendingSend;
      const live = bucket.live;
      bucket.targets.delete(record);
      const remaining = bucket.targets.size;

      if (reason === "moved") {
        if (wasPendingSend && remaining === 0) {
          bucket.pendingSend = false;
          notifyBucket(targetId, bucket);
          if (live && live.canSend()) {
            const currentComment = live.getComment();
            if (currentComment.length <= ASSISTANT_CITATION_MAX_COMMENT_LENGTH) {
              flushSync(() => {
                live.submitAndSend(currentComment);
              });
            }
          }
          return;
        }
      } else if (
        reason === "cancelled" ||
        reason === "timeout" ||
        reason === "teardown" ||
        reason === undefined
      ) {
        if (wasPendingSend) {
          bucket.pendingSend = false;
        }
      } else if (remaining === 0) {
        bucket.pendingSend = false;
      }

      notifyBucket(targetId, bucket);
    },
  };

  bucket.targets.add(record);
  notifyBucket(targetId, bucket);
  return record;
}

/**
 * Registers a mounted citation comment textarea with the broker dictation target registry.
 * Unmounting detaches the live field without disposing active dictation sessions, so they
 * deliver into the saved citation or re-attach if the same citation is reopened.
 */
export function registerDictationCitation(
  targetId: string,
  live: LiveCitationCommentEditor,
  captureSavedTarget: (() => CitationSavedDraftTarget | null) | null,
) {
  const bucket = getOrCreateBucket(targetId);
  bucket.live = live;
  bucket.captureSavedTarget = captureSavedTarget;

  if (bucket.targets.size > 0) {
    const text = live.getComment();
    for (const target of bucket.targets) {
      target.reattachLive(text);
    }
    notifyBucket(targetId, bucket);
  }

  const unregister = registerDictationEditor(
    live.textarea,
    () => captureCitationTarget(targetId, bucket),
    targetId,
  );

  return () => {
    unregister();
    if (bucket.live === live) {
      bucket.live = null;
      bucket.captureSavedTarget = null;
      if (bucket.pendingSend) {
        bucket.pendingSend = false;
        notifyBucket(targetId, bucket);
      } else {
        pruneBucket(targetId, bucket);
      }
    }
  };
}

function getCitationDictationView(targetId: string): CitationDictationView {
  return buckets.get(targetId)?.snapshot ?? IDLE_VIEW;
}

function subscribeCitationDictation(targetId: string, listener: () => void): () => void {
  const bucket = getOrCreateBucket(targetId);
  bucket.listeners.add(listener);
  return () => {
    bucket.listeners.delete(listener);
    pruneBucket(targetId, bucket);
  };
}

export function useCitationDictationState(targetId: string): CitationDictationView {
  return useSyncExternalStore(
    (listener) => subscribeCitationDictation(targetId, listener),
    () => getCitationDictationView(targetId),
    () => IDLE_VIEW,
  );
}

/** Toggles pending-send while broker dictation is active on `targetId`. Returns true if handled. */
export function toggleCitationDictationPendingSend(targetId: string): boolean {
  const bucket = buckets.get(targetId);
  if (!bucket || bucket.targets.size === 0) return false;
  bucket.pendingSend = !bucket.pendingSend;
  notifyBucket(targetId, bucket);
  return true;
}

/** Arms pending-send while broker dictation is active on `targetId` (non-toggle). */
export function armCitationDictationPendingSend(targetId: string): boolean {
  const bucket = buckets.get(targetId);
  if (!bucket || bucket.targets.size === 0) return false;
  if (!bucket.pendingSend) {
    bucket.pendingSend = true;
    notifyBucket(targetId, bucket);
  }
  return true;
}

/** Clears pending-send without submitting. Returns true if pending-send was active. */
export function cancelCitationDictationPendingSend(targetId: string): boolean {
  const bucket = buckets.get(targetId);
  if (!bucket || !bucket.pendingSend) return false;
  bucket.pendingSend = false;
  notifyBucket(targetId, bucket);
  return true;
}

/** Marks active dictation on `targetId` as saved so it delivers into the saved citation after unmount. */
export function markCitationDictationSaved(targetId: string): void {
  const bucket = buckets.get(targetId);
  if (!bucket) return;
  bucket.pendingSend = false;
  for (const target of bucket.targets) target.clearDiscarded();
  notifyBucket(targetId, bucket);
}

/** Marks active dictation on `targetId` as cancelled/discarded so closing via Cancel does not mutate the citation. */
export function markCitationDictationDiscarded(targetId: string): void {
  const bucket = buckets.get(targetId);
  if (!bucket) return;
  bucket.pendingSend = false;
  for (const target of bucket.targets) target.markDiscarded();
  notifyBucket(targetId, bucket);
}
