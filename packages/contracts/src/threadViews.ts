import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { TrimmedNonEmptyString } from "./baseSchemas.ts";

export const DEFAULT_THREAD_VIEW_ID = "default";
export const THREAD_VIEW_ID_MAX_LENGTH = 64;
export const THREAD_VIEW_NAME_MAX_LENGTH = 64;
export const MAX_THREAD_VIEWS = 32;
export const MAX_THREAD_VIEW_PROJECT_KEYS = 200;
export const MAX_THREAD_VIEW_HIDDEN_THREAD_KEYS = 500;
export const MAX_MAILBOX_QUEUE_DEFERRALS = 500;
export const MAILBOX_REMINDER_SNIPPET_MAX_LENGTH = 240;

/** Control characters could collide with client cache-key delimiters. */
export const ThreadViewId = TrimmedNonEmptyString.check(
  Schema.isMaxLength(THREAD_VIEW_ID_MAX_LENGTH),
  Schema.isPattern(/^[^\p{Cc}]+$/u),
);
export type ThreadViewId = typeof ThreadViewId.Type;

export const ThreadViewName = TrimmedNonEmptyString.check(
  Schema.isMaxLength(THREAD_VIEW_NAME_MAX_LENGTH),
);
export type ThreadViewName = typeof ThreadViewName.Type;

export const ThreadViewMode = Schema.Literals(["standard", "mailbox"]);
export type ThreadViewMode = typeof ThreadViewMode.Type;

/** How working threads appear in a view: inherit client setting, shelf, inline, or hidden. */
export const ThreadViewWorkingVisibility = Schema.Literals([
  "inherit",
  "shelf",
  "inline",
  "hidden",
]);
export type ThreadViewWorkingVisibility = typeof ThreadViewWorkingVisibility.Type;

/**
 * How pinned threads behave when a view separates or hides working threads:
 * - "top": pinned threads always stay in the Pinned section even while working (vanilla behavior).
 * - "follow-working": pinned threads move with working threads while running and return to Pinned once done / waiting for user.
 * - "ignore": ignore pins in this view so the mailbox queue / ordering stays strictly ordered by status.
 */
export const ThreadViewPinnedBehavior = Schema.Literals(["top", "follow-working", "ignore"]);
export type ThreadViewPinnedBehavior = typeof ThreadViewPinnedBehavior.Type;

const ScopedKeyEntry = TrimmedNonEmptyString.check(Schema.isMaxLength(256));

export const ThreadView = Schema.Struct({
  id: ThreadViewId,
  name: ThreadViewName,
  mode: ThreadViewMode.pipe(Schema.withDecodingDefault(Effect.succeed("standard" as const))),
  /** Canonical `${environmentId}:${projectId}` keys. Empty means all projects (new threads appear automatically). */
  projectKeys: Schema.Array(ScopedKeyEntry)
    .check(Schema.isMaxLength(MAX_THREAD_VIEW_PROJECT_KEYS))
    .pipe(Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<string>))),
  /** Canonical `${environmentId}:${threadId}` keys hidden from this view (shown in a collapsed Hidden shelf). */
  hiddenThreadKeys: Schema.Array(ScopedKeyEntry)
    .check(Schema.isMaxLength(MAX_THREAD_VIEW_HIDDEN_THREAD_KEYS))
    .pipe(Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<string>))),
  workingVisibility: ThreadViewWorkingVisibility.pipe(
    Schema.withDecodingDefault(Effect.succeed("inherit" as const)),
  ),
  pinnedBehavior: ThreadViewPinnedBehavior.pipe(
    Schema.withDecodingDefault(Effect.succeed("top" as const)),
  ),
});
export type ThreadView = typeof ThreadView.Type;

export const ThreadViews = Schema.Array(ThreadView).check(Schema.isMaxLength(MAX_THREAD_VIEWS));
export type ThreadViews = typeof ThreadViews.Type;

/**
 * Global mailbox queue deferral created by pressing Enter on an empty composer in mailbox mode.
 * When `requeuedWhileWorking` is true, it also keeps a working thread in the unread mail queue
 * with an anchor to the last user message until cleared on send or explicit mark-read.
 */
export const MailboxQueueDeferral = Schema.Struct({
  /** Canonical `${environmentId}:${threadId}` key. */
  threadKey: ScopedKeyEntry,
  /** ISO timestamp when the user deferred the thread to the back of the mail queue. */
  deferredAt: TrimmedNonEmptyString.check(Schema.isMaxLength(64)),
  /** The thread's `latestRun.completedAt` at deferral time, if any. */
  runCompletedAt: Schema.NullOr(TrimmedNonEmptyString.check(Schema.isMaxLength(64))).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
  /** True when deferred via empty-box Enter while the thread was actively working. */
  requeuedWhileWorking: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(false))),
  /** Message ID of the last user message sent before requeuing while working. */
  anchorMessageId: Schema.NullOr(TrimmedNonEmptyString.check(Schema.isMaxLength(128))).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
  /** Compact single-line snippet of the anchored last user message for the reminder banner. */
  anchorMessageSnippet: Schema.NullOr(
    TrimmedNonEmptyString.check(Schema.isMaxLength(MAILBOX_REMINDER_SNIPPET_MAX_LENGTH)),
  ).pipe(Schema.withDecodingDefault(Effect.succeed(null))),
});
export type MailboxQueueDeferral = typeof MailboxQueueDeferral.Type;

export const MailboxQueueDeferrals = Schema.Array(MailboxQueueDeferral).check(
  Schema.isMaxLength(MAX_MAILBOX_QUEUE_DEFERRALS),
);
export type MailboxQueueDeferrals = typeof MailboxQueueDeferrals.Type;

export const DEFAULT_THREAD_VIEW: ThreadView = {
  id: DEFAULT_THREAD_VIEW_ID,
  name: "Default",
  mode: "standard",
  projectKeys: [],
  hiddenThreadKeys: [],
  workingVisibility: "inherit",
  pinnedBehavior: "top",
};

export function isDefaultThreadViewId(id: string | null | undefined): boolean {
  return id === undefined || id === null || id === DEFAULT_THREAD_VIEW_ID;
}

function dedupeStrings(values: ReadonlyArray<string>, max: number): ReadonlyArray<string> {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const value of values) {
    if (seen.has(value)) continue;
    seen.add(value);
    out.push(value);
    if (out.length >= max) break;
  }
  return out;
}

/**
 * Normalizes persisted thread views: deduplicates ids/keys, keeps the Default view vanilla except
 * for optional `hiddenThreadKeys` (omitting the default entry when it has no hidden threads), and
 * enforces list bounds.
 */
export function normalizeThreadViews(views: ReadonlyArray<ThreadView>): ReadonlyArray<ThreadView> {
  const seen = new Set<string>();
  const out: ThreadView[] = [];
  for (const view of views) {
    if (seen.has(view.id)) continue;
    seen.add(view.id);
    const hiddenThreadKeys = dedupeStrings(
      view.hiddenThreadKeys,
      MAX_THREAD_VIEW_HIDDEN_THREAD_KEYS,
    );
    if (view.id === DEFAULT_THREAD_VIEW_ID) {
      if (hiddenThreadKeys.length > 0) {
        out.push({
          ...DEFAULT_THREAD_VIEW,
          hiddenThreadKeys,
        });
      }
      continue;
    }
    out.push({
      ...view,
      projectKeys: dedupeStrings(view.projectKeys, MAX_THREAD_VIEW_PROJECT_KEYS),
      hiddenThreadKeys,
    });
    if (out.length >= MAX_THREAD_VIEWS) break;
  }
  return out;
}

/** Collapses whitespace/control characters and trims to the contract snippet cap. */
export function sanitizeMailboxAnchorSnippet(
  raw: string | null | undefined,
  maxLength = MAILBOX_REMINDER_SNIPPET_MAX_LENGTH,
): string | null {
  if (!raw) return null;
  const collapsed = raw
    .replace(/\p{Cc}/gu, " ")
    .replace(/\s+/g, " ")
    .trim();
  if (collapsed.length === 0) return null;
  const limit = Math.max(1, Math.min(maxLength, MAILBOX_REMINDER_SNIPPET_MAX_LENGTH));
  if (collapsed.length <= limit) return collapsed;
  const sliced = collapsed
    .slice(0, Math.max(1, limit - 1))
    .replace(/\p{Surrogate}$/u, "")
    .trimEnd();
  return sliced.length === 0 ? null : `${sliced}…`;
}

/** Deduplicates deferrals by `threadKey` (keeping the latest `deferredAt`) and caps storage. */
export function normalizeMailboxQueueDeferrals(
  deferrals: ReadonlyArray<MailboxQueueDeferral>,
): ReadonlyArray<MailboxQueueDeferral> {
  const byKey = new Map<string, MailboxQueueDeferral>();
  for (const entry of deferrals) {
    const requeuedWhileWorking = entry.requeuedWhileWorking === true;
    const rawAnchorId = requeuedWhileWorking ? entry.anchorMessageId?.trim() : null;
    const normalized: MailboxQueueDeferral = {
      threadKey: entry.threadKey,
      deferredAt: entry.deferredAt,
      runCompletedAt: entry.runCompletedAt ?? null,
      requeuedWhileWorking,
      anchorMessageId: rawAnchorId ? rawAnchorId.slice(0, 128) : null,
      anchorMessageSnippet: requeuedWhileWorking
        ? sanitizeMailboxAnchorSnippet(entry.anchorMessageSnippet)
        : null,
    };
    const existing = byKey.get(normalized.threadKey);
    if (existing === undefined || existing.deferredAt <= normalized.deferredAt) {
      byKey.set(normalized.threadKey, normalized);
    }
  }
  return [...byKey.values()]
    .sort((left, right) => left.deferredAt.localeCompare(right.deferredAt))
    .slice(-MAX_MAILBOX_QUEUE_DEFERRALS);
}
