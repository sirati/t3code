import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { TrimmedNonEmptyString } from "./baseSchemas.ts";
import { ProjectIconOverride } from "./project.ts";
import { ThreadGroup } from "./threadGroup.ts";

export const DEFAULT_THREAD_VIEW_ID = "default";
export const THREAD_VIEW_ID_MAX_LENGTH = 64;
export const THREAD_VIEW_NAME_MAX_LENGTH = 64;
export const MAX_THREAD_VIEWS = 32;
export const MAX_THREAD_VIEW_PROJECT_KEYS = 200;
export const MAX_THREAD_VIEW_HIDDEN_THREAD_KEYS = 500;
export const MAX_THREAD_VIEW_PINNED_THREAD_KEYS = 500;
export const MAX_THREAD_VIEW_UNPINNED_THREAD_KEYS = 500;
export const MAX_THREAD_VIEW_THREAD_GROUPS = 500;
export const MAX_THREAD_VIEW_UNGROUPED_THREAD_KEYS = 500;
export const MAX_THREAD_VIEW_MAILBOX_SNOOZES = 500;
export const MAILBOX_VIEW_SNOOZE_DURATION_MS = 4 * 60 * 60 * 1000;
export const MAX_MAILBOX_QUEUE_DEFERRALS = 500;
export const MAILBOX_REMINDER_SNIPPET_MAX_LENGTH = 240;

/** Monotonic ISO revision timestamp for cross-environment synced collection settings. */
export const SyncedSettingUpdatedAt = TrimmedNonEmptyString.check(Schema.isMaxLength(64));
export type SyncedSettingUpdatedAt = typeof SyncedSettingUpdatedAt.Type;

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

/** Per-view pin scope: separate, inherit (with sticky unpins), same_as_default, or disabled. */
export const ThreadViewPinMode = Schema.Literals([
  "separate",
  "inherit",
  "same_as_default",
  "disabled",
]);
export type ThreadViewPinMode = typeof ThreadViewPinMode.Type;

/** Per-view group scope: separate, inherit (with sticky ungroups), same_as_default, or disabled. */
export const ThreadViewGroupMode = Schema.Literals([
  "separate",
  "inherit",
  "same_as_default",
  "disabled",
]);
export type ThreadViewGroupMode = typeof ThreadViewGroupMode.Type;

const ScopedKeyEntry = TrimmedNonEmptyString.check(Schema.isMaxLength(256));

export const ThreadViewGroupAssignment = Schema.Struct({
  /** Canonical `${environmentId}:${threadId}` key. */
  threadKey: ScopedKeyEntry,
  group: ThreadGroup,
});
export type ThreadViewGroupAssignment = typeof ThreadViewGroupAssignment.Type;

export const ThreadViewMailboxSnooze = Schema.Struct({
  /** Canonical `${environmentId}:${threadId}` key. */
  threadKey: ScopedKeyEntry,
  /** ISO timestamp when the thread was snoozed inside this mailbox view. */
  snoozedAt: TrimmedNonEmptyString.check(Schema.isMaxLength(64)),
  /** ISO timestamp when this temporary mailbox snooze expires (default 4 hours). */
  snoozedUntil: TrimmedNonEmptyString.check(Schema.isMaxLength(64)),
  /** The thread's `latestRun.completedAt` at snooze time, if any. */
  runCompletedAt: Schema.NullOr(TrimmedNonEmptyString.check(Schema.isMaxLength(64))).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
});
export type ThreadViewMailboxSnooze = typeof ThreadViewMailboxSnooze.Type;

export const ThreadView = Schema.Struct({
  id: ThreadViewId,
  name: ThreadViewName,
  icon: Schema.optional(ProjectIconOverride),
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
  pinMode: ThreadViewPinMode.pipe(Schema.withDecodingDefault(Effect.succeed("separate" as const))),
  /** Ordered canonical `${environmentId}:${threadId}` keys pinned in this view (`separate` / `inherit`). */
  pinnedThreadKeys: Schema.Array(ScopedKeyEntry)
    .check(Schema.isMaxLength(MAX_THREAD_VIEW_PINNED_THREAD_KEYS))
    .pipe(Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<string>))),
  /** Canonical `${environmentId}:${threadId}` keys explicitly unpinned in this view (`inherit`). */
  unpinnedThreadKeys: Schema.Array(ScopedKeyEntry)
    .check(Schema.isMaxLength(MAX_THREAD_VIEW_UNPINNED_THREAD_KEYS))
    .pipe(Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<string>))),
  groupMode: ThreadViewGroupMode.pipe(
    Schema.withDecodingDefault(Effect.succeed("separate" as const)),
  ),
  /** Per-view thread group assignments (`separate` / `inherit`). */
  threadGroups: Schema.Array(ThreadViewGroupAssignment)
    .check(Schema.isMaxLength(MAX_THREAD_VIEW_THREAD_GROUPS))
    .pipe(
      Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<ThreadViewGroupAssignment>)),
    ),
  /** Canonical `${environmentId}:${threadId}` keys explicitly ungrouped in this view (`inherit`). */
  ungroupedThreadKeys: Schema.Array(ScopedKeyEntry)
    .check(Schema.isMaxLength(MAX_THREAD_VIEW_UNGROUPED_THREAD_KEYS))
    .pipe(Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<string>))),
  /** Per-view temporary mailbox snoozes (held out while other unread items remain; auto-return when queue empties or at `snoozedUntil`). */
  mailboxSnoozes: Schema.Array(ThreadViewMailboxSnooze)
    .check(Schema.isMaxLength(MAX_THREAD_VIEW_MAILBOX_SNOOZES))
    .pipe(Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<ThreadViewMailboxSnooze>))),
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
  pinMode: "same_as_default",
  pinnedThreadKeys: [],
  unpinnedThreadKeys: [],
  groupMode: "same_as_default",
  threadGroups: [],
  ungroupedThreadKeys: [],
  mailboxSnoozes: [],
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

function dedupeThreadGroupAssignments(
  entries: ReadonlyArray<ThreadViewGroupAssignment>,
  max: number,
): ReadonlyArray<ThreadViewGroupAssignment> {
  const byKey = new Map<string, ThreadViewGroupAssignment>();
  for (const entry of entries) {
    // Later entry wins when duplicated, updating insertion order cleanly.
    if (byKey.has(entry.threadKey)) {
      byKey.delete(entry.threadKey);
    }
    byKey.set(entry.threadKey, entry);
  }
  const values = [...byKey.values()];
  return values.length > max ? values.slice(-max) : values;
}

function dedupeThreadViewMailboxSnoozes(
  entries: ReadonlyArray<ThreadViewMailboxSnooze>,
  max: number,
): ReadonlyArray<ThreadViewMailboxSnooze> {
  const byKey = new Map<string, ThreadViewMailboxSnooze>();
  for (const entry of entries) {
    const existing = byKey.get(entry.threadKey);
    if (!existing || Date.parse(entry.snoozedAt) >= Date.parse(existing.snoozedAt)) {
      byKey.set(entry.threadKey, entry);
    }
  }
  const values = [...byKey.values()];
  return values.length > max ? values.slice(-max) : values;
}

/**
 * Normalizes persisted thread views: deduplicates ids/keys, keeps the Default view vanilla except
 * for optional `hiddenThreadKeys` (omitting the default entry when it has no hidden threads), and
 * enforces list bounds and mutual consistency between overrides and sticky exclusions.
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
    const pinnedThreadKeys = dedupeStrings(
      view.pinnedThreadKeys,
      MAX_THREAD_VIEW_PINNED_THREAD_KEYS,
    );
    const pinnedSet = new Set(pinnedThreadKeys);
    const unpinnedThreadKeys = dedupeStrings(
      view.unpinnedThreadKeys.filter((key) => !pinnedSet.has(key)),
      MAX_THREAD_VIEW_UNPINNED_THREAD_KEYS,
    );
    const threadGroups = dedupeThreadGroupAssignments(
      view.threadGroups,
      MAX_THREAD_VIEW_THREAD_GROUPS,
    );
    const groupedSet = new Set(threadGroups.map((entry) => entry.threadKey));
    const ungroupedThreadKeys = dedupeStrings(
      view.ungroupedThreadKeys.filter((key) => !groupedSet.has(key)),
      MAX_THREAD_VIEW_UNGROUPED_THREAD_KEYS,
    );
    const mailboxSnoozes = dedupeThreadViewMailboxSnoozes(
      view.mailboxSnoozes,
      MAX_THREAD_VIEW_MAILBOX_SNOOZES,
    );
    out.push({
      ...view,
      projectKeys: dedupeStrings(view.projectKeys, MAX_THREAD_VIEW_PROJECT_KEYS),
      hiddenThreadKeys,
      pinnedThreadKeys,
      unpinnedThreadKeys,
      threadGroups,
      ungroupedThreadKeys,
      mailboxSnoozes,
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
