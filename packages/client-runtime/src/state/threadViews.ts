import {
  DEFAULT_THREAD_VIEW,
  DEFAULT_THREAD_VIEW_ID,
  MAILBOX_REMINDER_SNIPPET_MAX_LENGTH,
  MAX_THREAD_VIEWS,
  THREAD_VIEW_NAME_MAX_LENGTH,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  sanitizeMailboxAnchorSnippet,
  type MailboxQueueDeferral,
  type ThreadView,
  type ThreadViewId,
} from "@t3tools/contracts";

import { mSource, msg, type M } from "gt-i18n";

import { scopeThreadRef, scopedThreadKey } from "../environment/scoped.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import { sortInboxThreadsByReturn, type InboxThreadInput } from "./threadInbox.ts";
import { hasUnseenRunFailure, threadWokeAt } from "./threadSettled.ts";
import {
  hasUnseenCompletion,
  resolveThreadListRowStatus,
  resolveThreadRequest,
  type ThreadListRowStatusInput,
} from "./threadStatus.ts";

export {
  DEFAULT_THREAD_VIEW,
  DEFAULT_THREAD_VIEW_ID,
  MAILBOX_REMINDER_SNIPPET_MAX_LENGTH,
  MAX_THREAD_VIEWS,
  THREAD_VIEW_NAME_MAX_LENGTH,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  sanitizeMailboxAnchorSnippet,
  type MailboxQueueDeferral,
  type ThreadView,
  type ThreadViewId,
};

export type MailQueueThread = Pick<
  EnvironmentThreadShell,
  | "environmentId"
  | "id"
  | "hasActionableProposedPlan"
  | "hasPendingApprovals"
  | "hasPendingUserInput"
  | "interactionMode"
  | "latestRun"
  | "pendingGuestMessageCount"
  | "pendingSubagentRequest"
  | "pendingUserInputAt"
  | "remoteWorking"
  | "runtime"
  | "settledOverride"
  | "snoozedAt"
  | "snoozedUntil"
  | "unsettledAt"
  | "updatedAt"
> & {
  readonly lastVisitedAt?: EnvironmentThreadShell["lastVisitedAt"] | undefined;
  readonly blockedOnThreadWait?: EnvironmentThreadShell["blockedOnThreadWait"] | undefined;
  readonly connectionPhase?: EnvironmentThreadShell["connectionPhase"] | undefined;
  readonly pendingBackgroundTasks?: EnvironmentThreadShell["pendingBackgroundTasks"] | undefined;
  readonly source?:
    | Pick<EnvironmentThreadShell["source"], "pendingRuntimeRequest" | "latestRunQuiet">
    | undefined;
};

export function resolveThreadViews(
  persistedViews: ReadonlyArray<ThreadView>,
): ReadonlyArray<ThreadView> {
  const normalized = normalizeThreadViews(persistedViews);
  const persistedDefault = normalized.find((view) => view.id === DEFAULT_THREAD_VIEW_ID);
  const defaultView: ThreadView = persistedDefault
    ? { ...DEFAULT_THREAD_VIEW, hiddenThreadKeys: persistedDefault.hiddenThreadKeys }
    : DEFAULT_THREAD_VIEW;
  const customViews = normalized.filter((view) => view.id !== DEFAULT_THREAD_VIEW_ID);
  return [defaultView, ...customViews];
}

export function resolveActiveThreadView(
  persistedViews: ReadonlyArray<ThreadView>,
  activeViewId: string | null | undefined,
): ThreadView {
  const views = resolveThreadViews(persistedViews);
  if (!activeViewId || activeViewId === DEFAULT_THREAD_VIEW_ID) {
    return views[0]!;
  }
  return views.find((view) => view.id === activeViewId) ?? views[0]!;
}

export function threadViewProjectKeysSet(view: ThreadView): ReadonlySet<string> | null {
  return view.projectKeys.length === 0 ? null : new Set(view.projectKeys);
}

export function threadViewHiddenKeysSet(view: ThreadView): ReadonlySet<string> {
  return new Set(view.hiddenThreadKeys);
}

export function isThreadHiddenInView(view: ThreadView, threadKey: string): boolean {
  return view.hiddenThreadKeys.includes(threadKey);
}

export function sanitizeThreadViewName(raw: string): string {
  return raw
    .replace(/\p{Cc}/gu, " ")
    .trim()
    .slice(0, THREAD_VIEW_NAME_MAX_LENGTH)
    .replace(/\p{Surrogate}$/u, "")
    .trim();
}

export function threadViewNameError(
  rawName: string,
  views: ReadonlyArray<ThreadView>,
  editingViewId?: string | null,
  resolve: M = mSource,
): string | null {
  const name = sanitizeThreadViewName(rawName);
  if (name.length === 0) {
    return resolve(msg("View name is required."));
  }
  const lowered = name.toLocaleLowerCase();
  const conflict = views.find(
    (view) => view.id !== editingViewId && view.name.trim().toLocaleLowerCase() === lowered,
  );
  if (conflict) {
    return resolve(msg`A view named "${{ name: conflict.name }}" already exists.`);
  }
  return null;
}

export function createThreadViewId(
  rawName: string,
  existingViews: ReadonlyArray<ThreadView>,
): ThreadViewId {
  const existing = new Set(existingViews.map((view) => view.id));
  existing.add(DEFAULT_THREAD_VIEW_ID);
  const slug = sanitizeThreadViewName(rawName)
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 32);
  const base = slug.length > 0 ? `view-${slug}` : "view";
  if (!existing.has(base)) return base;
  for (let suffix = 2; suffix < 10_000; suffix += 1) {
    const candidate = `${base}-${suffix}`;
    if (!existing.has(candidate)) return candidate;
  }
  return `${base}-${existing.size + 1}`;
}

export function upsertThreadView(
  persistedViews: ReadonlyArray<ThreadView>,
  nextView: ThreadView,
): ReadonlyArray<ThreadView> {
  const index = persistedViews.findIndex((view) => view.id === nextView.id);
  const updated =
    index === -1
      ? [...persistedViews, nextView]
      : persistedViews.map((view, idx) => (idx === index ? nextView : view));
  return normalizeThreadViews(updated);
}

export function deleteThreadView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
): ReadonlyArray<ThreadView> {
  if (viewId === DEFAULT_THREAD_VIEW_ID) return persistedViews;
  return normalizeThreadViews(persistedViews.filter((view) => view.id !== viewId));
}

export function setThreadHiddenInView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  threadKey: string,
  hidden: boolean,
): ReadonlyArray<ThreadView> {
  const current = resolveActiveThreadView(persistedViews, viewId);
  const alreadyHidden = current.hiddenThreadKeys.includes(threadKey);
  if (alreadyHidden === hidden) return persistedViews;
  const hiddenThreadKeys = hidden
    ? [...current.hiddenThreadKeys, threadKey]
    : current.hiddenThreadKeys.filter((key) => key !== threadKey);
  return upsertThreadView(persistedViews, {
    ...current,
    hiddenThreadKeys,
  });
}

export function resolveEffectiveWorkingVisibility(
  view: ThreadView,
  globalWorkingShelfEnabled: boolean,
): "shelf" | "inline" | "hidden" {
  if (view.mode === "mailbox") {
    return view.workingVisibility === "hidden" ? "hidden" : "shelf";
  }
  if (view.workingVisibility === "inherit") {
    return globalWorkingShelfEnabled ? "shelf" : "inline";
  }
  return view.workingVisibility;
}

function hasUnseenSnoozeWake(
  thread: Pick<
    MailQueueThread,
    | "hasPendingApprovals"
    | "hasPendingUserInput"
    | "lastVisitedAt"
    | "pendingGuestMessageCount"
    | "pendingSubagentRequest"
    | "pendingUserInputAt"
    | "settledOverride"
    | "snoozedAt"
    | "snoozedUntil"
    | "unsettledAt"
  >,
  options: { readonly now: string },
): boolean {
  if (thread.lastVisitedAt === undefined || thread.settledOverride === "settled") return false;
  const wokeAt = threadWokeAt(thread, options);
  if (wokeAt === null) return false;
  const wokeAtMs = Date.parse(wokeAt);
  if (Number.isNaN(wokeAtMs)) return false;
  const lastVisitedAtMs = Date.parse(thread.lastVisitedAt ?? "");
  return Number.isNaN(lastVisitedAtMs) || lastVisitedAtMs < wokeAtMs;
}

export interface DeferMailboxThreadOptions {
  readonly requeuedWhileWorking?: boolean | undefined;
  readonly anchorMessageId?: string | null | undefined;
  readonly anchorMessageText?: string | null | undefined;
}

export function isMailboxWorkingRequeueActive(deferral: MailboxQueueDeferral | undefined): boolean {
  return deferral?.requeuedWhileWorking === true;
}

export function findMailboxWorkingRequeueReminder(
  deferrals: ReadonlyArray<MailboxQueueDeferral> | undefined,
  threadKey: string,
): MailboxQueueDeferral | null {
  if (!deferrals || deferrals.length === 0) return null;
  const entry = deferrals.find((candidate) => candidate.threadKey === threadKey);
  return entry?.requeuedWhileWorking === true ? entry : null;
}

/**
 * Whether a non-working, non-snoozed, non-settled, non-hidden thread belongs in the unread /
 * waiting-for-user mail queue of a mailbox view.
 *
 * A thread explicitly requeued while working (`deferral.requeuedWhileWorking`) always belongs
 * in the mail queue until the user sends a new message or explicitly marks it read.
 */
export function isThreadInMailQueue(
  thread: MailQueueThread,
  options: {
    readonly now: string;
    readonly deferral?: MailboxQueueDeferral | undefined;
  },
): boolean {
  if (isMailboxWorkingRequeueActive(options.deferral)) return true;
  const statusInput: ThreadListRowStatusInput = {
    ...thread,
    blockedOnThreadWait: thread.blockedOnThreadWait ?? false,
    connectionPhase: thread.connectionPhase ?? "connected",
  };
  if (resolveThreadRequest(statusInput) !== null) return true;
  if (thread.interactionMode === "plan" && thread.hasActionableProposedPlan) return true;
  if (hasUnseenCompletion(statusInput)) return true;
  if (hasUnseenRunFailure(thread)) return true;
  if (hasUnseenSnoozeWake(thread, options)) return true;
  const rowStatus = resolveThreadListRowStatus(statusInput);
  return rowStatus === "failed" || rowStatus === "limited";
}

/**
 * A deferral remains active until a newer completion, attention request, or snooze wake occurs
 * after the thread was deferred. A working-requeue deferral (`requeuedWhileWorking: true`) stays
 * active across the in-flight run's completion until cleared on send or explicit mark-read.
 */
export function isMailboxDeferralActive(
  thread: Pick<
    MailQueueThread,
    | "hasPendingApprovals"
    | "hasPendingUserInput"
    | "latestRun"
    | "pendingGuestMessageCount"
    | "pendingSubagentRequest"
    | "pendingUserInputAt"
    | "snoozedAt"
    | "snoozedUntil"
    | "unsettledAt"
    | "settledOverride"
  >,
  deferral: MailboxQueueDeferral | undefined,
  options: { readonly now: string },
): boolean {
  if (!deferral) return false;
  if (deferral.requeuedWhileWorking === true) return true;
  const deferredAtMs = Date.parse(deferral.deferredAt);
  if (Number.isNaN(deferredAtMs)) return false;

  const completedAt = thread.latestRun?.completedAt ?? null;
  if (completedAt !== null && completedAt !== deferral.runCompletedAt) {
    const completedAtMs = Date.parse(completedAt);
    if (!Number.isNaN(completedAtMs) && completedAtMs > deferredAtMs) {
      return false;
    }
  }

  if (thread.pendingUserInputAt) {
    const pendingAtMs = Date.parse(thread.pendingUserInputAt);
    if (!Number.isNaN(pendingAtMs) && pendingAtMs > deferredAtMs) {
      return false;
    }
  }

  const wokeAt = threadWokeAt(thread, options);
  if (wokeAt !== null) {
    const wokeAtMs = Date.parse(wokeAt);
    if (!Number.isNaN(wokeAtMs) && wokeAtMs > deferredAtMs) {
      return false;
    }
  }

  return true;
}

export function deferMailboxThread(
  deferrals: ReadonlyArray<MailboxQueueDeferral>,
  thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
  deferredAt: string,
  options?: DeferMailboxThreadOptions,
): ReadonlyArray<MailboxQueueDeferral> {
  const threadKey = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
  const requeuedWhileWorking = options?.requeuedWhileWorking === true;
  const rawAnchorId = requeuedWhileWorking ? options?.anchorMessageId?.trim() : null;
  const next: MailboxQueueDeferral = {
    threadKey,
    deferredAt,
    runCompletedAt: thread.latestRun?.completedAt ?? null,
    requeuedWhileWorking,
    anchorMessageId: rawAnchorId ? rawAnchorId.slice(0, 128) : null,
    anchorMessageSnippet: requeuedWhileWorking
      ? sanitizeMailboxAnchorSnippet(options?.anchorMessageText, 160)
      : null,
  };
  return normalizeMailboxQueueDeferrals([
    ...deferrals.filter((entry) => entry.threadKey !== threadKey),
    next,
  ]);
}

export function clearMailboxDeferral(
  deferrals: ReadonlyArray<MailboxQueueDeferral>,
  threadKey: string,
): ReadonlyArray<MailboxQueueDeferral> {
  const next = deferrals.filter((entry) => entry.threadKey !== threadKey);
  return next.length === deferrals.length ? deferrals : next;
}

/**
 * Orders mailbox queue threads: non-deferred unread/attention threads first (by inbox return order),
 * followed by globally deferred threads in ascending deferral order (most recently deferred at the
 * very back of the queue).
 */
export function sortMailboxQueueThreads<
  T extends InboxThreadInput &
    Pick<
      MailQueueThread,
      | "environmentId"
      | "id"
      | "hasPendingApprovals"
      | "hasPendingUserInput"
      | "latestRun"
      | "pendingGuestMessageCount"
      | "pendingSubagentRequest"
      | "pendingUserInputAt"
      | "snoozedAt"
      | "snoozedUntil"
      | "unsettledAt"
      | "settledOverride"
    >,
>(
  threads: readonly T[],
  deferrals: ReadonlyArray<MailboxQueueDeferral> | undefined,
  inboxReturnAt: ((thread: T) => number | undefined) | undefined,
  options: {
    readonly now: string;
    readonly context?: readonly T[] | undefined;
  },
): T[] {
  if (threads.length < 2) return [...threads];
  const deferralByKey =
    deferrals && deferrals.length > 0
      ? new Map(deferrals.map((entry) => [entry.threadKey, entry]))
      : null;
  if (!deferralByKey) {
    return sortInboxThreadsByReturn(threads, inboxReturnAt, options.context);
  }
  const fresh: T[] = [];
  const deferred: Array<{ readonly thread: T; readonly deferredAtMs: number }> = [];
  for (const thread of threads) {
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    const entry = deferralByKey.get(key);
    if (entry && isMailboxDeferralActive(thread, entry, { now: options.now })) {
      deferred.push({ thread, deferredAtMs: Date.parse(entry.deferredAt) || 0 });
    } else {
      fresh.push(thread);
    }
  }
  const sortedFresh = sortInboxThreadsByReturn(fresh, inboxReturnAt, options.context);
  deferred.sort((left, right) => left.deferredAtMs - right.deferredAtMs);
  return [...sortedFresh, ...deferred.map((entry) => entry.thread)];
}

/**
 * Resolves the next thread in a mailbox queue relative to the currently open thread.
 * Picks the item immediately after `currentThreadKey`, wrapping around to the first remaining item
 * when at the end, or `null` when no other mail-queue threads remain.
 */
export function resolveNextMailboxThread<
  T extends Pick<EnvironmentThreadShell, "environmentId" | "id">,
>(queueThreads: ReadonlyArray<T>, currentThreadKey: string | null): T | null {
  if (queueThreads.length === 0) return null;
  if (currentThreadKey === null) return queueThreads[0] ?? null;
  const currentIndex = queueThreads.findIndex(
    (thread) =>
      scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)) === currentThreadKey,
  );
  if (currentIndex === -1) return queueThreads[0] ?? null;
  if (queueThreads.length === 1) return null;
  return queueThreads[currentIndex + 1] ?? queueThreads[0] ?? null;
}
