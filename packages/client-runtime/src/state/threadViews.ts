import {
  DEFAULT_THREAD_VIEW,
  DEFAULT_THREAD_VIEW_ID,
  EnvironmentId,
  isListedThreadLineage,
  isThreadUrgentInMailbox,
  MAILBOX_REMINDER_SNIPPET_MAX_LENGTH,
  MAILBOX_VIEW_SNOOZE_DURATION_MS,
  MAX_THREAD_VIEWS,
  prioritizeUrgentMailboxThreads,
  ProjectId,
  THREAD_VIEW_NAME_MAX_LENGTH,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  sameThreadGroup,
  sanitizeMailboxAnchorSnippet,
  type MailboxQueueDeferral,
  type MessageId,
  type ThreadGroup,
  type ThreadView,
  type ThreadViewGroupAssignment,
  type ThreadViewGroupMode,
  type ThreadViewId,
  type ThreadViewMailboxSnooze,
  type ThreadViewPinMode,
  type UrgentThreadMap,
} from "@t3tools/contracts";

import * as DateTime from "effect/DateTime";
import { mSource, msg, type M } from "gt-i18n";

import { scopeThreadRef, scopedThreadKey } from "../environment/scoped.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import { subjectEnvironmentIdsFromThreadKeys } from "./optimisticSyncedSettings.ts";
import type { InboxThreadInput } from "./threadInbox.ts";
import { hasUnseenRunFailure, threadWokeAt } from "./threadSettled.ts";
import { toSortableTimestamp } from "./threadSort.ts";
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
  MAILBOX_VIEW_SNOOZE_DURATION_MS,
  MAX_THREAD_VIEWS,
  THREAD_VIEW_NAME_MAX_LENGTH,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  sanitizeMailboxAnchorSnippet,
  type MailboxQueueDeferral,
  type ThreadView,
  type ThreadViewGroupAssignment,
  type ThreadViewGroupMode,
  type ThreadViewId,
  type ThreadViewMailboxSnooze,
  type ThreadViewPinMode,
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
  readonly hasPendingSecret?: EnvironmentThreadShell["hasPendingSecret"] | undefined;
  readonly pendingSecretAt?: EnvironmentThreadShell["pendingSecretAt"] | undefined;
  readonly lastVisitedAt?: EnvironmentThreadShell["lastVisitedAt"] | undefined;
  readonly archivedAt?: EnvironmentThreadShell["archivedAt"] | undefined;
  readonly settledAt?: EnvironmentThreadShell["settledAt"] | undefined;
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

export interface ThreadViewHideEntry {
  readonly id: string;
  readonly name: string;
  /** True when every target thread is currently hidden in this view. */
  readonly hidden: boolean;
}

/**
 * Builds view entries for a single- or multi-thread "Hide in view" menu.
 * Returns an empty array when only one view exists (single-view callers show a direct action).
 */
export function buildThreadViewHideEntries(input: {
  readonly views: ReadonlyArray<ThreadView>;
  readonly threadKeys: ReadonlyArray<string>;
}): ReadonlyArray<ThreadViewHideEntry> {
  if (input.views.length <= 1 || input.threadKeys.length === 0) return [];
  return input.views.map((view) => ({
    id: view.id,
    name: view.name,
    hidden: input.threadKeys.every((key) => isThreadHiddenInView(view, key)),
  }));
}

/**
 * Plans the bulk hide/unhide mutation when toggling a view in "Hide in view".
 * If every target thread is already hidden in `view`, unhides all of them; otherwise hides the rest.
 */
export function planBulkThreadViewHideToggle(input: {
  readonly view: ThreadView;
  readonly threadKeys: ReadonlyArray<string>;
}): { readonly hidden: boolean; readonly targetKeys: ReadonlyArray<string> } {
  if (input.threadKeys.length === 0) return { hidden: true, targetKeys: [] };
  const allHidden = input.threadKeys.every((key) => isThreadHiddenInView(input.view, key));
  if (allHidden) {
    return { hidden: false, targetKeys: input.threadKeys };
  }
  return {
    hidden: true,
    targetKeys: input.threadKeys.filter((key) => !isThreadHiddenInView(input.view, key)),
  };
}

export function resolveEffectivePinMode(view: ThreadView): ThreadViewPinMode {
  return view.id === DEFAULT_THREAD_VIEW_ID ? "same_as_default" : view.pinMode;
}

export function isViewPinningEnabled(view: ThreadView): boolean {
  return resolveEffectivePinMode(view) !== "disabled";
}

export function usesDefaultViewPins(view: ThreadView): boolean {
  return resolveEffectivePinMode(view) === "same_as_default";
}

/** Returns null for default pins, empty set when disabled, or the view's `pinnedThreadKeys`. */
export function threadViewPinnedKeysSet(view: ThreadView): ReadonlySet<string> | null {
  const mode = resolveEffectivePinMode(view);
  if (mode === "same_as_default") return null;
  if (mode === "disabled") return EMPTY_STRING_SET;
  return new Set(view.pinnedThreadKeys);
}

export function threadViewUnpinnedKeysSet(view: ThreadView): ReadonlySet<string> {
  return resolveEffectivePinMode(view) === "inherit" && view.unpinnedThreadKeys.length > 0
    ? new Set(view.unpinnedThreadKeys)
    : EMPTY_STRING_SET;
}

export interface ThreadListPinConfig {
  readonly pinMode?: ThreadViewPinMode | undefined;
  readonly pinnedThreadKeys?: ReadonlySet<string> | null | undefined;
  readonly unpinnedThreadKeys?: ReadonlySet<string> | undefined;
  readonly pinnedThreadOrder?: ReadonlyArray<string> | undefined;
}

export function resolvePartitionPinMode(config: ThreadListPinConfig): ThreadViewPinMode {
  if (config.pinMode !== undefined) return config.pinMode;
  return config.pinnedThreadKeys != null ? "separate" : "same_as_default";
}

export function isThreadPinnedWithConfig(
  threadPinnedAt: string | null | undefined,
  threadKey: string,
  config: ThreadListPinConfig,
): boolean {
  const mode = resolvePartitionPinMode(config);
  switch (mode) {
    case "disabled":
      return false;
    case "same_as_default":
      return threadPinnedAt != null;
    case "separate":
      return config.pinnedThreadKeys?.has(threadKey) === true;
    case "inherit":
      return (
        config.unpinnedThreadKeys?.has(threadKey) !== true &&
        (config.pinnedThreadKeys?.has(threadKey) === true || threadPinnedAt != null)
      );
  }
}

export function isThreadPinnedInView(
  view: ThreadView,
  threadKey: string,
  threadPinnedAt: string | null | undefined,
): boolean {
  const mode = resolveEffectivePinMode(view);
  switch (mode) {
    case "disabled":
      return false;
    case "same_as_default":
      return threadPinnedAt != null;
    case "separate":
      return view.pinnedThreadKeys.includes(threadKey);
    case "inherit":
      if (view.unpinnedThreadKeys.includes(threadKey)) return false;
      if (view.pinnedThreadKeys.includes(threadKey)) return true;
      return threadPinnedAt != null;
  }
}

export function orderThreadsByPreferredKeys<
  T extends Pick<EnvironmentThreadShell, "environmentId" | "id">,
>(threads: readonly T[], orderedKeys: ReadonlyArray<string> | undefined): readonly T[] {
  if (!orderedKeys || orderedKeys.length === 0 || threads.length < 2) return threads;
  const byKey = new Map<string, T>();
  for (const thread of threads) {
    byKey.set(scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)), thread);
  }
  const ordered: T[] = [];
  const emitted = new Set<string>();
  for (const key of orderedKeys) {
    if (emitted.has(key)) continue;
    const thread = byKey.get(key);
    if (!thread) continue;
    emitted.add(key);
    ordered.push(thread);
  }
  if (ordered.length === 0) return threads;
  for (const thread of threads) {
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    if (!emitted.has(key)) {
      ordered.push(thread);
    }
  }
  return ordered;
}

export function resolveEffectiveGroupMode(view: ThreadView): ThreadViewGroupMode {
  return view.id === DEFAULT_THREAD_VIEW_ID ? "same_as_default" : view.groupMode;
}

export function isViewGroupingEnabled(view: ThreadView): boolean {
  return resolveEffectiveGroupMode(view) !== "disabled";
}

export function usesDefaultViewGroups(view: ThreadView): boolean {
  return resolveEffectiveGroupMode(view) === "same_as_default";
}

export interface ThreadViewGroupLookup {
  readonly mode: ThreadViewGroupMode;
  readonly groupByThreadKey: ReadonlyMap<string, ThreadGroup>;
  readonly ungroupedKeys: ReadonlySet<string>;
}

const EMPTY_STRING_SET: ReadonlySet<string> = new Set();
const EMPTY_GROUP_MAP: ReadonlyMap<string, ThreadGroup> = new Map();

export function createThreadViewGroupLookup(input: {
  readonly groupMode: ThreadViewGroupMode;
  readonly threadGroups?: ReadonlyArray<ThreadViewGroupAssignment> | undefined;
  readonly ungroupedThreadKeys?: ReadonlyArray<string> | ReadonlySet<string> | undefined;
}): ThreadViewGroupLookup {
  const mode = input.groupMode;
  if (mode === "disabled" || mode === "same_as_default") {
    return { mode, groupByThreadKey: EMPTY_GROUP_MAP, ungroupedKeys: EMPTY_STRING_SET };
  }
  const groupByThreadKey =
    input.threadGroups && input.threadGroups.length > 0
      ? new Map(input.threadGroups.map((entry) => [entry.threadKey, entry.group] as const))
      : EMPTY_GROUP_MAP;
  const ungroupedKeys: ReadonlySet<string> =
    mode === "inherit" && input.ungroupedThreadKeys
      ? "has" in input.ungroupedThreadKeys
        ? input.ungroupedThreadKeys
        : input.ungroupedThreadKeys.length > 0
          ? new Set(input.ungroupedThreadKeys)
          : EMPTY_STRING_SET
      : EMPTY_STRING_SET;
  return { mode, groupByThreadKey, ungroupedKeys };
}

function resolveThreadGroupWithLookup(
  lookup: ThreadViewGroupLookup,
  threadKey: string,
  defaultGroup: ThreadGroup | null | undefined,
): ThreadGroup | null {
  switch (lookup.mode) {
    case "disabled":
      return null;
    case "same_as_default":
      return defaultGroup ?? null;
    case "separate":
      return lookup.groupByThreadKey.get(threadKey) ?? null;
    case "inherit":
      if (lookup.ungroupedKeys.has(threadKey)) return null;
      return lookup.groupByThreadKey.get(threadKey) ?? defaultGroup ?? null;
  }
}

export function resolveThreadGroupInView(
  view: ThreadView,
  threadKey: string,
  defaultGroup: ThreadGroup | null | undefined,
  lookup?: ThreadViewGroupLookup,
): ThreadGroup | null {
  const effectiveLookup =
    lookup ??
    createThreadViewGroupLookup({
      groupMode: resolveEffectiveGroupMode(view),
      threadGroups: view.threadGroups,
      ungroupedThreadKeys: view.ungroupedThreadKeys,
    });
  return resolveThreadGroupWithLookup(effectiveLookup, threadKey, defaultGroup);
}

const projectedGroupThreadCache = new WeakMap<object, Map<string, unknown>>();

function groupCacheKey(group: ThreadGroup | null): string {
  if (group === null) return "__null__";
  const icon = group.icon;
  const iconPart =
    icon === undefined
      ? ""
      : icon.kind === "emoji"
        ? `emoji:${icon.emoji}`
        : `${icon.kind}:${icon.kind === "lucide" ? icon.name : icon.text}:${icon.color}`;
  return `${group.id}\u0000${group.name}\u0000${iconPart}`;
}

export function projectThreadsWithGroupLookup<
  T extends Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">,
>(threads: readonly T[], lookup: ThreadViewGroupLookup): readonly T[] {
  if (lookup.mode === "same_as_default" || threads.length === 0) return threads;
  let changed = false;
  const out = new Array<T>(threads.length);
  for (let index = 0; index < threads.length; index += 1) {
    const thread = threads[index]!;
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    const nextGroup = resolveThreadGroupWithLookup(lookup, key, thread.group);
    if (
      sameThreadGroup(thread.group, nextGroup) &&
      (thread.group ?? null) === (nextGroup ?? null)
    ) {
      out[index] = thread;
      continue;
    }
    changed = true;
    const cacheKey = groupCacheKey(nextGroup);
    let perThread = projectedGroupThreadCache.get(thread);
    const cached = perThread?.get(cacheKey) as T | undefined;
    if (cached !== undefined) {
      out[index] = cached;
      continue;
    }
    const projected = { ...thread, group: nextGroup };
    if (perThread === undefined) {
      perThread = new Map();
      projectedGroupThreadCache.set(thread, perThread);
    } else if (perThread.size >= 8) {
      perThread.clear();
    }
    perThread.set(cacheKey, projected);
    out[index] = projected;
  }
  return changed ? out : threads;
}

export function projectThreadsForViewGroups<
  T extends Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">,
>(threads: readonly T[], view: ThreadView): readonly T[] {
  const mode = resolveEffectiveGroupMode(view);
  if (mode === "same_as_default") return threads;
  return projectThreadsWithGroupLookup(
    threads,
    createThreadViewGroupLookup({
      groupMode: mode,
      threadGroups: view.threadGroups,
      ungroupedThreadKeys: view.ungroupedThreadKeys,
    }),
  );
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

export function setThreadsHiddenInView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  threadKeys: ReadonlyArray<string>,
  hidden: boolean,
): ReadonlyArray<ThreadView> {
  if (threadKeys.length === 0) return persistedViews;
  const current = resolveActiveThreadView(persistedViews, viewId);
  const uniqueKeys = [...new Set(threadKeys)];
  const targetSet = new Set(uniqueKeys);
  const hiddenThreadKeys = hidden
    ? [
        ...current.hiddenThreadKeys,
        ...uniqueKeys.filter((key) => !current.hiddenThreadKeys.includes(key)),
      ]
    : current.hiddenThreadKeys.filter((key) => !targetSet.has(key));
  if (hiddenThreadKeys.length === current.hiddenThreadKeys.length) return persistedViews;
  return upsertThreadView(persistedViews, {
    ...current,
    hiddenThreadKeys,
  });
}

export function setThreadHiddenInView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  threadKey: string,
  hidden: boolean,
): ReadonlyArray<ThreadView> {
  return setThreadsHiddenInView(persistedViews, viewId, [threadKey], hidden);
}

export function setThreadsPinnedInView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  threadKeys: ReadonlyArray<string>,
  pinned: boolean,
): ReadonlyArray<ThreadView> {
  if (threadKeys.length === 0) return persistedViews;
  const current = resolveActiveThreadView(persistedViews, viewId);
  const mode = resolveEffectivePinMode(current);
  if (mode !== "separate" && mode !== "inherit") return persistedViews;
  const uniqueKeys = [...new Set(threadKeys)];
  const targetSet = new Set(uniqueKeys);
  if (pinned) {
    const newlyPinned = uniqueKeys.filter((key) => !current.pinnedThreadKeys.includes(key));
    const nextPinned =
      newlyPinned.length === 0
        ? current.pinnedThreadKeys
        : [...newlyPinned, ...current.pinnedThreadKeys];
    const nextUnpinned = current.unpinnedThreadKeys.filter((key) => !targetSet.has(key));
    if (newlyPinned.length === 0 && nextUnpinned.length === current.unpinnedThreadKeys.length) {
      return persistedViews;
    }
    return upsertThreadView(persistedViews, {
      ...current,
      pinnedThreadKeys: nextPinned,
      unpinnedThreadKeys: nextUnpinned,
    });
  }
  const nextPinned = current.pinnedThreadKeys.filter((key) => !targetSet.has(key));
  const nextUnpinned =
    mode === "inherit"
      ? [
          ...current.unpinnedThreadKeys,
          ...uniqueKeys.filter((key) => !current.unpinnedThreadKeys.includes(key)),
        ]
      : current.unpinnedThreadKeys;
  if (
    nextPinned.length === current.pinnedThreadKeys.length &&
    nextUnpinned.length === current.unpinnedThreadKeys.length
  ) {
    return persistedViews;
  }
  return upsertThreadView(persistedViews, {
    ...current,
    pinnedThreadKeys: nextPinned,
    unpinnedThreadKeys: nextUnpinned,
  });
}

export function setThreadPinnedInView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  threadKey: string,
  pinned: boolean,
): ReadonlyArray<ThreadView> {
  return setThreadsPinnedInView(persistedViews, viewId, [threadKey], pinned);
}

export function reorderPinnedThreadsInView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  orderedPinnedKeys: ReadonlyArray<string>,
): ReadonlyArray<ThreadView> {
  const current = resolveActiveThreadView(persistedViews, viewId);
  const mode = resolveEffectivePinMode(current);
  if (mode !== "separate" && mode !== "inherit") return persistedViews;
  const dedupedOrder = [...new Set(orderedPinnedKeys)];
  const orderedSet = new Set(dedupedOrder);
  const remaining = current.pinnedThreadKeys.filter((key) => !orderedSet.has(key));
  const nextPinned = [...dedupedOrder, ...remaining];
  const nextUnpinned = current.unpinnedThreadKeys.filter((key) => !orderedSet.has(key));
  const orderUnchanged =
    nextPinned.length === current.pinnedThreadKeys.length &&
    nextPinned.every((key, index) => key === current.pinnedThreadKeys[index]);
  if (orderUnchanged && nextUnpinned.length === current.unpinnedThreadKeys.length) {
    return persistedViews;
  }
  return upsertThreadView(persistedViews, {
    ...current,
    pinnedThreadKeys: nextPinned,
    unpinnedThreadKeys: nextUnpinned,
  });
}

export interface ThreadViewGroupChange {
  readonly threadKey: string;
  readonly group: ThreadGroup | null;
}

export function setThreadGroupsInView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  changes: ReadonlyArray<ThreadViewGroupChange>,
): ReadonlyArray<ThreadView> {
  if (changes.length === 0) return persistedViews;
  const current = resolveActiveThreadView(persistedViews, viewId);
  const mode = resolveEffectiveGroupMode(current);
  if (mode !== "separate" && mode !== "inherit") return persistedViews;
  const groupMap = new Map(
    current.threadGroups.map((entry) => [entry.threadKey, entry.group] as const),
  );
  const ungrouped = new Set(current.ungroupedThreadKeys);
  let changed = false;
  for (const { threadKey, group } of changes) {
    if (group === null) {
      if (groupMap.delete(threadKey)) changed = true;
      if (mode === "inherit" && !ungrouped.has(threadKey)) {
        ungrouped.add(threadKey);
        changed = true;
      }
    } else {
      const existing = groupMap.get(threadKey);
      if (existing === undefined || !sameThreadGroup(existing, group)) {
        groupMap.set(threadKey, group);
        changed = true;
      }
      if (ungrouped.delete(threadKey)) changed = true;
    }
  }
  if (!changed) return persistedViews;
  return upsertThreadView(persistedViews, {
    ...current,
    threadGroups: [...groupMap.entries()].map(([threadKey, group]) => ({ threadKey, group })),
    ungroupedThreadKeys: [...ungrouped],
  });
}

export function editThreadGroupInView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  groupId: string,
  nextGroup: ThreadGroup | null,
  loadedThreads: ReadonlyArray<Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">>,
): ReadonlyArray<ThreadView> {
  const current = resolveActiveThreadView(persistedViews, viewId);
  const mode = resolveEffectiveGroupMode(current);
  if (mode !== "separate" && mode !== "inherit") return persistedViews;
  const targetKeys = new Set<string>();
  for (const entry of current.threadGroups) {
    if (entry.group.id === groupId) targetKeys.add(entry.threadKey);
  }
  const lookup = createThreadViewGroupLookup({
    groupMode: mode,
    threadGroups: current.threadGroups,
    ungroupedThreadKeys: current.ungroupedThreadKeys,
  });
  for (const thread of loadedThreads) {
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    if (resolveThreadGroupWithLookup(lookup, key, thread.group)?.id === groupId) {
      targetKeys.add(key);
    }
  }
  if (targetKeys.size === 0) return persistedViews;
  return setThreadGroupsInView(
    persistedViews,
    viewId,
    [...targetKeys].map((threadKey) => ({ threadKey, group: nextGroup })),
  );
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

export interface MailboxUserMessageAnchor {
  readonly id: MessageId;
  readonly text: string;
}

interface MailboxUserMessageTurnItemLike {
  readonly item:
    | {
        readonly type: "user_message";
        readonly messageId: MessageId;
        readonly text: string;
        readonly senderThreadId?: unknown;
      }
    | { readonly type: string };
}

interface MailboxUserMessageRecordLike {
  readonly id: MessageId;
  readonly role: string;
  readonly text: string;
  readonly senderThreadId?: unknown;
}

/** Resolves the last user message to anchor a working-requeue reminder (optimistic sends first). */
export function findLastUserMessageAnchor(input: {
  readonly optimisticUserMessages?:
    | ReadonlyArray<Pick<MailboxUserMessageRecordLike, "id" | "text">>
    | undefined;
  readonly visibleTurnItems?: ReadonlyArray<MailboxUserMessageTurnItemLike> | undefined;
  readonly projectionMessages?: ReadonlyArray<MailboxUserMessageRecordLike> | undefined;
}): MailboxUserMessageAnchor | null {
  const optimistic = input.optimisticUserMessages?.at(-1);
  if (optimistic) {
    return { id: optimistic.id, text: optimistic.text };
  }
  if (input.visibleTurnItems && input.visibleTurnItems.length > 0) {
    let fallback: MailboxUserMessageAnchor | null = null;
    for (let index = input.visibleTurnItems.length - 1; index >= 0; index -= 1) {
      const item = input.visibleTurnItems[index]?.item;
      if (!item || item.type !== "user_message" || !("messageId" in item)) continue;
      const anchor = { id: item.messageId, text: item.text };
      if (item.senderThreadId === undefined) return anchor;
      fallback ??= anchor;
    }
    if (fallback !== null) return fallback;
  }
  if (input.projectionMessages && input.projectionMessages.length > 0) {
    let fallback: MailboxUserMessageAnchor | null = null;
    for (let index = input.projectionMessages.length - 1; index >= 0; index -= 1) {
      const message = input.projectionMessages[index];
      if (!message || message.role !== "user") continue;
      const anchor = { id: message.id, text: message.text };
      if (message.senderThreadId === undefined) return anchor;
      fallback ??= anchor;
    }
    if (fallback !== null) return fallback;
  }
  return null;
}

export function buildMailboxDeferralOptions(input: {
  readonly isWorking: boolean;
  readonly anchorMessage?: MailboxUserMessageAnchor | null | undefined;
}): DeferMailboxThreadOptions | undefined {
  if (!input.isWorking) return undefined;
  return {
    requeuedWhileWorking: true,
    anchorMessageId: input.anchorMessage?.id ?? null,
    anchorMessageText: input.anchorMessage?.text ?? null,
  };
}

export function isThreadMailboxQueueable(
  thread: Pick<EnvironmentThreadShell, "archivedAt" | "lineage"> & {
    readonly delegatedFrom?: EnvironmentThreadShell["delegatedFrom"] | undefined;
    readonly handoff?: EnvironmentThreadShell["handoff"] | undefined;
  },
): boolean {
  return (
    thread.archivedAt === null &&
    thread.delegatedFrom == null &&
    thread.handoff?.state !== "departed" &&
    isListedThreadLineage(thread.lineage)
  );
}

export function canShowMailboxComposerRequeue(input: {
  readonly isMailboxMode: boolean;
  readonly isDraft: boolean;
  readonly queueable: boolean;
  readonly hasContent: boolean;
  readonly editingQueuedMessage: boolean;
  readonly dictationActive: boolean;
  readonly pendingInput: boolean;
  readonly interactionLocked: boolean;
}): boolean {
  return (
    input.isMailboxMode &&
    !input.isDraft &&
    input.queueable &&
    !input.hasContent &&
    !input.editingQueuedMessage &&
    !input.dictationActive &&
    !input.pendingInput &&
    !input.interactionLocked
  );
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

/** Whether a thread belongs in the mailbox unread/waiting queue (`requeuedWhileWorking` forces inclusion). */
export function isThreadInMailQueue(
  thread: MailQueueThread,
  options: {
    readonly now: string;
    readonly deferral?: MailboxQueueDeferral | undefined;
    readonly urgentThreads?: UrgentThreadMap | undefined;
  },
): boolean {
  if (isThreadUrgentInMailbox(thread, options.urgentThreads)) return true;
  if (thread.settledOverride === "settled") return false;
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

function latestPendingRequestTimestampMs(
  thread: Pick<MailQueueThread, "pendingUserInputAt" | "pendingSecretAt" | "source">,
): number | null {
  let latest = Number.NEGATIVE_INFINITY;
  const userInputMs = toSortableTimestamp(thread.pendingUserInputAt ?? undefined);
  if (userInputMs !== null && userInputMs > latest) latest = userInputMs;
  const secretMs = toSortableTimestamp(thread.pendingSecretAt ?? undefined);
  if (secretMs !== null && secretMs > latest) latest = secretMs;
  const pendingRequest = thread.source?.pendingRuntimeRequest;
  if (pendingRequest != null) {
    const requestMs = DateTime.toEpochMillis(pendingRequest.createdAt);
    if (Number.isFinite(requestMs) && requestMs > latest) latest = requestMs;
  }
  return Number.isFinite(latest) ? latest : null;
}

function hasMailboxTopPriorityRequest(thread: MailboxQueueSortableThread): boolean {
  return (
    thread.hasPendingSecret === true ||
    thread.source?.pendingRuntimeRequest?.secret === true ||
    thread.hasPendingUserInput ||
    thread.hasPendingApprovals ||
    thread.pendingSubagentRequest != null
  );
}

/** Active until a newer completion, request, or snooze wake (`requeuedWhileWorking` persists until cleared). */
export function isMailboxDeferralActive(
  thread: Pick<
    MailQueueThread,
    | "hasPendingApprovals"
    | "hasPendingSecret"
    | "hasPendingUserInput"
    | "latestRun"
    | "pendingGuestMessageCount"
    | "pendingSecretAt"
    | "pendingSubagentRequest"
    | "pendingUserInputAt"
    | "snoozedAt"
    | "snoozedUntil"
    | "source"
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

  const pendingAtMs = latestPendingRequestTimestampMs(thread);
  if (pendingAtMs !== null && pendingAtMs > deferredAtMs) {
    return false;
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
 * A per-view mailbox snooze stays active until `snoozedUntil` elapses OR a newer run completion,
 * attention request, or global snooze wake occurs after `snoozedAt`.
 */
export function isMailboxViewSnoozeActive(
  thread: Pick<
    MailQueueThread,
    | "hasPendingApprovals"
    | "hasPendingSecret"
    | "hasPendingUserInput"
    | "latestRun"
    | "pendingGuestMessageCount"
    | "pendingSecretAt"
    | "pendingSubagentRequest"
    | "pendingUserInputAt"
    | "snoozedAt"
    | "snoozedUntil"
    | "source"
    | "unsettledAt"
    | "settledOverride"
  >,
  snooze: ThreadViewMailboxSnooze | undefined,
  options: { readonly now: string },
): boolean {
  if (!snooze) return false;
  const nowMs = Date.parse(options.now);
  const snoozedAtMs = Date.parse(snooze.snoozedAt);
  const snoozedUntilMs = Date.parse(snooze.snoozedUntil);
  if (Number.isNaN(nowMs) || Number.isNaN(snoozedAtMs) || Number.isNaN(snoozedUntilMs)) {
    return false;
  }
  if (nowMs >= snoozedUntilMs) {
    return false;
  }

  const completedAt = thread.latestRun?.completedAt ?? null;
  if (completedAt !== null && completedAt !== snooze.runCompletedAt) {
    const completedAtMs = Date.parse(completedAt);
    if (!Number.isNaN(completedAtMs) && completedAtMs > snoozedAtMs) {
      return false;
    }
  }

  const pendingAtMs = latestPendingRequestTimestampMs(thread);
  if (pendingAtMs !== null && pendingAtMs > snoozedAtMs) {
    return false;
  }

  const wokeAt = threadWokeAt(thread, options);
  if (wokeAt !== null) {
    const wokeAtMs = Date.parse(wokeAt);
    if (!Number.isNaN(wokeAtMs) && wokeAtMs > snoozedAtMs) {
      return false;
    }
  }

  return true;
}

/**
 * Records a temporary per-view mailbox snooze (default 4 hours) for `thread` in `viewId`.
 */
export function snoozeThreadInMailboxView(
  persistedViews: ReadonlyArray<ThreadView>,
  viewId: string,
  thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
  snoozedAt: string,
  durationMs = MAILBOX_VIEW_SNOOZE_DURATION_MS,
): ReadonlyArray<ThreadView> {
  if (viewId === DEFAULT_THREAD_VIEW_ID) return persistedViews;
  const normalized = normalizeThreadViews(persistedViews);
  const target = normalized.find((view) => view.id === viewId);
  if (!target) return persistedViews;
  const snoozedAtMs = Date.parse(snoozedAt);
  if (Number.isNaN(snoozedAtMs)) return persistedViews;
  const threadKey = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
  const entry: ThreadViewMailboxSnooze = {
    threadKey,
    snoozedAt,
    snoozedUntil: DateTime.formatIso(DateTime.makeUnsafe(snoozedAtMs + durationMs)),
    runCompletedAt: thread.latestRun?.completedAt ?? null,
  };
  const nextSnoozes = [
    ...target.mailboxSnoozes.filter((existing) => existing.threadKey !== threadKey),
    entry,
  ];
  return normalizeThreadViews(
    normalized.map((view) =>
      view.id === viewId ? { ...view, mailboxSnoozes: nextSnoozes } : view,
    ),
  );
}

/**
 * Clears temporary mailbox snoozes for `threadKey` in `viewId`, or across all views when `viewId`
 * is omitted (for example when sending a message or marking a thread read).
 */
export function clearMailboxViewSnooze(
  persistedViews: ReadonlyArray<ThreadView>,
  threadKey: string,
  viewId?: string,
): ReadonlyArray<ThreadView> {
  let changed = false;
  const next = persistedViews.map((view) => {
    if (viewId !== undefined && view.id !== viewId) return view;
    if (!view.mailboxSnoozes.some((entry) => entry.threadKey === threadKey)) return view;
    changed = true;
    return {
      ...view,
      mailboxSnoozes: view.mailboxSnoozes.filter((entry) => entry.threadKey !== threadKey),
    };
  });
  return changed ? normalizeThreadViews(next) : persistedViews;
}

export type MailboxQueueSortableThread = InboxThreadInput &
  Pick<
    MailQueueThread,
    | "environmentId"
    | "id"
    | "hasPendingApprovals"
    | "hasPendingSecret"
    | "hasPendingUserInput"
    | "latestRun"
    | "pendingGuestMessageCount"
    | "pendingSecretAt"
    | "pendingSubagentRequest"
    | "pendingUserInputAt"
    | "snoozedAt"
    | "snoozedUntil"
    | "unsettledAt"
    | "settledOverride"
  > & {
    readonly runtime?: MailQueueThread["runtime"] | undefined;
    readonly source?: MailQueueThread["source"] | undefined;
    readonly updatedAt?: string | undefined;
  };

/** FIFO queue-entry timestamp (epoch ms) from the triggering completion, request, wake, or deferral. */
function resolveMailboxQueueEntryTimestampMs<T extends MailboxQueueSortableThread>(
  thread: T,
  options: {
    readonly now: string;
    readonly deferral?: MailboxQueueDeferral | undefined;
    readonly mailboxSnooze?: ThreadViewMailboxSnooze | undefined;
    readonly inboxReturnAt?: ((thread: T) => number | undefined) | undefined;
  },
): number {
  const deferral = options.deferral;
  const deferralActive =
    deferral !== undefined && isMailboxDeferralActive(thread, deferral, { now: options.now });
  const deferredAtMs = deferralActive ? toSortableTimestamp(deferral.deferredAt) : null;
  if (deferralActive && deferral.requeuedWhileWorking === true && deferredAtMs !== null) {
    return deferredAtMs;
  }

  let entryMs = Math.max(
    toSortableTimestamp(thread.createdAt) ?? 0,
    toSortableTimestamp(thread.unsettledAt ?? undefined) ?? 0,
    toSortableTimestamp(thread.latestRun?.requestedAt ?? undefined) ?? 0,
    toSortableTimestamp(thread.latestRun?.startedAt ?? undefined) ?? 0,
    toSortableTimestamp(thread.latestRun?.completedAt ?? undefined) ?? 0,
    toSortableTimestamp(thread.pendingUserInputAt ?? undefined) ?? 0,
    toSortableTimestamp(thread.pendingSecretAt ?? undefined) ?? 0,
  );

  const observedReturnMs = options.inboxReturnAt?.(thread);
  if (
    observedReturnMs !== undefined &&
    Number.isFinite(observedReturnMs) &&
    observedReturnMs > entryMs
  ) {
    entryMs = observedReturnMs;
  }

  const pendingRequest = thread.source?.pendingRuntimeRequest;
  if (pendingRequest != null) {
    const requestMs = DateTime.toEpochMillis(pendingRequest.createdAt);
    if (Number.isFinite(requestMs) && requestMs > entryMs) {
      entryMs = requestMs;
    }
  }

  const wokeAtMs = toSortableTimestamp(
    threadWokeAt(
      {
        hasPendingApprovals: thread.hasPendingApprovals,
        hasPendingUserInput: thread.hasPendingUserInput,
        latestRun: thread.latestRun,
        snoozedAt: thread.snoozedAt,
        snoozedUntil: thread.snoozedUntil,
        ...(thread.hasPendingSecret !== undefined
          ? { hasPendingSecret: thread.hasPendingSecret }
          : {}),
        ...(thread.pendingUserInputAt !== undefined
          ? { pendingUserInputAt: thread.pendingUserInputAt }
          : {}),
        ...(thread.pendingSecretAt !== undefined
          ? { pendingSecretAt: thread.pendingSecretAt }
          : {}),
        ...(thread.pendingSubagentRequest !== undefined
          ? { pendingSubagentRequest: thread.pendingSubagentRequest }
          : {}),
        ...(thread.pendingGuestMessageCount !== undefined
          ? { pendingGuestMessageCount: thread.pendingGuestMessageCount }
          : {}),
        ...(thread.runtime !== undefined ? { runtime: thread.runtime } : {}),
        ...(thread.source !== undefined ? { source: thread.source } : {}),
      },
      { now: options.now },
    ) ?? undefined,
  );
  if (wokeAtMs !== null && wokeAtMs > entryMs) {
    entryMs = wokeAtMs;
  }

  if (
    options.mailboxSnooze !== undefined &&
    !isMailboxViewSnoozeActive(thread, options.mailboxSnooze, { now: options.now })
  ) {
    const nowMs = toSortableTimestamp(options.now);
    const snoozedUntilMs = toSortableTimestamp(options.mailboxSnooze.snoozedUntil);
    if (
      nowMs !== null &&
      snoozedUntilMs !== null &&
      nowMs >= snoozedUntilMs &&
      snoozedUntilMs > entryMs
    ) {
      entryMs = snoozedUntilMs;
    }
  }

  // Only fall back to runtime.updatedAt when no run-failure or request timestamp exists,
  // since V2 runtime.updatedAt also moves on metadata writes.
  const hasFallbackRuntimeSignal =
    (thread.runtime?.status === "failed" && thread.latestRun?.status !== "failed") ||
    ((thread.hasPendingApprovals ||
      thread.hasPendingSecret === true ||
      thread.pendingSubagentRequest != null ||
      (thread.pendingGuestMessageCount ?? 0) > 0) &&
      pendingRequest == null &&
      thread.pendingUserInputAt == null &&
      thread.pendingSecretAt == null);
  if (hasFallbackRuntimeSignal) {
    const fallbackUpdatedMs = toSortableTimestamp(
      thread.runtime?.updatedAt ?? thread.updatedAt ?? undefined,
    );
    if (fallbackUpdatedMs !== null && fallbackUpdatedMs > entryMs) {
      entryMs = fallbackUpdatedMs;
    }
  }

  if (deferredAtMs !== null && deferredAtMs > entryMs) {
    entryMs = deferredAtMs;
  }

  return entryMs;
}

/** Orders mailbox threads: urgent first, then un-deferred secret/input/approval FIFO, then unread FIFO. */
export function sortMailboxQueueThreads<T extends MailboxQueueSortableThread>(
  threads: readonly T[],
  deferrals: ReadonlyArray<MailboxQueueDeferral> | undefined,
  inboxReturnAt: ((thread: T) => number | undefined) | undefined,
  options: {
    readonly now: string;
    readonly context?: readonly T[] | undefined;
    readonly mailboxSnoozes?: ReadonlyArray<ThreadViewMailboxSnooze> | undefined;
    readonly urgentThreads?: UrgentThreadMap | undefined;
  },
): T[] {
  if (threads.length < 2) return [...threads];
  const deferralByKey =
    deferrals && deferrals.length > 0
      ? new Map(deferrals.map((entry) => [entry.threadKey, entry]))
      : null;
  const mailboxSnoozeByKey =
    options.mailboxSnoozes && options.mailboxSnoozes.length > 0
      ? new Map(options.mailboxSnoozes.map((entry) => [entry.threadKey, entry]))
      : null;
  const decorated = threads.map((thread) => {
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    const deferral = deferralByKey?.get(key);
    const deferralActive =
      deferral !== undefined && isMailboxDeferralActive(thread, deferral, { now: options.now });
    const priority = !deferralActive && hasMailboxTopPriorityRequest(thread) ? 0 : 1;
    return {
      thread,
      priority,
      entryMs: resolveMailboxQueueEntryTimestampMs(thread, {
        now: options.now,
        deferral,
        mailboxSnooze: mailboxSnoozeByKey?.get(key),
        inboxReturnAt,
      }),
    };
  });
  decorated.sort(
    (left, right) =>
      left.priority - right.priority ||
      left.entryMs - right.entryMs ||
      left.thread.id.localeCompare(right.thread.id) ||
      left.thread.environmentId.localeCompare(right.thread.environmentId),
  );
  return prioritizeUrgentMailboxThreads(
    decorated.map((item) => item.thread),
    options.urgentThreads,
  );
}

/**
 * Collects the ordered visible mailbox queue threads (mail-eligible pinned threads first,
 * followed by the active FIFO mail queue).
 */
export function collectMailboxQueueThreads<T extends MailQueueThread>(input: {
  readonly pinnedThreads: ReadonlyArray<T>;
  readonly activeThreads: ReadonlyArray<T>;
  readonly now: string;
  readonly deferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
  readonly urgentThreads?: UrgentThreadMap | undefined;
  readonly sentFromThreadKeys?: ReadonlySet<string> | null | undefined;
}): T[] {
  const deferralByKey =
    input.deferrals && input.deferrals.length > 0
      ? new Map(input.deferrals.map((entry) => [entry.threadKey, entry]))
      : null;
  const sentFromThreadKeys = input.sentFromThreadKeys?.size ? input.sentFromThreadKeys : undefined;
  const queue: T[] = [];
  for (const thread of input.pinnedThreads) {
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    if (
      sentFromThreadKeys?.has(key) === true ||
      isThreadInMailQueue(thread, {
        now: input.now,
        deferral: deferralByKey?.get(key),
        urgentThreads: input.urgentThreads,
      })
    ) {
      queue.push(thread);
    }
  }
  queue.push(...input.activeThreads);
  return queue;
}

/** Collects auto-advance candidates from queue top, excluding current/`excludeKeys`, then snoozed fallbacks. */
export function collectMailboxAdvanceCandidates<T extends MailQueueThread>(input: {
  readonly pinnedThreads: ReadonlyArray<T>;
  readonly activeThreads: ReadonlyArray<T>;
  readonly mailboxSnoozedThreads?: ReadonlyArray<T> | undefined;
  readonly now: string;
  readonly currentThreadKey: string | null;
  readonly excludeKeys?: ReadonlySet<string> | undefined;
  readonly deferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
  readonly urgentThreads?: UrgentThreadMap | undefined;
  readonly sentFromThreadKeys?: ReadonlySet<string> | null | undefined;
}): T[] {
  const queue = collectMailboxQueueThreads({
    pinnedThreads: input.pinnedThreads,
    activeThreads: input.activeThreads,
    now: input.now,
    deferrals: input.deferrals,
    urgentThreads: input.urgentThreads,
    sentFromThreadKeys: input.sentFromThreadKeys,
  });
  const seen = new Set<string>();
  const candidates: T[] = [];
  const append = (threads: ReadonlyArray<T>) => {
    for (const thread of threads) {
      const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
      if (key === input.currentThreadKey || input.excludeKeys?.has(key) || seen.has(key)) {
        continue;
      }
      seen.add(key);
      candidates.push(thread);
    }
  };
  append(queue);
  if (input.mailboxSnoozedThreads && input.mailboxSnoozedThreads.length > 0) {
    append(input.mailboxSnoozedThreads);
  }
  return candidates;
}

/**
 * Resolves the next thread in a mailbox queue by always returning to the top (index 0)
 * remaining thread (excluding `currentThreadKey` and any `excludeKeys`), or `null` at inbox zero.
 */
export function resolveNextMailboxThread<
  T extends Pick<EnvironmentThreadShell, "environmentId" | "id">,
>(
  queueThreads: ReadonlyArray<T>,
  currentThreadKey: string | null,
  excludeKeys?: ReadonlySet<string>,
): T | null {
  for (const thread of queueThreads) {
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    if (key === currentThreadKey) continue;
    if (excludeKeys?.has(key)) continue;
    return thread;
  }
  return null;
}

export interface ThreadViewsPatch {
  readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
  readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
}

/** Shared Web and Mobile action bundle returned by `useThreadViews` / `useMobileThreadViews`. */
export function createThreadViewActions(input: {
  readonly persistedViews: ReadonlyArray<ThreadView>;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly activeThreadViewId: string | null | undefined;
  readonly persistPatch: (
    patch: ThreadViewsPatch,
    options?: { readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined },
  ) => boolean;
  readonly onSelectView: (viewId: string) => void;
  readonly onRemoveActiveView?: ((applied: boolean) => void) | undefined;
}) {
  const { persistedViews, mailboxQueueDeferrals, persistPatch } = input;
  const views = resolveThreadViews(persistedViews);
  const activeView = resolveActiveThreadView(persistedViews, input.activeThreadViewId);

  const persistViews = (
    nextViews: ReadonlyArray<ThreadView>,
    subjectEnvironmentIds?: ReadonlyArray<EnvironmentId>,
  ): boolean =>
    persistPatch(
      { threadViews: nextViews },
      subjectEnvironmentIds && subjectEnvironmentIds.length > 0
        ? { subjectEnvironmentIds }
        : undefined,
    );

  return {
    views,
    activeView,
    activeViewId: activeView.id,
    isDefaultView: activeView.id === DEFAULT_THREAD_VIEW_ID,
    isMailboxMode: activeView.mode === "mailbox",
    mailboxQueueDeferrals,
    selectView: (viewId: string) => {
      input.onSelectView(viewId);
    },
    saveView: (view: ThreadView) => persistViews(upsertThreadView(persistedViews, view)),
    removeView: (viewId: string) => {
      if (viewId === DEFAULT_THREAD_VIEW_ID) return false;
      const applied = persistViews(deleteThreadView(persistedViews, viewId));
      if (activeView.id === viewId) {
        if (input.onRemoveActiveView) {
          input.onRemoveActiveView(applied);
        } else {
          input.onSelectView(DEFAULT_THREAD_VIEW_ID);
        }
      }
      return applied;
    },
    setThreadHidden: (viewId: string, threadKey: string, hidden: boolean) => {
      const next = setThreadHiddenInView(persistedViews, viewId, threadKey, hidden);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys([threadKey]));
    },
    setThreadsHidden: (viewId: string, threadKeys: ReadonlyArray<string>, hidden: boolean) => {
      const next = setThreadsHiddenInView(persistedViews, viewId, threadKeys, hidden);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys(threadKeys));
    },
    setThreadPinned: (viewId: string, threadKey: string, pinned: boolean) => {
      const next = setThreadPinnedInView(persistedViews, viewId, threadKey, pinned);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys([threadKey]));
    },
    setThreadsPinned: (viewId: string, threadKeys: ReadonlyArray<string>, pinned: boolean) => {
      const next = setThreadsPinnedInView(persistedViews, viewId, threadKeys, pinned);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys(threadKeys));
    },
    reorderViewPinnedThreads: (viewId: string, orderedPinnedKeys: ReadonlyArray<string>) => {
      const next = reorderPinnedThreadsInView(persistedViews, viewId, orderedPinnedKeys);
      if (next === persistedViews) return false;
      return persistViews(next, subjectEnvironmentIdsFromThreadKeys(orderedPinnedKeys));
    },
    setThreadGroups: (viewId: string, changes: ReadonlyArray<ThreadViewGroupChange>) => {
      const next = setThreadGroupsInView(persistedViews, viewId, changes);
      if (next === persistedViews) return false;
      return persistViews(
        next,
        subjectEnvironmentIdsFromThreadKeys(changes.map((change) => change.threadKey)),
      );
    },
    editThreadGroup: (
      viewId: string,
      groupId: string,
      nextGroup: ThreadGroup | null,
      loadedThreads: ReadonlyArray<Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">>,
    ) => {
      const next = editThreadGroupInView(persistedViews, viewId, groupId, nextGroup, loadedThreads);
      if (next === persistedViews) return false;
      return persistViews(next);
    },
    deferThreadInMailbox: (
      thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
      deferredAt?: string,
      options?: DeferMailboxThreadOptions,
    ) => {
      const nextDeferrals = deferMailboxThread(
        mailboxQueueDeferrals,
        thread,
        deferredAt ?? DateTime.formatIso(DateTime.nowUnsafe()),
        options,
      );
      const threadKey = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
      const nextViews = clearMailboxViewSnooze(persistedViews, threadKey);
      return persistPatch(
        {
          mailboxQueueDeferrals: nextDeferrals,
          ...(nextViews !== persistedViews ? { threadViews: nextViews } : {}),
        },
        { subjectEnvironmentIds: [thread.environmentId] },
      );
    },
    snoozeThreadInMailbox: (
      viewId: string,
      thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
      snoozedAt?: string,
      durationMs?: number,
    ) => {
      const next = snoozeThreadInMailboxView(
        persistedViews,
        viewId,
        thread,
        snoozedAt ?? DateTime.formatIso(DateTime.nowUnsafe()),
        durationMs,
      );
      if (next === persistedViews) return false;
      return persistViews(next, [thread.environmentId]);
    },
    clearThreadDeferral: (threadKey: string) => {
      const nextDeferrals = clearMailboxDeferral(mailboxQueueDeferrals, threadKey);
      const nextViews = clearMailboxViewSnooze(persistedViews, threadKey);
      if (nextDeferrals === mailboxQueueDeferrals && nextViews === persistedViews) return false;
      return persistPatch(
        {
          ...(nextDeferrals !== mailboxQueueDeferrals
            ? { mailboxQueueDeferrals: nextDeferrals }
            : {}),
          ...(nextViews !== persistedViews ? { threadViews: nextViews } : {}),
        },
        { subjectEnvironmentIds: subjectEnvironmentIdsFromThreadKeys([threadKey]) },
      );
    },
  };
}

export interface ThreadViewListCapabilities {
  readonly pinMode: ThreadViewPinMode;
  readonly pinningEnabled: boolean;
  readonly usesDefaultPins: boolean;
  readonly groupMode: ThreadViewGroupMode;
  readonly groupingEnabled: boolean;
  readonly usesDefaultGroups: boolean;
  readonly pinnedThreadKeys: ReadonlySet<string> | null;
  readonly unpinnedThreadKeys: ReadonlySet<string>;
  readonly hiddenThreadKeys: ReadonlySet<string>;
  readonly effectiveWorkingVisibility: "shelf" | "inline" | "hidden";
  readonly workingShelfEnabled: boolean;
  readonly hideWorkingShelf: boolean;
  readonly viewProjectRefs: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly projectId: ProjectId;
  }> | null;
}

/** Pure derivation of view-scoped pin/group/working-shelf/project-filter flags for thread lists. */
export function deriveThreadViewListCapabilities(
  activeView: ThreadView,
  globalWorkingShelfEnabled: boolean,
): ThreadViewListCapabilities {
  const isDefaultView = activeView.id === DEFAULT_THREAD_VIEW_ID;
  const isMailboxMode = activeView.mode === "mailbox";
  const effectiveWorkingVisibility = resolveEffectiveWorkingVisibility(
    activeView,
    globalWorkingShelfEnabled,
  );
  const projectKeys = !isDefaultView ? threadViewProjectKeysSet(activeView) : null;
  const viewProjectRefs =
    projectKeys === null
      ? null
      : [...projectKeys].flatMap((entry) => {
          const separator = entry.indexOf(":");
          if (separator <= 0 || separator >= entry.length - 1) return [];
          return [
            {
              environmentId: EnvironmentId.make(entry.slice(0, separator)),
              projectId: ProjectId.make(entry.slice(separator + 1)),
            },
          ];
        });
  return {
    pinMode: resolveEffectivePinMode(activeView),
    pinningEnabled: isViewPinningEnabled(activeView),
    usesDefaultPins: usesDefaultViewPins(activeView),
    groupMode: resolveEffectiveGroupMode(activeView),
    groupingEnabled: isViewGroupingEnabled(activeView),
    usesDefaultGroups: usesDefaultViewGroups(activeView),
    pinnedThreadKeys: threadViewPinnedKeysSet(activeView),
    unpinnedThreadKeys: threadViewUnpinnedKeysSet(activeView),
    hiddenThreadKeys: threadViewHiddenKeysSet(activeView),
    effectiveWorkingVisibility,
    workingShelfEnabled: isMailboxMode || effectiveWorkingVisibility !== "inline",
    hideWorkingShelf: effectiveWorkingVisibility === "hidden",
    viewProjectRefs,
  };
}
