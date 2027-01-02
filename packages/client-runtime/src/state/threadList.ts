import { ProjectId, type EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  MailboxQueueDeferral,
  ThreadViewGroupAssignment,
  ThreadViewGroupMode,
  ThreadViewMailboxSnooze,
  ThreadViewPinMode,
  ThreadViewPinnedBehavior,
} from "@t3tools/contracts/threadViews";
import type { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import {
  isThreadUrgentInMailbox,
  prioritizeUrgentMailboxThreads,
  type UrgentThreadMap,
} from "@t3tools/contracts/userMessage";
import {
  foldSearchQuery,
  isMessageWordMatch,
  rankSearchItems,
  scoreThreadSearch,
  type ThreadSearchSubject,
} from "@t3tools/shared/paletteSearch";

import { scopeThreadRef, scopedThreadKey } from "../environment/scoped.ts";
import { threadKey as threadEntityKey } from "./entities.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import type { OlderSettledScope } from "./olderSettledThreads.ts";
import {
  isThreadWorking,
  sortInboxThreadsByReturn,
  sortWorkingThreadsBySend,
} from "./threadInbox.ts";
import {
  insertLead,
  threadSearchMatchKey,
  threadSearchSubject,
  type ThreadSearchShell,
  type EnvironmentThreadSearchMatch,
} from "./threadSearch.ts";
import { adjacentGroupMembers, placePinnedGroups } from "./threadGroups.ts";
import { effectiveSnoozed } from "./threadSettled.ts";
import { isShownUnderParent, movedThreadCopyKeys } from "./threadShell.ts";
import {
  sortActiveThreadsByOrderKey,
  sortPinnedThreadsByOrderKey,
  sortSettledThreads,
  type SettledThreadTimestampInput,
} from "./threadSort.ts";
import {
  createThreadViewGroupLookup,
  isMailboxViewSnoozeActive,
  isMailboxWorkingRequeueActive,
  isThreadInMailQueue,
  isThreadPinnedWithConfig,
  orderThreadsByPreferredKeys,
  projectThreadsWithGroupLookup,
  resolvePartitionPinMode,
  sortMailboxQueueThreads,
} from "./threadViews.ts";

export const THREAD_LIST_SETTLED_INITIAL_COUNT = 10;
export const THREAD_LIST_SETTLED_PAGE_COUNT = 25;

export type ThreadListSection =
  | "pinned"
  | "active"
  | "working"
  | "notSettled"
  | "snoozed"
  | "settled"
  | "otherWorkspaces"
  | "hidden";

export type VisibleThreadListThread = Pick<
  EnvironmentThreadShell,
  "archivedAt" | "environmentId" | "id" | "lineage"
> & {
  readonly projectId: string;
  readonly handoff?: EnvironmentThreadShell["handoff"];
  readonly movedFrom?: EnvironmentThreadShell["movedFrom"];
};

export interface FilterVisibleThreadListOptions {
  readonly environmentId?: EnvironmentId | null | undefined;
  readonly scopedProjectKeys?: ReadonlySet<string> | null | undefined;
  readonly delegatedUnderParent?: ReadonlySet<string> | undefined;
}

const EMPTY_KEYS: ReadonlySet<string> = new Set();
const NO_MESSAGE_MATCHES: ThreadListMessageMatches = new Map();
const EMPTY_THREADS: ReadonlyArray<never> = [];

// Indefinite snoozes share one wake time, so ties list the latest snooze first.
// Threads with no known snooze time keep input order after the dated ones.
function sortSnoozedThreads<
  T extends {
    readonly snoozedUntil?: string | null | undefined;
    readonly snoozedAt?: string | null | undefined;
  },
>(threads: readonly T[]): T[] {
  if (threads.length < 2) return [...threads];
  return threads
    .map((thread) => ({
      thread,
      wake: Date.parse(thread.snoozedUntil ?? "") || 0,
      snoozed: Date.parse(thread.snoozedAt ?? "") || 0,
    }))
    .sort((left, right) => left.wake - right.wake || right.snoozed - left.snoozed)
    .map(({ thread }) => thread);
}

function sameElements<T>(left: readonly T[], right: readonly T[]) {
  if (left === right) return true;
  if (left.length !== right.length) return false;
  for (let index = 0; index < left.length; index += 1) {
    if (left[index] !== right[index]) return false;
  }
  return true;
}

/** Reuses the last sorted array while the input (and context) hold the same objects in order. */
function reuseLastSort<T>(sort: (threads: readonly T[], context: readonly T[]) => readonly T[]) {
  let last: { input: readonly T[]; context: readonly T[]; output: readonly T[] } | undefined;
  return (threads: readonly T[], context: readonly T[] = threads): readonly T[] => {
    if (
      last !== undefined &&
      sameElements(threads, last.input) &&
      sameElements(context, last.context)
    ) {
      return last.output;
    }
    const output = sort(threads, context);
    last = { input: threads, context, output };
    return output;
  };
}

/** Reuses the last sorted settled array when input elements are reference-identical. */
export function createMemoizedSettledThreadSorter<
  T extends SettledThreadTimestampInput & { readonly id: string },
>(): (settled: readonly T[]) => readonly T[] {
  return reuseLastSort<T>((settled) => sortSettledThreads(settled));
}

/**
 * Section order and the list layout sort the same pinned and active threads on each shell
 * update; sharing these lets the second sort reuse the first while nothing in it changed.
 */
export function createMemoizedSectionThreadSorters<T extends PartitionableThread>() {
  return {
    pinned: reuseLastSort<T>((threads) => sortPinnedThreadsByOrderKey(threads)),
    active: reuseLastSort<T>((threads, context) =>
      sortActiveThreadsByOrderKey(threads, undefined, context),
    ),
  };
}

export type ThreadListSectionSorters<T extends PartitionableThread> = ReturnType<
  typeof createMemoizedSectionThreadSorters<T>
>;

/**
 * Visible threads for a thread list: unarchived, not shown under a listed parent
 * (subagents, side chats, or delegated tasks in `delegatedUnderParent`), within
 * the optional environment/project scope, and without departed handoff copies
 * whose continuation is also listed.
 */
export function filterVisibleThreadListThreads<T extends VisibleThreadListThread>(
  threads: readonly T[],
  options: FilterVisibleThreadListOptions = {},
): T[] {
  const delegatedUnderParent = options.delegatedUnderParent ?? EMPTY_KEYS;
  const environmentId = options.environmentId ?? null;
  const scopedProjectKeys = options.scopedProjectKeys ?? null;
  const listed = threads.filter(
    (thread) =>
      thread.archivedAt === null &&
      !isShownUnderParent(
        { environmentId: thread.environmentId, threadId: thread.id },
        thread.lineage,
        delegatedUnderParent,
      ) &&
      (environmentId === null || thread.environmentId === environmentId) &&
      (scopedProjectKeys === null ||
        scopedProjectKeys.has(`${thread.environmentId}:${thread.projectId}`)),
  );
  // Only a continuation the list shows hides its source; otherwise both would vanish.
  const movedCopies = movedThreadCopyKeys(listed);
  if (movedCopies.size === 0) return listed;
  return listed.filter(
    (thread) =>
      !movedCopies.has(
        threadEntityKey({ environmentId: thread.environmentId, threadId: thread.id }),
      ),
  );
}

export function resolveThreadListSection(input: {
  readonly otherWorkspaces?: boolean | undefined;
  readonly hidden?: boolean | undefined;
  readonly snoozed: boolean;
  readonly settled: boolean;
  readonly pinned: boolean;
  readonly working?: boolean | undefined;
  readonly notSettled?: boolean | undefined;
}): ThreadListSection {
  if (input.otherWorkspaces) return "otherWorkspaces";
  if (input.hidden) return "hidden";
  if (input.snoozed) return "snoozed";
  if (input.settled) return "settled";
  if (input.pinned) return "pinned";
  if (input.working) return "working";
  if (input.notSettled) return "notSettled";
  return "active";
}

export type PartitionableThread = Pick<
  EnvironmentThreadShell,
  | "archivedAt"
  | "createdAt"
  | "environmentId"
  | "handoff"
  | "group"
  | "captain"
  | "hasActionableProposedPlan"
  | "hasPendingApprovals"
  | "hasPendingUserInput"
  | "id"
  | "interactionMode"
  | "latestRun"
  | "latestUserAuthoredMessageAt"
  | "latestUserMessageAt"
  | "lineage"
  | "movedFrom"
  | "pendingGuestMessageCount"
  | "pendingSubagentRequest"
  | "pendingUserInputAt"
  | "pinOrderKey"
  | "pinnedAt"
  | "projectId"
  | "remoteWorking"
  | "hasWorkingSideChat"
  | "runtime"
  | "settledAt"
  | "settledOverride"
  | "snoozedAt"
  | "snoozedUntil"
  | "unsettledAt"
  | "updatedAt"
  | "activeOrderKey"
> & {
  readonly hasPendingSecret?: EnvironmentThreadShell["hasPendingSecret"] | undefined;
  readonly pendingSecretAt?: EnvironmentThreadShell["pendingSecretAt"] | undefined;
  readonly lastVisitedAt?: EnvironmentThreadShell["lastVisitedAt"] | undefined;
  readonly blockedOnThreadWait?: EnvironmentThreadShell["blockedOnThreadWait"] | undefined;
  readonly connectionPhase?: EnvironmentThreadShell["connectionPhase"] | undefined;
  readonly pendingBackgroundTasks?: EnvironmentThreadShell["pendingBackgroundTasks"] | undefined;
  readonly source?: Pick<
    EnvironmentThreadShell["source"],
    "pendingRuntimeRequest" | "latestRunQuiet"
  >;
};

export interface PartitionThreadListInput<T extends PartitionableThread> {
  readonly threads: readonly T[];
  readonly now: string;
  readonly environmentId?: EnvironmentId | null | undefined;
  readonly scopedProjectKeys?: ReadonlySet<string> | null | undefined;
  readonly delegatedUnderParent?: ReadonlySet<string> | undefined;
  /** Settled threads with queued offline outbox messages stay out of Settled. */
  readonly queuedThreadKeys?: ReadonlySet<string> | undefined;
  readonly workingShelfEnabled?: boolean | undefined;
  /** Mailbox view: splits active into unread mail queue (`active`) vs read idle (`notSettled`). */
  readonly mailboxMode?: boolean | undefined;
  /** Per-view hidden thread keys (`${environmentId}:${threadId}`) moved into the collapsed Hidden shelf. */
  readonly hiddenThreadKeys?: ReadonlySet<string> | null | undefined;
  /** Threads belonging to other workspaces (or settled locally while active elsewhere) moved into the Other Workspaces shelf. */
  readonly otherWorkspaceThreadKeys?: ReadonlySet<string> | null | undefined;
  /** Threads with an unread explicit `"Sent from <Name>"` status in the active workspace (kept in mailbox queue). */
  readonly sentFromThreadKeys?: ReadonlySet<string> | null | undefined;
  /** Global mailbox deferrals pushing deferred threads to the back of every mailbox queue. */
  readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
  /** Per-view temporary mailbox snoozes (held out while other unread items remain, auto-returned when queue empties or at `snoozedUntil`). */
  readonly mailboxSnoozes?: ReadonlyArray<ThreadViewMailboxSnooze> | undefined;
  /** Active urgent user-message threads surfaced to the top of every mailbox view. */
  readonly urgentThreads?: UrgentThreadMap | undefined;
  /** Controls whether pinned threads stay above working, drop to working while running, or are ignored. */
  readonly pinnedBehavior?: ThreadViewPinnedBehavior | undefined;
  /** Pin scope for the active view (`same_as_default`, `separate`, `inherit`, `disabled`). */
  readonly pinMode?: ThreadViewPinMode | undefined;
  /** Per-view pinned thread keys (`${environmentId}:${threadId}`). When set without `pinMode`, implies `separate`. */
  readonly pinnedThreadKeys?: ReadonlySet<string> | null | undefined;
  /** Per-view sticky unpinned thread keys (`${environmentId}:${threadId}`) for `inherit` pinMode. */
  readonly unpinnedThreadKeys?: ReadonlySet<string> | undefined;
  /** Ordered per-view pinned thread keys (`separate` / `inherit`). */
  readonly pinnedThreadOrder?: ReadonlyArray<string> | undefined;
  /** Group scope for the active view (`same_as_default`, `separate`, `inherit`, `disabled`). */
  readonly groupMode?: ThreadViewGroupMode | undefined;
  /** Per-view group assignments (`separate` / `inherit`). */
  readonly viewThreadGroups?: ReadonlyArray<ThreadViewGroupAssignment> | undefined;
  /** Per-view sticky ungrouped thread keys (`inherit`). */
  readonly ungroupedThreadKeys?: ReadonlyArray<string> | ReadonlySet<string> | undefined;
  /** Boring mode: sort active threads by user's latest message instead of order key. */
  readonly sortActiveBySend?: boolean | undefined;
  readonly isWorking?: ((thread: T) => boolean) | undefined;
  readonly inboxReturnAt?: ((thread: T) => number | undefined) | undefined;
  readonly sortSettled?: ((threads: readonly T[]) => readonly T[]) | undefined;
  readonly sortSections?: ThreadListSectionSorters<T> | undefined;
  readonly overrideThread?:
    | ((
        thread: T,
        threadKey: string,
      ) => { readonly section: ThreadListSection; readonly thread: T } | null)
    | undefined;
  /** A row being edited in place: it stays in this section whatever its thread does. */
  readonly heldRow?:
    | { readonly key: string; readonly section: ThreadListSection }
    | null
    | undefined;
}

export interface ThreadListPartition<T> {
  readonly visibleThreads: readonly T[];
  readonly pinnedThreads: readonly T[];
  readonly activeThreads: readonly T[];
  readonly workingThreads: readonly T[];
  readonly notSettledThreads: readonly T[];
  /** Threads temporarily snoozed inside the active mailbox view while other unread items remain. */
  readonly mailboxSnoozedThreads: readonly T[];
  readonly snoozedThreads: readonly T[];
  readonly settledThreads: readonly T[];
  readonly otherWorkspacesThreads: readonly T[];
  readonly hiddenThreads: readonly T[];
  readonly searchableThreads: readonly T[];
  readonly nextSnoozeWakeAt: string | null;
}

/** A captain in a group brings the group along, so its members stay under their heading. */
const captainsFirst = <T extends PartitionableThread>(
  threads: readonly T[],
  showsGroups: boolean,
): readonly T[] => {
  const captains = threads.filter((thread) => thread.captain);
  if (captains.length === 0) return threads;
  const groupIds = new Set(showsGroups ? captains.flatMap(({ group }) => group?.id ?? []) : []);
  const leads = (thread: T) =>
    Boolean(thread.captain) || (thread.group != null && groupIds.has(thread.group.id));
  return [...threads.filter(leads), ...threads.filter((thread) => !leads(thread))];
};

export function partitionThreadList<T extends PartitionableThread>(
  input: PartitionThreadListInput<T>,
): ThreadListPartition<T> {
  const rawVisibleThreads = filterVisibleThreadListThreads(input.threads, {
    environmentId: input.environmentId,
    scopedProjectKeys: input.scopedProjectKeys,
    delegatedUnderParent: input.delegatedUnderParent,
  });
  const visibleThreads =
    input.groupMode && input.groupMode !== "same_as_default"
      ? projectThreadsWithGroupLookup(
          rawVisibleThreads,
          createThreadViewGroupLookup({
            groupMode: input.groupMode,
            threadGroups: input.viewThreadGroups,
            ungroupedThreadKeys: input.ungroupedThreadKeys,
          }),
        )
      : rawVisibleThreads;
  const mailboxMode = input.mailboxMode === true;
  const workingShelfEnabled = mailboxMode || input.workingShelfEnabled === true;
  const pinnedBehavior: ThreadViewPinnedBehavior = input.pinnedBehavior ?? "top";
  const pinMode = resolvePartitionPinMode(input);
  const pinConfig = {
    pinMode,
    pinnedThreadKeys: input.pinnedThreadKeys,
    unpinnedThreadKeys: input.unpinnedThreadKeys,
    pinnedThreadOrder: input.pinnedThreadOrder,
  };
  const hiddenThreadKeys = input.hiddenThreadKeys?.size ? input.hiddenThreadKeys : undefined;
  const otherWorkspaceThreadKeys = input.otherWorkspaceThreadKeys?.size
    ? input.otherWorkspaceThreadKeys
    : undefined;
  const sentFromThreadKeys = input.sentFromThreadKeys?.size ? input.sentFromThreadKeys : undefined;
  const checkWorking = input.isWorking ?? isThreadWorking;
  const queuedThreadKeys = input.queuedThreadKeys?.size ? input.queuedThreadKeys : undefined;
  const deferralByKey =
    mailboxMode && input.mailboxQueueDeferrals && input.mailboxQueueDeferrals.length > 0
      ? new Map(input.mailboxQueueDeferrals.map((entry) => [entry.threadKey, entry]))
      : undefined;
  const mailboxSnoozeByKey =
    mailboxMode && input.mailboxSnoozes && input.mailboxSnoozes.length > 0
      ? new Map(input.mailboxSnoozes.map((entry) => [entry.threadKey, entry]))
      : undefined;
  const pinned: T[] = [];
  const active: T[] = [];
  const mailboxSnoozedEntries: Array<{
    readonly thread: T;
    readonly snooze: ThreadViewMailboxSnooze;
  }> = [];
  const working: T[] = [];
  const notSettled: T[] = [];
  const snoozed: T[] = [];
  const settled: T[] = [];
  const otherWorkspaces: T[] = [];
  const hidden: T[] = [];

  for (const thread of visibleThreads) {
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    const overridden = input.overrideThread?.(thread, key) ?? null;
    const section = input.heldRow?.key === key ? input.heldRow.section : overridden?.section;
    if (section !== undefined) {
      pushToSection(
        section,
        overridden?.thread ?? thread,
        pinned,
        active,
        working,
        notSettled,
        snoozed,
        settled,
        otherWorkspaces,
        hidden,
      );
      continue;
    }
    const isOtherWorkspace = otherWorkspaceThreadKeys?.has(key) === true;
    const deferral = deferralByKey?.get(key);
    const urgentInMailbox = mailboxMode && isThreadUrgentInMailbox(thread, input.urgentThreads);
    const requeuedWorking = mailboxMode && isMailboxWorkingRequeueActive(deferral);
    const isHidden = !isOtherWorkspace && hiddenThreadKeys?.has(key) === true;
    const isSnoozed =
      !isOtherWorkspace &&
      !isHidden &&
      !urgentInMailbox &&
      effectiveSnoozed(thread, { now: input.now });
    const isSettled =
      !isOtherWorkspace &&
      !isHidden &&
      !urgentInMailbox &&
      thread.settledOverride === "settled" &&
      queuedThreadKeys?.has(key) !== true;
    const rawPinned = isThreadPinnedWithConfig(thread.pinnedAt, key, pinConfig);
    const rawThreadIsWorking =
      !isOtherWorkspace &&
      !isHidden &&
      !isSnoozed &&
      !isSettled &&
      workingShelfEnabled &&
      (mailboxMode || !thread.group) &&
      // A captain is always at work, and its row is where the user finds everything it runs.
      !thread.captain &&
      checkWorking(thread);
    const isPinned =
      isOtherWorkspace || pinMode === "disabled" || pinnedBehavior === "ignore"
        ? false
        : pinnedBehavior === "follow-working"
          ? rawPinned && !rawThreadIsWorking
          : rawPinned;
    const isWorking = !isPinned && rawThreadIsWorking && !requeuedWorking && !urgentInMailbox;
    const isNotSettled =
      mailboxMode &&
      !isOtherWorkspace &&
      !isHidden &&
      !isSnoozed &&
      !isSettled &&
      !isPinned &&
      !isWorking &&
      sentFromThreadKeys?.has(key) !== true &&
      !isThreadInMailQueue(thread, {
        now: input.now,
        deferral,
        urgentThreads: input.urgentThreads,
      });
    const ownSection = resolveThreadListSection({
      otherWorkspaces: isOtherWorkspace,
      hidden: isHidden,
      snoozed: isSnoozed,
      settled: isSettled,
      pinned: isPinned,
      working: isWorking,
      notSettled: isNotSettled,
    });
    if (ownSection === "active" && !urgentInMailbox && mailboxSnoozeByKey) {
      const viewSnooze = mailboxSnoozeByKey.get(key);
      if (viewSnooze && isMailboxViewSnoozeActive(thread, viewSnooze, { now: input.now })) {
        mailboxSnoozedEntries.push({ thread, snooze: viewSnooze });
        continue;
      }
    }
    pushToSection(
      ownSection,
      thread,
      pinned,
      active,
      working,
      notSettled,
      snoozed,
      settled,
      otherWorkspaces,
      hidden,
    );
  }

  if (mailboxSnoozedEntries.length > 1) {
    mailboxSnoozedEntries.sort((left, right) => {
      const leftUntil = Date.parse(left.snooze.snoozedUntil) || 0;
      const rightUntil = Date.parse(right.snooze.snoozedUntil) || 0;
      if (leftUntil !== rightUntil) return leftUntil - rightUntil;
      const leftAt = Date.parse(left.snooze.snoozedAt) || 0;
      const rightAt = Date.parse(right.snooze.snoozedAt) || 0;
      return leftAt - rightAt;
    });
  }
  const autoReturnMailboxSnoozed =
    mailboxMode && active.length === 0 && mailboxSnoozedEntries.length > 0;
  const heldMailboxSnoozedThreads: readonly T[] =
    !autoReturnMailboxSnoozed && mailboxSnoozedEntries.length > 0
      ? mailboxSnoozedEntries.map((entry) => entry.thread)
      : EMPTY_THREADS;
  for (const thread of heldMailboxSnoozedThreads) {
    notSettled.push(thread);
  }

  if (pinMode !== "disabled" && pinnedBehavior !== "ignore" && !mailboxMode) {
    placePinnedGroups(pinned, active);
  }
  const baseSortedPinned =
    input.sortSections?.pinned(pinned) ?? sortPinnedThreadsByOrderKey(pinned);
  const orderedPinned = adjacentGroupMembers(
    pinMode === "separate" || pinMode === "inherit"
      ? orderThreadsByPreferredKeys(baseSortedPinned, input.pinnedThreadOrder)
      : baseSortedPinned,
  );
  const pinnedThreads = mailboxMode
    ? prioritizeUrgentMailboxThreads(orderedPinned, input.urgentThreads)
    : orderedPinned;
  // Mailbox mode orders the unread queue FIFO (oldest entry first; empty-Enter requeues at the
  // back) with urgent threads on top, and auto-returns mailbox-snoozed threads when empty.
  // Project folders show flat rows, so hidden groups must not change send order.
  const sortedActiveThreads = mailboxMode
    ? autoReturnMailboxSnoozed
      ? mailboxSnoozedEntries.map((entry) => entry.thread)
      : sortMailboxQueueThreads(active, input.mailboxQueueDeferrals, input.inboxReturnAt, {
          now: input.now,
          context: visibleThreads,
          mailboxSnoozes: input.mailboxSnoozes,
          urgentThreads: input.urgentThreads,
        })
    : input.sortActiveBySend
      ? sortWorkingThreadsBySend(active)
      : adjacentGroupMembers(
          workingShelfEnabled
            ? sortInboxThreadsByReturn(active, input.inboxReturnAt, visibleThreads)
            : (input.sortSections?.active(active, visibleThreads) ??
                sortActiveThreadsByOrderKey(active, undefined, visibleThreads)),
          true,
        );
  const activeThreads = mailboxMode
    ? sortedActiveThreads
    : captainsFirst(sortedActiveThreads, !input.sortActiveBySend);
  const workingThreads = adjacentGroupMembers(sortWorkingThreadsBySend(working), true);
  const notSettledThreads =
    notSettled.length === 0
      ? EMPTY_THREADS
      : adjacentGroupMembers(
          sortInboxThreadsByReturn(notSettled, input.inboxReturnAt, visibleThreads),
          true,
        );
  const snoozedByWake = sortSnoozedThreads(snoozed);
  const snoozedThreads = adjacentGroupMembers(snoozedByWake, true);
  // Settled stays in settled order: the shelf pages by thread, then gathers each page's groups.
  const settledThreads = (input.sortSettled ?? sortSettledThreads)(settled);
  const otherWorkspacesThreads =
    otherWorkspaces.length === 0
      ? EMPTY_THREADS
      : sortActiveThreadsByOrderKey(otherWorkspaces, undefined, visibleThreads);
  const hiddenThreads =
    hidden.length === 0
      ? EMPTY_THREADS
      : sortActiveThreadsByOrderKey(hidden, undefined, visibleThreads);
  // Read before grouping: listing groups first can put a later wake on the first row.
  const earliestThreadSnoozeWakeAt =
    snoozedByWake.find((thread) => thread.snoozedUntil != null)?.snoozedUntil ?? null;
  const earliestMailboxSnoozeWakeAt =
    !autoReturnMailboxSnoozed && mailboxSnoozedEntries.length > 0
      ? (mailboxSnoozedEntries[0]?.snooze.snoozedUntil ?? null)
      : null;
  const nextSnoozeWakeAt =
    earliestThreadSnoozeWakeAt !== null && earliestMailboxSnoozeWakeAt !== null
      ? Date.parse(earliestMailboxSnoozeWakeAt) < Date.parse(earliestThreadSnoozeWakeAt)
        ? earliestMailboxSnoozeWakeAt
        : earliestThreadSnoozeWakeAt
      : (earliestThreadSnoozeWakeAt ?? earliestMailboxSnoozeWakeAt);

  return {
    visibleThreads,
    pinnedThreads,
    activeThreads,
    workingThreads,
    notSettledThreads,
    mailboxSnoozedThreads: heldMailboxSnoozedThreads,
    snoozedThreads,
    settledThreads,
    otherWorkspacesThreads,
    hiddenThreads,
    searchableThreads: [
      ...pinnedThreads,
      ...activeThreads,
      ...workingThreads,
      ...notSettledThreads,
      ...snoozedThreads,
      ...settledThreads,
      ...otherWorkspacesThreads,
      ...hiddenThreads,
    ],
    nextSnoozeWakeAt,
  };
}

function pushToSection<T>(
  section: ThreadListSection,
  thread: T,
  pinned: T[],
  active: T[],
  working: T[],
  notSettled: T[],
  snoozed: T[],
  settled: T[],
  otherWorkspaces: T[],
  hidden: T[],
): void {
  switch (section) {
    case "pinned":
      pinned.push(thread);
      break;
    case "active":
      active.push(thread);
      break;
    case "working":
      working.push(thread);
      break;
    case "notSettled":
      notSettled.push(thread);
      break;
    case "snoozed":
      snoozed.push(thread);
      break;
    case "settled":
      settled.push(thread);
      break;
    case "otherWorkspaces":
      otherWorkspaces.push(thread);
      break;
    case "hidden":
      hidden.push(thread);
      break;
  }
}

function routeThreadOnly<T extends Pick<EnvironmentThreadShell, "environmentId" | "id">>(
  threads: readonly T[],
  routeThreadKey: string | null,
): readonly T[] {
  if (routeThreadKey === null) return EMPTY_THREADS;
  const routeThread = threads.find(
    (thread) => scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)) === routeThreadKey,
  );
  return routeThread === undefined ? EMPTY_THREADS : [routeThread];
}

export interface DeriveThreadListShelvesInput<
  T extends Pick<EnvironmentThreadShell, "environmentId" | "id">,
> {
  readonly workingThreads: readonly T[];
  readonly notSettledThreads?: readonly T[] | undefined;
  readonly snoozedThreads: readonly T[];
  readonly settledThreads: readonly T[];
  readonly otherWorkspacesThreads?: readonly T[] | undefined;
  readonly hiddenThreads?: readonly T[] | undefined;
  readonly workingShelfExpanded: boolean;
  readonly notSettledShelfExpanded?: boolean | undefined;
  readonly snoozedShelfExpanded: boolean;
  readonly settledShelfExpanded: boolean;
  readonly otherWorkspacesShelfExpanded?: boolean | undefined;
  readonly hiddenShelfExpanded?: boolean | undefined;
  readonly hideWorkingShelf?: boolean | undefined;
  readonly workingRouteThreadKey: string | null;
  readonly parkedRouteThreadKey: string | null;
  readonly settledLimit: number;
  readonly isListedSettled?: ((thread: T) => boolean) | undefined;
  readonly unloadedSettledCount?: number | undefined;
}

export interface DerivedThreadListShelves<T> {
  readonly listedSettledThreads: readonly T[];
  readonly visibleSettledThreads: readonly T[];
  readonly renderedSettledThreads: readonly T[];
  readonly visibleNotSettledThreads: readonly T[];
  readonly visibleSnoozedThreads: readonly T[];
  readonly visibleWorkingThreads: readonly T[];
  readonly visibleOtherWorkspacesThreads: readonly T[];
  readonly visibleHiddenThreads: readonly T[];
  readonly workingCount: number;
  readonly notSettledCount: number;
  readonly snoozedCount: number;
  readonly settledCount: number;
  readonly otherWorkspacesCount: number;
  readonly hiddenCount: number;
  readonly hiddenSettledCount: number;
}

export function deriveThreadListShelves<
  T extends Pick<EnvironmentThreadShell, "environmentId" | "id" | "group">,
>(input: DeriveThreadListShelvesInput<T>): DerivedThreadListShelves<T> {
  const notSettledThreads = input.notSettledThreads ?? EMPTY_THREADS;
  const otherWorkspacesThreads = input.otherWorkspacesThreads ?? EMPTY_THREADS;
  const hiddenThreads = input.hiddenThreads ?? EMPTY_THREADS;
  const listedSettledThreads =
    input.isListedSettled === undefined
      ? input.settledThreads
      : input.settledThreads.filter(input.isListedSettled);
  const settledCount = input.settledThreads.length + (input.unloadedSettledCount ?? 0);
  // The limit counts threads in settled order, so a large group fills a page and loads no further.
  // Older members sort below the rows already shown, so they never push one off the page.
  const limited =
    listedSettledThreads.length > input.settledLimit
      ? listedSettledThreads.slice(0, input.settledLimit)
      : listedSettledThreads;
  const routeSettled =
    input.parkedRouteThreadKey === null ||
    limited.some(
      (thread) =>
        scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)) ===
        input.parkedRouteThreadKey,
    )
      ? undefined
      : input.settledThreads.find(
          (thread) =>
            scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)) ===
            input.parkedRouteThreadKey,
        );
  const pagedSettled = routeSettled === undefined ? limited : [...limited, routeSettled];
  // A group's shown members list together under one heading, at its newest member's place.
  const visibleSettledThreads = adjacentGroupMembers(
    pagedSettled.length === input.settledThreads.length ? input.settledThreads : pagedSettled,
  );
  const renderedSettledThreads = input.settledShelfExpanded
    ? visibleSettledThreads
    : routeThreadOnly(visibleSettledThreads, input.parkedRouteThreadKey);
  const visibleNotSettledThreads =
    input.notSettledShelfExpanded === true
      ? notSettledThreads
      : routeThreadOnly(notSettledThreads, input.parkedRouteThreadKey);
  const visibleSnoozedThreads = input.snoozedShelfExpanded
    ? input.snoozedThreads
    : routeThreadOnly(input.snoozedThreads, input.parkedRouteThreadKey);
  const routeWorkingThreads = routeThreadOnly(input.workingThreads, input.workingRouteThreadKey);
  const visibleWorkingThreads =
    input.hideWorkingShelf === true
      ? routeWorkingThreads
      : input.workingShelfExpanded
        ? input.workingThreads
        : routeWorkingThreads;
  const visibleOtherWorkspacesThreads =
    input.otherWorkspacesShelfExpanded === true
      ? otherWorkspacesThreads
      : routeThreadOnly(otherWorkspacesThreads, input.parkedRouteThreadKey);
  const visibleHiddenThreads =
    input.hiddenShelfExpanded === true
      ? hiddenThreads
      : routeThreadOnly(hiddenThreads, input.parkedRouteThreadKey);

  return {
    listedSettledThreads,
    visibleSettledThreads,
    renderedSettledThreads,
    visibleNotSettledThreads,
    visibleSnoozedThreads,
    visibleWorkingThreads,
    visibleOtherWorkspacesThreads,
    visibleHiddenThreads,
    workingCount:
      input.hideWorkingShelf === true ? routeWorkingThreads.length : input.workingThreads.length,
    notSettledCount: notSettledThreads.length,
    snoozedCount: input.snoozedThreads.length,
    settledCount,
    otherWorkspacesCount: otherWorkspacesThreads.length,
    hiddenCount: hiddenThreads.length,
    hiddenSettledCount: Math.max(0, settledCount - visibleSettledThreads.length),
  };
}

/** Message matches by `threadSearchMatchKey`, best first; `leads` marks `leadFor`. */
export type ThreadListMessageMatches = ReadonlyMap<string, { readonly leads?: boolean }>;

export interface ThreadListSearchOptions<T> {
  readonly projectTitleOf?: (thread: T) => string | null | undefined;
  readonly environmentLabelOf?: (thread: T) => string | null | undefined;
  readonly titleLimit?: number;
}

/**
 * Thread list search results: title, branch, project, environment, and pull
 * request matches ranked as the command palette ranks them, then threads listed
 * only because their messages match (`contentMatches`), in `messageMatches` order. The one
 * that leads goes above threads matched only by project or environment name, as in the palette.
 */
export function searchThreadList<
  T extends ThreadSearchShell & {
    readonly environmentId: EnvironmentId;
    readonly id: ThreadId;
  },
>(
  threads: readonly T[],
  query: string,
  messageMatches: ThreadListMessageMatches = NO_MESSAGE_MATCHES,
  // oxlint-disable-next-line effecttsgo/global-date -- Search recency uses wall-clock time outside an Effect runtime.
  now = Date.now(),
  searchOptions?: ThreadListSearchOptions<T>,
): { readonly results: ReadonlyArray<T>; readonly contentMatches: ReadonlyArray<T> } {
  const normalizedQuery = foldSearchQuery(query);
  if (normalizedQuery.length === 0) return { results: [], contentMatches: [] };
  const rankedTitles = rankSearchItems(threads, (thread, options) =>
    scoreThreadSearch(
      normalizedQuery,
      threadSearchSubject(
        thread,
        searchOptions?.projectTitleOf?.(thread) ?? null,
        searchOptions?.environmentLabelOf?.(thread),
      ),
      now,
      {
        ...options,
        picks: false,
      },
    ),
  );
  // Apply any title cap before excluding title matches from contentMatches so overflow message hits stay reachable.
  const titleMatches =
    searchOptions?.titleLimit === undefined
      ? rankedTitles
      : rankedTitles.slice(0, searchOptions.titleLimit);
  const listed = new Set(titleMatches.map(({ item }) => item));
  // In the order the server ranked their messages, as the palette lists them.
  const threadByKey = new Map(
    threads.map((thread) => [
      threadSearchMatchKey({ environmentId: thread.environmentId, threadId: thread.id }),
      thread,
    ]),
  );
  let lead: T | undefined;
  const contentMatches = [...messageMatches].flatMap(([key, { leads }]) => {
    const thread = threadByKey.get(key);
    if (leads) lead = thread;
    return thread && !listed.has(thread) ? [thread] : [];
  });
  const rows = [...titleMatches.map(({ item }) => item), ...contentMatches];
  if (lead === undefined) return { results: rows, contentMatches };
  const byName = new Set(
    titleMatches.flatMap(({ item, match }) => (match.contextOnly ? [item] : [])),
  );
  const results = insertLead(rows, lead, (thread) => byName.has(thread));
  // A title one typo away lists the lead too. Moved up for its messages, it shows one.
  return results !== rows && listed.has(lead)
    ? { results, contentMatches: [lead, ...contentMatches] }
    : { results, contentMatches };
}

/**
 * Whether a message match may lead a thread list (`nextShownOrder`'s `canLead`): not one for the
 * open thread, nor for a thread the list already shows for its title, links, project or environment.
 */
export function canLeadThreadList(input: {
  readonly match: EnvironmentThreadSearchMatch | undefined;
  readonly subject: ThreadSearchSubject | undefined;
  readonly openThreadKey: string | null;
  readonly query: string;
  readonly now: number;
}): boolean {
  const { match, subject } = input;
  return (
    match !== undefined &&
    subject !== undefined &&
    isMessageWordMatch(match.quality) &&
    scopedThreadKey(scopeThreadRef(match.environmentId, match.threadId)) !== input.openThreadKey &&
    scoreThreadSearch(foldSearchQuery(input.query), subject, input.now, { picks: false }) === null
  );
}

/** The thread list's older-settled scope per environment: its scoped projects, or every project. */
export function resolveOlderSettledScopes(input: {
  readonly environmentIds: ReadonlyArray<EnvironmentId>;
  readonly scopedProjectKeys?: ReadonlySet<string> | null | undefined;
  readonly projectRefs?:
    | ReadonlyArray<{
        readonly environmentId: EnvironmentId;
        readonly projectId: ProjectId;
      }>
    | null
    | undefined;
  readonly workspaceId?: T3WorkspaceProfileId | null | undefined;
}): ReadonlyArray<OlderSettledScope> {
  const {
    environmentIds,
    scopedProjectKeys = null,
    projectRefs = null,
    workspaceId = null,
  } = input;
  const workspaceField = workspaceId !== null ? { workspaceId } : {};
  if (scopedProjectKeys === null && projectRefs === null) {
    return environmentIds.map((environmentId) => ({
      environmentId,
      projectIds: null,
      ...workspaceField,
    }));
  }
  return environmentIds.flatMap((environmentId): ReadonlyArray<OlderSettledScope> => {
    const projectIds =
      projectRefs !== null
        ? projectRefs.flatMap((ref) => (ref.environmentId === environmentId ? [ref.projectId] : []))
        : (() => {
            const prefix = `${environmentId}:`;
            return [...scopedProjectKeys!].flatMap((key) =>
              key.startsWith(prefix) ? [ProjectId.make(key.slice(prefix.length))] : [],
            );
          })();
    return projectIds.length === 0 ? [] : [{ environmentId, projectIds, ...workspaceField }];
  });
}

export * from "./threadListLayout.ts";
export * from "./threadViews.ts";
