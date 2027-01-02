import {
  foldSearchQuery,
  rankSearchItems,
  scoreSearchTerms,
  scoreThreadSearch,
  threadRecentUse,
  type SearchRange,
} from "@t3tools/shared/paletteSearch";
import type { ThreadView, ThreadViewPinMode } from "@t3tools/contracts/threadViews";
import { isThreadPinnedWithConfig } from "@t3tools/client-runtime/state/thread-list";
import { mSource, msg } from "gt-react";
import type { ReactNode } from "react";
import type { MessageResolver } from "../i18n/messages";
import type { CommandPaletteActionItem, CommandPaletteGroup } from "./CommandPalette.logic";

const QUICK_THREAD_SEARCH_RECENT_LIMIT = 20;
const QUICK_THREAD_SEARCH_TITLE_LIMIT = 50;
export const QUICK_THREAD_SEARCH_STALE_SETTLED_MS = 7 * 24 * 60 * 60 * 1000;

export const QUICK_THREAD_SEARCH_PENALTIES = {
  outsideViewProject: 2_000,
  settled: 10_000,
  hiddenInView: 15_000,
  archived: 20_000,
  otherWorkspace: 50_000,
} as const;

export interface QuickThreadSearchViewContext {
  readonly projectKeys: ReadonlySet<string> | null;
  readonly hiddenThreadKeys: ReadonlySet<string>;
  readonly pinMode?: ThreadViewPinMode | undefined;
  readonly pinnedThreadKeys?: ReadonlySet<string> | null | undefined;
  readonly unpinnedThreadKeys?: ReadonlySet<string> | undefined;
  readonly settledThreadKeys?: ReadonlySet<string>;
  readonly archivedThreadKeys?: ReadonlySet<string>;
  readonly otherWorkspaceThreadKeys?: ReadonlySet<string>;
  readonly sentFromLabelByThreadKey?: ReadonlyMap<string, string>;
}

export interface QuickThreadSearchGroupsResult {
  readonly groups: CommandPaletteGroup[];
  readonly titleRangesByValue: ReadonlyMap<string, ReadonlyArray<SearchRange>>;
}

export function buildQuickThreadSearchViewItems(
  input: {
    readonly views: ReadonlyArray<ThreadView>;
    readonly activeViewId: string;
    readonly renderIcon: (view: ThreadView) => ReactNode;
    readonly onSelectView: (viewId: string) => void | Promise<void>;
  },
  resolve: MessageResolver = mSource,
): CommandPaletteActionItem[] {
  return input.views.map((view) => {
    const isActive = view.id === input.activeViewId;
    const modeLabel =
      view.mode === "mailbox" ? resolve(msg("Mailbox view")) : resolve(msg("Thread view"));
    const description = isActive ? `${modeLabel} · ${resolve(msg("Current view"))}` : modeLabel;
    return {
      kind: "action",
      value: `view:${view.id}`,
      title: view.name,
      description,
      searchTerms: [view.name, modeLabel, "view", ...(view.mode === "mailbox" ? ["mailbox"] : [])],
      icon: input.renderIcon(view),
      checked: isActive,
      secondary: isActive,
      run: async () => {
        await input.onSelectView(view.id);
      },
    };
  });
}

function threadKeyForItem(item: CommandPaletteActionItem): string {
  if (item.threadRef) {
    return `${item.threadRef.environmentId}:${item.threadRef.threadId}`;
  }
  return item.value.startsWith("thread:") ? item.value.slice("thread:".length) : item.value;
}

/**
 * Returns true when a thread result is settled and its last interaction
 * (`latestRun?.completedAt ?? updatedAt`) is older than 1 week (7 days) relative to `now`.
 */
export function isStaleSettledQuickSearchThread(
  item: CommandPaletteActionItem,
  now: number,
  viewContext?: QuickThreadSearchViewContext,
): boolean {
  const isSettled =
    item.threadSearch?.settled === true ||
    (viewContext?.settledThreadKeys?.has(threadKeyForItem(item)) ?? false);
  if (!isSettled) return false;
  const lastInteractionMs =
    item.lastInteractionAt !== undefined
      ? item.lastInteractionAt === null
        ? Number.NaN
        : Date.parse(item.lastInteractionAt)
      : (item.threadSearch?.activityAt ?? Number.NaN);
  if (!Number.isFinite(lastInteractionMs)) return false;
  return now - lastInteractionMs > QUICK_THREAD_SEARCH_STALE_SETTLED_MS;
}

function withQuickSearchMetadata(
  item: CommandPaletteActionItem,
  now: number,
  viewContext: QuickThreadSearchViewContext | undefined,
): CommandPaletteActionItem {
  const key = threadKeyForItem(item);
  const staleSettled = isStaleSettledQuickSearchThread(item, now, viewContext);
  const isOtherWorkspace =
    item.otherWorkspace === true || (viewContext?.otherWorkspaceThreadKeys?.has(key) ?? false);
  const sentFromLabel = item.sentFromLabel ?? viewContext?.sentFromLabelByThreadKey?.get(key);
  const nextStaleSettled = staleSettled || item.staleSettled === true ? staleSettled : undefined;
  if (
    nextStaleSettled === item.staleSettled &&
    (isOtherWorkspace ? item.otherWorkspace === true : true) &&
    sentFromLabel === item.sentFromLabel
  ) {
    return item;
  }
  return {
    ...item,
    ...(nextStaleSettled !== undefined ? { staleSettled: nextStaleSettled } : {}),
    ...(isOtherWorkspace ? { otherWorkspace: true } : {}),
    ...(sentFromLabel ? { sentFromLabel } : {}),
  };
}

function classifyThreadForView(
  item: CommandPaletteActionItem,
  viewContext: QuickThreadSearchViewContext | undefined,
): {
  readonly isOtherWorkspace: boolean;
  readonly isArchived: boolean;
  readonly isHiddenInView: boolean;
  readonly isSettled: boolean;
  readonly isPenalized: boolean;
  readonly outsideViewProject: boolean;
  readonly penalty: number;
} {
  const key = threadKeyForItem(item);
  const isOtherWorkspace =
    item.otherWorkspace === true || (viewContext?.otherWorkspaceThreadKeys?.has(key) ?? false);
  const isArchived =
    item.archived === true ||
    isOtherWorkspace ||
    (viewContext?.archivedThreadKeys?.has(key) ?? false);
  const isHiddenInView = viewContext?.hiddenThreadKeys.has(key) ?? false;
  const isSettled =
    item.threadSearch?.settled === true || (viewContext?.settledThreadKeys?.has(key) ?? false);
  const outsideViewProject =
    viewContext?.projectKeys != null &&
    item.projectKey !== undefined &&
    !viewContext.projectKeys.has(item.projectKey);
  const penalty =
    (isOtherWorkspace ? QUICK_THREAD_SEARCH_PENALTIES.otherWorkspace : 0) +
    (isArchived ? QUICK_THREAD_SEARCH_PENALTIES.archived : 0) +
    (isHiddenInView ? QUICK_THREAD_SEARCH_PENALTIES.hiddenInView : 0) +
    (isSettled ? QUICK_THREAD_SEARCH_PENALTIES.settled : 0) +
    (outsideViewProject ? QUICK_THREAD_SEARCH_PENALTIES.outsideViewProject : 0);
  return {
    isOtherWorkspace,
    isArchived,
    isHiddenInView,
    isSettled,
    isPenalized: isOtherWorkspace || isArchived || isHiddenInView || isSettled,
    outsideViewProject,
    penalty,
  };
}

/**
 * Ranks views and threads for quick search: matches views by name, penalizes hidden/settled/archived
 * threads, and ranks direct title hits ahead of metadata and message hits.
 */
export function buildQuickThreadSearchGroups(
  input: {
    readonly threadItems: ReadonlyArray<CommandPaletteActionItem>;
    readonly threadMessageItems: ReadonlyArray<CommandPaletteActionItem>;
    readonly viewItems?: ReadonlyArray<CommandPaletteActionItem>;
    readonly viewContext?: QuickThreadSearchViewContext;
    readonly query: string;
    readonly activeThreadValue?: string | null;
    readonly now?: number;
  },
  resolve: MessageResolver = mSource,
): QuickThreadSearchGroupsResult {
  const normalizedQuery = foldSearchQuery(input.query);
  const titleRangesByValue = new Map<string, ReadonlyArray<SearchRange>>();
  const viewItems = input.viewItems ?? [];
  const viewContext = input.viewContext;
  const now = input.now ?? Date.now();

  if (normalizedQuery.length === 0) {
    const nonArchivedCandidates = input.threadItems.filter((item) => {
      if (item.value === (input.activeThreadValue ?? null)) return false;
      const status = classifyThreadForView(item, viewContext);
      return !status.isOtherWorkspace && !status.isArchived && !status.isHiddenInView;
    });
    const ownWorkspaceCandidates = input.threadItems.filter((item) => {
      if (item.value === (input.activeThreadValue ?? null)) return false;
      return !classifyThreadForView(item, viewContext).isOtherWorkspace;
    });
    const fallbackCandidates = input.threadItems.filter(
      (item) => item.value !== (input.activeThreadValue ?? null),
    );
    const pool =
      nonArchivedCandidates.length > 0
        ? nonArchivedCandidates
        : ownWorkspaceCandidates.length > 0
          ? ownWorkspaceCandidates
          : fallbackCandidates.length > 0
            ? fallbackCandidates
            : input.threadItems;
    const recent = pool
      .toSorted((left, right) => {
        const leftStatus = classifyThreadForView(left, viewContext);
        const rightStatus = classifyThreadForView(right, viewContext);
        return (
          Number(leftStatus.isOtherWorkspace) - Number(rightStatus.isOtherWorkspace) ||
          Number(leftStatus.isPenalized) - Number(rightStatus.isPenalized) ||
          Number(leftStatus.outsideViewProject) - Number(rightStatus.outsideViewProject) ||
          (right.threadSearch ? threadRecentUse(right.threadSearch) : 0) -
            (left.threadSearch ? threadRecentUse(left.threadSearch) : 0)
        );
      })
      .slice(0, QUICK_THREAD_SEARCH_RECENT_LIMIT)
      .map((item) => withQuickSearchMetadata(item, now, viewContext));

    const groups: CommandPaletteGroup[] = [];
    if (recent.length > 0) {
      groups.push({
        value: "recent-threads",
        label: resolve(msg("Recent Threads")),
        items: recent,
      });
    }
    // Only show the Views section on empty query once the user has defined custom views.
    if (viewItems.length > 1) {
      groups.push({
        value: "views",
        label: resolve(msg("Views")),
        items: viewItems,
      });
    }
    return { groups, titleRangesByValue };
  }

  const matchedViews =
    viewItems.length === 0
      ? []
      : rankSearchItems(viewItems, (item, options) => {
          const title = typeof item.title === "string" ? item.title : item.searchTitle;
          const terms =
            title !== undefined && title !== item.searchTerms[0]
              ? [title, ...item.searchTerms]
              : item.searchTerms;
          return scoreSearchTerms(normalizedQuery, terms, options);
        })
          .toSorted(
            (left, right) =>
              Number(left.item.secondary ?? false) - Number(right.item.secondary ?? false) ||
              right.match.score - left.match.score,
          )
          .map(({ item, match }) => {
            if (match.ranges.length > 0) {
              titleRangesByValue.set(item.value, match.ranges);
            }
            return item;
          });

  const ranked = rankSearchItems(input.threadItems, (item, options) => {
    if (!item.threadSearch) return null;
    const subject =
      viewContext && viewContext.pinMode !== undefined && viewContext.pinMode !== "same_as_default"
        ? (() => {
            const pinnedInView = isThreadPinnedWithConfig(
              item.threadSearch.pinned ? "pinned" : null,
              threadKeyForItem(item),
              viewContext,
            );
            return pinnedInView === item.threadSearch.pinned
              ? item.threadSearch
              : { ...item.threadSearch, pinned: pinnedInView };
          })()
        : item.threadSearch;
    const base = scoreThreadSearch(normalizedQuery, subject, now, options);
    if (!base) return null;
    const classification = classifyThreadForView(item, viewContext);
    return {
      ...base,
      score: base.score - classification.penalty,
    };
  });

  // Prioritize the active workspace's own threads strictly ahead of other workspaces' threads;
  // within the same workspace, heavily penalized threads (hidden in current view, settled,
  // archived) sort strictly behind unpenalized matches.
  const ordered = ranked.toSorted((left, right) => {
    const leftStatus = classifyThreadForView(left.item, viewContext);
    const rightStatus = classifyThreadForView(right.item, viewContext);
    return (
      Number(leftStatus.isOtherWorkspace) - Number(rightStatus.isOtherWorkspace) ||
      Number(leftStatus.isPenalized) - Number(rightStatus.isPenalized) ||
      Number(right.match.ranges.length > 0) - Number(left.match.ranges.length > 0) ||
      Number(leftStatus.outsideViewProject) - Number(rightStatus.outsideViewProject) ||
      right.match.score - left.match.score ||
      Number(left.item.secondary ?? false) - Number(right.item.secondary ?? false)
    );
  });

  const threadMatches: Array<CommandPaletteActionItem> = [];
  for (const { item, match } of ordered) {
    if (threadMatches.length >= QUICK_THREAD_SEARCH_TITLE_LIMIT) {
      break;
    }
    const decoratedItem = withQuickSearchMetadata(item, now, viewContext);
    if (match.ranges.length > 0) {
      titleRangesByValue.set(decoratedItem.value, match.ranges);
      threadMatches.push(decoratedItem);
    } else {
      const matchHint = match.explain?.();
      threadMatches.push(matchHint ? { ...decoratedItem, matchHint } : decoratedItem);
    }
  }

  const listed = new Set(threadMatches.map((item) => item.value));
  const messageMatches = input.threadMessageItems
    .filter((item) => !listed.has(item.value))
    .toSorted((left, right) => {
      const leftStatus = classifyThreadForView(left, viewContext);
      const rightStatus = classifyThreadForView(right, viewContext);
      return (
        Number(leftStatus.isOtherWorkspace) - Number(rightStatus.isOtherWorkspace) ||
        Number(leftStatus.isPenalized) - Number(rightStatus.isPenalized) ||
        Number(leftStatus.outsideViewProject) - Number(rightStatus.outsideViewProject)
      );
    })
    .map((item) => withQuickSearchMetadata(item, now, viewContext));

  const groups: CommandPaletteGroup[] = [];
  if (matchedViews.length > 0) {
    groups.push({
      value: "views",
      label: resolve(msg("Views")),
      items: matchedViews,
    });
  }
  if (threadMatches.length > 0) {
    groups.push({
      value: "threads-search",
      label: resolve(msg("Threads")),
      items: threadMatches,
    });
  }
  if (messageMatches.length > 0) {
    groups.push({
      value: "threads-messages",
      label: resolve(msg("In messages")),
      items: messageMatches,
    });
  }

  return { groups, titleRangesByValue };
}
