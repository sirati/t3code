import {
  foldSearchQuery,
  rankSearchItems,
  scoreThreadSearch,
  threadRecentUse,
  type SearchRange,
} from "@t3tools/shared/paletteSearch";
import { mSource, msg } from "gt-react";
import type { MessageResolver } from "../i18n/messages";
import type { CommandPaletteActionItem, CommandPaletteGroup } from "./CommandPalette.logic";

const QUICK_THREAD_SEARCH_RECENT_LIMIT = 20;
const QUICK_THREAD_SEARCH_TITLE_LIMIT = 50;

export interface QuickThreadSearchGroupsResult {
  readonly groups: CommandPaletteGroup[];
  readonly titleRangesByValue: ReadonlyMap<string, ReadonlyArray<SearchRange>>;
}

/**
 * Ranks threads for the JetBrains-style quick thread search overlay.
 * Direct thread title matches always come first, followed by thread metadata matches
 * (branch, project, PR, ID), and only after that transcript/message matches.
 */
export function buildQuickThreadSearchGroups(
  input: {
    readonly threadItems: ReadonlyArray<CommandPaletteActionItem>;
    readonly threadMessageItems: ReadonlyArray<CommandPaletteActionItem>;
    readonly query: string;
    readonly activeThreadValue?: string | null;
    readonly now?: number;
  },
  resolve: MessageResolver = mSource,
): QuickThreadSearchGroupsResult {
  const normalizedQuery = foldSearchQuery(input.query);
  const titleRangesByValue = new Map<string, ReadonlyArray<SearchRange>>();

  if (normalizedQuery.length === 0) {
    const candidates = input.threadItems.filter(
      (item) => item.value !== (input.activeThreadValue ?? null),
    );
    const pool = candidates.length > 0 ? candidates : input.threadItems;
    const recent = pool
      .toSorted(
        (left, right) =>
          (right.threadSearch ? threadRecentUse(right.threadSearch) : 0) -
          (left.threadSearch ? threadRecentUse(left.threadSearch) : 0),
      )
      .slice(0, QUICK_THREAD_SEARCH_RECENT_LIMIT);

    return {
      groups:
        recent.length > 0
          ? [{ value: "recent-threads", label: resolve(msg("Recent Threads")), items: recent }]
          : [],
      titleRangesByValue,
    };
  }

  const now = input.now ?? Date.now();
  const ranked = rankSearchItems(input.threadItems, (item, options) => {
    if (!item.threadSearch) return null;
    return scoreThreadSearch(normalizedQuery, item.threadSearch, now, options);
  });

  // Separate direct title matches from secondary-field (project, branch, PR) matches so
  // threads whose title matches always rank strictly ahead of everything else.
  const directTitleMatches: Array<CommandPaletteActionItem> = [];
  const metadataMatches: Array<CommandPaletteActionItem> = [];
  const ordered = ranked.toSorted(
    (left, right) =>
      Number(right.match.ranges.length > 0) - Number(left.match.ranges.length > 0) ||
      Number(left.item.secondary ?? false) - Number(right.item.secondary ?? false),
  );

  for (const { item, match } of ordered) {
    if (directTitleMatches.length + metadataMatches.length >= QUICK_THREAD_SEARCH_TITLE_LIMIT) {
      break;
    }
    if (match.ranges.length > 0) {
      titleRangesByValue.set(item.value, match.ranges);
      directTitleMatches.push(item);
    } else {
      const matchHint = match.explain?.();
      metadataMatches.push(matchHint ? { ...item, matchHint } : item);
    }
  }

  const threadMatches = [...directTitleMatches, ...metadataMatches];
  const listed = new Set(threadMatches.map((item) => item.value));
  const messageMatches = input.threadMessageItems.filter((item) => !listed.has(item.value));

  const groups: CommandPaletteGroup[] = [];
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
