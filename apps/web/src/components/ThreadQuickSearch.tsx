import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { splitSearchText, type SearchRange } from "@t3tools/shared/paletteSearch";
import type { LegendListRef } from "@legendapp/list/react";
import { useAtomValue } from "@effect/atom-react";
import { T, useGT, useMessages } from "gt-react";
import { useDeferredValue, useRef, useState, type KeyboardEvent } from "react";

import { useHandleNewThread } from "../hooks/useHandleNewThread";
import { primaryServerKeybindingsAtom } from "../state/server";
import {
  buildCommandPaletteRows,
  findHighlightedCommandPaletteItem,
  type CommandPaletteActionItem,
  type CommandPaletteSubmenuItem,
} from "./CommandPalette.logic";
import { CommandPaletteContent } from "./CommandPaletteContent";
import {
  CommandPaletteVirtualizedResults,
  createPaletteHighlight,
  scrollCommandPaletteRowIntoView,
} from "./CommandPaletteResults";
import {
  CommandPaletteThreadQueryContext,
  useCommandPaletteThreadItems,
} from "./CommandPaletteThreadItems";
import { buildQuickThreadSearchGroups } from "./ThreadQuickSearch.logic";
import { stackedThreadToast, toastManager } from "./ui/toast";

interface ThreadQuickSearchProps {
  readonly setOpen: (open: boolean) => void;
}

function HighlightedThreadTitle(props: {
  readonly text: string;
  readonly ranges: ReadonlyArray<SearchRange>;
}) {
  if (props.ranges.length === 0) return props.text;
  return splitSearchText(props.text, props.ranges).map((part) =>
    part.highlighted ? (
      <mark className="bg-transparent font-semibold text-foreground" key={part.start}>
        {part.text}
      </mark>
    ) : (
      part.text
    ),
  );
}

export function ThreadQuickSearch(props: ThreadQuickSearchProps) {
  const { setOpen } = props;
  const gt = useGT();
  const messages = useMessages();
  const [query, setQuery] = useState("");
  const deferredQuery = useDeferredValue(query);
  const [highlight] = useState(createPaletteHighlight);
  const setHighlightedItemValue = (value: string | null) => highlight.setState({ value });
  const [interactedSearchQuery, setInteractedSearchQuery] = useState<string | null>(null);
  const resultListRef = useRef<LegendListRef | null>(null);
  const keybindings = useAtomValue(primaryServerKeybindingsAtom);
  const { activeThread } = useHandleNewThread();

  const [previousQuery, setPreviousQuery] = useState(deferredQuery);
  if (previousQuery !== deferredQuery) {
    setPreviousQuery(deferredQuery);
    if (interactedSearchQuery !== null) {
      setInteractedSearchQuery(null);
    }
  }

  const { threadItems, threadMessageItems, now, isSearchPending, isSearchFailed } =
    useCommandPaletteThreadItems({
      activeThread: activeThread ?? null,
      threadSearchQuery: deferredQuery,
      hasInteractedWithResults:
        deferredQuery.trim().length > 0 && interactedSearchQuery === deferredQuery,
    });

  const activeThreadValue = activeThread
    ? `thread:${activeThread.environmentId}:${activeThread.id}`
    : null;

  const { groups: rawGroups, titleRangesByValue } = buildQuickThreadSearchGroups(
    {
      threadItems,
      threadMessageItems,
      query: deferredQuery,
      activeThreadValue,
      now,
    },
    messages,
  );

  const displayedGroups = rawGroups.map((group) => {
    if (group.value !== "threads-search") return group;
    return {
      ...group,
      items: group.items.map((item) => {
        const ranges = titleRangesByValue.get(item.value);
        if (!ranges || ranges.length === 0 || typeof item.title !== "string") return item;
        return {
          ...item,
          searchTitle: item.title,
          title: <HighlightedThreadTitle text={item.title} ranges={ranges} />,
        };
      }),
    };
  });

  const resultRows = buildCommandPaletteRows(displayedGroups);

  function executeItem(item: CommandPaletteActionItem | CommandPaletteSubmenuItem): void {
    if (item.disabled || item.kind !== "action") return;
    if (!item.keepOpen) {
      setOpen(false);
    }
    void item.run().catch((error: unknown) => {
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Unable to run command`,
          description: thrownErrorMessage(error, messages) ?? gt`An unexpected error occurred.`,
        }),
      );
    });
  }

  function handleKeyDown(event: KeyboardEvent<HTMLInputElement>): void {
    if (event.shiftKey && (event.key === "Home" || event.key === "End")) {
      // Base UI's list navigation would cancel these; they extend the text selection.
      (event as typeof event & { preventBaseUIHandler?: () => void }).preventBaseUIHandler?.();
      return;
    }

    if (event.ctrlKey || event.shiftKey || event.altKey || event.metaKey) return;

    // Virtualization may unmount the highlighted row; handle Enter directly instead of Base UI's click.
    if (event.key === "Enter" && !event.nativeEvent.isComposing && event.keyCode !== 229) {
      const highlightedItemValue = highlight.getState().value;
      const activeItemValue =
        highlightedItemValue !== null && resultRows.itemValues.includes(highlightedItemValue)
          ? highlightedItemValue
          : (resultRows.itemValues[0] ?? null);
      const highlightedItem = findHighlightedCommandPaletteItem(displayedGroups, activeItemValue);
      if (highlightedItem) {
        (event as typeof event & { preventBaseUIHandler?: () => void }).preventBaseUIHandler?.();
        event.preventDefault();
        event.stopPropagation();
        executeItem(highlightedItem);
      }
    }
  }

  const isSearching = deferredQuery.trim().length > 0;
  const emptyStateMessage = isSearchPending
    ? gt`Searching thread messages…`
    : isSearchFailed
      ? gt`Couldn't search thread messages.`
      : isSearching
        ? gt`No threads found`
        : gt`No threads yet`;

  const footerTrailing = isSearchPending ? (
    <span className="text-muted-foreground text-xs">
      <T>Searching messages…</T>
    </span>
  ) : null;

  return (
    <CommandPaletteContent
      aria-label={gt`Search threads`}
      autoHighlight="always"
      footerActionLabel={gt`Open thread`}
      footerTrailing={footerTrailing}
      inputProps={{
        placeholder: gt`Search threads`,
        onKeyDown: handleKeyDown,
      }}
      mode="none"
      items={resultRows.itemValues}
      panelSize="tall-list"
      testId="thread-quick-search"
      virtualized
      onItemHighlighted={(value, eventDetails) => {
        setHighlightedItemValue(typeof value === "string" ? value : null);
        if (
          (eventDetails.reason === "keyboard" || eventDetails.reason === "pointer") &&
          deferredQuery.trim().length > 0
        ) {
          setInteractedSearchQuery(deferredQuery);
        }
        const rowIndex = resultRows.rowIndexByItemIndex[eventDetails.index];
        if (eventDetails.reason === "keyboard" && rowIndex !== undefined) {
          scrollCommandPaletteRowIntoView(
            resultListRef.current,
            rowIndex,
            eventDetails.index === 0,
          );
        }
      }}
      onValueChange={(nextQuery) => {
        setHighlightedItemValue(null);
        setQuery(nextQuery);
      }}
      value={query}
    >
      <CommandPaletteThreadQueryContext value={deferredQuery}>
        <CommandPaletteVirtualizedResults
          rows={resultRows.rows}
          listRef={resultListRef}
          highlight={highlight}
          highlightsFirstRow
          isActionsOnly={false}
          keybindings={keybindings}
          onExecuteItem={executeItem}
          emptyStateMessage={emptyStateMessage}
        />
      </CommandPaletteThreadQueryContext>
    </CommandPaletteContent>
  );
}
