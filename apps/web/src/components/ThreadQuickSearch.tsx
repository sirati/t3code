import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { presentThreadShell } from "@t3tools/client-runtime/state/shell";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  resolveEffectivePinMode,
  threadViewHiddenKeysSet,
  threadViewPinnedKeysSet,
  threadViewProjectKeysSet,
  threadViewUnpinnedKeysSet,
} from "@t3tools/client-runtime/state/thread-list";
import { threadSearchSubject } from "@t3tools/client-runtime/state/thread-search";
import { splitSearchText, type SearchRange } from "@t3tools/shared/paletteSearch";
import type { LegendListRef } from "@legendapp/list/react";
import { useAtomValue } from "@effect/atom-react";
import { useNavigate } from "@tanstack/react-router";
import { T, useGT, useMessages } from "gt-react";
import { ArchiveIcon, InboxIcon, LayersIcon } from "lucide-react";
import { useDeferredValue, useRef, useState, type KeyboardEvent } from "react";

import { useHandleNewThread } from "../hooks/useHandleNewThread";
import { useThreadViews } from "../hooks/useThreadViews";
import { useWorkspaceProfiles } from "../hooks/useWorkspaceProfiles";
import { useArchivedThreadSnapshots } from "../lib/archivedThreadsState";
import { useConnectedEnvironmentIds } from "../state/environments";
import { primaryServerKeybindingsAtom } from "../state/server";
import { buildThreadRouteParams } from "../threadRoutes";
import {
  buildCommandPaletteRows,
  findHighlightedCommandPaletteItem,
  ITEM_ICON_CLASS,
  type CommandPaletteActionItem,
  type CommandPaletteSubmenuItem,
} from "./CommandPalette.logic";
import { CommandPaletteContent } from "./CommandPaletteContent";
import { useProjectLookups } from "./CommandPaletteLookups";
import {
  CommandPaletteVirtualizedResults,
  scrollCommandPaletteRowIntoView,
} from "./CommandPaletteResults";
import {
  CommandPaletteThreadQueryContext,
  useCommandPaletteThreadItems,
} from "./CommandPaletteThreadItems";
import {
  buildQuickThreadSearchGroups,
  buildQuickThreadSearchViewItems,
} from "./ThreadQuickSearch.logic";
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
  const [highlightedItemValue, setHighlightedItemValue] = useState<string | null>(null);
  const [interactedSearchQuery, setInteractedSearchQuery] = useState<string | null>(null);
  const resultListRef = useRef<LegendListRef | null>(null);
  const keybindings = useAtomValue(primaryServerKeybindingsAtom);
  const navigate = useNavigate();
  const { activeThread } = useHandleNewThread();
  const { views, activeView, selectView } = useThreadViews();
  const { activeWorkspaceId, getThreadStates, isThreadSeenByActiveWorkspace, getSentFromLabel } =
    useWorkspaceProfiles();
  const connectedEnvironmentIds = useConnectedEnvironmentIds();
  const { projectByKey } = useProjectLookups();
  const isSearchingQuery = deferredQuery.trim().length > 0;
  const archivedSnapshots = useArchivedThreadSnapshots(
    isSearchingQuery ? connectedEnvironmentIds : [],
  );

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

  const archivedThreadItems: CommandPaletteActionItem[] = isSearchingQuery
    ? archivedSnapshots.snapshots.flatMap(({ environmentId, snapshot }) =>
        snapshot.threads.map((rawThread): CommandPaletteActionItem => {
          const shell = presentThreadShell(environmentId, rawThread);
          const projectKey = `${environmentId}:${shell.projectId}`;
          const project = projectByKey.get(projectKey);
          const projectTitle = project?.isScratch ? null : (project?.title ?? null);
          return {
            kind: "action",
            value: `thread:${environmentId}:${shell.id}`,
            threadRef: { environmentId, threadId: shell.id },
            projectKey,
            archived: true,
            lastInteractionAt: shell.latestRun?.completedAt ?? shell.updatedAt,
            title: shell.title,
            description: projectTitle ? `${projectTitle} · ${gt`Archived`}` : gt`Archived`,
            descriptionBelow: true,
            searchTerms: [shell.title],
            threadSearch: threadSearchSubject(shell, projectTitle, null),
            icon: <ArchiveIcon className={ITEM_ICON_CLASS} />,
            run: async () => {
              await navigate({
                to: "/$environmentId/$threadId",
                params: buildThreadRouteParams(scopeThreadRef(environmentId, shell.id)),
              });
            },
          };
        }),
      )
    : [];

  const liveValues = new Set(threadItems.map((item) => item.value));
  const combinedThreadItems =
    archivedThreadItems.length === 0
      ? threadItems
      : [...threadItems, ...archivedThreadItems.filter((item) => !liveValues.has(item.value))];

  const settledThreadKeys = new Set<string>();
  const archivedThreadKeys = new Set<string>();
  const otherWorkspaceThreadKeys = new Set<string>();
  const sentFromLabelByThreadKey = new Map<string, string>();
  for (const item of combinedThreadItems) {
    if (!item.threadRef) continue;
    const key = `${item.threadRef.environmentId}:${item.threadRef.threadId}`;
    const ref = { environmentId: item.threadRef.environmentId, id: item.threadRef.threadId };
    if (!isThreadSeenByActiveWorkspace(ref)) {
      otherWorkspaceThreadKeys.add(key);
      archivedThreadKeys.add(key);
      const sentFrom = getSentFromLabel(ref);
      if (sentFrom) {
        sentFromLabelByThreadKey.set(key, sentFrom);
      }
      continue;
    }
    const states = getThreadStates(item.threadRef.environmentId, item.threadRef.threadId);
    const myState = states.find((entry) => entry.workspaceId === activeWorkspaceId);
    if (myState?.settledAt !== null && myState?.settledAt !== undefined) {
      settledThreadKeys.add(key);
    }
    if (myState?.archivedAt !== null && myState?.archivedAt !== undefined) {
      archivedThreadKeys.add(key);
    }
  }

  const viewItems = buildQuickThreadSearchViewItems(
    {
      views,
      activeViewId: activeView.id,
      renderIcon: (view) =>
        view.mode === "mailbox" ? (
          <InboxIcon className={ITEM_ICON_CLASS} />
        ) : (
          <LayersIcon className={ITEM_ICON_CLASS} />
        ),
      onSelectView: (viewId) => {
        selectView(viewId);
      },
    },
    messages,
  );

  const { groups: rawGroups, titleRangesByValue } = buildQuickThreadSearchGroups(
    {
      threadItems: combinedThreadItems,
      threadMessageItems,
      viewItems,
      viewContext: {
        projectKeys: threadViewProjectKeysSet(activeView),
        hiddenThreadKeys: threadViewHiddenKeysSet(activeView),
        pinMode: resolveEffectivePinMode(activeView),
        pinnedThreadKeys: threadViewPinnedKeysSet(activeView),
        unpinnedThreadKeys: threadViewUnpinnedKeysSet(activeView),
        settledThreadKeys,
        archivedThreadKeys,
        otherWorkspaceThreadKeys,
        sentFromLabelByThreadKey,
      },
      query: deferredQuery,
      activeThreadValue,
      now,
    },
    messages,
  );

  const displayedGroups = rawGroups.map((group) => {
    if (group.value !== "threads-search" && group.value !== "views") return group;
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
  const firstItemValue = resultRows.itemValues[0] ?? null;
  const activeItemValue =
    highlightedItemValue !== null && resultRows.itemValues.includes(highlightedItemValue)
      ? highlightedItemValue
      : firstItemValue;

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
          highlightedItemValue={activeItemValue}
          isActionsOnly={false}
          keybindings={keybindings}
          onExecuteItem={executeItem}
          emptyStateMessage={emptyStateMessage}
        />
      </CommandPaletteThreadQueryContext>
    </CommandPaletteContent>
  );
}
