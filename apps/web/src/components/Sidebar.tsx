import { isEditableFocused } from "../lib/editableFocus";
import { isScopedSelectAllEvent } from "../lib/selectAll";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { type M, msg, T, useGT, useMessages, plural, part } from "gt-react";
import { useSearchQueryHistoryStore } from "../searchQueryHistoryStore";
import { attachSidebarTree } from "../lib/sidebarTree";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedProjectRef, ScopedThreadRef } from "@t3tools/contracts/environment";
import type { ContextMenuSource } from "@t3tools/contracts/ipc";
import type { ThreadGroup } from "@t3tools/contracts/orchestrationV2";
import { isThreadUrgentInMailbox, type UrgentThreadMap } from "@t3tools/contracts/userMessage";
import {
  dropThreadContext,
  endThreadContextDrag,
  moveThreadContextDrag as moveThreadContextDragGhost,
} from "./chat/threadContextDrag";
import { discardComposerDraft } from "../lib/discardComposerDraft";
import { requestCustomSnooze } from "./customSnoozeDialogStore";
import { useAtomValue } from "@effect/atom-react";
import * as Option from "effect/Option";
import * as Atom from "effect/reactivity/Atom";
import * as Schema from "effect/Schema";
import {
  DndContext,
  useSensor,
  useSensors,
  type AutoScrollOptions,
  type DragEndEvent,
  type DragOverEvent,
  type DragStartEvent,
  type Modifier,
} from "@dnd-kit/core";
import { SortableContext } from "@dnd-kit/sortable";
import { restrictToFirstScrollableAncestor, restrictToVerticalAxis } from "@dnd-kit/modifiers";
import {
  canSnooze,
  effectiveSnoozed,
  threadWokeAt,
} from "@t3tools/client-runtime/state/thread-settled";
import {
  asLaunchingThread,
  createInboxReturnTracker,
  inboxActiveOrder,
  isThreadWorking,
} from "@t3tools/client-runtime/state/thread-inbox";
import {
  createMailboxThreadPrefetcher,
  isEnvironmentReadyForMailboxPrefetch,
  mailboxPrefetchOutcomeFromSaveResult,
  selectMailboxPrefetchTargets,
  type MailboxThreadPrefetcher,
} from "@t3tools/client-runtime/state/mailbox-prefetch";
import {
  collectMailboxAdvanceCandidates,
  collectMailboxQueueThreads,
  createMemoizedSettledThreadSorter,
  deriveThreadListShelves,
  isThreadHiddenInView,
  isThreadPinnedInView,
  isViewGroupingEnabled,
  isViewPinningEnabled,
  partitionThreadList,
  PROJECT_FOLDER_PREVIEW_COUNT,
  projectThreadsForViewGroups,
  resolveEffectiveGroupMode,
  resolveEffectivePinMode,
  resolveEffectiveWorkingVisibility,
  resolveOlderSettledScopes,
  canLeadThreadList,
  resolveThreadGroupInView,
  searchThreadList,
  threadGroupSnoozeTargets,
  THREAD_LIST_SETTLED_INITIAL_COUNT,
  THREAD_LIST_SETTLED_PAGE_COUNT,
  threadViewHiddenKeysSet,
  threadViewPinnedKeysSet,
  threadViewProjectKeysSet,
  threadViewUnpinnedKeysSet,
  usesDefaultViewGroups,
  usesDefaultViewPins,
} from "@t3tools/client-runtime/state/thread-list";
import { availableSelectedKeys } from "@t3tools/client-runtime/state/thread-selection";
import {
  planBulkThreadWorkspaceVisibilityChange,
  resolveExplicitSendSourceWorkspaceId,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { activeSortKeys, sortSettledThreads } from "@t3tools/client-runtime/state/thread-sort";
import {
  pinnedThreadsByGroup,
  threadGroupDestinations,
  threadGroupPinTargets,
} from "@t3tools/client-runtime/state/thread-groups";
import {
  groupProjectIdsByEnvironment,
  leadFor,
  nextShownOrder,
  threadSearchMatchKey,
  threadSearchSubject,
  type ShownOrder,
} from "@t3tools/client-runtime/state/thread-search";
import { foldSearchQuery, rankMessageMatches } from "@t3tools/shared/paletteSearch";
import { findForMessageMatch, openThreadFindOnQuery } from "./chat/threadFindStore";
import {
  threadRuntimeCanArchive,
  type EnvironmentThreadShell,
} from "@t3tools/client-runtime/state/models";
import { hasUnseenCompletion } from "@t3tools/client-runtime/state/thread-status";
import {
  parseScopedThreadKey,
  scopeProjectRef,
  scopeThreadRef,
  scopedThreadKey,
} from "@t3tools/client-runtime/environment";
import { isListedThreadLineage } from "@t3tools/contracts/orchestrationV2";
import type {
  MailboxQueueDeferral,
  ThreadView,
  ThreadViewGroupAssignment,
  ThreadViewGroupMode,
  ThreadViewMailboxSnooze,
  ThreadViewPinMode,
  ThreadViewPinnedBehavior,
} from "@t3tools/contracts/threadViews";
import { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import { presentThreadShell } from "@t3tools/client-runtime/state/shell";
import { resolveListedAncestorThreadRef } from "@t3tools/client-runtime/state/threads";

import { ChevronDownIcon, ListFilterIcon, PlusIcon, XIcon } from "lucide-react";
import {
  memo,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  useSyncExternalStore,
  type CSSProperties,
  type KeyboardEvent as ReactKeyboardEvent,
  type MouseEvent as ReactMouseEvent,
  type ReactNode,
} from "react";
import { flushSync } from "react-dom";
import { useStore } from "zustand";
import { type AnyRouter, type HistoryState, useMatches, useRouter } from "@tanstack/react-router";

import {
  isAtomCommandInterrupted,
  runAtomCommand,
  settlePromise,
  squashAtomCommandFailure,
  type AtomCommandResult,
} from "@t3tools/client-runtime/state/runtime";
import { isElectron } from "../env";
import {
  resolveShortcutCommand,
  shortcutLabelForCommand,
  threadJumpCommandForIndex,
  threadJumpIndexFromCommand,
  threadTraversalDirectionFromCommand,
} from "../keybindings";
import { isModelPickerOpen } from "../modelPickerVisibility";
import { isMacPlatform } from "~/lib/utils";
import { readLocalApi } from "../localApi";
import { configuredHostedAppUrl } from "../hostedPairing";
import { useSidebarPendingFileDropStore } from "../sidebarPendingFileDropStore";
import { SidebarFolderDrop } from "./sidebar/SidebarFolderDrop";
import {
  pickableProjectGroups,
  projectDisplayNamesByKey,
  selectProjectGroupingSettings,
} from "@t3tools/client-runtime/state/project-grouping";
import {
  buildSidebarProjectPickerEntries,
  projectGroupsSpanEnvironments,
  resolveSidebarProjectScope,
  filterSidebarProjectScopeKeysByEnvironment,
  createSidebarProjectScopeKeyResolver,
  getSidebarProjectSettingsKey,
  type SidebarProjectSnapshot,
} from "../sidebarProjectGrouping";
import { resolveProjectExpanded, useUiStateStore } from "../uiStateStore";
import {
  getThreadKeysToDeselectAfterDelete,
  useThreadSelectionStore,
} from "../threadSelectionStore";
import {
  canTurnThreadIntoProject,
  useMarkThreadVisited,
  useThreadActions,
} from "../hooks/useThreadActions";
import {
  captainMenuState,
  captainOfMenu,
  groupThreadsFor,
  linkedCaptainOf,
} from "@t3tools/client-runtime/state/captain";
import {
  captainRefOf,
  readCaptainClaims,
  readCaptains,
  readCaptainsFor,
  threadRefsOf,
  useMoveToCaptain,
} from "../hooks/useMoveToCaptain";
import { useSetThreadCaptain } from "../hooks/useSetThreadCaptain";
import { useHandleNewThread } from "../hooks/useHandleNewThread";
import { newThreadOnBranch } from "../hooks/useThreadActionMenu";
import { useProjectPin } from "../hooks/useProjectGroupUpdate";
import { useSidebarProjectGroups } from "../hooks/useSidebarProjectGroups";
import { isCommandPaletteOpen, openCommandPalette } from "../commandPaletteBus";
import {
  registerAdvanceToNextMailboxThread,
  registerAdvanceToNextThread,
} from "../advanceToNextThread";
import { useThreadViews } from "../hooks/useThreadViews";
import { isWebEnvironmentConnectedForMailbox } from "../state/threadViews";
import { useWorkspaceProfiles } from "../hooks/useWorkspaceProfiles";
import { useArchivedThreadSnapshots } from "../lib/archivedThreadsState";
import {
  readActiveWorkspaceForEnvironment,
  readBulkThreadWorkspaceMenuEntries,
  readShouldLabelArchiveEverywhere,
  readThreadVisibleWorkspaceIds,
  readThreadWorkspaceMenuEntries,
  setThreadWorkspaceVisibilityImperative,
} from "../state/workspaceProfiles";
import { registerSettleAndAdvance, registerSnoozeAndAdvance } from "../settleAndAdvance";
import { resolveThreadActionProjectRef, startNewThreadFromContext } from "../lib/chatThreadActions";
import { readNewThreadProjectRef } from "../lib/newThreadProject";
import { useClientSettings } from "../hooks/useSettings";
import { useCopyToClipboard } from "../hooks/useCopyToClipboard";
import { useLocalStorage } from "../hooks/useLocalStorage";
import {
  useEnvironmentIdentities,
  useConnectedEnvironmentIds,
  useEnvironmentMachines,
  usePrimaryEnvironmentId,
} from "../state/environments";
import {
  readThreadShell,
  useAllEnvironmentProjectSnapshotsReady,
  useDelegatedUnderParent,
  useProjects,
  useServerConfigEnvironmentIds,
  useQuietThreadShells,
  readEnvironmentCaptainsEnabled,
  readEnvironmentThreadGroupsEnabled,
} from "../state/entities";
import { usePagePanelRef } from "../state/pagePanel";
import { environmentPresentations } from "../state/presentation";
import { deriveProviderEntriesByEnvironment } from "../providerInstances";
import { primaryServerKeybindingsAtom, urgentThreadsAtom } from "../state/server";
import { environmentProjects, projectIconFallbacksByKeyAtom } from "../state/projects";
import {
  isEnvironmentThreadWarm,
  isLatestPendingTriage,
  setPrefetchedEnvironmentThreads,
  threadEnvironment,
} from "../state/threads";
import { useOlderSettledShelf, useOlderSettledShelfGrowth } from "../state/olderSettledShelf";
import { useThreadSearch } from "../state/queries";
import { threadTriagePermitted, useOrchestrationCommand } from "../state/use-orchestration-command";
import {
  readEnvironmentScope,
  useEnvironmentScope,
  useEnvironmentsWithScope,
} from "../state/session";
import { appAtomRegistry } from "../rpc/atomRegistry";
import { canShareWithGuestAtom } from "./chat/guestShareAvailability";
import { openGuestShareDialog } from "./chat/guestShareDialogState";
import { threadCanStartHandoff } from "@t3tools/client-runtime/state/peerLinks";
import { canMoveThreadWorkspace, openThreadWorkspaceDialog } from "../state/threadWorkspace";
import { openThreadHandoffDialog, readCanMoveThreads } from "../state/threadHandoff";
import {
  buildThreadRouteParams,
  resolveActiveThreadRouteRef,
  resolveThreadRouteTarget,
} from "../threadRoutes";
import type { SidebarThreadSummary } from "../types";
import { resolveSidebarRowLayout } from "./sidebar/sidebarRowLayout";
import { cn } from "~/lib/utils";
import {
  buildDraftActionMenuItems,
  buildCaptainMoveItems,
  buildGroupMenuItems,
  buildShowInWorkspaceMenuItem,
  buildSidebarThreadMenuItems,
  canMarkLatestRunUnread,
  joinMenuGroups,
  isThreadTriageAction,
  threadActionRequiresOperate,
} from "./threadActionMenu.logic";
import { closeThreadPopout, isThreadPoppedOut, threadPopoutsSupported } from "../threadPopoutStore";
import { popOutThread } from "../threadPopoutActions";
import {
  applySidebarThreadDrop,
  groupSidebarThreadsByProject,
  sidebarFolderExpansionKeys,
  buildBulkHideFromViewContextMenuItems,
  buildBulkPinContextMenuItem,
  buildBulkTitleRegenerationContextMenuItem,
  buildBulkUnpinContextMenuItem,
  deleteSelectedThreadEntries,
  isSidebarNestedLinkClick,
  isTrailingDoubleClick,
  orderItemsByPreferredIds,
  planSidebarGroupMove,
  planSidebarThreadDrop,
  resolveAdjacentThreadId,
  resolveSidebarSweepKeys,
  resolveSidebarDropTarget,
  resolveSidebarDropVerb,
  resolveSidebarReorderableThreadKeys,
  resolveThreadLastVisitedAt,
  shouldCreateNewThreadInCurrentProject,
  resolveScopedNewThreadProjectRef,
  shouldNavigateAfterThreadPark,
  sidebarListItemId,
  sidebarThreadKeyAtY,
  useSnoozeWakeClock,
  threadShortcutContext,
  useThreadJumpHintsVisible,
  type SidebarListItem,
  type SidebarSection,
} from "./Sidebar.logic";
import {
  createSidebarCollisionDetection,
  createSidebarSortingStrategy,
  isOverMoveTarget,
  restingBox,
  restrictBelowSidebarLabel,
  restrictCarriedRowsToScrollContent,
} from "./Sidebar.drag";
import { SidebarPointerSensor } from "./Sidebar.pointer";
import { createSidebarListMotion } from "./Sidebar.motion";
import { createSidebarShiftGuard } from "./Sidebar.shiftGuard";
import { pickSnoozePreset, resolveSnoozePresets, type SnoozePreset } from "./Sidebar.snooze";
import { useStableCallback } from "../hooks/useStableCallback";
import {
  resolveSidebarRouteReveal,
  type SidebarRouteReveal,
  useActiveRowReveal,
} from "./sidebar/routeReveal";
import { stackedThreadToast, toastManager } from "./ui/toast";
import { titleRegenerationToast } from "./threadTitleRegenerationToast";
import { copyThreadReference } from "../lib/copyThreadReference";
import { threadChipCopyTarget } from "@t3tools/client-runtime/thread-reference";
import { blockConfirmationShortcut, isInsideKeybindingCapture } from "../shortcuts/dispatcher";
import { Button } from "./ui/button";
import { SharedTooltipTrigger } from "./ui/shared-tooltip";
import { SidebarContent, SidebarGroup, useSidebarMobile } from "./ui/sidebar";
import {
  joinableGroups,
  openThreadGroupDialog,
  ungrouped,
  useSetThreadGroups,
} from "./ThreadGroupDialog";
import {
  outlineGroupId,
  outlineSection,
  SidebarThreadGroup,
  useSidebarOutlines,
} from "./sidebar/SidebarThreadGroup";
import { SidebarChromeFooter, SidebarChromeHeader } from "./sidebar/SidebarChrome";
import { isSidebarUtilityPage } from "./sidebar/mainAppLocation";
import { onNavigationBlocked } from "../lib/navigationBlockers";
import { restoreFocusOnThreadReenter } from "../lib/terminalFocus";
import { SidebarThreadHeader } from "./sidebar/SidebarThreadHeader";
import { SidebarProjectScopeMenu } from "./sidebar/SidebarProjectScopeMenu";
import {
  composerDraftHasUserContent,
  DraftId,
  useComposerDraftStore,
  usePromotingDraftThreadKeys,
} from "../composerDraftStore";
import { useComposerHandleContext } from "../composerHandleContext";
import { selectThreadTerminalUiState, useTerminalUiStateStore } from "../terminalUiStateStore";
import { useShownThreadRouteTarget } from "../hooks/useShownThreadRouteTarget";
import {
  activeSearchResultIndex,
  createSearchHighlight,
  SidebarRecentSearches,
  SidebarThreadSearchResults,
} from "./sidebar/SidebarSearchResults";
import {
  SortableThreadRow,
  type SidebarProviderEntry,
  type SidebarSweepAction,
} from "./sidebar/SidebarThreadRow";
import {
  draftTerminalLabel,
  SidebarDraftBlock,
  useDraftTerminalLabels,
  useSidebarDrafts,
} from "./sidebar/SidebarDraftBlock";
import {
  SidebarProjectFolderHeader,
  sidebarFolderRowId,
} from "./sidebar/SidebarProjectFolderHeader";
import {
  SidebarDragBoundary,
  SidebarSectionHeader,
  SidebarSectionPlaceholder,
} from "./sidebar/SidebarListMarkers";

declare module "@tanstack/react-router" {
  interface HistoryState {
    sidebarFileDropId?: string;
  }
}

let nextFileDropNavigationId = 0;

function sameSidebarProviderEntries(
  left: ReadonlyMap<string, SidebarProviderEntry>,
  right: ReadonlyMap<string, SidebarProviderEntry>,
): boolean {
  if (left.size !== right.size) return false;
  for (const [instanceId, entry] of right) {
    const other = left.get(instanceId);
    if (
      other === undefined ||
      other.driverKind !== entry.driverKind ||
      other.enabled !== entry.enabled ||
      other.displayName !== entry.displayName ||
      other.initials !== entry.initials ||
      other.accentColor !== entry.accentColor ||
      other.acpRegistryAgentId !== entry.acpRegistryAgentId ||
      other.acpRegistryIconUrl !== entry.acpRegistryIconUrl ||
      other.models !== entry.models
    ) {
      return false;
    }
  }
  return true;
}

// Resolve providers per environment because default instance ids collide across environments.
export const sidebarProviderEntriesAtom = Atom.make((get) => {
  const providersByEnvironment = get(environmentPresentations.providersByEnvironmentAtom);
  const derived = deriveProviderEntriesByEnvironment(
    [...get(environmentPresentations.serverConfigsAtom)].map(
      ([environmentId, config]) =>
        [environmentId, providersByEnvironment.get(environmentId) ?? [], config.settings] as const,
    ),
  );
  const previous = Option.getOrNull(
    get.self<ReadonlyMap<string, ReadonlyMap<string, SidebarProviderEntry>>>(),
  );
  const next = new Map<string, ReadonlyMap<string, SidebarProviderEntry>>();
  let changed = previous === null || previous.size !== derived.size;
  for (const [environmentId, entries] of derived) {
    const prior = previous?.get(environmentId);
    if (prior !== undefined && sameSidebarProviderEntries(prior, entries)) {
      next.set(environmentId, prior);
    } else {
      next.set(environmentId, entries);
      changed = true;
    }
  }
  return !changed && previous !== null ? previous : next;
}).pipe(Atom.withLabel("sidebar-provider-entries"));

// Most sidebar renders, such as each environment's reconnect, leave a row's props unchanged.
const MemoSortableThreadRow = memo(SortableThreadRow);

// Rows call the strategy only while dragging, so between drags one fixed strategy keeps them still.
const IDLE_SORTING_STRATEGY = () => null;

// A new strategy changes SortableContext's value, which re-renders every row. React Compiler can't
// memoize one built in the sidebar body from the derived drag order, but it memoizes one built here.
function SidebarSortableContext({
  children,
  items,
  dragging,
  enabled,
  settledOrder,
  settledExpanded,
  settledVisibleCount,
  routeThreadKey,
  snoozedThreadCount,
}: Required<
  Omit<Parameters<typeof createSidebarSortingStrategy>[0], "cardHeight" | "slimHeight">
> & {
  dragging: boolean;
  children: ReactNode;
}) {
  const strategy = dragging
    ? createSidebarSortingStrategy({
        items,
        enabled,
        settledOrder,
        settledExpanded,
        settledVisibleCount,
        routeThreadKey,
        snoozedThreadCount,
      })
    : IDLE_SORTING_STRATEGY;
  return (
    <SortableContext items={items.map(sidebarListItemId)} strategy={strategy}>
      {children}
    </SortableContext>
  );
}

const EMPTY_PROVIDER_ENTRIES: ReadonlyMap<string, SidebarProviderEntry> = new Map();
const EMPTY_THREADS: readonly EnvironmentThreadShell[] = [];
const EMPTY_DRAFT_IDS: readonly DraftId[] = [];

const REVEAL_ROW_CLASS_NAME =
  "flex h-9 w-full cursor-pointer items-center gap-2.5 rounded-md px-2.5 text-left text-sm text-sidebar-muted-foreground hover:bg-sidebar-row-hover hover:text-sidebar-foreground aria-disabled:cursor-default";
const SETTLED_SHELF_EXPANDED_KEY = "t3code:sidebar:settled-expanded";
const OTHER_WORKSPACES_SHELF_EXPANDED_KEY = "t3code:sidebar:other-workspaces-expanded";
const SNOOZED_SHELF_EXPANDED_KEY = "t3code:sidebar:snoozed-expanded";
const WORKING_SHELF_EXPANDED_KEY = "t3code:sidebar:working-expanded";

const inboxReturns = createInboxReturnTracker();
const sortSettled = createMemoizedSettledThreadSorter<EnvironmentThreadShell>();

type SidebarOptimisticDrop = {
  readonly key: string;
  readonly sourceSection: SidebarSection;
  readonly section: "pinned" | "active" | "settled";
  readonly occurredAt: string;
  readonly clearsSnooze: boolean;
  readonly order: readonly string[] | null;
  readonly keysAtDrop: ReadonlyMap<string, string | null>;
  readonly assignedKeys: ReadonlyMap<string, string>;
  /** Set when the drop moves the thread to another group (`to`), or out of its group. */
  readonly group?: { readonly from: string | null; readonly to: ThreadGroup | null };
};

/** Stays in the section its rename began in, so a run or a settle does not take the typed title. */
interface SidebarRenamingRow {
  readonly key: string;
  readonly section: SidebarSection;
}

interface SidebarThreadPartitionInput {
  readonly threads: readonly EnvironmentThreadShell[];
  readonly scopedProjectKeys: ReadonlySet<string> | null;
  /** Tasks linked environments run for a listed thread; they show under it. */
  readonly delegatedUnderParent: ReadonlySet<string>;
  readonly serverConfigs: ReadonlySet<EnvironmentId>;
  readonly connectedEnvironmentIds: readonly EnvironmentId[];
  readonly optimisticDrop: SidebarOptimisticDrop | null;
  readonly renamingRow: SidebarRenamingRow | null;
  readonly workingShelfEnabled: boolean;
  readonly mailboxMode: boolean;
  readonly hiddenThreadKeys: ReadonlySet<string>;
  readonly otherWorkspaceThreadKeys: ReadonlySet<string>;
  readonly sentFromThreadKeys: ReadonlySet<string>;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly mailboxSnoozes: ReadonlyArray<ThreadViewMailboxSnooze>;
  readonly urgentThreads: UrgentThreadMap;
  readonly pinnedBehavior: ThreadViewPinnedBehavior;
  readonly pinMode: ThreadViewPinMode;
  readonly pinnedThreadKeys: ReadonlySet<string> | null;
  readonly unpinnedThreadKeys: ReadonlySet<string>;
  readonly pinnedThreadOrder: ReadonlyArray<string>;
  readonly groupMode: ThreadViewGroupMode;
  readonly viewThreadGroups: ReadonlyArray<ThreadViewGroupAssignment>;
  readonly ungroupedThreadKeys: ReadonlyArray<string>;
  /** Boring mode: folders list active threads by the user's latest message. */
  readonly sortActiveBySend: boolean;
  // Snooze wakes and the Working shelf's exit grace depend on the clock, so the
  // precise snooze-wake tick and the inbox tracker's expiry version are inputs:
  // a new key repartitions without waking the root on every wall-clock minute.
  readonly clockKey: string;
}

const EMPTY_ORDER_KEYS: ReadonlyMap<string, string | null> = new Map();
const EMPTY_REORDERABLE_KEYS: ReadonlySet<string> = new Set();

function deriveSidebarReorderKeys(input: {
  readonly enabled: boolean;
  readonly threads: readonly EnvironmentThreadShell[];
  readonly activeThreads: readonly EnvironmentThreadShell[];
  readonly visibleThreads: readonly EnvironmentThreadShell[];
  readonly workingShelfEnabled: boolean;
  readonly inboxReturnAt: (thread: EnvironmentThreadShell) => number | undefined;
  readonly draggableThreadKeys: ReadonlySet<string>;
  readonly threadByKey: ReadonlyMap<string, EnvironmentThreadShell>;
  readonly operableEnvironments: ReadonlySet<EnvironmentId>;
}) {
  if (!input.enabled) {
    return {
      pinnedKeysById: EMPTY_ORDER_KEYS,
      activeKeysById: EMPTY_ORDER_KEYS,
      reorderableKeys: EMPTY_REORDERABLE_KEYS,
    };
  }
  const pinnedKeysById = new Map(
    input.threads.map((thread) => [threadShellKey(thread), thread.pinOrderKey ?? null] as const),
  );
  const activeKeysById = new Map<string, string | null>(
    input.threads.map((thread) => [threadShellKey(thread), thread.activeOrderKey ?? null] as const),
  );
  for (const [thread, key] of activeSortKeys(
    input.activeThreads,
    input.workingShelfEnabled ? inboxActiveOrder(input.inboxReturnAt) : undefined,
    input.visibleThreads,
  )) {
    activeKeysById.set(threadShellKey(thread), key);
  }
  const reorderableKeys = new Set<string>();
  for (const key of input.draggableThreadKeys) {
    const thread = input.threadByKey.get(key);
    if (thread && input.operableEnvironments.has(thread.environmentId)) {
      reorderableKeys.add(key);
    }
  }
  return { pinnedKeysById, activeKeysById, reorderableKeys };
}

function scrollSidebarToTop(content: HTMLElement | null) {
  content?.closest("[data-slot=scroll-area-viewport]")?.scrollTo({ top: 0 });
}

function threadShellKey(thread: Pick<SidebarThreadSummary, "environmentId" | "id">): string {
  return scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
}

/** A selected thread can lose its row, as in a collapsed group. Bulk actions must leave it alone. */
function selectedListedThreadKeys(listedThreadKeys: readonly string[]): string[] {
  const { selectedThreadKeys } = useThreadSelectionStore.getState();
  return [...availableSelectedKeys(selectedThreadKeys, new Set(listedThreadKeys))];
}

const NO_DRAGGED_ORDER: readonly string[] = [];
function resolveDraggedSettledOrder(
  drag: { readonly activeKey: string; readonly occurredAt: string },
  threadByKey: ReadonlyMap<string, EnvironmentThreadShell>,
  settledThreads: readonly EnvironmentThreadShell[],
) {
  const thread = threadByKey.get(drag.activeKey);
  if (thread === undefined) return NO_DRAGGED_ORDER;
  return sortSettledThreads([
    ...settledThreads.filter((candidate) => threadShellKey(candidate) !== drag.activeKey),
    applySidebarThreadDrop(thread, "settled", drag.occurredAt),
  ]).map(threadShellKey);
}

function routeThreadOnly(
  threads: readonly EnvironmentThreadShell[],
  routeThreadKey: string | null,
): readonly EnvironmentThreadShell[] {
  if (routeThreadKey === null) return EMPTY_THREADS;
  const routeThread = threads.find((thread) => threadShellKey(thread) === routeThreadKey);
  return routeThread === undefined ? EMPTY_THREADS : [routeThread];
}

// Separate hooks cache maps independently of later Sidebar hooks and preserve dnd-kit inputs.
function useSidebarThreads(input: {
  readonly activeWorkspaceId: T3WorkspaceProfileId;
  readonly otherWorkspaceThreadKeys: ReadonlySet<string>;
  readonly sentFromThreadKeys: ReadonlySet<string>;
  readonly activeView: ThreadView;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly urgentThreads: UrgentThreadMap;
  readonly projectScopeKey: string | null;
  readonly scopedProjectKeys: ReadonlySet<string> | null;
  readonly serverConfigs: ReadonlySet<EnvironmentId>;
  readonly connectedEnvironmentIds: readonly EnvironmentId[];
  readonly optimisticDrop: SidebarOptimisticDrop | null;
  readonly renamingRow: SidebarRenamingRow | null;
  readonly threads: readonly EnvironmentThreadShell[];
  readonly delegatedUnderParent: ReadonlySet<string>;
  readonly routeRowThreadKey: string | null;
  readonly departingThreadKey: string | null;
  // Set in boring mode: the project groups to fold active threads into, in order.
  readonly folderGroups: readonly SidebarProjectSnapshot[] | null;
  // Keeps folders with no active threads, so a project the user filtered to or pinned can start one.
  readonly keepEmptyFolders: (group: SidebarProjectSnapshot) => boolean;
}) {
  const {
    activeWorkspaceId,
    otherWorkspaceThreadKeys,
    sentFromThreadKeys,
    activeView,
    mailboxQueueDeferrals,
    urgentThreads,
    projectScopeKey,
    scopedProjectKeys,
    serverConfigs,
    connectedEnvironmentIds,
    optimisticDrop,
    renamingRow,
    threads,
    delegatedUnderParent,
    routeRowThreadKey,
    departingThreadKey,
    folderGroups,
    keepEmptyFolders: keepEmpty,
  } = input;
  const shelfRouteThreadKey = routeRowThreadKey === departingThreadKey ? null : routeRowThreadKey;
  const mailboxMode = activeView.mode === "mailbox";
  const effectiveFolderGroups = mailboxMode ? null : folderGroups;
  const globalWorkingShelfEnabled = useClientSettings((s) => s.sidebarWorkingShelfEnabled);
  const workingVisibility = resolveEffectiveWorkingVisibility(
    activeView,
    globalWorkingShelfEnabled,
  );
  const hideWorkingShelf = workingVisibility === "hidden";
  // Folders already separate the work, so boring mode has no Working shelf.
  const workingShelfEnabled =
    mailboxMode || (workingVisibility !== "inline" && effectiveFolderGroups === null);
  const hiddenThreadKeys = threadViewHiddenKeysSet(activeView);
  const inboxReturnsVersion = useSyncExternalStore(
    inboxReturns.subscribe,
    inboxReturns.getSnapshot,
  );
  // Minute-quantized clocks would delay second-precise snooze wakes by up to a minute.
  const snoozeWakeClock = useSnoozeWakeClock(
    threads,
    mailboxMode && activeView.mailboxSnoozes.length > 0
      ? activeView.mailboxSnoozes.map((entry) => entry.snoozedUntil)
      : undefined,
  );
  const [settledShelfExpanded, setSettledShelfExpanded] = useLocalStorage(
    SETTLED_SHELF_EXPANDED_KEY,
    false,
    Schema.Boolean,
  );
  const [otherWorkspacesShelfExpanded, setOtherWorkspacesShelfExpanded] = useLocalStorage(
    OTHER_WORKSPACES_SHELF_EXPANDED_KEY,
    false,
    Schema.Boolean,
  );
  const [snoozedShelfExpanded, setSnoozedShelfExpanded] = useLocalStorage(
    SNOOZED_SHELF_EXPANDED_KEY,
    false,
    Schema.Boolean,
  );
  const [workingShelfExpanded, setWorkingShelfExpanded] = useLocalStorage(
    WORKING_SHELF_EXPANDED_KEY,
    false,
    Schema.Boolean,
  );
  // "Not Settled" and "Hidden" shelves start collapsed by default whenever entering a view.
  const [notSettledExpandedByView, setNotSettledExpandedByView] = useState<{
    readonly viewId: string;
    readonly expanded: boolean;
  }>({ viewId: activeView.id, expanded: false });
  const notSettledShelfExpanded =
    notSettledExpandedByView.viewId === activeView.id ? notSettledExpandedByView.expanded : false;
  const [hiddenExpandedByView, setHiddenExpandedByView] = useState<{
    readonly viewId: string;
    readonly expanded: boolean;
  }>({ viewId: activeView.id, expanded: false });
  const hiddenShelfExpanded =
    hiddenExpandedByView.viewId === activeView.id ? hiddenExpandedByView.expanded : false;
  // Shared with the old per-project sidebar, so folders keep their open state.
  const projectExpandedById = useUiStateStore((store) => store.projectExpandedById);
  const setProjectExpanded = useUiStateStore((store) => store.setProjectExpanded);
  const [showAllFolderKeys, setShowAllFolderKeys] = useState<ReadonlySet<string>>(() => new Set());
  const [settledTail, setSettledTail] = useState({
    scopeKey: projectScopeKey,
    count: THREAD_LIST_SETTLED_INITIAL_COUNT,
  });
  if (settledTail.scopeKey !== projectScopeKey) {
    setSettledTail({ scopeKey: projectScopeKey, count: THREAD_LIST_SETTLED_INITIAL_COUNT });
  }
  const settledVisibleCount =
    settledTail.scopeKey === projectScopeKey
      ? settledTail.count
      : THREAD_LIST_SETTLED_INITIAL_COUNT;

  const partition = partitionSidebarThreads({
    threads,
    scopedProjectKeys,
    delegatedUnderParent,
    serverConfigs,
    connectedEnvironmentIds,
    optimisticDrop,
    renamingRow,
    workingShelfEnabled,
    mailboxMode,
    hiddenThreadKeys,
    otherWorkspaceThreadKeys,
    sentFromThreadKeys,
    mailboxQueueDeferrals,
    mailboxSnoozes: activeView.mailboxSnoozes,
    urgentThreads,
    pinnedBehavior: activeView.pinnedBehavior,
    pinMode: resolveEffectivePinMode(activeView),
    pinnedThreadKeys: threadViewPinnedKeysSet(activeView),
    unpinnedThreadKeys: threadViewUnpinnedKeysSet(activeView),
    pinnedThreadOrder: activeView.pinnedThreadKeys,
    groupMode: resolveEffectiveGroupMode(activeView),
    viewThreadGroups: activeView.threadGroups,
    ungroupedThreadKeys: activeView.ungroupedThreadKeys,
    sortActiveBySend: effectiveFolderGroups !== null,
    clockKey: `${snoozeWakeClock}:${inboxReturnsVersion}`,
  });

  const {
    pinnedThreads,
    activeThreads,
    workingThreads,
    notSettledThreads,
    mailboxSnoozedThreads,
    snoozedThreads,
    settledThreads,
    otherWorkspacesThreads,
    hiddenThreads,
  } = partition;
  // Older settled threads load in pages; the shelf lists them only as far as they are loaded.
  const olderSettledShelf = useOlderSettledShelf({
    scopes: resolveOlderSettledScopes({
      environmentIds: [...serverConfigs.keys()],
      scopedProjectKeys,
      workspaceId: activeWorkspaceId,
    }),
    expanded: settledShelfExpanded,
    visibleCount: settledVisibleCount,
  });
  const activeWorkspaceVisibleThreads =
    otherWorkspaceThreadKeys.size === 0
      ? partition.visibleThreads
      : partition.visibleThreads.filter(
          (thread) => !otherWorkspaceThreadKeys.has(threadShellKey(thread)),
        );
  const shelves = deriveThreadListShelves({
    workingThreads,
    notSettledThreads,
    snoozedThreads,
    settledThreads,
    otherWorkspacesThreads,
    hiddenThreads,
    workingShelfExpanded,
    notSettledShelfExpanded,
    snoozedShelfExpanded,
    settledShelfExpanded,
    otherWorkspacesShelfExpanded,
    hiddenShelfExpanded,
    hideWorkingShelf,
    workingRouteThreadKey: routeRowThreadKey,
    parkedRouteThreadKey: shelfRouteThreadKey,
    settledLimit: settledVisibleCount,
    isListedSettled: olderSettledShelf.isListed,
    unloadedSettledCount: olderSettledShelf.unloadedCount(activeWorkspaceVisibleThreads),
  });
  const olderSettledFailed = useOlderSettledShelfGrowth(
    olderSettledShelf,
    shelves.listedSettledThreads,
  );
  const {
    settledCount,
    otherWorkspacesCount,
    hiddenSettledCount,
    renderedSettledThreads,
    visibleNotSettledThreads,
    visibleSnoozedThreads,
    visibleWorkingThreads,
    visibleOtherWorkspacesThreads,
    visibleHiddenThreads,
    workingCount,
  } = shelves;
  const projectFolders =
    effectiveFolderGroups === null
      ? null
      : groupSidebarThreadsByProject(effectiveFolderGroups, activeThreads, keepEmpty).map(
          (folder) => {
            const collapsed = !resolveProjectExpanded(
              projectExpandedById,
              sidebarFolderExpansionKeys(folder.group),
            );
            const showAll = !collapsed && showAllFolderKeys.has(folder.group.projectKey);
            // A closed folder previews nothing; either way the open thread stays listed.
            const previewCount = collapsed ? 0 : PROJECT_FOLDER_PREVIEW_COUNT;
            const tail = folder.threads.slice(previewCount);
            const hidden = tail.filter((thread) => threadShellKey(thread) !== routeRowThreadKey);
            const listsAll = showAll || hidden.length === 0;
            return {
              group: folder.group,
              collapsed,
              threads: listsAll
                ? folder.threads
                : [
                    ...folder.threads.slice(0, previewCount),
                    ...routeThreadOnly(tail, routeRowThreadKey),
                  ],
              hiddenThreads: listsAll ? EMPTY_THREADS : hidden,
              canShowLess: showAll && hidden.length > 0,
            };
          },
        );
  const orderedThreads = [
    ...pinnedThreads,
    ...(projectFolders === null
      ? activeThreads
      : projectFolders.flatMap((folder) => folder.threads)),
    ...visibleWorkingThreads,
    ...visibleNotSettledThreads,
    ...visibleSnoozedThreads,
    ...renderedSettledThreads,
    ...visibleOtherWorkspacesThreads,
    ...visibleHiddenThreads,
  ];
  const sectionByThreadKey = new Map<string, SidebarSection>();
  for (const [list, section] of [
    [pinnedThreads, "pinned"],
    [activeThreads, "active"],
    [workingThreads, "working"],
    [notSettledThreads, "notSettled"],
    [snoozedThreads, "snoozed"],
    [settledThreads, "settled"],
    [otherWorkspacesThreads, "otherWorkspaces"],
    [hiddenThreads, "hidden"],
  ] as const) {
    for (const thread of list) sectionByThreadKey.set(threadShellKey(thread), section);
  }
  return {
    ...partition,
    workingShelfEnabled,
    workingCount,
    hideWorkingShelf,
    threads,
    searchableThreads:
      optimisticDrop === null
        ? partition.searchableThreads
        : [
            ...pinnedThreads,
            ...activeThreads,
            ...workingThreads,
            ...notSettledThreads,
            ...snoozedThreads,
            ...settledThreads,
            ...otherWorkspacesThreads,
            ...hiddenThreads,
          ],
    settledVisibleCount,
    settledCount,
    otherWorkspacesCount,
    olderSettledShelf,
    olderSettledFailed,
    hiddenSettledCount,
    showMoreSettled: () =>
      setSettledTail((current) => ({
        scopeKey: current.scopeKey,
        count: current.count + THREAD_LIST_SETTLED_PAGE_COUNT,
      })),
    settledShelfExpanded,
    toggleSettledShelf: () => setSettledShelfExpanded((value) => !value),
    otherWorkspacesShelfExpanded,
    toggleOtherWorkspacesShelf: () => setOtherWorkspacesShelfExpanded((value) => !value),
    snoozedShelfExpanded,
    toggleSnoozedShelf: () => setSnoozedShelfExpanded((value) => !value),
    workingShelfExpanded,
    toggleWorkingShelf: () => setWorkingShelfExpanded((value) => !value),
    notSettledShelfExpanded,
    toggleNotSettledShelf: () =>
      setNotSettledExpandedByView((current) => ({
        viewId: activeView.id,
        expanded: current.viewId === activeView.id ? !current.expanded : true,
      })),
    hiddenShelfExpanded,
    toggleHiddenShelf: () =>
      setHiddenExpandedByView((current) => ({
        viewId: activeView.id,
        expanded: current.viewId === activeView.id ? !current.expanded : true,
      })),
    projectFolders,
    toggleProjectFolder: (group: SidebarProjectSnapshot) => {
      const keys = sidebarFolderExpansionKeys(group);
      setProjectExpanded(keys, !resolveProjectExpanded(projectExpandedById, keys));
    },
    toggleProjectFolderShowAll: (projectKey: string) =>
      setShowAllFolderKeys((current) => {
        const next = new Set(current);
        if (!next.delete(projectKey)) next.add(projectKey);
        return next;
      }),
    renderedSettledThreads,
    visibleNotSettledThreads,
    visibleSnoozedThreads,
    visibleWorkingThreads,
    visibleOtherWorkspacesThreads,
    visibleHiddenThreads,
    orderedThreadKeys: orderedThreads.map(threadShellKey),
    threadByKey: new Map(orderedThreads.map((thread) => [threadShellKey(thread), thread] as const)),
    settledThreadKeys: new Set(settledThreads.map(threadShellKey)),
    snoozedThreadKeys: new Set(snoozedThreads.map(threadShellKey)),
    sectionByThreadKey,
    mailboxSnoozedThreads,
    pinnedKeys: pinnedThreads.map(threadShellKey),
    activeKeys: activeThreads.map(threadShellKey),
  };
}

function partitionSidebarThreads(input: SidebarThreadPartitionInput) {
  const {
    threads,
    scopedProjectKeys,
    delegatedUnderParent,
    serverConfigs,
    optimisticDrop,
    renamingRow,
    workingShelfEnabled,
    mailboxMode,
    hiddenThreadKeys,
    otherWorkspaceThreadKeys,
    sentFromThreadKeys,
    mailboxQueueDeferrals,
    mailboxSnoozes,
    urgentThreads,
    pinnedBehavior,
    pinMode,
    pinnedThreadKeys,
    unpinnedThreadKeys,
    pinnedThreadOrder,
    groupMode,
    viewThreadGroups,
    ungroupedThreadKeys,
    sortActiveBySend,
  } = input;
  const preciseNow = new Date().toISOString();
  // Mailbox mode drops the 2s Working-shelf exit grace so completed threads enter the queue at once.
  const inboxObservation = inboxReturns.observe(
    workingShelfEnabled ? threads : null,
    mailboxMode ? { exitGraceMs: 0 } : undefined,
  );
  // Availability gates dragging only; sorting stays consistent across clients.
  const partition = partitionThreadList({
    threads,
    now: preciseNow,
    scopedProjectKeys,
    delegatedUnderParent,
    workingShelfEnabled,
    mailboxMode,
    hiddenThreadKeys,
    otherWorkspaceThreadKeys,
    sentFromThreadKeys,
    mailboxQueueDeferrals,
    mailboxSnoozes,
    urgentThreads,
    pinnedBehavior,
    pinMode,
    pinnedThreadKeys,
    unpinnedThreadKeys,
    pinnedThreadOrder,
    groupMode,
    viewThreadGroups,
    ungroupedThreadKeys,
    sortActiveBySend,
    isWorking: inboxObservation.isWorking,
    inboxReturnAt: inboxObservation.returnedAt,
    sortSettled,
    heldRow: renamingRow,
    overrideThread:
      optimisticDrop === null
        ? undefined
        : (thread, threadKey) => {
            if (optimisticDrop.key !== threadKey) {
              // A drop can pin a member of the thread's group. Hold it in Pinned until that lands.
              const orderKey = optimisticDrop.assignedKeys.get(threadKey);
              return optimisticDrop.section === "pinned" &&
                orderKey !== undefined &&
                thread.pinnedAt == null
                ? {
                    section: "pinned",
                    thread: {
                      ...thread,
                      pinnedAt: optimisticDrop.occurredAt,
                      pinOrderKey: orderKey,
                    },
                  }
                : null;
            }
            const projected = applySidebarThreadDrop(
              thread,
              optimisticDrop.section,
              optimisticDrop.occurredAt,
              optimisticDrop.assignedKeys.get(threadKey),
            );
            const grouped = optimisticDrop.group
              ? { ...projected, group: optimisticDrop.group.to }
              : projected;
            const section: SidebarSection =
              optimisticDrop.section === "pinned"
                ? "pinned"
                : optimisticDrop.section === "settled"
                  ? "settled"
                  : workingShelfEnabled &&
                      !grouped.group &&
                      !grouped.captain &&
                      isThreadWorking(projected)
                    ? "working"
                    : "active";
            return {
              section,
              thread: optimisticDrop.clearsSnooze
                ? grouped
                : { ...grouped, snoozedAt: thread.snoozedAt, snoozedUntil: thread.snoozedUntil },
            };
          },
  });
  const draggableThreadKeys = resolveSidebarReorderableThreadKeys({
    threads: partition.visibleThreads,
    serverConfigs,
    connectedEnvironmentIds: input.connectedEnvironmentIds,
  });
  return {
    pinnedThreads:
      optimisticDrop?.section !== "pinned" || optimisticDrop.order === null
        ? partition.pinnedThreads
        : orderItemsByPreferredIds({
            items: partition.pinnedThreads,
            preferredIds: optimisticDrop.order,
            getId: threadShellKey,
          }),
    draggableThreadKeys,
    activeThreads:
      optimisticDrop?.section !== "active" || optimisticDrop.order === null
        ? partition.activeThreads
        : orderItemsByPreferredIds({
            items: partition.activeThreads,
            preferredIds: optimisticDrop.order,
            getId: threadShellKey,
          }),
    workingThreads: partition.workingThreads,
    notSettledThreads: partition.notSettledThreads,
    mailboxSnoozedThreads: partition.mailboxSnoozedThreads,
    snoozedThreads: partition.snoozedThreads,
    settledThreads: partition.settledThreads,
    otherWorkspacesThreads: partition.otherWorkspacesThreads,
    hiddenThreads: partition.hiddenThreads,
    visibleThreads: partition.visibleThreads,
    searchableThreads: partition.searchableThreads,
    snoozeNow: preciseNow,
    inboxReturnAt: inboxObservation.returnedAt,
  };
}

function isOptimisticDropReleased(input: {
  readonly optimisticDrop: SidebarOptimisticDrop;
  readonly activeView: ThreadView;
  readonly threads: readonly EnvironmentThreadShell[];
  readonly pinnedKeys: readonly string[];
  readonly activeKeys: readonly string[];
  readonly now: string;
}): boolean {
  const { optimisticDrop, activeView, threads, pinnedKeys, activeKeys, now } = input;
  const usesDefaultPins = usesDefaultViewPins(activeView);
  const usesDefaultGroups = usesDefaultViewGroups(activeView);
  const canonicalByKey = new Map(
    threads.map((thread) => [
      scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
      thread,
    ]),
  );
  const thread = canonicalByKey.get(optimisticDrop.key);
  if (thread === undefined || thread.archivedAt !== null) {
    return true;
  }
  const isPinnedInView = isThreadPinnedInView(activeView, optimisticDrop.key, thread.pinnedAt);
  const effectiveGroup = resolveThreadGroupInView(activeView, optimisticDrop.key, thread.group);
  const canonicalSection = effectiveSnoozed(thread, { now })
    ? "snoozed"
    : thread.settledOverride === "settled"
      ? "settled"
      : isPinnedInView
        ? "pinned"
        : "active";
  if (
    canonicalSection !== optimisticDrop.sourceSection &&
    canonicalSection !== optimisticDrop.section
  ) {
    return true;
  }
  // The group write goes last, so the drop holds its place until that write lands.
  // With thread groups off the shells list no group, so the write could never show here.
  if (
    optimisticDrop.group &&
    (effectiveGroup?.id ?? null) === optimisticDrop.group.from &&
    (!usesDefaultGroups || readEnvironmentThreadGroupsEnabled(thread.environmentId))
  )
    return false;
  if (optimisticDrop.order === null) {
    // Settle emits unpin/unsnooze too; hold projected fields and sort times until the whole move completes.
    if (
      canonicalSection === optimisticDrop.section &&
      (!usesDefaultPins || thread.pinnedAt == null) &&
      (!optimisticDrop.clearsSnooze || thread.snoozedUntil == null)
    ) {
      return true;
    }
    return false;
  }
  if (canonicalSection !== optimisticDrop.section) return false;
  if (optimisticDrop.clearsSnooze && thread.snoozedUntil != null) return false;
  const destinationKeys = optimisticDrop.section === "pinned" ? pinnedKeys : activeKeys;
  const heldOrder = optimisticDrop.order;
  const heldKeys = new Set(heldOrder);
  const membershipChanged =
    destinationKeys.length !== heldOrder.length ||
    destinationKeys.some((key) => !heldKeys.has(key));
  if (!usesDefaultPins && optimisticDrop.section === "pinned") {
    return membershipChanged || destinationKeys.every((key, index) => key === heldOrder[index]);
  }
  const canonicalDestination = destinationKeys.flatMap((key) => {
    const canonical = canonicalByKey.get(key);
    return canonical === undefined ? [] : [canonical];
  });
  const keyByThread = new Map(
    canonicalDestination.map((thread) => [
      scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
      (optimisticDrop.section === "pinned" ? thread.pinOrderKey : thread.activeOrderKey) ?? null,
    ]),
  );
  const foreignKeyLanded = destinationKeys.some((threadKey) => {
    const currentKey = keyByThread.get(threadKey) ?? null;
    if (currentKey === (optimisticDrop.keysAtDrop.get(threadKey) ?? null)) return false;
    return currentKey !== optimisticDrop.assignedKeys.get(threadKey);
  });
  const allAssignmentsLanded = [...optimisticDrop.assignedKeys].every(
    ([threadKey, orderKey]) => keyByThread.get(threadKey) === orderKey,
  );
  return membershipChanged || foreignKeyLanded || allAssignmentsLanded;
}

// Build maps in a hook so the compiler can prove they are frozen and cache them.
function useSidebarLookups(excludedEnvironmentIds: ReadonlySet<EnvironmentId>) {
  const projects = useProjects();
  const environments = useEnvironmentIdentities();
  const allServerConfigs = useServerConfigEnvironmentIds();
  const serverConfigs =
    excludedEnvironmentIds.size === 0
      ? allServerConfigs
      : new Set([...allServerConfigs].filter((id) => !excludedEnvironmentIds.has(id)));
  const providerEntriesByEnvironment = useAtomValue(sidebarProviderEntriesAtom);
  const projectGroups = useSidebarProjectGroups(excludedEnvironmentIds);
  const groupingSettings = useClientSettings(selectProjectGroupingSettings);
  const projectIconFallbacksByKey = useAtomValue(projectIconFallbacksByKeyAtom(groupingSettings));
  const environmentLabelById = new Map(
    environments.map((environment) => [environment.environmentId, environment.label] as const),
  );
  const projectByKey = new Map(
    projects.map((project) => [`${project.environmentId}:${project.id}`, project] as const),
  );
  const projectDisplayNameByKey = projectDisplayNamesByKey(
    projects,
    projectGroups.map((group) => ({
      key: group.projectKey,
      label: group.displayName,
      memberProjectRefs: group.memberProjectRefs,
    })),
  );
  return {
    environments,
    projects,
    serverConfigs,
    projectGroups,
    environmentLabelById,
    providerEntriesByEnvironment,
    projectByKey,
    projectDisplayNameByKey,
    projectIconFallbacksByKey,
  };
}

function canOperateThreads(
  threads: ReadonlyArray<Pick<SidebarThreadSummary, "environmentId">>,
  triage = false,
): boolean {
  return threads.every((thread) =>
    triage
      ? threadTriagePermitted(thread.environmentId)
      : readEnvironmentScope(thread.environmentId, AuthOrchestrationOperateScope),
  );
}

function checkThreadOperations(
  threads: ReadonlyArray<Pick<SidebarThreadSummary, "environmentId">>,
  triage = false,
  m: M,
): boolean {
  if (canOperateThreads(threads, triage)) return true;
  toastManager.add({
    type: "error",
    title: m(msg("Thread action unavailable")),
    description: m(msg("This connection cannot change one or more selected threads.")),
  });
  return false;
}

const SIDEBAR_DRAG_DISTANCE = 6;

// dnd-kit's 20% edge zone at full speed runs the list away while the pointer rests near the bottom.
const SIDEBAR_AUTO_SCROLL: AutoScrollOptions = { threshold: { x: 0, y: 0.05 }, acceleration: 3 };

const SIDEBAR_DRAG_LABEL_HEIGHT = 24;

// Continuations that outlive a render read the open thread from the router.
function readRouteThreadKey(router: AnyRouter): string | null {
  const target = resolveThreadRouteTarget(router.state.matches.at(-1)?.params ?? {});
  const draft =
    target?.kind === "draft"
      ? useComposerDraftStore.getState().getDraftSession(target.draftId)
      : null;
  const ref = resolveActiveThreadRouteRef(target, draft);
  return ref === null ? null : scopedThreadKey(ref);
}

export default function Sidebar({ routeReveal }: { routeReveal: SidebarRouteReveal }) {
  const gt = useGT();
  const messages = useMessages();
  const excludedIds = useUiStateStore((store) => store.sidebarExcludedEnvironmentIds);
  const excludedEnvironmentIds = new Set(excludedIds);
  const {
    environments,
    projects,
    serverConfigs,
    projectGroups,
    environmentLabelById,
    providerEntriesByEnvironment,
    projectByKey,
    projectDisplayNameByKey,
    projectIconFallbacksByKey,
  } = useSidebarLookups(excludedEnvironmentIds);
  const delegatedUnderParent = useDelegatedUnderParent();
  const router = useRouter();
  const { isMobile, setOpenMobile } = useSidebarMobile();
  const composerRef = useComposerHandleContext();
  const keybindings = useAtomValue(primaryServerKeybindingsAtom);
  const confirmThreadDelete = useClientSettings((s) => s.confirmThreadDelete);
  const confirmThreadArchive = useClientSettings((s) => s.confirmThreadArchive);
  const {
    activeWorkspace: activeWorkspaceProfile,
    hasMultipleWorkspaces,
    statesByEnvironment: workspaceStatesByEnvironment,
    isThreadInOtherWorkspaces,
    projectThreadForActiveWorkspace,
    getSentFromLabel,
  } = useWorkspaceProfiles();
  const {
    views: threadViews,
    activeView: activeThreadView,
    isDefaultView: isDefaultThreadView,
    isMailboxMode: isMailboxViewMode,
    mailboxQueueDeferrals,
    selectView: selectThreadView,
    saveView: saveThreadView,
    removeView: removeThreadView,
    setThreadHidden: setThreadHiddenInView,
    setThreadsHidden: setThreadsHiddenInView,
    setThreadPinned: setThreadPinnedInView,
    setThreadsPinned: setThreadsPinnedInView,
    reorderViewPinnedThreads,
    setThreadGroups: setViewThreadGroups,
  } = useThreadViews();
  const activeViewPinningEnabled = isViewPinningEnabled(activeThreadView);
  const activeViewUsesDefaultPins = usesDefaultViewPins(activeThreadView);
  const activeViewGroupingEnabled = isViewGroupingEnabled(activeThreadView);
  const activeViewUsesDefaultGroups = usesDefaultViewGroups(activeThreadView);
  const isPinnedInActiveView = (
    thread: Pick<EnvironmentThreadShell, "environmentId" | "id" | "pinnedAt">,
  ) => isThreadPinnedInView(activeThreadView, threadShellKey(thread), thread.pinnedAt);
  const activeViewProjectKeys = threadViewProjectKeysSet(activeThreadView);
  const viewHasProjectFilter = !isDefaultThreadView && activeViewProjectKeys !== null;
  const timestampFormat = useClientSettings((s) => s.timestampFormat);
  const threadPopoutWindowsEnabled = useClientSettings((s) => s.threadPopoutWindowsEnabled);
  const projectGroupingSettings = useClientSettings(selectProjectGroupingSettings);
  const {
    settleThread,
    unsettleThread,
    snoozeThread,
    unsnoozeThread,
    pinThread,
    unpinThread,
    confirmAndUnpinThread,
    requestThreadGroupUnpinConfirmation,
    requestThreadsUnpinConfirmation,
    turnThreadIntoProject,
    reorderPinnedThread,
    reorderActiveThread,
    markThreadUnread,
    archiveThread,
    deleteThread,
  } = useThreadActions();
  const updateThreadMetadata = useOrchestrationCommand(threadEnvironment.updateMetadata, {
    reportFailure: false,
  });
  const regenerateThreadTitle = useOrchestrationCommand(threadEnvironment.regenerateTitle, {
    reportFailure: false,
  });
  const setThreadGroup = useOrchestrationCommand(threadEnvironment.setGroup, {
    reportFailure: false,
  });
  const { copyToClipboard: copyPathToClipboard } = useCopyToClipboard<{ path: string }>({
    onError: (error) => {
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Failed to copy path`,
          description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
        }),
      );
    },
  });
  const { copyToClipboard: copyBranchToClipboard } = useCopyToClipboard<{ branch: string }>({
    target: {
      target: "branch name",
      unavailableMessage: msg("Clipboard API is unavailable while copying branch name."),
      failureMessage: msg("Failed to copy branch name to the clipboard."),
    },
    onError: (error) => {
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Failed to copy branch`,
          description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
        }),
      );
    },
  });
  const { copyToClipboard: copyThreadIdToClipboard } = useCopyToClipboard<{ threadId: ThreadId }>({
    onError: (error) => {
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Failed to copy thread ID`,
          description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
        }),
      );
    },
  });
  const boringSidebarEnabled = useClientSettings((settings) => settings.boringSidebarEnabled);
  const manualProjectOrder = useClientSettings(
    (settings) => settings.sidebarProjectSortOrder === "manual",
  );
  const folderRowsMultiline = useClientSettings((settings) => settings.boringSidebarMultilineRows);
  const storedRowLayout = useClientSettings((settings) => settings.sidebarRowLayout);
  const newThreadContext = useHandleNewThread();
  // Row callbacks capture only the handler; the rest of the context changes with the route.
  const { handleNewThread } = newThreadContext;
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const clearSelection = useThreadSelectionStore((s) => s.clearSelection);
  const toggleThreadSelection = useThreadSelectionStore((s) => s.toggleThread);
  const rangeSelectTo = useThreadSelectionStore((s) => s.rangeSelectTo);
  const acknowledgeWoke = useMarkThreadVisited();
  // A Settings or Usage modal keeps the thread behind it current.
  const routeTarget = useShownThreadRouteTarget().shownTarget;
  // Read matches, not location, so this agrees with the params routeTarget reads.
  const routeUtilityPathname = useMatches({
    select: (matches) =>
      matches.find((match) => isSidebarUtilityPage(match.pathname))?.pathname ?? null,
  });
  const routeDraftThread = useComposerDraftStore((store) =>
    routeTarget?.kind === "draft" ? store.getDraftSession(routeTarget.draftId) : null,
  );
  const routeDraftRedirect = useComposerDraftStore((store) =>
    routeTarget?.kind === "draft" ? store.getPromotedDraftRedirect(routeTarget.draftId) : null,
  );
  const environmentMachineById = useEnvironmentMachines();
  const projectGroupsRef = useRef(projectGroups);
  const persistedProjectScopeKeys = useUiStateStore((store) => store.sidebarProjectScopeKeys);
  const setPersistedProjectScopeKeys = useUiStateStore((store) => store.setSidebarProjectScopeKeys);
  const allProjectSnapshotsReady = useAllEnvironmentProjectSnapshotsReady();
  const allProjectConfigsReady = useAtomValue(environmentProjects.projectConfigsReadyAtom);
  // Hold dropped rows until server placement is confirmed; block another pickup from replacing the hold.
  const [optimisticDrop, setOptimisticDrop] = useState<SidebarOptimisticDrop | null>(null);
  const threadSearchInputRef = useRef<HTMLInputElement>(null);
  const clearSearchHistoryRef = useRef<HTMLButtonElement>(null);
  const projectScopeTriggerRef = useRef<HTMLButtonElement>(null);
  // Recent searches cover the threads, so only a click or ArrowDown opens them. Focus alone,
  // as when tabbing through the header or clearing the field, leaves the threads showing.
  const [recentSearchesOpen, setRecentSearchesOpen] = useState(false);
  const [threadSearchQuery, setThreadSearchQuery] = useState("");
  const recentSearches = useSearchQueryHistoryStore((state) => state.queries);
  const [searchHighlight] = useState(createSearchHighlight);
  const isSearchHighlightMoved = useStore(searchHighlight, ({ key }) => key !== null);
  const [lostSearchHighlightKey, setLostSearchHighlightKey] = useState<string | null>(null);
  const clearSearchHighlight = () => searchHighlight.setState({ key: null, scrollIntoView: true });
  const connectedEnvironmentIds = useConnectedEnvironmentIds().filter(
    (id) => !excludedEnvironmentIds.has(id),
  );
  const queuePendingFileDrop = useSidebarPendingFileDropStore((s) => s.queuePendingFileDrop);
  const clearPendingFileDrop = useSidebarPendingFileDropStore((s) => s.clearPendingFileDrop);
  const [renamingThreadRef, setRenamingThreadRef] = useState<ScopedThreadRef | null>(null);
  const canOperateRenamingThread = useEnvironmentScope(
    renamingThreadRef?.environmentId ?? null,
    AuthOrchestrationOperateScope,
  );
  // Losing operate access cancels the rename without committing the title, so
  // the editor does not return and take focus when access comes back.
  if (renamingThreadRef !== null && !canOperateRenamingThread) setRenamingThreadRef(null);
  const renamingThreadKey =
    renamingThreadRef !== null && canOperateRenamingThread
      ? scopedThreadKey(renamingThreadRef)
      : null;
  const [renamingSection, setRenamingSection] = useState<SidebarSection>("active");
  const [renamingTitle, setRenamingTitle] = useState("");
  const renamingOriginalTitleRef = useRef("");
  const threadListRef = useRef<HTMLUListElement | null>(null);
  const searchResultsListRef = useRef<HTMLUListElement | null>(null);
  const sidebarContentRef = useRef<HTMLDivElement | null>(null);
  const dragLabelOffsetRef = useRef(0);
  const dragCarriedRef = useRef<{ height: number; contentHeight: number } | null>(null);
  const listMotionRef = useRef<ReturnType<typeof createSidebarListMotion> | null>(null);
  const shiftGuardRef = useRef<ReturnType<typeof createSidebarShiftGuard> | null>(null);
  const [dragState, setDragState] = useState<{
    readonly activeKey: string;
    readonly activeSection: SidebarSection;
    readonly occurredAt: string;
    readonly activationY: number | null;
    readonly targetSection: SidebarSection | null;
    /** The group the dragged thread would join or stay in. */
    readonly targetGroup: string | null;
    readonly contextDrag: boolean;
    /** Over a captain that would take the dragged threads, so nothing sorts. */
    readonly overCaptain: boolean;
    /** The pointer is on a project folder the thread can move to. */
    readonly overFolder: boolean;
    /** How far drop hints and a row turning into a card can reach past the list end. */
    readonly reach: number;
  } | null>(null);
  const dragSensorRef = useRef<SidebarPointerSensor | null>(null);
  const contextDragKeyRef = useRef<string | null>(null);
  const moveTargetRowRef = useRef<HTMLElement | null>(null);
  const dragScrollRef = useRef<{
    readonly viewport: Element;
    readonly top: number;
    readonly labelHeight: number;
    outside: boolean;
  } | null>(null);
  const [actionSweep, setActionSweep] = useState<{
    action: SidebarSweepAction;
    keys: ReadonlySet<string>;
  } | null>(null);
  const removeFromSelection = useThreadSelectionStore((s) => s.removeFromSelection);
  const openAddProjectCommandPalette = useStableCallback(() => {
    if (isMobile) setOpenMobile(false);
    openCommandPalette({ open: "add-project" });
  });
  const routeThreadRef = resolveActiveThreadRouteRef(
    routeTarget,
    routeDraftThread,
    routeDraftRedirect,
  );
  const routeThreadKey = routeThreadRef ? scopedThreadKey(routeThreadRef) : null;
  const pagePanelRef = usePagePanelRef();
  const shortcutPanelRef = routeThreadRef ?? pagePanelRef;

  // A selection made under one scope can hold threads the next scope hides.
  // The viewport outlives the scope and does not anchor, so a new list starts at the top.
  const setProjectScopeKeys = useStableCallback((keys: readonly string[]) => {
    clearSelection();
    setPersistedProjectScopeKeys(keys);
    scrollSidebarToTop(sidebarContentRef.current);
  });
  // A scope whose project is gone reads as all projects once every snapshot has
  // loaded. The stored keys are left alone, so the scope returns with its project.
  // An archived project's scope reads as all projects, matching the menu.
  const scopeGroups = pickableProjectGroups(projectGroups);
  const resolveProjectScope = (keys: readonly string[]) =>
    resolveSidebarProjectScope({
      groups: projectGroups,
      keys,
      settings: projectGroupingSettings,
      canClearMissingScope: allProjectSnapshotsReady && allProjectConfigsReady,
    });
  const chosenProjectScope = resolveProjectScope(persistedProjectScopeKeys);
  const isSearchingThreads = threadSearchQuery.trim().length > 0;
  const showRecentSearches = recentSearchesOpen && !isSearchingThreads && recentSearches.length > 0;
  const showThreadList = !isSearchingThreads && !showRecentSearches;
  const allThreads = useQuietThreadShells(isSearchingThreads);
  const archivedSearchSnapshots = useArchivedThreadSnapshots(
    isSearchingThreads ? connectedEnvironmentIds : [],
  );
  const environmentFilteredThreads =
    excludedEnvironmentIds.size === 0
      ? allThreads
      : allThreads.filter((thread) => !excludedEnvironmentIds.has(thread.environmentId));
  const otherWorkspaceThreadKeys = new Set<string>();
  const sentFromThreadKeys = new Set<string>();
  for (const thread of environmentFilteredThreads) {
    const key = threadShellKey(thread);
    if (isThreadInOtherWorkspaces(thread)) {
      otherWorkspaceThreadKeys.add(key);
    } else if (getSentFromLabel(thread, messages) !== null) {
      sentFromThreadKeys.add(key);
    }
  }
  const projectedAllThreads = environmentFilteredThreads.map(projectThreadForActiveWorkspace);
  const threads = projectedAllThreads;
  const promotingDraftThreadKeys = usePromotingDraftThreadKeys();
  const listedThreads =
    promotingDraftThreadKeys.length === 0
      ? threads
      : threads.map((thread) =>
          promotingDraftThreadKeys.includes(threadShellKey(thread))
            ? asLaunchingThread(thread)
            : thread,
        );
  const routeRowThreadKey =
    routeThreadRef === null
      ? null
      : scopedThreadKey(resolveListedAncestorThreadRef(routeThreadRef, threads));
  // The open draft's first send names its thread in place; a finalized draft reached by
  // navigation resolves through its redirect instead, and still reveals.
  const routeKeyInPlace = routeDraftThread?.promotedTo != null;
  // An unsent draft or a utility page such as Pull Requests lists no row but is
  // still a route, so returning to the previous thread counts as a new route;
  // null is left for Settings' gap.
  const routeRevealKey =
    routeRowThreadKey ??
    (routeTarget?.kind === "draft"
      ? `draft:${routeTarget.draftId}`
      : routeUtilityPathname === null
        ? null
        : `page:${routeUtilityPathname}`);

  // History, the palette and links can open a thread the scope hides or the list
  // scrolled away; a remount starts at the top, so each mount scrolls to the open
  // thread once. Render decides the widening, so the first frame of the new route
  // already lists the row; the active row's ref callback scrolls to it.
  const { hiddenThread: revealHiddenThread } = resolveSidebarRouteReveal({
    reveal: routeReveal,
    routeKey: routeRevealKey,
    routeKeyInPlace,
    isSearching: !showThreadList,
    scopedProjectKeys: viewHasProjectFilter ? null : chosenProjectScope.scopedProjectKeys,
    delegatedUnderParent,
    // An unsent draft's key names no thread, so it never scans the list.
    findThread: (key) =>
      key === routeRowThreadKey
        ? threads.find((candidate) => threadShellKey(candidate) === key)
        : undefined,
  });
  const effectiveRevealHiddenThread = viewHasProjectFilter ? null : revealHiddenThread;
  const revealProjectGroup =
    effectiveRevealHiddenThread === null
      ? undefined
      : scopeGroups.find((group) =>
          group.memberProjectRefs.some(
            (ref) =>
              ref.environmentId === effectiveRevealHiddenThread.environmentId &&
              ref.projectId === effectiveRevealHiddenThread.projectId,
          ),
        );
  // A thread of an archived or missing project has no scope to add, so all projects show.
  const widenedProjectScopeKeys =
    effectiveRevealHiddenThread === null
      ? null
      : revealProjectGroup === undefined
        ? []
        : [...persistedProjectScopeKeys, revealProjectGroup.projectKey];
  const {
    projectScopeKeys,
    projectGroups: resolvedScopedProjectGroups,
    scopedProjectKeys: resolvedScopedProjectKeys,
  } = widenedProjectScopeKeys === null
    ? chosenProjectScope
    : resolveProjectScope(widenedProjectScopeKeys);
  const projectScopeKey = JSON.stringify([
    activeWorkspaceProfile.id,
    activeThreadView.id,
    projectScopeKeys,
    excludedIds,
  ]);
  const changeEnvironmentFilter = useStableCallback((next: ReadonlySet<EnvironmentId>) => {
    const keys = filterSidebarProjectScopeKeysByEnvironment({
      groups: projectGroups,
      environmentIds: environments.map((environment) => environment.environmentId),
      keys: persistedProjectScopeKeys,
      settings: projectGroupingSettings,
      excludedEnvironmentIds: next,
    });
    clearSelection();
    clearSearchHighlight();
    scrollSidebarToTop(sidebarContentRef.current);
    useUiStateStore.setState({
      sidebarExcludedEnvironmentIds: [...next],
      sidebarProjectScopeKeys: [...keys],
    });
  });
  const toggleProjectScopeKey = useStableCallback((key: string) => {
    if (!projectScopeKeys.includes(key)) {
      setProjectScopeKeys([...persistedProjectScopeKeys, key]);
      return;
    }
    const resolveKey = createSidebarProjectScopeKeyResolver({
      groups: projectGroups,
      keys: persistedProjectScopeKeys,
      settings: projectGroupingSettings,
    });
    setProjectScopeKeys(
      persistedProjectScopeKeys.filter((candidate) => resolveKey(candidate) !== key),
    );
  });
  // The widened scope outlives the reveal, so it is written back to the persisted
  // scope. Route changes arrive from history, links and the palette, and only this
  // component holds the project groups that decide a widening, so no single
  // navigation handler can make the write.
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- writes a route reveal's widened project scope back to the persisted sidebar scope and clears selection
  useEffect(() => {
    if (widenedProjectScopeKeys === null) return;
    clearSelection();
    setPersistedProjectScopeKeys(widenedProjectScopeKeys);
  }, [clearSelection, widenedProjectScopeKeys, setPersistedProjectScopeKeys]);
  const revealActiveRow = useActiveRowReveal(routeReveal, routeRevealKey, routeKeyInPlace);
  const [departingThreadKey, setDepartingThreadKey] = useState<string | null>(null);
  if (departingThreadKey !== null && departingThreadKey !== routeThreadKey) {
    setDepartingThreadKey(null);
  }
  const departRouteThread = (threadKey: string) => setDepartingThreadKey(threadKey);
  const stayOnRouteThread = (threadKey: string) =>
    setDepartingThreadKey((current) => (current === threadKey ? null : current));
  const showProjectEnvironments = projectGroupsSpanEnvironments(projectGroups);
  const rowLayout = resolveSidebarRowLayout(storedRowLayout);
  const scopedProjectGroups = viewHasProjectFilter
    ? projectGroups.filter((group) =>
        group.memberProjectRefs.some((ref) =>
          activeViewProjectKeys.has(`${ref.environmentId}:${ref.projectId}`),
        ),
      )
    : resolvedScopedProjectGroups;
  const scopedProjectRefs = scopedProjectGroups.flatMap((project) => project.memberProjectRefs);
  const scopedProjectKeys = viewHasProjectFilter
    ? activeViewProjectKeys
    : resolvedScopedProjectKeys;
  const searchEnvironmentLabels =
    environmentLabelById.size > 1
      ? Object.fromEntries(
          connectedEnvironmentIds.flatMap((environmentId) => {
            const label = environmentLabelById.get(environmentId);
            return label === undefined ? [] : [[environmentId, label]];
          }),
        )
      : undefined;
  const threadSearch = useThreadSearch(connectedEnvironmentIds, threadSearchQuery, {
    ...(scopedProjectGroups.length === 0
      ? {}
      : { projectIdsByEnvironment: groupProjectIdsByEnvironment(scopedProjectRefs) }),
    ...(searchEnvironmentLabels === undefined
      ? {}
      : { environmentLabels: searchEnvironmentLabels }),
  });
  const routeDraftIdForRows = routeTarget?.kind === "draft" ? routeTarget.draftId : null;
  const draftTerminalLabels = useDraftTerminalLabels();

  const openProjectSettings = useStableCallback(
    (projectGroup: SidebarProjectSnapshot, projectRef?: ScopedProjectRef) => {
      if (isMobile) {
        setOpenMobile(false);
      }
      void router.navigate({
        to: "/projects/$projectKey",
        params: {
          projectKey: getSidebarProjectSettingsKey(
            projectGroup,
            projectGroupingSettings,
            projects,
            projectRef,
          ),
        },
      });
    },
  );
  const { canPinProjectGroup: canPinProject, setProjectGroupPinned } = useProjectPin();
  const [draggedProjectKey, setDraggedProjectKey] = useState<string | null>(null);
  const draggedProject =
    draggedProjectKey === null
      ? undefined
      : projectGroups.find((group) => group.projectKey === draggedProjectKey);
  const dropProject = useStableCallback((target: SidebarProjectSnapshot) => {
    if (!draggedProject) return;
    useUiStateStore
      .getState()
      .reorderProjects(
        projectGroups,
        projectGroups.indexOf(draggedProject),
        projectGroups.indexOf(target),
      );
    setDraggedProjectKey(null);
  });
  const startThreadInProjectFolder = useStableCallback((group: SidebarProjectSnapshot) => {
    if (isMobile) setOpenMobile(false);
    const [entry] = buildSidebarProjectPickerEntries({
      groups: [group],
      preferredProjectRef: resolveThreadActionProjectRef({
        ...newThreadContext,
        activeThread: newThreadContext.activeThread ?? undefined,
      }),
    });
    const target = entry?.targetProject ?? group;
    void handleNewThread(readNewThreadProjectRef(scopeProjectRef(target.environmentId, target.id)));
  });
  const handleProjectFolderContextMenu = useStableCallback(
    (
      group: SidebarProjectSnapshot,
      position: { x: number; y: number },
      source: ContextMenuSource,
    ) => {
      const api = readLocalApi();
      if (!api) return;
      void (async () => {
        const clicked = await settlePromise(() =>
          api.contextMenu.show(
            [
              { id: "new-thread", label: gt`New thread` },
              { id: "copy-path", label: gt`Copy path` },
              ...(canPinProject(group)
                ? [
                    group.pinned
                      ? { id: "unpin", label: gt`Unpin project`, icon: "pin-off" }
                      : { id: "pin", label: gt`Pin project`, icon: "pin" },
                  ]
                : []),
              { id: "project-settings", label: gt`Project settings`, icon: "settings" },
            ],
            position,
            source,
          ),
        );
        if (clicked._tag === "Failure") return;
        switch (clicked.value) {
          case "new-thread":
            startThreadInProjectFolder(group);
            return;
          case "copy-path":
            copyPathToClipboard(group.workspaceRoot, { path: group.workspaceRoot });
            return;
          case "pin":
          case "unpin":
            setProjectGroupPinned(group, clicked.value === "pin");
            return;
          case "project-settings":
            openProjectSettings(group);
            return;
        }
      })();
    },
  );

  const urgentThreads = useAtomValue(urgentThreadsAtom);

  const {
    pinnedThreads,
    draggableThreadKeys,
    activeThreads,
    workingCount,
    hideWorkingShelf,
    notSettledThreads,
    snoozedThreads,
    settledThreads,
    otherWorkspacesThreads,
    hiddenThreads,
    visibleThreads,
    inboxReturnAt,
    workingShelfEnabled,
    snoozeNow,
    searchableThreads,
    settledVisibleCount,
    settledCount,
    otherWorkspacesCount,
    olderSettledShelf,
    olderSettledFailed,
    hiddenSettledCount,
    showMoreSettled,
    settledShelfExpanded,
    toggleSettledShelf,
    otherWorkspacesShelfExpanded,
    toggleOtherWorkspacesShelf,
    snoozedShelfExpanded,
    toggleSnoozedShelf,
    workingShelfExpanded,
    toggleWorkingShelf,
    notSettledShelfExpanded,
    toggleNotSettledShelf,
    hiddenShelfExpanded,
    toggleHiddenShelf,
    projectFolders,
    toggleProjectFolder,
    toggleProjectFolderShowAll,
    renderedSettledThreads,
    visibleNotSettledThreads,
    visibleSnoozedThreads,
    visibleWorkingThreads,
    visibleOtherWorkspacesThreads,
    visibleHiddenThreads,
    orderedThreadKeys: allOrderedThreadKeys,
    threadByKey,
    settledThreadKeys,
    snoozedThreadKeys,
    sectionByThreadKey,
    mailboxSnoozedThreads,
    pinnedKeys,
    activeKeys,
  } = useSidebarThreads({
    activeWorkspaceId: activeWorkspaceProfile.id,
    otherWorkspaceThreadKeys,
    sentFromThreadKeys,
    activeView: activeThreadView,
    mailboxQueueDeferrals,
    urgentThreads,
    projectScopeKey,
    scopedProjectKeys,
    serverConfigs,
    connectedEnvironmentIds,
    optimisticDrop,
    renamingRow:
      renamingThreadKey === null ? null : { key: renamingThreadKey, section: renamingSection },
    threads: listedThreads,
    delegatedUnderParent,
    routeRowThreadKey,
    departingThreadKey,
    folderGroups: boringSidebarEnabled
      ? scopedProjectGroups.length === 0
        ? // An archived project keeps a folder for its active threads, below the rest.
          [...scopeGroups, ...projectGroups.filter((project) => project.archived)]
        : scopedProjectGroups
      : null,
    keepEmptyFolders: (group) =>
      scopedProjectGroups.length > 0 || (group.pinned && !group.archived),
  });

  const setThreadGroups = useSetThreadGroups();
  const setThreadCaptain = useSetThreadCaptain();
  const moveToCaptain = useMoveToCaptain();
  const viewProjectedThreads = projectThreadsForViewGroups(threads, activeThreadView);
  const { outlines, groupOutlines, groupOutlinesByGroup, toggleGroup, orderedThreadKeys } =
    useSidebarOutlines({
      sections: [
        ["pinned", pinnedThreads],
        ["active", projectFolders === null ? activeThreads : []],
        ["working", !hideWorkingShelf && workingShelfExpanded ? visibleWorkingThreads : []],
        ["notSettled", notSettledShelfExpanded ? visibleNotSettledThreads : []],
        ["snoozed", snoozedShelfExpanded ? visibleSnoozedThreads : []],
        ["settled", settledShelfExpanded ? renderedSettledThreads : []],
        ["hidden", hiddenShelfExpanded ? visibleHiddenThreads : []],
      ],
      routeKey: routeRowThreadKey,
      threadKeys: allOrderedThreadKeys,
      settledThreads,
      loadedThreads: viewProjectedThreads,
    });
  // An archived, deleted or filtered row takes its editor along without a blur. End the rename, or
  // the editor would take focus when the row returns.
  if (renamingThreadKey !== null && !orderedThreadKeys.includes(renamingThreadKey)) {
    setRenamingThreadRef(null);
  }
  const pinnedByGroup = pinnedThreadsByGroup(viewProjectedThreads, isPinnedInActiveView);
  const groupPinTargets = (outline: Parameters<typeof SidebarThreadGroup>[0]["outline"]) =>
    threadGroupPinTargets(
      { section: outline.section, groupId: outline.group.id },
      outline.members,
      pinnedByGroup,
    );
  // Ranked across environments like the palette; rows lock once multi-environment responses settle.
  // Includes archived and other-workspace threads, ranked below the active workspace's own threads.
  const searchCandidates = (() => {
    if (!isSearchingThreads) return searchableThreads;
    const seenKeys = new Set<string>();
    const combined: EnvironmentThreadShell[] = [];
    for (const thread of projectedAllThreads) {
      if (
        thread.handoff?.state === "departed" ||
        thread.delegatedFrom != null ||
        !isListedThreadLineage(thread.lineage)
      ) {
        continue;
      }
      const key = threadShellKey(thread);
      if (seenKeys.has(key)) continue;
      seenKeys.add(key);
      combined.push(thread);
    }
    for (const { environmentId, snapshot } of archivedSearchSnapshots.snapshots) {
      if (excludedEnvironmentIds.has(environmentId)) continue;
      for (const rawThread of snapshot.threads) {
        const shell = projectThreadForActiveWorkspace(presentThreadShell(environmentId, rawThread));
        if (
          shell.handoff?.state === "departed" ||
          shell.delegatedFrom != null ||
          !isListedThreadLineage(shell.lineage)
        ) {
          continue;
        }
        const key = threadShellKey(shell);
        if (seenKeys.has(key)) continue;
        seenKeys.add(key);
        combined.push(shell);
      }
    }
    return combined;
  })();
  const searchProjectTitleOf = (thread: EnvironmentThreadShell) => {
    const key = `${thread.environmentId}:${thread.projectId}` as const;
    const project = projectByKey.get(key);
    return project && !project.isScratch
      ? (projectDisplayNameByKey.get(key) ?? project.title)
      : null;
  };
  const searchEnvironmentLabelOf =
    environmentLabelById.size > 1
      ? (thread: EnvironmentThreadShell) => environmentLabelById.get(thread.environmentId) ?? null
      : undefined;
  const threadByMatchKey =
    threadSearch.matches.length === 0
      ? null
      : new Map(
          searchCandidates.map((thread) => [
            threadSearchMatchKey({ environmentId: thread.environmentId, threadId: thread.id }),
            thread,
          ]),
        );
  const searchSubjectOf = (key: string) => {
    const thread = threadByMatchKey?.get(key);
    return thread
      ? threadSearchSubject(
          thread,
          searchProjectTitleOf(thread),
          searchEnvironmentLabelOf?.(thread),
        )
      : undefined;
  };
  // oxlint-disable-next-line react/purity -- Recency ranking samples the clock when the search matches change; the compiler recomputes it only then.
  const searchRankedAt = Date.now();
  const rankedServerMatches =
    threadByMatchKey === null
      ? []
      : rankMessageMatches(
          threadSearch.matches,
          (match) => searchSubjectOf(threadSearchMatchKey(match)),
          foldSearchQuery(threadSearchQuery),
          searchRankedAt,
          // A list filter, as on mobile: a pick would move rows unexplained.
          { picks: false },
        );
  const serverMatchByKey = new Map(
    rankedServerMatches.map((match) => [threadSearchMatchKey(match), match] as const),
  );
  const [shownMessageOrder, setShownMessageOrder] = useState<ShownOrder | null>(null);
  const messageOrder = nextShownOrder(
    shownMessageOrder,
    threadSearch.query,
    [...serverMatchByKey.keys()],
    Number.POSITIVE_INFINITY,
    {
      locked: isSearchHighlightMoved || threadSearch.isSettled,
      canLead: (key) =>
        canLeadThreadList({
          match: serverMatchByKey.get(key),
          subject: searchSubjectOf(key),
          openThreadKey: routeRowThreadKey,
          query: threadSearch.query,
          now: searchRankedAt,
        }),
    },
  );
  if (messageOrder !== shownMessageOrder) setShownMessageOrder(messageOrder);
  const leadKey = leadFor(messageOrder, threadSearchQuery);
  const { results: rawThreadSearchResults, contentMatches: rawContentResults } = searchThreadList(
    searchCandidates,
    threadSearchQuery,
    new Map(messageOrder.keys.map((key) => [key, { leads: key === leadKey }])),
    undefined,
    {
      projectTitleOf: searchProjectTitleOf,
      ...(searchEnvironmentLabelOf === undefined
        ? {}
        : { environmentLabelOf: searchEnvironmentLabelOf }),
      // Keep the unvirtualized sidebar search list bounded when a query matches a large project name.
      titleLimit: 50,
    },
  );
  const rankByActiveWorkspace = (list: ReadonlyArray<EnvironmentThreadShell>) =>
    list.toSorted(
      (left, right) =>
        Number(isThreadInOtherWorkspaces(left)) - Number(isThreadInOtherWorkspaces(right)),
    );
  const threadSearchResults = rankByActiveWorkspace(rawThreadSearchResults);
  const threadContentResults = rankByActiveWorkspace(rawContentResults);
  // Only rows listed for their messages show one, and open find on it.
  const threadSearchMatchByKey = new Map(
    threadContentResults.flatMap((thread) => {
      const key = threadSearchMatchKey({
        environmentId: thread.environmentId,
        threadId: thread.id,
      });
      const match = serverMatchByKey.get(key);
      return match ? [[key, match] as const] : [];
    }),
  );
  const searchResultKeys = showRecentSearches
    ? recentSearches
    : threadSearchResults.map((thread) =>
        scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
      );

  // Reads the highlight without following it, so a move does not render the sidebar.
  const missingSearchHighlightKey = useStore(searchHighlight, ({ key }) =>
    key === null || searchResultKeys.includes(key) ? null : key,
  );
  if (missingSearchHighlightKey !== null && missingSearchHighlightKey !== lostSearchHighlightKey) {
    setLostSearchHighlightKey(missingSearchHighlightKey);
  }
  const readActiveSearchResultIndex = () =>
    activeSearchResultIndex(searchResultKeys, searchHighlight.getState().key, showRecentSearches);
  const highlightSearchResult = (index: number, isKeyboard: boolean) => {
    // Setting the same null again can still render the sidebar once.
    if (lostSearchHighlightKey !== null) setLostSearchHighlightKey(null);
    searchHighlight.setState({
      key: searchResultKeys[index] ?? null,
      isKeyboard,
      scrollIntoView: isKeyboard,
    });
  };
  const highlightHoveredSearchResult = useStableCallback((index: number) => {
    if (readActiveSearchResultIndex() !== index) highlightSearchResult(index, false);
  });

  const orderedThreadKeysRef = useRef(orderedThreadKeys);
  // Read changing maps/sets through refs so streamed events preserve row callbacks.
  const threadByKeyRef = useRef(threadByKey);
  const settledThreadKeysRef = useRef(settledThreadKeys);
  const snoozedThreadKeysRef = useRef(snoozedThreadKeys);

  const { draftIds, routeDraftComposer } = useSidebarDrafts(
    scopedProjectKeys,
    routeDraftIdForRows,
    draftTerminalLabels,
    excludedEnvironmentIds,
  );
  // Draft rows sit above the threads, so jumps and traversal reach them first.
  // Search hides them, so they drop out while it is open.
  const listedDraftIds = showThreadList ? draftIds : EMPTY_DRAFT_IDS;
  const draftIdByRowKey = new Map<string, DraftId>(listedDraftIds.map((id) => [`draft:${id}`, id]));
  const orderedRowKeys = [...draftIdByRowKey.keys(), ...orderedThreadKeys];
  const routeDraftRowKey = `draft:${routeDraftIdForRows}`;
  const routeRowKey = draftIdByRowKey.has(routeDraftRowKey) ? routeDraftRowKey : routeRowThreadKey;

  const jumpLabelByKey = (() => {
    const mapping = new Map<string, string>();
    for (const [index, rowKey] of orderedRowKeys.entries()) {
      const jumpCommand = threadJumpCommandForIndex(index);
      if (!jumpCommand) break;
      const label = shortcutLabelForCommand(keybindings, jumpCommand);
      if (label) mapping.set(rowKey, label);
    }
    return mapping;
  })();

  const navigateToThread = (threadRef: ScopedThreadRef, state?: HistoryState) => {
    if (useThreadSelectionStore.getState().selectedThreadKeys.size > 0) {
      clearSelection();
    }
    if (isMobile) {
      setOpenMobile(false);
    }
    return router.navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams(threadRef),
      ...(state ? { state } : {}),
    });
  };

  const navigateToDraft = (draftId: DraftId, state?: HistoryState) => {
    clearSelection();
    if (isMobile) {
      setOpenMobile(false);
    }
    return router.navigate({
      to: "/draft/$draftId",
      params: { draftId },
      ...(state ? { state } : {}),
    });
  };

  const handleFileDrop = async (target: ScopedThreadRef | DraftId, files: File[]) => {
    const location =
      typeof target === "string"
        ? ({ to: "/draft/$draftId", params: { draftId: target } } as const)
        : ({ to: "/$environmentId/$threadId", params: buildThreadRouteParams(target) } as const);
    const landedBefore = router.buildLocation(location).pathname === router.state.location.pathname;
    if (landedBefore) {
      queuePendingFileDrop({ target, files });
      return;
    }

    // Hand files to the composer only once this drop's own history entry commits. Wait on that
    // entry, not navigate: TanStack leaves navigate pending when a blocker declines the push,
    // and settles it early when a later navigation starts.
    const navigationId = `sidebar-file-drop-${(nextFileDropNavigationId += 1)}`;
    const settled = Promise.withResolvers<void>();
    let queuedId: string | null = null;
    const unsubscribeCommit = router.history.subscribe(({ location }) => {
      if (location.state.sidebarFileDropId !== navigationId) return;
      if (queuedId === null) queuedId = queuePendingFileDrop({ target, files });
      settled.resolve();
    });
    const unsubscribeBlocked = onNavigationBlocked(router.history, (state) => {
      if (state.sidebarFileDropId === navigationId) settled.resolve();
    });
    const state = { sidebarFileDropId: navigationId };
    const navigation =
      typeof target === "string" ? navigateToDraft(target, state) : navigateToThread(target, state);
    navigation.catch(() => {
      if (queuedId !== null) clearPendingFileDrop(queuedId);
      settled.resolve();
    });
    await settled.promise;
    unsubscribeCommit();
    unsubscribeBlocked();
  };

  const changeThreadSearch = (query: string) => {
    setThreadSearchQuery(query);
    if (query.trim().length > 0) setRecentSearchesOpen(false);
    searchHighlight.setState({ key: null, isKeyboard: false, scrollIntoView: true });
  };
  const clearThreadSearch = () => {
    useSearchQueryHistoryStore.getState().remember(threadSearchQuery);
    changeThreadSearch("");
  };
  const closeThreadSearchOnMailboxAdvance = useStableCallback(() => {
    if (threadSearchQuery.length > 0) {
      clearThreadSearch();
    }
    if (recentSearchesOpen) {
      setRecentSearchesOpen(false);
    }
    threadSearchInputRef.current?.blur();
  });
  const selectThreadSearchResult = useStableCallback((thread: EnvironmentThreadShell) => {
    useSearchQueryHistoryStore.getState().remember(threadSearchQuery);
    const ref = scopeThreadRef(thread.environmentId, thread.id);
    // A row listed for a message match opens find on it, as the palette does.
    const match = threadSearchMatchByKey.get(
      threadSearchMatchKey({ environmentId: thread.environmentId, threadId: thread.id }),
    );
    const query = threadSearch.query;
    navigateToThread(ref);
    if (match) openThreadFindOnQuery(scopedThreadKey(ref), findForMessageMatch(match, query));
  });
  const handleThreadSearchKeyDown = (event: ReactKeyboardEvent<HTMLInputElement>) => {
    if (event.nativeEvent.isComposing || event.keyCode === 229) {
      if (event.key === "Escape") event.stopPropagation();
      return;
    }
    if (event.key === "Escape") {
      const hasQuery = threadSearchQuery.length > 0;
      const isModified = event.metaKey || event.ctrlKey || event.altKey || event.shiftKey;
      // After a held Escape clears the field, its repeats must not close the sheet or page behind it.
      if (showThreadList && !hasQuery && (isModified || !event.repeat)) return;
      event.stopPropagation();
      if (isModified) return;
      event.preventDefault();
      if (event.repeat) return;
      if (hasQuery) clearThreadSearch();
      else event.currentTarget.blur();
      return;
    }
    const count = searchResultKeys.length;
    if (count === 0) {
      if (event.key === "Enter" && isSearchingThreads)
        useSearchQueryHistoryStore.getState().remember(threadSearchQuery);
      const [firstRecent] = recentSearches;
      if (event.key === "ArrowDown" && showThreadList && firstRecent !== undefined) {
        event.preventDefault();
        setRecentSearchesOpen(true);
        searchHighlight.setState({ key: firstRecent, isKeyboard: true, scrollIntoView: true });
      }
      return;
    }
    const activeIndex = readActiveSearchResultIndex();
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
      event.preventDefault();
      const step = event.key === "ArrowDown" ? 1 : -1;
      const from = activeIndex < 0 && step < 0 ? 0 : activeIndex;
      highlightSearchResult((from + step + count) % count, true);
      return;
    }
    if (event.key === "Enter" && activeIndex >= 0) {
      event.preventDefault();
      if (showRecentSearches) {
        changeThreadSearch(recentSearches[activeIndex]!);
        return;
      }
      const result = threadSearchResults[activeIndex];
      if (result) selectThreadSearchResult(result);
    }
  };

  // The ref write stops the compiler memoizing this, and every row receives it.
  const startThreadRename = useStableCallback((threadRef: ScopedThreadRef, title: string) => {
    if (!readEnvironmentScope(threadRef.environmentId, AuthOrchestrationOperateScope)) return;
    setRenamingThreadRef(threadRef);
    setRenamingSection(sectionByThreadKey.get(scopedThreadKey(threadRef)) ?? "active");
    setRenamingTitle(title);
    renamingOriginalTitleRef.current = title;
  });
  const cancelThreadRename = () => setRenamingThreadRef(null);
  const commitThreadRename = (threadRef: ScopedThreadRef, title: string) => {
    const originalTitle = renamingOriginalTitleRef.current;
    void (async () => {
      if (!readEnvironmentScope(threadRef.environmentId, AuthOrchestrationOperateScope)) return;
      const trimmed = title.trim();
      setRenamingThreadRef(null);
      if (trimmed.length === 0) {
        toastManager.add({ type: "warning", title: gt`Thread title cannot be empty` });
        return;
      }
      if (trimmed === originalTitle) return;
      const result = await updateThreadMetadata({
        environmentId: threadRef.environmentId,
        input: { threadId: threadRef.threadId, title: trimmed },
      });
      if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
        const error = squashAtomCommandFailure(result);
        toastManager.add(
          stackedThreadToast({
            type: "error",
            title: gt`Failed to rename thread`,
            description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
          }),
        );
      }
    })();
  };

  const readOpensPullRequestsInRightPanel = useStableCallback(() => routeThreadRef !== null);
  const handleThreadClick = (event: ReactMouseEvent, threadRef: ScopedThreadRef) => {
    if (isSidebarNestedLinkClick(event.target)) return;
    const isMac = isMacPlatform(navigator.platform);
    const isModClick = isMac ? event.metaKey : event.ctrlKey;
    const threadKey = scopedThreadKey(threadRef);
    const openThreadKey =
      routeRowThreadKey !== null && orderedThreadKeysRef.current.includes(routeRowThreadKey)
        ? routeRowThreadKey
        : null;
    if (isModClick) {
      event.preventDefault();
      toggleThreadSelection(threadKey, openThreadKey);
      return;
    }
    if (event.shiftKey) {
      event.preventDefault();
      rangeSelectTo(threadKey, orderedThreadKeysRef.current, openThreadKey);
      return;
    }
    // macOS keeps counting quick clicks across rows, so only the open row's trailing click is a double-click.
    if (routeThreadKey === threadKey) {
      if (isTrailingDoubleClick(event.detail)) return;
      // Staying on the same route skips the usual thread-entry focus effect.
      if (event.detail === 1 && !isMobile && !window.matchMedia("(pointer: coarse)").matches) {
        const { terminalOpen } = selectThreadTerminalUiState(
          useTerminalUiStateStore.getState().terminalUiStateByThreadKey,
          threadRef,
        );
        if (!terminalOpen) composerRef?.current?.focusAtEnd();
      }
    }
    navigateToThread(threadRef);
    if (routeThreadKey !== threadKey) return;
    const doc = event.currentTarget.ownerDocument;
    restoreFocusOnThreadReenter(threadRef, doc);
    if (renamingThreadKey === threadKey) return;
    // Focus left the row, so its own F2 rename cannot see the key; honour F2 as the next key.
    const disarm = () => {
      doc.removeEventListener("keydown", onNextKey, true);
      doc.removeEventListener("pointerdown", disarm, true);
    };
    const onNextKey = (keyEvent: KeyboardEvent) => {
      disarm();
      const thread = threadByKeyRef.current.get(threadKey);
      if (
        keyEvent.key !== "F2" ||
        keyEvent.defaultPrevented ||
        keyEvent.isComposing ||
        keyEvent.metaKey ||
        keyEvent.ctrlKey ||
        keyEvent.altKey ||
        keyEvent.shiftKey ||
        !thread
      ) {
        return;
      }
      // Focus may be back in a terminal, which must not also send F2 to its program.
      keyEvent.preventDefault();
      keyEvent.stopPropagation();
      startThreadRename(threadRef, thread.title);
    };
    doc.addEventListener("keydown", onNextKey, true);
    doc.addEventListener("pointerdown", disarm, true);
  };
  const handleThreadClickStable = useStableCallback(handleThreadClick);

  // Snapshot navigation before partition mutation; background parks use a null plan.
  const planForwardNavigation = (
    threadKey: string,
    coParkingKeys?: ReadonlySet<string>,
    wrap = true,
  ): (() => void) | null => {
    if (readRouteThreadKey(router) !== threadKey) return null;
    const shell = threadByKeyRef.current.get(threadKey);
    const orderedKeys = orderedThreadKeysRef.current;
    const settledKeys = settledThreadKeysRef.current;
    const snoozedKeys = snoozedThreadKeysRef.current;
    const anchorKey = routeThreadKey === threadKey ? routeRowThreadKey : null;
    const currentIndex = orderedKeys.indexOf(anchorKey ?? threadKey);
    const nextCardRefs =
      currentIndex === -1
        ? []
        : [
            ...orderedKeys.slice(currentIndex + 1),
            ...(wrap ? orderedKeys.slice(0, currentIndex) : []),
          ].flatMap((key) => {
            const thread = threadByKeyRef.current.get(key);
            return thread &&
              !settledKeys.has(key) &&
              !snoozedKeys.has(key) &&
              !coParkingKeys?.has(key)
              ? [scopeThreadRef(thread.environmentId, thread.id)]
              : [];
          });
    return () => {
      // Another client can delete, settle or snooze a candidate while the park is pending.
      const now = new Date().toISOString();
      const nextRef = nextCardRefs.find((ref) => {
        const thread = readThreadShell(ref);
        return (
          thread !== null &&
          thread.settledOverride !== "settled" &&
          !effectiveSnoozed(thread, { now })
        );
      });
      if (nextRef) navigateToThread(nextRef);
      else if (shell) {
        void handleNewThread(
          readNewThreadProjectRef(scopeProjectRef(shell.environmentId, shell.projectId)),
        );
      } else void router.navigate({ to: "/" });
    };
  };

  const planNextMailboxThreadTarget = (
    threadRef: ScopedThreadRef,
    excludeKeys?: ReadonlySet<string>,
    opts: { readonly validateLive?: boolean } = {},
  ) => {
    const currentKey = scopedThreadKey(threadRef);
    const nowIso = new Date().toISOString();
    const candidates = collectMailboxAdvanceCandidates({
      pinnedThreads,
      activeThreads,
      mailboxSnoozedThreads,
      now: nowIso,
      currentThreadKey: currentKey,
      excludeKeys,
      deferrals: mailboxQueueDeferrals,
      sentFromThreadKeys,
      urgentThreads,
    });
    const candidateRefs = candidates.map((thread) =>
      scopeThreadRef(thread.environmentId, thread.id),
    );
    const firstRef = candidateRefs[0] ?? null;
    return {
      nextThreadKey: firstRef ? scopedThreadKey(firstRef) : null,
      navigate: () => {
        closeThreadSearchOnMailboxAdvance();
        const now = new Date().toISOString();
        const nextRef = opts.validateLive
          ? (candidateRefs.find((ref) => {
              const live = readThreadShell(ref);
              if (live === null || live.archivedAt !== null) return false;
              const projected = projectThreadForActiveWorkspace(live);
              return (
                projected.archivedAt === null &&
                (isThreadUrgentInMailbox(projected, urgentThreads) ||
                  (projected.settledOverride !== "settled" &&
                    !effectiveSnoozed(projected, { now })))
              );
            }) ?? null)
          : firstRef;
        if (nextRef) {
          void navigateToThread(nextRef);
          return;
        }
        void router.navigate({ to: "/" });
      },
    };
  };
  const planNextMailboxThreadForExclude = (
    threadRef: ScopedThreadRef,
    excludeKeys?: ReadonlySet<string>,
    opts?: { readonly validateLive?: boolean },
  ) => planNextMailboxThreadTarget(threadRef, excludeKeys, opts).navigate;
  const planNextMailboxThreadStable = useStableCallback((threadRef: ScopedThreadRef) =>
    planNextMailboxThreadForExclude(threadRef),
  );
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers this sidebar's mailbox queue order in the module-level advanceToNextThread registry
  useEffect(
    () => registerAdvanceToNextMailboxThread(planNextMailboxThreadStable),
    [planNextMailboxThreadStable],
  );

  const mailboxPrefetchTargets = isMailboxViewMode
    ? selectMailboxPrefetchTargets({
        mailboxQueueThreads: collectMailboxQueueThreads({
          pinnedThreads,
          activeThreads,
          now: snoozeNow,
          deferrals: mailboxQueueDeferrals,
          sentFromThreadKeys,
        }),
        mailboxSnoozedThreads,
        currentThreadKey: routeRowThreadKey,
      })
    : [];
  const readyMailboxEnvironmentIds = new Set<EnvironmentId>();
  if (isMailboxViewMode) {
    for (const environmentId of connectedEnvironmentIds) {
      if (
        isEnvironmentReadyForMailboxPrefetch({
          isConnected: true,
          hasMultipleWorkspaces,
          workspaceStatesLoaded: workspaceStatesByEnvironment.get(environmentId)?.loaded === true,
        })
      ) {
        readyMailboxEnvironmentIds.add(environmentId);
      }
    }
  }
  const mailboxPrefetcherRef = useRef<MailboxThreadPrefetcher | null>(null);
  const readyMailboxEnvironmentIdsRef = useRef<ReadonlySet<EnvironmentId>>(new Set());
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- manages the background mailbox snapshot prefetcher lifecycle and disposes retry timers and memory holds on unmount
  useEffect(() => {
    const prefetcher = createMailboxThreadPrefetcher({
      isEnvironmentReady: (environmentId) =>
        readyMailboxEnvironmentIdsRef.current.has(environmentId) &&
        isWebEnvironmentConnectedForMailbox(environmentId),
      isTargetWarm: (target) => isEnvironmentThreadWarm(target.ref),
      onTargetsChange: (targets) => {
        setPrefetchedEnvironmentThreads(targets.map((target) => target.ref));
      },
      prefetch: async (target) => {
        const result = await runAtomCommand(
          appAtomRegistry,
          threadEnvironment.prefetchLatestPage,
          { environmentId: target.ref.environmentId, input: { threadId: target.ref.threadId } },
          { reportFailure: false },
        );
        if (result._tag !== "Success") {
          return "retry";
        }
        return mailboxPrefetchOutcomeFromSaveResult(result.value);
      },
    });
    mailboxPrefetcherRef.current = prefetcher;
    return () => {
      mailboxPrefetcherRef.current = null;
      readyMailboxEnvironmentIdsRef.current = new Set();
      prefetcher.dispose();
    };
  }, []);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- updates ordered top-3 mailbox targets before invalidating newly ready environments
  useEffect(() => {
    const prefetcher = mailboxPrefetcherRef.current;
    if (prefetcher === null) return;
    const previousReady = readyMailboxEnvironmentIdsRef.current;
    readyMailboxEnvironmentIdsRef.current = readyMailboxEnvironmentIds;
    prefetcher.update(mailboxPrefetchTargets);
    for (const environmentId of readyMailboxEnvironmentIds) {
      if (!previousReady.has(environmentId)) {
        prefetcher.invalidateEnvironment(environmentId);
      }
    }
  }, [mailboxPrefetchTargets, readyMailboxEnvironmentIds]);
  const planParkNavigation = (
    threadRef: ScopedThreadRef,
    coParkingKeys?: ReadonlySet<string>,
  ): (() => void) | null => {
    const threadKey = scopedThreadKey(threadRef);
    if (readRouteThreadKey(router) !== threadKey) return null;
    if (isMailboxViewMode) {
      return planNextMailboxThreadForExclude(threadRef, coParkingKeys, { validateLive: true });
    }
    return planForwardNavigation(threadKey, coParkingKeys);
  };

  const attemptSettle = (
    threadRef: ScopedThreadRef,
    opts: { coSettlingKeys?: ReadonlySet<string> } = {},
  ) => {
    void (async () => {
      const threadKey = scopedThreadKey(threadRef);
      if (isLatestPendingTriage(threadRef, "settle")) return;
      const isRouteThread = readRouteThreadKey(router) === threadKey;
      const threadBefore = readThreadShell(threadRef);
      const optimisticMailboxAdvance =
        isMailboxViewMode &&
        isRouteThread &&
        isWebEnvironmentConnectedForMailbox(threadRef.environmentId) &&
        threadBefore !== null &&
        !threadBefore.hasPendingApprovals &&
        threadBefore.hasPendingSecret !== true &&
        !threadBefore.hasPendingUserInput &&
        threadBefore.pendingSubagentRequest == null &&
        !isThreadWorking(threadBefore)
          ? planNextMailboxThreadTarget(threadRef, opts.coSettlingKeys)
          : null;
      const navigateAfterSettle =
        optimisticMailboxAdvance?.navigate ?? planParkNavigation(threadRef, opts.coSettlingKeys);
      if (navigateAfterSettle) departRouteThread(threadKey);
      const settlePromise = settleThread(threadRef);
      if (optimisticMailboxAdvance !== null) {
        optimisticMailboxAdvance.navigate();
      }
      const result = await settlePromise;
      if (result._tag === "Failure") {
        stayOnRouteThread(threadKey);
        if (
          optimisticMailboxAdvance !== null &&
          readRouteThreadKey(router) === optimisticMailboxAdvance.nextThreadKey
        ) {
          void navigateToThread(threadRef);
        }
        if (!isAtomCommandInterrupted(result)) {
          const error = squashAtomCommandFailure(result);
          toastManager.add(
            stackedThreadToast({
              type: "error",
              title: gt`Failed to settle thread`,
              description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
            }),
          );
        }
        return;
      }
      if (optimisticMailboxAdvance === null) {
        if (
          shouldNavigateAfterThreadPark({
            threadKey,
            currentThreadKey: readRouteThreadKey(router),
            action: "settle",
            now: new Date().toISOString(),
            thread: readThreadShell(threadRef),
          })
        ) {
          navigateAfterSettle?.();
        } else {
          stayOnRouteThread(threadKey);
        }
      }
    })();
  };
  const attemptSettleStable = useStableCallback(attemptSettle);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers this sidebar's settle handler in the module-level settleAndAdvance registry
  useEffect(() => registerSettleAndAdvance(attemptSettleStable), [attemptSettleStable]);
  // Send-and-next stops at the end of the list (new thread) instead of wrapping to the top.
  const planNextThreadStable = useStableCallback(
    (threadRef: ScopedThreadRef) =>
      planForwardNavigation(scopedThreadKey(threadRef), undefined, false) ?? (() => {}),
  );
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers this sidebar's list order in the module-level advanceToNextThread registry
  useEffect(() => registerAdvanceToNextThread(planNextThreadStable), [planNextThreadStable]);
  const settleThreads = (threadKeys: readonly string[]) => {
    const coSettlingKeys = new Set(threadKeys);
    for (const threadKey of threadKeys) {
      const thread = threadByKeyRef.current.get(threadKey);
      if (!thread || thread.settledOverride === "settled") continue;
      attemptSettle(scopeThreadRef(thread.environmentId, thread.id), { coSettlingKeys });
    }
  };
  const attemptUnsettle = (threadRef: ScopedThreadRef) => {
    void (async () => {
      const result = await unsettleThread(threadRef);
      if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
        const error = squashAtomCommandFailure(result);
        toastManager.add(
          stackedThreadToast({
            type: "error",
            title: gt`Failed to un-settle thread`,
            description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
          }),
        );
      }
    })();
  };
  const attemptUnsnooze = (threadRef: ScopedThreadRef) => {
    void (async () => {
      const result = await unsnoozeThread(threadRef);
      if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
        const error = squashAtomCommandFailure(result);
        toastManager.add(
          stackedThreadToast({
            type: "error",
            title: gt`Failed to wake thread`,
            description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
          }),
        );
      }
    })();
  };
  const restrictBelowPins: Modifier = (args) =>
    restrictBelowSidebarLabel(args, dragLabelOffsetRef.current);
  const restrictCarriedRows: Modifier = (args) =>
    restrictCarriedRowsToScrollContent(args, dragCarriedRef.current);
  const dndModifiers = [
    restrictToVerticalAxis,
    restrictBelowPins,
    restrictToFirstScrollableAncestor,
    // Last: keeping the heading on screen must not push its members past the content end.
    restrictCarriedRows,
  ];
  const attachListMotionRef = (node: HTMLUListElement) => {
    threadListRef.current = node;
    const motion = createSidebarListMotion(node);
    listMotionRef.current = motion;
    motion.update(false);
    const shiftGuard = createSidebarShiftGuard(node);
    shiftGuardRef.current = shiftGuard;
    return () => {
      // Search replaces this list while the Sidebar stays mounted, and a drag
      // whose rows are gone can never drop. The compiler memoizes this callback
      // with no deps (it reads only refs), so the cleanup runs only on unmount.
      dragSensorRef.current?.cancel();
      motion.dispose();
      shiftGuard.dispose();
      if (listMotionRef.current === motion) listMotionRef.current = null;
      if (shiftGuardRef.current === shiftGuard) shiftGuardRef.current = null;
      if (threadListRef.current === node) threadListRef.current = null;
    };
  };

  const attachTreeRef = (node: HTMLUListElement) => {
    const detachMotion = attachListMotionRef(node);
    const detachTree = attachSidebarTree(node);
    return () => {
      detachTree?.();
      detachMotion();
    };
  };

  // Folder rows drag out to the composer or onto another project's folder. Folders own their
  // order, so only Pinned sorts in the list.
  const isContextDrag =
    (projectFolders !== null && dragState?.activeSection !== "pinned") ||
    dragState?.contextDrag === true ||
    dragState?.activeSection === "working";
  // Over a folder or a captain that takes the thread, the lifted row goes home so it does not cover
  // it. The section labels stay, or the target would move away from the pointer.
  const rowsAtRest =
    isContextDrag || dragState?.overFolder === true || dragState?.overCaptain === true;
  const dragTargetSection = rowsAtRest ? null : (dragState?.targetSection ?? null);
  const finishThreadDrag = (started: boolean) => {
    dragSensorRef.current = null;
    contextDragKeyRef.current = null;
    const scroll = dragScrollRef.current;
    dragScrollRef.current = null;
    endThreadContextDrag();
    showMoveTarget(null);
    if (started) {
      listMotionRef.current?.release(scroll && !scroll.outside ? scroll.labelHeight : 0);
      setDragState(null);
    }
  };
  const attachDragSensor = (sensor: SidebarPointerSensor) => {
    dragSensorRef.current = sensor;
  };
  const cancelThreadDrag = () => {
    dragSensorRef.current?.cancel();
  };
  // A dragged heading carries the listed threads of its group. The callbacks below read refs
  // only: a render value here would stop the compiler from caching them.
  const groupDragThreads = (key: string) => {
    const groupId = outlineGroupId(key);
    const section = outlineSection(key);
    // A group can list in two sections. The heading carries the rows under it only.
    return groupId === undefined
      ? []
      : [...threadByKeyRef.current.values()].filter(
          (thread) =>
            thread.group?.id === groupId &&
            sectionByThreadKeyRef.current.get(threadShellKey(thread)) === section,
        );
  };
  const contextDragThreads = (): ReadonlyArray<ScopedThreadRef> => {
    const key = contextDragKeyRef.current;
    if (key === null) return [];
    const members = groupDragThreads(key);
    if (members.length > 0)
      return members.map((member) => scopeThreadRef(member.environmentId, member.id));
    const listed = orderedThreadKeysRef.current;
    // A search result can be a selected thread the list hides; it then drags alone.
    const dragsSelection =
      useThreadSelectionStore.getState().selectedThreadKeys.has(key) && listed.includes(key);
    const keys = dragsSelection ? selectedListedThreadKeys(listed) : [key];
    return keys.flatMap((candidate) => {
      const ref = parseScopedThreadKey(candidate);
      return ref ? [ref] : [];
    });
  };
  // The folder a lone thread would move to, opened in the menu's "Move to project" dialog.
  const resolveFolderMove = (point: { x: number; y: number }) => {
    const key = contextDragKeyRef.current;
    const thread = key === null ? undefined : threadByKeyRef.current.get(key);
    if (
      !thread ||
      contextDragThreads().length !== 1 ||
      !canMoveThreadWorkspace(thread) ||
      !threadRuntimeCanArchive(thread.runtime)
    ) {
      return null;
    }
    // A lifted pinned row lies between the pointer and the folder.
    const row = document
      .elementsFromPoint(point.x, point.y)
      .find((element) => element.closest("[data-project-folder]"))
      ?.closest<HTMLElement>("[data-project-folder]");
    const group = row
      ? projectGroupsRef.current.find((group) => group.projectKey === row.dataset.projectFolder)
      : undefined;
    const members = group?.memberProjects.filter(
      (member) => member.environmentId === thread.environmentId,
    );
    if (!row || !members || members.some((member) => member.id === thread.projectId)) return null;
    const project = members.find((member) => !member.archivedAt && !member.isScratch);
    return project ? { row, thread, projectId: project.id } : null;
  };
  const showMoveTarget = (row: HTMLElement | null) => {
    if (moveTargetRowRef.current === row) return;
    moveTargetRowRef.current?.removeAttribute("data-thread-move-over");
    row?.setAttribute("data-thread-move-over", "");
    moveTargetRowRef.current = row;
  };
  // The captain the drag is over, for threads it can take over.
  const resolveCaptainMove = (point: { x: number; y: number }) => {
    const list = threadListRef.current;
    const dragKey = contextDragKeyRef.current;
    const viewport = list?.closest('[data-slot="scroll-area-viewport"]')?.getBoundingClientRect();
    if (
      !list ||
      dragKey === null ||
      pointerOutsideThreadList(point) ||
      // A captain can be scrolled out of sight under the sidebar's own header or footer.
      (viewport && (point.y < viewport.top || point.y > viewport.bottom))
    ) {
      return null;
    }
    const dragged = contextDragThreads().flatMap((ref) => readThreadShell(ref) ?? []);
    const groupSection = outlineSection(dragKey);
    const threads = dragged.filter((thread) => !thread.captain);
    const captains = groupSection === undefined ? readCaptainsFor(dragged) : readCaptains();
    const lifted = new Set([dragKey, ...groupDragThreads(dragKey).map(threadShellKey)]);
    // Rows that never sort here leave the whole captain to drop on. A group sorts in its own
    // section only, and captains list above the groups in Active.
    const sorts =
      groupSection === undefined
        ? projectFolders === null && sectionByThreadKeyRef.current.get(dragKey) !== "working"
        : groupSection === "pinned" ||
          (groupSection === "active" && dragged.some((thread) => thread.captain));
    const restingRow = (key: string) => {
      const row = list.querySelector<HTMLElement>(`[data-sidebar-row="${CSS.escape(key)}"]`);
      const box = row?.closest("li")?.getBoundingClientRect();
      return row && box ? { row, box: restingBox(row.closest("li")!, box) } : null;
    };
    for (const captain of captains) {
      const key = threadShellKey(captain);
      const section = sectionByThreadKeyRef.current.get(key);
      if (lifted.has(key) || section === "settled" || section === "snoozed") continue;
      const target = restingRow(key);
      if (target === null) continue;
      const from =
        sorts && (groupSection === undefined || groupSection === section)
          ? (restingRow(dragKey)?.box.top ?? null)
          : null;
      // The part in sight, so its far end can still be reached where the list scrolls.
      const top = Math.max(target.box.top, viewport?.top ?? -Infinity);
      const bottom = Math.min(
        target.box.top + target.box.height,
        viewport?.bottom ?? Number.POSITIVE_INFINITY,
      );
      if (isOverMoveTarget(point.y, { top, height: bottom - top }, from)) {
        const moving =
          groupSection === undefined
            ? threads
            : groupThreadsFor(dragged, captain, readCaptainClaims());
        return moving.length > 0 && canOperateThreads(moving)
          ? { captain, threads: moving, row: target.row }
          : null;
      }
    }
    return null;
  };
  const pointerOutsideThreadList = (point: { x: number; y: number }) => {
    // Search results replace the thread list, so only one of them is mounted.
    const bounds = (threadListRef.current ?? searchResultsListRef.current)?.getBoundingClientRect();
    return bounds !== undefined && (point.x < bounds.left || point.x > bounds.right);
  };
  // The path out of the list often crosses dnd-kit's edge zone, which autoscrolls the sidebar.
  const restoreDragScroll = () => {
    const scroll = dragScrollRef.current;
    if (!scroll) return;
    scroll.outside = true;
    if (scroll.viewport.scrollTop !== scroll.top) scroll.viewport.scrollTop = scroll.top;
  };
  // Names the grabbed row, or the first of `moving` when that row itself stays.
  const contextDragTitle = (moving?: ReadonlyArray<EnvironmentThreadShell>) => {
    const dragKey = contextDragKeyRef.current ?? "";
    const threadRef = parseScopedThreadKey(dragKey);
    const grabbed =
      moving === undefined || moving.some((thread) => threadShellKey(thread) === dragKey)
        ? threadRef && readThreadShell(threadRef)
        : moving[0];
    return groupDragThreads(dragKey)[0]?.group?.name || grabbed?.title.trim() || gt`Thread`;
  };
  // A captain is looked up by where the rows are, so a drag that comes back in restores them first.
  const returnDragToList = () => {
    const scroll = dragScrollRef.current;
    if (!scroll?.outside) return;
    // The list regains the labels' room before the scroll back, or a short list clamps it.
    flushSync(() =>
      setDragState((current) => (current === null ? null : { ...current, contextDrag: false })),
    );
    scroll.outside = false;
    scroll.viewport.scrollTop = scroll.top + scroll.labelHeight;
  };
  const moveThreadContextDrag = (point: { x: number; y: number }) => {
    // Search results cannot reorder, so their context preview starts inside the list.
    const contextDrag = searchResultsListRef.current !== null || pointerOutsideThreadList(point);
    if (!contextDrag) returnDragToList();
    const captainMove = contextDrag ? null : resolveCaptainMove(point);
    const overCaptain = captainMove !== null;
    const folderMove = contextDrag || overCaptain ? null : resolveFolderMove(point);
    const overFolder = folderMove !== null;
    const updateDragState = () =>
      setDragState((current) =>
        current === null ||
        (current.contextDrag === contextDrag &&
          current.overCaptain === overCaptain &&
          current.overFolder === overFolder)
          ? current
          : { ...current, contextDrag, overCaptain, overFolder },
      );
    updateDragState();
    showMoveTarget(captainMove?.row ?? folderMove?.row ?? null);
    if (!contextDrag) {
      if (captainMove !== null) {
        moveThreadContextDragGhost(point, {
          title: contextDragTitle(captainMove.threads),
          count: captainMove.threads.length,
          action: gt`Move to ${{ captain: captainMove.captain.title }}`,
        });
        return true;
      }
      if (folderMove === null) {
        endThreadContextDrag();
        return false;
      }
      moveThreadContextDragGhost(point, {
        title: folderMove.thread.title.trim() || gt`Thread`,
        count: 1,
      });
      return true;
    }
    restoreDragScroll();
    moveThreadContextDragGhost(point, {
      title: contextDragTitle(),
      count: contextDragThreads().length,
    });
    return true;
  };
  const dropThreadContextDrag = (point: { x: number; y: number }) => {
    if (!pointerOutsideThreadList(point)) returnDragToList();
    const captainMove = resolveCaptainMove(point);
    if (captainMove) {
      clearSelection();
      void moveToCaptain(threadRefsOf(captainMove.threads), {
        to: captainRefOf(captainMove.captain),
      });
      return true;
    }
    const folderMove = resolveFolderMove(point);
    if (folderMove) {
      const { thread, projectId } = folderMove;
      openThreadWorkspaceDialog(
        scopeThreadRef(thread.environmentId, thread.id),
        "project",
        projectId,
      );
      return true;
    }
    if (!pointerOutsideThreadList(point)) return false;
    restoreDragScroll();
    dropThreadContext(point, contextDragThreads());
    return true;
  };
  // useSensor memoizes options identity; fresh options rebuild DndContext and every sortable row.
  const pointerSensorOptions = {
    distance: SIDEBAR_DRAG_DISTANCE,
    onAttach: attachDragSensor,
    onFinish: finishThreadDrag,
    onMove: moveThreadContextDrag,
    onDrop: dropThreadContextDrag,
    commitReleasePosition: true,
  };
  const dndSensors = useSensors(useSensor(SidebarPointerSensor, pointerSensorOptions));
  const sectionByThreadKeyRef = useRef(sectionByThreadKey);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- publishes committed list data to refs read by stable drag and sweep callbacks
  useLayoutEffect(() => {
    projectGroupsRef.current = projectGroups;
    orderedThreadKeysRef.current = orderedThreadKeys;
    threadByKeyRef.current = threadByKey;
    settledThreadKeysRef.current = settledThreadKeys;
    snoozedThreadKeysRef.current = snoozedThreadKeys;
    sectionByThreadKeyRef.current = sectionByThreadKey;
  });
  const startActionSweep = useStableCallback(
    (threadRef: ScopedThreadRef, action: SidebarSweepAction, event: PointerEvent) => {
      const originKey = scopedThreadKey(threadRef);
      const originSection = sectionByThreadKeyRef.current.get(originKey);
      const canApply = (key: string) => {
        const thread = threadByKeyRef.current.get(key);
        return (
          thread !== undefined &&
          sectionByThreadKeyRef.current.get(key) === originSection &&
          serverConfigs.has(thread.environmentId)
        );
      };
      let targetKey: string | null = null;
      let sweptKeys: string[] = [];
      const sweepTo = (key: string | null) => {
        if (key === null || key === targetKey) return;
        targetKey = key;
        sweptKeys = resolveSidebarSweepKeys(orderedThreadKeysRef.current, originKey, key, canApply);
        setActionSweep({ action, keys: new Set(sweptKeys) });
      };
      dragSensorRef.current = new SidebarPointerSensor({
        active: originKey,
        event,
        options: {
          distance: SIDEBAR_DRAG_DISTANCE,
          onAttach: () => {},
          onFinish: () => {
            dragSensorRef.current = null;
            setActionSweep(null);
          },
          // Leaving the list backs out of the press: show no sweep, and a release there applies nothing.
          onMove: (point) => {
            if (!pointerOutsideThreadList(point)) return false;
            targetKey = null;
            sweptKeys = [];
            setActionSweep(null);
            return true;
          },
          onDrop: pointerOutsideThreadList,
        },
        onPending: () => {},
        onStart: () => sweepTo(originKey),
        onMove: ({ y }) =>
          sweepTo(threadListRef.current && sidebarThreadKeyAtY(threadListRef.current, y)),
        onEnd: () => {
          const keys = sweptKeys.filter(canApply);
          if (action === "settle") {
            settleThreads(keys);
            return;
          }
          for (const key of keys) {
            const ref = parseScopedThreadKey(key);
            if (ref === null) continue;
            if (action === "unsettle") attemptUnsettle(ref);
            else attemptUnsnooze(ref);
          }
        },
        onCancel: () => {},
        onAbort: () => {},
      });
    },
  );
  // Release during render when server state catches up so canonical order appears in the same frame.
  if (
    optimisticDrop !== null &&
    isOptimisticDropReleased({
      optimisticDrop,
      activeView: activeThreadView,
      threads,
      pinnedKeys,
      activeKeys,
      now: snoozeNow,
    })
  ) {
    setOptimisticDrop(null);
  }
  const attemptPin = useStableCallback((threadRef: ScopedThreadRef) => {
    if (!activeViewPinningEnabled) return;
    if (!activeViewUsesDefaultPins) {
      const shell = readThreadShell(threadRef);
      if (shell?.settledOverride === "settled") {
        attemptUnsettle(threadRef);
      } else if (shell && effectiveSnoozed(shell, { now: new Date().toISOString() })) {
        attemptUnsnooze(threadRef);
      }
      setThreadPinnedInView(activeThreadView.id, scopedThreadKey(threadRef), true);
      return;
    }
    void (async () => {
      const result = await pinThread(threadRef);
      if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
        const error = squashAtomCommandFailure(result);
        toastManager.add(
          stackedThreadToast({
            type: "error",
            title: gt`Failed to pin thread`,
            description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
          }),
        );
      }
    })();
  });
  const attemptUnpin = useStableCallback(
    (
      threadRef: ScopedThreadRef,
      confirmation?: ReturnType<typeof requestThreadGroupUnpinConfirmation>,
    ) => {
      if (!activeViewPinningEnabled) return;
      if (!activeViewUsesDefaultPins) {
        setThreadPinnedInView(activeThreadView.id, scopedThreadKey(threadRef), false);
        return;
      }
      void (async () => {
        const result = await confirmAndUnpinThread(threadRef, confirmation);
        if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
          const error = squashAtomCommandFailure(result);
          toastManager.add(
            stackedThreadToast({
              type: "error",
              title: gt`Failed to unpin thread`,
              description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
            }),
          );
        }
      })();
    },
  );
  const pinThreadGroup = useStableCallback((outlineId: string) => {
    if (!activeViewPinningEnabled) return;
    const outline = groupOutlines.get(outlineId);
    if (!outline) return;
    const targets = groupPinTargets(outline);
    if (!activeViewUsesDefaultPins) {
      setThreadsPinnedInView(
        activeThreadView.id,
        targets.map(threadShellKey),
        outline.section !== "pinned",
      );
      return;
    }
    if (!checkThreadOperations(targets, undefined, messages)) return;
    const refs = targets.map((member) => scopeThreadRef(member.environmentId, member.id));
    if (outline.section === "pinned") {
      const confirmation = requestThreadGroupUnpinConfirmation(outline.group.name);
      for (const ref of refs) attemptUnpin(ref, confirmation);
    } else {
      // Each pin goes to the top of Pinned, so pin the last thread first.
      for (const ref of refs.toReversed()) attemptPin(ref);
    }
  });

  const handleThreadDragStart = (event: DragStartEvent) => {
    const activeKey = String(event.active.id);
    contextDragKeyRef.current = activeKey;
    // A group moves within its section only, so its drag shows no section labels.
    const draggedGroup = groupOutlines.has(activeKey);
    const activeSection =
      sectionByThreadKey.get(activeKey) ?? groupOutlines.get(activeKey)?.section;
    if (activeSection === undefined) return;
    listMotionRef.current?.suspend();
    const list = threadListRef.current;
    const viewport = list?.closest('[data-slot="scroll-area-viewport"]');
    // The labels are sized in rem, and the interface font size setting changes the root size.
    const labelHeight =
      (SIDEBAR_DRAG_LABEL_HEIGHT *
        Number.parseFloat(getComputedStyle(document.documentElement).fontSize)) /
      16;
    const effectiveLabelHeight = activeViewPinningEnabled ? labelHeight : 0;
    // dnd-kit compensates for the headers above the lifted row once, on pickup.
    dragScrollRef.current =
      viewport &&
      (projectFolders === null || activeSection === "pinned") &&
      activeSection !== "working" &&
      !draggedGroup
        ? {
            viewport,
            top: viewport.scrollTop,
            labelHeight: effectiveLabelHeight * (activeSection === "pinned" ? 1 : 2),
            outside: false,
          }
        : null;
    // The lifted row stops under the label of the first section it can drop in.
    const header = list?.querySelector<HTMLElement>(
      (draggedGroup && activeSection === "active") || !activeViewPinningEnabled
        ? '[data-testid="sidebar-pinned-divider"]'
        : '[data-testid="sidebar-pinned-header"]',
    );
    if (list && header) {
      const listRect = list.getBoundingClientRect();
      const scale = list.offsetWidth > 0 ? listRect.width / list.offsetWidth : 1;
      dragLabelOffsetRef.current =
        header.getBoundingClientRect().top -
        listRect.top +
        (draggedGroup ? 0 : effectiveLabelHeight * scale);
    } else {
      dragLabelOffsetRef.current = 0;
    }
    const heading = draggedGroup
      ? list?.querySelector(`[data-sidebar-row="${CSS.escape(activeKey)}"]`)?.closest("li")
      : null;
    let carried = null;
    if (heading && viewport) {
      const members = new Set(groupOutlines.get(activeKey)!.members.map(threadShellKey));
      let last: Element = heading;
      for (
        let row = heading.nextElementSibling;
        row instanceof HTMLElement && members.has(row.dataset.threadItem ?? "");
        row = row.nextElementSibling
      ) {
        last = row;
      }
      carried = {
        height: last.getBoundingClientRect().bottom - heading.getBoundingClientRect().bottom,
        contentHeight: viewport.scrollHeight,
      };
    }
    dragCarriedRef.current = carried;
    const firstShelf = list?.querySelector(
      '[data-testid="sidebar-working-header"], [data-testid="sidebar-snoozed-header"], [data-testid="sidebar-settled-header"]',
    );
    const scale = labelHeight / SIDEBAR_DRAG_LABEL_HEIGHT;
    // Match the sorting strategy's measured card height and fallback when the list has only slim rows.
    const cardGrowth =
      activeSection === "settled" || activeSection === "snoozed"
        ? (list
            ?.querySelector('[data-testid="sidebar-row-card"]')
            ?.closest("li")
            ?.getBoundingClientRect().height ?? 82 * scale) -
          36 * scale
        : 0;
    const hints =
      Number(
        activeThreads.length === 0 || (activeSection === "active" && activeThreads.length === 1),
      ) +
      Number(
        renderedSettledThreads.length === 0 ||
          (activeSection === "settled" && renderedSettledThreads.length === 1),
      );
    setDragState({
      activeKey,
      activeSection,
      targetSection: activeSection,
      targetGroup: outlines.get(activeKey)?.group.id ?? null,
      contextDrag: false,
      overCaptain: false,
      overFolder: false,
      // Two labels, the hints, and a slim row turning into a card, less the space above the shelves
      // and the room the list gains for the labels.
      reach:
        2 * effectiveLabelHeight +
        hints * (36 * scale + 1) +
        cardGrowth -
        (firstShelf ? Number.parseFloat(getComputedStyle(firstShelf).marginTop) : 0) -
        (viewport && dragScrollRef.current
          ? Math.max(
              0,
              viewport.clientHeight + dragScrollRef.current.labelHeight - viewport.scrollHeight,
            )
          : 0),
      occurredAt: new Date().toISOString(),
      activationY:
        event.activatorEvent instanceof PointerEvent ? event.activatorEvent.clientY : null,
    });
  };
  const hasProjectFolders = projectFolders !== null && projectFolders.length > 0;
  // Subscribe to draft content only when an otherwise empty sidebar could toggle its empty state.
  const canShowEmptyState =
    showThreadList &&
    draftIds.length === 0 &&
    !hasProjectFolders &&
    pinnedThreads.length +
      activeThreads.length +
      workingCount +
      notSettledThreads.length +
      snoozedThreads.length +
      hiddenThreads.length ===
      0 &&
    (settledCount === 0 || scopedProjectGroups.length > 0);
  const showEmptyState = useComposerDraftStore(
    (store) =>
      canShowEmptyState &&
      !Object.entries(store.draftThreadsByThreadKey).some(
        ([draftKey, session]) =>
          session.promotedTo == null &&
          !excludedEnvironmentIds.has(session.environmentId) &&
          (scopedProjectKeys === null ||
            scopedProjectKeys.has(`${session.environmentId}:${session.projectId}`)) &&
          (draftTerminalLabel(session, draftTerminalLabels) !== null ||
            composerDraftHasUserContent(store.draftsByThreadKey[draftKey])),
      ),
  );
  const sidebarListItemsFresh = ((): readonly SidebarListItem[] => {
    const rowsOf = (
      list: readonly EnvironmentThreadShell[],
      section: SidebarSection,
    ): SidebarListItem[] =>
      list.flatMap((thread): SidebarListItem[] => {
        const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
        const outline = outlines.get(key);
        const captain = thread.captain ? { captain: true as const } : {};
        if (!outline) return [{ kind: "thread", key, section, ...captain }];
        const group = outline.group.id;
        return [
          ...(outline.members[0] === thread
            ? [
                {
                  kind: "group" as const,
                  key: outline.id,
                  section,
                  group,
                  ...(outline.collapsed ? { collapsed: true as const } : {}),
                },
              ]
            : []),
          {
            kind: "thread",
            key,
            section,
            group,
            // A collapsed group keeps the open thread's row, so the user can see where they are.
            ...(outline.collapsed && key !== routeRowThreadKey ? { hidden: true } : {}),
            ...captain,
          },
        ];
      });
    // Boring mode keeps a pinned open project or one the user filtered to, so it can start a thread.
    if (
      !hasProjectFolders &&
      pinnedThreads.length +
        activeThreads.length +
        workingCount +
        notSettledThreads.length +
        snoozedThreads.length +
        settledCount +
        otherWorkspacesCount +
        hiddenThreads.length ===
        0
    ) {
      return [];
    }
    const items: SidebarListItem[] = [{ kind: "marker", marker: "pinned-header" }];
    const pinnedRows = rowsOf(pinnedThreads, "pinned");
    items.push(...pinnedRows);
    items.push({ kind: "marker", marker: "pinned-divider" });
    const activeRows = rowsOf(activeThreads, "active");
    items.push({ kind: "marker", marker: "active-placeholder" });
    items.push(...activeRows);
    if (workingCount > 0) {
      items.push({ kind: "marker", marker: "working-header" });
      items.push(...rowsOf(visibleWorkingThreads, "working"));
    }
    if (notSettledThreads.length > 0) {
      items.push({ kind: "marker", marker: "not-settled-header" });
      items.push(...rowsOf(visibleNotSettledThreads, "notSettled"));
    }
    if (snoozedThreads.length > 0) {
      items.push({ kind: "marker", marker: "snoozed-header" });
      items.push(...rowsOf(visibleSnoozedThreads, "snoozed"));
    }
    items.push({ kind: "marker", marker: "settled-header" });
    const settledRows = rowsOf(renderedSettledThreads, "settled");
    items.push({ kind: "marker", marker: "settled-placeholder" });
    items.push(...settledRows);
    if (otherWorkspacesThreads.length > 0) {
      items.push({ kind: "marker", marker: "other-workspaces-header" });
      items.push(...rowsOf(visibleOtherWorkspacesThreads, "otherWorkspaces"));
    }
    if (hiddenThreads.length > 0) {
      items.push({ kind: "marker", marker: "hidden-header" });
      items.push(...rowsOf(visibleHiddenThreads, "hidden"));
    }
    return items;
  })();
  // Preserve the list while streamed updates leave order unchanged to retain row memoization.
  const sidebarListItemsKey = sidebarListItemsFresh
    .map((item) =>
      item.kind === "marker"
        ? item.marker
        : item.section +
          ":" +
          item.key +
          (item.kind === "thread" && item.group
            ? ":" + item.group + (item.hidden ? ":hidden" : "")
            : item.kind === "group" && item.collapsed
              ? ":collapsed"
              : "") +
          (item.kind === "thread" && item.captain ? ":captain" : ""),
    )
    .join("\n");
  const [sidebarListItemsState, setSidebarListItems] = useState(sidebarListItemsFresh);
  const [sidebarListItemsKeyState, setSidebarListItemsKeyState] = useState(sidebarListItemsKey);
  let sidebarListItems = sidebarListItemsState;
  if (sidebarListItemsKeyState !== sidebarListItemsKey) {
    setSidebarListItemsKeyState(sidebarListItemsKey);
    setSidebarListItems(sidebarListItemsFresh);
    // Update the local list too; threadByKey already omits rows moved into collapsed shelves.
    sidebarListItems = sidebarListItemsFresh;
  }
  // Nothing below Pinned takes a drop between folders, and the sorting strategy has no place for
  // folder headers, so those rows stay out of it.
  const sortableListItems =
    projectFolders !== null && dragState?.activeSection === "pinned"
      ? sidebarListItems.slice(
          0,
          sidebarListItems.findIndex(
            (item) => item.kind === "marker" && item.marker === "pinned-divider",
          ) + 1,
        )
      : sidebarListItems;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- cancels the dnd-kit drag sensor when the dragged row leaves the list
  useEffect(() => {
    if (
      dragState !== null &&
      !sidebarListItems.some((item) => item.kind !== "marker" && item.key === dragState.activeKey)
    ) {
      cancelThreadDrag();
    }
  }, [cancelThreadDrag, dragState, sidebarListItems]);
  // Only order, section, or draft changes need layout reads and motion.
  const listMotionLayoutKey = [
    sidebarListItemsKey,
    projectFolders
      ?.map(
        (folder) =>
          `${folder.group.projectKey}:${folder.canShowLess}:${folder.threads.map(threadShellKey).join(",")}`,
      )
      .join("\n") ?? "",
    draftIds.join("\n"),
  ].join("\0");
  const listMotionAnimate = dragState === null && sidebarListItems.length + draftIds.length > 0;
  // Cache on both fields so layout-key changes trigger the effect even when animate is unchanged.
  const listMotionPass = { layoutKey: listMotionLayoutKey, animate: listMotionAnimate };
  const shelfLayoutKey = [
    workingShelfExpanded,
    notSettledShelfExpanded,
    snoozedShelfExpanded,
    settledShelfExpanded,
    hiddenShelfExpanded,
    showEmptyState,
  ].join(":");
  const previousShelfLayoutKeyRef = useRef(shelfLayoutKey);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- records moved rows and updates list motion after each layout-affecting commit
  useLayoutEffect(() => {
    shiftGuardRef.current?.update();
    // Expanding a shelf or hiding the empty state shifts offsets even for stationary rows.
    const shelvesUnchanged = previousShelfLayoutKeyRef.current === shelfLayoutKey;
    previousShelfLayoutKeyRef.current = shelfLayoutKey;
    listMotionRef.current?.update(listMotionPass.animate && shelvesUnchanged);
  }, [listMotionPass, shelfLayoutKey]);
  const handleThreadDragOver = (event: DragOverEvent) => {
    const rawTarget = event.over
      ? resolveSidebarDropTarget(sidebarListItems, String(event.active.id), String(event.over.id))
      : null;
    const target = !activeViewPinningEnabled && rawTarget?.section === "pinned" ? null : rawTarget;
    const targetSection = target?.section ?? null;
    const targetGroup = target?.group ?? null;
    setDragState((current) =>
      current === null ||
      current.activeKey !== String(event.active.id) ||
      (current.targetSection === targetSection && current.targetGroup === targetGroup)
        ? current
        : { ...current, targetSection, targetGroup },
    );
  };

  // Keep non-drag orders constant to preserve sorting strategy and row identity during streaming.
  const draggedSettledOrder =
    dragState === null
      ? NO_DRAGGED_ORDER
      : resolveDraggedSettledOrder(dragState, threadByKey, settledThreads);
  const operableEnvironments = useEnvironmentsWithScope(
    connectedEnvironmentIds.map((environmentId) => ({ environmentId })),
    AuthOrchestrationOperateScope,
  );
  const { pinnedKeysById, activeKeysById, reorderableKeys } = deriveSidebarReorderKeys({
    enabled: dragState !== null,
    threads: listedThreads,
    activeThreads,
    visibleThreads,
    workingShelfEnabled,
    inboxReturnAt,
    draggableThreadKeys,
    threadByKey,
    operableEnvironments,
  });
  const draggedKey = dragState?.activeKey;
  const dragActivationY = dragState?.activationY;
  // What dropping the dragged row on `overId` does. Null when the drop changes nothing.
  const planDrop = (activeKey: string, overId: string) => {
    const target = resolveSidebarDropTarget(sidebarListItems, activeKey, overId);
    if (target === null) return null;
    if (!activeViewPinningEnabled && target.section === "pinned") return null;
    const outline = groupOutlines.get(activeKey);
    const listed = outline?.section ?? sectionByThreadKey.get(activeKey);
    // Between folders, only a drag within Pinned changes the list.
    if (projectFolders !== null && (listed !== "pinned" || target.section !== "pinned"))
      return null;
    if (outline) {
      const pinned = target.section === "pinned";
      const order = pinned ? target.pinnedOrder : target.activeOrder;
      const current = pinned ? pinnedKeys : activeKeys;
      if (order.every((key, index) => key === current[index])) return null;
      // Unpinned members of a pinned group follow its pinned members and hold no place of their own.
      const members = outline.members.filter((member) => !pinned || isPinnedInActiveView(member));
      const thread = members[0];
      if (!thread) return null;
      if (pinned && !activeViewUsesDefaultPins) {
        return {
          target,
          thread,
          source: outline.section,
          group: undefined,
          plan: { kind: "reorder-pinned", order, assignments: [] } as const,
        };
      }
      const assignments = planSidebarGroupMove({
        members: members.map(threadShellKey),
        target,
        keysById: pinned ? pinnedKeysById : activeKeysById,
        reorderableKeys,
      });
      if (!assignments) return null;
      return {
        target,
        thread,
        source: outline.section,
        group: undefined,
        plan: pinned
          ? ({ kind: "reorder-pinned", order, assignments } as const)
          : ({
              kind: "move-active",
              order,
              assignments,
              unpin: false,
              unsettle: false,
              unsnooze: false,
            } as const),
      };
    }
    const thread = threadByKey.get(activeKey);
    if (thread === undefined || listed === undefined) return null;
    const activePinned = isPinnedInActiveView(thread);
    // An unpinned member of a pinned group lists under Pinned. A drop there pins it.
    const source = listed === "pinned" && !activePinned ? "active" : listed;
    const from = thread.group?.id ?? null;
    const to = target.group === null ? null : groupOutlinesByGroup.get(target.group)?.group;
    // A thread that comes back from Snoozed or Settled keeps its group wherever it lands.
    const canChangeGroup =
      activeViewGroupingEnabled &&
      (activeViewUsesDefaultGroups
        ? reorderableKeys.has(activeKey) && readEnvironmentThreadGroupsEnabled(thread.environmentId)
        : true);
    const group =
      to === undefined ||
      target.group === from ||
      (listed !== "pinned" && listed !== "active") ||
      !canChangeGroup
        ? undefined
        : { from, to };
    if (!activeViewUsesDefaultPins && target.section === "pinned") {
      if (source === "working" || target.stays) return null;
      const orderUnchanged =
        target.pinnedOrder.length === pinnedKeys.length &&
        target.pinnedOrder.every((key, index) => key === pinnedKeys[index]);
      if (listed === "pinned" && activePinned && orderUnchanged && group === undefined) {
        return null;
      }
      return {
        target,
        thread,
        source,
        group,
        plan:
          listed === "pinned" && activePinned
            ? ({ kind: "reorder-pinned", order: target.pinnedOrder, assignments: [] } as const)
            : ({
                kind: "pin",
                order: target.pinnedOrder,
                orderKey: undefined,
                extraAssignments: [],
              } as const),
      };
    }
    const plan = planSidebarThreadDrop({
      activeKey,
      activeSection: source,
      activePinned,
      activeSettled: thread.settledOverride === "settled",
      supportsSettlement: serverConfigs.has(thread.environmentId),
      target,
      pinnedOrder: pinnedKeys,
      pinnedKeysById,
      reorderableKeys,
      activeOrder: activeKeys,
      activeKeysById,
    });
    // A pin with no key goes to the top of Pinned, and the thread's group would go with it.
    if (
      (listed === "pinned" || target.group !== null) &&
      plan.kind === "pin" &&
      plan.orderKey === undefined
    )
      return null;
    if (plan.kind === "none") {
      // No plan also means the order could not be written. Only a drop that keeps the order and
      // leaves the group's first place alone can change the group with no key write.
      const order = target.section === "pinned" ? target.pinnedOrder : target.activeOrder;
      const current = target.section === "pinned" ? pinnedKeys : activeKeys;
      if (
        group === undefined ||
        target.section !== source ||
        target.heir !== undefined ||
        order.length !== current.length ||
        order.some((key, index) => key !== current[index])
      )
        return null;
    }
    return { target, thread, source, group, plan };
  };
  const dndCollisionDetection =
    draggedKey === undefined
      ? createSidebarCollisionDetection(() => true)
      : createSidebarCollisionDetection((id) => planDrop(draggedKey, id) !== null, {
          items: sidebarListItems,
          activationY: dragActivationY ?? null,
        });
  const handleThreadDragEnd = (event: DragEndEvent) => {
    // dnd-kit publishes `over` in an effect, one commit behind the measured collisions.
    const overId = event.collisions?.[0]?.id ?? event.over?.id;
    const planned = overId === undefined ? null : planDrop(String(event.active.id), String(overId));
    if (planned === null) return;
    const { plan, target, thread: activeThread, group } = planned;
    const activeKey = threadShellKey(activeThread);
    const threadRef = scopeThreadRef(activeThread.environmentId, activeThread.id);
    if (plan.kind === "settle" && isLatestPendingTriage(threadRef, "settle")) return;
    const assignments =
      plan.kind === "pin"
        ? [
            ...(plan.orderKey === undefined ? [] : [{ id: activeKey, orderKey: plan.orderKey }]),
            ...plan.extraAssignments,
          ]
        : plan.kind === "reorder-pinned" || plan.kind === "move-active"
          ? plan.assignments
          : [];
    const occurredAt = new Date().toISOString();
    const needsServerThreadOperation =
      plan.kind === "settle" ||
      (plan.kind === "move-active" &&
        ((plan.unpin && activeViewUsesDefaultPins) ||
          plan.unsettle ||
          plan.unsnooze ||
          plan.assignments.length > 0)) ||
      (plan.kind === "pin" &&
        (activeViewUsesDefaultPins ||
          activeThread.settledOverride === "settled" ||
          effectiveSnoozed(activeThread, { now: occurredAt }))) ||
      (plan.kind === "reorder-pinned" && activeViewUsesDefaultPins) ||
      (group !== undefined && activeViewUsesDefaultGroups);
    if (
      needsServerThreadOperation &&
      !checkThreadOperations(
        [activeKey, ...assignments.map(({ id }) => id)].flatMap((key) => {
          const thread = threadByKey.get(key);
          return thread ? [thread] : [];
        }),
        undefined,
        messages,
      )
    )
      return;
    const drop = {
      key: activeKey,
      sourceSection: planned.source,
      section: target.section,
      occurredAt,
      clearsSnooze:
        plan.kind === "pin" ||
        plan.kind === "settle" ||
        (plan.kind === "move-active" && plan.unsnooze),
      order:
        plan.kind === "settle"
          ? null
          : plan.kind !== "none"
            ? plan.order
            : target.section === "pinned"
              ? target.pinnedOrder
              : target.activeOrder,
      // Stored keys, not sort keys: an unpinned row gaining its implied key is not a foreign write.
      keysAtDrop:
        target.section === "active"
          ? new Map([...threadByKey].map(([key, thread]) => [key, thread.activeOrderKey ?? null]))
          : pinnedKeysById,
      assignedKeys: new Map(assignments.map(({ id, orderKey }) => [id, orderKey])),
      ...(group ? { group } : {}),
    };
    setOptimisticDrop(drop);
    void (async () => {
      const run = async (
        operation: Promise<AtomCommandResult<unknown, unknown>>,
        title: string,
      ) => {
        const result = await operation;
        if (result._tag === "Success") return true;
        setOptimisticDrop((current) => (current === drop ? null : current));
        if (!isAtomCommandInterrupted(result)) {
          const error = squashAtomCommandFailure(result);
          toastManager.add(
            stackedThreadToast({
              type: "error",
              title,
              description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
            }),
          );
        }
        return false;
      };
      switch (plan.kind) {
        case "settle": {
          const navigateAfterSettle = planParkNavigation(threadRef);
          if (navigateAfterSettle) departRouteThread(activeKey);
          const settled = await run(settleThread(threadRef), gt`Failed to settle thread`);
          if (
            settled &&
            shouldNavigateAfterThreadPark({
              threadKey: activeKey,
              currentThreadKey: readRouteThreadKey(router),
              action: "settle",
              now: new Date().toISOString(),
              thread: readThreadShell(threadRef),
            })
          )
            navigateAfterSettle?.();
          else stayOnRouteThread(activeKey);
          return;
        }
        case "move-active":
          if (plan.unpin) {
            if (!activeViewUsesDefaultPins) {
              setThreadPinnedInView(activeThreadView.id, activeKey, false);
            } else if (!(await run(unpinThread(threadRef), gt`Failed to unpin thread`))) {
              return;
            }
          }
          if (
            plan.unsettle &&
            !(await run(unsettleThread(threadRef), gt`Failed to un-settle thread`))
          )
            return;
          if (plan.unsnooze && !(await run(unsnoozeThread(threadRef), gt`Failed to wake thread`)))
            return;
          break;
        case "pin":
          if (!activeViewUsesDefaultPins) {
            if (
              activeThread.settledOverride === "settled" &&
              !(await run(unsettleThread(threadRef), gt`Failed to un-settle thread`))
            )
              return;
            if (
              effectiveSnoozed(activeThread, { now: drop.occurredAt }) &&
              !(await run(unsnoozeThread(threadRef), gt`Failed to wake thread`))
            )
              return;
            const pinnedOrderKeys = plan.order.filter((key) => {
              if (key === activeKey) return true;
              const candidate = threadByKey.get(key);
              return candidate !== undefined && isPinnedInActiveView(candidate);
            });
            reorderViewPinnedThreads(activeThreadView.id, pinnedOrderKeys);
            break;
          }
          if (
            !(await run(
              pinThread(threadRef, plan.orderKey === undefined ? {} : { orderKey: plan.orderKey }),
              gt`Failed to pin thread`,
            ))
          )
            return;
          break;
        case "reorder-pinned":
          if (!activeViewUsesDefaultPins) {
            const pinnedOrderKeys = plan.order.filter((key) => {
              const candidate = threadByKey.get(key);
              return candidate !== undefined && isPinnedInActiveView(candidate);
            });
            reorderViewPinnedThreads(activeThreadView.id, pinnedOrderKeys);
          }
          break;
        case "none":
          break;
      }
      const keyWrites =
        plan.kind === "pin"
          ? activeViewUsesDefaultPins
            ? plan.extraAssignments
            : []
          : plan.kind === "none"
            ? []
            : plan.kind === "reorder-pinned" && !activeViewUsesDefaultPins
              ? []
              : plan.assignments;
      for (const assignment of keyWrites) {
        const thread = threadByKey.get(assignment.id);
        if (thread === undefined) continue;
        const ref = scopeThreadRef(thread.environmentId, thread.id);
        if (
          !(await run(
            plan.kind === "move-active"
              ? reorderActiveThread(ref, assignment.orderKey)
              : // An unpinned member of a pinned group has no key to reorder. The key pins it.
                thread.pinnedAt == null
                ? pinThread(ref, { orderKey: assignment.orderKey })
                : reorderPinnedThread(ref, assignment.orderKey),
            plan.kind === "move-active"
              ? gt`Failed to reorder active threads`
              : gt`Failed to reorder pinned threads`,
          ))
        )
          return;
      }
      if (group) {
        if (!activeViewUsesDefaultGroups) {
          setViewThreadGroups(activeThreadView.id, [{ threadKey: activeKey, group: group.to }]);
        } else {
          await run(
            setThreadGroup({
              environmentId: activeThread.environmentId,
              input: {
                threadId: activeThread.id,
                group: group.to,
                expectedGroup: activeThread.group ?? null,
              },
            }),
            gt`Failed to update the thread group`,
          );
        }
      }
    })();
  };
  const performSnooze = async (
    threadRef: ScopedThreadRef,
    preset: Pick<SnoozePreset, "snoozedUntil">,
    opts: { coSnoozingKeys?: ReadonlySet<string> } = {},
  ) => {
    const threadKey = scopedThreadKey(threadRef);
    if (isLatestPendingTriage(threadRef, "snooze")) {
      return { status: "skipped" } as const;
    }
    const isRouteThread = readRouteThreadKey(router) === threadKey;
    const threadBefore = readThreadShell(threadRef);
    const optimisticMailboxAdvance =
      isMailboxViewMode &&
      isRouteThread &&
      isWebEnvironmentConnectedForMailbox(threadRef.environmentId) &&
      threadBefore !== null &&
      canSnooze(threadBefore, { now: new Date().toISOString() })
        ? planNextMailboxThreadTarget(threadRef, opts.coSnoozingKeys)
        : null;
    const navigateAfterSnooze =
      optimisticMailboxAdvance?.navigate ?? planParkNavigation(threadRef, opts.coSnoozingKeys);
    if (navigateAfterSnooze) departRouteThread(threadKey);
    const snoozePromise = snoozeThread(threadRef, preset.snoozedUntil);
    if (optimisticMailboxAdvance !== null) {
      optimisticMailboxAdvance.navigate();
    }
    const result = await snoozePromise;
    if (result._tag === "Failure") {
      stayOnRouteThread(threadKey);
      if (
        optimisticMailboxAdvance !== null &&
        readRouteThreadKey(router) === optimisticMailboxAdvance.nextThreadKey
      ) {
        void navigateToThread(threadRef);
      }
      return isAtomCommandInterrupted(result)
        ? ({ status: "interrupted" } as const)
        : ({ status: "failure", error: squashAtomCommandFailure(result) } as const);
    }
    if (optimisticMailboxAdvance === null) {
      if (
        shouldNavigateAfterThreadPark({
          threadKey,
          currentThreadKey: readRouteThreadKey(router),
          action: "snooze",
          now: new Date().toISOString(),
          thread: readThreadShell(threadRef),
        })
      ) {
        navigateAfterSnooze?.();
      } else {
        stayOnRouteThread(threadKey);
      }
    }
    return { status: "success" } as const;
  };
  const attemptSnooze = useStableCallback(
    (
      threadRef: ScopedThreadRef,
      preset: Pick<SnoozePreset, "snoozedUntil">,
      opts: { coSnoozingKeys?: ReadonlySet<string> } = {},
    ) => {
      void (async () => {
        const outcome = await performSnooze(threadRef, preset, opts);
        if (outcome.status === "failure") {
          toastManager.add(
            stackedThreadToast({
              type: "error",
              title: gt`Failed to snooze thread`,
              description: thrownErrorMessage(outcome.error, messages) ?? gt`An error occurred.`,
            }),
          );
          return;
        }
      })();
    },
  );
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers this sidebar's snooze handler in the module-level snoozeAndAdvance registry
  useEffect(() => registerSnoozeAndAdvance(attemptSnooze), [attemptSnooze]);

  const snoozeThreads = async (
    selectedThreads: readonly EnvironmentThreadShell[],
    preset: Pick<SnoozePreset, "snoozedUntil">,
  ) => {
    if (!checkThreadOperations(selectedThreads, true, messages)) return;
    const coSnoozingKeys = new Set(selectedThreads.map(threadShellKey));
    clearSelection();
    const outcomes = await Promise.all(
      selectedThreads.map(async (thread) => {
        const threadRef = scopeThreadRef(thread.environmentId, thread.id);
        const outcome = await performSnooze(threadRef, preset, { coSnoozingKeys });
        return { outcome, threadRef };
      }),
    );
    const snoozedThreadRefs = outcomes.flatMap(({ outcome, threadRef }) =>
      outcome.status === "success" ? [threadRef] : [],
    );
    const failures = outcomes.flatMap(({ outcome }) =>
      outcome.status === "failure" ? [outcome.error] : [],
    );

    if (failures.length > 0) {
      const firstError = failures[0];
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title:
            snoozedThreadRefs.length > 0
              ? gt`${plural(
                  { count: failures.length },
                  {
                    one: part`Failed to snooze ${{ count: failures.length }} thread`,
                    other: part`Failed to snooze ${{ count: failures.length }} threads`,
                  },
                )}`
              : gt`Failed to snooze threads`,
          description: thrownErrorMessage(firstError, messages) ?? gt`An error occurred.`,
        }),
      );
    }
  };

  const handleMultiSelectContextMenu = useStableCallback(
    async (position: { x: number; y: number }, source: ContextMenuSource) => {
      const api = readLocalApi();
      if (!api) return;
      const selectedThreadKeys = [...useThreadSelectionStore.getState().selectedThreadKeys];
      const threadKeys = selectedListedThreadKeys(orderedThreadKeysRef.current);
      if (threadKeys.length === 0) return;
      const count = threadKeys.length;
      const selectionNow = new Date();
      const selectedThreads = threadKeys.flatMap((threadKey) => {
        const thread = threadByKeyRef.current.get(threadKey);
        return thread ? [thread] : [];
      });
      const settlingThreads = selectedThreads.filter(
        (thread) => thread.settledOverride !== "settled",
      );
      const canSnoozeSelection = selectedThreads.every(
        (thread) =>
          serverConfigs.has(thread.environmentId) &&
          canSnooze(thread, { now: selectionNow.toISOString() }),
      );
      const titleRegenerationThreads = selectedThreads.filter((thread) =>
        serverConfigs.has(thread.environmentId),
      );
      const regeneratableTitleThreads = titleRegenerationThreads.filter(
        (thread) => thread.titleRegeneration == null,
      );
      const titleRegenerationMenuItem = buildBulkTitleRegenerationContextMenuItem(
        {
          supportedCount: titleRegenerationThreads.length,
          actionableCount: regeneratableTitleThreads.length,
        },
        messages,
      );
      const eligiblePinThreads = activeViewPinningEnabled
        ? activeViewUsesDefaultPins
          ? selectedThreads.filter((thread) => serverConfigs.has(thread.environmentId))
          : selectedThreads
        : [];
      const pinnedSelectedThreads = eligiblePinThreads.filter(isPinnedInActiveView);
      const unpinnedSelectedThreads = eligiblePinThreads.filter(
        (thread) => !isPinnedInActiveView(thread),
      );
      const pinMenuItem = buildBulkPinContextMenuItem(
        {
          unpinnedCount: unpinnedSelectedThreads.length,
        },
        messages,
      );
      const unpinMenuItem = buildBulkUnpinContextMenuItem(
        {
          pinnedCount: pinnedSelectedThreads.length,
        },
        messages,
      );
      const hiddenSelectedThreads = selectedThreads.filter((thread) =>
        isThreadHiddenInView(activeThreadView, threadShellKey(thread)),
      );
      const unhiddenSelectedThreads = selectedThreads.filter(
        (thread) => !isThreadHiddenInView(activeThreadView, threadShellKey(thread)),
      );
      const hideMenuItems = buildBulkHideFromViewContextMenuItems(
        {
          unhiddenCount: unhiddenSelectedThreads.length,
          hiddenCount: hiddenSelectedThreads.length,
        },
        messages,
      );
      const bulkWorkspaceEntries = readBulkThreadWorkspaceMenuEntries(selectedThreads);
      const showInWorkspaceMenuItem = buildShowInWorkspaceMenuItem(
        bulkWorkspaceEntries,
        messages,
        undefined,
        !canOperateThreads(selectedThreads),
      );
      // Same rule as the single-thread menu: only a settled, completed run can be marked unread.
      const markUnreadThreads = selectedThreads.filter(
        (thread) =>
          canMarkLatestRunUnread(thread.latestRun, thread.source) &&
          threadRuntimeCanArchive(thread.runtime),
      );
      // Presets sync across environments, so the first selected thread's stand for all.
      const menuOpenedAt = new Date();
      const snoozePresets = resolveSnoozePresets(
        menuOpenedAt,
        timestampFormat,
        selectedThreads[0]!.environmentId,
        messages,
      );
      const groups = joinableGroups(selectedThreads);
      const clicked = await settlePromise(() =>
        api.contextMenu.show(
          // Same groups as the single-thread menu: status, edit and organize, remove.
          joinMenuGroups([
            [
              ...(pinMenuItem
                ? [
                    {
                      ...pinMenuItem,
                      disabled:
                        activeViewUsesDefaultPins && !canOperateThreads(unpinnedSelectedThreads),
                    },
                  ]
                : []),
              ...(unpinMenuItem
                ? [
                    {
                      ...unpinMenuItem,
                      disabled:
                        activeViewUsesDefaultPins && !canOperateThreads(pinnedSelectedThreads),
                    },
                  ]
                : []),
              ...(canSnoozeSelection
                ? [
                    {
                      id: "snooze",
                      label: gt`Snooze (${{ count }})`,
                      disabled: !canOperateThreads(selectedThreads, true),
                      children: [
                        ...snoozePresets.map((preset) => ({
                          id: `snooze:${preset.id}`,
                          label: preset.label,
                          detail: preset.whenLabel,
                          disabled: !canOperateThreads(selectedThreads, true),
                        })),
                        {
                          id: "snooze:custom",
                          label: gt`Custom…`,
                          separatorBefore: snoozePresets.length > 0,
                          disabled: !canOperateThreads(selectedThreads, true),
                        },
                      ],
                    },
                  ]
                : []),
              {
                id: "settle",
                label: gt`Settle (${{ count: settlingThreads.length }})`,
                disabled: settlingThreads.length === 0 || !canOperateThreads(settlingThreads, true),
              },
              ...(markUnreadThreads.length > 0
                ? [
                    {
                      id: "mark-unread",
                      label: gt`Mark unread (${{ count: markUnreadThreads.length }})`,
                    },
                  ]
                : []),
              ...hideMenuItems,
            ],
            [
              ...(titleRegenerationMenuItem
                ? [
                    {
                      ...titleRegenerationMenuItem,
                      disabled:
                        titleRegenerationMenuItem.disabled ||
                        !canOperateThreads(regeneratableTitleThreads),
                    },
                  ]
                : []),
              ...(groups
                ? buildGroupMenuItems(
                    {
                      grouped: selectedThreads.some((thread) => thread.group),
                      groups,
                      disabled: activeViewUsesDefaultGroups && !canOperateThreads(selectedThreads),
                    },
                    messages,
                  )
                : []),
              ...(canOperateThreads(selectedThreads)
                ? buildCaptainMoveItems(readCaptainsFor(selectedThreads), messages)
                : []),
              ...(showInWorkspaceMenuItem ? [showInWorkspaceMenuItem] : []),
            ],
            [
              {
                id: "delete",
                label: gt`Delete (${{ count }})`,
                destructive: true,
                disabled: !canOperateThreads(selectedThreads),
              },
            ],
          ]),
          position,
          source,
        ),
      );
      if (clicked._tag === "Failure" || clicked.value === null) return;
      const actionTargets =
        clicked.value === "pin"
          ? unpinnedSelectedThreads
          : clicked.value === "unpin"
            ? pinnedSelectedThreads
            : clicked.value === "regenerate-title"
              ? regeneratableTitleThreads
              : clicked.value === "settle"
                ? settlingThreads.flatMap((thread) => {
                    const current = threadByKeyRef.current.get(
                      scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
                    );
                    return current && current.settledOverride !== "settled" ? [current] : [];
                  })
                : selectedThreads;
      if (clicked.value === "settle" && actionTargets.length === 0) return;
      const isViewLocalBulkAction =
        clicked.value === "hide-from-view" ||
        clicked.value === "unhide-from-view" ||
        ((clicked.value === "pin" || clicked.value === "unpin") && !activeViewUsesDefaultPins) ||
        ((clicked.value === "group" ||
          clicked.value === "ungroup" ||
          clicked.value.startsWith("group:")) &&
          !activeViewUsesDefaultGroups);
      if (
        clicked.value !== "mark-unread" &&
        !isViewLocalBulkAction &&
        !checkThreadOperations(actionTargets, isThreadTriageAction(clicked.value), messages)
      )
        return;
      // Read again: a group can be renamed or removed while the menu is open.
      const joined = joinableGroups(selectedThreads)?.find(
        (g) => clicked.value === `group:${g.id}`,
      );
      const captain = captainOfMenu(clicked.value, readCaptainsFor(selectedThreads));
      if (captain) {
        clearSelection();
        void moveToCaptain(threadRefsOf(selectedThreads), { to: captainRefOf(captain) });
        return;
      }
      if (joined || clicked.value === "group" || clicked.value === "ungroup") {
        clearSelection();
        if (joined)
          void setThreadGroups(selectedThreads.map((thread) => ({ thread, group: joined })));
        else if (clicked.value === "group")
          openThreadGroupDialog({ kind: "add", threads: selectedThreads });
        else void setThreadGroups(ungrouped(selectedThreads));
        return;
      }
      if (clicked.value?.startsWith("snooze:")) {
        const preset =
          clicked.value === "snooze:custom"
            ? await requestCustomSnooze()
            : pickSnoozePreset(
                snoozePresets,
                clicked.value.slice("snooze:".length),
                timestampFormat,
                selectedThreads[0]!.environmentId,
                messages,
              );
        if (preset) {
          await snoozeThreads(selectedThreads, preset);
        }
        return;
      }
      if (clicked.value === "pin") {
        if (!activeViewPinningEnabled) return;
        if (!activeViewUsesDefaultPins) {
          const nowIso = new Date().toISOString();
          for (const thread of unpinnedSelectedThreads) {
            const ref = scopeThreadRef(thread.environmentId, thread.id);
            if (thread.settledOverride === "settled") attemptUnsettle(ref);
            else if (effectiveSnoozed(thread, { now: nowIso })) attemptUnsnooze(ref);
          }
          setThreadsPinnedInView(
            activeThreadView.id,
            unpinnedSelectedThreads.map(threadShellKey),
            true,
          );
        } else {
          for (const thread of unpinnedSelectedThreads.toReversed()) {
            attemptPin(scopeThreadRef(thread.environmentId, thread.id));
          }
        }
        clearSelection();
        return;
      }
      if (clicked.value === "unpin") {
        if (!activeViewPinningEnabled) return;
        if (!activeViewUsesDefaultPins) {
          setThreadsPinnedInView(
            activeThreadView.id,
            pinnedSelectedThreads.map(threadShellKey),
            false,
          );
        } else {
          const confirmation =
            pinnedSelectedThreads.length > 1
              ? requestThreadsUnpinConfirmation(pinnedSelectedThreads.length)
              : undefined;
          for (const thread of pinnedSelectedThreads) {
            attemptUnpin(scopeThreadRef(thread.environmentId, thread.id), confirmation);
          }
        }
        clearSelection();
        return;
      }
      if (clicked.value.startsWith("workspace:")) {
        const targetWorkspaceId = T3WorkspaceProfileId.make(
          clicked.value.slice("workspace:".length),
        );
        const plan = planBulkThreadWorkspaceVisibilityChange({
          workspaceId: targetWorkspaceId,
          items: selectedThreads.map((thread) => ({
            item: thread,
            visibleWorkspaceIds: readThreadVisibleWorkspaceIds(
              scopeThreadRef(thread.environmentId, thread.id),
              thread.archivedAt,
            ),
          })),
        });
        clearSelection();
        if (plan.targets.length === 0) return;
        const results = await Promise.all(
          plan.targets.map((thread) => {
            const sentFromWorkspaceId = resolveExplicitSendSourceWorkspaceId({
              activeWorkspaceId: readActiveWorkspaceForEnvironment(thread.environmentId).id,
              targetWorkspaceId,
              visible: plan.visible,
            });
            return setThreadWorkspaceVisibilityImperative(
              scopeThreadRef(thread.environmentId, thread.id),
              targetWorkspaceId,
              plan.visible,
              ...(sentFromWorkspaceId !== null ? [{ sentFromWorkspaceId }] : []),
            );
          }),
        );
        const firstFailure = results.find(
          (result) => result._tag === "Failure" && !isAtomCommandInterrupted(result),
        );
        if (firstFailure && firstFailure._tag === "Failure") {
          const error = squashAtomCommandFailure(firstFailure);
          toastManager.add(
            stackedThreadToast({
              type: "error",
              title: gt`Failed to update workspace visibility`,
              description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
            }),
          );
        }
        return;
      }
      if (clicked.value === "hide-from-view") {
        const hideKeys = unhiddenSelectedThreads.map(threadShellKey);
        const hideKeySet = new Set(hideKeys);
        const advanceAfterHide =
          isMailboxViewMode &&
          routeThreadRef !== null &&
          routeThreadKey !== null &&
          hideKeySet.has(routeThreadKey)
            ? planNextMailboxThreadForExclude(routeThreadRef, hideKeySet)
            : null;
        setThreadsHiddenInView(activeThreadView.id, hideKeys, true);
        clearSelection();
        advanceAfterHide?.();
        return;
      }
      if (clicked.value === "unhide-from-view") {
        setThreadsHiddenInView(
          activeThreadView.id,
          hiddenSelectedThreads.map(threadShellKey),
          false,
        );
        clearSelection();
        return;
      }
      if (clicked.value === "regenerate-title") {
        clearSelection();
        const toast = titleRegenerationToast(
          await Promise.all(
            regeneratableTitleThreads.map((thread) =>
              regenerateThreadTitle({
                environmentId: thread.environmentId,
                input: { threadId: thread.id },
              }),
            ),
          ),
          messages,
        );
        if (toast) toastManager.add(toast);
        return;
      }
      if (clicked.value === "settle") {
        settleThreads(
          actionTargets.map((thread) =>
            scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
          ),
        );
        clearSelection();
        return;
      }
      if (clicked.value === "mark-unread") {
        for (const thread of markUnreadThreads) {
          markThreadUnread(scopeThreadRef(thread.environmentId, thread.id));
        }
        clearSelection();
        return;
      }
      if (clicked.value !== "delete") return;
      if (confirmThreadDelete) {
        const confirmed = await settlePromise(() =>
          api.dialogs.confirm(
            [
              gt`${plural(
                { count },
                {
                  one: part`Delete ${{ count }} thread?`,
                  other: part`Delete ${{ count }} threads?`,
                },
              )}`,
              gt`This permanently clears conversation history for these threads.`,
            ].join("\n"),
            { variant: "destructive" },
          ),
        );
        if (confirmed._tag === "Failure" || !confirmed.value) return;
      }
      if (
        !checkThreadOperations(
          threadKeys.flatMap((threadKey) => {
            const thread = threadByKeyRef.current.get(threadKey);
            return thread ? [thread] : [];
          }),
          undefined,
          messages,
        )
      )
        return;
      const { deletedThreadKeys, firstFailure } = await deleteSelectedThreadEntries({
        entries: threadKeys.map((threadKey) => ({ threadKey })),
        delete: async ({ threadKey }, deletedThreadKeys) => {
          const thread = threadByKeyRef.current.get(threadKey);
          if (!thread) return null;
          return deleteThread(scopeThreadRef(thread.environmentId, thread.id), {
            deletedThreadKeys,
          });
        },
      });
      if (firstFailure !== null) {
        const firstError = squashAtomCommandFailure(firstFailure);
        toastManager.add(
          stackedThreadToast({
            type: "error",
            title: gt`Failed to delete threads`,
            description: thrownErrorMessage(firstError, messages) ?? gt`An error occurred.`,
          }),
        );
      }
      removeFromSelection(
        getThreadKeysToDeselectAfterDelete(selectedThreadKeys, deletedThreadKeys, (threadKey) => {
          const threadRef = parseScopedThreadKey(threadKey);
          return threadRef !== null && readThreadShell(threadRef) !== null;
        }),
      );
    },
  );

  const handleDraftContextMenu = useStableCallback(
    (draftId: DraftId, position: { x: number; y: number }, source: ContextMenuSource) => {
      void (async () => {
        const api = readLocalApi();
        const session = useComposerDraftStore.getState().getDraftSession(draftId);
        if (!api || !session || session.promotedTo) return;
        const projectGroup = projectGroupsRef.current.find((group) =>
          group.memberProjectRefs.some(
            (ref) =>
              ref.environmentId === session.environmentId && ref.projectId === session.projectId,
          ),
        );
        const workspacePath =
          session.worktreePath ??
          projectByKey.get(`${session.environmentId}:${session.projectId}`)?.workspaceRoot;
        const clicked = await settlePromise(() =>
          api.contextMenu.show(
            buildDraftActionMenuItems(
              {
                hasPath: Boolean(workspacePath),
                hasBranch: Boolean(session.branch),
                hasProject: projectGroup != null,
              },
              messages,
            ),
            position,
            source,
          ),
        );
        if (clicked._tag === "Failure") return;
        switch (clicked.value) {
          case "project-settings":
            if (projectGroup)
              openProjectSettings(projectGroup, {
                environmentId: session.environmentId,
                projectId: session.projectId,
              });
            return;
          case "copy-path":
            if (workspacePath) copyPathToClipboard(workspacePath, { path: workspacePath });
            return;
          case "copy-branch":
            if (session.branch) copyBranchToClipboard(session.branch, { branch: session.branch });
            return;
          case "discard": {
            // The menu may outlive draft promotion; discarding then would strand the send.
            const current = useComposerDraftStore.getState().getDraftSession(draftId);
            if (current && !current.promotedTo) discardComposerDraft(draftId);
            return;
          }
        }
      })();
    },
  );

  const handleThreadContextMenu = useStableCallback(
    (
      threadRef: ScopedThreadRef,
      position: { x: number; y: number },
      source: ContextMenuSource,
      fromSearch = false,
    ) => {
      void (async () => {
        const api = readLocalApi();
        if (!api) return;
        const threadKey = scopedThreadKey(threadRef);
        const selectionState = useThreadSelectionStore.getState();
        // Search results are not selectable rows, so they always act on their own thread.
        if (
          !fromSearch &&
          selectionState.hasSelection() &&
          selectionState.selectedThreadKeys.has(threadKey)
        ) {
          await handleMultiSelectContextMenu(position, source);
          return;
        }
        // Search results also reach threads in collapsed shelves or other workspaces.
        const thread =
          threadByKeyRef.current.get(threadKey) ??
          searchableThreads.find((candidate) => threadShellKey(candidate) === threadKey) ??
          searchCandidates.find((candidate) => threadShellKey(candidate) === threadKey);
        if (!thread) return;
        const threadWorkspacePath =
          thread.worktreePath ??
          projectByKey.get(`${thread.environmentId}:${thread.projectId}`)?.workspaceRoot ??
          null;
        const configLoaded = serverConfigs.has(thread.environmentId);
        const isRegeneratingTitle = thread.titleRegeneration != null;
        const isSettled = settledThreadKeysRef.current.has(threadKey);
        const isSnoozed = snoozedThreadKeysRef.current.has(threadKey);
        const isPinned = isPinnedInActiveView(thread);
        const canGroupThread =
          activeViewGroupingEnabled &&
          (!activeViewUsesDefaultGroups ||
            readEnvironmentThreadGroupsEnabled(thread.environmentId));
        const snoozePresets = resolveSnoozePresets(
          new Date(),
          timestampFormat,
          thread.environmentId,
          messages,
        );
        const canOperate = readEnvironmentScope(
          threadRef.environmentId,
          AuthOrchestrationOperateScope,
        );
        const lastVisitedAt = resolveThreadLastVisitedAt(
          thread.lastVisitedAt,
          useUiStateStore.getState().threadLastVisitedAtById[threadKey],
        );
        const canToggleUnread =
          !hasUnseenCompletion({ ...thread, lastVisitedAt }) &&
          (thread.lastVisitedAt === undefined || canOperate);
        const workspaceMenuEntries = readThreadWorkspaceMenuEntries(threadRef, thread.archivedAt);
        const archiveEverywhere = readShouldLabelArchiveEverywhere(
          threadRef,
          thread.archivedAt,
          thread.settledOverride,
        );
        // The menu item the user reads decides the action, also when the pop-out closes meanwhile.
        const wasPoppedOut = isThreadPoppedOut(threadRef);
        const clicked = await settlePromise(() =>
          api.contextMenu.show(
            buildSidebarThreadMenuItems(
              {
                canOperate,
                canTriage: threadTriagePermitted(threadRef.environmentId),
                ...(canGroupThread ? { grouped: !!thread.group } : {}),
                captain: captainMenuState(
                  thread,
                  readEnvironmentCaptainsEnabled(thread.environmentId),
                ),
                captains: readCaptainsFor([thread]),
                // Listed here only when its captain on another machine is gone.
                canLeaveCaptain: linkedCaptainOf(thread) !== null,
                ...(workspaceMenuEntries.length > 1 ? { workspaces: workspaceMenuEntries } : {}),
                archiveEverywhere,
                branch: thread.branch ?? null,
                isPinned,
                isSettled,
                isHiddenInView: isThreadHiddenInView(activeThreadView, threadKey),
                isSnoozed,
                canSnoozeNow: canSnooze(thread, { now: new Date().toISOString() }),
                isRegeneratingTitle,
                isRunning: !threadRuntimeCanArchive(thread.runtime),
                hasCompletedRun: canMarkLatestRunUnread(thread.latestRun, thread.source),
                canToggleUnread,
                canShareWithGuest: appAtomRegistry.get(
                  canShareWithGuestAtom(threadRef.environmentId),
                ),
                canMoveWorkspace: canMoveThreadWorkspace(thread),
                canContinueElsewhere:
                  threadCanStartHandoff(thread.handoff) &&
                  readCanMoveThreads(threadRef.environmentId),
                canTurnIntoProject: canTurnThreadIntoProject(threadRef),
                canRename: !fromSearch,
                // With Labs off, an open window still offers its way back.
                canPopout: threadPopoutsSupported && (threadPopoutWindowsEnabled || wasPoppedOut),
                isPoppedOut: wasPoppedOut,
                ...(threadKey === routeThreadKey
                  ? { shortcutLabel: (command) => shortcutLabelForCommand(keybindings, command) }
                  : {}),
                supports: {
                  settlement: configLoaded,
                  snooze: configLoaded,
                  pinning:
                    activeViewPinningEnabled && (activeViewUsesDefaultPins ? configLoaded : true),
                  titleRegeneration: configLoaded,
                },
                snoozePresets,
                confirmsDelete: confirmThreadDelete,
              },
              messages,
            ),
            position,
            source,
            { minWidth: 176 },
          ),
        );
        if (clicked._tag === "Failure" || clicked.value === null) return;
        const isViewLocalSingleAction =
          ((clicked.value === "pin" || clicked.value === "unpin") && !activeViewUsesDefaultPins) ||
          ((clicked.value === "group" || clicked.value === "ungroup") &&
            !activeViewUsesDefaultGroups);
        if (
          !isViewLocalSingleAction &&
          threadActionRequiresOperate(clicked.value) &&
          !checkThreadOperations([thread], isThreadTriageAction(clicked.value), messages)
        )
          return;
        if (clicked.value?.startsWith("workspace:")) {
          const workspaceId = T3WorkspaceProfileId.make(clicked.value.slice("workspace:".length));
          const currentEntry = readThreadWorkspaceMenuEntries(threadRef, thread.archivedAt).find(
            (entry) => entry.id === workspaceId,
          );
          if (!currentEntry) return;
          const nextVisible = !currentEntry.visible;
          const sentFromWorkspaceId = resolveExplicitSendSourceWorkspaceId({
            activeWorkspaceId: readActiveWorkspaceForEnvironment(threadRef.environmentId).id,
            targetWorkspaceId: workspaceId,
            visible: nextVisible,
          });
          const result = await setThreadWorkspaceVisibilityImperative(
            threadRef,
            workspaceId,
            nextVisible,
            ...(sentFromWorkspaceId !== null ? [{ sentFromWorkspaceId }] : []),
          );
          if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
            const error = squashAtomCommandFailure(result);
            toastManager.add(
              stackedThreadToast({
                type: "error",
                title: gt`Failed to update workspace visibility`,
                description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
              }),
            );
          }
          return;
        }
        if (clicked.value?.startsWith("snooze:")) {
          const preset =
            clicked.value === "snooze:custom"
              ? await requestCustomSnooze()
              : pickSnoozePreset(
                  snoozePresets,
                  clicked.value.slice("snooze:".length),
                  timestampFormat,
                  thread.environmentId,
                  messages,
                );
          if (preset) attemptSnooze(threadRef, preset);
          return;
        }
        const captain = captainOfMenu(clicked.value, readCaptainsFor([thread]));
        if (captain) {
          void moveToCaptain([threadRef], { to: captainRefOf(captain) });
          return;
        }
        switch (clicked.value) {
          case "new-thread-on-branch":
            if (isMobile) setOpenMobile(false);
            return newThreadOnBranch(thread, handleNewThread, messages);
          case "group":
            openThreadGroupDialog({ kind: "add", threads: [thread] });
            return;
          case "ungroup":
            void setThreadGroups(ungrouped([thread]));
            return;
          case "leave-captain": {
            const captain = linkedCaptainOf(thread);
            if (captain) void moveToCaptain([threadRef], { from: captain });
            return;
          }
          case "make-captain":
          case "end-captain":
            void setThreadCaptain(threadRef, clicked.value === "make-captain");
            return;
          case "popout":
            if (wasPoppedOut) closeThreadPopout(threadRef);
            else popOutThread(threadRef, messages);
            return;
          case "settle":
            attemptSettle(threadRef);
            return;
          case "unsettle":
            attemptUnsettle(threadRef);
            return;
          case "unsnooze":
            attemptUnsnooze(threadRef);
            return;
          case "pin":
            attemptPin(threadRef);
            return;
          case "unpin":
            attemptUnpin(threadRef);
            return;
          case "turn-into-project": {
            const result = await turnThreadIntoProject(threadRef);
            if (result._tag === "Success") {
              toastManager.add({
                type: "success",
                title: gt`Project created`,
                description: thread.title,
              });
            } else if (!isAtomCommandInterrupted(result)) {
              const error = squashAtomCommandFailure(result);
              toastManager.add(
                stackedThreadToast({
                  type: "error",
                  title: gt`Could not turn thread into a project`,
                  description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
                }),
              );
            }
            return;
          }
          case "rename":
            startThreadRename(threadRef, thread.title);
            return;
          case "share-guest":
            openGuestShareDialog(threadRef);
            return;
          case "move-workspace":
            openThreadWorkspaceDialog(threadRef, "project");
            return;
          case "continue-elsewhere":
            openThreadHandoffDialog(threadRef);
            return;
          case "regenerate-title": {
            if (isRegeneratingTitle) return;
            const toast = titleRegenerationToast(
              [
                await regenerateThreadTitle({
                  environmentId: threadRef.environmentId,
                  input: { threadId: threadRef.threadId },
                }),
              ],
              messages,
            );
            if (toast) toastManager.add(toast);
            return;
          }
          case "mark-unread":
            markThreadUnread(threadRef);
            return;
          case "hide-from-view": {
            const advanceAfterHide =
              isMailboxViewMode && threadKey === routeThreadKey
                ? planNextMailboxThreadStable(threadRef)
                : null;
            if (setThreadHiddenInView(activeThreadView.id, threadKey, true)) {
              advanceAfterHide?.();
            }
            return;
          }
          case "unhide-from-view":
            setThreadHiddenInView(activeThreadView.id, threadKey, false);
            return;
          case "copy-path":
            if (!threadWorkspacePath) {
              toastManager.add(
                stackedThreadToast({
                  type: "error",
                  title: gt`Path unavailable`,
                  description: gt`This thread does not have a workspace path to copy.`,
                }),
              );
              return;
            }
            copyPathToClipboard(threadWorkspacePath, { path: threadWorkspacePath });
            return;
          case "copy-branch":
            if (thread.branch) {
              copyBranchToClipboard(thread.branch, { branch: thread.branch });
            }
            return;
          case "copy-thread":
            void copyThreadReference(
              threadChipCopyTarget(threadRef, thread.title, configuredHostedAppUrl(), messages),
            );
            return;
          case "copy-thread-id":
            copyThreadIdToClipboard(thread.id, { threadId: thread.id });
            return;
          case "archive": {
            if (confirmThreadArchive) {
              const confirmed = await settlePromise(() =>
                api.dialogs.confirm(gt`Archive thread "${{ title: thread.title }}"?`),
              );
              if (confirmed._tag === "Failure" || !confirmed.value) return;
            }
            let didArchive = false;
            const result = await archiveThread(threadRef, {
              onArchived: () => {
                didArchive = true;
              },
            });
            if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
              const error = squashAtomCommandFailure(result);
              toastManager.add(
                stackedThreadToast({
                  type: "error",
                  title: didArchive
                    ? gt`Thread archived, but navigation failed`
                    : gt`Failed to archive thread`,
                  description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
                }),
              );
              return;
            }
            return;
          }
          case "delete": {
            if (confirmThreadDelete) {
              const confirmed = await settlePromise(() =>
                api.dialogs.confirm(
                  [
                    gt`Delete thread "${{ title: thread.title }}"?`,
                    gt`This permanently clears conversation history for this thread.`,
                  ].join("\n"),
                  { variant: "destructive" },
                ),
              );
              if (confirmed._tag === "Failure" || !confirmed.value) return;
            }
            const result = await deleteThread(threadRef);
            if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
              const error = squashAtomCommandFailure(result);
              toastManager.add(
                stackedThreadToast({
                  type: "error",
                  title: gt`Failed to delete thread`,
                  description: thrownErrorMessage(error, messages) ?? gt`An error occurred.`,
                }),
              );
              return;
            }
            return;
          }
          default:
            return;
        }
      })();
    },
  );
  const handleSearchResultContextMenu = useStableCallback(
    (threadRef: ScopedThreadRef, position: { x: number; y: number }, source: ContextMenuSource) =>
      handleThreadContextMenu(threadRef, position, source, true),
  );

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- subscribes to window keydown for thread navigation shortcuts using the current thread list
  useEffect(() => {
    const onWindowKeyDown = (event: KeyboardEvent, capture: boolean) => {
      if (event.defaultPrevented || event.repeat || isCommandPaletteOpen() || isModelPickerOpen()) {
        return;
      }
      // An input method commits its open word after this keydown, so switching now would move the word.
      if (event.isComposing || event.keyCode === 229) return;
      if (isInsideKeybindingCapture(event.target)) return;
      const command = resolveShortcutCommand(event, keybindings, {
        platform: navigator.platform,
        matchCommand: (candidate) =>
          capture
            ? threadTraversalDirectionFromCommand(candidate) !== null
            : threadJumpIndexFromCommand(candidate) !== null,
        readContext: () => threadShortcutContext(shortcutPanelRef),
      });
      const navigateToRowKey = (targetRowKey: string | null) => {
        if (!targetRowKey) return false;
        const targetDraftId = draftIdByRowKey.get(targetRowKey);
        const targetThread = threadByKey.get(targetRowKey);
        if (targetDraftId === undefined && !targetThread) return false;
        event.preventDefault();
        event.stopPropagation();
        if (targetDraftId !== undefined) navigateToDraft(targetDraftId);
        else if (targetThread)
          navigateToThread(scopeThreadRef(targetThread.environmentId, targetThread.id));
        return true;
      };
      // Traversal runs before a focused editor can consume the key. Jumps wait for the
      // bubble phase, because focused widgets (the SSH host suggestions) claim them.
      const traversalDirection = capture ? threadTraversalDirectionFromCommand(command) : null;
      const jumpIndex = capture ? null : threadJumpIndexFromCommand(command ?? "");
      if (traversalDirection === null && jumpIndex === null) return;
      if (blockConfirmationShortcut(event)) return;
      if (traversalDirection !== null) {
        navigateToRowKey(
          resolveAdjacentThreadId({
            threadIds: orderedRowKeys,
            currentThreadId: routeRowKey,
            direction: traversalDirection,
          }),
        );
        return;
      }
      if (jumpIndex === null) return;
      navigateToRowKey(orderedRowKeys[jumpIndex] ?? null);
    };
    const onCaptureKeyDown = (event: KeyboardEvent) => onWindowKeyDown(event, true);
    const onBubbleKeyDown = (event: KeyboardEvent) => onWindowKeyDown(event, false);
    window.addEventListener("keydown", onCaptureKeyDown, true);
    window.addEventListener("keydown", onBubbleKeyDown);
    return () => {
      window.removeEventListener("keydown", onCaptureKeyDown, true);
      window.removeEventListener("keydown", onBubbleKeyDown);
    };
  }, [
    draftIdByRowKey,
    keybindings,
    navigateToDraft,
    navigateToThread,
    orderedRowKeys,
    routeRowKey,
    shortcutPanelRef,
    threadByKey,
  ]);

  const showJumpHints = useThreadJumpHintsVisible(keybindings, shortcutPanelRef);
  const draftJumpLabelById = showJumpHints
    ? new Map(
        listedDraftIds.flatMap((id) => {
          const label = jumpLabelByKey.get(`draft:${id}`);
          return label ? [[id, label] as const] : [];
        }),
      )
    : null;

  const viewed = newThreadContext.activeThread ?? newThreadContext.activeDraftThread;
  const hasEnvironmentFilter = excludedEnvironmentIds.size > 0;
  const canReuseCurrentProject = shouldCreateNewThreadInCurrentProject(
    hasEnvironmentFilter,
    scopeGroups.length,
    projectGroups.length,
  );
  const handleNewThreadClick = (event?: ReactMouseEvent) => {
    const scopedProjectRef = resolveScopedNewThreadProjectRef({
      shiftKey: event?.shiftKey ?? false,
      scopedProjectGroups:
        hasEnvironmentFilter && scopeGroups.length === 1
          ? scopeGroups
          : boringSidebarEnabled
            ? []
            : scopedProjectGroups,
      viewed,
    });
    if (scopedProjectRef) {
      if (isMobile) setOpenMobile(false);
      void handleNewThread(readNewThreadProjectRef(scopedProjectRef));
      return;
    }
    if (event?.shiftKey || canReuseCurrentProject) {
      if (isMobile) setOpenMobile(false);
      // With no current or open project, such as when every project is archived, pick one.
      void startNewThreadFromContext({
        activeDraftThread: newThreadContext.activeDraftThread,
        activeThread: newThreadContext.activeThread ?? undefined,
        defaultProjectRef: newThreadContext.defaultProjectRef,
        handleNewThread: (ref) => handleNewThread(readNewThreadProjectRef(ref)),
      }).then((started) => {
        if (!started) openCommandPalette({ open: "new-thread-in" });
      });
      return;
    }
    if (isMobile) setOpenMobile(false);
    openCommandPalette({ open: "new-thread-in" });
  };

  const newThreadShortcutLabel =
    shortcutLabelForCommand(keybindings, "chat.new") ??
    (canReuseCurrentProject ? shortcutLabelForCommand(keybindings, "chat.newLocal") : undefined);
  const newThreadInProjectShortcutLabel = shortcutLabelForCommand(keybindings, "chat.newLocal");
  return (
    <SidebarFolderDrop>
      <SidebarChromeHeader isElectron={isElectron} />
      <SidebarContent
        ref={sidebarContentRef}
        className={cn(
          "min-h-full",
          // dnd-kit scrolls by the labels that open above the lifted row; a short list must have that room.
          dragState !== null &&
            activeViewPinningEnabled &&
            !isContextDrag &&
            !groupOutlines.has(dragState.activeKey) &&
            (dragState.activeSection === "pinned"
              ? "min-h-[calc(100%+1.5rem)]"
              : "min-h-[calc(100%+3rem)]"),
        )}
        fixedHeader={
          <SidebarGroup
            className="z-[1]"
            onBlur={(event) => {
              const next = event.relatedTarget;
              if (
                next &&
                (event.currentTarget.contains(next) || next === clearSearchHistoryRef.current)
              ) {
                return;
              }
              setRecentSearchesOpen(false);
              if (showRecentSearches) clearSearchHighlight();
            }}
          >
            <SidebarThreadHeader
              projectScope={
                <SidebarProjectScopeMenu
                  triggerRef={projectScopeTriggerRef}
                  environments={environments}
                  excludedEnvironmentIds={excludedEnvironmentIds}
                  onChangeEnvironmentFilter={changeEnvironmentFilter}
                  scopeGroups={scopeGroups}
                  scopedProjectGroups={scopedProjectGroups}
                  projectScopeKeys={projectScopeKeys}
                  showProjectEnvironments={showProjectEnvironments}
                  primaryEnvironmentId={primaryEnvironmentId}
                  environmentMachineById={environmentMachineById}
                  environmentLabelById={environmentLabelById}
                  keybindings={keybindings}
                  onSetProjectScopeKeys={setProjectScopeKeys}
                  onToggleProjectScopeKey={toggleProjectScopeKey}
                  onOpenProjectSettings={openProjectSettings}
                  onOpenAddProject={openAddProjectCommandPalette}
                  views={threadViews}
                  activeView={activeThreadView}
                  onSelectView={(viewId) => {
                    clearSelection();
                    selectThreadView(viewId);
                    scrollSidebarToTop(sidebarContentRef.current);
                  }}
                  onSaveView={saveThreadView}
                  onDeleteView={removeThreadView}
                />
              }
              onNewThread={handleNewThreadClick}
              newThreadDisabled={projects.length === 0}
              newThreadShortcutLabel={newThreadShortcutLabel}
              newThreadInProjectShortcutLabel={newThreadInProjectShortcutLabel}
              showNewThreadInProjectHint={!canReuseCurrentProject}
              searchInputRef={threadSearchInputRef}
              searchQuery={threadSearchQuery}
              onSearchQueryChange={changeThreadSearch}
              onSearchClick={() => {
                if (!isSearchingThreads && recentSearches.length > 0) setRecentSearchesOpen(true);
              }}
              onSearchKeyDown={handleThreadSearchKeyDown}
              isSearching={isSearchingThreads}
              searchResultKeys={searchResultKeys}
              searchHighlight={searchHighlight}
              onClearSearch={clearThreadSearch}
            />
            {scopedProjectGroups.length > 0 && !showEmptyState ? (
              <div className="mt-1 flex px-2">
                <SharedTooltipTrigger
                  label={<T>Show all projects</T>}
                  render={
                    <Button
                      variant="outline"
                      size="xs"
                      className="max-w-full"
                      onClick={(event) => {
                        setProjectScopeKeys([]);
                        // Clearing unmounts this button; keyboard clicks (detail 0) keep focus in the header.
                        if (event.detail === 0) projectScopeTriggerRef.current?.focus();
                      }}
                    />
                  }
                >
                  <span className="sr-only">
                    <T>Show all projects</T>
                  </span>
                  <ListFilterIcon aria-hidden />
                  <span className="truncate" dir="auto">
                    {scopedProjectGroups.map((project) => project.displayName).join(", ")}
                  </span>
                  <XIcon aria-hidden />
                </SharedTooltipTrigger>
              </div>
            ) : null}
          </SidebarGroup>
        }
      >
        <SidebarGroup className="flex-1" role="presentation">
          {showRecentSearches ? (
            <>
              <SidebarRecentSearches
                queries={recentSearches}
                highlight={searchHighlight}
                onHighlight={highlightHoveredSearchResult}
                onSelect={(query) => {
                  changeThreadSearch(query);
                  threadSearchInputRef.current?.focus();
                }}
              />
              <div className="mt-2 pl-0.5">
                <Button
                  ref={clearSearchHistoryRef}
                  size="xs-multiline"
                  variant="ghost-muted"
                  onPointerDown={(event) => event.preventDefault()}
                  onBlur={() => {
                    setRecentSearchesOpen(false);
                    clearSearchHighlight();
                  }}
                  onClick={() => {
                    changeThreadSearch("");
                    useSearchQueryHistoryStore.getState().clear();
                    threadSearchInputRef.current?.focus();
                  }}
                >
                  <span className="text-xs font-normal opacity-75">{gt`Clear search history`}</span>
                </Button>
              </div>
            </>
          ) : null}
          {isSearchingThreads ? (
            threadSearchResults.length > 0 ? (
              <DndContext
                sensors={dndSensors}
                autoScroll={false}
                onDragStart={(event) => {
                  contextDragKeyRef.current = String(event.active.id);
                }}
              >
                <SidebarThreadSearchResults
                  listRef={searchResultsListRef}
                  results={threadSearchResults}
                  resultKeys={searchResultKeys}
                  highlight={searchHighlight}
                  lostHighlightKey={lostSearchHighlightKey}
                  routeThreadKey={routeRowThreadKey}
                  settledThreadKeys={settledThreadKeys}
                  projectByKey={projectByKey}
                  projectIconFallbacksByKey={projectIconFallbacksByKey}
                  projectDisplayNameByKey={projectDisplayNameByKey}
                  environmentLabelById={environmentLabelById}
                  environmentMachineById={environmentMachineById}
                  providerEntriesByEnvironment={providerEntriesByEnvironment}
                  matchByKey={threadSearchMatchByKey}
                  searchQuery={threadSearchQuery}
                  searchMatchQuery={threadSearch.query}
                  onInteract={threadSearch.holdOrder}
                  onHighlight={highlightHoveredSearchResult}
                  onSelect={selectThreadSearchResult}
                  onContextMenu={handleSearchResultContextMenu}
                  onFileDropThreads={handleFileDrop}
                  getSentFromLabel={(thread) => getSentFromLabel(thread, messages)}
                />
              </DndContext>
            ) : (
              <p
                role="status"
                className="px-2 py-6 text-center text-xs text-sidebar-muted-foreground"
              >
                {threadSearch.isPending
                  ? gt`Searching thread messages…`
                  : threadSearch.failed
                    ? gt`Couldn't search thread messages`
                    : gt`No threads found`}
              </p>
            )
          ) : null}
          {/* A scope can hide every active thread; say so even when its project still has settled ones. */}
          {showEmptyState ? (
            <div className="flex flex-col items-center gap-2 px-2 py-6 text-center text-xs text-muted-foreground/60">
              {projects.length === 0 ? (
                <>
                  <span>
                    <T>No projects yet</T>
                  </span>
                  <button
                    type="button"
                    onClick={openAddProjectCommandPalette}
                    className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-sidebar-border px-2.5 py-1 text-2xs font-medium text-sidebar-muted-foreground transition-colors hover:bg-sidebar-row-hover hover:text-sidebar-foreground"
                  >
                    <PlusIcon className="-mx-0.5 size-3" />
                    <T>Add project</T>
                  </button>
                </>
              ) : scopedProjectGroups.length > 0 ? (
                <>
                  <span>
                    {settledCount > 0
                      ? scopedProjectGroups.length > 1
                        ? gt`No active threads in these projects`
                        : gt`No active threads in ${{ project: scopedProjectGroups[0]!.displayName }}`
                      : scopedProjectGroups.length > 1
                        ? gt`No threads in these projects yet`
                        : gt`No threads in ${{ project: scopedProjectGroups[0]!.displayName }} yet`}
                  </span>
                  <button
                    type="button"
                    onClick={() => setProjectScopeKeys([])}
                    className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-sidebar-border px-2.5 py-1 text-2xs font-medium text-sidebar-muted-foreground transition-colors hover:bg-sidebar-row-hover hover:text-sidebar-foreground"
                  >
                    <T>Show all projects</T>
                  </button>
                </>
              ) : hasEnvironmentFilter ? (
                <>
                  <span>
                    <T>No threads in the selected environments</T>
                  </span>
                  <button
                    type="button"
                    onClick={() => changeEnvironmentFilter(new Set())}
                    className="inline-flex cursor-pointer items-center gap-1.5 rounded-md border border-sidebar-border px-2.5 py-1 text-2xs font-medium text-sidebar-muted-foreground transition-colors hover:bg-sidebar-row-hover hover:text-sidebar-foreground"
                  >
                    <T>Show all environments</T>
                  </button>
                </>
              ) : (
                <T>No threads yet</T>
              )}
            </div>
          ) : null}
          {showThreadList ? (
            <DndContext
              sensors={dndSensors}
              autoScroll={rowsAtRest ? false : SIDEBAR_AUTO_SCROLL}
              collisionDetection={dndCollisionDetection}
              modifiers={dndModifiers}
              onDragStart={handleThreadDragStart}
              onDragOver={handleThreadDragOver}
              onDragEnd={handleThreadDragEnd}
            >
              <SidebarSortableContext
                items={sortableListItems}
                dragging={dragState !== null}
                enabled={!rowsAtRest}
                settledOrder={draggedSettledOrder}
                settledExpanded={settledShelfExpanded}
                settledVisibleCount={settledVisibleCount}
                routeThreadKey={routeRowThreadKey}
                snoozedThreadCount={snoozedThreads.length}
              >
                <ul
                  ref={attachTreeRef}
                  onKeyDown={(event) => {
                    // The browser would select the transcript even with focus on a sidebar row.
                    if (isScopedSelectAllEvent(event) && !isEditableFocused(event.target)) {
                      event.preventDefault();
                    }
                  }}
                  // Presentation flattens VoiceOver's list interaction boundary while preserving descendant
                  // controls.
                  role="presentation"
                  className={cn(
                    "relative flex flex-col gap-px",
                    sidebarListItems.length > 0 && "flex-1",
                    actionSweep !== null && "**:pointer-events-none",
                    // Projected rows (two boundary labels, two hints) extend the scroll range; a range that
                    // shrinks as the target changes clamps scrollTop and flips the target under a still pointer.
                    // A group drag projects none.
                    dragState !== null &&
                      !isContextDrag &&
                      !groupOutlines.has(dragState.activeKey) &&
                      "after:pointer-events-none after:absolute after:inset-x-0 after:-bottom-(--sidebar-drag-reach) after:h-px after:content-['']",
                  )}
                  style={
                    dragState === null
                      ? undefined
                      : ({ "--sidebar-drag-reach": `${dragState.reach}px` } as CSSProperties)
                  }
                >
                  {(() => {
                    const draggedOutline =
                      dragState === null || rowsAtRest
                        ? undefined
                        : groupOutlines.get(dragState.activeKey);
                    const renderThreadRow = (
                      thread: EnvironmentThreadShell,
                      section: SidebarSection,
                      // The tree row of the project folder this row sits in.
                      folderRow?: string,
                    ) => {
                      const threadKey = scopedThreadKey(
                        scopeThreadRef(thread.environmentId, thread.id),
                      );
                      const isCard =
                        section === "active" ||
                        section === "pinned" ||
                        section === "working" ||
                        section === "notSettled";
                      const outline = outlines.get(threadKey);
                      const rowVariant = outline
                        ? "outline"
                        : folderRow
                          ? folderRowsMultiline
                            ? "folder-multiline"
                            : "folder"
                          : isCard
                            ? "card"
                            : "slim";
                      return (
                        <MemoSortableThreadRow
                          key={threadKey}
                          sortableId={threadKey}
                          contextDrag={rowsAtRest}
                          sortableDisabled={
                            renamingThreadKey === threadKey ||
                            !draggableThreadKeys.has(threadKey) ||
                            optimisticDrop !== null
                          }
                          thread={thread}
                          variant={rowVariant}
                          lastInGroup={
                            outline?.collapsed === true || outline?.members.at(-1) === thread
                          }
                          followsGroupDrag={outline !== undefined && outline === draggedOutline}
                          dragInGroup={
                            dragState?.activeKey === threadKey && !rowsAtRest
                              ? dragState.targetSection !== "settled" &&
                                dragState.targetGroup !== null
                              : null
                          }
                          activeGroup={outline?.active}
                          layout={rowLayout}
                          section={section}
                          navigationParent={
                            outline?.id ??
                            folderRow ??
                            (section === "working" ||
                            section === "notSettled" ||
                            section === "snoozed" ||
                            section === "settled" ||
                            section === "otherWorkspaces" ||
                            section === "hidden"
                              ? `shelf:${section === "notSettled" ? "not-settled" : section === "otherWorkspaces" ? "other-workspaces" : section}`
                              : undefined)
                          }
                          variantAction={
                            section === "snoozed"
                              ? "unsnooze"
                              : section === "settled"
                                ? "unsettle"
                                : "settle"
                          }
                          settlementSupported={
                            section !== "otherWorkspaces" && serverConfigs.has(thread.environmentId)
                          }
                          snoozeSupported={
                            section !== "otherWorkspaces" && serverConfigs.has(thread.environmentId)
                          }
                          pinningSupported={
                            activeViewPinningEnabled &&
                            (activeViewUsesDefaultPins
                              ? serverConfigs.has(thread.environmentId)
                              : true)
                          }
                          multiplePullRequestsSupported={serverConfigs.has(thread.environmentId)}
                          isPinned={isPinnedInActiveView(thread)}
                          dropVerb={
                            dragState?.activeKey === threadKey
                              ? resolveSidebarDropVerb(dragState.activeSection, dragTargetSection)
                              : null
                          }
                          dragOverPinned={
                            dragState?.activeKey === threadKey && dragTargetSection === "pinned"
                          }
                          sweepAction={actionSweep?.keys.has(threadKey) ? actionSweep.action : null}
                          snoozedUntil={
                            section === "snoozed" && !outline?.sharedWakeAt
                              ? (thread.snoozedUntil ?? null)
                              : null
                          }
                          wokeAt={threadWokeAt(thread, { now: snoozeNow })}
                          isActive={routeRowThreadKey === threadKey}
                          revealRef={routeRowThreadKey === threadKey ? revealActiveRow : undefined}
                          isRouteThread={routeThreadKey === threadKey}
                          readOpensPullRequestsInRightPanel={readOpensPullRequestsInRightPanel}
                          jumpLabel={showJumpHints ? (jumpLabelByKey.get(threadKey) ?? null) : null}
                          environmentLabel={environmentLabelById.get(thread.environmentId) ?? null}
                          environmentMachine={
                            environmentMachineById.get(thread.environmentId) ?? "server"
                          }
                          sentFromLabel={getSentFromLabel(thread, messages)}
                          project={
                            projectByKey.get(`${thread.environmentId}:${thread.projectId}`) ?? null
                          }
                          projectIconFallbacks={projectIconFallbacksByKey.get(
                            `${thread.environmentId}:${thread.projectId}`,
                          )}
                          projectDisplayName={
                            projectDisplayNameByKey.get(
                              `${thread.environmentId}:${thread.projectId}`,
                            ) ?? null
                          }
                          providerEntryByInstanceId={
                            providerEntriesByEnvironment.get(thread.environmentId) ??
                            EMPTY_PROVIDER_ENTRIES
                          }
                          timestampFormat={timestampFormat}
                          onThreadClick={handleThreadClickStable}
                          onThreadActivate={navigateToThread}
                          onStartRename={startThreadRename}
                          onRenameTitleChange={setRenamingTitle}
                          onCommitRename={commitThreadRename}
                          onCancelRename={cancelThreadRename}
                          isRenaming={renamingThreadKey === threadKey}
                          renamingTitle={renamingThreadKey === threadKey ? renamingTitle : ""}
                          onContextMenu={handleThreadContextMenu}
                          onSettle={attemptSettleStable}
                          onActionSweepStart={startActionSweep}
                          onUnsettle={attemptUnsettle}
                          onSnooze={attemptSnooze}
                          onUnsnooze={attemptUnsnooze}
                          onUnpin={attemptUnpin}
                          onAcknowledgeWoke={acknowledgeWoke}
                          onFileDropThreads={handleFileDrop}
                        />
                      );
                    };
                    const from =
                      // The labels take room, which would move the rows from under a dragged group.
                      isContextDrag ||
                      (dragState !== null && groupOutlines.has(dragState.activeKey))
                        ? null
                        : (dragState?.activeSection ?? null);
                    const items: ReactNode[] = [
                      <SidebarDraftBlock
                        key="draft-sessions"
                        draftIds={draftIds}
                        routeDraftComposer={routeDraftComposer}
                        terminalLabels={draftTerminalLabels}
                        jumpLabelByDraftId={draftJumpLabelById}
                        projectByKey={projectByKey}
                        projectIconFallbacksByKey={projectIconFallbacksByKey}
                        projectDisplayNameByKey={projectDisplayNameByKey}
                        routeDraftId={routeDraftIdForRows}
                        layout={rowLayout}
                        onNavigateToDraft={navigateToDraft}
                        onDraftContextMenu={handleDraftContextMenu}
                        onFileDropDraft={handleFileDrop}
                      />,
                    ];
                    for (const item of sidebarListItems) {
                      if (item.kind === "group") {
                        const outline = groupOutlines.get(item.key);
                        if (!outline) continue;
                        const pinTargets = groupPinTargets(outline);
                        items.push(
                          <SidebarThreadGroup
                            key={outline.id}
                            outline={outline}
                            canEdit={
                              activeViewUsesDefaultGroups
                                ? canOperateThreads(outline.members)
                                : true
                            }
                            canSettle={canOperateThreads(outline.members, true)}
                            showPin={activeViewPinningEnabled}
                            canPin={
                              activeViewPinningEnabled &&
                              pinTargets.length > 0 &&
                              (!activeViewUsesDefaultPins ||
                                (pinTargets.every((member) =>
                                  serverConfigs.has(member.environmentId),
                                ) &&
                                  canOperateThreads(pinTargets)))
                            }
                            onPin={pinThreadGroup}
                            contextDrag={rowsAtRest}
                            // Snoozed and settled groups have no order, so they drag only onto a captain.
                            draggable={
                              optimisticDrop === null &&
                              (item.section === "pinned" ||
                                item.section === "active" ||
                                readCaptains().some(
                                  (captain) =>
                                    canOperateThreads([captain]) &&
                                    groupThreadsFor(outline.members, captain, readCaptainClaims())
                                      .length > 0,
                                ))
                            }
                            timestampFormat={timestampFormat}
                            onSnooze={(choice) => {
                              const members = outline.members.flatMap(({ environmentId, id }) => {
                                const live = readThreadShell(scopeThreadRef(environmentId, id));
                                return live?.group?.id === outline.group.id ? [live] : [];
                              });
                              const targets = threadGroupSnoozeTargets(
                                members,
                                new Date().toISOString(),
                              );
                              if (targets.length > 0) void snoozeThreads(targets, choice);
                            }}
                            onWake={() => {
                              if (!checkThreadOperations(outline.members, true, messages)) return;
                              for (const member of outline.members)
                                attemptUnsnooze(scopeThreadRef(member.environmentId, member.id));
                            }}
                            onToggle={() => toggleGroup(outline.section, outline.group.id)}
                            onSettle={() => {
                              if (!checkThreadOperations(outline.members, true, messages)) return;
                              if (outline.section === "settled") {
                                for (const member of outline.members)
                                  attemptUnsettle(scopeThreadRef(member.environmentId, member.id));
                              } else {
                                settleThreads(outline.members.map(threadShellKey));
                              }
                            }}
                            newThreadDestinations={() =>
                              threadGroupDestinations({
                                members: viewProjectedThreads.filter(
                                  (t) => t.group?.id === outline.group.id && t.archivedAt === null,
                                ),
                                projectLabel: (projectRef) => {
                                  const key =
                                    `${projectRef.environmentId}:${projectRef.projectId}` as const;
                                  const project = projectByKey.get(key);
                                  return project &&
                                    project.archivedAt == null &&
                                    connectedEnvironmentIds.includes(projectRef.environmentId) &&
                                    (!activeViewUsesDefaultGroups ||
                                      readEnvironmentThreadGroupsEnabled(
                                        projectRef.environmentId,
                                      )) &&
                                    readEnvironmentScope(
                                      projectRef.environmentId,
                                      AuthOrchestrationOperateScope,
                                    )
                                    ? (projectDisplayNameByKey.get(key) ?? project.title)
                                    : null;
                                },
                                environmentLabel: (environmentId) =>
                                  environmentLabelById.get(environmentId) ?? null,
                              })
                            }
                            onNewThread={(projectRef) => {
                              if (isMobile) setOpenMobile(false);
                              void handleNewThread(projectRef, { group: outline.group });
                            }}
                            onEdit={(kind) => {
                              const members = viewProjectedThreads.filter(
                                (t) => t.group?.id === outline.group.id && t.archivedAt === null,
                              );
                              if (
                                !activeViewUsesDefaultGroups ||
                                checkThreadOperations(members, undefined, messages)
                              )
                                openThreadGroupDialog({
                                  kind,
                                  group: outline.group,
                                  threads: members,
                                });
                            }}
                          />,
                        );
                        continue;
                      }
                      if (item.kind === "thread") {
                        // Folders draw active rows in their own place below.
                        if (projectFolders !== null && item.section === "active") continue;
                        if (!item.hidden)
                          items.push(renderThreadRow(threadByKey.get(item.key)!, item.section));
                        continue;
                      }
                      if (projectFolders !== null && item.marker === "active-placeholder") {
                        for (const folder of projectFolders) {
                          const folderRow = sidebarFolderRowId(folder.group.projectKey);
                          const showMore = !folder.collapsed && folder.hiddenThreads.length > 0;
                          items.push(
                            <SidebarProjectFolderHeader
                              key={`project-folder:${folder.group.projectKey}`}
                              group={folder.group}
                              collapsed={folder.collapsed}
                              hiddenThreads={folder.hiddenThreads}
                              onDragProject={manualProjectOrder ? setDraggedProjectKey : undefined}
                              draggedProject={draggedProject}
                              onDropProject={dropProject}
                              onToggle={toggleProjectFolder}
                              onNewThread={startThreadInProjectFolder}
                              onContextMenu={handleProjectFolderContextMenu}
                            />,
                          );
                          for (const thread of folder.threads) {
                            items.push(renderThreadRow(thread, "active", folderRow));
                          }
                          if (showMore || folder.canShowLess) {
                            items.push(
                              <li
                                key={`project-folder-more:${folder.group.projectKey}`}
                                className="list-none"
                              >
                                <button
                                  type="button"
                                  data-sidebar-row={`${folderRow}:more`}
                                  data-sidebar-parent={folderRow}
                                  onClick={() =>
                                    toggleProjectFolderShowAll(folder.group.projectKey)
                                  }
                                  className={REVEAL_ROW_CLASS_NAME}
                                >
                                  <ChevronDownIcon
                                    aria-hidden
                                    className={cn("size-4 shrink-0", !showMore && "rotate-180")}
                                  />
                                  {showMore
                                    ? gt`${plural(
                                        { count: folder.hiddenThreads.length },
                                        {
                                          one: part`Show ${{ count: folder.hiddenThreads.length }} more`,
                                          other: part`Show ${{ count: folder.hiddenThreads.length }} more`,
                                        },
                                      )}`
                                    : gt`Show less`}
                                </button>
                              </li>,
                            );
                          }
                        }
                        continue;
                      }
                      switch (item.marker) {
                        case "pinned-header":
                          items.push(
                            <SidebarDragBoundary
                              key="pinned-header"
                              marker="pinned-header"
                              label={gt({ context: "sidebar section" })`Pinned`}
                              visible={from !== null && activeViewPinningEnabled}
                              isDropTarget={dragTargetSection === "pinned"}
                            />,
                          );
                          break;
                        case "pinned-divider":
                          items.push(
                            <SidebarDragBoundary
                              key="pinned-divider"
                              marker="pinned-divider"
                              label={gt({ context: "sidebar section" })`Active`}
                              visible={from !== null && activeViewPinningEnabled}
                              isDropTarget={dragTargetSection === "active"}
                            />,
                          );
                          break;
                        case "active-placeholder":
                          items.push(
                            <SidebarSectionPlaceholder
                              key="active-placeholder"
                              marker="active-placeholder"
                              label={gt({ context: "sidebar section" })`Active`}
                              showHint={
                                from !== null &&
                                (activeThreads.length === 0 ||
                                  (from === "active" &&
                                    activeThreads.length === 1 &&
                                    dragTargetSection !== null &&
                                    dragTargetSection !== "active"))
                              }
                              isDropTarget={dragTargetSection === "active"}
                            />,
                          );
                          break;
                        case "working-header":
                          items.push(
                            <SidebarSectionHeader
                              key="working-shelf-header"
                              marker="working-header"
                              className="mt-auto"
                              label={gt({ context: "sidebar section" })`Working`}
                              count={workingCount}
                              toggle={{
                                expanded: !hideWorkingShelf && workingShelfExpanded,
                                onToggle: toggleWorkingShelf,
                                disabled: hideWorkingShelf,
                              }}
                            />,
                          );
                          break;
                        case "not-settled-header":
                          items.push(
                            <SidebarSectionHeader
                              key="not-settled-shelf-header"
                              marker="not-settled-header"
                              className={cn(workingCount === 0 && "mt-auto")}
                              label={gt({ context: "sidebar section" })`Not Settled`}
                              count={notSettledThreads.length}
                              toggle={{
                                expanded: notSettledShelfExpanded,
                                onToggle: toggleNotSettledShelf,
                              }}
                            />,
                          );
                          break;
                        case "snoozed-header":
                          items.push(
                            <SidebarSectionHeader
                              key="snoozed-shelf-header"
                              marker="snoozed-header"
                              className={cn(
                                workingCount + notSettledThreads.length === 0 && "mt-auto",
                              )}
                              label={gt({ context: "sidebar section" })`Snoozed`}
                              count={snoozedThreads.length}
                              toggle={{
                                expanded: snoozedShelfExpanded,
                                onToggle: toggleSnoozedShelf,
                              }}
                            />,
                          );
                          break;
                        case "settled-header":
                          items.push(
                            <SidebarSectionHeader
                              key="settled-shelf-header"
                              marker="settled-header"
                              className={cn(
                                workingCount + notSettledThreads.length + snoozedThreads.length ===
                                  0 && "mt-auto",
                              )}
                              label={gt({ context: "sidebar section" })`Settled`}
                              count={settledCount}
                              dragging={from !== null && projectFolders === null}
                              isDropTarget={dragTargetSection === "settled"}
                              toggle={{
                                expanded: settledShelfExpanded,
                                onToggle: toggleSettledShelf,
                              }}
                            />,
                          );
                          break;
                        case "other-workspaces-header":
                          if (settledShelfExpanded && hiddenSettledCount > 0) {
                            items.push(
                              <li key="settled-show-more" className="list-none">
                                <button
                                  type="button"
                                  data-sidebar-row="settled:more"
                                  data-sidebar-parent="shelf:settled"
                                  aria-disabled={olderSettledShelf.loading}
                                  onClick={() => {
                                    if (olderSettledShelf.loading) return;
                                    olderSettledShelf.retry();
                                    // A failed page was already counted when it was first asked for.
                                    if (!olderSettledFailed) showMoreSettled();
                                  }}
                                  className={REVEAL_ROW_CLASS_NAME}
                                >
                                  <ChevronDownIcon aria-hidden className="size-4 shrink-0" />
                                  {olderSettledShelf.loading
                                    ? gt`Loading`
                                    : olderSettledFailed
                                      ? gt`Could not load older threads. Retry`
                                      : gt`${plural(
                                          {
                                            count: Math.min(
                                              hiddenSettledCount,
                                              THREAD_LIST_SETTLED_PAGE_COUNT,
                                            ),
                                          },
                                          {
                                            one: part`Show ${{ count: Math.min(hiddenSettledCount, THREAD_LIST_SETTLED_PAGE_COUNT) }} more`,
                                            other: part`Show ${{ count: Math.min(hiddenSettledCount, THREAD_LIST_SETTLED_PAGE_COUNT) }} more`,
                                          },
                                        )}`}
                                </button>
                              </li>,
                            );
                          }
                          items.push(
                            <SidebarSectionHeader
                              key="other-workspaces-shelf-header"
                              marker="other-workspaces-header"
                              label={gt({ context: "sidebar section" })`Other Workspaces`}
                              count={otherWorkspacesCount}
                              toggle={{
                                expanded: otherWorkspacesShelfExpanded,
                                onToggle: toggleOtherWorkspacesShelf,
                              }}
                            />,
                          );
                          break;
                        case "hidden-header":
                          items.push(
                            <SidebarSectionHeader
                              key="hidden-shelf-header"
                              marker="hidden-header"
                              label={gt({ context: "sidebar section" })`Hidden`}
                              count={hiddenThreads.length}
                              toggle={{
                                expanded: hiddenShelfExpanded,
                                onToggle: toggleHiddenShelf,
                              }}
                            />,
                          );
                          break;
                        case "settled-placeholder":
                          items.push(
                            <SidebarSectionPlaceholder
                              key="settled-placeholder"
                              marker="settled-placeholder"
                              label={gt({ context: "sidebar section" })`Settled`}
                              showHint={
                                from !== null &&
                                projectFolders === null &&
                                (renderedSettledThreads.length === 0 ||
                                  (from === "settled" &&
                                    renderedSettledThreads.length === 1 &&
                                    dragTargetSection !== null &&
                                    dragTargetSection !== "settled"))
                              }
                              isDropTarget={dragTargetSection === "settled"}
                            />,
                          );
                          break;
                      }
                    }
                    return items;
                  })()}
                  {settledShelfExpanded &&
                  hiddenSettledCount > 0 &&
                  otherWorkspacesThreads.length === 0 ? (
                    <li className="list-none" onContextMenu={(event) => event.preventDefault()}>
                      <button
                        type="button"
                        data-sidebar-row="settled:more"
                        data-sidebar-parent="shelf:settled"
                        aria-disabled={olderSettledShelf.loading}
                        onClick={() => {
                          if (olderSettledShelf.loading) return;
                          olderSettledShelf.retry();
                          // A failed page was already counted when it was first asked for.
                          if (!olderSettledFailed) showMoreSettled();
                        }}
                        className={REVEAL_ROW_CLASS_NAME}
                      >
                        {/* Plus means "add", so revealing more uses a chevron. */}
                        <ChevronDownIcon aria-hidden className="size-4 shrink-0" />
                        {olderSettledShelf.loading
                          ? gt`Loading`
                          : olderSettledFailed
                            ? gt`Could not load older threads. Retry`
                            : gt`${plural(
                                {
                                  count: Math.min(
                                    hiddenSettledCount,
                                    THREAD_LIST_SETTLED_PAGE_COUNT,
                                  ),
                                },
                                {
                                  one: part`Show ${{ count: Math.min(hiddenSettledCount, THREAD_LIST_SETTLED_PAGE_COUNT) }} more`,
                                  other: part`Show ${{ count: Math.min(hiddenSettledCount, THREAD_LIST_SETTLED_PAGE_COUNT) }} more`,
                                },
                              )}`}
                      </button>
                    </li>
                  ) : null}
                </ul>
              </SidebarSortableContext>
            </DndContext>
          ) : null}
        </SidebarGroup>
      </SidebarContent>
      <SidebarChromeFooter isElectron={isElectron} />
    </SidebarFolderDrop>
  );
}
