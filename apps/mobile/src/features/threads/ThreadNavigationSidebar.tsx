import { createListedThreadGroupsCache } from "@t3tools/client-runtime/state/thread-groups";
import {
  buildThreadViewHideEntries,
  isThreadHiddenInView,
  isThreadPinnedInView,
  isViewGroupingEnabled,
  isViewPinningEnabled,
  planBulkThreadViewHideToggle,
  projectThreadsForViewGroups,
  resolveEffectiveGroupMode,
  resolveEffectivePinMode,
  resolveEffectiveWorkingVisibility,
  resolveNextMailboxThread,
  threadGroupHeadingPermissions,
  threadViewHiddenKeysSet,
  threadViewPinnedKeysSet,
  threadViewProjectKeysSet,
  threadViewUnpinnedKeysSet,
  usesDefaultViewGroups,
  usesDefaultViewPins,
} from "@t3tools/client-runtime/state/thread-list";
import { effectiveSnoozed } from "@t3tools/client-runtime/state/thread-settled";
import { EnvironmentId, ProjectId, type T3WorkspaceProfileId } from "@t3tools/contracts";
import { registerMobileMailboxAdvance, useMobileThreadViews } from "../../state/threadViews";
import {
  planBulkThreadWorkspaceVisibilityChange,
  resolveExplicitSendSourceWorkspaceId,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { useMobileWorkspaces } from "../../state/workspaceProfiles";
import * as Dialog from "../../components/ui/Dialog";
import { useStableCallback } from "../../lib/useStableCallback";
import { useGT, useMessages } from "gt-react-native";
import { useActiveNewTask } from "../../state/active-new-task";
import { ThreadUndoNotice } from "../home/ThreadUndoNotice";
import { useAndroidControlSizing } from "../../components/ui/useAndroidControlSizing";
import { pickableProjectGroups } from "@t3tools/client-runtime/state/project-grouping";
import {
  useAppearancePreferences,
  useAndroidFloatingTabs,
} from "../settings/appearance/AppearancePreferencesProvider";
import type {
  EnvironmentProject,
  EnvironmentThreadShell,
} from "@t3tools/client-runtime/state/shell";
import { threadSearchMatchKey } from "@t3tools/client-runtime/state/thread-search";
import {
  exitThreadSelection,
  IDLE_THREAD_SELECTION,
  type ThreadSelectionState,
} from "@t3tools/client-runtime/state/thread-selection";
import type { OpenThread } from "../home/HostPressurePill";
import type { LegendListRef } from "@legendapp/list/react-native";
import { AnimatedLegendList } from "@legendapp/list/reanimated";
import { THREAD_LIST_ROW_LAYOUT } from "./threadListAnimations";
import { useAtomValue } from "@effect/atom-react";
import { use, useEffect, useMemo, useRef, useState } from "react";
import {
  Platform,
  StyleSheet,
  View,
  type NativeScrollEvent,
  type NativeSyntheticEvent,
} from "react-native";
import { GestureDetector, useNativeGesture } from "react-native-gesture-handler";
import type { SwipeableMethods } from "react-native-gesture-handler/ReanimatedSwipeable";
import { FLOATING_TABS } from "../layout/workspace/floating-workspace-tabs";
import { useWorkspaceTabControls } from "../layout/workspace/WorkspaceTabsContext";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { useBarInset } from "../../components/ui/useBarInset";
import { scopedProjectKey, scopedThreadKey } from "../../lib/scopedEntities";
import { useProjects } from "../../state/entities";
import {
  searchThreadShellsAtom,
  steadyNavigationThreadShellsAtom,
  useThreadListOnScreen,
} from "../../state/threads";
import { useThreadListShelfPreferences } from "./use-thread-list-shelf-preferences";
import { useThreadListNow } from "./use-thread-list-now";
import { usePendingThreadOrder } from "../../state/thread-order";
import { threadListEnvironmentsAtom } from "../../state/presentation";
import { threadRowPermissionsAtom } from "../../state/thread-row-permissions-atom";
import { DEFAULT_THREAD_ROW_PERMISSIONS } from "../../state/thread-row-permissions";
import {
  useLaunchingThreads,
  usePendingNewTasks,
  type PendingNewTask,
} from "../../state/use-pending-new-tasks";
import { useQueuedThreadKeys } from "../../state/use-thread-outbox";
import { useWorkspaceState } from "../../state/workspace";
import { useSavedEnvironmentLabels } from "../../state/use-remote-environment-registry";
import {
  useThreadListProjectFolders,
  useThreadList,
  useThreadListSnoozePresets,
} from "./useThreadList";
import { useSidebarRowThreadKey } from "./useSidebarRowThreadKey";
import { useThreadJumpShortcuts } from "../keyboard/threadKeyboardShortcuts";
import { requestThreadMessageJump } from "./threadMessageJump";
import { useThreadListSearchMatches } from "./useThreadListSearchMatches";
import { useHomeListOptions } from "../home/home-list-options";
import { useAtomValueWhileVisible } from "../home/home-route-visibility";
import {
  buildHomeListFilterMenuItems,
  homeListFilterEnvironments,
} from "../home/home-list-filter-menu";
import {
  buildHomeProjectScopes,
  homeProjectIconFallbacksByKey,
  resolveHomeProjectFilterScope,
  sortHomeProjectScopes,
} from "../home/homeThreadList";
import { SwipeableScrollGateProvider, useSwipeableScrollGate } from "../home/thread-swipe-actions";
import { usePendingTaskListActions } from "../home/usePendingTaskListActions";
import { useThreadListActions } from "../home/useThreadListActions";
import { useFabScroll } from "../home/FabScrollContext";
import { WorkspaceListHeader } from "../layout/workspace/WorkspaceListHeader";
import { WorkspaceSidebarColumn } from "../layout/workspace/WorkspaceSidebarColumn";
import { useThreadRowLayout, useThreadSwipes } from "./thread-row-layout";
import {
  renderThreadListProjectFolderRow,
  ThreadListGroupHeader,
  ThreadListHiddenShelfHeader,
  ThreadListNotSettledShelfHeader,
  ThreadListOtherWorkspacesShelfHeader,
  ThreadListPendingRow,
  ThreadListRow,
  ThreadListSettledShelfHeader,
  ThreadListShowMoreRow,
  ThreadListSnoozedShelfHeader,
  ThreadListWorkingShelfHeader,
} from "./thread-list-items";
import { useThreadRowProviderInstanceResolver } from "./thread-provider-instance";
import type { ThreadPrPresentation } from "../../state/thread-pr-presentation";
import { ThreadPrDemandProvider } from "../../state/thread-pr-demand";
import { showMoreOlderSettled } from "../../state/olderSettledShelf";
import {
  isThreadListRowItem,
  threadListRowsAreEqual,
  THREAD_LIST_SETTLED_INITIAL_COUNT,
  THREAD_LIST_SETTLED_PAGE_COUNT,
  type ThreadListRowItem,
} from "./threadList";
import {
  ThreadListShelfSpacer,
  useThreadListShelfAnchor,
  type ThreadListShelfSpacerItem,
} from "./thread-list-shelf-anchor";
import { useThreadListScrollAnchor } from "./thread-list-scroll-anchor";
import { useSelectWorkspaceDetail } from "../layout/workspace/useSelectWorkspaceDetail";
import { NativeScrollView } from "../../native/NativeScrollViewMarker";
import { RecentSearchList } from "../home/RecentSearchList";
import { useRememberThreadSearch } from "../home/useThreadSearchHistory";
import { NativeWorkspaceTabActivityContext } from "../../native/v5-workspace-context";
import { useThreadListSelection } from "./ThreadListSelectionBar";

type SidebarListItem =
  | ThreadListRowItem
  | ThreadListShelfSpacerItem
  | {
      readonly type: "list-show-more";
      readonly key: string;
      readonly hiddenCount: number;
      readonly state?: "loading" | "failed";
    };

interface ThreadNavigationSidebarProps {
  readonly width: number;
  readonly visible: boolean;
  readonly selectedThreadKey: string | null;
  readonly onOpenSettings: () => void;
  readonly onOpenEnvironmentSettings: () => void;
  readonly onOpenWorkspacesSettings?: () => void;
  readonly onNewThreadOnBranch: (thread: EnvironmentThreadShell) => void;
  readonly onNewThreadInProject: (project: EnvironmentProject) => void;
  readonly onOpenPendingTask: (pendingTask: PendingNewTask) => void;
  readonly onSearchQueryChange: (query: string) => void;
  readonly onSelectThread: (thread: EnvironmentThreadShell) => void;
  /** Opens a thread by id, such as one named in a warning whose shell is not loaded. */
  readonly onOpenThread: OpenThread;
  readonly onOpenThreadPullRequests: (
    thread: EnvironmentThreadShell,
    pr: ThreadPrPresentation,
  ) => void;
  readonly onRequestVisibility: () => void;
  readonly searchQuery: string;
}

export function ThreadNavigationSidebar(props: ThreadNavigationSidebarProps) {
  return (
    <ThreadPrDemandProvider visible={props.visible}>
      <WorkspaceSidebarColumn width={props.width}>
        <ThreadNavigationSidebarPane {...props} />
      </WorkspaceSidebarColumn>
    </ThreadPrDemandProvider>
  );
}

function ThreadNavigationSidebarPane(props: ThreadNavigationSidebarProps) {
  const gt = useGT();
  const rememberSearch = useRememberThreadSearch();
  const [searchActive, setSearchActive] = useState(false);
  const rowLayout = useThreadRowLayout();
  const threadSwipes = useThreadSwipes();
  const messages = useMessages();
  const floatingTabsEnabled = useAndroidFloatingTabs();
  const { themeVariables: materialTheme } = useAppearancePreferences();
  const drawerColor = materialTheme["--color-drawer"];

  const insets = useSafeAreaInsets();
  const barInset = useBarInset();
  const { fabSize } = useAndroidControlSizing();
  const workspace = useWorkspaceTabControls();
  const listRef = useRef<LegendListRef>(null);
  const projects = useProjects();
  const tabActive = use(NativeWorkspaceTabActivityContext)?.active ?? true;
  const searching = props.searchQuery.trim().length > 0;
  // The workspace keeps a hidden sidebar mounted. Search results read live rows, so the held
  // list is off screen and catches up meanwhile.
  useThreadListOnScreen(tabActive && props.visible && !searching);
  const rawThreads = useAtomValueWhileVisible(
    searching ? searchThreadShellsAtom : steadyNavigationThreadShellsAtom,
    tabActive,
  );
  const {
    workspaces: mobileWorkspaces,
    activeWorkspace: activeMobileWorkspace,
    statesByEnvironment: workspaceStatesByEnvironment,
    selectWorkspace: selectMobileWorkspace,
    isThreadInOtherWorkspaces,
    shouldArchiveEverywhere,
    projectThreadForActiveWorkspace,
    getVisibleWorkspaceIds,
    getThreadWorkspaceEntries,
    getBulkThreadWorkspaceEntries,
    getRowSentFromLabel,
    setThreadVisibility,
  } = useMobileWorkspaces();
  const threads = useMemo(() => {
    if (searching) return rawThreads;
    return rawThreads.map(projectThreadForActiveWorkspace);
  }, [rawThreads, searching, projectThreadForActiveWorkspace]);
  const { otherWorkspaceThreadKeys, sentFromThreadKeys } = useMemo(() => {
    const other = new Set<string>();
    const sentFrom = new Set<string>();
    for (const thread of threads) {
      const key = scopedThreadKey(thread.environmentId, thread.id);
      if (isThreadInOtherWorkspaces(thread)) {
        other.add(key);
      } else if (getRowSentFromLabel(thread, messages) !== null) {
        sentFrom.add(key);
      }
    }
    return { otherWorkspaceThreadKeys: other, sentFromThreadKeys: sentFrom };
  }, [threads, isThreadInOtherWorkspaces, getRowSentFromLabel, messages]);
  const handleSetThreadWorkspaceVisibility = useStableCallback(
    (targetThread: EnvironmentThreadShell, workspaceId: T3WorkspaceProfileId, visible: boolean) => {
      const sentFromWorkspaceId = resolveExplicitSendSourceWorkspaceId({
        activeWorkspaceId: activeMobileWorkspace.id,
        targetWorkspaceId: workspaceId,
        visible,
      });
      void setThreadVisibility({
        threadRef: { environmentId: targetThread.environmentId, threadId: targetThread.id },
        workspaceId,
        visible,
        ...(sentFromWorkspaceId !== null ? { sentFromWorkspaceId } : {}),
      }).then((succeeded) => {
        if (!succeeded) {
          Dialog.alert(gt`Could not update workspace visibility`, gt`Try again.`);
        }
      });
    },
  );
  const handleBulkToggleWorkspaceVisibility = useStableCallback(
    (workspaceId: T3WorkspaceProfileId, targets: ReadonlyArray<EnvironmentThreadShell>) => {
      const plan = planBulkThreadWorkspaceVisibilityChange({
        workspaceId,
        items: targets.map((thread) => ({
          item: thread,
          visibleWorkspaceIds: getVisibleWorkspaceIds(thread),
        })),
      });
      if (plan.targets.length === 0) return;
      const sentFromWorkspaceId = resolveExplicitSendSourceWorkspaceId({
        activeWorkspaceId: activeMobileWorkspace.id,
        targetWorkspaceId: workspaceId,
        visible: plan.visible,
      });
      void Promise.all(
        plan.targets.map((thread) =>
          setThreadVisibility({
            threadRef: { environmentId: thread.environmentId, threadId: thread.id },
            workspaceId,
            visible: plan.visible,
            ...(sentFromWorkspaceId !== null ? { sentFromWorkspaceId } : {}),
          }),
        ),
      ).then((results) => {
        if (results.some((ok) => !ok)) {
          Dialog.alert(gt`Could not update workspace visibility`, gt`Try again.`);
        }
      });
    },
  );
  const selectedThreadKey = useSidebarRowThreadKey(props.selectedThreadKey);
  const { environments: workspaceEnvironments, state: catalogState } = useWorkspaceState();
  const environmentLabelsById = useSavedEnvironmentLabels();
  const openSwipeableRef = useRef<SwipeableMethods | null>(null);
  const sidebarScrollGesture = useNativeGesture();
  const threadListActions = useThreadListActions();
  const {
    archiveThread,
    confirmDeleteThread,
    settleThread,
    snoozeThread,
    unsnoozeThread,
    unsettleThread,
    pinThread,
    unpinThread,
    setThreadAutoSettle,
    moveThread,
    renameThread,
    regenerateThreadTitle,
  } = threadListActions;
  const [selection, setSelection] = useState<ThreadSelectionState>(IDLE_THREAD_SELECTION);
  const pendingTasks = usePendingNewTasks();
  const launchingThreads = useLaunchingThreads(threads);
  const activeNewTask = useActiveNewTask();
  const queuedThreadKeys = useQueuedThreadKeys();
  const selectDetail = useSelectWorkspaceDetail();
  const { confirmDeletePendingTask } = usePendingTaskListActions((params) =>
    selectDetail({ name: "Thread", params }),
  );
  const listEnvironments = useAtomValue(threadListEnvironmentsAtom);
  const environments = homeListFilterEnvironments(
    workspaceEnvironments,
    listEnvironments.machineByEnvironmentId,
  );
  const availableEnvironmentIds = new Set(
    environments.map((environment) => environment.environmentId),
  );
  const { options, setSelectedEnvironmentId, setSelectedProjectKey } =
    useHomeListOptions(availableEnvironmentIds);
  const searchEnvironmentIds =
    options.selectedEnvironmentId === null
      ? workspaceEnvironments
          .filter((environment) => environment.connectionState === "connected")
          .map((environment) => environment.environmentId)
      : workspaceEnvironments.some(
            (environment) =>
              environment.environmentId === options.selectedEnvironmentId &&
              environment.connectionState === "connected",
          )
        ? [options.selectedEnvironmentId]
        : [];
  const projectScopes = useMemo(
    () =>
      buildHomeProjectScopes(
        {
          projects,
          environmentId: options.selectedEnvironmentId,
          projectGroupingMode: options.projectGroupingMode,
        },
        messages,
      ),
    [projects, options.selectedEnvironmentId, options.projectGroupingMode, messages],
  );
  const projectFilterOptions = pickableProjectGroups(
    sortHomeProjectScopes({
      scopes: projectScopes,
      threads,
      pendingTasks: [],
      projectSortOrder: "updated_at",
    }),
  ).map((scope) => ({
    key: scope.key,
    label: scope.title,
  }));
  const projectIconFallbacksByKey = useMemo(
    () => homeProjectIconFallbacksByKey(projectScopes),
    [projectScopes],
  );
  const projectTitleByProjectKey = useMemo(
    () =>
      new Map(
        projectScopes.flatMap((scope) =>
          scope.projectRefs.map(
            (projectRef) =>
              [
                scopedProjectKey(projectRef.environmentId, projectRef.projectId),
                scope.title,
              ] as const,
          ),
        ),
      ),
    [projectScopes],
  );
  const selectedProjectScope = resolveHomeProjectFilterScope(projectScopes, projects, options);
  // This map reaches LegendList's extraData, which re-renders every row whenever it changes
  // identity; the hook keeps it stable.
  const {
    search: threadSearch,
    searchMatches: threadSearchMatchByKey,
    projectTitleByKey: searchProjectTitleByKey,
    environmentLabelById: searchEnvironmentLabelById,
  } = useThreadListSearchMatches({
    threads,
    projects,
    environmentLabelsById,
    environmentIds: searchEnvironmentIds,
    projectRefs: selectedProjectScope?.projectRefs ?? null,
    query: props.searchQuery,
  });
  const selectedProjectKey = selectedProjectScope?.key ?? null;
  const projectByKey = useMemo(() => {
    const map = new Map<string, EnvironmentProject>();
    for (const project of projects) {
      map.set(scopedProjectKey(project.environmentId, project.id), project);
    }
    return map;
  }, [projects]);

  const [noticeClearance, setNoticeClearance] = useState(0);
  const [settledVisibleCount, setSettledVisibleCount] = useState(THREAD_LIST_SETTLED_INITIAL_COUNT);
  const listActive = tabActive && props.visible;
  const settledResetKey = `${activeMobileWorkspace.id}:${options.selectedEnvironmentId ?? "all"}:${selectedProjectKey ?? "all"}:${props.searchQuery.trim()}`;
  const [lastSettledResetKey, setLastSettledResetKey] = useState(settledResetKey);
  const resetSelection = lastSettledResetKey !== settledResetKey;
  if (resetSelection) {
    setLastSettledResetKey(settledResetKey);
    setSettledVisibleCount(THREAD_LIST_SETTLED_INITIAL_COUNT);
  }
  const effectiveSelection =
    (resetSelection || !listActive) && selection.active ? exitThreadSelection() : selection;
  if (effectiveSelection !== selection) {
    setSelection(effectiveSelection);
  }
  const showMoreSettled = () =>
    setSettledVisibleCount((count) => count + THREAD_LIST_SETTLED_PAGE_COUNT);
  const {
    loaded: shelfPreferencesLoaded,
    settledShelfExpanded,
    snoozedShelfExpanded,
    workingShelfEnabled: globalWorkingShelfEnabled,
    workingShelfExpanded,
    notSettledShelfExpanded,
    hiddenShelfExpanded,
    otherWorkspacesShelfExpanded,
    boringSidebarEnabled,
    collapsedProjectFolderKeys,
    toggledGroupKeys,
    toggleThreadGroup,
    toggleSettledShelf,
    toggleSnoozedShelf,
    toggleWorkingShelf,
    toggleNotSettledShelf,
    toggleHiddenShelf,
    toggleOtherWorkspacesShelf,
    toggleProjectFolder,
  } = useThreadListShelfPreferences();
  const {
    views: threadViews,
    activeView: activeThreadView,
    isDefaultView: isDefaultThreadView,
    isMailboxMode: isMailboxViewMode,
    mailboxQueueDeferrals,
    setThreadHidden: setThreadHiddenInView,
    setThreadsHidden: setThreadsHiddenInView,
    setThreadPinned: setThreadPinnedInView,
    setThreadsPinned: setThreadsPinnedInView,
  } = useMobileThreadViews();
  const activeViewPinMode = resolveEffectivePinMode(activeThreadView);
  const activeViewPinningEnabled = isViewPinningEnabled(activeThreadView);
  const activeViewUsesDefaultPins = usesDefaultViewPins(activeThreadView);
  const activeViewGroupMode = resolveEffectiveGroupMode(activeThreadView);
  const activeViewGroupingEnabled = isViewGroupingEnabled(activeThreadView);
  const activeViewUsesDefaultGroups = usesDefaultViewGroups(activeThreadView);
  const pinnedThreadKeys = useMemo(
    () => threadViewPinnedKeysSet(activeThreadView),
    [activeThreadView],
  );
  const unpinnedThreadKeys = useMemo(
    () => threadViewUnpinnedKeysSet(activeThreadView),
    [activeThreadView],
  );
  const hiddenThreadKeys = useMemo(
    () => threadViewHiddenKeysSet(activeThreadView),
    [activeThreadView],
  );
  const effectiveWorkingVisibility = resolveEffectiveWorkingVisibility(
    activeThreadView,
    globalWorkingShelfEnabled,
  );
  const workingShelfEnabled = isMailboxViewMode || effectiveWorkingVisibility !== "inline";
  const hideWorkingShelf = effectiveWorkingVisibility === "hidden";
  const viewProjectRefs = useMemo(() => {
    const keys = !isDefaultThreadView ? threadViewProjectKeysSet(activeThreadView) : null;
    if (keys === null) return null;
    return [...keys].flatMap((entry) => {
      const separator = entry.indexOf(":");
      if (separator <= 0 || separator >= entry.length - 1) return [];
      return [
        {
          environmentId: EnvironmentId.make(entry.slice(0, separator)),
          projectId: ProjectId.make(entry.slice(separator + 1)),
        },
      ];
    });
  }, [activeThreadView, isDefaultThreadView]);
  const [readListedThreadGroups] = useState(createListedThreadGroupsCache);
  const viewProjectedThreads = useMemo(
    () => projectThreadsForViewGroups(launchingThreads, activeThreadView),
    [launchingThreads, activeThreadView],
  );
  const listedThreadGroups = activeViewGroupingEnabled
    ? readListedThreadGroups(viewProjectedThreads)
    : [];
  const {
    projectFolders,
    scopeByKey: folderScopeByKey,
    preferredProjectKey: preferredFolderProjectKey,
    toggleShowAll: toggleProjectFolderShowAll,
    resolveNewThreadProject,
  } = useThreadListProjectFolders({
    enabled: boringSidebarEnabled && !isMailboxViewMode,
    projectScopes,
    threads: launchingThreads,
    filterScope: selectedProjectScope,
    collapsedKeys: collapsedProjectFolderKeys,
    selectedThreadKey,
  });
  const now = useThreadListNow(threads);
  const {
    providersByEnvironmentId,
    machineByEnvironmentId,
    settlementEnvironmentIds,
    snoozeEnvironmentIds,
    snoozePresetsByEnvironmentId,
    pinningEnvironmentIds,
    autoSettleOptOutEnvironmentIds,
    pinReorderEnvironmentIds,
    activeReorderEnvironmentIds,
    titleRegenerationEnvironmentIds,
  } = listEnvironments;
  const rowPermissionsByEnvironmentId = useAtomValue(threadRowPermissionsAtom);
  const {
    locale: snoozeMenuLocale,
    minute: snoozePresetMinute,
    presetsByEnvironment: resolvedSnoozePresets,
  } = useThreadListSnoozePresets(snoozePresetsByEnvironmentId, now);
  const resolveProviderInstance = useThreadRowProviderInstanceResolver(providersByEnvironmentId);
  const pendingOrder = usePendingThreadOrder();
  const {
    layout: threadListLayout,
    items: threadListItems,
    contentOnlyThreadKeys,
    olderSettledShelf,
    olderSettledFailed,
  } = useThreadList({
    threads: launchingThreads,
    pendingTasks,
    environmentId: options.selectedEnvironmentId,
    projectRefs:
      viewProjectRefs ?? (selectedProjectScope === null ? null : selectedProjectScope.projectRefs),
    searchQuery: props.searchQuery,
    searchMatches: threadSearchMatchByKey,
    projectTitleByKey: searchProjectTitleByKey,
    ...(searchEnvironmentLabelById === undefined
      ? {}
      : { environmentLabelById: searchEnvironmentLabelById }),
    settlementEnvironmentIds,
    pinReorderEnvironmentIds,
    activeReorderEnvironmentIds,
    queuedThreadKeys,
    settledLimit: settledVisibleCount,
    now,
    pendingOrder,
    shelfPreferencesLoaded,
    workingShelfEnabled,
    workingShelfExpanded,
    hideWorkingShelf,
    mailboxMode: isMailboxViewMode,
    hiddenThreadKeys,
    activeWorkspaceId: activeMobileWorkspace.id,
    otherWorkspaceThreadKeys,
    sentFromThreadKeys,
    mailboxQueueDeferrals,
    mailboxSnoozes: activeThreadView.mailboxSnoozes,
    pinnedBehavior: activeThreadView.pinnedBehavior,
    pinMode: activeViewPinMode,
    pinnedThreadKeys,
    unpinnedThreadKeys,
    pinnedThreadOrder: activeThreadView.pinnedThreadKeys,
    groupMode: activeViewGroupMode,
    viewThreadGroups: activeThreadView.threadGroups,
    ungroupedThreadKeys: activeThreadView.ungroupedThreadKeys,
    notSettledShelfExpanded,
    hiddenShelfExpanded,
    otherWorkspacesShelfExpanded,
    projectFolders,
    snoozedShelfExpanded,
    settledShelfExpanded,
    selectedThreadKey,
    toggledGroupKeys,
  });
  const { onSelectThread: onSelectThreadProp } = props;
  const planMobileMailboxAdvanceStable = useStableCallback(
    (
      threadRef: {
        readonly environmentId: EnvironmentId;
        readonly threadId: EnvironmentThreadShell["id"];
      },
      excludeKeys?: ReadonlySet<string>,
    ) => {
      if (!isMailboxViewMode) return () => false;
      const currentKey = scopedThreadKey(threadRef.environmentId, threadRef.threadId);
      const nextThread =
        resolveNextMailboxThread(
          threadListLayout.mailboxQueueThreads ?? [],
          currentKey,
          excludeKeys,
        ) ??
        resolveNextMailboxThread(
          threadListLayout.mailboxSnoozedThreads ?? [],
          currentKey,
          excludeKeys,
        );
      return () => {
        if (nextThread) {
          onSelectThreadProp(nextThread);
          return true;
        }
        return false;
      };
    },
  );
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers the active mailbox queue order for split-view ThreadDetailScreen send and triage auto-advance
  useEffect(
    () => registerMobileMailboxAdvance(planMobileMailboxAdvanceStable),
    [planMobileMailboxAdvanceStable],
  );
  const viewSettleThread = useStableCallback(async (thread: EnvironmentThreadShell) => {
    const key = scopedThreadKey(thread.environmentId, thread.id);
    const advance =
      isMailboxViewMode && key === selectedThreadKey
        ? planMobileMailboxAdvanceStable({
            environmentId: thread.environmentId,
            threadId: thread.id,
          })
        : null;
    const succeeded = await settleThread(thread);
    if (succeeded) advance?.();
    return succeeded;
  });
  const viewSnoozeThread = useStableCallback(
    async (thread: EnvironmentThreadShell, snoozedUntil: string) => {
      const key = scopedThreadKey(thread.environmentId, thread.id);
      const advance =
        isMailboxViewMode && key === selectedThreadKey
          ? planMobileMailboxAdvanceStable({
              environmentId: thread.environmentId,
              threadId: thread.id,
            })
          : null;
      const succeeded = await snoozeThread(thread, snoozedUntil);
      if (succeeded) advance?.();
      return succeeded;
    },
  );
  const viewPinThread = useStableCallback(async (thread: EnvironmentThreadShell) => {
    if (!activeViewPinningEnabled) return false;
    if (!activeViewUsesDefaultPins) {
      if (thread.settledOverride === "settled") {
        void unsettleThread(thread);
      } else if (effectiveSnoozed(thread, { now })) {
        void unsnoozeThread(thread);
      }
      setThreadPinnedInView(
        activeThreadView.id,
        scopedThreadKey(thread.environmentId, thread.id),
        true,
      );
      return true;
    }
    return pinThread(thread);
  });
  const viewUnpinThread = useStableCallback(async (thread: EnvironmentThreadShell) => {
    if (!activeViewPinningEnabled) return false;
    if (!activeViewUsesDefaultPins) {
      setThreadPinnedInView(
        activeThreadView.id,
        scopedThreadKey(thread.environmentId, thread.id),
        false,
      );
      return true;
    }
    return unpinThread(thread);
  });
  const viewBulkActions = useMemo(() => {
    const planBatchMailboxAdvance = (targets: ReadonlyArray<EnvironmentThreadShell>) => {
      if (!isMailboxViewMode || selectedThreadKey === null) return null;
      const selectedTarget = targets.find(
        (thread) => scopedThreadKey(thread.environmentId, thread.id) === selectedThreadKey,
      );
      if (!selectedTarget) return null;
      const excludeKeys = new Set(
        targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id)),
      );
      return planMobileMailboxAdvanceStable(
        { environmentId: selectedTarget.environmentId, threadId: selectedTarget.id },
        excludeKeys,
      );
    };
    const mailboxActions = isMailboxViewMode
      ? {
          settleThreads: async (targets: ReadonlyArray<EnvironmentThreadShell>) => {
            const advance = planBatchMailboxAdvance(targets);
            const settledCount = await threadListActions.settleThreads(targets);
            if (settledCount > 0) advance?.();
            return settledCount;
          },
          snoozeThreads: async (
            targets: ReadonlyArray<EnvironmentThreadShell>,
            snoozedUntil: string,
          ) => {
            const advance = planBatchMailboxAdvance(targets);
            const snoozedCount = await threadListActions.snoozeThreads(targets, snoozedUntil);
            if (snoozedCount > 0) advance?.();
            return snoozedCount;
          },
        }
      : {};
    if (activeViewUsesDefaultPins && !isMailboxViewMode) {
      return threadListActions;
    }
    return {
      ...threadListActions,
      ...mailboxActions,
      ...(activeViewUsesDefaultPins
        ? {}
        : {
            pinThreads: async (targets: ReadonlyArray<EnvironmentThreadShell>) => {
              if (!activeViewPinningEnabled || targets.length === 0) return 0;
              for (const thread of targets) {
                if (thread.settledOverride === "settled") {
                  void unsettleThread(thread);
                } else if (effectiveSnoozed(thread, { now })) {
                  void unsnoozeThread(thread);
                }
              }
              setThreadsPinnedInView(
                activeThreadView.id,
                targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id)),
                true,
              );
              return targets.length;
            },
            unpinThreads: async (targets: ReadonlyArray<EnvironmentThreadShell>) => {
              if (!activeViewPinningEnabled || targets.length === 0) return 0;
              setThreadsPinnedInView(
                activeThreadView.id,
                targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id)),
                false,
              );
              return targets.length;
            },
          }),
    };
  }, [
    activeViewPinningEnabled,
    activeViewUsesDefaultPins,
    activeThreadView.id,
    isMailboxViewMode,
    now,
    planMobileMailboxAdvanceStable,
    selectedThreadKey,
    setThreadsPinnedInView,
    threadListActions,
    unsnoozeThread,
    unsettleThread,
  ]);
  const visibleThreads = threadListItems.flatMap((item) =>
    item.type === "list-thread" ? [item.item.thread] : [],
  );
  const { selectionMode, selectedThreadKeys, startSelection, toggleSelection, selectionBar } =
    useThreadListSelection({
      selection: effectiveSelection,
      onSelectionChange: setSelection,
      visibleThreads,
      active: listActive,
      now,
      listEnvironments,
      rowPermissionsByEnvironmentId,
      resolvedSnoozePresets,
      queuedThreadKeys,
      actions: viewBulkActions,
      pinningEnabled: activeViewPinningEnabled,
      useViewLocalPins: !activeViewUsesDefaultPins,
      isThreadPinned: (thread) =>
        isThreadPinnedInView(
          activeThreadView,
          scopedThreadKey(thread.environmentId, thread.id),
          thread.pinnedAt,
        ),
      isThreadHidden: (thread) =>
        isThreadHiddenInView(activeThreadView, scopedThreadKey(thread.environmentId, thread.id)),
      onHideThreads: (targets) => {
        const hideKeys = targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id));
        const selectedTarget =
          isMailboxViewMode && selectedThreadKey !== null
            ? targets.find(
                (thread) => scopedThreadKey(thread.environmentId, thread.id) === selectedThreadKey,
              )
            : undefined;
        const advance = selectedTarget
          ? planMobileMailboxAdvanceStable(
              { environmentId: selectedTarget.environmentId, threadId: selectedTarget.id },
              new Set(hideKeys),
            )
          : null;
        setThreadsHiddenInView(activeThreadView.id, hideKeys, true);
        advance?.();
      },
      onUnhideThreads: (targets) => {
        setThreadsHiddenInView(
          activeThreadView.id,
          targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id)),
          false,
        );
      },
      getHideInViewEntries: (targets) =>
        buildThreadViewHideEntries({
          views: threadViews,
          threadKeys: targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id)),
        }),
      onToggleHideInView: (viewId, targets) => {
        const targetView = threadViews.find((view) => view.id === viewId);
        if (!targetView) return;
        const plan = planBulkThreadViewHideToggle({
          view: targetView,
          threadKeys: targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id)),
        });
        if (plan.targetKeys.length > 0) {
          setThreadsHiddenInView(targetView.id, plan.targetKeys, plan.hidden);
        }
      },
      getWorkspaceEntries: getBulkThreadWorkspaceEntries,
      onToggleWorkspaceVisibility: handleBulkToggleWorkspaceVisibility,
      onBeforeEnterSelection: () => openSwipeableRef.current?.close(),
    });
  const baseListItems: readonly Exclude<SidebarListItem, ThreadListShelfSpacerItem>[] = (() => {
    if (!settledShelfExpanded || threadListLayout.hiddenSettledCount <= 0) {
      return threadListItems;
    }
    const showMoreItem: Exclude<SidebarListItem, ThreadListShelfSpacerItem> = {
      type: "list-show-more",
      key: "list-show-more",
      hiddenCount: threadListLayout.hiddenSettledCount,
      ...(olderSettledShelf.loading
        ? { state: "loading" as const }
        : olderSettledFailed
          ? { state: "failed" as const }
          : {}),
    };
    const insertIndex = threadListItems.findIndex(
      (entry) => entry.type === "list-other-workspaces-shelf" || entry.type === "list-hidden-shelf",
    );
    return insertIndex < 0
      ? [...threadListItems, showMoreItem]
      : [
          ...threadListItems.slice(0, insertIndex),
          showMoreItem,
          ...threadListItems.slice(insertIndex),
        ];
  })();
  const iosListPaddingBottom = Math.max(noticeClearance, Math.max(insets.bottom, 16) + 16);
  const androidListPaddingBottom = Math.max(
    // The list ends this inset above the bottom the notice measures from.
    noticeClearance - insets.bottom,
    floatingTabsEnabled
      ? (workspace?.bottomClearance ??
          insets.bottom + FLOATING_TABS.bottom + FLOATING_TABS.edge + fabSize) - insets.bottom
      : 16,
  );
  const shelfResetKey = `${activeMobileWorkspace.id}:${activeThreadView.id}:${options.selectedEnvironmentId ?? "all"}:${selectedProjectKey ?? "all"}:${searching ? "search" : "browse"}`;
  const shelfAnchor = useThreadListShelfAnchor({
    items: baseListItems,
    searching,
    resetKey: shelfResetKey,
    listRef,
    listMounted: Platform.OS === "ios" || baseListItems.length > 0,
    estimatedItemSize: 64,
    nativeTopInset: Platform.OS === "ios" ? barInset : 0,
    paddingTop: 6,
    paddingBottom: Platform.OS === "ios" ? iosListPaddingBottom : androidListPaddingBottom,
    nativeBottomInset: Platform.OS === "ios" ? insets.bottom : 0,
    headerSize: 0,
    scrollGesture: sidebarScrollGesture,
  });
  const listItems: readonly SidebarListItem[] = shelfAnchor.items;
  const { bindContainer, maintainVisibleContentPosition } = useThreadListScrollAnchor(
    listItems,
    tabActive &&
      props.visible &&
      !searching &&
      pendingOrder === null &&
      activeNewTask === null &&
      shelfPreferencesLoaded,
    options.selectedEnvironmentId,
    selectedProjectKey,
    () => listRef.current?.getState(),
  );

  const handleSwipeableWillOpen = (methods: SwipeableMethods) => {
    if (openSwipeableRef.current !== methods) {
      openSwipeableRef.current?.close();
      openSwipeableRef.current = methods;
    }
  };
  const handleSwipeableClose = (methods: SwipeableMethods) => {
    if (openSwipeableRef.current === methods) {
      openSwipeableRef.current = null;
    }
  };
  // Destructure callback props; capturing all props would invalidate these row-closing handlers on unrelated changes.
  const { onSelectThread, onOpenThreadPullRequests, onNewThreadInProject, searchQuery } = props;
  // A row listed for a message match opens the thread at that message, by
  // tap or by shortcut.
  const handleSelectThread = (thread: EnvironmentThreadShell) => {
    const key = threadSearchMatchKey({ environmentId: thread.environmentId, threadId: thread.id });
    const messageId = contentOnlyThreadKeys.has(key)
      ? threadSearchMatchByKey.get(key)?.messageId
      : undefined;
    if (messageId) {
      requestThreadMessageJump(scopedThreadKey(thread.environmentId, thread.id), messageId);
    }
    rememberSearch(searchQuery);
    onSelectThread(thread);
    openSwipeableRef.current?.close();
  };
  const handleOpenThreadPullRequests = (
    thread: EnvironmentThreadShell,
    pr: ThreadPrPresentation,
  ) => {
    onOpenThreadPullRequests(thread, pr);
    openSwipeableRef.current?.close();
  };
  const handleScrollBeginDrag = (event: NativeSyntheticEvent<NativeScrollEvent>) => {
    openSwipeableRef.current?.close();
    shelfAnchor.onScrollBeginDrag(event);
  };
  const onFabScroll = useFabScroll();
  const handleListScroll = (event: NativeSyntheticEvent<NativeScrollEvent>) => {
    onFabScroll?.(event);
    shelfAnchor.onScroll(event);
  };
  const { swipeEnabled, scrollGateHandlers } = useSwipeableScrollGate({
    onScroll: handleListScroll,
    onScrollBeginDrag: handleScrollBeginDrag,
  });
  // Recycle equality needs project/search data for titles and favicons; keep reorder support on items and the snooze minute in rows to limit updates.
  const listExtraData = {
    activeThreadView,
    mobileWorkspaces,
    activeMobileWorkspace,
    workspaceStatesByEnvironment,
    snoozeMenuLocale,
    activeNewTask,
    selectedThreadKey: selectedThreadKey ?? "",
    selectionMode,
    selectedThreadKeys,
    preferredFolderProjectKey,
    folderScopeByKey,
    projectByKey,
    projectIconFallbacksByKey,
    projectTitleByProjectKey,
    environmentLabelsById,
    providersByEnvironmentId,
    machineByEnvironmentId,
    settlementEnvironmentIds,
    snoozeEnvironmentIds,
    pinningEnvironmentIds,
    autoSettleOptOutEnvironmentIds,
    titleRegenerationEnvironmentIds,
    snoozePresetsByEnvironmentId,
    rowPermissionsByEnvironmentId,
    threadSearchMatchByKey,
    rowLayout,
    threadSwipes,
    listedThreadGroups,
  };
  useThreadJumpShortcuts(threadListItems, handleSelectThread, props.onOpenPendingTask);
  const sidebarItemsAreEqual = (previous: SidebarListItem, item: SidebarListItem): boolean => {
    if (previous.type === "list-shelf-spacer" && item.type === "list-shelf-spacer") {
      return true;
    }
    if (isThreadListRowItem(previous) && isThreadListRowItem(item)) {
      return threadListRowsAreEqual(previous, item);
    }
    if (previous.type === "list-show-more" && item.type === "list-show-more") {
      return previous.hiddenCount === item.hiddenCount && previous.state === item.state;
    }
    return false;
  };
  const renderListItem = ({ item }: { readonly item: SidebarListItem }) => {
    switch (item.type) {
      case "list-shelf-spacer":
        return <ThreadListShelfSpacer store={shelfAnchor.store} />;
      case "list-pending": {
        const pendingScopeKey = scopedProjectKey(
          item.pendingTask.environmentId,
          item.pendingTask.projectId,
        );
        return (
          <ThreadListPendingRow
            pendingTask={item.pendingTask}
            rowLayout={rowLayout}
            selected={
              activeNewTask?.pendingKey === item.pendingTask.key ||
              (item.pendingTask.kind === "pending" &&
                scopedThreadKey(
                  item.pendingTask.environmentId,
                  item.pendingTask.message.threadId,
                ) === selectedThreadKey)
            }
            project={projectByKey.get(pendingScopeKey) ?? null}
            projectIconFallbacks={projectIconFallbacksByKey.get(pendingScopeKey)}
            environmentLabel={
              environmentLabelsById.size > 1
                ? (environmentLabelsById.get(item.pendingTask.environmentId) ?? null)
                : null
            }
            environmentMachine={machineByEnvironmentId.get(item.pendingTask.environmentId)}
            pane="sidebar"
            showPendingDivider={item.showPendingDivider}
            onSelectPendingTask={props.onOpenPendingTask}
            onDeletePendingTask={confirmDeletePendingTask}
            fullSwipeWidth={props.width - 20}
            onSwipeableClose={handleSwipeableClose}
            onSwipeableWillOpen={handleSwipeableWillOpen}
            simultaneousSwipeGesture={sidebarScrollGesture}
          />
        );
      }
      case "list-thread": {
        const thread = item.item.thread;
        const threadKey = scopedThreadKey(thread.environmentId, thread.id);
        const scopeKey = scopedProjectKey(thread.environmentId, thread.projectId);
        const rowPermissions =
          rowPermissionsByEnvironmentId.get(thread.environmentId) ?? DEFAULT_THREAD_ROW_PERMISSIONS;
        return (
          <ThreadListRow
            threadSwipes={threadSwipes}
            rowLayout={rowLayout}
            selectionMode={selectionMode}
            multiSelected={selectedThreadKeys.has(threadKey)}
            onStartMultiSelect={startSelection}
            onToggleMultiSelect={toggleSelection}
            onNewThreadOnBranch={props.onNewThreadOnBranch}
            thread={thread}
            variant={item.item.variant}
            outline={item.item.outline}
            groupEnd={item.item.groupEnd}
            groupActive={item.item.groupActive}
            canGroupThreads={
              activeViewGroupingEnabled &&
              (activeViewUsesDefaultGroups ? rowPermissions.canGroupThreads : true)
            }
            threadGroups={listedThreadGroups}
            hasQueuedMessages={item.hasQueuedMessages}
            snoozed={item.item.snoozed}
            pinned={item.item.pinned}
            isPinnedInView={isThreadPinnedInView(activeThreadView, threadKey, thread.pinnedAt)}
            wokeAt={item.item.wokeAt}
            snoozePresetMinute={snoozePresetMinute}
            resolvedSnoozePresets={resolvedSnoozePresets.get(thread.environmentId)}
            snoozeWakeLabelText={item.snoozeWakeLabelText}
            timeLabel={item.timeLabel}
            project={projectByKey.get(scopeKey) ?? null}
            projectIconFallbacks={projectIconFallbacksByKey.get(scopeKey)}
            providerInstance={resolveProviderInstance(thread)}
            providers={providersByEnvironmentId.get(thread.environmentId)}
            environmentLabel={
              environmentLabelsById.size > 1
                ? (environmentLabelsById.get(thread.environmentId) ?? null)
                : null
            }
            environmentMachine={machineByEnvironmentId.get(thread.environmentId)}
            searchMatch={
              // Only rows listed for their messages show one and open at it.
              contentOnlyThreadKeys.has(
                threadSearchMatchKey({ environmentId: thread.environmentId, threadId: thread.id }),
              )
                ? threadSearchMatchByKey.get(
                    threadSearchMatchKey({
                      environmentId: thread.environmentId,
                      threadId: thread.id,
                    }),
                  )
                : undefined
            }
            searchQuery={threadSearch.query}
            pane="sidebar"
            selected={
              !activeNewTask &&
              scopedThreadKey(thread.environmentId, thread.id) === selectedThreadKey
            }
            fullSwipeWidth={props.width - 20}
            onSelectThread={handleSelectThread}
            onOpenThreadPullRequests={handleOpenThreadPullRequests}
            onDeleteThread={confirmDeleteThread}
            onArchiveThread={archiveThread}
            archiveEverywhere={shouldArchiveEverywhere(thread)}
            onRenameThread={renameThread}
            onRegenerateThreadTitle={regenerateThreadTitle}
            titleRegenerationSupported={titleRegenerationEnvironmentIds.has(thread.environmentId)}
            canOperateThread={rowPermissions.canOperateThread}
            triageOnly={rowPermissions.triageOnly}
            canShareWithGuest={rowPermissions.canShareWithGuest}
            canMoveThreads={rowPermissions.canMoveThreads}
            settlementSupported={settlementEnvironmentIds.has(thread.environmentId)}
            onSettleThread={viewSettleThread}
            snoozeSupported={snoozeEnvironmentIds.has(thread.environmentId)}
            snoozePresets={snoozePresetsByEnvironmentId.get(thread.environmentId)}
            pinningSupported={
              activeViewPinningEnabled &&
              (activeViewUsesDefaultPins ? pinningEnvironmentIds.has(thread.environmentId) : true)
            }
            autoSettleOptOutSupported={autoSettleOptOutEnvironmentIds.has(thread.environmentId)}
            reorderSupported={item.reorderSupported}
            canMoveUp={item.canMoveUp}
            canMoveDown={item.canMoveDown}
            onSnoozeThread={viewSnoozeThread}
            onUnsnoozeThread={unsnoozeThread}
            onUnsettleThread={unsettleThread}
            onPinThread={viewPinThread}
            onUnpinThread={viewUnpinThread}
            isHiddenInView={isThreadHiddenInView(activeThreadView, threadKey)}
            onToggleHideFromView={(targetThread, hidden) => {
              const targetKey = scopedThreadKey(targetThread.environmentId, targetThread.id);
              const advance =
                hidden && isMailboxViewMode && targetKey === selectedThreadKey
                  ? planMobileMailboxAdvanceStable({
                      environmentId: targetThread.environmentId,
                      threadId: targetThread.id,
                    })
                  : null;
              setThreadHiddenInView(activeThreadView.id, targetKey, hidden);
              advance?.();
            }}
            hideInViewEntries={buildThreadViewHideEntries({
              views: threadViews,
              threadKeys: [threadKey],
            })}
            onToggleHideInView={(targetThread, viewId, hidden) => {
              setThreadHiddenInView(
                viewId,
                scopedThreadKey(targetThread.environmentId, targetThread.id),
                hidden,
              );
            }}
            onSetThreadAutoSettle={setThreadAutoSettle}
            onMoveThread={moveThread}
            workspaceEntries={getThreadWorkspaceEntries(thread)}
            onSetThreadWorkspaceVisibility={handleSetThreadWorkspaceVisibility}
            sentFromLabel={getRowSentFromLabel(thread, messages)}
            onSwipeableClose={handleSwipeableClose}
            onSwipeableWillOpen={handleSwipeableWillOpen}
            simultaneousSwipeGesture={sidebarScrollGesture}
          />
        );
      }
      case "list-group": {
        const headingPermissions = threadGroupHeadingPermissions({
          heading: item.heading,
          canOperate: (id) => rowPermissionsByEnvironmentId.get(id)?.canOperateThread === true,
          canTriage: (id) => {
            const permissions = rowPermissionsByEnvironmentId.get(id);
            return permissions?.canOperateThread === true || permissions?.triageOnly === true;
          },
          pinningEnvironmentIds,
          settlementEnvironmentIds,
          snoozeEnvironmentIds,
        });
        return (
          <ThreadListGroupHeader
            heading={item.heading}
            sharedWakeLabelText={item.sharedWakeLabelText}
            {...headingPermissions}
            canEdit={activeViewUsesDefaultGroups ? headingPermissions.canEdit : true}
            showPin={activeViewPinningEnabled}
            canPin={
              activeViewPinningEnabled &&
              (activeViewUsesDefaultPins ? headingPermissions.canPin : true)
            }
            snoozePresets={resolvedSnoozePresets.get(item.heading.environmentIds[0]!)}
            snoozePresetSettings={snoozePresetsByEnvironmentId.get(item.heading.environmentIds[0]!)}
            actions={viewBulkActions}
            onToggle={toggleThreadGroup}
            pane="sidebar"
          />
        );
      }
      case "list-project-folder":
      case "list-project-folder-more":
        return renderThreadListProjectFolderRow({
          item,
          scopeByKey: folderScopeByKey,
          resolveNewThreadProject: (scope) =>
            resolveNewThreadProject(
              scope,
              (id) => rowPermissionsByEnvironmentId.get(id)?.canOperateThread ?? false,
            ),
          onNewThreadInProject,
          onToggle: toggleProjectFolder,
          onToggleShowAll: toggleProjectFolderShowAll,
          pane: "sidebar",
        });
      case "list-working-shelf":
        return (
          <ThreadListWorkingShelfHeader
            count={item.count}
            disabled={item.disabled}
            expanded={item.expanded}
            onToggle={toggleWorkingShelf}
            pane="sidebar"
          />
        );
      case "list-not-settled-shelf":
        return (
          <ThreadListNotSettledShelfHeader
            count={item.count}
            disabled={item.disabled}
            expanded={item.expanded}
            onToggle={toggleNotSettledShelf}
            pane="sidebar"
          />
        );
      case "list-snoozed-shelf":
        return (
          <ThreadListSnoozedShelfHeader
            count={item.count}
            disabled={item.disabled}
            expanded={item.expanded}
            onToggle={toggleSnoozedShelf}
            pane="sidebar"
          />
        );
      case "list-settled-shelf":
        return (
          <ThreadListSettledShelfHeader
            count={item.count}
            disabled={item.disabled}
            expanded={item.expanded}
            onToggle={toggleSettledShelf}
            pane="sidebar"
          />
        );
      case "list-other-workspaces-shelf":
        return (
          <ThreadListOtherWorkspacesShelfHeader
            count={item.count}
            disabled={item.disabled}
            expanded={item.expanded}
            onToggle={toggleOtherWorkspacesShelf}
            pane="sidebar"
          />
        );
      case "list-hidden-shelf":
        return (
          <ThreadListHiddenShelfHeader
            count={item.count}
            disabled={item.disabled}
            expanded={item.expanded}
            onToggle={toggleHiddenShelf}
            pane="sidebar"
          />
        );
      case "list-show-more":
        return (
          <ThreadListShowMoreRow
            pane="sidebar"
            hiddenCount={item.hiddenCount}
            {...(item.state === undefined ? {} : { state: item.state })}
            onPress={() =>
              showMoreOlderSettled(olderSettledShelf, olderSettledFailed, showMoreSettled)
            }
          />
        );
    }
  };
  const header = (
    <WorkspaceListHeader
      accessibilityLabel={gt`${{ appName: "T3 Code" }}, Threads`}
      onOpenEnvironments={props.onOpenEnvironmentSettings}
      onOpenSettings={props.onOpenSettings}
      search={{
        value: props.searchQuery,
        onChangeText: props.onSearchQueryChange,
        onActiveChange: setSearchActive,
        placeholder: gt({ context: "search field placeholder" })`Search`,
        accessibilityLabel: gt`Search threads`,
      }}
      filter={{
        customized: options.selectedEnvironmentId !== null || selectedProjectKey !== null,
        items: buildHomeListFilterMenuItems(
          {
            environments,
            projects: projectFilterOptions,
            workspaces: mobileWorkspaces.map((workspaceItem) => ({
              id: workspaceItem.id,
              name: workspaceItem.name,
            })),
            activeWorkspaceId: activeMobileWorkspace.id,
            onSelectWorkspace: selectMobileWorkspace,
            ...(props.onOpenWorkspacesSettings
              ? { onManageWorkspaces: props.onOpenWorkspacesSettings }
              : {}),
            selectedEnvironmentId: options.selectedEnvironmentId,
            selectedProjectKey,
            onEnvironmentChange: setSelectedEnvironmentId,
            onProjectChange: setSelectedProjectKey,
            ...(visibleThreads.length > 0 && !selectionMode
              ? { onSelectThreads: () => startSelection() }
              : {}),
          },
          messages,
        ),
      }}
      sidebar={{
        width: props.width,
        visible: props.visible,
        onRequestVisibility: props.onRequestVisibility,
      }}
    />
  );
  const showAddEnvironment =
    !catalogState.isLoadingConnections &&
    !catalogState.hasReadyEnvironment &&
    !catalogState.hasConnectingEnvironment;
  const listEmpty = (
    <View>
      <Text
        className={
          Platform.OS === "android"
            ? "px-4 py-4 text-center text-sm text-drawer-foreground-muted"
            : "px-2 py-4 text-sm text-drawer-foreground-muted"
        }
      >
        {catalogState.isLoadingConnections
          ? gt`Loading threads…`
          : showAddEnvironment
            ? gt`No environments connected`
            : props.searchQuery.trim().length > 0
              ? threadSearch.isPending
                ? gt`Searching thread messages…`
                : threadSearch.failed
                  ? gt`Couldn't search thread messages`
                  : gt`No matching threads`
              : selectedProjectScope !== null
                ? gt`No threads in ${{ project: selectedProjectScope.title }}`
                : gt`No threads yet`}
      </Text>
      {showAddEnvironment ? (
        <View className={Platform.OS === "android" ? "self-center" : "px-2"}>
          <Button
            tone="primary"
            size="compact"
            icon="plus"
            label={gt`Add environment`}
            onPress={props.onOpenEnvironmentSettings}
          />
        </View>
      ) : null}
    </View>
  );

  const recentSearchesOverlay = (
    <RecentSearchList
      active={searchActive && !searching}
      onSelect={props.onSearchQueryChange}
      surface="drawer"
      contentInsetAdjustmentBehavior={Platform.OS === "ios" ? "automatic" : "never"}
      contentContainerStyle={{
        paddingTop: 6,
        paddingBottom: Platform.OS === "ios" ? iosListPaddingBottom : androidListPaddingBottom,
      }}
    />
  );

  if (Platform.OS === "ios") {
    return (
      <>
        {header}
        <View ref={bindContainer} className="flex-1">
          <SwipeableScrollGateProvider enabled={swipeEnabled}>
            <GestureDetector gesture={shelfAnchor.gesture}>
              <AnimatedLegendList
                ref={listRef}
                onLayout={shelfAnchor.sync}
                onLoad={shelfAnchor.sync}
                renderScrollComponent={NativeScrollView}
                itemLayoutAnimation={THREAD_LIST_ROW_LAYOUT}
                data={listItems}
                drawDistance={500}
                estimatedItemSize={64}
                maintainVisibleContentPosition={maintainVisibleContentPosition}
                extraData={listExtraData}
                getItemType={(item) =>
                  item.type === "list-thread" ? `list-thread:${item.item.variant}` : item.type
                }
                itemsAreEqual={sidebarItemsAreEqual}
                keyExtractor={(item) => item.key}
                renderItem={renderListItem}
                automaticallyAdjustsScrollIndicatorInsets
                // The column lays the list under its bar, glass or solid; UIKit insets it past both.
                contentInsetAdjustmentBehavior="automatic"
                contentContainerStyle={[
                  styles.threadListContent,
                  {
                    paddingBottom: iosListPaddingBottom,
                    paddingTop: 6,
                  },
                ]}
                keyboardDismissMode="on-drag"
                keyboardShouldPersistTaps="handled"
                {...scrollGateHandlers}
                recycleItems
                scrollEventThrottle={16}
                showsVerticalScrollIndicator={false}
                style={styles.threadList}
                ListEmptyComponent={listEmpty}
              />
            </GestureDetector>
          </SwipeableScrollGateProvider>
          {recentSearchesOverlay}
          <ThreadUndoNotice
            visible={props.visible}
            onOpenThread={props.onOpenThread}
            onClearanceChange={setNoticeClearance}
            selectionBar={selectionBar}
          />
        </View>
      </>
    );
  }

  // Android: the bar floats below the list.
  return (
    <View testID="thread-navigation-sidebar" className="flex-1 bg-header">
      <View
        ref={bindContainer}
        className="flex-1"
        style={{
          marginHorizontal: 4,
          paddingBottom: insets.bottom,
          backgroundColor: drawerColor,
          borderTopLeftRadius: 28,
          borderTopRightRadius: 28,
          overflow: "hidden",
        }}
      >
        {listItems.length === 0 ? (
          <View className="flex-1 items-center justify-center">{listEmpty}</View>
        ) : (
          <SwipeableScrollGateProvider enabled={swipeEnabled}>
            <GestureDetector gesture={shelfAnchor.gesture}>
              {/* oxlint-disable-next-line t3code/require-registered-list-scroll -- The Android sidebar has no native header to register with. */}
              <AnimatedLegendList
                ref={listRef}
                onLayout={shelfAnchor.sync}
                onLoad={shelfAnchor.sync}
                itemLayoutAnimation={THREAD_LIST_ROW_LAYOUT}
                data={listItems}
                drawDistance={500}
                estimatedItemSize={64}
                maintainVisibleContentPosition={maintainVisibleContentPosition}
                extraData={listExtraData}
                getItemType={(item) =>
                  item.type === "list-thread" ? `list-thread:${item.item.variant}` : item.type
                }
                itemsAreEqual={sidebarItemsAreEqual}
                keyExtractor={(item) => item.key}
                renderItem={renderListItem}
                contentContainerStyle={{
                  paddingBottom: androidListPaddingBottom,
                  paddingTop: 6,
                }}
                keyboardDismissMode="on-drag"
                keyboardShouldPersistTaps="handled"
                {...scrollGateHandlers}
                recycleItems
                scrollEventThrottle={16}
                showsVerticalScrollIndicator={false}
                style={styles.threadList}
                ListEmptyComponent={listEmpty}
              />
            </GestureDetector>
          </SwipeableScrollGateProvider>
        )}
        {recentSearchesOverlay}
      </View>
      {header}
      <ThreadUndoNotice
        visible={props.visible}
        onOpenThread={props.onOpenThread}
        onClearanceChange={setNoticeClearance}
        selectionBar={selectionBar}
      />
    </View>
  );
}

const styles = StyleSheet.create({
  threadList: {
    flex: 1,
  },
  threadListContent: {
    paddingHorizontal: 8,
  },
});
