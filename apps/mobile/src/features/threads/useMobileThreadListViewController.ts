import { createListedThreadGroupsCache } from "@t3tools/client-runtime/state/thread-groups";
import {
  buildThreadViewHideEntries,
  deriveThreadViewListCapabilities,
  isThreadHiddenInView,
  isThreadPinnedInView,
  planBulkThreadViewHideToggle,
  projectThreadsForViewGroups,
} from "@t3tools/client-runtime/state/thread-list";
import { effectiveSnoozed } from "@t3tools/client-runtime/state/thread-settled";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  planBulkThreadWorkspaceVisibilityChange,
  resolveExplicitSendSourceWorkspaceId,
} from "@t3tools/client-runtime/state/workspace-profiles";
import type { EnvironmentId, ProjectId, T3WorkspaceProfileId } from "@t3tools/contracts";
import { useGT, useMessages } from "gt-react-native";
import { useMemo, useState } from "react";

import * as Dialog from "../../components/ui/Dialog";
import { scopedThreadKey } from "../../lib/scopedEntities";
import { useStableCallback } from "../../lib/useStableCallback";
import { useMobileThreadViews } from "../../state/threadViews";
import type { useMobileWorkspaces } from "../../state/workspaceProfiles";
import type { ThreadListRowItem } from "./threadList";
import type { BulkThreadListHandlers } from "./ThreadListSelectionBar";
import { useMobileMailboxAdvanceRegistration } from "./useMobileMailboxAdvance";

export type OlderSettledShowMoreItem = {
  readonly type: "list-show-more";
  readonly key: string;
  readonly hiddenCount: number;
  readonly state?: "loading" | "failed";
};

export function appendOlderSettledShowMoreItem(input: {
  readonly items: readonly ThreadListRowItem[];
  readonly settledShelfExpanded: boolean;
  readonly hiddenSettledCount: number;
  readonly olderSettledLoading: boolean;
  readonly olderSettledFailed: boolean;
}): readonly (ThreadListRowItem | OlderSettledShowMoreItem)[] {
  if (!input.settledShelfExpanded || input.hiddenSettledCount <= 0) {
    return input.items;
  }
  const showMoreItem: OlderSettledShowMoreItem = {
    type: "list-show-more",
    key: "list-show-more",
    hiddenCount: input.hiddenSettledCount,
    ...(input.olderSettledLoading
      ? { state: "loading" as const }
      : input.olderSettledFailed
        ? { state: "failed" as const }
        : {}),
  };
  const insertIndex = input.items.findIndex(
    (entry) => entry.type === "list-other-workspaces-shelf" || entry.type === "list-hidden-shelf",
  );
  return insertIndex < 0
    ? [...input.items, showMoreItem]
    : [...input.items.slice(0, insertIndex), showMoreItem, ...input.items.slice(insertIndex)];
}

export function useMobileThreadListViewController(input: {
  readonly workspaces: ReturnType<typeof useMobileWorkspaces>;
  readonly threads: ReadonlyArray<EnvironmentThreadShell>;
  readonly workspaceKeyThreads?: ReadonlyArray<EnvironmentThreadShell>;
  readonly environmentId: EnvironmentId | null;
  readonly fallbackProjectRefs: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly projectId: ProjectId;
  }> | null;
  readonly queuedThreadKeys: ReadonlySet<string>;
  readonly selectedThreadKey: string | null;
  readonly now: string;
  readonly globalWorkingShelfEnabled: boolean;
  readonly bulkActions: BulkThreadListHandlers;
  readonly onSettleThread: (thread: EnvironmentThreadShell) => Promise<boolean>;
  readonly onSnoozeThread: (
    thread: EnvironmentThreadShell,
    snoozedUntil: string,
  ) => Promise<boolean>;
  readonly onUnsnoozeThread: (thread: EnvironmentThreadShell) => Promise<boolean>;
  readonly onUnsettleThread: (thread: EnvironmentThreadShell) => void;
  readonly onPinThread: (thread: EnvironmentThreadShell) => Promise<boolean>;
  readonly onUnpinThread: (thread: EnvironmentThreadShell) => Promise<boolean>;
  readonly onSelectThread: (thread: EnvironmentThreadShell) => void;
  readonly onClearSearch?: (() => void) | undefined;
}) {
  const gt = useGT();
  const messages = useMessages();
  const {
    workspaces: mobileWorkspaces,
    activeWorkspace: activeMobileWorkspace,
    statesByEnvironment: workspaceStatesByEnvironment,
    isThreadInOtherWorkspaces,
    shouldArchiveEverywhere,
    projectThreadForActiveWorkspace,
    getVisibleWorkspaceIds,
    getThreadWorkspaceEntries,
    getBulkThreadWorkspaceEntries,
    getRowSentFromLabel,
    setThreadVisibility,
  } = input.workspaces;

  const {
    views: threadViews,
    activeView: activeThreadView,
    isMailboxMode: isMailboxViewMode,
    mailboxQueueDeferrals,
    setThreadHidden: setThreadHiddenInView,
    setThreadsHidden: setThreadsHiddenInView,
    setThreadPinned: setThreadPinnedInView,
    setThreadsPinned: setThreadsPinnedInView,
  } = useMobileThreadViews();

  const workspaceKeyThreads = input.workspaceKeyThreads ?? input.threads;
  const { otherWorkspaceThreadKeys, sentFromThreadKeys } = useMemo(() => {
    const other = new Set<string>();
    const sentFrom = new Set<string>();
    for (const thread of workspaceKeyThreads) {
      const key = scopedThreadKey(thread.environmentId, thread.id);
      if (isThreadInOtherWorkspaces(thread)) {
        other.add(key);
      } else if (getRowSentFromLabel(thread, messages) !== null) {
        sentFrom.add(key);
      }
    }
    return { otherWorkspaceThreadKeys: other, sentFromThreadKeys: sentFrom };
  }, [workspaceKeyThreads, isThreadInOtherWorkspaces, getRowSentFromLabel, messages]);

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

  const capabilities = useMemo(
    () => deriveThreadViewListCapabilities(activeThreadView, input.globalWorkingShelfEnabled),
    [activeThreadView, input.globalWorkingShelfEnabled],
  );
  const effectiveProjectRefs = capabilities.viewProjectRefs ?? input.fallbackProjectRefs;

  const [readListedThreadGroups] = useState(createListedThreadGroupsCache);
  const viewProjectedThreads = useMemo(
    () => projectThreadsForViewGroups(input.threads, activeThreadView),
    [input.threads, activeThreadView],
  );
  const listedThreadGroups = capabilities.groupingEnabled
    ? readListedThreadGroups(viewProjectedThreads)
    : [];

  const planMobileMailboxAdvanceStable = useMobileMailboxAdvanceRegistration({
    fallbackThreads: input.threads,
    environmentId: input.environmentId,
    fallbackProjectRefs: input.fallbackProjectRefs,
    queuedThreadKeys: input.queuedThreadKeys,
    projectThreadForActiveWorkspace,
    isThreadInOtherWorkspaces,
    getRowSentFromLabel,
    resolveMessages: messages,
    onClearSearch: input.onClearSearch,
    onSelectThread: input.onSelectThread,
  });

  const viewSettleThread = useStableCallback(async (thread: EnvironmentThreadShell) => {
    const key = scopedThreadKey(thread.environmentId, thread.id);
    const advance =
      isMailboxViewMode && key === input.selectedThreadKey
        ? planMobileMailboxAdvanceStable({
            environmentId: thread.environmentId,
            threadId: thread.id,
          })
        : null;
    const succeeded = await input.onSettleThread(thread);
    if (succeeded) advance?.();
    return succeeded;
  });

  const viewSnoozeThread = useStableCallback(
    async (thread: EnvironmentThreadShell, snoozedUntil: string) => {
      const key = scopedThreadKey(thread.environmentId, thread.id);
      const advance =
        isMailboxViewMode && key === input.selectedThreadKey
          ? planMobileMailboxAdvanceStable({
              environmentId: thread.environmentId,
              threadId: thread.id,
            })
          : null;
      const succeeded = await input.onSnoozeThread(thread, snoozedUntil);
      if (succeeded) advance?.();
      return succeeded;
    },
  );

  const viewPinThread = useStableCallback(async (thread: EnvironmentThreadShell) => {
    if (!capabilities.pinningEnabled) return false;
    if (!capabilities.usesDefaultPins) {
      if (thread.settledOverride === "settled") {
        void input.onUnsettleThread(thread);
      } else if (effectiveSnoozed(thread, { now: input.now })) {
        void input.onUnsnoozeThread(thread);
      }
      setThreadPinnedInView(
        activeThreadView.id,
        scopedThreadKey(thread.environmentId, thread.id),
        true,
      );
      return true;
    }
    return input.onPinThread(thread);
  });

  const viewUnpinThread = useStableCallback(async (thread: EnvironmentThreadShell) => {
    if (!capabilities.pinningEnabled) return false;
    if (!capabilities.usesDefaultPins) {
      setThreadPinnedInView(
        activeThreadView.id,
        scopedThreadKey(thread.environmentId, thread.id),
        false,
      );
      return true;
    }
    return input.onUnpinThread(thread);
  });

  const { bulkActions, onUnsnoozeThread, onUnsettleThread, now, selectedThreadKey } = input;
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
            const settledCount = await bulkActions.settleThreads(targets);
            if (settledCount > 0) advance?.();
            return settledCount;
          },
          snoozeThreads: async (
            targets: ReadonlyArray<EnvironmentThreadShell>,
            snoozedUntil: string,
          ) => {
            const advance = planBatchMailboxAdvance(targets);
            const snoozedCount = await bulkActions.snoozeThreads(targets, snoozedUntil);
            if (snoozedCount > 0) advance?.();
            return snoozedCount;
          },
        }
      : {};
    if (capabilities.usesDefaultPins && !isMailboxViewMode) {
      return bulkActions;
    }
    return {
      ...bulkActions,
      ...mailboxActions,
      ...(capabilities.usesDefaultPins
        ? {}
        : {
            pinThreads: async (targets: ReadonlyArray<EnvironmentThreadShell>) => {
              if (!capabilities.pinningEnabled || targets.length === 0) return 0;
              for (const thread of targets) {
                if (thread.settledOverride === "settled") {
                  void onUnsettleThread(thread);
                } else if (effectiveSnoozed(thread, { now })) {
                  void onUnsnoozeThread(thread);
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
              if (!capabilities.pinningEnabled || targets.length === 0) return 0;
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
    activeThreadView.id,
    bulkActions,
    capabilities.pinningEnabled,
    capabilities.usesDefaultPins,
    isMailboxViewMode,
    now,
    onUnsnoozeThread,
    onUnsettleThread,
    planMobileMailboxAdvanceStable,
    selectedThreadKey,
    setThreadsPinnedInView,
  ]);

  const handleToggleHideFromView = useStableCallback(
    (targetThread: EnvironmentThreadShell, hidden: boolean) => {
      const targetKey = scopedThreadKey(targetThread.environmentId, targetThread.id);
      const advance =
        hidden && isMailboxViewMode && targetKey === input.selectedThreadKey
          ? planMobileMailboxAdvanceStable({
              environmentId: targetThread.environmentId,
              threadId: targetThread.id,
            })
          : null;
      setThreadHiddenInView(activeThreadView.id, targetKey, hidden);
      advance?.();
    },
  );

  const handleToggleHideInView = useStableCallback(
    (targetThread: EnvironmentThreadShell, viewId: string, hidden: boolean) => {
      setThreadHiddenInView(
        viewId,
        scopedThreadKey(targetThread.environmentId, targetThread.id),
        hidden,
      );
    },
  );

  const selectionViewProps = {
    actions: viewBulkActions,
    pinningEnabled: capabilities.pinningEnabled,
    useViewLocalPins: !capabilities.usesDefaultPins,
    isThreadPinned: (thread: EnvironmentThreadShell) =>
      isThreadPinnedInView(
        activeThreadView,
        scopedThreadKey(thread.environmentId, thread.id),
        thread.pinnedAt,
      ),
    isThreadHidden: (thread: EnvironmentThreadShell) =>
      isThreadHiddenInView(activeThreadView, scopedThreadKey(thread.environmentId, thread.id)),
    onHideThreads: (targets: ReadonlyArray<EnvironmentThreadShell>) => {
      const hideKeys = targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id));
      const selectedTarget =
        isMailboxViewMode && input.selectedThreadKey !== null
          ? targets.find(
              (thread) =>
                scopedThreadKey(thread.environmentId, thread.id) === input.selectedThreadKey,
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
    onUnhideThreads: (targets: ReadonlyArray<EnvironmentThreadShell>) => {
      setThreadsHiddenInView(
        activeThreadView.id,
        targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id)),
        false,
      );
    },
    getHideInViewEntries: (targets: ReadonlyArray<EnvironmentThreadShell>) =>
      buildThreadViewHideEntries({
        views: threadViews,
        threadKeys: targets.map((thread) => scopedThreadKey(thread.environmentId, thread.id)),
      }),
    onToggleHideInView: (viewId: string, targets: ReadonlyArray<EnvironmentThreadShell>) => {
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
  };

  const threadListViewArgs = {
    projectRefs: effectiveProjectRefs,
    workingShelfEnabled: capabilities.workingShelfEnabled,
    hideWorkingShelf: capabilities.hideWorkingShelf,
    mailboxMode: isMailboxViewMode,
    hiddenThreadKeys: capabilities.hiddenThreadKeys,
    activeWorkspaceId: activeMobileWorkspace.id,
    otherWorkspaceThreadKeys,
    sentFromThreadKeys,
    mailboxQueueDeferrals,
    mailboxSnoozes: activeThreadView.mailboxSnoozes,
    pinnedBehavior: activeThreadView.pinnedBehavior,
    pinMode: capabilities.pinMode,
    pinnedThreadKeys: capabilities.pinnedThreadKeys,
    unpinnedThreadKeys: capabilities.unpinnedThreadKeys,
    pinnedThreadOrder: activeThreadView.pinnedThreadKeys,
    groupMode: capabilities.groupMode,
    viewThreadGroups: activeThreadView.threadGroups,
    ungroupedThreadKeys: activeThreadView.ungroupedThreadKeys,
  };

  const getGroupHeaderViewProps = (headingPermissions: {
    readonly canEdit: boolean;
    readonly canPin: boolean;
  }) => ({
    canEdit: capabilities.usesDefaultGroups ? headingPermissions.canEdit : true,
    showPin: capabilities.pinningEnabled,
    canPin:
      capabilities.pinningEnabled &&
      (capabilities.usesDefaultPins ? headingPermissions.canPin : true),
    actions: viewBulkActions,
  });

  const getRowViewProps = (
    thread: EnvironmentThreadShell,
    rowPermissions: { readonly canGroupThreads: boolean },
    pinningEnvironmentIds: ReadonlySet<EnvironmentId>,
  ) => {
    const threadKey = scopedThreadKey(thread.environmentId, thread.id);
    return {
      canGroupThreads:
        capabilities.groupingEnabled &&
        (capabilities.usesDefaultGroups ? rowPermissions.canGroupThreads : true),
      threadGroups: listedThreadGroups,
      isPinnedInView: isThreadPinnedInView(activeThreadView, threadKey, thread.pinnedAt),
      archiveEverywhere: shouldArchiveEverywhere(thread),
      onSettleThread: viewSettleThread,
      pinningSupported:
        capabilities.pinningEnabled &&
        (capabilities.usesDefaultPins ? pinningEnvironmentIds.has(thread.environmentId) : true),
      onSnoozeThread: viewSnoozeThread,
      onPinThread: viewPinThread,
      onUnpinThread: viewUnpinThread,
      isHiddenInView: isThreadHiddenInView(activeThreadView, threadKey),
      onToggleHideFromView: handleToggleHideFromView,
      hideInViewEntries: buildThreadViewHideEntries({
        views: threadViews,
        threadKeys: [threadKey],
      }),
      onToggleHideInView: handleToggleHideInView,
      workspaceEntries: getThreadWorkspaceEntries(thread),
      onSetThreadWorkspaceVisibility: handleSetThreadWorkspaceVisibility,
      sentFromLabel: getRowSentFromLabel(thread, messages),
    };
  };

  return {
    activeThreadView,
    isMailboxViewMode,
    threadListViewArgs,
    selectionViewProps,
    getGroupHeaderViewProps,
    getRowViewProps,
    extraData: {
      activeThreadView,
      mobileWorkspaces,
      activeMobileWorkspace,
      workspaceStatesByEnvironment,
      listedThreadGroups,
    },
  };
}
