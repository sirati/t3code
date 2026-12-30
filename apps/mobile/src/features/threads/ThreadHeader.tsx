import { useGT, useMessages } from "gt-react-native";
import { useAtomValue } from "@effect/atom-react";
import { useState } from "react";
import { View } from "react-native";
import { atomCommandFailureMessage } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  isThreadPinnedInView,
  isViewPinningEnabled,
  threadTitleSnoozes,
  threadTitleActions,
  threadTitleDeadline,
  usesDefaultViewPins,
} from "@t3tools/client-runtime/state/thread-list";
import { effectiveSnoozed } from "@t3tools/client-runtime/state/thread-settled";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";

import * as Dialog from "../../components/ui/Dialog";
import { serverEnvironment } from "../../state/server";
import { shellEnvironment } from "../../state/shell";
import { planMobileMailboxAdvance, useMobileThreadViews } from "../../state/threadViews";
import { resolveExplicitSendSourceWorkspaceId } from "@t3tools/client-runtime/state/workspace-profiles";
import { useMobileWorkspaces } from "../../state/workspaceProfiles";
import {
  readEnvironmentScope,
  useEnvironmentScope,
  useEnvironmentScopeDenied,
} from "../../state/session";
import { useNowAfter } from "../../lib/clock";
import { useThreadListActions } from "../home/useThreadListActions";
import { CustomSnoozeSheet } from "./CustomSnoozeSheet";
import { useThreadListNow } from "./use-thread-list-now";
import { useAtomCommand } from "../../state/use-atom-command";

import { AppBar } from "../../components/ui/AppBar";
import type { AppBarAction, AppBarMenu, AppBarMenuItem } from "../../components/ui/AppBar.types";
import {
  useAdaptiveWorkspaceLayout,
  useWorkspacePaneState,
} from "../layout/AdaptiveWorkspaceLayout";
import type { ThreadInspectorMode } from "./thread-inspector-navigation";
import { useWorkspaceBackNavigation } from "../layout/workspace/useAndroidWorkspaceNavigation";
import {
  threadTerminalMenu,
  useThreadGitMenuDefinition,
  type ThreadGitControlsProps,
} from "./ThreadGitControls";
import { useThreadServersMenu } from "./useThreadServersMenu";
import { buildMobileShowInWorkspaceAppBarItem } from "./thread-workspace-menu";

export function ThreadHeader(props: {
  readonly thread?: EnvironmentThreadShell;
  readonly title: string;
  readonly subtitle: string;
  readonly subtitleAccent?: boolean;
  readonly gitControls: ThreadGitControlsProps;
  readonly activityMenu?: AppBarMenu | null;
  readonly onReturnToThread?: () => void;
  readonly draft?: boolean;
  readonly hasThreadCwd: boolean;
  readonly cwd: string | null;
  readonly inspectorMode: ThreadInspectorMode | null;
  readonly onOpenFilesInspector: () => void;
  readonly postbox?: {
    readonly hasPostbox: boolean;
    readonly processingCount: number;
    readonly totalCount: number;
    readonly onOpen: () => void;
  } | null;
}) {
  const gt = useGT();
  const m = useMessages();
  const goBack = useWorkspaceBackNavigation();
  const { layout, toggleAuxiliaryPane } = useAdaptiveWorkspaceLayout();
  const { panes } = useWorkspacePaneState();
  const gitMenu = useThreadGitMenuDefinition(props.gitControls);
  const terminalMenu = threadTerminalMenu(props.gitControls, m);
  const environmentId = EnvironmentId.make(String(props.gitControls.environmentId));
  const serversMenu = useThreadServersMenu(
    {
      environmentId,
      threadId: ThreadId.make(props.gitControls.threadId),
    },
    terminalMenu !== null,
  );
  const serverConfig = useAtomValue(serverEnvironment.configValueAtom(environmentId));
  const denied = useEnvironmentScopeDenied(environmentId, AuthOrchestrationOperateScope);
  const thread = !denied && serverConfig ? props.thread : undefined;
  const triage = useThreadListActions();
  const { activeView: activeThreadView, isMailboxMode, setThreadPinned } = useMobileThreadViews();
  const runMailboxParkAction = async (
    target: EnvironmentThreadShell,
    action: () => Promise<boolean>,
  ) => {
    const mailboxAdvance = isMailboxMode
      ? planMobileMailboxAdvance({
          environmentId: target.environmentId,
          threadId: target.id,
        })
      : null;
    const succeeded = await action();
    if (succeeded && mailboxAdvance !== null) {
      const openedNext = mailboxAdvance();
      if (!openedNext && !layout.usesSplitView) {
        goBack();
      }
    }
  };
  const { activeWorkspace, getThreadWorkspaceEntries, setThreadVisibility } = useMobileWorkspaces();
  const activeViewPinningEnabled = isViewPinningEnabled(activeThreadView);
  const activeViewUsesDefaultPins = usesDefaultViewPins(activeThreadView);
  const [customFor, setCustomFor] = useState<string | null>(null);
  const listNow = useThreadListNow(thread ? [thread] : []);
  const gateNow = useNowAfter(threadTitleDeadline(thread ?? null));
  const now = new Date(Math.max(Date.parse(listNow), gateNow)).toISOString();
  const threadKey = thread ? `${thread.environmentId}:${thread.id}` : null;
  const isPinnedInView =
    thread && threadKey !== null
      ? isThreadPinnedInView(activeThreadView, threadKey, thread.pinnedAt)
      : false;
  const menu =
    thread &&
    threadTitleActions(thread, now, {
      isPinned: isPinnedInView,
      pinningEnabled: activeViewPinningEnabled,
    });
  const snoozeKey = thread && menu?.snooze ? `${environmentId}:${thread.id}` : null;
  if (customFor !== null && customFor !== snoozeKey) setCustomFor(null);
  const titleMenu: AppBarMenuItem[] = [];
  if (thread && menu && serverConfig) {
    const pin = menu.pin;
    if (pin !== null) {
      titleMenu.push({
        id: pin,
        ...(pin === "pinThread"
          ? { title: gt({ context: "verb, thread action" })`Pin`, icon: "pin" }
          : { title: gt({ context: "verb, thread action" })`Unpin`, icon: "pin.slash" }),
        onPress: () => {
          if (!activeViewUsesDefaultPins && threadKey !== null) {
            if (pin === "pinThread") {
              if (thread.settledOverride === "settled") {
                void triage.unsettleThread(thread);
              } else if (effectiveSnoozed(thread, { now })) {
                void triage.unsnoozeThread(thread);
              }
            }
            setThreadPinned(activeThreadView.id, threadKey, pin === "pinThread");
            return;
          }
          void triage[pin](thread);
        },
      });
    }
    if (snoozeKey) {
      const date = new Date(now);
      const choices = threadTitleSnoozes(date, serverConfig.settings.snoozePresets, m);
      titleMenu.push({
        id: `${snoozeKey}:${date.toDateString()}`,
        title: gt`Snooze until`,
        icon: "clock",
        items: [
          ...choices.map(({ pick, ...item }) => ({
            ...item,
            onPress: () => {
              const until = pick();
              if (until)
                void runMailboxParkAction(thread, () => triage.snoozeThread(thread, until));
              else
                Dialog.alert(
                  gt`Could not snooze thread`,
                  gt`That snooze time has passed. Choose another time.`,
                );
            },
          })),
          {
            id: "custom",
            title: gt({ context: "custom snooze time" })`Custom…`,
            onPress: () => setCustomFor(snoozeKey),
          },
        ],
      });
    }
    const id = menu.primary;
    const settle = { title: gt({ context: "verb, thread action" })`Settle`, icon: "checkmark" };
    const action =
      id === "unsnoozeThread"
        ? { title: gt`Wake thread`, icon: "clock" }
        : id === "unsettleThread"
          ? {
              title: gt({ context: "verb, thread action" })`Un-settle`,
              icon: "arrow.uturn.backward",
            }
          : settle;
    titleMenu.push({
      id,
      ...action,
      onPress: () => {
        if (id === "settleThread") {
          void runMailboxParkAction(thread, () => triage.settleThread(thread));
          return;
        }
        void triage[id](thread);
      },
    });
    if (menu.settleSnoozed) {
      titleMenu.push({
        id: "settleThread",
        ...settle,
        onPress: () => void runMailboxParkAction(thread, () => triage.settleThread(thread)),
      });
    }
    const showInWorkspaceItem = buildMobileShowInWorkspaceAppBarItem(
      getThreadWorkspaceEntries(thread),
      (entry) => {
        const nextVisible = !entry.visible;
        const sentFromWorkspaceId = resolveExplicitSendSourceWorkspaceId({
          activeWorkspaceId: activeWorkspace.id,
          targetWorkspaceId: entry.id,
          visible: nextVisible,
        });
        void setThreadVisibility({
          threadRef: { environmentId: thread.environmentId, threadId: thread.id },
          workspaceId: entry.id,
          visible: nextVisible,
          ...(sentFromWorkspaceId !== null ? { sentFromWorkspaceId } : {}),
        }).then((succeeded) => {
          if (!succeeded) {
            Dialog.alert(gt`Could not update workspace visibility`, gt`Try again.`);
          }
        });
      },
      m,
    );
    if (showInWorkspaceItem !== null) {
      titleMenu.push(showInWorkspaceItem);
    }
  }
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const openInEditor = useAtomCommand(shellEnvironment.openInEditor, { reportFailure: false });
  const filesVisible = props.inspectorMode === "files" && panes.auxiliaryPaneVisible;
  const postboxVisible = props.inspectorMode === "postbox" && panes.auxiliaryPaneVisible;
  const actions: AppBarAction[] = [];
  if (props.postbox?.hasPostbox) {
    actions.push({
      accessibilityLabel: gt`Mailbox agent`,
      icon: props.postbox.processingCount > 0 ? "envelope.badge" : "envelope",
      selected: postboxVisible,
      separateBackground: false,
      onPress: postboxVisible ? toggleAuxiliaryPane : props.postbox.onOpen,
    });
  }
  if (props.hasThreadCwd) {
    actions.push({
      accessibilityLabel: filesVisible ? gt`Close files` : gt`Open files`,
      icon: "folder",
      selected: filesVisible,
      disabled: !props.gitControls.canOpenFiles,
      separateBackground: false,
      onPress: filesVisible ? toggleAuxiliaryPane : props.onOpenFilesInspector,
    });
  }
  if (props.cwd && serverConfig?.availableEditors.includes("devin")) {
    actions.push({
      accessibilityLabel: gt`Open in ${{ editor: "Devin" }}`,
      icon: "desktopcomputer",
      subtitle: serverConfig.environment.label,
      overflowOnly: true,
      disabled: !canOperate,
      onPress: async () => {
        if (!props.cwd || !readEnvironmentScope(environmentId, AuthOrchestrationOperateScope))
          return;
        const result = await openInEditor({
          environmentId,
          input: { cwd: props.cwd, editor: "devin" },
        });
        if (AsyncResult.isFailure(result)) {
          Dialog.alert(gt`Open in ${{ editor: "Devin" }}`, atomCommandFailureMessage(result, m));
        }
      },
    });
  }
  const threadMenu =
    gitMenu && props.activityMenu
      ? { ...gitMenu, items: [...props.activityMenu.items, ...gitMenu.items] }
      : (gitMenu ?? props.activityMenu);
  const menus = [
    threadMenu,
    terminalMenu && serversMenu
      ? { ...terminalMenu, items: [...terminalMenu.items, serversMenu] }
      : terminalMenu,
  ].filter((menu): menu is AppBarMenu => menu != null);

  const bar = (
    <AppBar
      title={props.title}
      titleMenu={{ items: titleMenu, paneWidth: panes.contentPaneWidth }}
      subtitle={props.subtitle}
      subtitleAccent={props.subtitleAccent}
      onBackToList={goBack}
      backInSplitView={
        props.onReturnToThread
          ? {
              accessibilityLabel: gt`Return to chat`,
              icon: "chevron.left",
              onPress: props.onReturnToThread,
            }
          : undefined
      }
      actions={actions}
      menus={menus}
      hideBottomBorder
    />
  );
  if (!thread || !customFor || customFor !== snoozeKey) return bar;
  return (
    <>
      {bar}
      <View style={{ position: "absolute", top: 0, left: 0, right: 0, height: 1 }}>
        <CustomSnoozeSheet
          onClose={() => setCustomFor(null)}
          onSnooze={(until) =>
            void runMailboxParkAction(thread, () => triage.snoozeThread(thread, until))
          }
        />
      </View>
    </>
  );
}
