import { getMessages, msg, mSource } from "gt-react";
import type { MessageResolver } from "../i18n/messages";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import {
  type EnvironmentThreadShell,
  type PendingSubagentRequest,
  presentThreadShell,
} from "@t3tools/client-runtime/state/models";
import {
  isAtomCommandInterrupted,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import { resolveLatestLocalChildSecretRequestId } from "@t3tools/client-runtime/state/secret-notifications";
import { resolveThreadAlertKinds } from "@t3tools/client-runtime/state/thread-alert-kinds";
import { isShownUnderParent } from "@t3tools/client-runtime/state/threads";
import type { AnyRouter } from "@tanstack/react-router";
import { parseThreadKey, threadKey } from "@t3tools/client-runtime/state/entities";
import type { EnvironmentId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  DesktopThreadNotification,
  DesktopThreadNotificationTarget,
} from "@t3tools/contracts/ipc";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import type { ProviderApprovalDecision } from "@t3tools/contracts/providerPolicy";
import { monitorHoldsWakeCompletion } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import type { ClientSettings } from "@t3tools/contracts/settings";
import * as Option from "effect/Option";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";
import {
  CircleAlertIcon,
  CircleCheckIcon,
  KeyRoundIcon,
  MessageCircleQuestionIcon,
  ShieldQuestionIcon,
} from "lucide-react";

import {
  getClientSettings,
  isClientSettingsHydrated,
  subscribeClientSettings,
  subscribeClientSettingsHydration,
} from "../hooks/useSettings";
import { resolveThreadOpenRoute } from "../lib/sideChatPane";
import { isWindowsPlatform, randomUUID } from "../lib/utils";
import { selectActiveRightPanelSurface, useRightPanelStore } from "../rightPanelStore";
import { environmentSummaries, environmentUnreachableAtom } from "../state/presentation";
import { serverEnvironment } from "../state/server";
import { environmentShell } from "../state/shell";
import {
  childThreadApprovalsAtom,
  environmentThreadDetails,
  environmentThreadShells,
  threadEnvironment,
} from "../state/threads";
import {
  hasDesktopNotifications,
  hasNotificationSound,
  playNotificationSound,
  setNotificationBadge,
  threadNotificationTag,
  unlockNotificationAudio,
} from "../threadNotifications";
import { resolveBackgroundThreadRequest } from "./backgroundThreadAnnouncement";
import {
  resolveThreadListStatus,
  type ThreadListStatus,
} from "@t3tools/client-runtime/state/thread-status";
import {
  DEFAULT_NON_URGENT_AUTO_DISMISS_MS,
  notificationQueueController,
} from "./UrgentNotification.logic";
import { startUrgentNotificationPortal } from "./UrgentNotification";
import {
  approvalNotificationId,
  approvalNotificationStore,
  isProjectChangeApprovalRequestId,
  type PendingApprovalNotification,
} from "./ApprovalNotification.logic";
import { startApprovalNotificationPortal } from "./ApprovalNotification";
import {
  createThreadNotificationGate,
  isSnoozedForNotification,
  type ThreadNotificationKind,
  type ThreadNotificationObservation,
} from "./ThreadNotificationCoordinator.logic";
import { isThreadPoppedOut, isThreadPopoutFocused, revealThreadPopout } from "../threadPopoutStore";
import { toastManager } from "./ui/toast";
import { hasUnseenPermissionDenial } from "@t3tools/client-runtime/state/thread-settled";
import { stackedThreadToast } from "./ui/toastHelpers";
import { selectProjectGroupingSettings } from "@t3tools/client-runtime/state/project-grouping";
import {
  buildSidebarProjectSnapshots,
  resolveSidebarProjectScope,
} from "../sidebarProjectGrouping";
import { useUiStateStore } from "../uiStateStore";
import { environmentProjects } from "../state/projects";
import { primaryEnvironmentIdAtom } from "../state/primaryEnvironment";

interface NotificationState extends ThreadNotificationObservation {
  readonly raw: OrchestrationV2ThreadShell;
  /** A captain or parent that answers its requests. */
  readonly underParent: boolean;
  readonly subagentRequest: PendingSubagentRequest | null;
  readonly thread: EnvironmentThreadShell;
  readonly status: ThreadListStatus;
}

type ToastId = ReturnType<typeof toastManager.add>;
/** A shown notification; on Windows desktop it lives in the main process and has no events here. */
type PendingNotification = Pick<Notification, "close"> &
  Partial<Pick<Notification, "addEventListener">> & { nativeId?: string };

const RESTING_STATUSES: ReadonlySet<OrchestrationV2ThreadShell["status"]> = new Set([
  "idle",
  "completed",
  "failed",
  "interrupted",
  "cancelled",
  "rolled_back",
]);

/** No run is working or queued, and no background work holds the last run's completion. */
const isAtRest = (thread: OrchestrationV2ThreadShell) =>
  RESTING_STATUSES.has(thread.status) && (thread.pendingBackgroundTasks ?? []).length === 0;

/** Whether the row shows a run that ended after the one in the older row. A rollback shows an earlier one. */
const hasNewerResult = (older: OrchestrationV2ThreadShell, row: OrchestrationV2ThreadShell) =>
  row.latestRunId !== older.latestRunId &&
  (row.latestRunCompletedAt?.epochMilliseconds ?? -Infinity) >
    (older.latestRunCompletedAt?.epochMilliseconds ?? -Infinity);

/** Stands in for a resting side chat's prior state once a newer result lands. */
const NOTHING_ANNOUNCED: ThreadNotificationObservation = {
  attention: null,
  requestId: null,
  settled: false,
  completedAt: null,
  backgroundWake: false,
};

interface OpenToastEntry {
  readonly toastId: ToastId;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly title: string;
  readonly body: string;
  readonly shownAtMs: number;
}

interface WatchedEnvironment {
  unsubscribe: () => void;
  previous: Map<ThreadId, NotificationState>;
  /** Side chats at rest since first seen. Their rows stay underived until a new run shows. */
  readonly restingSideChats: Map<ThreadId, OrchestrationV2ThreadShell>;
  reconnecting: boolean;
  readonly gate: ReturnType<typeof createThreadNotificationGate<ThreadId>>;
}

/**
 * Turns thread status transitions in every connected environment into sounds, in-app toasts,
 * and desktop notifications, and keeps the dock badge in step with the unread ones.
 */
export function startThreadNotifications(
  registry: AtomRegistry.AtomRegistry,
  router: AnyRouter,
): () => void {
  const pending = new Map<
    string,
    {
      environmentId: EnvironmentId;
      threadId: ThreadId;
      notification: PendingNotification;
      visitedAtMs: number;
    }
  >();
  const badged = new Set<string>();
  const macDesktop = window.desktopBridge?.getClientPlatform() === "darwin";
  const watched = new Map<EnvironmentId, WatchedEnvironment>();
  const windowsDesktop = window.desktopBridge?.getClientPlatform() === "win32";
  const nativeNotifications = windowsDesktop
    ? window.desktopBridge?.threadNotifications
    : undefined;
  const stopUrgentPortal = startUrgentNotificationPortal(notificationQueueController);
  const stopApprovalPortal = startApprovalNotificationPortal(approvalNotificationStore);
  let notificationSequence = 0;
  let queuedNonUrgentSequence = 0;
  let excludedEnvironmentIds: ReadonlySet<EnvironmentId> = new Set();
  let scopedProjectKeys: ReadonlySet<string> | null = null;
  let messagesResolver: MessageResolver = mSource;
  let disposed = false;
  void getMessages().then((resolved) => {
    if (!disposed) {
      messagesResolver = resolved;
    }
  });
  const inSidebarScope = (
    environmentId: EnvironmentId,
    thread: Pick<EnvironmentThreadShell, "projectId">,
  ) =>
    !excludedEnvironmentIds.has(environmentId) &&
    (scopedProjectKeys === null || scopedProjectKeys.has(`${environmentId}:${thread.projectId}`));

  const openThread = (environmentId: EnvironmentId, threadId: ThreadId) => {
    const threadRef = { environmentId, threadId };
    if (revealThreadPopout(threadRef)) return;
    void router.navigate({
      to: "/$environmentId/$threadId",
      params: { environmentId, threadId },
    });
  };

  const activeThread = () =>
    (router.state.matches.at(-1)?.params ?? {}) as {
      environmentId?: EnvironmentId;
      threadId?: ThreadId;
    };
  /** The thread in the open tab of the route thread's panel. */
  const activePanelThreadId = (byThreadKey = useRightPanelStore.getState().byThreadKey) => {
    const { environmentId, threadId } = activeThread();
    if (environmentId === undefined || threadId === undefined) return null;
    const activeRef = { environmentId, threadId };
    if (isThreadPoppedOut(activeRef)) return null;
    const surface = selectActiveRightPanelSurface(byThreadKey, activeRef);
    return surface?.kind === "thread" ? surface.threadId : null;
  };
  /** Whether the main window shows the thread: on its own route, or a side chat as the open panel tab. */
  const isOnScreen = (environmentId: EnvironmentId, thread: EnvironmentThreadShell) => {
    const active = activeThread();
    if (active.environmentId !== environmentId || active.threadId === undefined) return false;
    if (active.threadId === thread.id) return true;
    return thread.lineage.sideChat === true && activePanelThreadId() === thread.id;
  };

  let messagesResolver: MessageResolver = mSource;
  let disposed = false;
  void getMessages().then((resolved) => {
    if (!disposed) {
      messagesResolver = resolved;
      syncApprovalNotifications();
    }
  });

  const openThread = (environmentId: EnvironmentId, threadId: ThreadId) => {
    const threadRef = { environmentId, threadId };
    if (revealThreadPopout(threadRef)) return;
    void router.navigate({
      to: "/$environmentId/$threadId",
      params: { environmentId, threadId },
    });
  };

  const respondToPendingApproval = async (input: {
    readonly notificationId: string;
    readonly environmentId: EnvironmentId;
    readonly threadId: ThreadId;
    readonly requestId: RuntimeRequestId;
    readonly decision: ProviderApprovalDecision;
  }) => {
    const result = await runAtomCommand(
      registry,
      threadEnvironment.respondToApproval,
      {
        environmentId: input.environmentId,
        input: {
          threadId: input.threadId,
          requestId: input.requestId,
          decision: input.decision,
        },
      },
      { reportFailure: false },
    );
    if (result._tag !== "Failure" || isAtomCommandInterrupted(result)) return;
    const failure = squashAtomCommandFailure(result);
    const m = await getMessages();
    toastManager.add(
      stackedThreadToast({
        type: "error",
        title:
          input.decision === "accept"
            ? m(msg("Could not allow request"))
            : m(msg("Could not disallow request")),
        description:
          thrownErrorMessage(failure, m) ?? m(msg("Failed to submit approval decision.")),
      }),
    );
    if (!disposed) {
      approvalNotificationStore.reopen(input.notificationId);
      syncApprovalNotifications();
    }
  };

  const resolvePendingApprovalTarget = (
    environmentId: EnvironmentId,
    state: NotificationState,
  ): {
    readonly targetThreadId: ThreadId;
    readonly requestId: RuntimeRequestId;
    readonly detail?: string | undefined;
    readonly reason?: string | undefined;
  } | null => {
    const { thread } = state;
    const ownPending = thread.source.pendingRuntimeRequest;
    if (
      thread.hasPendingApprovals &&
      ownPending !== null &&
      ownPending.kind !== "user_input" &&
      ownPending.kind !== "auth_refresh"
    ) {
      let detail: string | undefined;
      let reason: string | undefined;
      try {
        const pendingDetails = registry.get(
          environmentThreadDetails.pendingRequestsAtom({ environmentId, threadId: thread.id }),
        );
        const matched = pendingDetails?.approvals.find((item) => item.requestId === ownPending.id);
        detail = matched?.detail;
        reason = matched?.reason;
      } catch {
        // Detail stream may be unmounted or mocked in unit tests; fall back to shell metadata.
      }
      return {
        targetThreadId: thread.id,
        requestId: ownPending.id,
        detail,
        reason,
      };
    }
    if (state.subagentRequest === "approval") {
      try {
        const childApprovals = registry.get(
          childThreadApprovalsAtom({ environmentId, threadId: thread.id }),
        );
        const liveChild = childApprovals.find(
          (entry) => entry.approval.responseCapability === "live",
        );
        if (liveChild !== undefined) {
          return {
            targetThreadId: liveChild.thread.threadId,
            requestId: liveChild.approval.requestId,
            detail: liveChild.approval.detail,
            reason: liveChild.approval.reason,
          };
        }
      } catch {
        // Ignore unmounted child-thread atoms.
      }
    }
    return null;
  };

  function syncApprovalNotifications() {
    const active = activeThread();
    const hidden = registry.get(environmentThreadShells.hiddenThreadKeysAtom);
    const activeNotificationIds = new Set<string>();
    const m = messagesResolver;

    for (const [environmentId, entry] of watched) {
      for (const state of entry.previous.values()) {
        const { thread, status } = state;
        if (status !== "approval" || thread.archivedAt !== null) continue;
        const threadRef = { environmentId, threadId: thread.id };
        const key = threadKey(threadRef);
        if (hidden.has(key) || !inSidebarScope(environmentId, thread)) continue;
        if (isThreadPopoutFocused(threadRef)) continue;
        if (
          active.environmentId === environmentId &&
          active.threadId === thread.id &&
          !isThreadPoppedOut(threadRef)
        ) {
          continue;
        }
        const target = resolvePendingApprovalTarget(environmentId, state);
        if (target === null) continue;
        const id = approvalNotificationId({
          environmentId,
          threadId: target.targetThreadId,
          requestId: target.requestId,
        });
        activeNotificationIds.add(id);
        const isProjectChange = isProjectChangeApprovalRequestId(target.requestId);
        const notification: PendingApprovalNotification = {
          id,
          environmentId,
          threadId: thread.id,
          requestId: target.requestId,
          threadTitle: thread.title,
          title: isProjectChange ? m(msg("Project change approval")) : m(msg("Approval needed")),
          description: thread.title,
          ...(target.detail === undefined ? {} : { detail: target.detail }),
          ...(target.reason === undefined ? {} : { reason: target.reason }),
          isProjectChange,
          allowLabel: m(msg("Allow")),
          disallowLabel: m(msg("Disallow")),
          onAllow: () =>
            respondToPendingApproval({
              notificationId: id,
              environmentId,
              threadId: target.targetThreadId,
              requestId: target.requestId,
              decision: "accept",
            }),
          onDisallow: () =>
            respondToPendingApproval({
              notificationId: id,
              environmentId,
              threadId: target.targetThreadId,
              requestId: target.requestId,
              decision: "decline",
            }),
          onOpenThread: () => openThread(environmentId, thread.id),
        };
        approvalNotificationStore.upsert(notification);
      }
    }
    approvalNotificationStore.reconcilePending(activeNotificationIds);
  }
  const visitedAtMs = (thread: EnvironmentThreadShell) =>
    thread.lastVisitedAt ? Date.parse(thread.lastVisitedAt) : Number.NEGATIVE_INFINITY;
  const forgetNotification = (tag: string, notification: PendingNotification) => {
    if (pending.get(tag)?.notification !== notification) return;
    pending.delete(tag);
    if (badged.delete(tag)) setNotificationBadge(badged.size);
  };
  const trackNotification = (
    {
      tag,
      environmentId,
      threadId,
      visitedAtMs,
    }: Pick<DesktopThreadNotification, "tag" | "environmentId" | "threadId" | "visitedAtMs">,
    notification: PendingNotification,
    restoring = false,
  ) => {
    pending.get(tag)?.notification.close();
    pending.set(tag, {
      environmentId,
      threadId,
      notification,
      visitedAtMs: visitedAtMs ?? Number.NEGATIVE_INFINITY,
    });
    badged.add(tag);
    if (!restoring) setNotificationBadge(badged.size);
    if (macDesktop) {
      notification.addEventListener?.("close", () => forgetNotification(tag, notification));
    }
  };
  const closeVisitedPending = (environmentId: EnvironmentId, thread: EnvironmentThreadShell) => {
    const tag = threadNotificationTag(environmentId, thread.id);
    const entry = pending.get(tag);
    if (entry === undefined || !(visitedAtMs(thread) > entry.visitedAtMs)) return;
    // Refocusing the already-open thread also marks it visited.
    if (macDesktop) {
      if (
        (document.hasFocus() && isOnScreen(environmentId, thread)) ||
        isThreadPopoutFocused(entry)
      )
        return;
    }
    entry.notification.close();
    forgetNotification(tag, entry.notification);
  };
  // Toast ids by thread key, so hiding or opening a thread, or removing its environment, closes them.
  const openToasts = new Map<string, Array<OpenToastEntry>>();
  const openQueuedNonUrgent = new Map<string, Array<string>>();
  const forgetToast = (key: string, toastId: ToastId) => {
    const remaining = (openToasts.get(key) ?? []).filter((entry) => entry.toastId !== toastId);
    if (remaining.length === 0) openToasts.delete(key);
    else openToasts.set(key, remaining);
  };
  const forgetQueuedNonUrgent = (key: string, notificationId: string) => {
    const remaining = (openQueuedNonUrgent.get(key) ?? []).filter((id) => id !== notificationId);
    if (remaining.length === 0) openQueuedNonUrgent.delete(key);
    else openQueuedNonUrgent.set(key, remaining);
  };
  const enqueueStandardNonUrgent = (input: {
    readonly key: string;
    readonly environmentId: EnvironmentId;
    readonly threadId: ThreadId;
    readonly title: string;
    readonly body: string;
    readonly autoDismissMs?: number | undefined;
  }) => {
    const id = `standard:${input.key}:${(queuedNonUrgentSequence += 1)}`;
    openQueuedNonUrgent.set(input.key, [...(openQueuedNonUrgent.get(input.key) ?? []), id]);
    notificationQueueController.enqueueNonUrgent({
      id,
      kind: "standard",
      environmentId: input.environmentId,
      threadId: input.threadId,
      title: input.title,
      body: input.body,
      autoDismissMs: input.autoDismissMs ?? DEFAULT_NON_URGENT_AUTO_DISMISS_MS,
      onOpenThread: () => openThread(input.environmentId, input.threadId),
      onDismiss: () => forgetQueuedNonUrgent(input.key, id),
      onAutoDismiss: () => forgetQueuedNonUrgent(input.key, id),
    });
  };
  let wasUrgentActive = notificationQueueController.getSnapshot().hasActiveUrgent;
  const unsubscribeUrgentQueue = notificationQueueController.subscribe(() => {
    const nowUrgentActive = notificationQueueController.getSnapshot().hasActiveUrgent;
    const enteredUrgent = !wasUrgentActive && nowUrgentActive;
    wasUrgentActive = nowUrgentActive;
    if (!enteredUrgent || openToasts.size === 0) return;
    const nowMs = Date.now();
    const toDefer = Array.from(openToasts.entries());
    openToasts.clear();
    for (const [key, entries] of toDefer) {
      for (const entry of entries) {
        toastManager.close(entry.toastId);
        const remainingMs = Math.max(
          500,
          DEFAULT_NON_URGENT_AUTO_DISMISS_MS - Math.max(0, nowMs - entry.shownAtMs),
        );
        enqueueStandardNonUrgent({
          key,
          environmentId: entry.environmentId,
          threadId: entry.threadId,
          title: entry.title,
          body: entry.body,
          autoDismissMs: remainingMs,
        });
      }
    }
  });
  const closeToasts = (shouldClose: (key: string) => boolean) => {
    for (const [key, entries] of openToasts) {
      if (!shouldClose(key)) continue;
      openToasts.delete(key);
      for (const entry of entries) toastManager.close(entry.toastId);
    }
    for (const [key, ids] of openQueuedNonUrgent) {
      if (!shouldClose(key)) continue;
      openQueuedNonUrgent.delete(key);
      for (const id of ids) notificationQueueController.dismissNonUrgent(id);
    }
  };
  const closeMatchingNotifications = (shouldClose: (key: string) => boolean) => {
    closeToasts(shouldClose);
    const count = badged.size;
    for (const [tag, entry] of pending) {
      if (!shouldClose(threadKey(entry))) continue;
      entry.notification.close();
      pending.delete(tag);
      badged.delete(tag);
    }
    if (count !== badged.size) setNotificationBadge(badged.size);
  };
  const closeThreadNotifications = (environmentId: EnvironmentId, threadId: ThreadId) => {
    const opened = threadKey({ environmentId, threadId });
    closeToasts((key) => key === opened);
    approvalNotificationStore.dismissForThread(environmentId, threadId);
    if (macDesktop) {
      const tag = threadNotificationTag(environmentId, threadId);
      const entry = pending.get(tag);
      if (entry && !badged.has(tag)) {
        entry.notification.close();
        forgetNotification(tag, entry.notification);
      }
    }
  };
  const closePanelThreadNotifications = () => {
    const { environmentId } = activeThread();
    const threadId = activePanelThreadId();
    if (environmentId !== undefined && threadId !== null) {
      closeThreadNotifications(environmentId, threadId);
    }
    syncApprovalNotifications();
  };
  const closeOpenedThreadNotifications = () => {
    const { environmentId, threadId } = activeThread();
    if (environmentId !== undefined && threadId !== undefined) {
      closeThreadNotifications(environmentId, threadId);
      closePanelThreadNotifications();
    } else {
      syncApprovalNotifications();
    }
  };
  // A notification shown before the tag filter turned on must not stay on screen. While hiding,
  // one whose thread left the live list (archived) cannot be judged, so it closes too.
  const closeHiddenPending = () => {
    const hidden = registry.get(environmentThreadShells.hiddenThreadKeysAtom);
    const live = registry.get(environmentThreadShells.anyEnvironmentHidingAtom)
      ? new Set(registry.get(environmentThreadShells.threadRefsAtom).map(threadKey))
      : null;
    const shouldClose = (key: string) => {
      if (hidden.has(key)) return true;
      const ref = parseThreadKey(key);
      if (excludedEnvironmentIds.has(ref.environmentId)) return true;
      const entry = watched.get(ref.environmentId);
      // Restored Windows notifications can precede both discovery and the first live snapshot.
      if (nativeNotifications && (!entry || entry.reconnecting)) return false;
      const thread =
        entry?.previous.get(ref.threadId)?.thread ?? entry?.restingSideChats.get(ref.threadId);
      return (
        (live !== null && !live.has(key)) ||
        (scopedProjectKeys !== null && (!thread || !inSidebarScope(ref.environmentId, thread)))
      );
    };
    closeMatchingNotifications(shouldClose);
    syncApprovalNotifications();
  };
  const clearBadge = () => {
    badged.clear();
    setNotificationBadge(0);
  };
  const clearPending = () => {
    for (const { notification } of pending.values()) notification.close();
    pending.clear();
    clearBadge();
  };
  // macOS can focus T3 before Notification Center finishes delivery. Withdrawing then
  // leaves an empty banner with no click target. Let the user open or dismiss it.
  const clearOnFocus = macDesktop ? clearBadge : clearPending;
  /** Resolves once the thread is on screen. */
  const openNotification = async (
    { environmentId, threadId, sideChatParentId }: Omit<DesktopThreadNotificationTarget, "id">,
    focusBrowser: boolean,
  ) => {
    const threadRef = { environmentId, threadId };
    if (revealThreadPopout(threadRef)) return;
    if (focusBrowser) window.focus();
    void window.desktopBridge?.revealWindow().catch(() => undefined);
    const entry = watched.get(environmentId);
    // A notification can launch the app before this environment connects.
    const thread =
      entry?.previous.get(threadId)?.thread ??
      entry?.restingSideChats.get(threadId) ??
      (sideChatParentId ? { lineage: { sideChat: true, parentThreadId: sideChatParentId } } : null);
    await router.navigate({
      to: "/$environmentId/$threadId",
      params: resolveThreadOpenRoute(threadRef, thread, false),
    });
    await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)));
  };
  const presentBrowserNotification = (input: Omit<DesktopThreadNotification, "id">) => {
    if (typeof Notification === "undefined" || Notification.permission !== "granted") return;
    const { tag } = input;
    try {
      const notification = new Notification(input.title, {
        body: input.body,
        // Closing the previous banner must not withdraw its replacement with the same native ID.
        tag:
          isWindowsPlatform(navigator.platform) || macDesktop
            ? `${tag}-${(notificationSequence += 1)}`
            : tag,
        silent: true,
        // Electron on Windows drops clicks after a toast moves into Notification Center.
        requireInteraction: input.completion && windowsDesktop,
      });
      trackNotification(input, notification);
      notification.addEventListener("click", () => {
        notification.close();
        forgetNotification(tag, notification);
        void openNotification(input, true);
      });
    } catch {
      // Some browsers expose Notification but reject desktop presentation.
    }
  };
  const fallback = (input: DesktopThreadNotification) => {
    const current = pending.get(input.tag)?.notification;
    if (current?.nativeId !== input.id) return;
    presentBrowserNotification(input);
    forgetNotification(input.tag, current);
  };
  const nativeHandle = (nativeId: string) => ({
    nativeId,
    close: () => {
      void nativeNotifications?.close(nativeId).catch(() => undefined);
    },
  });
  const stopNativeEvents = nativeNotifications?.onEvent((event) => {
    if (event.type === "failed") return fallback(event.notification);
    if (event.type === "restore") {
      const hydrated = isClientSettingsHydrated();
      const disabled = hydrated && !hasDesktopNotifications(getClientSettings().notificationMode);
      for (const input of event.notifications) {
        if (pending.has(input.tag)) continue;
        const notification = nativeHandle(input.id);
        if (disabled) {
          notification.close();
          continue;
        }
        trackNotification(input, notification, true);
      }
      if (!hydrated) return;
      pruneRemovedEnvironments();
      for (const [id, entry] of watched) {
        if (!entry.reconnecting) reconcileNativeNotifications(id, entry);
      }
      closeHiddenPending();
      setNotificationBadge(badged.size);
      return;
    }
    const { id, environmentId, threadId } = event.target;
    const tag = threadNotificationTag(environmentId, threadId);
    const entry = pending.get(tag);
    if (entry?.notification.nativeId === id) forgetNotification(tag, entry.notification);
    // Until it is closed, the desktop app opens the thread again if this renderer crashes.
    void openNotification(event.target, false).then(nativeHandle(id).close);
  });

  const present = (
    environmentId: EnvironmentId,
    state: NotificationState,
    kind: ThreadNotificationKind,
    m: MessageResolver,
  ) => {
    const { thread, status } = state;
    if (
      !inSidebarScope(environmentId, thread) ||
      registry
        .get(environmentThreadShells.hiddenThreadKeysAtom)
        .has(threadKey({ environmentId, threadId: thread.id }))
    )
      return;
    const { notificationMode, inAppNotificationsEnabled, notificationsOnlyWhenNeeded } =
      getClientSettings();
    // Only when needed quiets sounds and system notifications for finished turns; toasts are their own setting.
    const mode =
      kind === "completion" &&
      !resolveThreadAlertKinds(notificationsOnlyWhenNeeded).notifyOnCompletion
        ? "off"
        : notificationMode;
    const title =
      kind === "completion"
        ? m(msg("Thread completed"))
        : status === "approval"
          ? m(msg("Approval needed"))
          : status === "secret"
            ? m(msg("Secret needed"))
            : status === "limited"
              ? m(msg("Usage limit reached"))
              : status === "failed"
                ? m(msg("Thread failed"))
                : status === "request"
                  ? m(msg("Guest request"))
                  : m(msg("Input needed"));
    if (hasNotificationSound(mode)) {
      void playNotificationSound(kind, () =>
        hasNotificationSound(getClientSettings().notificationMode),
      );
    }
    const threadRef = { environmentId, threadId: thread.id };
    // A thread watched in its own focused window needs no toast or OS notification.
    if (isThreadPopoutFocused(threadRef)) return;
    const openThread = () =>
      void router.navigate({
        to: "/$environmentId/$threadId",
        params: resolveThreadOpenRoute(threadRef, thread, false),
      });
    if (
      status === "approval" &&
      resolvePendingApprovalTarget(environmentId, state) !== null &&
      document.visibilityState === "visible" &&
      document.hasFocus() &&
      (!isOnScreen(environmentId, thread) || isThreadPoppedOut(threadRef))
    ) {
      // Pending approvals use the persistent ApprovalNotification stack (never auto-dismissed).
      syncApprovalNotifications();
      return;
    }
    if (
      inAppNotificationsEnabled &&
      document.visibilityState === "visible" &&
      document.hasFocus() &&
      // The main window has only a placeholder for a popped-out thread.
      (!isOnScreen(environmentId, thread) || isThreadPoppedOut(threadRef))
    ) {
      const toastKey = threadKey({ environmentId, threadId: thread.id });
      if (notificationQueueController.getSnapshot().hasActiveUrgent) {
        enqueueStandardNonUrgent({
          key: toastKey,
          environmentId,
          threadId: thread.id,
          title,
          body: thread.title,
        });
        return;
      }
      const toastId: ToastId = toastManager.add({
        onRemove: (): void => forgetToast(toastKey, toastId),
        type: kind === "completion" ? "success" : status === "failed" ? "error" : "warning",
        title,
        description: thread.title,
        data: {
          hideCopyButton: true,
          leadingIcon:
            kind === "completion" ? (
              <CircleCheckIcon aria-hidden className="size-4 text-success-foreground" />
            ) : status === "approval" ? (
              <ShieldQuestionIcon aria-hidden className="size-4 text-warning-foreground" />
            ) : status === "secret" ? (
              <KeyRoundIcon aria-hidden className="size-4 text-warning-foreground" />
            ) : status === "limited" ? (
              <CircleAlertIcon aria-hidden className="size-4 text-warning-foreground" />
            ) : status === "failed" ? (
              <CircleAlertIcon aria-hidden className="size-4 text-destructive-foreground" />
            ) : (
              <MessageCircleQuestionIcon aria-hidden className="size-4 text-info-foreground" />
            ),
        },
        actionProps: {
          children: m(msg("Open thread")),
          onClick: () => {
            toastManager.close(toastId);
            if (revealThreadPopout(threadRef)) return;
            openThread();
          },
        },
      });
      openToasts.set(toastKey, [
        ...(openToasts.get(toastKey) ?? []),
        {
          toastId,
          environmentId,
          threadId: thread.id,
          title,
          body: thread.title,
          shownAtMs: Date.now(),
        },
      ]);
      return;
    }
    if (
      !hasDesktopNotifications(mode) ||
      (document.visibilityState === "visible" && document.hasFocus())
    )
      return;
    const input = {
      tag: threadNotificationTag(environmentId, thread.id),
      environmentId,
      threadId: thread.id,
      sideChatParentId: thread.lineage.sideChat ? thread.lineage.parentThreadId : null,
      title,
      body: thread.title,
      visitedAtMs: thread.lastVisitedAt ? visitedAtMs(thread) : null,
      completion: kind === "completion",
    };
    if (!nativeNotifications) return presentBrowserNotification(input);
    const native = { ...input, id: randomUUID(), body: input.body.slice(0, 1024) };
    trackNotification(native, nativeHandle(native.id));
    void nativeNotifications
      .show(native)
      .then((accepted) => {
        if (!accepted) fallback(native);
      })
      .catch(() => fallback(native));
  };

  function reconcileNativeNotifications(environmentId: EnvironmentId, entry: WatchedEnvironment) {
    for (const [tag, item] of pending) {
      if (!item.notification.nativeId || item.environmentId !== environmentId) continue;
      const raw =
        entry.previous.get(item.threadId)?.raw ?? entry.restingSideChats.get(item.threadId);
      if (
        raw &&
        !raw.archivedAt &&
        inSidebarScope(environmentId, raw) &&
        (raw.lastVisitedAt?.epochMilliseconds ?? -Infinity) <= item.visitedAtMs
      )
        continue;
      item.notification.close();
      forgetNotification(tag, item.notification);
    }
  }

  const observeThreads = (
    environmentId: EnvironmentId,
    entry: WatchedEnvironment,
    threads: ReadonlyArray<OrchestrationV2ThreadShell>,
  ) => {
    const previous = entry.previous;
    const next = new Map<ThreadId, NotificationState>();
    // A parent here also hears of what its tasks on linked environments ask.
    const subagentRequests = registry.get(
      environmentThreadShells.pendingSubagentRequestsAtom(environmentId),
    );
    const delegatedUnderParent = registry.get(environmentThreadShells.delegatedUnderParentAtom);
    const changed: Array<[ThreadNotificationObservation | undefined, NotificationState]> = [];
    let restingCount = 0;
    for (const rawThread of threads) {
      const sideChat = rawThread.lineage.sideChat === true;
      const underParent =
        !sideChat &&
        isShownUnderParent(
          { environmentId, threadId: rawThread.id },
          rawThread.lineage,
          delegatedUnderParent,
        );
      // A captain on another machine does not hear of turns it did not start, such as a schedule's.
      if (underParent && rawThread.delegatedFrom?.claimId === undefined) continue;
      const prior = previous.get(rawThread.id);
      let newResult = false;
      if (sideChat && prior === undefined) {
        const resting = entry.restingSideChats.get(rawThread.id);
        newResult = resting !== undefined && hasNewerResult(resting, rawThread);
        if (!newResult && isAtRest(rawThread)) {
          entry.restingSideChats.set(rawThread.id, rawThread);
          restingCount += 1;
          continue;
        }
        entry.restingSideChats.delete(rawThread.id);
      }
      const subagentRequest = subagentRequests.get(rawThread.id) ?? null;
      if (
        !entry.reconnecting &&
        prior?.raw === rawThread &&
        prior.underParent === underParent &&
        prior.subagentRequest === subagentRequest
      ) {
        next.set(rawThread.id, prior);
        continue;
      }
      const thread = presentThreadShell(environmentId, rawThread, subagentRequest);
      // A waiting guest must not hide a side chat's result, or answering them announces it again.
      let status = resolveThreadListStatus(
        sideChat ? { ...thread, pendingGuestMessageCount: 0 } : thread,
      );
      if (status === "ready" && thread.latestRun?.status === "failed") status = "failed";
      // Requests of a side chat, and of a captain's thread, notify through its parent.
      const needsAttention =
        status === "failed" ||
        status === "limited" ||
        (!sideChat &&
          !underParent &&
          (status === "secret" ||
            status === "action" ||
            status === "request" ||
            status === "approval"));
      const backgroundRequest = needsAttention ? resolveBackgroundThreadRequest(thread) : null;
      const requestId =
        backgroundRequest?.requestId ??
        (status === "secret" ? resolveLatestLocalChildSecretRequestId(thread.id, threads) : null);
      // Queued messages become the latest run while a request stays pending, so a request
      // with an id is keyed by that id alone and announces once.
      const attention = !needsAttention
        ? null
        : requestId !== null
          ? `${status}:${requestId}`
          : `${thread.latestRun?.runId ?? ""}:${status}`;
      const completed = status === "ready" && thread.latestRun?.status === "completed";
      const settled =
        completed && (hasUnseenPermissionDenial(thread) || !monitorHoldsWakeCompletion(rawThread));
      const parsedCompletedAt = Date.parse(thread.latestRun?.completedAt ?? "");
      const completedAt = Number.isFinite(parsedCompletedAt) ? parsedCompletedAt : null;
      const state = {
        raw: rawThread,
        underParent,
        subagentRequest,
        thread,
        status,
        attention,
        requestId,
        settled,
        completedAt: settled ? completedAt : null,
        backgroundWake: rawThread.latestRunBackgroundWake === true,
      };
      next.set(thread.id, state);
      changed.push([newResult ? NOTHING_ANNOUNCED : prior, state]);
      closeVisitedPending(environmentId, thread);
    }
    if (entry.restingSideChats.size > restingCount) {
      const listed = new Set(threads.map((thread) => thread.id));
      for (const threadId of entry.restingSideChats.keys()) {
        if (!listed.has(threadId)) entry.restingSideChats.delete(threadId);
      }
    }
    entry.reconnecting = false;
    entry.previous = next;
    if (nativeNotifications) reconcileNativeNotifications(environmentId, entry);
    entry.gate.retain(new Set(next.keys()));
    syncApprovalNotifications();
    const now = Date.now();
    for (const [prior, state] of changed) {
      entry.gate.observe(state.thread.id, prior, state, {
        archived: state.thread.archivedAt !== null,
        quiet:
          state.raw.latestRunStopRequested === true ||
          state.raw.latestRunQuiet === true ||
          !inSidebarScope(environmentId, state.thread),
        snoozed: isSnoozedForNotification(state.thread, state.completedAt, now),
      });
    }
  };

  const watchEnvironment = (environmentId: EnvironmentId): WatchedEnvironment => {
    const entry: WatchedEnvironment = {
      previous: new Map(),
      restingSideChats: new Map(),
      reconnecting: false,
      unsubscribe: () => {},
      gate: createThreadNotificationGate<ThreadId>((threadId, gateKind) => {
        const state = entry.previous.get(threadId);
        if (!state) return;
        // A run that ended on blocked tool calls alerts like a finished one, but asks for the user.
        const kind = hasUnseenPermissionDenial(state.thread) ? "input" : gateKind;
        void getMessages().then((m) => {
          if (watched.get(environmentId) !== entry) return;
          const current = entry.previous.get(threadId);
          if (current && visitedAtMs(current.thread) <= visitedAtMs(state.thread)) {
            present(environmentId, state, kind, m);
          }
        });
      }),
    };
    let threads: ReadonlyArray<OrchestrationV2ThreadShell> | null = null;
    const unsubscribeShell = registry.subscribe(
      environmentShell.stateValueAtom(environmentId),
      (shell) => {
        const nextThreads =
          shell.status === "live" && Option.isSome(shell.snapshot)
            ? shell.snapshot.value.threads
            : null;
        if (nextThreads !== null) {
          // Cursor and project events keep the thread snapshot. Requests and delegated
          // visibility are subscribed separately, so changes there still get observed.
          if (threads === nextThreads) return;
          threads = nextThreads;
          observeThreads(environmentId, entry, threads);
          return;
        }
        // Clear the comparison on disconnect so a reconnect observes even the same rows.
        threads = null;
        entry.reconnecting = true;
        entry.gate.pause();
      },
      { immediate: true },
    );
    const reobserve = () => {
      if (threads !== null) observeThreads(environmentId, entry, threads);
    };
    const unsubscribeRequests = registry.subscribe(
      environmentThreadShells.pendingSubagentRequestsAtom(environmentId),
      reobserve,
    );
    const unsubscribeDelegated = registry.subscribe(
      environmentThreadShells.delegatedUnderParentAtom,
      reobserve,
    );
    const seenForkCacheMissIds = new Set<string>();
    const unsubscribeForkCacheMiss = registry.subscribe(
      serverEnvironment.forkCacheMiss({ environmentId, input: {} }),
      (result) => {
        const payload = AsyncResult.getOrElse(result, () => null);
        if (payload === null || seenForkCacheMissIds.has(payload.recordId)) return;
        seenForkCacheMissIds.add(payload.recordId);
        if (seenForkCacheMissIds.size > 256) {
          const oldest = seenForkCacheMissIds.values().next().value;
          if (oldest !== undefined) seenForkCacheMissIds.delete(oldest);
        }
        if (!getClientSettings().inAppNotificationsEnabled) return;
        const toastId = toastManager.add({
          type: payload.severity,
          title: payload.title,
          description: payload.message,
          actionProps: {
            children: messagesResolver(msg("Open fork")),
            onClick: () => {
              toastManager.close(toastId);
              openThread(environmentId, payload.forkThreadId);
            },
          },
        });
      },
    );
    const seenUserMessageIds = new Set<string>();
    const unsubscribeUserMessages = registry.subscribe(
      serverEnvironment.userMessages({ environmentId, input: {} }),
      (result) => {
        const records = AsyncResult.getOrElse(result, () => null);
        if (records === null || records.length === 0) return;
        for (const record of records) {
          if (seenUserMessageIds.has(record.messageId)) continue;
          seenUserMessageIds.add(record.messageId);
          if (seenUserMessageIds.size > 512) {
            const oldest = seenUserMessageIds.values().next().value;
            if (oldest !== undefined) seenUserMessageIds.delete(oldest);
          }
          if (!record.urgent && !getClientSettings().inAppNotificationsEnabled) continue;
          if (record.urgent && hasNotificationSound(getClientSettings().notificationMode)) {
            void playNotificationSound("input", () =>
              hasNotificationSound(getClientSettings().notificationMode),
            );
          }
          notificationQueueController.enqueueUserMessage({
            environmentId,
            record,
            resolveMessage: messagesResolver,
            onOpenThread: () => openThread(environmentId, record.threadId),
            ...(record.urgent
              ? {
                  onDismiss: () => {
                    serverEnvironment.dismissUrgentMessage(registry, {
                      environmentId,
                      messageId: record.messageId,
                    });
                  },
                }
              : {}),
          });
        }
      },
      { immediate: true },
    );
    entry.unsubscribe = () => {
      unsubscribeShell();
      unsubscribeRequests();
      unsubscribeDelegated();
      unsubscribeForkCacheMiss();
      unsubscribeUserMessages();
      entry.gate.clear();
    };
    return entry;
  };

  const syncEnvironments = () => {
    const { inAppNotificationsEnabled } = getClientSettings();
    if (!inAppNotificationsEnabled) closeToasts(() => true);
    // Keep watching connected environments even when desktop/completion alerts are off so
    // urgent user messages and persistent pending-approval notifications still surface in-app.
    const environmentIds = registry.get(environmentSummaries.environmentIdsAtom);
    const activeIds = new Set(environmentIds);
    for (const [environmentId, entry] of watched) {
      if (activeIds.has(environmentId)) continue;
      entry.unsubscribe();
      watched.delete(environmentId);
    }
    for (const environmentId of environmentIds) {
      if (!watched.has(environmentId)) watched.set(environmentId, watchEnvironment(environmentId));
    }
    syncApprovalNotifications();
  };

  const pruneRemovedEnvironments = () => {
    const activeIds = new Set(registry.get(environmentSummaries.environmentIdsAtom));
    closeMatchingNotifications((key) => {
      const { environmentId } = parseThreadKey(key);
      if (activeIds.has(environmentId)) return false;
      return (
        !nativeNotifications ||
        watched.has(environmentId) ||
        registry.get(environmentUnreachableAtom(environmentId))
      );
    });
    const queueSnapshot = notificationQueueController.getSnapshot();
    for (const item of queueSnapshot.activeUrgent) {
      if (!activeIds.has(item.environmentId)) {
        notificationQueueController.dismissUrgent(item.id);
      }
    }
    for (const item of [...queueSnapshot.visibleNonUrgent, ...queueSnapshot.queuedNonUrgent]) {
      if (item.environmentId !== undefined && !activeIds.has(item.environmentId)) {
        notificationQueueController.dismissNonUrgent(item.id);
      }
    }
  };

  // Listeners that only exist for some notification modes, rebuilt when the mode changes.
  let appliedMode: ClientSettings["notificationMode"] | null = null;
  let stopModeListeners = () => {};
  const applyMode = () => {
    const nextMode = getClientSettings().notificationMode;
    if (nextMode === appliedMode) return;
    stopModeListeners();
    if (appliedMode !== null || !hasDesktopNotifications(nextMode)) clearPending();
    else setNotificationBadge(badged.size);
    appliedMode = nextMode;
    const stops: Array<() => void> = [];
    if (hasDesktopNotifications(nextMode)) {
      const unsubscribeBadgeClear = window.desktopBridge?.onNotificationBadgeClear(clearOnFocus);
      window.addEventListener("focus", clearOnFocus);
      stops.push(() => {
        unsubscribeBadgeClear?.();
        window.removeEventListener("focus", clearOnFocus);
        clearPending();
      });
    }
    if (hasNotificationSound(nextMode)) {
      // Electron's default autoplay policy needs no gesture, unlike browsers.
      if (window.desktopBridge) unlockNotificationAudio();
      document.addEventListener("pointerdown", unlockNotificationAudio);
      document.addEventListener("keydown", unlockNotificationAudio);
      stops.push(() => {
        document.removeEventListener("pointerdown", unlockNotificationAudio);
        document.removeEventListener("keydown", unlockNotificationAudio);
      });
    }
    stopModeListeners = () => {
      for (const stop of stops) stop();
    };
  };

  const syncSidebarScope = () => {
    const { sidebarExcludedEnvironmentIds, sidebarProjectScopeKeys } = useUiStateStore.getState();
    excludedEnvironmentIds = new Set(sidebarExcludedEnvironmentIds);
    const settings = selectProjectGroupingSettings(getClientSettings());
    const groups = buildSidebarProjectSnapshots(
      {
        projects: registry.get(environmentProjects.projectsAtom),
        settings,
        excludedEnvironmentIds,
        groupScratchProjects: true,
        primaryEnvironmentId: registry.get(primaryEnvironmentIdAtom),
        resolveEnvironmentLabel: () => null,
      },
      mSource,
    );
    const scope = resolveSidebarProjectScope({
      groups,
      keys: sidebarProjectScopeKeys,
      settings,
    });
    scopedProjectKeys = scope.scopedProjectKeys;
    closeHiddenPending();
  };
  const unsubscribeSidebarScope = useUiStateStore.subscribe((state, previous) => {
    if (
      state.sidebarProjectScopeKeys !== previous.sidebarProjectScopeKeys ||
      state.sidebarExcludedEnvironmentIds !== previous.sidebarExcludedEnvironmentIds
    ) {
      syncSidebarScope();
    }
  });
  const unsubscribeProjects = [
    registry.subscribe(environmentProjects.projectsAtom, syncSidebarScope),
    registry.subscribe(primaryEnvironmentIdAtom, syncSidebarScope),
  ];
  const onSettings = () => {
    // A failed read leaves the default mode off. Only saved settings can withdraw retained toasts.
    if (nativeNotifications && !isClientSettingsHydrated()) return;
    syncSidebarScope();
    applyMode();
    if (nativeNotifications && pending.size > 0) pruneRemovedEnvironments();
    syncEnvironments();
  };
  const unsubscribeSettings = subscribeClientSettings(onSettings);
  const unsubscribeHydration = nativeNotifications && subscribeClientSettingsHydration(onSettings);
  const unsubscribeEnvironmentIds = registry.subscribe(
    environmentSummaries.environmentIdsAtom,
    () => {
      pruneRemovedEnvironments();
      syncEnvironments();
    },
  );
  const unsubscribeHidden = [
    registry.subscribe(environmentThreadShells.hiddenThreadKeysAtom, closeHiddenPending),
    registry.subscribe(environmentThreadShells.anyEnvironmentHidingAtom, closeHiddenPending),
    registry.subscribe(environmentThreadShells.threadRefsAtom, closeHiddenPending),
  ];
  const unsubscribeRoute = router.subscribe("onResolved", closeOpenedThreadNotifications);
  const unsubscribePanel = useRightPanelStore.subscribe((state, previous) => {
    if (state.byThreadKey === previous.byThreadKey) return;
    if (activePanelThreadId() !== activePanelThreadId(previous.byThreadKey)) {
      closePanelThreadNotifications();
    }
  });
  onSettings();

  void nativeNotifications?.setReady(true).catch(() => undefined);
  return () => {
    disposed = true;
    unsubscribeHydration?.();
    stopNativeEvents?.();
    void nativeNotifications?.setReady(false).catch(() => undefined);
    unsubscribeSettings();
    unsubscribeSidebarScope();
    for (const unsubscribe of unsubscribeProjects) unsubscribe();
    unsubscribeEnvironmentIds();
    for (const unsubscribe of unsubscribeHidden) unsubscribe();
    unsubscribeRoute();
    unsubscribePanel();
    for (const entry of watched.values()) entry.unsubscribe();
    watched.clear();
    stopModeListeners();
    unsubscribeUrgentQueue();
    closeToasts(() => true);
    notificationQueueController.clear();
    stopUrgentPortal();
    approvalNotificationStore.clear();
    stopApprovalPortal();
  };
}
