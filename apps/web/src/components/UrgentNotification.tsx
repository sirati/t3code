import { GTProvider, T, useGT } from "gt-react";
import {
  AlertTriangleIcon,
  ChevronDownIcon,
  ChevronUpIcon,
  ExternalLinkIcon,
  InfoIcon,
  MessageSquareWarningIcon,
  XIcon,
} from "lucide-react";
import { useEffect, useState, useSyncExternalStore } from "react";
import { createRoot, type Root } from "react-dom/client";

import { cn } from "~/lib/utils";
import {
  notificationQueueController,
  type NotificationQueueController,
  type QueuedNonUrgentNotification,
  type UrgentNotificationItem,
} from "./UrgentNotification.logic";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";

export interface UrgentNotificationCardProps {
  readonly notification: UrgentNotificationItem;
  readonly urgentCount: number;
  readonly queuedNonUrgentCount: number;
  readonly onDismiss: (id: string) => void;
}

export function UrgentNotificationCard({
  notification,
  urgentCount,
  queuedNonUrgentCount,
  onDismiss,
}: UrgentNotificationCardProps) {
  const [detailsOpen, setDetailsOpen] = useState(false);
  const gt = useGT();
  const summary = notification.executiveSummary;

  return (
    <div
      aria-label={gt`Urgent: ${{ summary }}`}
      className={cn(
        "dropdown-glass pointer-events-auto relative w-full rounded-lg border border-destructive/70 bg-popover/98 px-4 py-3.5 text-sm text-popover-foreground shadow-2xl shadow-black/35 outline-none",
      )}
      data-message-id={notification.messageId}
      data-queued-non-urgent-count={queuedNonUrgentCount}
      data-slot="urgent-notification"
      data-thread-id={notification.threadId}
      role="alertdialog"
    >
      <div className="flex min-w-0 flex-col gap-2.5">
        <div className="flex min-w-0 items-start justify-between gap-2">
          <div className="flex min-w-0 flex-wrap items-center gap-1.5">
            <Badge data-slot="urgent-notification-badge" size="sm" variant="destructive">
              <AlertTriangleIcon aria-hidden className="size-3" />
              <T>Urgent</T>
            </Badge>
            {urgentCount > 1 ? (
              <Badge data-slot="urgent-notification-count" size="sm" variant="error">
                {gt`${{ urgentCount }} urgent`}
              </Badge>
            ) : null}
            {notification.threadTitle ? (
              <span
                className="min-w-0 truncate text-xs text-muted-foreground"
                data-slot="urgent-notification-thread-title"
              >
                {notification.threadTitle}
              </span>
            ) : null}
          </div>
        </div>

        <div
          className="min-w-0 wrap-break-word font-semibold text-foreground"
          data-slot="urgent-notification-summary"
        >
          {notification.executiveSummary}
        </div>

        <dl className="flex min-w-0 flex-col gap-1.5 text-xs">
          <div className="min-w-0">
            <dt className="font-medium text-muted-foreground">
              <T>Problem</T>
            </dt>
            <dd
              className="mt-0.5 min-w-0 wrap-break-word text-foreground/95"
              data-slot="urgent-notification-problem"
            >
              {notification.problem}
            </dd>
          </div>
          <div className="min-w-0">
            <dt className="font-medium text-muted-foreground">
              <T>Why</T>
            </dt>
            <dd
              className="mt-0.5 min-w-0 wrap-break-word text-foreground/95"
              data-slot="urgent-notification-why"
            >
              {notification.why}
            </dd>
          </div>
          <div className="min-w-0">
            <dt className="font-medium text-muted-foreground">
              <T>Suggested solution</T>
            </dt>
            <dd
              className="mt-0.5 min-w-0 wrap-break-word text-foreground/95"
              data-slot="urgent-notification-solution"
            >
              {notification.suggestedSolution}
            </dd>
          </div>
        </dl>

        {notification.details.trim().length > 0 ? (
          <div className="min-w-0 border-t border-border/50 pt-2">
            <button
              aria-expanded={detailsOpen}
              className="inline-flex cursor-pointer items-center gap-1 rounded-md py-0.5 text-left text-xs font-medium text-muted-foreground transition-colors hover:text-foreground"
              data-slot="urgent-notification-details-toggle"
              onClick={() => setDetailsOpen((open) => !open)}
              type="button"
            >
              {detailsOpen ? (
                <ChevronUpIcon aria-hidden className="size-3.5 shrink-0" />
              ) : (
                <ChevronDownIcon aria-hidden className="size-3.5 shrink-0" />
              )}
              {detailsOpen ? gt`Hide details` : gt`Show details`}
            </button>
            {detailsOpen ? (
              <div
                className="mt-1.5 max-h-40 overflow-y-auto overscroll-contain rounded-md border border-border/50 bg-background/60 p-2 text-xs whitespace-pre-wrap wrap-break-word text-foreground/90 select-text"
                data-slot="urgent-notification-details"
              >
                {notification.details}
              </div>
            ) : null}
          </div>
        ) : null}

        <div className="flex w-full flex-wrap items-center justify-end gap-1.5 pt-0.5">
          {notification.onOpenThread !== undefined ? (
            <Button
              data-slot="urgent-notification-open-thread"
              onClick={() => notification.onOpenThread?.()}
              size="xs"
              type="button"
              variant="outline"
            >
              <ExternalLinkIcon aria-hidden className="size-3" />
              <T>Open thread</T>
            </Button>
          ) : null}
          <Button
            data-slot="urgent-notification-dismiss"
            onClick={() => onDismiss(notification.id)}
            size="xs"
            type="button"
            variant="destructive"
          >
            <T>Dismiss</T>
          </Button>
        </div>
      </div>
    </div>
  );
}

export interface NonUrgentNotificationCardProps {
  readonly notification: QueuedNonUrgentNotification;
  readonly onDismiss: (id: string) => void;
}

export function NonUrgentNotificationCard({
  notification,
  onDismiss,
}: NonUrgentNotificationCardProps) {
  const [detailsOpen, setDetailsOpen] = useState(false);
  const gt = useGT();

  const badgeVariant =
    notification.kind === "requesting_feedback"
      ? "warning"
      : notification.kind === "status_update"
        ? "info"
        : "secondary";
  const badgeLabel =
    notification.kind === "requesting_feedback"
      ? gt`Feedback requested`
      : notification.kind === "status_update"
        ? gt`Status update`
        : notification.title;

  return (
    <div
      aria-label={`${notification.title}${notification.executiveSummary ? `: ${notification.executiveSummary}` : ""}`}
      className={cn(
        "dropdown-glass pointer-events-auto relative w-full rounded-lg border border-border/60 bg-popover/95 px-3.5 py-3 text-sm text-popover-foreground shadow-xl shadow-black/25 outline-none",
      )}
      data-kind={notification.kind}
      data-notification-id={notification.id}
      data-slot="non-urgent-notification"
      role="status"
    >
      <div className="absolute -top-1.5 -right-1.5 z-20">
        <button
          aria-label={gt`Dismiss notification`}
          className={cn(
            "inline-flex size-6 shrink-0 cursor-pointer items-center justify-center rounded-full border border-border/60 bg-popover/92 text-muted-foreground shadow-sm outline-none backdrop-blur-sm",
            "transition-[color,background-color,box-shadow] hover:bg-popover hover:text-foreground",
            "focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring focus-visible:ring-offset-1 focus-visible:ring-offset-background",
          )}
          data-slot="non-urgent-notification-close"
          onClick={() => onDismiss(notification.id)}
          type="button"
        >
          <XIcon className="size-3" strokeWidth={2.25} />
        </button>
      </div>

      <div className="flex min-w-0 flex-col gap-1.5 pr-4">
        <div className="flex min-w-0 flex-wrap items-center gap-1.5">
          <Badge size="sm" variant={badgeVariant}>
            {notification.kind === "requesting_feedback" ? (
              <MessageSquareWarningIcon aria-hidden className="size-3" />
            ) : (
              <InfoIcon aria-hidden className="size-3" />
            )}
            {badgeLabel}
          </Badge>
          {notification.threadTitle ? (
            <span className="min-w-0 truncate text-xs text-muted-foreground">
              {notification.threadTitle}
            </span>
          ) : null}
        </div>

        {notification.executiveSummary ? (
          <div
            className="min-w-0 wrap-break-word font-medium text-foreground"
            data-slot="non-urgent-notification-summary"
          >
            {notification.executiveSummary}
          </div>
        ) : null}

        {notification.mainAchievement ? (
          <div className="min-w-0 wrap-break-word text-xs text-muted-foreground">
            {notification.mainAchievement}
          </div>
        ) : null}

        {notification.body ? (
          <div className="min-w-0 wrap-break-word text-xs text-muted-foreground">
            {notification.body}
          </div>
        ) : null}

        {notification.problem || notification.why || notification.suggestedSolution ? (
          <dl className="flex min-w-0 flex-col gap-1 text-xs">
            {notification.problem ? (
              <div className="min-w-0">
                <dt className="font-medium text-muted-foreground">
                  <T>Problem</T>
                </dt>
                <dd className="min-w-0 wrap-break-word text-foreground/90">
                  {notification.problem}
                </dd>
              </div>
            ) : null}
            {notification.why ? (
              <div className="min-w-0">
                <dt className="font-medium text-muted-foreground">
                  <T>Why</T>
                </dt>
                <dd className="min-w-0 wrap-break-word text-foreground/90">{notification.why}</dd>
              </div>
            ) : null}
            {notification.suggestedSolution ? (
              <div className="min-w-0">
                <dt className="font-medium text-muted-foreground">
                  <T>Suggested solution</T>
                </dt>
                <dd className="min-w-0 wrap-break-word text-foreground/90">
                  {notification.suggestedSolution}
                </dd>
              </div>
            ) : null}
          </dl>
        ) : null}

        {notification.details && notification.details.trim().length > 0 ? (
          <div className="min-w-0 pt-0.5">
            <button
              aria-expanded={detailsOpen}
              className="inline-flex cursor-pointer items-center gap-1 rounded-md py-0.5 text-left text-xs font-medium text-muted-foreground transition-colors hover:text-foreground"
              onClick={() => setDetailsOpen((open) => !open)}
              type="button"
            >
              {detailsOpen ? (
                <ChevronUpIcon aria-hidden className="size-3.5 shrink-0" />
              ) : (
                <ChevronDownIcon aria-hidden className="size-3.5 shrink-0" />
              )}
              {detailsOpen ? gt`Hide details` : gt`Show details`}
            </button>
            {detailsOpen ? (
              <div className="mt-1 max-h-36 overflow-y-auto overscroll-contain rounded-md border border-border/50 bg-background/60 p-2 text-xs whitespace-pre-wrap wrap-break-word text-foreground/90 select-text">
                {notification.details}
              </div>
            ) : null}
          </div>
        ) : null}

        {notification.onOpenThread !== undefined ? (
          <div className="flex w-full justify-end pt-1">
            <Button
              onClick={() => {
                onDismiss(notification.id);
                notification.onOpenThread?.();
              }}
              size="xs"
              type="button"
              variant="outline"
            >
              <T>Open thread</T>
            </Button>
          </div>
        ) : null}
      </div>
    </div>
  );
}

export interface UrgentNotificationStackProps {
  readonly controller?: NotificationQueueController | undefined;
}

export function UrgentNotificationStack({
  controller = notificationQueueController,
}: UrgentNotificationStackProps) {
  const snapshot = useSyncExternalStore(
    controller.subscribe,
    controller.getSnapshot,
    controller.getSnapshot,
  );
  const gt = useGT();

  if (snapshot.frontUrgent !== null) {
    const stackedBehindCount = Math.min(2, snapshot.activeUrgent.length - 1);
    return (
      <div
        aria-label={gt`Urgent notifications`}
        aria-live="assertive"
        className="pointer-events-none fixed top-4 right-4 z-120 flex w-[calc(100%-2rem)] max-w-104 flex-col sm:top-6 sm:right-8"
        data-queued-non-urgent-count={snapshot.queuedNonUrgent.length}
        data-slot="urgent-notification-viewport"
        data-urgent-count={snapshot.activeUrgent.length}
      >
        <div className="relative w-full">
          {stackedBehindCount >= 2 ? (
            <div
              aria-hidden
              className="pointer-events-none absolute inset-x-3 -bottom-3 h-full rounded-lg border border-destructive/40 bg-popover/75 shadow-lg"
              data-slot="urgent-notification-stack-layer"
            />
          ) : null}
          {stackedBehindCount >= 1 ? (
            <div
              aria-hidden
              className="pointer-events-none absolute inset-x-1.5 -bottom-1.5 h-full rounded-lg border border-destructive/55 bg-popover/90 shadow-lg"
              data-slot="urgent-notification-stack-layer"
            />
          ) : null}
          <UrgentNotificationCard
            key={snapshot.frontUrgent.id}
            notification={snapshot.frontUrgent}
            onDismiss={controller.dismissUrgent}
            queuedNonUrgentCount={snapshot.queuedNonUrgent.length}
            urgentCount={snapshot.activeUrgent.length}
          />
        </div>
      </div>
    );
  }

  if (snapshot.visibleNonUrgent.length === 0) return null;

  return (
    <div
      aria-label={gt`User message notifications`}
      aria-live="polite"
      className="pointer-events-none fixed top-4 right-4 z-100 flex w-[calc(100%-2rem)] max-w-96 flex-col gap-2.5 sm:top-6 sm:right-8"
      data-slot="non-urgent-notification-viewport"
    >
      {snapshot.visibleNonUrgent.map((notification) => (
        <NonUrgentNotificationCard
          key={notification.id}
          notification={notification}
          onDismiss={controller.dismissNonUrgent}
        />
      ))}
    </div>
  );
}

let hostedInReactTreeCount = 0;

/**
 * Optional React-tree host for persistent urgent notifications and queued non-urgent alerts.
 * When mounted inside the app root, the imperative portal yields to this host.
 */
export function UrgentNotificationHost({
  controller = notificationQueueController,
}: UrgentNotificationStackProps) {
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- tracks mounted React-tree hosts so the imperative document.body portal yields while mounted
  useEffect(() => {
    hostedInReactTreeCount += 1;
    return () => {
      hostedInReactTreeCount = Math.max(0, hostedInReactTreeCount - 1);
    };
  }, []);

  return <UrgentNotificationStack controller={controller} />;
}

/**
 * Lazily mounts the urgent + queued notification stack onto document.body whenever at least
 * one urgent or visible non-urgent notification exists and no React-tree host is mounted.
 */
export function startUrgentNotificationPortal(
  controller: NotificationQueueController = notificationQueueController,
): () => void {
  if (typeof document === "undefined") return () => {};
  let container: HTMLDivElement | null = null;
  let root: Root | null = null;

  const unmount = () => {
    if (root !== null) {
      root.unmount();
      root = null;
    }
    if (container !== null) {
      container.remove();
      container = null;
    }
  };

  const sync = () => {
    const snapshot = controller.getSnapshot();
    const hasVisible = snapshot.frontUrgent !== null || snapshot.visibleNonUrgent.length > 0;
    if (!hasVisible || hostedInReactTreeCount > 0) {
      unmount();
      return;
    }
    if (root !== null) return;
    container = document.createElement("div");
    container.dataset.slot = "urgent-notification-portal";
    document.body.appendChild(container);
    root = createRoot(container);
    root.render(
      <GTProvider>
        <UrgentNotificationStack controller={controller} />
      </GTProvider>,
    );
  };

  const unsubscribe = controller.subscribe(sync);
  sync();

  return () => {
    unsubscribe();
    unmount();
  };
}
