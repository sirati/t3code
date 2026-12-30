import { GTProvider, useGT } from "gt-react";
import { ShieldQuestionIcon, XIcon } from "lucide-react";
import { type KeyboardEvent, type MouseEvent, useEffect, useSyncExternalStore } from "react";
import { createRoot, type Root } from "react-dom/client";

import { cn } from "~/lib/utils";
import {
  approvalNotificationStore,
  type ApprovalNotificationStore,
  type PendingApprovalNotification,
} from "./ApprovalNotification.logic";
import { Button } from "./ui/button";

export interface ApprovalNotificationCardProps {
  readonly notification: PendingApprovalNotification;
  readonly onDismiss: (id: string) => void;
}

export function ApprovalNotificationCard({
  notification,
  onDismiss,
}: ApprovalNotificationCardProps) {
  const gt = useGT();
  const handleOpenThread = () => {
    onDismiss(notification.id);
    notification.onOpenThread();
  };

  const handleCardKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.target !== event.currentTarget) return;
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      handleOpenThread();
    }
  };

  const handleAllow = (event: MouseEvent<HTMLButtonElement>) => {
    event.stopPropagation();
    onDismiss(notification.id);
    void notification.onAllow();
  };

  const handleDisallow = (event: MouseEvent<HTMLButtonElement>) => {
    event.stopPropagation();
    onDismiss(notification.id);
    void notification.onDisallow();
  };

  const handleClose = (event: MouseEvent<HTMLButtonElement>) => {
    event.stopPropagation();
    onDismiss(notification.id);
    notification.onDismiss?.();
  };

  return (
    <div
      aria-label={`${notification.title}: ${notification.description}`}
      className={cn(
        "dropdown-glass pointer-events-auto relative w-full cursor-pointer select-none rounded-lg border border-border/60 bg-popover/95 px-3.5 py-3 text-sm text-popover-foreground shadow-xl shadow-black/25 outline-none",
        "transition-colors hover:border-border hover:bg-popover",
        "focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring focus-visible:ring-offset-1 focus-visible:ring-offset-background",
      )}
      data-project-change={notification.isProjectChange ? "true" : "false"}
      data-request-id={notification.requestId}
      data-slot="approval-notification"
      onClick={handleOpenThread}
      onKeyDown={handleCardKeyDown}
      role="region"
      tabIndex={0}
    >
      <div className="absolute -top-1.5 -right-1.5 z-20">
        <button
          aria-label={gt`Dismiss notification`}
          className={cn(
            "inline-flex size-6 shrink-0 cursor-pointer items-center justify-center rounded-full border border-border/60 bg-popover/92 text-muted-foreground shadow-sm outline-none backdrop-blur-sm",
            "transition-[color,background-color,box-shadow] hover:bg-popover hover:text-foreground",
            "focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring focus-visible:ring-offset-1 focus-visible:ring-offset-background",
          )}
          data-slot="approval-notification-close"
          onClick={handleClose}
          type="button"
        >
          <XIcon className="size-3" strokeWidth={2.25} />
        </button>
      </div>

      <div className="flex min-w-0 flex-col gap-2">
        <div className="flex min-w-0 items-start gap-2 pr-4">
          <div
            className="flex h-lh w-4 shrink-0 items-center justify-center"
            data-slot="approval-notification-icon"
          >
            <ShieldQuestionIcon aria-hidden className="size-4 text-warning-foreground" />
          </div>
          <div className="flex min-w-0 flex-1 flex-col gap-0.5">
            <div
              className="min-w-0 wrap-break-word font-medium text-foreground"
              data-slot="approval-notification-title"
            >
              {notification.title}
            </div>
            <div
              className="min-w-0 wrap-break-word text-xs text-muted-foreground"
              data-slot="approval-notification-description"
            >
              {notification.description}
            </div>
            {notification.detail && notification.detail !== notification.description ? (
              <div
                className="mt-0.5 min-w-0 wrap-break-word text-xs text-foreground/90"
                data-slot="approval-notification-detail"
              >
                {notification.detail}
              </div>
            ) : null}
            {notification.reason ? (
              <div
                className="mt-0.5 min-w-0 wrap-break-word text-xs text-muted-foreground"
                data-slot="approval-notification-reason"
              >
                {notification.reason}
              </div>
            ) : null}
          </div>
        </div>

        <div className="flex w-full flex-wrap items-center justify-end gap-1.5">
          <Button
            data-slot="approval-notification-disallow"
            onClick={handleDisallow}
            size="xs"
            type="button"
            variant="outline"
          >
            {notification.disallowLabel}
          </Button>
          <Button
            data-slot="approval-notification-allow"
            onClick={handleAllow}
            size="xs"
            type="button"
            variant="default"
          >
            {notification.allowLabel}
          </Button>
        </div>
      </div>
    </div>
  );
}

export interface ApprovalNotificationStackProps {
  readonly store?: ApprovalNotificationStore | undefined;
}

export function ApprovalNotificationStack({
  store = approvalNotificationStore,
}: ApprovalNotificationStackProps) {
  const gt = useGT();
  const notifications = useSyncExternalStore(store.subscribe, store.getSnapshot, store.getSnapshot);
  if (notifications.length === 0) return null;

  return (
    <div
      aria-label={gt`Pending approvals`}
      aria-live="polite"
      className="pointer-events-none fixed right-4 bottom-4 z-100 flex w-[calc(100%-2rem)] max-w-90 flex-col gap-2.5 sm:right-8 sm:bottom-6"
      data-slot="approval-notification-viewport"
    >
      {notifications.map((notification) => (
        <ApprovalNotificationCard
          key={notification.id}
          notification={notification}
          onDismiss={store.dismiss}
        />
      ))}
    </div>
  );
}

let hostedInReactTreeCount = 0;

/**
 * Optional React-tree host for persistent approval notifications. When mounted inside the app
 * root, the imperative portal started by ThreadNotificationCoordinator yields to this host.
 */
export function ApprovalNotificationHost({
  store = approvalNotificationStore,
}: ApprovalNotificationStackProps) {
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- tracks mounted React-tree hosts so the imperative document.body portal yields while mounted
  useEffect(() => {
    hostedInReactTreeCount += 1;
    return () => {
      hostedInReactTreeCount = Math.max(0, hostedInReactTreeCount - 1);
    };
  }, []);

  return <ApprovalNotificationStack store={store} />;
}

/**
 * Lazily mounts the persistent approval notification stack onto document.body whenever at least
 * one pending approval exists and no React-tree host is mounted.
 */
export function startApprovalNotificationPortal(
  store: ApprovalNotificationStore = approvalNotificationStore,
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
    const hasNotifications = store.getSnapshot().length > 0;
    if (!hasNotifications || hostedInReactTreeCount > 0) {
      unmount();
      return;
    }
    if (root !== null) return;
    container = document.createElement("div");
    container.dataset.slot = "approval-notification-portal";
    document.body.appendChild(container);
    root = createRoot(container);
    root.render(
      <GTProvider>
        <ApprovalNotificationStack store={store} />
      </GTProvider>,
    );
  };

  const unsubscribe = store.subscribe(sync);
  sync();

  return () => {
    unsubscribe();
    unmount();
  };
}
