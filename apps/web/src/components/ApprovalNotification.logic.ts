import type { EnvironmentId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";

export const PROJECT_CHANGE_APPROVAL_REQUEST_PREFIX = "project-change:";

export function isProjectChangeApprovalRequestId(requestId: string): boolean {
  return requestId.startsWith(PROJECT_CHANGE_APPROVAL_REQUEST_PREFIX);
}

export function approvalNotificationId(input: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly requestId: RuntimeRequestId;
}): string {
  return `${input.environmentId}:${input.threadId}:${input.requestId}`;
}

export interface PendingApprovalNotification {
  readonly id: string;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly requestId: RuntimeRequestId;
  readonly threadTitle: string;
  readonly title: string;
  readonly description: string;
  readonly detail?: string | undefined;
  readonly reason?: string | undefined;
  readonly isProjectChange: boolean;
  readonly allowLabel: string;
  readonly disallowLabel: string;
  readonly onAllow: () => void | Promise<unknown>;
  readonly onDisallow: () => void | Promise<unknown>;
  readonly onOpenThread: () => void;
  readonly onDismiss?: (() => void) | undefined;
}

export interface ApprovalNotificationStore {
  readonly getSnapshot: () => ReadonlyArray<PendingApprovalNotification>;
  readonly subscribe: (listener: () => void) => () => void;
  readonly upsert: (notification: PendingApprovalNotification) => void;
  readonly dismiss: (id: string) => void;
  readonly dismissForThread: (environmentId: EnvironmentId, threadId: ThreadId) => void;
  readonly reopen: (id: string) => void;
  readonly reconcilePending: (activeIds: ReadonlySet<string>) => void;
  readonly clear: () => void;
}

function sameNotificationFields(
  left: PendingApprovalNotification,
  right: PendingApprovalNotification,
): boolean {
  return (
    left.id === right.id &&
    left.environmentId === right.environmentId &&
    left.threadId === right.threadId &&
    left.requestId === right.requestId &&
    left.threadTitle === right.threadTitle &&
    left.title === right.title &&
    left.description === right.description &&
    left.detail === right.detail &&
    left.reason === right.reason &&
    left.isProjectChange === right.isProjectChange &&
    left.allowLabel === right.allowLabel &&
    left.disallowLabel === right.disallowLabel
  );
}

/**
 * Persistent in-app store for pending user approvals. Entries never auto-dismiss; they stay
 * visible until explicitly allowed, disallowed, clicked to navigate, dismissed, or resolved.
 */
export function createApprovalNotificationStore(): ApprovalNotificationStore {
  const entries = new Map<string, PendingApprovalNotification>();
  const dismissedIds = new Set<string>();
  const listeners = new Set<() => void>();
  let snapshot: ReadonlyArray<PendingApprovalNotification> = [];

  const publish = () => {
    snapshot = Array.from(entries.values());
    for (const listener of listeners) listener();
  };

  return {
    getSnapshot: () => snapshot,
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    upsert: (notification) => {
      if (dismissedIds.has(notification.id)) return;
      const existing = entries.get(notification.id);
      if (existing !== undefined && sameNotificationFields(existing, notification)) {
        // Keep latest callbacks without forcing a React re-render if visible fields did not change.
        entries.set(notification.id, notification);
        return;
      }
      entries.set(notification.id, notification);
      publish();
    },
    dismiss: (id) => {
      dismissedIds.add(id);
      if (!entries.delete(id)) return;
      publish();
    },
    dismissForThread: (environmentId, threadId) => {
      let changed = false;
      for (const [id, entry] of entries) {
        if (entry.environmentId !== environmentId || entry.threadId !== threadId) continue;
        dismissedIds.add(id);
        entries.delete(id);
        changed = true;
      }
      if (changed) publish();
    },
    reopen: (id) => {
      dismissedIds.delete(id);
    },
    reconcilePending: (activeIds) => {
      let changed = false;
      for (const id of entries.keys()) {
        if (activeIds.has(id)) continue;
        entries.delete(id);
        changed = true;
      }
      for (const id of dismissedIds) {
        if (!activeIds.has(id)) dismissedIds.delete(id);
      }
      if (changed) publish();
    },
    clear: () => {
      const hadEntries = entries.size > 0;
      entries.clear();
      dismissedIds.clear();
      if (hadEntries) publish();
    },
  };
}

export const approvalNotificationStore: ApprovalNotificationStore =
  createApprovalNotificationStore();
