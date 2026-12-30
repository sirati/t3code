import { EnvironmentId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  approvalNotificationId,
  createApprovalNotificationStore,
  isProjectChangeApprovalRequestId,
  type PendingApprovalNotification,
} from "./ApprovalNotification.logic";

const envId = EnvironmentId.make("env-1");
const threadId = ThreadId.make("thread-1");

function makeNotification(
  overrides: Partial<PendingApprovalNotification> = {},
): PendingApprovalNotification {
  const requestId = overrides.requestId ?? RuntimeRequestId.make("project-change:thread-1:req-1");
  return {
    id: approvalNotificationId({
      environmentId: overrides.environmentId ?? envId,
      threadId: overrides.threadId ?? threadId,
      requestId,
    }),
    environmentId: overrides.environmentId ?? envId,
    threadId: overrides.threadId ?? threadId,
    requestId,
    threadTitle: "Move project thread",
    title: "Project change approval",
    description: "Move project thread",
    detail: 'Move this thread from "Project A" to "Project B"?',
    isProjectChange: isProjectChangeApprovalRequestId(requestId),
    allowLabel: "Allow",
    disallowLabel: "Disallow",
    onAllow: vi.fn(),
    onDisallow: vi.fn(),
    onOpenThread: vi.fn(),
    ...overrides,
  };
}

describe("ApprovalNotification.logic", () => {
  it("detects project-change approval request IDs", () => {
    expect(isProjectChangeApprovalRequestId("project-change:thread-1:abc")).toBe(true);
    expect(isProjectChangeApprovalRequestId("runtime-request:123")).toBe(false);
  });

  it("never auto-dismisses pending notifications across arbitrary elapsed time", () => {
    vi.useFakeTimers();
    try {
      const store = createApprovalNotificationStore();
      const entry = makeNotification();
      store.upsert(entry);
      expect(store.getSnapshot()).toHaveLength(1);

      vi.advanceTimersByTime(10 * 60 * 60 * 1_000);
      expect(store.getSnapshot()).toHaveLength(1);
      expect(store.getSnapshot()[0]?.requestId).toBe(entry.requestId);
    } finally {
      vi.useRealTimers();
    }
  });

  it("dismisses an approval without re-showing the same pending request, and shows newer requests", () => {
    const store = createApprovalNotificationStore();
    const first = makeNotification({
      requestId: RuntimeRequestId.make("project-change:thread-1:req-1"),
    });
    store.upsert(first);
    expect(store.getSnapshot()).toHaveLength(1);

    store.dismiss(first.id);
    expect(store.getSnapshot()).toHaveLength(0);

    // Same requestId stays dismissed while still pending.
    store.upsert(first);
    expect(store.getSnapshot()).toHaveLength(0);

    // Once resolved on the server (missing from activeIds), a subsequent request appears cleanly.
    store.reconcilePending(new Set());
    const second = makeNotification({
      requestId: RuntimeRequestId.make("project-change:thread-1:req-2"),
    });
    store.upsert(second);
    expect(store.getSnapshot().map((item) => item.requestId)).toEqual([second.requestId]);
  });

  it("removes notifications automatically when reconciled away, and supports reopen after failure", () => {
    const store = createApprovalNotificationStore();
    const entry = makeNotification();
    store.upsert(entry);
    store.dismiss(entry.id);
    expect(store.getSnapshot()).toHaveLength(0);

    // Reopen allows re-offering the approval if the resolve command failed.
    store.reopen(entry.id);
    store.upsert(entry);
    expect(store.getSnapshot()).toHaveLength(1);

    // Reconciling with an empty active set removes it immediately.
    store.reconcilePending(new Set());
    expect(store.getSnapshot()).toHaveLength(0);
  });
});
