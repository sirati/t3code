import { latestResultCompletedAt } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";

import type {
  DeleteThreadInput,
  DismissThreadUserInputInput,
  PinThreadInput,
  ReorderActiveThreadInput,
  ReorderPinnedThreadInput,
  ResolveGuestMessageInput,
  RespondToThreadApprovalInput,
  RespondToThreadUserInputInput,
  SetThreadAutoSettleInput,
  SetThreadGroupInput,
  SnoozeThreadInput,
  StartThreadTurnInput,
  UnsettleThreadInput,
  UpdateThreadMetadataInput,
  VisitThreadInput,
} from "../operations/commands.ts";
import type { ThreadShellUpdate } from "./threadCommandQueue.ts";

type Row = Parameters<ThreadShellUpdate>[0];
const appliedRows = new WeakMap<object, { readonly source: Row; readonly row: Row }>();

/**
 * `apply(source)`, or the row it gave last time for the same `update` and `source`, so a change
 * to one thread leaves the rows of the others waiting as they are. Held per update, not per row:
 * the queue's readers can briefly see different updates for one row.
 */
export function applyOnce(update: object, source: Row, apply: (source: Row) => Row): Row {
  const held = appliedRows.get(update);
  if (held?.source === source) return held.row;
  const row = apply(source);
  appliedRows.set(update, { source, row });
  return row;
}

const ACTIVE_SHELL_STATUSES = new Set(["preparing", "queued", "starting", "running", "waiting"]);

/** What each thread command does to the thread's shell row, shown before the server answers. */

// Until accepted, a thread with work or a question in progress stays: the server may refuse it.
export const settle: ThreadShellUpdate = (thread, now, accepted) =>
  !accepted &&
  (thread.pendingRuntimeRequest !== null ||
    ["preparing", "queued", "starting", "running", "waiting"].includes(thread.status))
    ? thread
    : {
        ...thread,
        pendingRuntimeRequest: null,
        settledOverride: "settled",
        settledAt: thread.settledOverride === "settled" ? (thread.settledAt ?? now) : now,
        unsettledAt: thread.activeOrderKey == null ? thread.unsettledAt : null,
        activeOrderKey: null,
        activeOrderAt: null,
        pinnedAt: null,
        pinOrderKey: null,
        snoozedAt: null,
        snoozedUntil: null,
      };

export const unsettle =
  (input: Pick<UnsettleThreadInput, "reason" | "restoreUnsettledAt">): ThreadShellUpdate =>
  (thread, now) => ({
    ...thread,
    settledOverride: input.reason === "user" ? "active" : null,
    settledAt: null,
    unsettledAt:
      thread.settledOverride === "active"
        ? (thread.unsettledAt ?? null)
        : input.restoreUnsettledAt === undefined
          ? now
          : input.restoreUnsettledAt === null
            ? null
            : DateTime.makeUnsafe(input.restoreUnsettledAt),
  });

export const snooze =
  (input: Pick<SnoozeThreadInput, "snoozedUntil">): ThreadShellUpdate =>
  (thread, now, accepted) =>
    (!accepted &&
      ((thread.pendingRuntimeRequest !== null &&
        thread.pendingRuntimeRequest.kind !== "user_input") ||
        ["preparing", "queued", "starting"].includes(thread.status))) ||
    !(Date.parse(input.snoozedUntil) > DateTime.toEpochMillis(now))
      ? thread
      : {
          ...thread,
          snoozedUntil: DateTime.makeUnsafe(input.snoozedUntil),
          snoozedAt: now,
        };

export const unsnooze: ThreadShellUpdate = (thread) => ({
  ...thread,
  snoozedUntil: null,
  snoozedAt: null,
});

export const setAutoSettle =
  (input: Pick<SetThreadAutoSettleInput, "enabled">): ThreadShellUpdate =>
  (thread, now) => ({
    ...thread,
    autoSettleDisabledAt: input.enabled ? null : (thread.autoSettleDisabledAt ?? now),
  });

export const pin =
  (input: Pick<PinThreadInput, "orderKey">): ThreadShellUpdate =>
  (thread, now) => ({
    ...thread,
    pinnedAt: thread.pinnedAt ?? now,
    pinOrderKey: thread.pinnedAt == null ? (input.orderKey ?? null) : thread.pinOrderKey,
    ...(thread.settledOverride === "settled"
      ? { settledOverride: "active" as const, settledAt: null, unsettledAt: now }
      : {}),
    snoozedUntil: null,
    snoozedAt: null,
  });

export const unpin: ThreadShellUpdate = (thread) => ({
  ...thread,
  pinnedAt: null,
  pinOrderKey: null,
});

export const reorderPin =
  (input: Pick<ReorderPinnedThreadInput, "orderKey">): ThreadShellUpdate =>
  (thread) => ({ ...thread, pinOrderKey: input.orderKey });

export const reorderActive =
  (input: Pick<ReorderActiveThreadInput, "orderKey">): ThreadShellUpdate =>
  (thread, now) => ({ ...thread, activeOrderKey: input.orderKey, activeOrderAt: now });

// Shown at once, so a composer that releases its accepted pick keeps showing it.
export const setModelSelection =
  (input: Required<Pick<UpdateThreadMetadataInput, "modelSelection">>): ThreadShellUpdate =>
  (thread) => ({ ...thread, modelSelection: input.modelSelection });

export const rename =
  (input: Pick<UpdateThreadMetadataInput, "title">): ThreadShellUpdate =>
  (thread) =>
    input.title === undefined ? thread : { ...thread, title: input.title };

// As the server does it: seen just before the latest result, and a snooze that is over ends,
// or the row would say "Woke" again.
export const markUnread: ThreadShellUpdate = (thread, now) => {
  const resultAt = latestResultCompletedAt(thread);
  return thread.lastVisitedAt === undefined || resultAt === null
    ? thread
    : {
        ...thread,
        lastVisitedAt: DateTime.subtract(resultAt, { milliseconds: 1 }),
        ...(thread.snoozedUntil != null && DateTime.isLessThanOrEqualTo(thread.snoozedUntil, now)
          ? { snoozedUntil: null, snoozedAt: null }
          : {}),
      };
};

export const visit =
  (input: Pick<VisitThreadInput, "visitedAt">): ThreadShellUpdate =>
  (thread) => {
    if (thread.lastVisitedAt === undefined) return thread;
    const parsed = DateTime.make(input.visitedAt);
    if (Option.isNone(parsed)) return thread;
    if (
      thread.lastVisitedAt !== null &&
      DateTime.toEpochMillis(thread.lastVisitedAt) >= DateTime.toEpochMillis(parsed.value)
    ) {
      return thread;
    }
    return {
      ...thread,
      lastVisitedAt: parsed.value,
    };
  };

export const startTurn =
  (input: Pick<StartThreadTurnInput, "bootstrap" | "createdAt">): ThreadShellUpdate =>
  (thread, now) => {
    if (input.bootstrap?.createThread !== undefined) return thread;
    const messageAt =
      (input.createdAt === undefined
        ? undefined
        : Option.getOrUndefined(DateTime.make(input.createdAt))) ?? now;
    const alreadyActive = ACTIVE_SHELL_STATUSES.has(thread.status);
    return {
      ...thread,
      ...(alreadyActive
        ? {}
        : {
            status: "queued" as const,
            activityRunStatus: thread.latestRunId === null ? ("starting" as const) : null,
            latestRunRequestedAt: messageAt,
            latestRunCompletedAt: null,
            lastError: null,
            lastErrorClass: null,
            lastErrorCode: null,
            usageLimitResetAt: null,
          }),
      latestUserMessageAt: messageAt,
      ...(thread.latestUserAuthoredMessageAt === undefined
        ? {}
        : { latestUserAuthoredMessageAt: messageAt }),
      hasActionableProposedPlan: false,
      ...(thread.settledOverride === "settled"
        ? { settledOverride: null, settledAt: null, unsettledAt: now }
        : {}),
      snoozedAt: null,
      snoozedUntil: null,
    };
  };

export const respondToApproval =
  (input: Pick<RespondToThreadApprovalInput, "requestId">): ThreadShellUpdate =>
  (thread) =>
    thread.pendingRuntimeRequest?.id === input.requestId
      ? { ...thread, pendingRuntimeRequest: null }
      : thread;

export const respondToUserInput =
  (input: Pick<RespondToThreadUserInputInput, "requestId">): ThreadShellUpdate =>
  (thread, now) => {
    if (thread.pendingRuntimeRequest?.id !== input.requestId) return thread;
    const alreadyActive = ACTIVE_SHELL_STATUSES.has(thread.status);
    return {
      ...thread,
      pendingRuntimeRequest: null,
      ...(alreadyActive
        ? {}
        : {
            status: "queued" as const,
            activityRunStatus: thread.latestRunId === null ? ("starting" as const) : null,
            latestRunRequestedAt: now,
            latestRunCompletedAt: null,
          }),
    };
  };

export const dismissUserInput =
  (input: Pick<DismissThreadUserInputInput, "requestId">): ThreadShellUpdate =>
  (thread) =>
    thread.pendingRuntimeRequest?.id === input.requestId
      ? { ...thread, pendingRuntimeRequest: null }
      : thread;

export const resolveGuestMessage =
  (input: Pick<ResolveGuestMessageInput, "decision">): ThreadShellUpdate =>
  (thread, now) => {
    const remaining = Math.max(0, (thread.pendingGuestMessageCount ?? 0) - 1);
    const base =
      thread.pendingGuestMessageCount === undefined
        ? thread
        : { ...thread, pendingGuestMessageCount: remaining };
    if (input.decision !== "send" || remaining > 0) return base;
    return startTurn({})(base, now, false);
  };

export const setGroup =
  (input: Pick<SetThreadGroupInput, "group">): ThreadShellUpdate =>
  (thread) => ({ ...thread, group: input.group });

// Lists leave archived rows out. Until accepted, a thread with tasks at work stays: the server
// refuses it.
export const archive: ThreadShellUpdate = (thread, now, accepted) =>
  !accepted && (thread.runningSubagentCount ?? 0) > 0 ? thread : { ...thread, archivedAt: now };

// Hides the row as an archive does: `deletedAt` would also close the open thread, before the
// server can refuse. The server keeps a thread in use without an error when asked `onlyIfUnused`.
export const remove =
  (input: Pick<DeleteThreadInput, "onlyIfUnused">): ThreadShellUpdate =>
  (thread, now) =>
    input.onlyIfUnused === true ? thread : { ...thread, archivedAt: now };
