import {
  DEFAULT_THREAD_VIEW,
  DEFAULT_THREAD_VIEW_ID,
  EVERYTHING_WORKSPACE_PROFILE,
  EnvironmentId,
  IsoDateTime,
  MessageId,
  ProjectId,
  ThreadId,
  type T3WorkspaceProfile,
  type ThreadView,
  type ThreadWorkspaceStateEntry,
  type UrgentThreadMap,
  urgentThreadMapKey,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import type { EnvironmentThreadShell } from "./models.ts";
import { hasUnseenCompletion } from "./threadStatus.ts";
import { projectThreadShellForWorkspace } from "./workspaceProfiles.ts";
import {
  buildMailboxDeferralOptions,
  buildThreadListItems,
  buildThreadListRowItems,
  canShowMailboxComposerRequeue,
  clearMailboxDeferral,
  clearMailboxViewSnooze,
  collectMailboxAdvanceCandidates,
  createThreadViewId,
  deferMailboxThread,
  deleteThreadView,
  editThreadGroupInView,
  findLastUserMessageAnchor,
  findMailboxWorkingRequeueReminder,
  isMailboxDeferralActive,
  isMailboxViewSnoozeActive,
  isThreadInMailQueue,
  isThreadMailboxQueueable,
  isThreadPinnedInView,
  MAILBOX_VIEW_SNOOZE_DURATION_MS,
  partitionThreadList,
  projectThreadsForViewGroups,
  reorderPinnedThreadsInView,
  resolveActiveThreadView,
  resolveEffectiveGroupMode,
  resolveEffectivePinMode,
  resolveEffectiveWorkingVisibility,
  resolveNextMailboxThread,
  resolveThreadGroupInView,
  resolveThreadViews,
  setThreadGroupsInView,
  setThreadHiddenInView,
  setThreadPinnedInView,
  setThreadsHiddenInView,
  setThreadsPinnedInView,
  snoozeThreadInMailboxView,
  threadViewNameError,
  threadViewPinnedKeysSet,
  threadViewUnpinnedKeysSet,
  upsertThreadView,
} from "./threadList.ts";
import { resolveBulkThreadActions } from "./threadSelection.ts";

const ENV_A = EnvironmentId.make("env-a");
const PROJECT_A = ProjectId.make("project-a");
const PROJECT_B = ProjectId.make("project-b");
const NOW = "2026-04-10T12:00:00.000Z";

function makeThread(
  id: string,
  overrides: Partial<EnvironmentThreadShell> = {},
): EnvironmentThreadShell {
  const base: Partial<EnvironmentThreadShell> = {
    id: ThreadId.make(id),
    environmentId: ENV_A,
    projectId: PROJECT_A,
    title: id,
    createdAt: "2026-04-10T08:00:00.000Z",
    updatedAt: "2026-04-10T09:00:00.000Z",
    archivedAt: null,
    pinnedAt: null,
    pinOrderKey: null,
    activeOrderKey: null,
    settledAt: null,
    settledOverride: null,
    unsettledAt: null,
    snoozedAt: null,
    snoozedUntil: null,
    lastVisitedAt: "2026-04-10T09:00:00.000Z",
    latestRun: null,
    latestUserMessageAt: "2026-04-10T08:30:00.000Z",
    latestUserAuthoredMessageAt: "2026-04-10T08:30:00.000Z",
    runtime: null,
    remoteWorking: false,
    hasPendingApprovals: false,
    hasPendingUserInput: false,
    pendingUserInputAt: null,
    pendingSubagentRequest: null,
    pendingGuestMessageCount: 0,
    hasActionableProposedPlan: false,
    interactionMode: "default",
    group: null,
    handoff: null,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: ThreadId.make(id),
    },
    ...overrides,
  };
  return base as EnvironmentThreadShell;
}

describe("thread view CRUD & helpers", () => {
  it("always includes Default first and resolves unknown active ids to Default", () => {
    const views = resolveThreadViews([]);
    expect(views).toEqual([DEFAULT_THREAD_VIEW]);
    expect(resolveActiveThreadView([], "missing-id")).toEqual(DEFAULT_THREAD_VIEW);

    const custom: ThreadView = {
      id: createThreadViewId("Work Inbox", views),
      name: "Work Inbox",
      mode: "mailbox",
      projectKeys: [`${ENV_A}:${PROJECT_A}`],
      hiddenThreadKeys: [],
      pinMode: "separate",
      pinnedThreadKeys: [],
      unpinnedThreadKeys: [],
      groupMode: "separate",
      threadGroups: [],
      ungroupedThreadKeys: [],
      mailboxSnoozes: [],
      workingVisibility: "shelf",
      pinnedBehavior: "follow-working",
    };
    const next = upsertThreadView([], custom);
    expect(resolveThreadViews(next).map((view) => view.id)).toEqual([
      DEFAULT_THREAD_VIEW_ID,
      custom.id,
    ]);
    expect(resolveActiveThreadView(next, custom.id)).toEqual(custom);
    expect(threadViewNameError("work inbox", resolveThreadViews(next))).not.toBeNull();
    expect(threadViewNameError("work inbox", resolveThreadViews(next), custom.id)).toBeNull();

    expect(deleteThreadView(next, DEFAULT_THREAD_VIEW_ID)).toEqual(next);
    expect(deleteThreadView(next, custom.id)).toEqual([]);
  });

  it("hides and unhides threads per view including on Default without leaving empty overrides", () => {
    const key = `${ENV_A}:t-1`;
    const withDefaultHidden = setThreadHiddenInView([], DEFAULT_THREAD_VIEW_ID, key, true);
    expect(
      resolveActiveThreadView(withDefaultHidden, DEFAULT_THREAD_VIEW_ID).hiddenThreadKeys,
    ).toEqual([key]);
    const cleared = setThreadHiddenInView(withDefaultHidden, DEFAULT_THREAD_VIEW_ID, key, false);
    expect(cleared).toEqual([]);
  });

  it("resolves effective working visibility cleanly in standard and mailbox modes", () => {
    expect(resolveEffectiveWorkingVisibility(DEFAULT_THREAD_VIEW, true)).toBe("shelf");
    expect(resolveEffectiveWorkingVisibility(DEFAULT_THREAD_VIEW, false)).toBe("inline");
    expect(
      resolveEffectiveWorkingVisibility(
        { ...DEFAULT_THREAD_VIEW, workingVisibility: "hidden" },
        true,
      ),
    ).toBe("hidden");
    expect(
      resolveEffectiveWorkingVisibility(
        {
          ...DEFAULT_THREAD_VIEW,
          id: "mb",
          name: "MB",
          mode: "mailbox",
          workingVisibility: "inline",
        },
        false,
      ),
    ).toBe("shelf");
    expect(
      resolveEffectiveWorkingVisibility(
        {
          ...DEFAULT_THREAD_VIEW,
          id: "mb",
          name: "MB",
          mode: "mailbox",
          workingVisibility: "hidden",
        },
        true,
      ),
    ).toBe("hidden");
  });
});

describe("mailbox queue partitioning, deferrals, pinnedBehavior, and hidden shelf", () => {
  it("classifies unread/attention threads into mail queue, working into Working, and read idle into Not Settled", () => {
    const unread = makeThread("unread", {
      lastVisitedAt: "2026-04-10T09:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const approval = makeThread("approval", {
      hasPendingApprovals: true,
      lastVisitedAt: "2026-04-10T11:00:00.000Z",
    });
    const readIdle = makeThread("read-idle", {
      lastVisitedAt: "2026-04-10T10:30:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const working = makeThread("working", {
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const hidden = makeThread("hidden", {
      lastVisitedAt: "2026-04-10T09:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const settled = makeThread("settled", {
      settledOverride: "settled",
      settledAt: "2026-04-10T09:30:00.000Z",
    });

    expect(isThreadInMailQueue(unread, { now: NOW })).toBe(true);
    expect(isThreadInMailQueue(approval, { now: NOW })).toBe(true);
    expect(isThreadInMailQueue(readIdle, { now: NOW })).toBe(false);

    const partition = partitionThreadList({
      threads: [unread, approval, readIdle, working, hidden, settled],
      now: NOW,
      mailboxMode: true,
      hiddenThreadKeys: new Set([`${ENV_A}:hidden`]),
    });

    expect(partition.activeThreads.map((t) => t.id)).toEqual(["approval", "unread"]);
    expect(partition.workingThreads.map((t) => t.id)).toEqual(["working"]);
    expect(partition.notSettledThreads.map((t) => t.id)).toEqual(["read-idle"]);
    expect(partition.settledThreads.map((t) => t.id)).toEqual(["settled"]);
    expect(partition.hiddenThreads.map((t) => t.id)).toEqual(["hidden"]);
  });

  it("moves globally deferred threads to the back of the mail queue until a newer completion arrives", () => {
    const first = makeThread("first", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T11:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const second = makeThread("second", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const third = makeThread("third", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T09:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });

    let deferrals = deferMailboxThread([], first, "2026-04-10T11:30:00.000Z");
    deferrals = deferMailboxThread(deferrals, second, "2026-04-10T11:31:00.000Z");

    const partition = partitionThreadList({
      threads: [first, second, third],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferrals,
    });
    // third is non-deferred; first was deferred earlier than second -> second is at the very back
    expect(partition.activeThreads.map((t) => t.id)).toEqual(["third", "first", "second"]);

    // When a newer run finishes on `first`, its deferral expires automatically.
    const refreshedFirst = makeThread("first", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T11:45:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    expect(isMailboxDeferralActive(refreshedFirst, deferrals[0], { now: NOW })).toBe(false);

    const cleared = clearMailboxDeferral(deferrals, `${ENV_A}:second`);
    expect(cleared.map((entry) => entry.threadKey)).toEqual([`${ENV_A}:first`]);
  });

  it("orders mailbox queue strictly FIFO (oldest done first, newly finished at bottom, empty-Enter requeue at the end)", () => {
    const olderDone = makeThread("older-done", {
      createdAt: "2026-04-10T07:00:00.000Z",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        requestedAt: "2026-04-10T08:50:00.000Z",
        completedAt: "2026-04-10T09:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const middleDone = makeThread("middle-done", {
      createdAt: "2026-04-10T07:00:00.000Z",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        requestedAt: "2026-04-10T09:50:00.000Z",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    // Newly finished threads must enter at the bottom even if they carry an old manual activeOrderKey
    // or belong to a group whose older sibling is earlier in the queue.
    const newlyFinished1 = makeThread("newly-finished-1", {
      createdAt: "2026-04-10T07:00:00.000Z",
      activeOrderKey: "aaa",
      activeOrderAt: "2026-04-10T11:50:00.000Z",
      group: { id: "grp-1", name: "Group 1" },
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        requestedAt: "2026-04-10T10:55:00.000Z",
        completedAt: "2026-04-10T11:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const newlyFinished2 = makeThread("newly-finished-2", {
      createdAt: "2026-04-10T07:00:00.000Z",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        requestedAt: "2026-04-10T10:58:00.000Z",
        completedAt: "2026-04-10T11:05:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const askingQuestion = makeThread("asking-question", {
      createdAt: "2026-04-10T07:00:00.000Z",
      hasPendingUserInput: true,
      pendingUserInputAt: "2026-04-10T11:08:00.000Z",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
    });

    const initialPartition = partitionThreadList({
      threads: [newlyFinished2, middleDone, askingQuestion, newlyFinished1, olderDone],
      now: NOW,
      mailboxMode: true,
      inboxReturnAt: (thread) =>
        thread.id === "newly-finished-2" ? Date.parse("2026-04-10T11:05:00.000Z") : undefined,
    });
    expect(initialPartition.activeThreads.map((t) => t.id)).toEqual([
      "asking-question",
      "older-done",
      "middle-done",
      "newly-finished-1",
      "newly-finished-2",
    ]);

    // Pressing Enter without a message requeues `older-done` at the very end behind all existing items.
    const deferrals = deferMailboxThread([], olderDone, "2026-04-10T11:10:00.000Z");
    const afterRequeue = partitionThreadList({
      threads: [newlyFinished2, middleDone, askingQuestion, newlyFinished1, olderDone],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferrals,
    });
    expect(afterRequeue.activeThreads.map((t) => t.id)).toEqual([
      "asking-question",
      "middle-done",
      "newly-finished-1",
      "newly-finished-2",
      "older-done",
    ]);

    // A thread that finishes AFTER `older-done` was requeued enters strictly behind `older-done` (unified FIFO).
    const finishedLater = makeThread("finished-later", {
      createdAt: "2026-04-10T07:00:00.000Z",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        requestedAt: "2026-04-10T11:11:00.000Z",
        completedAt: "2026-04-10T11:15:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const wokeLater = makeThread("woke-later", {
      createdAt: "2026-04-10T07:00:00.000Z",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      snoozedAt: "2026-04-10T08:30:00.000Z",
      snoozedUntil: "2026-04-10T11:12:00.000Z",
    });
    const afterLaterArrivals = partitionThreadList({
      threads: [
        finishedLater,
        wokeLater,
        newlyFinished2,
        middleDone,
        askingQuestion,
        newlyFinished1,
        olderDone,
      ],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferrals,
    });
    expect(afterLaterArrivals.activeThreads.map((t) => t.id)).toEqual([
      "asking-question",
      "middle-done",
      "newly-finished-1",
      "newly-finished-2",
      "older-done",
      "woke-later",
      "finished-later",
    ]);
  });

  it("prioritizes secret and user-input threads at the top of the mailbox queue, respects FIFO, and lets deferral requeue them", () => {
    const olderDone = makeThread("older-done", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T09:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const inputFirst = makeThread("input-first", {
      hasPendingUserInput: true,
      pendingUserInputAt: "2026-04-10T11:01:00.000Z",
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const secretSecond = makeThread("secret-second", {
      hasPendingUserInput: true,
      hasPendingSecret: true,
      pendingUserInputAt: "2026-04-10T11:05:00.000Z",
      pendingSecretAt: "2026-04-10T11:05:00.000Z",
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const subagentSecret = makeThread("subagent-secret", {
      pendingSubagentRequest: "secret",
      updatedAt: "2026-04-10T11:09:00.000Z",
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });

    const partitioned = partitionThreadList({
      threads: [olderDone, subagentSecret, secretSecond, inputFirst],
      now: NOW,
      mailboxMode: true,
    });
    // Running threads waiting on input/secret immediately leave the Working shelf for top of queue.
    expect(partitioned.workingThreads).toEqual([]);
    expect(partitioned.activeThreads.map((t) => t.id)).toEqual([
      "input-first",
      "secret-second",
      "subagent-secret",
      "older-done",
    ]);

    // Explicitly requeuing the #1 input thread moves it behind non-deferred items so auto-advance doesn't loop.
    const deferred = deferMailboxThread([], inputFirst, "2026-04-10T11:10:00.000Z");
    const afterDefer = partitionThreadList({
      threads: [olderDone, subagentSecret, secretSecond, inputFirst],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferred,
    });
    expect(afterDefer.activeThreads.map((t) => t.id)).toEqual([
      "secret-second",
      "subagent-secret",
      "older-done",
      "input-first",
    ]);

    // A newer secret request after deferral restores top priority.
    const newSecretOnDeferred = {
      ...inputFirst,
      hasPendingSecret: true,
      pendingSecretAt: "2026-04-10T11:12:00.000Z",
    };
    const afterNewSecret = partitionThreadList({
      threads: [olderDone, subagentSecret, secretSecond, newSecretOnDeferred],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferred,
    });
    expect(afterNewSecret.activeThreads.map((t) => t.id)).toEqual([
      "secret-second",
      "subagent-secret",
      "input-first",
      "older-done",
    ]);
  });

  it("supports pinnedBehavior top, follow-working, and ignore", () => {
    const pinnedWorking = makeThread("pinned-working", {
      pinnedAt: "2026-04-10T08:00:00.000Z",
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const pinnedDone = makeThread("pinned-done", {
      pinnedAt: "2026-04-10T08:00:00.000Z",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });

    const topPartition = partitionThreadList({
      threads: [pinnedWorking, pinnedDone],
      now: NOW,
      workingShelfEnabled: true,
      pinnedBehavior: "top",
    });
    expect(topPartition.pinnedThreads.map((t) => t.id)).toEqual(["pinned-done", "pinned-working"]);
    expect(topPartition.workingThreads).toEqual([]);

    const followPartition = partitionThreadList({
      threads: [pinnedWorking, pinnedDone],
      now: NOW,
      workingShelfEnabled: true,
      pinnedBehavior: "follow-working",
    });
    expect(followPartition.pinnedThreads.map((t) => t.id)).toEqual(["pinned-done"]);
    expect(followPartition.workingThreads.map((t) => t.id)).toEqual(["pinned-working"]);

    const ignorePartition = partitionThreadList({
      threads: [pinnedWorking, pinnedDone],
      now: NOW,
      mailboxMode: true,
      pinnedBehavior: "ignore",
    });
    expect(ignorePartition.pinnedThreads).toEqual([]);
    expect(ignorePartition.workingThreads.map((t) => t.id)).toEqual(["pinned-working"]);
    expect(ignorePartition.activeThreads.map((t) => t.id)).toEqual(["pinned-done"]);
  });

  it("emits Not Settled and Hidden shelves collapsed by default and hides Working when requested", () => {
    const unread = makeThread("unread", {
      projectId: PROJECT_A,
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const readIdle = makeThread("read-idle", {
      projectId: PROJECT_A,
      lastVisitedAt: "2026-04-10T11:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const working = makeThread("working", {
      projectId: PROJECT_A,
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const hidden = makeThread("hidden", { projectId: PROJECT_A });
    const otherProject = makeThread("other-project", { projectId: PROJECT_B });

    const layout = buildThreadListItems({
      threads: [unread, readIdle, working, hidden, otherProject],
      environmentId: null,
      projectRefs: [{ environmentId: ENV_A, projectId: PROJECT_A }],
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
      hideWorkingShelf: true,
      hiddenThreadKeys: new Set([`${ENV_A}:hidden`]),
      notSettledShelfExpanded: false,
      hiddenShelfExpanded: false,
    });

    expect(layout.workingCount).toBe(0);
    expect(layout.workingShelfHeaderIndex).toBeNull();
    expect(layout.notSettledCount).toBe(1);
    expect(layout.hiddenCount).toBe(1);
    expect(layout.items.map((item) => item.thread.id)).toEqual(["unread"]);

    const rows = buildThreadListRowItems({
      items: layout.items,
      pendingTasks: [],
      workingCount: layout.workingCount,
      workingShelfHeaderIndex: layout.workingShelfHeaderIndex,
      notSettledCount: layout.notSettledCount,
      notSettledShelfExpanded: false,
      notSettledShelfHeaderIndex: layout.notSettledShelfHeaderIndex,
      hiddenCount: layout.hiddenCount,
      hiddenShelfExpanded: false,
      hiddenShelfHeaderIndex: layout.hiddenShelfHeaderIndex,
    });
    expect(rows.map((row) => row.type)).toEqual([
      "list-thread",
      "list-not-settled-shelf",
      "list-hidden-shelf",
    ]);
  });

  it("temporarily shows the selected working thread under Working when hideWorkingShelf is enabled", () => {
    const unread = makeThread("unread", {
      projectId: PROJECT_A,
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const workingA = makeThread("working-a", {
      projectId: PROJECT_A,
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const workingB = makeThread("working-b", {
      projectId: PROJECT_A,
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });

    const unselectedLayout = buildThreadListItems({
      threads: [unread, workingA, workingB],
      environmentId: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
      hideWorkingShelf: true,
      workingShelfExpanded: true,
      selectedThreadKey: `${ENV_A}:unread`,
    });
    expect(unselectedLayout.workingCount).toBe(0);
    expect(unselectedLayout.workingShelfHeaderIndex).toBeNull();
    expect(unselectedLayout.items.map((item) => item.thread.id)).toEqual(["unread"]);

    const selectedWorkingLayout = buildThreadListItems({
      threads: [unread, workingA, workingB],
      environmentId: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
      hideWorkingShelf: true,
      workingShelfExpanded: true,
      selectedThreadKey: `${ENV_A}:working-a`,
    });
    expect(selectedWorkingLayout.workingCount).toBe(1);
    expect(selectedWorkingLayout.workingShelfHeaderIndex).toBe(1);
    expect(selectedWorkingLayout.items.map((item) => item.thread.id)).toEqual([
      "unread",
      "working-a",
    ]);

    const rows = buildThreadListRowItems({
      items: selectedWorkingLayout.items,
      pendingTasks: [],
      workingCount: selectedWorkingLayout.workingCount,
      workingShelfExpanded: false,
      workingShelfDisabled: true,
      workingShelfHeaderIndex: selectedWorkingLayout.workingShelfHeaderIndex,
    });
    expect(rows.map((row) => row.type)).toEqual([
      "list-thread",
      "list-working-shelf",
      "list-thread",
    ]);
    expect(rows[1]).toMatchObject({
      type: "list-working-shelf",
      count: 1,
      expanded: false,
      disabled: true,
    });
  });

  it("keeps a working thread requeued via empty-box Enter at the back of the mail queue with a reminder until cleared", () => {
    const unread = makeThread("unread", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const working = makeThread("working", {
      lastVisitedAt: "2026-04-10T10:30:00.000Z",
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });

    const deferrals = deferMailboxThread([], working, "2026-04-10T11:30:00.000Z", {
      requeuedWhileWorking: true,
      anchorMessageId: "msg-99",
      anchorMessageText: "Please check why the cache invalidation raced",
    });

    const reminder = findMailboxWorkingRequeueReminder(deferrals, `${ENV_A}:working`);
    expect(reminder).toMatchObject({
      threadKey: `${ENV_A}:working`,
      requeuedWhileWorking: true,
      anchorMessageId: "msg-99",
      anchorMessageSnippet: "Please check why the cache invalidation raced",
    });

    // While still working, the requeued thread stays in the unread mail queue at the back,
    // NOT hidden in Working.
    const partitionWhileWorking = partitionThreadList({
      threads: [unread, working],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferrals,
    });
    expect(partitionWhileWorking.activeThreads.map((t) => t.id)).toEqual(["unread", "working"]);
    expect(partitionWhileWorking.workingThreads).toEqual([]);
    expect(partitionWhileWorking.notSettledThreads).toEqual([]);

    // Even after the in-flight run completes, the working-requeue reminder remains active until
    // cleared by sending a new message or marking read.
    const finishedWorking = makeThread("working", {
      lastVisitedAt: "2026-04-10T10:30:00.000Z",
      runtime: null,
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T11:45:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    expect(isMailboxDeferralActive(finishedWorking, deferrals[0], { now: NOW })).toBe(true);
    expect(isThreadInMailQueue(finishedWorking, { now: NOW, deferral: deferrals[0] })).toBe(true);

    // Clearing the deferral (on send or Cmd/Ctrl+Enter mark-read) drops the reminder and returns
    // a still-working thread to Working.
    const cleared = clearMailboxDeferral(deferrals, `${ENV_A}:working`);
    expect(findMailboxWorkingRequeueReminder(cleared, `${ENV_A}:working`)).toBeNull();
    const partitionAfterClear = partitionThreadList({
      threads: [unread, working],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: cleared,
    });
    expect(partitionAfterClear.activeThreads.map((t) => t.id)).toEqual(["unread"]);
    expect(partitionAfterClear.workingThreads.map((t) => t.id)).toEqual(["working"]);
  });

  it("always advances to the top remaining mailbox thread (even from the middle) and returns null at inbox zero", () => {
    const a = makeThread("a");
    const b = makeThread("b");
    const c = makeThread("c");
    const d = makeThread("d");
    const snoozed = makeThread("snoozed", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T09:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    // From top -> next top (b)
    expect(resolveNextMailboxThread([a, b, c, d], `${ENV_A}:a`)?.id).toBe("b");
    // From middle (b or c) -> ALWAYS returns to top (a), never middle+1
    expect(resolveNextMailboxThread([a, b, c, d], `${ENV_A}:b`)?.id).toBe("a");
    expect(resolveNextMailboxThread([a, b, c, d], `${ENV_A}:c`)?.id).toBe("a");
    // From bottom -> top (a)
    expect(resolveNextMailboxThread([a, b, c, d], `${ENV_A}:d`)?.id).toBe("a");
    // Unknown or null current -> top (a)
    expect(resolveNextMailboxThread([a, b, c, d], `${ENV_A}:missing`)?.id).toBe("a");
    expect(resolveNextMailboxThread([a, b, c, d], null)?.id).toBe("a");
    // Bulk exclude (e.g. bulk settle/snooze/hide of top + middle) -> first remaining top thread (c)
    expect(
      resolveNextMailboxThread([a, b, c, d], `${ENV_A}:b`, new Set([`${ENV_A}:a`, `${ENV_A}:b`]))
        ?.id,
    ).toBe("c");
    // Inbox zero
    expect(resolveNextMailboxThread([a], `${ENV_A}:a`)).toBeNull();
    expect(resolveNextMailboxThread([], `${ENV_A}:a`)).toBeNull();

    // Candidate planner always orders from index 0 and falls back to mailbox-snoozed threads when active empties.
    expect(
      collectMailboxAdvanceCandidates({
        pinnedThreads: [],
        activeThreads: [a, b, c],
        mailboxSnoozedThreads: [snoozed],
        now: NOW,
        currentThreadKey: `${ENV_A}:b`,
      }).map((t) => t.id),
    ).toEqual(["a", "c", "snoozed"]);
    expect(
      collectMailboxAdvanceCandidates({
        pinnedThreads: [],
        activeThreads: [a],
        mailboxSnoozedThreads: [snoozed],
        now: NOW,
        currentThreadKey: `${ENV_A}:a`,
      }).map((t) => t.id),
    ).toEqual(["snoozed"]);
  });
});

function makeCustomView(
  overrides: Partial<ThreadView> & Pick<ThreadView, "id" | "name">,
): ThreadView {
  return {
    mode: "standard",
    projectKeys: [],
    hiddenThreadKeys: [],
    pinMode: "separate",
    pinnedThreadKeys: [],
    unpinnedThreadKeys: [],
    groupMode: "separate",
    threadGroups: [],
    ungroupedThreadKeys: [],
    mailboxSnoozes: [],
    workingVisibility: "inherit",
    pinnedBehavior: "top",
    ...overrides,
  };
}

describe("per-view pinMode (separate, same_as_default, inherit, disabled)", () => {
  it("isolates pins in separate mode across Default, View A, and View B, supports ordering and follow-working", () => {
    const tDefaultPinned = makeThread("default-pinned", {
      pinnedAt: "2026-04-10T08:00:00.000Z",
    });
    const t1 = makeThread("t-1");
    const t2 = makeThread("t-2");
    const tWorking = makeThread("t-working", {
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });

    const viewA = makeCustomView({ id: "view-a", name: "View A", pinMode: "separate" });
    const viewB = makeCustomView({ id: "view-b", name: "View B", pinMode: "separate" });
    let views: ReadonlyArray<ThreadView> = [viewA, viewB];

    // Pin t1, t2, tWorking in View A only.
    views = setThreadPinnedInView(views, "view-a", `${ENV_A}:t-1`, true);
    views = setThreadPinnedInView(views, "view-a", `${ENV_A}:t-2`, true);
    views = setThreadPinnedInView(views, "view-a", `${ENV_A}:t-working`, true);
    // Reorder View A pins explicitly: t-1 before t-2 before t-working.
    views = reorderPinnedThreadsInView(views, "view-a", [
      `${ENV_A}:t-1`,
      `${ENV_A}:t-2`,
      `${ENV_A}:t-working`,
    ]);

    const resolvedA = resolveActiveThreadView(views, "view-a");
    const resolvedB = resolveActiveThreadView(views, "view-b");
    const resolvedDefault = resolveActiveThreadView(views, DEFAULT_THREAD_VIEW_ID);

    // Default-pinned thread is NOT pinned in View A; View A pins do NOT leak to Default or View B.
    expect(
      isThreadPinnedInView(resolvedA, `${ENV_A}:default-pinned`, tDefaultPinned.pinnedAt),
    ).toBe(false);
    expect(isThreadPinnedInView(resolvedA, `${ENV_A}:t-1`, null)).toBe(true);
    expect(isThreadPinnedInView(resolvedB, `${ENV_A}:t-1`, null)).toBe(false);
    expect(isThreadPinnedInView(resolvedDefault, `${ENV_A}:t-1`, null)).toBe(false);
    expect(
      isThreadPinnedInView(resolvedDefault, `${ENV_A}:default-pinned`, tDefaultPinned.pinnedAt),
    ).toBe(true);

    const partitionA = partitionThreadList({
      threads: [tDefaultPinned, t1, t2, tWorking],
      now: NOW,
      workingShelfEnabled: true,
      pinnedBehavior: "top",
      pinMode: resolveEffectivePinMode(resolvedA),
      pinnedThreadKeys: threadViewPinnedKeysSet(resolvedA),
      unpinnedThreadKeys: threadViewUnpinnedKeysSet(resolvedA),
      pinnedThreadOrder: resolvedA.pinnedThreadKeys,
    });
    expect(partitionA.pinnedThreads.map((t) => t.id)).toEqual(["t-1", "t-2", "t-working"]);
    expect(partitionA.activeThreads.map((t) => t.id)).toEqual(["default-pinned"]);

    // pinnedBehavior: "follow-working" drops working per-view pinned thread to Working shelf.
    const followPartition = partitionThreadList({
      threads: [tDefaultPinned, t1, t2, tWorking],
      now: NOW,
      workingShelfEnabled: true,
      pinnedBehavior: "follow-working",
      pinMode: resolveEffectivePinMode(resolvedA),
      pinnedThreadKeys: threadViewPinnedKeysSet(resolvedA),
      unpinnedThreadKeys: threadViewUnpinnedKeysSet(resolvedA),
      pinnedThreadOrder: resolvedA.pinnedThreadKeys,
    });
    expect(followPartition.pinnedThreads.map((t) => t.id)).toEqual(["t-1", "t-2"]);
    expect(followPartition.workingThreads.map((t) => t.id)).toEqual(["t-working"]);

    // Unpinning in View A leaves Default and View B untouched.
    views = setThreadPinnedInView(views, "view-a", `${ENV_A}:t-2`, false);
    const updatedA = resolveActiveThreadView(views, "view-a");
    expect(updatedA.pinnedThreadKeys).toEqual([`${ENV_A}:t-1`, `${ENV_A}:t-working`]);
    expect(resolveActiveThreadView(views, "view-b").pinnedThreadKeys).toEqual([]);
  });

  it("supports same_as_default, disabled, and inherit (with sticky explicit unpin surviving Default unpin+re-pin)", () => {
    const tDefault1 = makeThread("default-1", { pinnedAt: "2026-04-10T08:00:00.000Z" });
    const tDefault2 = makeThread("default-2", { pinnedAt: "2026-04-10T08:30:00.000Z" });
    const tLocal = makeThread("local-only");

    const sameView = makeCustomView({ id: "same", name: "Same", pinMode: "same_as_default" });
    const disabledView = makeCustomView({
      id: "disabled",
      name: "Disabled",
      pinMode: "disabled",
      pinnedThreadKeys: [`${ENV_A}:local-only`],
    });
    const inheritView = makeCustomView({ id: "inherit", name: "Inherit", pinMode: "inherit" });
    let views: ReadonlyArray<ThreadView> = [sameView, disabledView, inheritView];

    // same_as_default matches Default exactly.
    const samePartition = partitionThreadList({
      threads: [tDefault1, tLocal],
      now: NOW,
      pinMode: "same_as_default",
      pinnedThreadKeys: threadViewPinnedKeysSet(sameView),
    });
    expect(samePartition.pinnedThreads.map((t) => t.id)).toEqual(["default-1"]);

    // disabled disables pinning completely even when thread.pinnedAt or pinnedThreadKeys is set.
    const disabledPartition = partitionThreadList({
      threads: [tDefault1, tLocal],
      now: NOW,
      pinMode: "disabled",
      pinnedThreadKeys: threadViewPinnedKeysSet(disabledView),
    });
    expect(disabledPartition.pinnedThreads).toEqual([]);
    expect(disabledPartition.activeThreads.map((t) => t.id)).toContain("default-1");

    // inherit starts with Default pins (including newly pinned Default threads added later).
    let resolvedInherit = resolveActiveThreadView(views, "inherit");
    expect(isThreadPinnedInView(resolvedInherit, `${ENV_A}:default-1`, tDefault1.pinnedAt)).toBe(
      true,
    );
    expect(isThreadPinnedInView(resolvedInherit, `${ENV_A}:default-2`, tDefault2.pinnedAt)).toBe(
      true,
    );

    // Explicitly unpinning default-1 in inherit records sticky unpinnedThreadKeys without touching Default.
    views = setThreadPinnedInView(views, "inherit", `${ENV_A}:default-1`, false);
    // Explicitly pinning local-only in inherit adds it to pinnedThreadKeys without touching Default.
    views = setThreadPinnedInView(views, "inherit", `${ENV_A}:local-only`, true);
    resolvedInherit = resolveActiveThreadView(views, "inherit");
    expect(resolvedInherit.unpinnedThreadKeys).toEqual([`${ENV_A}:default-1`]);
    expect(resolvedInherit.pinnedThreadKeys).toEqual([`${ENV_A}:local-only`]);

    // Even if Default later unpins and re-pins default-1 with a brand new timestamp, inherit keeps it unpinned!
    const tDefault1Repinned = makeThread("default-1", {
      pinnedAt: "2026-04-10T11:55:00.000Z",
    });
    const tDefault3New = makeThread("default-3", {
      pinnedAt: "2026-04-10T11:59:00.000Z",
    });
    const inheritPartition = partitionThreadList({
      threads: [tDefault1Repinned, tDefault2, tDefault3New, tLocal],
      now: NOW,
      pinMode: "inherit",
      pinnedThreadKeys: threadViewPinnedKeysSet(resolvedInherit),
      unpinnedThreadKeys: threadViewUnpinnedKeysSet(resolvedInherit),
      pinnedThreadOrder: resolvedInherit.pinnedThreadKeys,
    });
    // local-only (explicit), default-2 (inherited, older pinnedAt), default-3 (newly pinned in Default) are pinned;
    // default-1 stays unpinned due to sticky unpinnedThreadKeys!
    expect(inheritPartition.pinnedThreads.map((t) => t.id)).toEqual([
      "local-only",
      "default-2",
      "default-3",
    ]);
    expect(inheritPartition.activeThreads.map((t) => t.id)).toEqual(["default-1"]);

    // Explicitly re-pinning default-1 inside inherit clears the sticky unpin.
    views = setThreadsPinnedInView(views, "inherit", [`${ENV_A}:default-1`], true);
    resolvedInherit = resolveActiveThreadView(views, "inherit");
    expect(resolvedInherit.unpinnedThreadKeys).toEqual([]);
    expect(isThreadPinnedInView(resolvedInherit, `${ENV_A}:default-1`, null)).toBe(true);
  });
});

describe("per-view groupMode (disabled, separate, same_as_default, inherit)", () => {
  const defaultGroup = { id: "grp-default", name: "Default Group" };
  const renamedDefaultGroup = { id: "grp-default-2", name: "Re-added Default Group" };
  const viewGroup = { id: "grp-view", name: "View Local Group" };

  it("flattens groups completely in disabled mode and isolates groups in separate mode", () => {
    const t1 = makeThread("t-1", { group: defaultGroup });
    const t2 = makeThread("t-2", { group: defaultGroup });
    const t3 = makeThread("t-3");

    const disabledView = makeCustomView({
      id: "no-groups",
      name: "Flat",
      groupMode: "disabled",
    });
    const disabledLayout = buildThreadListItems({
      threads: [t1, t2, t3],
      environmentId: null,
      searchQuery: "",
      now: NOW,
      groupMode: resolveEffectiveGroupMode(disabledView),
    });
    expect(disabledLayout.groupHeadings ?? []).toEqual([]);
    expect(disabledLayout.items.every((item) => item.thread.group === null)).toBe(true);

    // separate mode ignores vanilla thread.group and stores its own view-local groups.
    let views: ReadonlyArray<ThreadView> = [
      makeCustomView({ id: "sep", name: "Separate", groupMode: "separate" }),
    ];
    views = setThreadGroupsInView(views, "sep", [
      { threadKey: `${ENV_A}:t-2`, group: viewGroup },
      { threadKey: `${ENV_A}:t-3`, group: viewGroup },
    ]);
    const sepView = resolveActiveThreadView(views, "sep");
    const projected = projectThreadsForViewGroups([t1, t2, t3], sepView);
    expect(projected.map((t) => t.group?.id ?? null)).toEqual([null, "grp-view", "grp-view"]);
    // Vanilla shells were not mutated.
    expect(t1.group?.id).toBe("grp-default");
    expect(t3.group).toBeNull();

    // Renaming the view-local group updates only the view.
    const renamedViewGroup = { id: "grp-view", name: "Renamed Local" };
    views = editThreadGroupInView(views, "sep", "grp-view", renamedViewGroup, [t1, t2, t3]);
    const sepRenamed = resolveActiveThreadView(views, "sep");
    expect(resolveThreadGroupInView(sepRenamed, `${ENV_A}:t-2`, t2.group)?.name).toBe(
      "Renamed Local",
    );
    expect(t2.group?.name).toBe("Default Group");
  });

  it("inherits Default groups in inherit mode with sticky explicit ungroup and non-mutating overrides", () => {
    const t2 = makeThread("t-2", { group: defaultGroup });

    let views: ReadonlyArray<ThreadView> = [
      makeCustomView({ id: "inh", name: "Inherit", groupMode: "inherit" }),
    ];

    // Explicitly ungroup t-1 in this view, and override t-2 into viewGroup.
    views = setThreadGroupsInView(views, "inh", [
      { threadKey: `${ENV_A}:t-1`, group: null },
      { threadKey: `${ENV_A}:t-2`, group: viewGroup },
    ]);
    const inhView = resolveActiveThreadView(views, "inh");
    expect(inhView.ungroupedThreadKeys).toEqual([`${ENV_A}:t-1`]);

    // Even if Default later changes/re-adds t-1's group AND adds a new group on t-3:
    const t1RegroupedInDefault = makeThread("t-1", { group: renamedDefaultGroup });
    const t3NewlyGroupedInDefault = makeThread("t-3", { group: defaultGroup });
    const projected = projectThreadsForViewGroups(
      [t1RegroupedInDefault, t2, t3NewlyGroupedInDefault],
      inhView,
    );
    // t-1 stays ungrouped (sticky), t-2 keeps view override, t-3 inherits new Default group!
    expect(projected.map((t) => t.group?.id ?? null)).toEqual([null, "grp-view", "grp-default"]);

    // Explicitly assigning t-1 to a group in inherit clears its sticky ungroup.
    views = setThreadGroupsInView(views, "inh", [{ threadKey: `${ENV_A}:t-1`, group: viewGroup }]);
    const inhRegrouped = resolveActiveThreadView(views, "inh");
    expect(inhRegrouped.ungroupedThreadKeys).toEqual([]);
    expect(resolveThreadGroupInView(inhRegrouped, `${ENV_A}:t-1`, null)?.id).toBe("grp-view");
  });
});

describe("bulk hide/unhide and bulk action resolution", () => {
  it("hides and unhides multiple threads atomically and resolves bulk pin/hide plans", () => {
    const view = makeCustomView({ id: "bulk", name: "Bulk", pinMode: "separate" });
    const keys = [`${ENV_A}:t-1`, `${ENV_A}:t-2`, `${ENV_A}:t-3`];
    const hiddenViews = setThreadsHiddenInView([view], "bulk", keys, true);
    expect(resolveActiveThreadView(hiddenViews, "bulk").hiddenThreadKeys).toEqual(keys);

    const partiallyUnhidden = setThreadsHiddenInView(
      hiddenViews,
      "bulk",
      [keys[0]!, keys[2]!],
      false,
    );
    expect(resolveActiveThreadView(partiallyUnhidden, "bulk").hiddenThreadKeys).toEqual([keys[1]]);

    const threads = [
      makeThread("t-1", { pinnedAt: "2026-04-10T08:00:00.000Z" }),
      makeThread("t-2"),
    ];
    const disabledPinPlan = resolveBulkThreadActions({
      threads,
      now: NOW,
      settlementEnvironmentIds: new Set([ENV_A]),
      snoozeEnvironmentIds: new Set([ENV_A]),
      pinningEnvironmentIds: new Set([ENV_A]),
      titleRegenerationEnvironmentIds: new Set([ENV_A]),
      canOperateEnvironment: () => true,
      isTriageAllowed: () => true,
      pinningEnabled: false,
      isThreadHidden: (t) => t.id === "t-2",
    });
    expect(disabledPinPlan.pin).toEqual([]);
    expect(disabledPinPlan.unpin).toEqual([]);
    expect(disabledPinPlan.hide.map((t) => t.id)).toEqual(["t-1"]);
    expect(disabledPinPlan.unhide.map((t) => t.id)).toEqual(["t-2"]);
  });
});

describe("per-view 4h mailbox snooze with empty-queue auto-return", () => {
  it("holds snoozed threads out while queue is non-empty, auto-returns immediately when queue empties, and wakes after 4h", () => {
    const tA = makeThread("a", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const tB = makeThread("b", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:05:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const tC = makeThread("c", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:10:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });

    let views: ReadonlyArray<ThreadView> = [
      makeCustomView({ id: "inbox-a", name: "Inbox A", mode: "mailbox" }),
      makeCustomView({ id: "inbox-b", name: "Inbox B", mode: "mailbox" }),
    ];

    // Snooze C at 12:00 (expires 16:00) and A at 12:30 (expires 16:30) in Inbox A only.
    views = snoozeThreadInMailboxView(views, "inbox-a", tC, "2026-04-10T12:00:00.000Z");
    views = snoozeThreadInMailboxView(views, "inbox-a", tA, "2026-04-10T12:30:00.000Z");

    const inboxA = resolveActiveThreadView(views, "inbox-a");
    const inboxB = resolveActiveThreadView(views, "inbox-b");
    expect(MAILBOX_VIEW_SNOOZE_DURATION_MS).toBe(4 * 60 * 60 * 1000);
    expect(inboxA.mailboxSnoozes).toHaveLength(2);
    expect(inboxA.mailboxSnoozes[0]?.snoozedUntil).toBe("2026-04-10T16:00:00.000Z");
    expect(inboxB.mailboxSnoozes).toEqual([]);

    // While B is still unread in Inbox A, A and C stay out of activeThreads (and Inbox B is unaffected).
    const at1300 = "2026-04-10T13:00:00.000Z";
    const nonEmptyA = partitionThreadList({
      threads: [tA, tB, tC],
      now: at1300,
      mailboxMode: true,
      mailboxSnoozes: inboxA.mailboxSnoozes,
    });
    expect(nonEmptyA.activeThreads.map((t) => t.id)).toEqual(["b"]);
    expect(nonEmptyA.mailboxSnoozedThreads.map((t) => t.id)).toEqual(["c", "a"]);
    expect(nonEmptyA.nextSnoozeWakeAt).toBe("2026-04-10T16:00:00.000Z");

    const unaffectedB = partitionThreadList({
      threads: [tA, tB, tC],
      now: at1300,
      mailboxMode: true,
      mailboxSnoozes: inboxB.mailboxSnoozes,
    });
    expect(unaffectedB.activeThreads.map((t) => t.id)).toHaveLength(3);

    // The instant the last regular unread item B leaves the queue (marked read), C and A auto-return
    // immediately ordered by soonest snooze expiry / oldest snoozed first!
    const tBRead = makeThread("b", {
      lastVisitedAt: "2026-04-10T13:05:00.000Z",
      latestRun: tB.latestRun,
    });
    const emptyQueueReturn = partitionThreadList({
      threads: [tA, tBRead, tC],
      now: "2026-04-10T13:06:00.000Z",
      mailboxMode: true,
      mailboxSnoozes: inboxA.mailboxSnoozes,
    });
    expect(emptyQueueReturn.activeThreads.map((t) => t.id)).toEqual(["c", "a"]);
    expect(emptyQueueReturn.mailboxSnoozedThreads).toEqual([]);

    // After 4 hours elapse (16:00), C returns normally even though B is still unread, while A (16:30) stays snoozed.
    const after4hForC = partitionThreadList({
      threads: [tA, tB, tC],
      now: "2026-04-10T16:00:00.000Z",
      mailboxMode: true,
      mailboxSnoozes: inboxA.mailboxSnoozes,
    });
    expect(after4hForC.activeThreads.map((t) => t.id).sort()).toEqual(["b", "c"]);
    expect(after4hForC.mailboxSnoozedThreads.map((t) => t.id)).toEqual(["a"]);
    expect(after4hForC.nextSnoozeWakeAt).toBe("2026-04-10T16:30:00.000Z");

    // A newer run completion after snoozedAt invalidates the snooze before 4 hours elapse.
    const tANewCompletion = makeThread("a", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T13:15:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    expect(
      isMailboxViewSnoozeActive(
        tANewCompletion,
        inboxA.mailboxSnoozes.find((s) => s.threadKey === `${ENV_A}:a`),
        { now: "2026-04-10T13:20:00.000Z" },
      ),
    ).toBe(false);

    // Clearing snooze removes it across views (used on send or Cmd+Enter mark-read).
    const cleared = clearMailboxViewSnooze(views, `${ENV_A}:c`);
    expect(
      resolveActiveThreadView(cleared, "inbox-a").mailboxSnoozes.map((s) => s.threadKey),
    ).toEqual([`${ENV_A}:a`]);
  });

  it("surfaces urgent threads at the top of mailbox views, overriding deferrals, per-view snoozes, and working/notSettled shelves", () => {
    const unread = makeThread("unread", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T11:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const deferredUrgent = makeThread("deferred-urgent", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T09:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const workingUrgent = makeThread("working-urgent", {
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const readIdleUrgent = makeThread("read-idle-urgent", {
      lastVisitedAt: "2026-04-10T11:30:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const deferrals = deferMailboxThread([], deferredUrgent, "2026-04-10T11:30:00.000Z");
    const viewsWithSnooze = snoozeThreadInMailboxView(
      [makeCustomView({ id: "inbox-urgent", name: "Urgent Inbox", mode: "mailbox" })],
      "inbox-urgent",
      deferredUrgent,
      "2026-04-10T11:30:00.000Z",
    );
    const inboxUrgent = resolveActiveThreadView(viewsWithSnooze, "inbox-urgent");
    const urgentThreads: UrgentThreadMap = new Map([
      [
        urgentThreadMapKey({ environmentId: ENV_A, threadId: deferredUrgent.id }),
        {
          messageId: MessageId.make("t3-user-msg:1"),
          threadId: deferredUrgent.id,
          environmentId: ENV_A,
          executiveSummary: "Deferred urgent",
          urgentAt: "2026-04-10T11:50:00.000Z",
        },
      ],
      [
        urgentThreadMapKey({ environmentId: ENV_A, threadId: workingUrgent.id }),
        {
          messageId: MessageId.make("t3-user-msg:2"),
          threadId: workingUrgent.id,
          environmentId: ENV_A,
          executiveSummary: "Working urgent",
          urgentAt: "2026-04-10T11:55:00.000Z",
        },
      ],
      [
        urgentThreadMapKey({ environmentId: ENV_A, threadId: readIdleUrgent.id }),
        {
          messageId: MessageId.make("t3-user-msg:3"),
          threadId: readIdleUrgent.id,
          environmentId: ENV_A,
          executiveSummary: "Read-idle urgent",
          urgentAt: "2026-04-10T11:52:00.000Z",
        },
      ],
    ]);

    expect(isThreadInMailQueue(workingUrgent, { now: NOW, urgentThreads })).toBe(true);
    expect(isThreadInMailQueue(readIdleUrgent, { now: NOW, urgentThreads })).toBe(true);

    const partition = partitionThreadList({
      threads: [unread, deferredUrgent, workingUrgent, readIdleUrgent],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferrals,
      mailboxSnoozes: inboxUrgent.mailboxSnoozes,
      urgentThreads,
    });

    expect(partition.activeThreads.map((t) => t.id)).toEqual([
      "working-urgent",
      "read-idle-urgent",
      "deferred-urgent",
      "unread",
    ]);
    expect(partition.workingThreads).toEqual([]);
    expect(partition.notSettledThreads).toEqual([]);
    expect(partition.mailboxSnoozedThreads).toEqual([]);

    const layout = buildThreadListItems({
      threads: [unread, deferredUrgent, workingUrgent, readIdleUrgent],
      environmentId: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferrals,
      mailboxSnoozes: inboxUrgent.mailboxSnoozes,
      urgentThreads,
    });
    expect(layout.items.map((item) => item.thread.id)).toEqual([
      "working-urgent",
      "read-idle-urgent",
      "deferred-urgent",
      "unread",
    ]);

    // Clearing urgentThreads returns threads to their normal shelves and deferral order.
    const clearedPartition = partitionThreadList({
      threads: [unread, deferredUrgent, workingUrgent, readIdleUrgent],
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferrals,
      urgentThreads: new Map(),
    });
    expect(clearedPartition.activeThreads.map((t) => t.id)).toEqual(["unread", "deferred-urgent"]);
    expect(clearedPartition.workingThreads.map((t) => t.id)).toEqual(["working-urgent"]);
    expect(clearedPartition.notSettledThreads.map((t) => t.id)).toEqual(["read-idle-urgent"]);
  });

  it("builds working-requeue deferral metadata and gates empty-composer mailbox requeue eligibility", () => {
    const anchor = findLastUserMessageAnchor({
      visibleTurnItems: [
        {
          item: {
            type: "user_message",
            messageId: MessageId.make("user-1"),
            text: "Check retry behavior",
          },
        },
        {
          item: {
            type: "user_message",
            messageId: MessageId.make("delegated-1"),
            text: "Child task update",
            senderThreadId: ThreadId.make("child-1"),
          },
        },
      ],
    });
    expect(anchor).toEqual({ id: MessageId.make("user-1"), text: "Check retry behavior" });

    expect(
      buildMailboxDeferralOptions({ isWorking: false, anchorMessage: anchor }),
    ).toBeUndefined();
    expect(buildMailboxDeferralOptions({ isWorking: true, anchorMessage: anchor })).toEqual({
      requeuedWhileWorking: true,
      anchorMessageId: MessageId.make("user-1"),
      anchorMessageText: "Check retry behavior",
    });

    const topLevel = makeThread("top-level");
    const archived = makeThread("archived", { archivedAt: NOW });
    const delegated = makeThread("delegated", {
      delegatedFrom: {
        environmentId: ENV_A,
        threadId: topLevel.id,
        title: "Parent",
      } as EnvironmentThreadShell["delegatedFrom"],
    });
    const subagent = makeThread("subagent", {
      lineage: {
        parentThreadId: topLevel.id,
        relationshipToParent: "subagent",
        rootThreadId: topLevel.id,
      } as EnvironmentThreadShell["lineage"],
    });

    expect(isThreadMailboxQueueable(topLevel)).toBe(true);
    expect(isThreadMailboxQueueable(archived)).toBe(false);
    expect(isThreadMailboxQueueable(delegated)).toBe(false);
    expect(isThreadMailboxQueueable(subagent)).toBe(false);

    const eligible = {
      isMailboxMode: true,
      isDraft: false,
      queueable: true,
      hasContent: false,
      editingQueuedMessage: false,
      dictationActive: false,
      pendingInput: false,
      interactionLocked: false,
    } as const;
    expect(canShowMailboxComposerRequeue(eligible)).toBe(true);
    expect(canShowMailboxComposerRequeue({ ...eligible, isMailboxMode: false })).toBe(false);
    expect(canShowMailboxComposerRequeue({ ...eligible, isDraft: true })).toBe(false);
    expect(canShowMailboxComposerRequeue({ ...eligible, queueable: false })).toBe(false);
    expect(canShowMailboxComposerRequeue({ ...eligible, hasContent: true })).toBe(false);
    expect(canShowMailboxComposerRequeue({ ...eligible, editingQueuedMessage: true })).toBe(false);
    expect(canShowMailboxComposerRequeue({ ...eligible, dictationActive: true })).toBe(false);
    expect(canShowMailboxComposerRequeue({ ...eligible, pendingInput: true })).toBe(false);
    expect(canShowMailboxComposerRequeue({ ...eligible, interactionLocked: true })).toBe(false);
  });

  it("places globally settled workspace threads exclusively in settledThreads in Mailbox mode even with unseen completion, working-requeue deferral, mailbox snooze, sentFrom, or superseded urgent entry", () => {
    const personal: T3WorkspaceProfile = {
      id: "personal",
      name: "Personal",
      createdAt: IsoDateTime.make("2026-04-01T00:00:00.000Z"),
      threadViews: [],
      mailboxQueueDeferrals: [],
    };
    const workspaces = [personal, EVERYTHING_WORKSPACE_PROFILE];
    const settledThreadId = ThreadId.make("agent-self-settled");
    const settledKey = `${ENV_A}:${settledThreadId}`;

    const rawSettled = makeThread("agent-self-settled", {
      settledOverride: "settled",
      settledAt: "2026-04-10T11:58:00.000Z",
      lastVisitedAt: "2026-04-10T11:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T11:57:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const activeUnread = makeThread("still-active", {
      lastVisitedAt: "2026-04-10T10:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T11:30:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });

    const staleWorkspaceStates: ThreadWorkspaceStateEntry[] = [
      {
        threadId: settledThreadId,
        workspaceId: "personal",
        seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
        sentFromWorkspaceId: "work",
        settledAt: null,
        archivedAt: null,
        pinnedAt: IsoDateTime.make("2026-04-10T10:05:00.000Z"),
        group: null,
      },
    ];

    const deferrals = deferMailboxThread([], rawSettled, "2026-04-10T11:40:00.000Z", {
      requeuedWhileWorking: true,
      anchorMessageId: "m-1",
      anchorMessageText: "finish this up",
    });
    const viewsWithSnooze = snoozeThreadInMailboxView(
      [makeCustomView({ id: "mailbox-settle", name: "Mailbox", mode: "mailbox" })],
      "mailbox-settle",
      rawSettled,
      "2026-04-10T11:45:00.000Z",
    );
    const mailboxView = resolveActiveThreadView(viewsWithSnooze, "mailbox-settle");
    const supersededUrgentThreads: UrgentThreadMap = new Map([
      [
        urgentThreadMapKey({ environmentId: ENV_A, threadId: settledThreadId }),
        {
          messageId: MessageId.make("t3-user-msg:old-urgent"),
          threadId: settledThreadId,
          environmentId: ENV_A,
          executiveSummary: "Earlier urgent notice",
          urgentAt: "2026-04-10T11:50:00.000Z",
        },
      ],
    ]);

    for (const activeWorkspace of [personal, EVERYTHING_WORKSPACE_PROFILE]) {
      const projectedSettled = projectThreadShellForWorkspace(rawSettled, {
        activeWorkspace,
        workspaces,
        defaultWorkspaceId: "personal",
        statesForThread: staleWorkspaceStates,
        statesLoaded: true,
      });

      expect(projectedSettled.settledOverride).toBe("settled");
      expect(hasUnseenCompletion(projectedSettled)).toBe(false);
      expect(hasUnseenCompletion(activeUnread)).toBe(true);
      expect(
        isThreadInMailQueue(projectedSettled, {
          now: NOW,
          deferral: deferrals[0],
          urgentThreads: supersededUrgentThreads,
        }),
      ).toBe(false);

      const partition = partitionThreadList({
        threads: [projectedSettled, activeUnread],
        now: NOW,
        mailboxMode: true,
        sentFromThreadKeys: new Set([settledKey]),
        mailboxQueueDeferrals: deferrals,
        mailboxSnoozes: mailboxView.mailboxSnoozes,
        urgentThreads: supersededUrgentThreads,
      });
      expect(partition.settledThreads.map((t) => t.id)).toEqual(["agent-self-settled"]);
      expect(partition.activeThreads.map((t) => t.id)).toEqual(["still-active"]);
      expect(partition.notSettledThreads).toEqual([]);
      expect(partition.workingThreads).toEqual([]);
      expect(partition.mailboxSnoozedThreads).toEqual([]);
    }
  });
});
