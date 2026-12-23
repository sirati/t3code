import {
  DEFAULT_THREAD_VIEW,
  DEFAULT_THREAD_VIEW_ID,
  EnvironmentId,
  ProjectId,
  ThreadId,
  type ThreadView,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import type { EnvironmentThreadShell } from "./models.ts";
import {
  buildThreadListItems,
  buildThreadListRowItems,
  clearMailboxDeferral,
  createThreadViewId,
  deferMailboxThread,
  deleteThreadView,
  findMailboxWorkingRequeueReminder,
  isMailboxDeferralActive,
  isThreadInMailQueue,
  partitionThreadList,
  resolveActiveThreadView,
  resolveEffectiveWorkingVisibility,
  resolveNextMailboxThread,
  resolveThreadViews,
  setThreadHiddenInView,
  threadViewNameError,
  upsertThreadView,
} from "./threadList.ts";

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

    expect(partition.activeThreads.map((t) => t.id)).toEqual(["unread", "approval"]);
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

  it("resolves next mailbox thread and returns null at inbox zero", () => {
    const a = makeThread("a");
    const b = makeThread("b");
    const c = makeThread("c");
    expect(resolveNextMailboxThread([a, b, c], `${ENV_A}:a`)?.id).toBe("b");
    expect(resolveNextMailboxThread([a, b, c], `${ENV_A}:c`)?.id).toBe("a");
    expect(resolveNextMailboxThread([a], `${ENV_A}:a`)).toBeNull();
    expect(resolveNextMailboxThread([], `${ENV_A}:a`)).toBeNull();
  });
});
