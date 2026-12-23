import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { deferMailboxThread } from "@t3tools/client-runtime/state/thread-list";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { buildThreadListItems, buildThreadListRowItems, isThreadListRowItem } from "./threadList";

const ENV = EnvironmentId.make("env-mobile");
const PROJ = ProjectId.make("proj-1");
const NOW = "2026-04-10T12:00:00.000Z";

function makeShell(
  id: string,
  overrides: Partial<EnvironmentThreadShell> = {},
): EnvironmentThreadShell {
  return {
    id: ThreadId.make(id),
    environmentId: ENV,
    projectId: PROJ,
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
  } as EnvironmentThreadShell;
}

describe("mobile threadList views, mailbox Not Settled, and Hidden shelves", () => {
  it("builds mailbox queue with collapsed Not Settled and Hidden shelves", () => {
    const unread = makeShell("unread", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const readIdle = makeShell("read-idle", {
      lastVisitedAt: "2026-04-10T11:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const hidden = makeShell("hidden");

    const layout = buildThreadListItems({
      threads: [unread, readIdle, hidden],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
      hiddenThreadKeys: new Set([`${ENV}:hidden`]),
      notSettledShelfExpanded: false,
      hiddenShelfExpanded: false,
    });

    expect(layout.items.map((item) => item.thread.id)).toEqual(["unread"]);
    expect(layout.notSettledCount).toBe(1);
    expect(layout.hiddenCount).toBe(1);

    const rows = buildThreadListRowItems({
      items: layout.items,
      pendingTasks: [],
      notSettledCount: layout.notSettledCount,
      notSettledShelfExpanded: false,
      notSettledShelfHeaderIndex: layout.notSettledShelfHeaderIndex,
      hiddenCount: layout.hiddenCount,
      hiddenShelfExpanded: false,
      hiddenShelfHeaderIndex: layout.hiddenShelfHeaderIndex,
    });

    expect(rows.every(isThreadListRowItem)).toBe(true);
    expect(rows.map((row) => row.type)).toEqual([
      "list-thread",
      "list-not-settled-shelf",
      "list-hidden-shelf",
    ]);
  });

  it("temporarily shows a selected working thread when hideWorkingShelf is enabled and keeps requeued working threads in mail queue", () => {
    const unread = makeShell("unread", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const workingA = makeShell("working-a", {
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const workingB = makeShell("working-b", {
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });

    const selectedWorkingLayout = buildThreadListItems({
      threads: [unread, workingA, workingB],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
      hideWorkingShelf: true,
      workingShelfExpanded: true,
      selectedThreadKey: `${ENV}:working-a`,
    });
    expect(selectedWorkingLayout.workingCount).toBe(1);
    expect(selectedWorkingLayout.workingShelfHeaderIndex).toBe(1);
    expect(selectedWorkingLayout.items.map((item) => item.thread.id)).toEqual([
      "unread",
      "working-a",
    ]);

    const selectedWorkingRows = buildThreadListRowItems({
      items: selectedWorkingLayout.items,
      pendingTasks: [],
      workingCount: selectedWorkingLayout.workingCount,
      workingShelfExpanded: false,
      workingShelfDisabled: true,
      workingShelfHeaderIndex: selectedWorkingLayout.workingShelfHeaderIndex,
    });
    expect(selectedWorkingRows.map((row) => row.type)).toEqual([
      "list-thread",
      "list-working-shelf",
      "list-thread",
    ]);
    expect(selectedWorkingRows[1]).toMatchObject({
      type: "list-working-shelf",
      count: 1,
      expanded: false,
      disabled: true,
    });

    const deferrals = deferMailboxThread([], workingA, "2026-04-10T11:30:00.000Z", {
      requeuedWhileWorking: true,
      anchorMessageId: "msg-5",
      anchorMessageText: "Double check retry backoff",
    });
    const requeuedLayout = buildThreadListItems({
      threads: [unread, workingA, workingB],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
      hideWorkingShelf: true,
      mailboxQueueDeferrals: deferrals,
      selectedThreadKey: `${ENV}:unread`,
    });
    expect(requeuedLayout.workingCount).toBe(0);
    expect(requeuedLayout.items.map((item) => item.thread.id)).toEqual(["unread", "working-a"]);
  });
});
