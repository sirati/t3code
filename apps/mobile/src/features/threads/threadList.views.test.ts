import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  buildThreadListItems,
  buildThreadListRowItems,
  deferMailboxThread,
  resolveNextMailboxThread,
} from "@t3tools/client-runtime/state/thread-list";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_THREAD_VIEW, type ThreadView } from "@t3tools/contracts/threadViews";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  planMobileMailboxAdvanceTarget,
  selectMobileMailboxPrefetchTargets,
} from "./mobileMailboxAdvance";
import { parseActiveThreadPath } from "../keyboard/hardwareKeyboardCommands";
import { isThreadListRowItem } from "./threadList";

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
    modelSelection: {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5",
    },
    pullRequests: [],
    linkedPullRequest: null,
    branchPullRequest: null,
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

  it("isolates mobile pinned threads across separate, inherit, same_as_default, and disabled pinModes", () => {
    const tDefaultPinned = makeShell("default-pinned", {
      pinnedAt: "2026-04-10T08:00:00.000Z",
    });
    const tViewPinned = makeShell("view-pinned");
    const tOther = makeShell("other");

    // separate: ignores global pinnedAt, pins only view's pinnedThreadKeys in order.
    const separateLayout = buildThreadListItems({
      threads: [tDefaultPinned, tViewPinned, tOther],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      pinMode: "separate",
      pinnedThreadKeys: new Set([`${ENV}:view-pinned`]),
      pinnedThreadOrder: [`${ENV}:view-pinned`],
    });
    expect(separateLayout.items.map((item) => [item.thread.id, item.pinned])).toEqual([
      ["view-pinned", true],
      ["default-pinned", false],
      ["other", false],
    ]);

    // inherit: inherits default-pinned unless in unpinnedThreadKeys, plus view-pinned.
    const inheritLayout = buildThreadListItems({
      threads: [tDefaultPinned, tViewPinned, tOther],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      pinMode: "inherit",
      pinnedThreadKeys: new Set([`${ENV}:view-pinned`]),
      unpinnedThreadKeys: new Set([`${ENV}:default-pinned`]),
      pinnedThreadOrder: [`${ENV}:view-pinned`],
    });
    expect(inheritLayout.items.map((item) => [item.thread.id, item.pinned])).toEqual([
      ["view-pinned", true],
      ["default-pinned", false],
      ["other", false],
    ]);

    // disabled: never pins anything.
    const disabledLayout = buildThreadListItems({
      threads: [tDefaultPinned, tViewPinned, tOther],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      pinMode: "disabled",
      pinnedThreadKeys: new Set([`${ENV}:view-pinned`]),
    });
    expect(disabledLayout.items.every((item) => item.pinned === false)).toBe(true);
  });

  it("applies mobile groupMode disabled, separate, same_as_default, and inherit", () => {
    const defaultGroup = { id: "g-default", name: "Default Group" };
    const localGroup = { id: "g-local", name: "Local Group" };
    const t1 = makeShell("t-1", { group: defaultGroup });
    const t2 = makeShell("t-2", { group: defaultGroup });
    const t3 = makeShell("t-3");

    const disabledLayout = buildThreadListItems({
      threads: [t1, t2, t3],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      groupMode: "disabled",
    });
    expect(disabledLayout.groupHeadings ?? []).toEqual([]);
    expect(disabledLayout.items.every((item) => item.thread.group === null)).toBe(true);

    const separateLayout = buildThreadListItems({
      threads: [t1, t2, t3],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      groupMode: "separate",
      viewThreadGroups: [
        { threadKey: `${ENV}:t-2`, group: localGroup },
        { threadKey: `${ENV}:t-3`, group: localGroup },
      ],
    });
    expect(separateLayout.groupHeadings?.map((entry) => entry.heading.group.name)).toEqual([
      "Local Group",
    ]);
    expect(separateLayout.items.find((item) => item.thread.id === "t-1")?.thread.group).toBeNull();

    const inheritLayout = buildThreadListItems({
      threads: [t1, t2, t3],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      groupMode: "inherit",
      viewThreadGroups: [{ threadKey: `${ENV}:t-3`, group: localGroup }],
      ungroupedThreadKeys: [`${ENV}:t-1`],
    });
    expect(
      inheritLayout.items.map((item) => [item.thread.id, item.thread.group?.id ?? null]),
    ).toContainEqual(["t-1", null]);
    expect(
      inheritLayout.items.map((item) => [item.thread.id, item.thread.group?.id ?? null]),
    ).toContainEqual(["t-2", "g-default"]);
    expect(
      inheritLayout.items.map((item) => [item.thread.id, item.thread.group?.id ?? null]),
    ).toContainEqual(["t-3", "g-local"]);
  });

  it("orders mobile mailbox queue strictly FIFO and advances from a middle thread back to the top", () => {
    const doneOld = makeShell("done-old", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T09:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const doneMid = makeShell("done-mid", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const justFinished = makeShell("just-finished", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T11:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });

    const layout = buildThreadListItems({
      threads: [justFinished, doneMid, doneOld],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
    });
    expect(layout.items.map((item) => item.thread.id)).toEqual([
      "done-old",
      "done-mid",
      "just-finished",
    ]);
    expect(layout.mailboxQueueThreads?.map((thread) => thread.id)).toEqual([
      "done-old",
      "done-mid",
      "just-finished",
    ]);
    // Finishing/acting on the middle thread returns to the top of the FIFO queue.
    expect(resolveNextMailboxThread(layout.mailboxQueueThreads ?? [], `${ENV}:done-mid`)?.id).toBe(
      "done-old",
    );

    // Empty-Enter requeue pushes done-old to the very back behind just-finished.
    const deferrals = deferMailboxThread([], doneOld, "2026-04-10T11:10:00.000Z");
    const requeued = buildThreadListItems({
      threads: [justFinished, doneMid, doneOld],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
      mailboxQueueDeferrals: deferrals,
    });
    expect(requeued.mailboxQueueThreads?.map((thread) => thread.id)).toEqual([
      "done-mid",
      "just-finished",
      "done-old",
    ]);
  });

  it("jumps pending secret and input threads to the top of the mobile mailbox queue ahead of older done threads", () => {
    const doneOld = makeShell("done-old", {
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T09:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const askingInput = makeShell("asking-input", {
      hasPendingUserInput: true,
      pendingUserInputAt: "2026-04-10T11:02:00.000Z",
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const askingSecret = makeShell("asking-secret", {
      hasPendingUserInput: true,
      hasPendingSecret: true,
      pendingUserInputAt: "2026-04-10T11:06:00.000Z",
      pendingSecretAt: "2026-04-10T11:06:00.000Z",
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });
    const subagentSecret = makeShell("subagent-secret", {
      pendingSubagentRequest: "secret",
      updatedAt: "2026-04-10T11:08:00.000Z",
      runtime: { status: "running" } as EnvironmentThreadShell["runtime"],
    });

    const layout = buildThreadListItems({
      threads: [doneOld, subagentSecret, askingSecret, askingInput],
      environmentId: null,
      projectRefs: null,
      searchQuery: "",
      now: NOW,
      mailboxMode: true,
    });
    expect(layout.workingCount).toBe(0);
    expect(layout.items.map((item) => item.thread.id)).toEqual([
      "asking-input",
      "asking-secret",
      "subagent-secret",
      "done-old",
    ]);
    expect(resolveNextMailboxThread(layout.mailboxQueueThreads ?? [], `${ENV}:done-old`)?.id).toBe(
      "asking-input",
    );
  });

  it("advances to the top of the unfiltered FIFO mailbox queue and closes search even when opened from search", () => {
    const mailboxView: ThreadView = {
      ...DEFAULT_THREAD_VIEW,
      id: "view-mailbox",
      name: "Inbox",
      mode: "mailbox",
    };
    const topUnread = makeShell("top-unread", {
      title: "Alpha Urgent Fix",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T09:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const secondUnread = makeShell("second-unread", {
      title: "Beta Follow-up",
      lastVisitedAt: "2026-04-10T08:00:00.000Z",
      latestRun: {
        status: "completed",
        completedAt: "2026-04-10T10:00:00.000Z",
      } as EnvironmentThreadShell["latestRun"],
    });
    const searchedThread = makeShell("searched-settled", {
      title: "Zebra Search Match",
      settledOverride: "settled",
      settledAt: "2026-04-10T09:30:00.000Z",
    });

    // Even when the rendered list is filtered to a search query matching only `searched-settled`,
    // `mailboxQueueThreads` stays populated with the unfiltered mailbox queue.
    const searchedLayout = buildThreadListItems({
      threads: [secondUnread, searchedThread, topUnread],
      environmentId: null,
      projectRefs: null,
      searchQuery: "Zebra",
      now: NOW,
      mailboxMode: true,
    });
    expect(searchedLayout.items.map((item) => item.thread.id)).toEqual(["searched-settled"]);
    expect(searchedLayout.mailboxQueueThreads?.map((thread) => thread.id)).toEqual([
      "top-unread",
      "second-unread",
    ]);

    const onClearSearch = vi.fn();
    const onSelectThread = vi.fn();
    const advanceFromSearch = planMobileMailboxAdvanceTarget({
      activeView: mailboxView,
      mailboxQueueDeferrals: [],
      threads: [secondUnread, searchedThread, topUnread],
      environmentId: null,
      projectRefs: null,
      now: NOW,
      otherWorkspaceThreadKeys: new Set(),
      sentFromThreadKeys: new Set(),
      queuedThreadKeys: new Set(),
      threadRef: { environmentId: ENV, threadId: searchedThread.id },
      onClearSearch,
      onSelectThread,
    });

    expect(advanceFromSearch()).toBe(true);
    expect(onClearSearch).toHaveBeenCalledTimes(1);
    expect(onSelectThread).toHaveBeenCalledTimes(1);
    expect(onSelectThread.mock.calls[0]?.[0]?.id).toBe("top-unread");

    // Requeuing the top thread closes search and advances to the next remaining thread (`second-unread`).
    const deferrals = deferMailboxThread([], topUnread, "2026-04-10T11:30:00.000Z");
    const onClearAfterRequeue = vi.fn();
    const onSelectAfterRequeue = vi.fn();
    const advanceAfterRequeue = planMobileMailboxAdvanceTarget({
      activeView: mailboxView,
      mailboxQueueDeferrals: deferrals,
      threads: [secondUnread, searchedThread, topUnread],
      environmentId: null,
      projectRefs: null,
      now: NOW,
      otherWorkspaceThreadKeys: new Set(),
      sentFromThreadKeys: new Set(),
      queuedThreadKeys: new Set(),
      threadRef: { environmentId: ENV, threadId: topUnread.id },
      onClearSearch: onClearAfterRequeue,
      onSelectThread: onSelectAfterRequeue,
    });
    expect(advanceAfterRequeue()).toBe(true);
    expect(onClearAfterRequeue).toHaveBeenCalledTimes(1);
    expect(onSelectAfterRequeue.mock.calls[0]?.[0]?.id).toBe("second-unread");

    // At inbox zero (only the current thread left), advancing still closes search and returns false.
    const onClearAtZero = vi.fn();
    const onSelectAtZero = vi.fn();
    const advanceAtZero = planMobileMailboxAdvanceTarget({
      activeView: mailboxView,
      mailboxQueueDeferrals: [],
      threads: [topUnread],
      environmentId: null,
      projectRefs: null,
      now: NOW,
      otherWorkspaceThreadKeys: new Set(),
      sentFromThreadKeys: new Set(),
      queuedThreadKeys: new Set(),
      threadRef: { environmentId: ENV, threadId: topUnread.id },
      onClearSearch: onClearAtZero,
      onSelectThread: onSelectAtZero,
    });
    expect(advanceAtZero()).toBe(false);
    expect(onClearAtZero).toHaveBeenCalledTimes(1);
    expect(onSelectAtZero).not.toHaveBeenCalled();
  });

  it("predicts next-3 mailbox prefetch targets in exact jump order across queue positions and snoozed fallback", () => {
    const makeUnread = (id: string, completedAt: string) =>
      makeShell(id, {
        createdAt: completedAt,
        updatedAt: completedAt,
        lastVisitedAt: "2026-04-10T08:00:00.000Z",
        latestRun: {
          runId: `run-${id}`,
          status: "completed",
          requestedAt: null,
          startedAt: null,
          completedAt,
          assistantMessageId: null,
        } as EnvironmentThreadShell["latestRun"],
      });

    const threads = [
      makeUnread("t1", "2026-04-10T09:00:00.000Z"),
      makeUnread("t2", "2026-04-10T09:05:00.000Z"),
      makeUnread("t3", "2026-04-10T09:10:00.000Z"),
      makeUnread("t4", "2026-04-10T09:15:00.000Z"),
      makeUnread("t5", "2026-04-10T09:20:00.000Z"),
      makeUnread("t6", "2026-04-10T09:25:00.000Z"),
    ];

    const mailboxView: ThreadView = {
      ...DEFAULT_THREAD_VIEW,
      id: "view-mb-prefetch",
      name: "Mailbox Prefetch",
      mode: "mailbox",
    };

    const baseInput = {
      activeView: mailboxView,
      mailboxQueueDeferrals: [],
      threads,
      environmentId: null,
      projectRefs: null,
      now: NOW,
      otherWorkspaceThreadKeys: new Set<string>(),
      sentFromThreadKeys: new Set<string>(),
      queuedThreadKeys: new Set<string>(),
    };

    // List view (no thread open) pre-downloads [t1, t2, t3]
    expect(
      selectMobileMailboxPrefetchTargets({ ...baseInput, currentThreadKey: null }).map(
        (target) => target.ref.threadId,
      ),
    ).toEqual(["t1", "t2", "t3"]);

    // At position 5, predicted targets are [t1, t2, t3] and actual advance lands on t1
    const fromFive = selectMobileMailboxPrefetchTargets({
      ...baseInput,
      currentThreadKey: `${ENV}:t5`,
    });
    expect(fromFive.map((target) => target.ref.threadId)).toEqual(["t1", "t2", "t3"]);
    const selectedFromFive: string[] = [];
    planMobileMailboxAdvanceTarget({
      ...baseInput,
      threadRef: { environmentId: ENV, threadId: ThreadId.make("t5") },
      onSelectThread: (thread) => selectedFromFive.push(thread.id),
    })();
    expect(selectedFromFive).toEqual([fromFive[0]?.ref.threadId]);

    // Jumping to position 1 shifts targets to [t2, t3, t4]
    expect(
      selectMobileMailboxPrefetchTargets({
        ...baseInput,
        currentThreadKey: `${ENV}:t1`,
      }).map((target) => target.ref.threadId),
    ).toEqual(["t2", "t3", "t4"]);

    // With fewer than 3 remaining queue threads, fills remaining slots from mailbox snoozed fallback
    const snoozedView: ThreadView = {
      ...mailboxView,
      mailboxSnoozes: [
        {
          threadKey: `${ENV}:t3`,
          snoozedAt: "2026-04-10T10:00:00.000Z",
          snoozedUntil: "2026-04-10T14:00:00.000Z",
          runCompletedAt: "2026-04-10T09:10:00.000Z",
        },
        {
          threadKey: `${ENV}:t4`,
          snoozedAt: "2026-04-10T10:01:00.000Z",
          snoozedUntil: "2026-04-10T14:01:00.000Z",
          runCompletedAt: "2026-04-10T09:15:00.000Z",
        },
      ],
    };
    expect(
      selectMobileMailboxPrefetchTargets({
        ...baseInput,
        activeView: snoozedView,
        threads: threads.slice(0, 4),
        currentThreadKey: `${ENV}:t1`,
      }).map((target) => target.ref.threadId),
    ).toEqual(["t2", "t3", "t4"]);
  });

  it("parses active thread paths with subroutes and query parameters cleanly", () => {
    expect(parseActiveThreadPath("/threads/env-1/t-5")).toEqual({
      environmentId: "env-1",
      threadId: "t-5",
    });
    expect(parseActiveThreadPath("/threads/env-1/t-5/terminal")).toEqual({
      environmentId: "env-1",
      threadId: "t-5",
    });
    expect(parseActiveThreadPath("/threads/env-1/t-5?inspector=preview")).toEqual({
      environmentId: "env-1",
      threadId: "t-5",
    });
    expect(parseActiveThreadPath("/")).toBeNull();
    expect(parseActiveThreadPath("/threads?draft=1")).toBeNull();
  });
});
