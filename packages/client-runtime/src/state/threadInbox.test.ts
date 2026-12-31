import { EnvironmentId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2PendingBackgroundTask,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import { presentThreadShell, shellRuntime } from "./models.ts";
import { presentPendingBackgroundWork } from "./threadExecution.ts";
import {
  createInboxReturnTracker,
  isThreadWorking,
  sortInboxThreadsByReturn,
} from "./threadInbox.ts";
import { partitionThreadList } from "./threadList.ts";
import { resolveThreadListStatus } from "./threadStatus.ts";

const environmentId = EnvironmentId.make("environment-1");

function thread(id: string, working: boolean) {
  return {
    id: ThreadId.make(id),
    environmentId,
    createdAt: "2026-06-01T00:00:00.000Z",
    unsettledAt: null,
    latestRun: null,
    hasActionableProposedPlan: false,
    hasPendingApprovals: false,
    hasPendingUserInput: false,
    interactionMode: "default" as const,
    runtime: working
      ? {
          status: "running" as const,
          activeRunId: null,
          providerInstanceId: ProviderInstanceId.make("codex"),
          providerName: "Codex",
          lastError: null,
          updatedAt: "2026-06-01T00:00:00.000Z",
        }
      : null,
  };
}

describe("createInboxReturnTracker", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(10_000);
  });
  afterEach(() => {
    vi.clearAllTimers();
    vi.useRealTimers();
  });
  it("stamps a thread when it stops working, but never on the first observation", () => {
    const tracker = createInboxReturnTracker();
    const first = tracker.observe([thread("a", true), thread("b", false)]);
    expect(first.returnedAt(thread("a", true))).toBeUndefined();
    expect(first.returnedAt(thread("b", false))).toBeUndefined();

    const held = tracker.observe([thread("a", false), thread("b", false)]);
    vi.advanceTimersByTime(2_000);
    const second = tracker.observe([thread("a", false), thread("b", false)]);
    expect(second.returnedAt(thread("a", false))).toBeDefined();
    expect(second.returnedAt(thread("b", false))).toBeUndefined();
    expect(tracker.returnedAt(thread("a", false))).toBe(second.returnedAt(thread("a", false)));
    // An earlier observation keeps its answer, so lists built from it stay valid.
    expect(held.isWorking(thread("a", false))).toBe(true);
    expect(held.returnedAt(thread("a", false))).toBeUndefined();
  });

  it("holds only placement, then expires and notifies without another shell event", () => {
    const tracker = createInboxReturnTracker();
    const notify = vi.fn();
    const unsubscribe = tracker.subscribe(notify);
    tracker.observe([thread("a", true)]);
    tracker.observe([thread("a", false)]);
    expect(isThreadWorking(thread("a", false))).toBe(false);
    expect(tracker.isWorking(thread("a", false))).toBe(true);
    vi.advanceTimersByTime(1_999);
    tracker.observe([thread("a", false)]);
    expect(tracker.isWorking(thread("a", false))).toBe(true);
    expect(tracker.returnedAt(thread("a", false))).toBeUndefined();
    vi.advanceTimersByTime(1);
    expect(tracker.isWorking(thread("a", false))).toBe(false);
    expect(tracker.returnedAt(thread("a", false))).toBe(12_000);
    expect(notify).toHaveBeenCalledTimes(1);
    unsubscribe();
  });

  it("cancels a transient return on resume and grants a fresh grace after the next finish", () => {
    const tracker = createInboxReturnTracker();
    tracker.observe([thread("a", false)]);
    expect(tracker.isWorking(thread("a", false))).toBe(false);
    tracker.observe([thread("a", true)]);
    expect(tracker.isWorking(thread("a", true))).toBe(true);
    tracker.observe([thread("a", false)]);
    vi.advanceTimersByTime(1_500);
    tracker.observe([thread("a", true)]);
    vi.advanceTimersByTime(1_000);
    expect(tracker.returnedAt(thread("a", true))).toBeUndefined();
    tracker.observe([thread("a", false)]);
    vi.advanceTimersByTime(1_999);
    expect(tracker.isWorking(thread("a", false))).toBe(true);
    vi.advanceTimersByTime(1);
    expect(tracker.returnedAt(thread("a", false))).toBe(14_500);
  });

  it.each([
    { hasPendingApprovals: true },
    { runtime: thread("a", true).runtime, pendingGuestMessageCount: 1 },
    { pinnedAt: "2026-06-01T00:00:01Z" },
  ])("ends a grace immediately for attention or manual placement: %j", (change) => {
    const tracker = createInboxReturnTracker();
    tracker.observe([thread("a", true)]);
    tracker.observe([thread("a", false)]);
    tracker.observe([{ ...thread("a", false), ...change }]);
    expect(tracker.isWorking(thread("a", false))).toBe(false);
    expect(tracker.returnedAt(thread("a", false))).toBe(10_000);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("keeps manual placement until the next return, even above a thread moved to the top", () => {
    const moved = {
      ...thread("moved", false),
      activeOrderKey: "t",
      activeOrderAt: "2026-06-02T00:00:00Z",
    };
    const top = { ...moved, id: ThreadId.make("top"), activeOrderKey: "0n" };
    const middle = thread("middle", false);
    expect(sortInboxThreadsByReturn([moved, middle, top])).toEqual([top, middle, moved]);

    const returned = {
      ...moved,
      latestRun: {
        runId: RunId.make("next"),
        status: "completed" as const,
        assistantMessageId: null,
        requestedAt: "2026-06-02T01:00:00Z",
        startedAt: "2026-06-02T01:00:00Z",
        completedAt: "2026-06-02T01:00:01Z",
      },
    };
    expect(sortInboxThreadsByReturn([middle, top, returned])).toEqual([returned, top, middle]);

    const tracker = createInboxReturnTracker();
    vi.setSystemTime(Date.parse(returned.latestRun.completedAt) + 100);
    tracker.observe([{ ...moved, ...thread("moved", true) }]);
    tracker.observe([returned]);
    vi.advanceTimersByTime(2_000);
    expect(tracker.returnedAt(returned)).toBe(Date.parse(returned.latestRun.completedAt));

    // A move after the return wins, even when its server stamp reads older than the return.
    tracker.observe([{ ...returned, activeOrderAt: "2026-06-02T01:00:00Z" }]);
    expect(tracker.returnedAt(returned)).toBeUndefined();
  });

  it("stamps only stable returns and sorts them in their actual return order", () => {
    const tracker = createInboxReturnTracker();
    const a = { ...thread("a", false), createdAt: "1970-01-01T00:00:00Z" };
    const b = { ...thread("b", false), createdAt: "1970-01-01T00:00:00Z" };
    tracker.observe([thread("a", true), thread("b", true)]);
    tracker.observe([a, thread("b", true)]);
    vi.advanceTimersByTime(500);
    tracker.observe([a, b]);
    vi.advanceTimersByTime(1_500);
    expect(tracker.returnedAt(a)).toBe(12_000);
    expect(tracker.returnedAt(b)).toBeUndefined();
    vi.advanceTimersByTime(500);
    expect(sortInboxThreadsByReturn([a, b], tracker.returnedAt).map((entry) => entry.id)).toEqual([
      "b",
      "a",
    ]);
  });

  it("releases finished threads at 0ms when exitGraceMs is 0 (mailbox mode) and enters the mail queue immediately", () => {
    const tracker = createInboxReturnTracker();
    const notify = vi.fn();
    const unsubscribe = tracker.subscribe(notify);
    const completedAt = "2026-06-01T00:05:00.000Z";
    const running = {
      ...thread("mail-1", true),
      projectId: ProjectId.make("project-1"),
      archivedAt: null,
      handoff: null,
      lineage: {
        rootThreadId: ThreadId.make("mail-1"),
        parentThreadId: null,
        relationshipToParent: null,
      },
      latestUserMessageAt: "2026-06-01T00:00:00.000Z",
      pinOrderKey: null,
      pinnedAt: null,
      settledAt: null,
      settledOverride: null,
      snoozedAt: null,
      snoozedUntil: null,
      updatedAt: "2026-06-01T00:00:00.000Z",
      activeOrderKey: null,
      lastVisitedAt: "2026-06-01T00:00:00.000Z",
    };
    const done = {
      ...running,
      runtime: {
        ...running.runtime!,
        status: "completed" as const,
        updatedAt: completedAt,
      },
      latestRun: {
        runId: RunId.make("run-1"),
        status: "completed" as const,
        assistantMessageId: null,
        requestedAt: "2026-06-01T00:00:00.000Z",
        startedAt: "2026-06-01T00:00:01.000Z",
        completedAt,
      },
      updatedAt: completedAt,
    };

    const first = tracker.observe([running], { exitGraceMs: 0 });
    expect(first.isWorking(running)).toBe(true);

    const second = tracker.observe([done], { exitGraceMs: 0 });
    expect(second.isWorking(done)).toBe(false);
    expect(second.returnedAt(done)).toBe(Date.parse(completedAt));
    expect(vi.getTimerCount()).toBe(0);
    expect(notify).not.toHaveBeenCalled();

    const partition = partitionThreadList({
      threads: [done],
      now: completedAt,
      mailboxMode: true,
      workingShelfEnabled: true,
      isWorking: second.isWorking,
      inboxReturnAt: second.returnedAt,
    });
    expect(partition.workingThreads).toEqual([]);
    expect(partition.activeThreads.map((entry) => entry.id)).toEqual([done.id]);
    unsubscribe();
  });

  it("immediately flushes a thread held in exit grace when switching to exitGraceMs 0", () => {
    const tracker = createInboxReturnTracker();
    tracker.observe([thread("a", true)]);
    const held = tracker.observe([thread("a", false)]);
    expect(held.isWorking(thread("a", false))).toBe(true);
    expect(vi.getTimerCount()).toBe(1);

    const flushed = tracker.observe([thread("a", false)], { exitGraceMs: 0 });
    expect(flushed.isWorking(thread("a", false))).toBe(false);
    expect(flushed.returnedAt(thread("a", false))).toBe(10_000);
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe("sortInboxThreadsByReturn", () => {
  const at = (hour: number) => `2026-06-01T${String(hour).padStart(2, "0")}:00:00.000Z`;
  const ran = (hour: number) => ({
    runId: RunId.make(`run-${hour}`),
    status: "completed" as const,
    assistantMessageId: null,
    requestedAt: at(hour),
    startedAt: at(hour),
    completedAt: at(hour),
  });
  const group = { id: "group", name: "Group" };

  it("holds a group at the place its origin had when the group formed", () => {
    // A move saved before the origin's last return no longer holds.
    const origin = {
      ...thread("origin", false),
      createdAt: at(9),
      latestRun: ran(11),
      activeOrderKey: "m",
      activeOrderAt: at(10),
      group,
    };
    const other = { ...thread("other", false), createdAt: at(10) };
    const child = { ...thread("child", false), createdAt: at(12), group };
    const order = (threads: (typeof origin | typeof other)[]) =>
      sortInboxThreadsByReturn(threads).map((entry) => entry.id);
    expect(order([origin, other, child])).toEqual(["origin", "child", "other"]);
    // The origin's next run neither lifts it above a newer row nor drops it to its creation.
    const newer = { ...thread("newer", false), createdAt: at(13) };
    expect(order([{ ...origin, latestRun: ran(14) }, other, child, newer])).toEqual([
      "newer",
      "origin",
      "child",
      "other",
    ]);
    const idle = { ...origin, id: ThreadId.make("idle"), latestRun: null, activeOrderKey: null };
    expect(order([idle, other, child])).toEqual(["other", "idle", "child"]);
  });
});

describe("resolveThreadListStatus", () => {
  const runtime = {
    status: "running" as const,
    activeRunId: null,
    providerInstanceId: ProviderInstanceId.make("codex"),
    providerName: "Codex",
    lastError: null,
    updatedAt: "2026-03-09T10:00:00.000Z",
  };
  const idle = { hasPendingApprovals: false, hasPendingUserInput: false, runtime: null };

  it("prioritizes awaiting input over a running runtime, below approval", () => {
    expect(
      resolveThreadListStatus({
        ...idle,
        hasPendingUserInput: true,
        runtime,
        blockedOnThreadWait: true,
      }),
    ).toBe("input");
    expect(
      resolveThreadListStatus({
        ...idle,
        hasPendingApprovals: true,
        hasPendingUserInput: true,
        blockedOnThreadWait: true,
        runtime,
      }),
    ).toBe("approval");
  });

  it("reports worktree setup as preparing, and failed only while the latest run failed", () => {
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "preparing" as const },
      }),
    ).toBe("preparing");
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "failed" as const, lastError: "boom" },
      }),
    ).toBe("failed");
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "completed" as const, lastError: "persisted" },
      }),
    ).toBe("ready");
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "idle" as const, lastError: "persisted" },
      }),
    ).toBe("waiting");
  });

  it("never marks a thread as waiting or working for a passive async inbox listener task", () => {
    const listenerCommand =
      "curl -sS --no-buffer 'http://127.0.0.1:4321/api/internal/async-inbox/wait?threadId=thread%3Aui&inbox_listener_id=inbx_ui123&token=secret'";
    const passiveTask: OrchestrationV2PendingBackgroundTask = {
      taskId: "bg-passive-listener",
      kind: "command",
      command: listenerCommand,
      description: listenerCommand,
      awaited: true,
    };
    const realTask: OrchestrationV2PendingBackgroundTask = {
      taskId: "bg-real-job",
      kind: "command",
      command: "pnpm test",
      description: "pnpm test",
      awaited: true,
    };

    const now = DateTime.makeUnsafe("2026-12-23T12:00:00.000Z");
    const baseShell = {
      id: ThreadId.make("thread:ui"),
      projectId: ProjectId.make("project:ui"),
      title: "UI Passive Test",
      providerInstanceId: ProviderInstanceId.make("antigravity"),
      modelSelection: {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-neon",
      },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      pullRequests: [],
      lineage: {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: ThreadId.make("thread:ui"),
      },
      forkedFrom: null,
      activeProviderThreadId: null,
      latestRunId: RunId.make("run:ui-1"),
      latestRunRequestedAt: now,
      latestRunStartedAt: now,
      latestRunCompletedAt: now,
      activeRunId: null,
      activityRunStatus: null,
      status: "completed",
      pendingRuntimeRequest: null,
      latestVisibleMessage: null,
      latestUserMessageAt: now,
      hasActionableProposedPlan: false,
      pendingBackgroundTasks: [passiveTask],
      itemCount: 1,
      visibleItemCount: 1,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      snoozedUntil: null,
      snoozedAt: null,
      pinnedAt: null,
      pinOrderKey: null,
      activeOrderKey: null,
      deletedAt: null,
    } as unknown as OrchestrationV2ThreadShell;

    // 1. Shell with ONLY passive listener behaves identically to Done (ready), never Waiting.
    expect(shellRuntime(baseShell)?.status).toBe("completed");
    const presentedPassive = presentThreadShell(environmentId, baseShell);
    expect(presentedPassive.pendingBackgroundTasks).toEqual([]);
    expect(resolveThreadListStatus(presentedPassive)).toBe("ready");
    expect(isThreadWorking(presentedPassive)).toBe(false);
    expect(presentPendingBackgroundWork([passiveTask])).toBeNull();

    // 2. Direct idle runtime + only passive listener task still resolves as ready, never waiting.
    expect(
      resolveThreadListStatus({
        ...idle,
        runtime: { ...runtime, status: "idle" as const },
        pendingBackgroundTasks: [passiveTask],
      }),
    ).toBe("ready");
    expect(
      isThreadWorking({
        ...thread("passive-only", false),
        runtime: { ...runtime, status: "idle" as const },
        pendingBackgroundTasks: [passiveTask],
      }),
    ).toBe(false);

    // 3. Shell with a real awaited command alongside passive listener keeps Waiting for the real job only.
    const presentedWithReal = presentThreadShell(environmentId, {
      ...baseShell,
      pendingBackgroundTasks: [passiveTask, realTask],
    });
    expect(presentedWithReal.pendingBackgroundTasks).toEqual([realTask]);
    expect(resolveThreadListStatus(presentedWithReal)).toBe("waiting");
    expect(isThreadWorking(presentedWithReal)).toBe(true);
    expect(presentPendingBackgroundWork([passiveTask, realTask])?.items).toHaveLength(1);
  });
});
