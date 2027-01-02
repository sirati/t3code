import { EnvironmentId, RunId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { scopeThreadRef, scopedThreadKey } from "../environment/scoped.ts";
import {
  createMailboxThreadPrefetcher,
  DEFAULT_MAILBOX_PREFETCH_COUNT,
  isEnvironmentReadyForMailboxPrefetch,
  mailboxPrefetchFreshnessKey,
  mailboxPrefetchOutcomeFromSaveResult,
  selectMailboxPrefetchTargets,
  type MailboxPrefetchOutcome,
  type MailboxPrefetchTarget,
  type MailboxPrefetchThreadInput,
} from "./mailboxPrefetch.ts";

const ENV_1 = EnvironmentId.make("env-1");
const ENV_2 = EnvironmentId.make("env-2");

interface DeferredPromise<A> {
  readonly promise: Promise<A>;
  readonly resolve: (value: A) => void;
  readonly reject: (reason?: unknown) => void;
}

function deferred<A>(): DeferredPromise<A> {
  let resolve!: (value: A) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<A>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function flushMicrotasks(): Promise<void> {
  for (let i = 0; i < 6; i += 1) {
    await Promise.resolve();
  }
}

function makeThread(
  id: string,
  overrides: Partial<MailboxPrefetchThreadInput> & {
    readonly lastVisitedAt?: string | null;
    readonly opens?: unknown;
    readonly connectionPhase?: string;
  } = {},
): MailboxPrefetchThreadInput & {
  readonly lastVisitedAt?: string | null;
  readonly opens?: unknown;
  readonly connectionPhase?: string;
} {
  return {
    environmentId: overrides.environmentId ?? ENV_1,
    id: ThreadId.make(id),
    updatedAt: "2026-06-01T10:00:00.000Z",
    latestRun: {
      runId: RunId.make(`run-${id}`),
      status: "completed",
      requestedAt: "2026-06-01T09:58:00.000Z",
      startedAt: "2026-06-01T09:59:00.000Z",
      completedAt: "2026-06-01T10:00:00.000Z",
      assistantMessageId: null,
    },
    itemCount: 4,
    visibleItemCount: 4,
    hasPendingApprovals: false,
    hasPendingUserInput: false,
    hasPendingSecret: false,
    pendingUserInputAt: null,
    pendingSecretAt: null,
    pendingGuestMessageCount: 0,
    hasActionableProposedPlan: false,
    archivedAt: null,
    deletedAt: null,
    ...overrides,
  };
}

function keyOf(id: string, environmentId: EnvironmentId = ENV_1): string {
  return scopedThreadKey(scopeThreadRef(environmentId, ThreadId.make(id)));
}

function createFakeTimerHarness(startMs = 1_000) {
  let currentNow = startMs;
  let nextHandle = 1;
  const timers = new Map<number, { readonly dueAt: number; readonly callback: () => void }>();

  return {
    now: () => currentNow,
    setTimer: (callback: () => void, delayMs: number): number => {
      const handle = nextHandle++;
      timers.set(handle, { dueAt: currentNow + Math.max(0, delayMs), callback });
      return handle;
    },
    clearTimer: (handle: number): void => {
      timers.delete(handle);
    },
    pendingCount: () => timers.size,
    nextDueAt: () => {
      let min: number | null = null;
      for (const timer of timers.values()) {
        min = min === null ? timer.dueAt : Math.min(min, timer.dueAt);
      }
      return min;
    },
    advanceBy: (ms: number): void => {
      currentNow += ms;
      for (;;) {
        let readyHandle: number | null = null;
        let readyDueAt = Number.POSITIVE_INFINITY;
        for (const [handle, timer] of timers) {
          if (timer.dueAt <= currentNow && timer.dueAt < readyDueAt) {
            readyHandle = handle;
            readyDueAt = timer.dueAt;
          }
        }
        if (readyHandle === null) break;
        const timer = timers.get(readyHandle);
        timers.delete(readyHandle);
        timer?.callback();
      }
    },
  };
}

describe("selectMailboxPrefetchTargets", () => {
  const queue = [
    makeThread("t1"),
    makeThread("t2"),
    makeThread("t3"),
    makeThread("t4"),
    makeThread("t5"),
    makeThread("t6"),
  ];

  it("matches top-of-queue jump order from position 5, position 1, position 2, and list view", () => {
    expect(DEFAULT_MAILBOX_PREFETCH_COUNT).toBe(3);

    // Position 5 -> next jumps are 1, 2, 3
    expect(
      selectMailboxPrefetchTargets({
        mailboxQueueThreads: queue,
        currentThreadKey: keyOf("t5"),
      }).map((target) => target.ref.threadId),
    ).toEqual(["t1", "t2", "t3"]);

    // Position 1 -> next jumps are 2, 3, 4
    expect(
      selectMailboxPrefetchTargets({
        mailboxQueueThreads: queue,
        currentThreadKey: keyOf("t1"),
      }).map((target) => target.ref.threadId),
    ).toEqual(["t2", "t3", "t4"]);

    // Position 2 -> next jumps are 1, 3, 4
    expect(
      selectMailboxPrefetchTargets({
        mailboxQueueThreads: queue,
        currentThreadKey: keyOf("t2"),
      }).map((target) => target.ref.threadId),
    ).toEqual(["t1", "t3", "t4"]);

    // List view (no thread open) -> pre-downloads 1, 2, 3 so tapping #1 is instant
    expect(
      selectMailboxPrefetchTargets({
        mailboxQueueThreads: queue,
        currentThreadKey: null,
      }).map((target) => target.ref.threadId),
    ).toEqual(["t1", "t2", "t3"]);
  });

  it("falls back to snoozed threads only when fewer than count queue threads remain, and deduplicates", () => {
    const snoozed = [makeThread("t2"), makeThread("s1"), makeThread("s2"), makeThread("s3")];
    const selected = selectMailboxPrefetchTargets({
      mailboxQueueThreads: [makeThread("t1"), makeThread("t2"), makeThread("t2")],
      mailboxSnoozedThreads: snoozed,
      currentThreadKey: keyOf("t1"),
      excludeKeys: new Set([keyOf("s1")]),
    });

    expect(selected.map((target) => target.ref.threadId)).toEqual(["t2", "s2", "s3"]);
  });

  it("returns empty when count is 0", () => {
    expect(
      selectMailboxPrefetchTargets({
        mailboxQueueThreads: queue,
        currentThreadKey: null,
        count: 0,
      }),
    ).toEqual([]);
  });
});

describe("mailboxPrefetchFreshnessKey", () => {
  it("ignores UI-only fields while reacting to content and request changes", () => {
    const base = makeThread("t1", {
      lastVisitedAt: "2026-06-01T10:00:00.000Z",
      opens: { total: 1 },
      connectionPhase: "connected",
    });
    const uiOnlyChanged = makeThread("t1", {
      lastVisitedAt: "2026-06-01T10:05:00.000Z",
      opens: { total: 9 },
      connectionPhase: "reconnecting",
    });
    expect(mailboxPrefetchFreshnessKey(base)).toBe(mailboxPrefetchFreshnessKey(uiOnlyChanged));

    const newReply = makeThread("t1", {
      updatedAt: "2026-06-01T10:06:00.000Z",
      itemCount: 5,
      visibleItemCount: 5,
    });
    expect(mailboxPrefetchFreshnessKey(newReply)).not.toBe(mailboxPrefetchFreshnessKey(base));

    const newApproval = makeThread("t1", {
      hasPendingApprovals: true,
      source: {
        pendingRuntimeRequest: {
          id: RuntimeRequestId.make("req-1"),
          kind: "command",
          createdAt: DateTime.makeUnsafe("2026-06-01T10:06:00.000Z"),
        },
      },
    });
    const replacedApproval = makeThread("t1", {
      hasPendingApprovals: true,
      source: {
        pendingRuntimeRequest: {
          id: RuntimeRequestId.make("req-2"),
          kind: "command",
          createdAt: DateTime.makeUnsafe("2026-06-01T10:06:00.000Z"),
        },
      },
    });
    expect(mailboxPrefetchFreshnessKey(newApproval)).not.toBe(mailboxPrefetchFreshnessKey(base));
    expect(mailboxPrefetchFreshnessKey(replacedApproval)).not.toBe(
      mailboxPrefetchFreshnessKey(newApproval),
    );

    const withSubagent = makeThread("t1", {
      runningSubagentCount: 1,
      pendingSubagentRequest: "approval",
      pendingBackgroundTasks: [
        { kind: "subagent", taskId: "sub-1", runId: RunId.make("run-t1"), needsUserAction: true },
      ],
    });
    const subagentSettled = makeThread("t1", {
      runningSubagentCount: 0,
      pendingSubagentRequest: null,
      pendingBackgroundTasks: [],
    });
    expect(mailboxPrefetchFreshnessKey(withSubagent)).not.toBe(mailboxPrefetchFreshnessKey(base));
    expect(mailboxPrefetchFreshnessKey(withSubagent)).not.toBe(
      mailboxPrefetchFreshnessKey(subagentSettled),
    );
  });

  it("gates environment readiness on workspace state hydration in multi-workspace mode", () => {
    expect(
      isEnvironmentReadyForMailboxPrefetch({
        isConnected: false,
        hasMultipleWorkspaces: false,
        workspaceStatesLoaded: true,
      }),
    ).toBe(false);
    expect(
      isEnvironmentReadyForMailboxPrefetch({
        isConnected: true,
        hasMultipleWorkspaces: false,
        workspaceStatesLoaded: false,
      }),
    ).toBe(true);
    expect(
      isEnvironmentReadyForMailboxPrefetch({
        isConnected: true,
        hasMultipleWorkspaces: true,
        workspaceStatesLoaded: false,
      }),
    ).toBe(false);
    expect(
      isEnvironmentReadyForMailboxPrefetch({
        isConnected: true,
        hasMultipleWorkspaces: true,
        workspaceStatesLoaded: true,
      }),
    ).toBe(true);
  });

  it("maps saveLatestPage outcomes to prefetch outcomes", () => {
    expect(mailboxPrefetchOutcomeFromSaveResult("saved")).toBe("completed");
    expect(mailboxPrefetchOutcomeFromSaveResult("already-fresh")).toBe("completed");
    expect(mailboxPrefetchOutcomeFromSaveResult("held")).toBe("completed");
    expect(mailboxPrefetchOutcomeFromSaveResult("missing")).toBe("completed");
    expect(mailboxPrefetchOutcomeFromSaveResult("unsupported")).toBe("unsupported");
    expect(mailboxPrefetchOutcomeFromSaveResult("unavailable")).toBe("retry");
  });
});

describe("createMailboxThreadPrefetcher", () => {
  it("downloads targets strictly sequentially (concurrency 1) in exact priority order", async () => {
    const started: string[] = [];
    const gates = new Map<string, DeferredPromise<MailboxPrefetchOutcome>>();
    let inFlight = 0;
    let maxConcurrency = 0;

    const prefetcher = createMailboxThreadPrefetcher({
      prefetch: async (target) => {
        started.push(target.ref.threadId);
        inFlight += 1;
        maxConcurrency = Math.max(maxConcurrency, inFlight);
        const gate = deferred<MailboxPrefetchOutcome>();
        gates.set(target.ref.threadId, gate);
        try {
          return await gate.promise;
        } finally {
          inFlight -= 1;
        }
      },
    });

    const targets = selectMailboxPrefetchTargets({
      mailboxQueueThreads: [makeThread("t1"), makeThread("t2"), makeThread("t3"), makeThread("t4")],
      currentThreadKey: null,
    });
    prefetcher.update(targets);

    expect(started).toEqual(["t1"]);
    gates.get("t1")!.resolve("completed");
    await flushMicrotasks();

    expect(started).toEqual(["t1", "t2"]);
    gates.get("t2")!.resolve("completed");
    await flushMicrotasks();

    expect(started).toEqual(["t1", "t2", "t3"]);
    gates.get("t3")!.resolve("completed");
    await flushMicrotasks();

    expect(started).toEqual(["t1", "t2", "t3"]);
    expect(maxConcurrency).toBe(1);
    prefetcher.dispose();
  });

  it("reprioritizes mid-flight on jump from 5 -> 1 without re-fetching completed targets", async () => {
    const started: string[] = [];
    const gates = new Map<string, DeferredPromise<MailboxPrefetchOutcome>>();

    const prefetcher = createMailboxThreadPrefetcher({
      prefetch: async (target) => {
        started.push(`${target.ref.threadId}@${target.freshness.slice(0, 19)}`);
        const gate = deferred<MailboxPrefetchOutcome>();
        gates.set(target.ref.threadId, gate);
        return gate.promise;
      },
    });

    const queue = [
      makeThread("t1"),
      makeThread("t2"),
      makeThread("t3"),
      makeThread("t4"),
      makeThread("t5"),
    ];

    // At position 5 -> targets [t1, t2, t3]
    prefetcher.update(
      selectMailboxPrefetchTargets({ mailboxQueueThreads: queue, currentThreadKey: keyOf("t5") }),
    );
    expect(started).toEqual(["t1@2026-06-01T10:00:00"]);
    gates.get("t1")!.resolve("completed");
    await flushMicrotasks();
    expect(started).toEqual(["t1@2026-06-01T10:00:00", "t2@2026-06-01T10:00:00"]);

    // While t2 is in-flight, user finishes t5 and jumps to t1 -> targets become [t2, t3, t4]
    prefetcher.update(
      selectMailboxPrefetchTargets({ mailboxQueueThreads: queue, currentThreadKey: keyOf("t1") }),
    );
    gates.get("t2")!.resolve("completed");
    await flushMicrotasks();

    // t2 completed, so t3 starts next, then t4 — t1 and t2 are never re-fetched
    expect(started).toEqual([
      "t1@2026-06-01T10:00:00",
      "t2@2026-06-01T10:00:00",
      "t3@2026-06-01T10:00:00",
    ]);
    gates.get("t3")!.resolve("completed");
    await flushMicrotasks();

    expect(started).toEqual([
      "t1@2026-06-01T10:00:00",
      "t2@2026-06-01T10:00:00",
      "t3@2026-06-01T10:00:00",
      "t4@2026-06-01T10:00:00",
    ]);
    gates.get("t4")!.resolve("completed");
    await flushMicrotasks();

    // Re-updating with identical targets does zero work
    prefetcher.update(
      selectMailboxPrefetchTargets({ mailboxQueueThreads: queue, currentThreadKey: keyOf("t1") }),
    );
    await flushMicrotasks();
    expect(started).toHaveLength(4);

    // When t2 receives a new reply (new freshness), ONLY t2 re-downloads
    const updatedQueue = [
      queue[0]!,
      makeThread("t2", { updatedAt: "2026-06-01T10:05:00.000Z", itemCount: 6 }),
      queue[2]!,
      queue[3]!,
    ];
    prefetcher.update(
      selectMailboxPrefetchTargets({
        mailboxQueueThreads: updatedQueue,
        currentThreadKey: keyOf("t1"),
      }),
    );
    expect(started).toHaveLength(5);
    expect(started[4]).toBe("t2@2026-06-01T10:05:00");
    gates.get("t2")!.resolve("completed");
    await flushMicrotasks();

    prefetcher.dispose();
  });

  it("prioritizes newly arrived urgent thread #1 ahead of lower targets and re-fetches mid-flight freshness updates", async () => {
    const started: string[] = [];
    const gates: Array<DeferredPromise<MailboxPrefetchOutcome>> = [];

    const prefetcher = createMailboxThreadPrefetcher({
      prefetch: async (target) => {
        started.push(`${target.ref.threadId}:${target.freshness.slice(0, 19)}`);
        const gate = deferred<MailboxPrefetchOutcome>();
        gates.push(gate);
        return gate.promise;
      },
    });

    const t1 = makeThread("t1");
    const t2 = makeThread("t2");
    const t3 = makeThread("t3");
    const urgent = makeThread("urgent", { hasPendingApprovals: true });

    prefetcher.update(
      selectMailboxPrefetchTargets({ mailboxQueueThreads: [t1, t2, t3], currentThreadKey: null }),
    );
    expect(started).toEqual(["t1:2026-06-01T10:00:00"]);

    // While t1 is in-flight, t1 gets a newer reply AND urgent arrives at position 1
    const t1Newer = makeThread("t1", { updatedAt: "2026-06-01T10:01:00.000Z", itemCount: 5 });
    prefetcher.update(
      selectMailboxPrefetchTargets({
        mailboxQueueThreads: [urgent, t1Newer, t2, t3],
        currentThreadKey: null,
      }),
    );

    gates[0]!.resolve("completed");
    await flushMicrotasks();
    // Urgent runs first (index 0)
    expect(started).toEqual(["t1:2026-06-01T10:00:00", "urgent:2026-06-01T10:00:00"]);

    gates[1]!.resolve("completed");
    await flushMicrotasks();
    // Then t1 re-runs because its freshness changed while the first fetch was in-flight
    expect(started).toEqual([
      "t1:2026-06-01T10:00:00",
      "urgent:2026-06-01T10:00:00",
      "t1:2026-06-01T10:01:00",
    ]);

    gates[2]!.resolve("completed");
    await flushMicrotasks();
    expect(started).toEqual([
      "t1:2026-06-01T10:00:00",
      "urgent:2026-06-01T10:00:00",
      "t1:2026-06-01T10:01:00",
      "t2:2026-06-01T10:00:00",
    ]);

    gates[3]!.resolve("completed");
    await flushMicrotasks();
    prefetcher.dispose();
  });

  it("skips disconnected environments without stalling connected ones and retries immediately on reconnect", async () => {
    const ready = new Set<EnvironmentId>([ENV_2]);
    const started: string[] = [];

    const prefetcher = createMailboxThreadPrefetcher({
      isEnvironmentReady: (environmentId) => ready.has(environmentId),
      prefetch: async (target) => {
        started.push(target.key);
        return "completed";
      },
    });

    const targets = selectMailboxPrefetchTargets({
      mailboxQueueThreads: [
        makeThread("offline-1", { environmentId: ENV_1 }),
        makeThread("online-2", { environmentId: ENV_2 }),
        makeThread("offline-3", { environmentId: ENV_1 }),
      ],
      currentThreadKey: null,
    });
    prefetcher.update(targets);
    await flushMicrotasks();

    // Only the connected environment ran; offline targets were skipped, not marked completed
    expect(started).toEqual([keyOf("online-2", ENV_2)]);

    // ENV_1 connects -> invalidateEnvironment triggers offline-1 then offline-3 in order
    ready.add(ENV_1);
    prefetcher.invalidateEnvironment(ENV_1);
    await flushMicrotasks();

    expect(started).toEqual([
      keyOf("online-2", ENV_2),
      keyOf("offline-1", ENV_1),
      keyOf("offline-3", ENV_1),
    ]);
    prefetcher.dispose();
  });

  it("backs off transient failures without hot loops, retries on backoff expiry or reconnect, and respects dispose", async () => {
    const clock = createFakeTimerHarness(10_000);
    const attempts: string[] = [];
    let shouldFail = true;

    const prefetcher = createMailboxThreadPrefetcher({
      now: clock.now,
      setTimer: clock.setTimer,
      clearTimer: clock.clearTimer,
      initialRetryDelayMs: 5_000,
      maxRetryDelayMs: 20_000,
      prefetch: async (target) => {
        attempts.push(target.ref.threadId);
        if (target.ref.threadId === "t1" && shouldFail) {
          return "retry";
        }
        return "completed";
      },
    });

    const targets = selectMailboxPrefetchTargets({
      mailboxQueueThreads: [makeThread("t1"), makeThread("t2")],
      currentThreadKey: null,
    });
    prefetcher.update(targets);
    await flushMicrotasks();

    // t1 failed -> backed off for 5_000ms; t2 still succeeded immediately
    expect(attempts).toEqual(["t1", "t2"]);
    expect(clock.pendingCount()).toBe(1);
    expect(clock.nextDueAt()).toBe(15_000);

    // Before backoff elapses, repeated update() calls do not spin
    clock.advanceBy(4_999);
    prefetcher.update(targets);
    await flushMicrotasks();
    expect(attempts).toEqual(["t1", "t2"]);

    // At 5_000ms, t1 retries once and fails again -> backed off for 10_000ms (due at 25_000)
    clock.advanceBy(1);
    await flushMicrotasks();
    expect(attempts).toEqual(["t1", "t2", "t1"]);
    expect(clock.nextDueAt()).toBe(25_000);

    // Reconnect clears backoff immediately and succeeds
    shouldFail = false;
    prefetcher.invalidateEnvironment(ENV_1);
    await flushMicrotasks();
    expect(attempts).toEqual(["t1", "t2", "t1", "t1"]);
    expect(clock.pendingCount()).toBe(0);

    // Dispose clears pending timers on future failures
    shouldFail = true;
    const t3Targets = selectMailboxPrefetchTargets({
      mailboxQueueThreads: [makeThread("t1", { updatedAt: "2026-06-01T11:00:00.000Z" })],
      currentThreadKey: null,
    });
    prefetcher.update(t3Targets);
    await flushMicrotasks();
    expect(clock.pendingCount()).toBe(1);

    prefetcher.dispose();
    expect(clock.pendingCount()).toBe(0);
    clock.advanceBy(60_000);
    await flushMicrotasks();
    expect(attempts).toHaveLength(5);
  });

  it("bounds completed freshness tracking with LRU eviction", async () => {
    const started: string[] = [];
    const prefetcher = createMailboxThreadPrefetcher({
      maxTrackedEntries: 2,
      prefetch: async (target) => {
        started.push(target.ref.threadId);
        return "completed";
      },
    });

    const target = (id: string): ReadonlyArray<MailboxPrefetchTarget> =>
      selectMailboxPrefetchTargets({
        mailboxQueueThreads: [makeThread(id)],
        currentThreadKey: null,
        count: 1,
      });

    prefetcher.update(target("t1"));
    await flushMicrotasks();
    prefetcher.update(target("t2"));
    await flushMicrotasks();
    prefetcher.update(target("t3"));
    await flushMicrotasks();

    // t1 was evicted when maxTrackedEntries=2 filled with t2 and t3; t2 is still retained
    prefetcher.update(target("t2"));
    await flushMicrotasks();
    expect(started).toEqual(["t1", "t2", "t3"]);

    prefetcher.update(target("t1"));
    await flushMicrotasks();
    expect(started).toEqual(["t1", "t2", "t3", "t1"]);
    prefetcher.dispose();
  });

  it("re-warms evicted targets via isTargetWarm without hot-looping missing targets, and notifies onTargetsChange", async () => {
    const warmKeys = new Set<string>();
    const started: string[] = [];
    const targetSnapshots: Array<ReadonlyArray<string>> = [];

    const prefetcher = createMailboxThreadPrefetcher({
      isTargetWarm: (target) => warmKeys.has(target.key),
      onTargetsChange: (targets) => {
        targetSnapshots.push(targets.map((target) => target.ref.threadId));
      },
      prefetch: async (target) => {
        started.push(target.ref.threadId);
        // Simulate t2 returning "missing" (404): completes without warming RAM.
        if (target.ref.threadId !== "t2") {
          warmKeys.add(target.key);
        }
        return "completed";
      },
    });

    const initial = selectMailboxPrefetchTargets({
      mailboxQueueThreads: [makeThread("t1"), makeThread("t2")],
      currentThreadKey: null,
    });
    prefetcher.update(initial);
    await flushMicrotasks();

    expect(started).toEqual(["t1", "t2"]);
    expect(targetSnapshots).toEqual([["t1", "t2"]]);

    // Identical target keys do not fire onTargetsChange or re-fetch missing t2.
    prefetcher.update(initial);
    await flushMicrotasks();
    expect(started).toEqual(["t1", "t2"]);
    expect(targetSnapshots).toEqual([["t1", "t2"]]);

    // Evicting t1 from memory invalidates its completed entry so it re-warms on next pump.
    warmKeys.delete(keyOf("t1"));
    prefetcher.update(initial);
    await flushMicrotasks();
    expect(started).toEqual(["t1", "t2", "t1"]);

    // Dispose clears target holds via onTargetsChange([]).
    prefetcher.dispose();
    expect(targetSnapshots).toEqual([["t1", "t2"], []]);
  });
});
