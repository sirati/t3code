import {
  EMPTY_ENVIRONMENT_THREAD_STATE,
  type EnvironmentThreadState,
} from "@t3tools/client-runtime/state/threads";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import { appAtomRegistry } from "./atom-registry";
import { pendingThreadCreationOutcomesAtom } from "./pending-thread-creation";
import { threadOutboxManager } from "./thread-outbox";
import type { QueuedThreadMessage } from "./thread-outbox-model";
import {
  environmentThreads,
  getLoadingThreadCount,
  observedThreadMountAtom,
  startOpeningEnvironmentThread,
} from "./threads";

const loads = vi.hoisted(() => [] as string[]);
const stateOverrides = vi.hoisted(
  () => new Map<string, AsyncResult.AsyncResult<EnvironmentThreadState>>(),
);

vi.mock("../connection/runtime", () => ({ connectionAtomRuntime: {} }));
vi.mock("../connection/catalog", () => ({ environmentCatalog: {} }));
vi.mock("./shell", () => ({ environmentShell: {} }));
vi.mock("@t3tools/client-runtime/state/threads", async (importOriginal) => {
  const { Atom, AsyncResult: ModAsyncResult } = await import("effect/reactivity");
  const stateAtom = Atom.family((key: string) =>
    Atom.make(() => {
      loads.push(key);
      return stateOverrides.get(key) ?? ModAsyncResult.initial();
    }),
  );
  return {
    ...(await importOriginal<object>()),
    createThreadFamilyAtoms: () => ({}),
    createOlderSettledThreadAtoms: () => ({}),
    createThreadEnvironmentAtoms: () => ({}),
    createEnvironmentThreadDetailAtoms: () => ({}),
    createEnvironmentThreadShellAtoms: () => ({}),
    createEnvironmentThreadStateAtoms: () => ({
      stateAtom: (environmentId: string, threadId: string) =>
        stateAtom(`${environmentId}:${threadId}`),
    }),
  };
});

const environmentId = EnvironmentId.make("environment-1");
const threadId = ThreadId.make("thread-1");
const threadKey = `${environmentId}:${threadId}`;
const creation: QueuedThreadMessage = {
  environmentId,
  threadId,
  messageId: MessageId.make("message-1"),
  commandId: CommandId.make("command-1"),
  text: "Fix the flaky login test",
  attachments: [],
  modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.6-sol" },
  creation: {
    projectId: ProjectId.make("project-1"),
    workspaceMode: "local",
    branch: "main",
    worktreePath: null,
  },
  createdAt: "2026-08-24T12:00:00.000Z",
};

describe("startOpeningEnvironmentThread", () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.runAllTimers();
    vi.useRealTimers();
    loads.length = 0;
    stateOverrides.clear();
    appAtomRegistry.set(threadOutboxManager.queuedMessagesByThreadKeyAtom, {});
    appAtomRegistry.set(pendingThreadCreationOutcomesAtom, {});
  });

  it("waits for a queued thread creation to be delivered before loading the thread", () => {
    appAtomRegistry.set(threadOutboxManager.queuedMessagesByThreadKeyAtom, {
      [threadKey]: [creation],
    });
    startOpeningEnvironmentThread(environmentId, threadId);
    expect(loads).toEqual([]);

    appAtomRegistry.set(threadOutboxManager.queuedMessagesByThreadKeyAtom, {});
    appAtomRegistry.set(pendingThreadCreationOutcomesAtom, {
      [threadKey]: { kind: "delivered", message: creation },
    });
    startOpeningEnvironmentThread(environmentId, threadId);
    expect(loads).toEqual([threadKey]);
  });

  it("loads threads without a pending creation", () => {
    const { creation: _creation, ...followUp } = creation;
    const otherThreadId = ThreadId.make("thread-2");
    appAtomRegistry.set(threadOutboxManager.queuedMessagesByThreadKeyAtom, {
      [threadKey]: [followUp],
    });
    startOpeningEnvironmentThread(environmentId, threadId);
    startOpeningEnvironmentThread(environmentId, otherThreadId);
    expect(loads).toEqual([threadKey, `${environmentId}:${otherThreadId}`]);
  });

  it("tracks mounted observed threads past the opening hold window and across history pagination", async () => {
    const observedEnv = EnvironmentId.make("environment-obs");
    const observedThread = ThreadId.make("thread-obs");
    const observedKey = `${observedEnv}:${observedThread}`;
    const mountAtom = observedThreadMountAtom(`${observedEnv}\0${observedThread}`);

    stateOverrides.set(
      observedKey,
      AsyncResult.success({
        ...EMPTY_ENVIRONMENT_THREAD_STATE,
        status: "synchronizing",
      }),
    );

    const release = appAtomRegistry.mount(mountAtom);
    try {
      expect(getLoadingThreadCount()).toBe(1);

      // Still retained past OPENING_THREAD_HOLD_MS (3_000 ms) while mounted.
      vi.advanceTimersByTime(10_000);
      expect(getLoadingThreadCount()).toBe(1);

      // Drops to 0 once live and not paginating history.
      stateOverrides.set(
        observedKey,
        AsyncResult.success({
          ...EMPTY_ENVIRONMENT_THREAD_STATE,
          status: "live",
          history: { ...EMPTY_ENVIRONMENT_THREAD_STATE.history, loading: false },
        }),
      );
      appAtomRegistry.refresh(environmentThreads.stateAtom(observedEnv, observedThread));
      expect(getLoadingThreadCount()).toBe(0);

      // Returns to 1 when loading older history pages while mounted.
      stateOverrides.set(
        observedKey,
        AsyncResult.success({
          ...EMPTY_ENVIRONMENT_THREAD_STATE,
          status: "live",
          history: { ...EMPTY_ENVIRONMENT_THREAD_STATE.history, loading: true },
        }),
      );
      appAtomRegistry.refresh(environmentThreads.stateAtom(observedEnv, observedThread));
      expect(getLoadingThreadCount()).toBe(1);
    } finally {
      release();
    }

    // Unmounting releases the observed thread immediately (after scheduled finalizer).
    await vi.runAllTimersAsync();
    expect(getLoadingThreadCount()).toBe(0);
  });
});
