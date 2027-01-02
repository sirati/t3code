import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { DEFAULT_CLIENT_SETTINGS } from "@t3tools/contracts/settings";
import { DEFAULT_THREAD_VIEW_ID, type ThreadView } from "@t3tools/contracts/threadViews";
import * as Effect from "effect/Effect";
import * as Atom from "effect/reactivity/Atom";
import { expect, it, vi } from "vite-plus/test";

import { fakeTimers, render } from "../../../test/render";
import {
  __resetClientSettingsPersistenceForTests,
  __setClientSettingsForTests,
  persistClientSettingsPatch,
} from "../../hooks/useSettings";
import { AppAtomRegistryProvider, appAtomRegistry } from "../../rpc/atomRegistry";
import {
  __resetLocalThreadViewsFallbackForTests,
  writeLocalThreadViewsFallback,
} from "../../state/threadViews";

const mocks = vi.hoisted(() => ({
  visitRun: vi.fn(),
}));

const shellKey = (ref: ScopedThreadRef) => `${ref.environmentId}:${ref.threadId}`;

vi.mock(import("../../state/threads"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    environmentThreadShells: {
      ...actual.environmentThreadShells,
      threadShellAtom: ((ref: ScopedThreadRef) => shellAtom(shellKey(ref))) as never,
    },
    threadEnvironment: {
      ...actual.threadEnvironment,
      visit: { label: "visit", run: mocks.visitRun } as never,
    },
  };
});

import { ThreadVisitWatermark } from "./ThreadVisitWatermark";

// Kept alive so a shell set before its tracker mounts is still there when it does.
const shellAtom = Atom.family((_key: string) => Atom.make<unknown>(null).pipe(Atom.keepAlive));

const NOW = Date.parse("2026-01-04T00:00:00.000Z");
const ENVIRONMENT = EnvironmentId.make("environment-visit-watermark");

function setShell(ref: ScopedThreadRef, updatedAt: string) {
  appAtomRegistry.set(shellAtom(shellKey(ref)), {
    environmentId: ref.environmentId,
    id: ref.threadId,
    updatedAt,
    lastVisitedAt: "2026-01-01T00:00:00.000Z",
    latestRun: null,
  });
}

function visitedThreadIds() {
  return mocks.visitRun.mock.calls.map(
    ([, input]) => (input as { input: { threadId: string } }).input.threadId,
  );
}

it("does not mark a run that finishes in a background window as seen", async () => {
  mocks.visitRun.mockReset();
  mocks.visitRun.mockReturnValue(Effect.void);
  const threadC: ScopedThreadRef = { environmentId: ENVIRONMENT, threadId: ThreadId.make("c") };
  setShell(threadC, "2026-01-02T00:00:00.000Z");
  let focused = true;
  let visibility: DocumentVisibilityState = "visible";
  using _focus = vi.spyOn(document, "hasFocus").mockImplementation(() => focused);
  using _visibility = vi
    .spyOn(document, "visibilityState", "get")
    .mockImplementation(() => visibility);
  using _timers = fakeTimers();
  vi.setSystemTime(NOW);

  await using _screen = await render(
    <AppAtomRegistryProvider>
      <ThreadVisitWatermark threadRef={threadC} />
    </AppAtomRegistryProvider>,
  );
  expect(visitedThreadIds()).toEqual(["c"]);

  // The user switches to another app while the run is still working.
  focused = false;
  visibility = "hidden";
  window.dispatchEvent(new Event("blur"));
  document.dispatchEvent(new Event("visibilitychange"));

  const completedAt = "2026-01-03T00:00:00.000Z";
  appAtomRegistry.set(shellAtom(shellKey(threadC)), {
    environmentId: threadC.environmentId,
    id: threadC.threadId,
    updatedAt: completedAt,
    lastVisitedAt: "2026-01-02T00:00:00.000Z",
    latestRun: { completedAt },
  });
  vi.advanceTimersByTime(60_000);

  expect(visitedThreadIds()).toEqual(["c"]);

  focused = true;
  visibility = "visible";
  document.dispatchEvent(new Event("visibilitychange"));
  window.dispatchEvent(new Event("focus"));

  expect(visitedThreadIds()).toEqual(["c", "c"]);
});

it("suppresses visits in mailbox mode and handles live settings, fallback, and focus updates without looping", async () => {
  mocks.visitRun.mockReset();
  mocks.visitRun.mockReturnValue(Effect.void);
  const threadM: ScopedThreadRef = { environmentId: ENVIRONMENT, threadId: ThreadId.make("m") };
  setShell(threadM, "2026-01-02T00:00:00.000Z");

  const inboxView: ThreadView = {
    id: "view-inbox",
    name: "Inbox",
    mode: "mailbox",
    projectKeys: [],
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
  let focused = true;
  let visibility: DocumentVisibilityState = "visible";
  using _focus = vi.spyOn(document, "hasFocus").mockImplementation(() => focused);
  using _visibility = vi
    .spyOn(document, "visibilityState", "get")
    .mockImplementation(() => visibility);

  __setClientSettingsForTests({
    ...DEFAULT_CLIENT_SETTINGS,
    activeThreadViewId: "view-inbox",
  });
  writeLocalThreadViewsFallback({ threadViews: [inboxView], mailboxQueueDeferrals: [] });

  try {
    await using _screen = await render(
      <AppAtomRegistryProvider>
        <ThreadVisitWatermark threadRef={threadM} />
      </AppAtomRegistryProvider>,
    );
    expect(visitedThreadIds()).toEqual([]);

    // Settings writes, local fallback updates, and focus transitions while mounted must not spin.
    await persistClientSettingsPatch({ wordWrap: false }, async () => undefined);
    writeLocalThreadViewsFallback({ threadViews: [inboxView], mailboxQueueDeferrals: [] });
    focused = false;
    visibility = "hidden";
    window.dispatchEvent(new Event("blur"));
    document.dispatchEvent(new Event("visibilitychange"));
    focused = true;
    visibility = "visible";
    document.dispatchEvent(new Event("visibilitychange"));
    window.dispatchEvent(new Event("focus"));
    expect(visitedThreadIds()).toEqual([]);

    // Leaving mailbox mode resumes automatic visit tracking immediately.
    await persistClientSettingsPatch(
      { activeThreadViewId: DEFAULT_THREAD_VIEW_ID },
      async () => undefined,
    );
    expect(visitedThreadIds()).toEqual(["m"]);
  } finally {
    __resetLocalThreadViewsFallbackForTests();
    __resetClientSettingsPersistenceForTests();
  }
});
