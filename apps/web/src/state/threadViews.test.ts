import {
  DEFAULT_CLIENT_SETTINGS,
  DEFAULT_THREAD_VIEW_ID,
  EnvironmentId,
  ThreadId,
  type ClientSettings,
  type ThreadView,
} from "@t3tools/contracts";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import {
  __resetClientSettingsPersistenceForTests,
  __setClientSettingsForTests,
  ensureClientSettingsHydrated,
  persistClientSettingsPatch,
} from "../hooks/useSettings";
import { appAtomRegistry } from "../rpc/atomRegistry";
import {
  __resetLocalThreadViewsFallbackForTests,
  activeThreadViewIsMailboxAtom,
  clearMailboxDeferralImperative,
  deferMailboxThreadImperative,
  editThreadGroupInViewImperative,
  isActiveThreadViewMailboxMode,
  readActiveThreadView,
  readMailboxQueueDeferrals,
  readResolvedThreadViews,
  reorderPinnedThreadsInViewImperative,
  setThreadGroupsInViewImperative,
  setThreadPinnedInViewImperative,
  setThreadsHiddenInViewImperative,
  snoozeThreadInMailboxViewImperative,
  writeLocalThreadViewsFallback,
} from "./threadViews";

afterEach(() => {
  vi.unstubAllGlobals();
  __resetLocalThreadViewsFallbackForTests();
  __resetClientSettingsPersistenceForTests();
});

describe("web threadViews state helpers", () => {
  it("resolves views, detects mailbox mode, and manages deferrals in local fallback", () => {
    const inbox: ThreadView = {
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
    writeLocalThreadViewsFallback({ threadViews: [inbox], mailboxQueueDeferrals: [] });
    __setClientSettingsForTests({
      ...DEFAULT_CLIENT_SETTINGS,
      activeThreadViewId: DEFAULT_THREAD_VIEW_ID,
    });

    expect(readResolvedThreadViews().map((v) => v.id)).toEqual([
      DEFAULT_THREAD_VIEW_ID,
      "view-inbox",
    ]);
    expect(readActiveThreadView().id).toBe(DEFAULT_THREAD_VIEW_ID);
    expect(isActiveThreadViewMailboxMode()).toBe(false);

    __setClientSettingsForTests({ ...DEFAULT_CLIENT_SETTINGS, activeThreadViewId: "view-inbox" });
    expect(readActiveThreadView().id).toBe("view-inbox");
    expect(isActiveThreadViewMailboxMode()).toBe(true);

    const envId = EnvironmentId.make("env-1");
    const threadId = ThreadId.make("t-1");
    deferMailboxThreadImperative(
      { environmentId: envId, id: threadId, latestRun: null },
      "2026-04-10T12:00:00.000Z",
    );
    expect(readMailboxQueueDeferrals()).toEqual([
      {
        threadKey: "env-1:t-1",
        deferredAt: "2026-04-10T12:00:00.000Z",
        runCompletedAt: null,
        requeuedWhileWorking: false,
        anchorMessageId: null,
        anchorMessageSnippet: null,
      },
    ]);

    deferMailboxThreadImperative(
      { environmentId: envId, id: threadId, latestRun: null },
      "2026-04-10T12:05:00.000Z",
      {
        requeuedWhileWorking: true,
        anchorMessageId: "msg-12",
        anchorMessageText: "Investigate timeout in worker loop",
      },
    );
    expect(readMailboxQueueDeferrals()).toEqual([
      {
        threadKey: "env-1:t-1",
        deferredAt: "2026-04-10T12:05:00.000Z",
        runCompletedAt: null,
        requeuedWhileWorking: true,
        anchorMessageId: "msg-12",
        anchorMessageSnippet: "Investigate timeout in worker loop",
      },
    ]);

    clearMailboxDeferralImperative("env-1:t-1");
    expect(readMailboxQueueDeferrals()).toEqual([]);

    snoozeThreadInMailboxViewImperative(
      "view-inbox",
      { environmentId: envId, id: threadId, latestRun: null },
      "2026-04-10T12:00:00.000Z",
    );
    expect(readActiveThreadView().mailboxSnoozes).toEqual([
      {
        threadKey: "env-1:t-1",
        snoozedAt: "2026-04-10T12:00:00.000Z",
        snoozedUntil: "2026-04-10T16:00:00.000Z",
        runCompletedAt: null,
      },
    ]);
    // Clearing deferral on send/mark-read also clears per-view mailbox snoozes.
    clearMailboxDeferralImperative("env-1:t-1");
    expect(readActiveThreadView().mailboxSnoozes).toEqual([]);

    setThreadPinnedInViewImperative("view-inbox", "env-1:t-1", true);
    setThreadPinnedInViewImperative("view-inbox", "env-1:t-2", true);
    reorderPinnedThreadsInViewImperative("view-inbox", ["env-1:t-1", "env-1:t-2"]);
    expect(readActiveThreadView().pinnedThreadKeys).toEqual(["env-1:t-1", "env-1:t-2"]);

    setThreadGroupsInViewImperative("view-inbox", [
      { threadKey: "env-1:t-1", group: { id: "g1", name: "Alpha" } },
    ]);
    editThreadGroupInViewImperative("view-inbox", "g1", { id: "g1", name: "Beta" }, []);
    expect(readActiveThreadView().threadGroups).toEqual([
      { threadKey: "env-1:t-1", group: { id: "g1", name: "Beta" } },
    ]);

    setThreadsHiddenInViewImperative("view-inbox", ["env-1:t-1", "env-1:t-2"], true);
    expect(readActiveThreadView().hiddenThreadKeys).toEqual(["env-1:t-1", "env-1:t-2"]);
  });

  it("updates observed activeThreadViewIsMailboxAtom across hydration, client settings, and fallback writes without looping", async () => {
    let finishHydration!: (settings: ClientSettings) => void;
    const desktopBridge = {
      getClientSettings: () =>
        new Promise<ClientSettings | null>((resolve) => {
          finishHydration = resolve;
        }),
      setClientSettings: async () => undefined,
    };
    vi.stubGlobal("window", Object.assign(new EventTarget(), { desktopBridge }));

    const inbox: ThreadView = {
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

    const observed: boolean[] = [];
    const unsubscribe = appAtomRegistry.subscribe(
      activeThreadViewIsMailboxAtom,
      (value) => observed.push(value),
      { immediate: true },
    );

    try {
      expect(observed).toEqual([false]);

      // Async hydration completing while the atom is observed previously spun forever inside
      // clientSettingsListeners iteration when activeThreadViewIsMailboxAtom refreshed itself.
      finishHydration({ ...DEFAULT_CLIENT_SETTINGS, wordWrap: false });
      await ensureClientSettingsHydrated();
      expect(observed).toEqual([false]);

      writeLocalThreadViewsFallback({ threadViews: [inbox], mailboxQueueDeferrals: [] });
      expect(observed).toEqual([false]);

      await persistClientSettingsPatch({ activeThreadViewId: "view-inbox" });
      expect(observed).toEqual([false, true]);

      // Unrelated client settings writes keep the mailbox value steady without re-emitting.
      await persistClientSettingsPatch({ wordWrap: true });
      expect(observed).toEqual([false, true]);

      await persistClientSettingsPatch({ activeThreadViewId: DEFAULT_THREAD_VIEW_ID });
      expect(observed).toEqual([false, true, false]);
    } finally {
      unsubscribe();
    }
  });
});
