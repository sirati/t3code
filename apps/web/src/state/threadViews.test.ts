import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { type ClientSettings, DEFAULT_CLIENT_SETTINGS } from "@t3tools/contracts/settings";
import { DEFAULT_THREAD_VIEW_ID, type ThreadView } from "@t3tools/contracts/threadViews";
import { createThreadViewActions } from "@t3tools/client-runtime/state/thread-list";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import {
  __resetClientSettingsPersistenceForTests,
  __setClientSettingsForTests,
  ensureClientSettingsHydrated,
  getClientSettings,
  persistClientSettingsPatch,
} from "../hooks/useSettings";
import { appAtomRegistry } from "../rpc/atomRegistry";
import {
  __resetLocalThreadViewsFallbackForTests,
  activeThreadViewIsMailboxAtom,
  clearMailboxDeferralImperative,
  effectiveThreadViewsStateAtom,
  isActiveThreadViewMailboxMode,
  persistThreadViewsPatch,
  readActiveThreadView,
  selectActiveThreadView,
  setThreadGroupsInViewImperative,
  setThreadPinnedInViewImperative,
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

    const readActions = () => {
      const effective = appAtomRegistry.get(effectiveThreadViewsStateAtom);
      return createThreadViewActions({
        persistedViews: effective.threadViews,
        mailboxQueueDeferrals: effective.mailboxQueueDeferrals,
        activeThreadViewId: getClientSettings().activeThreadViewId,
        persistPatch: persistThreadViewsPatch,
        onSelectView: (viewId) => {
          void selectActiveThreadView(viewId);
        },
      });
    };

    expect(readActions().views.map((v) => v.id)).toEqual([DEFAULT_THREAD_VIEW_ID, "view-inbox"]);
    expect(readActiveThreadView().id).toBe(DEFAULT_THREAD_VIEW_ID);
    expect(isActiveThreadViewMailboxMode()).toBe(false);

    __setClientSettingsForTests({ ...DEFAULT_CLIENT_SETTINGS, activeThreadViewId: "view-inbox" });
    expect(readActiveThreadView().id).toBe("view-inbox");
    expect(isActiveThreadViewMailboxMode()).toBe(true);

    const envId = EnvironmentId.make("env-1");
    const threadId = ThreadId.make("t-1");
    readActions().deferThreadInMailbox(
      { environmentId: envId, id: threadId, latestRun: null },
      "2026-04-10T12:00:00.000Z",
    );
    expect(appAtomRegistry.get(effectiveThreadViewsStateAtom).mailboxQueueDeferrals).toEqual([
      {
        threadKey: "env-1:t-1",
        deferredAt: "2026-04-10T12:00:00.000Z",
        runCompletedAt: null,
        requeuedWhileWorking: false,
        anchorMessageId: null,
        anchorMessageSnippet: null,
      },
    ]);

    readActions().deferThreadInMailbox(
      { environmentId: envId, id: threadId, latestRun: null },
      "2026-04-10T12:05:00.000Z",
      {
        requeuedWhileWorking: true,
        anchorMessageId: "msg-12",
        anchorMessageText: "Investigate timeout in worker loop",
      },
    );
    expect(appAtomRegistry.get(effectiveThreadViewsStateAtom).mailboxQueueDeferrals).toEqual([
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
    expect(appAtomRegistry.get(effectiveThreadViewsStateAtom).mailboxQueueDeferrals).toEqual([]);

    readActions().snoozeThreadInMailbox(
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
    readActions().reorderViewPinnedThreads("view-inbox", ["env-1:t-1", "env-1:t-2"]);
    expect(readActiveThreadView().pinnedThreadKeys).toEqual(["env-1:t-1", "env-1:t-2"]);

    setThreadGroupsInViewImperative("view-inbox", [
      { threadKey: "env-1:t-1", group: { id: "g1", name: "Alpha" } },
    ]);
    readActions().editThreadGroup("view-inbox", "g1", { id: "g1", name: "Beta" }, []);
    expect(readActiveThreadView().threadGroups).toEqual([
      { threadKey: "env-1:t-1", group: { id: "g1", name: "Beta" } },
    ]);

    readActions().setThreadsHidden("view-inbox", ["env-1:t-1", "env-1:t-2"], true);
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
