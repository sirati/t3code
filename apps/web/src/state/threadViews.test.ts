import {
  DEFAULT_CLIENT_SETTINGS,
  DEFAULT_THREAD_VIEW_ID,
  EnvironmentId,
  ThreadId,
  type ThreadView,
} from "@t3tools/contracts";
import { afterEach, describe, expect, it } from "vite-plus/test";

import {
  __resetClientSettingsPersistenceForTests,
  __setClientSettingsForTests,
} from "../hooks/useSettings";
import {
  __resetLocalThreadViewsFallbackForTests,
  clearMailboxDeferralImperative,
  deferMailboxThreadImperative,
  isActiveThreadViewMailboxMode,
  readActiveThreadView,
  readMailboxQueueDeferrals,
  readResolvedThreadViews,
  writeLocalThreadViewsFallback,
} from "./threadViews";

afterEach(() => {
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
  });
});
