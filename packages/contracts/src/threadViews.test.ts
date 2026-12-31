import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";
import {
  DEFAULT_CLIENT_SETTINGS,
  DEFAULT_SERVER_SETTINGS,
  ClientSettingsSchema,
  ServerSettings,
  ServerSettingsPatch,
  applyServerSettingsWirePatch,
  decodeSparseServerSettings,
  diffServerSettingsWire,
  encodeSparseServerSettings,
} from "./settings.ts";
import {
  DEFAULT_THREAD_VIEW,
  DEFAULT_THREAD_VIEW_ID,
  MailboxQueueDeferral,
  ThreadView,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
} from "./threadViews.ts";

const decodeServerSettings = Schema.decodeUnknownSync(ServerSettings);
const decodeClientSettings = Schema.decodeUnknownSync(ClientSettingsSchema);
const decodeServerSettingsPatch = Schema.decodeUnknownSync(ServerSettingsPatch);
const decodeThreadView = Schema.decodeUnknownSync(ThreadView);
const decodeDeferral = Schema.decodeUnknownSync(MailboxQueueDeferral);

describe("threadViews contracts", () => {
  it("keeps vanilla defaults on ServerSettings and ClientSettings", () => {
    expect(DEFAULT_SERVER_SETTINGS.threadViews).toEqual([]);
    expect(DEFAULT_SERVER_SETTINGS.threadViewsUpdatedAt).toBeNull();
    expect(DEFAULT_SERVER_SETTINGS.mailboxQueueDeferrals).toEqual([]);
    expect(DEFAULT_SERVER_SETTINGS.mailboxQueueDeferralsUpdatedAt).toBeNull();
    expect(DEFAULT_CLIENT_SETTINGS.activeThreadViewId).toBe(DEFAULT_THREAD_VIEW_ID);

    const decodedServer = decodeServerSettings({});
    expect(decodedServer.threadViews).toEqual([]);
    expect(decodedServer.threadViewsUpdatedAt).toBeNull();
    expect(decodedServer.mailboxQueueDeferrals).toEqual([]);
    expect(decodedServer.mailboxQueueDeferralsUpdatedAt).toBeNull();

    const decodedClient = decodeClientSettings({});
    expect(decodedClient.activeThreadViewId).toBe(DEFAULT_THREAD_VIEW_ID);
  });

  it("decodes minimal ThreadView with defaults and accepts ServerSettingsPatch", () => {
    const view = decodeThreadView({ id: "inbox", name: "Inbox", mode: "mailbox" });
    expect(view).toEqual({
      id: "inbox",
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
      workingVisibility: "inherit",
      pinnedBehavior: "top",
    });

    const deferral = decodeDeferral({
      threadKey: "env-1:thread-1",
      deferredAt: "2026-04-01T12:00:00.000Z",
    });
    expect(deferral).toEqual({
      threadKey: "env-1:thread-1",
      deferredAt: "2026-04-01T12:00:00.000Z",
      runCompletedAt: null,
      requeuedWhileWorking: false,
      anchorMessageId: null,
      anchorMessageSnippet: null,
    });

    const workingReminder = decodeDeferral({
      threadKey: "env-1:thread-2",
      deferredAt: "2026-04-01T12:05:00.000Z",
      requeuedWhileWorking: true,
      anchorMessageId: "msg-42",
      anchorMessageSnippet: "Please refactor the scheduler",
    });
    expect(workingReminder).toEqual({
      threadKey: "env-1:thread-2",
      deferredAt: "2026-04-01T12:05:00.000Z",
      runCompletedAt: null,
      requeuedWhileWorking: true,
      anchorMessageId: "msg-42",
      anchorMessageSnippet: "Please refactor the scheduler",
    });

    const patch = decodeServerSettingsPatch({
      threadViews: [view],
      threadViewsUpdatedAt: "2026-12-23T15:00:00.000Z",
      mailboxQueueDeferrals: [deferral, workingReminder],
      mailboxQueueDeferralsUpdatedAt: "2026-12-23T15:00:01.000Z",
    });
    expect(patch.threadViews).toEqual([view]);
    expect(patch.threadViewsUpdatedAt).toBe("2026-12-23T15:00:00.000Z");
    expect(patch.mailboxQueueDeferrals).toEqual([deferral, workingReminder]);
    expect(patch.mailboxQueueDeferralsUpdatedAt).toBe("2026-12-23T15:00:01.000Z");

    const updatedSettings = {
      ...DEFAULT_SERVER_SETTINGS,
      threadViews: [view],
      threadViewsUpdatedAt: "2026-12-23T15:00:00.000Z",
      mailboxQueueDeferrals: [deferral, workingReminder],
      mailboxQueueDeferralsUpdatedAt: "2026-12-23T15:00:01.000Z",
    };
    const sparse = encodeSparseServerSettings(updatedSettings);
    expect(sparse.threadViewsUpdatedAt).toBe("2026-12-23T15:00:00.000Z");
    expect(sparse.mailboxQueueDeferralsUpdatedAt).toBe("2026-12-23T15:00:01.000Z");
    expect(decodeSparseServerSettings(sparse)).toEqual(updatedSettings);

    const wirePatch = diffServerSettingsWire(DEFAULT_SERVER_SETTINGS, updatedSettings);
    expect(applyServerSettingsWirePatch(DEFAULT_SERVER_SETTINGS, wirePatch)).toEqual(
      updatedSettings,
    );
  });

  it("normalizes default view overrides and deduplicates ids, keys, and deferrals", () => {
    const normalized = normalizeThreadViews([
      {
        ...DEFAULT_THREAD_VIEW,
        name: "Renamed Default",
        mode: "mailbox",
        projectKeys: ["env-1:p1"],
        hiddenThreadKeys: ["env-1:t1", "env-1:t1"],
        pinMode: "disabled",
        pinnedThreadKeys: ["env-1:t9"],
        unpinnedThreadKeys: ["env-1:t8"],
        groupMode: "separate",
        threadGroups: [{ threadKey: "env-1:t9", group: { id: "g1", name: "G1" } }],
        ungroupedThreadKeys: ["env-1:t7"],
        mailboxSnoozes: [
          {
            threadKey: "env-1:t9",
            snoozedAt: "2026-04-01T10:00:00.000Z",
            snoozedUntil: "2026-04-01T14:00:00.000Z",
            runCompletedAt: null,
          },
        ],
      },
      {
        id: "work",
        name: "Work",
        mode: "mailbox",
        projectKeys: ["env-1:p1", "env-1:p1", "env-1:p2"],
        hiddenThreadKeys: ["env-1:t2", "env-1:t2"],
        pinMode: "inherit",
        pinnedThreadKeys: ["env-1:pA", "env-1:pA", "env-1:pB"],
        unpinnedThreadKeys: ["env-1:pA", "env-1:u1", "env-1:u1"],
        groupMode: "inherit",
        threadGroups: [
          { threadKey: "env-1:gA", group: { id: "grp-1", name: "Old" } },
          { threadKey: "env-1:gA", group: { id: "grp-2", name: "New" } },
        ],
        ungroupedThreadKeys: ["env-1:gA", "env-1:ug1", "env-1:ug1"],
        mailboxSnoozes: [
          {
            threadKey: "env-1:s1",
            snoozedAt: "2026-04-01T10:00:00.000Z",
            snoozedUntil: "2026-04-01T14:00:00.000Z",
            runCompletedAt: null,
          },
          {
            threadKey: "env-1:s1",
            snoozedAt: "2026-04-01T11:00:00.000Z",
            snoozedUntil: "2026-04-01T15:00:00.000Z",
            runCompletedAt: "2026-04-01T09:00:00.000Z",
          },
        ],
        workingVisibility: "hidden",
        pinnedBehavior: "follow-working",
      },
      {
        id: "work",
        name: "Duplicate Work",
        mode: "standard",
        projectKeys: [],
        hiddenThreadKeys: [],
        pinMode: "separate",
        pinnedThreadKeys: [],
        unpinnedThreadKeys: [],
        groupMode: "separate",
        threadGroups: [],
        ungroupedThreadKeys: [],
        mailboxSnoozes: [],
        workingVisibility: "inherit",
        pinnedBehavior: "top",
      },
    ]);

    expect(normalized).toEqual([
      {
        ...DEFAULT_THREAD_VIEW,
        hiddenThreadKeys: ["env-1:t1"],
      },
      {
        id: "work",
        name: "Work",
        mode: "mailbox",
        projectKeys: ["env-1:p1", "env-1:p2"],
        hiddenThreadKeys: ["env-1:t2"],
        pinMode: "inherit",
        pinnedThreadKeys: ["env-1:pA", "env-1:pB"],
        unpinnedThreadKeys: ["env-1:u1"],
        groupMode: "inherit",
        threadGroups: [{ threadKey: "env-1:gA", group: { id: "grp-2", name: "New" } }],
        ungroupedThreadKeys: ["env-1:ug1"],
        mailboxSnoozes: [
          {
            threadKey: "env-1:s1",
            snoozedAt: "2026-04-01T11:00:00.000Z",
            snoozedUntil: "2026-04-01T15:00:00.000Z",
            runCompletedAt: "2026-04-01T09:00:00.000Z",
          },
        ],
        workingVisibility: "hidden",
        pinnedBehavior: "follow-working",
      },
    ]);

    // Drops default entry entirely when no threads are hidden from Default.
    expect(normalizeThreadViews([{ ...DEFAULT_THREAD_VIEW }])).toEqual([]);

    const deferrals = normalizeMailboxQueueDeferrals([
      {
        threadKey: "env-1:t1",
        deferredAt: "2026-04-01T10:00:00.000Z",
        runCompletedAt: null,
        requeuedWhileWorking: false,
        anchorMessageId: "stale-id",
        anchorMessageSnippet: "should be cleared when not working",
      },
      {
        threadKey: "env-1:t2",
        deferredAt: "2026-04-01T11:00:00.000Z",
        runCompletedAt: null,
        requeuedWhileWorking: true,
        anchorMessageId: "msg-9",
        anchorMessageSnippet: "Line 1\n\tLine 2   with spaces",
      },
      {
        threadKey: "env-1:t1",
        deferredAt: "2026-04-01T12:00:00.000Z",
        runCompletedAt: "2026-04-01T09:00:00.000Z",
        requeuedWhileWorking: false,
        anchorMessageId: null,
        anchorMessageSnippet: null,
      },
    ]);
    expect(deferrals).toEqual([
      {
        threadKey: "env-1:t2",
        deferredAt: "2026-04-01T11:00:00.000Z",
        runCompletedAt: null,
        requeuedWhileWorking: true,
        anchorMessageId: "msg-9",
        anchorMessageSnippet: "Line 1 Line 2 with spaces",
      },
      {
        threadKey: "env-1:t1",
        deferredAt: "2026-04-01T12:00:00.000Z",
        runCompletedAt: "2026-04-01T09:00:00.000Z",
        requeuedWhileWorking: false,
        anchorMessageId: null,
        anchorMessageSnippet: null,
      },
    ]);
  });
});
