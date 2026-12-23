import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";
import {
  DEFAULT_SERVER_SETTINGS,
  DEFAULT_WORKSPACE_PROFILE,
  DEFAULT_WORKSPACE_PROFILE_ID,
  IsoDateTime,
  ServerSettings,
  T3WorkspaceProfile,
  createWorkspaceProfileId,
  normalizeWorkspaceProfiles,
  resolveWorkspaceProfile,
} from "./index.ts";

const decodeServerSettings = Schema.decodeSync(ServerSettings);

describe("workspaceProfiles contracts", () => {
  it("defaults ServerSettings to a single default workspace profile for single-workspace compatibility", () => {
    const decoded = decodeServerSettings({});
    expect(decoded.workspaces).toEqual([DEFAULT_WORKSPACE_PROFILE]);
    expect(decoded.defaultWorkspaceId).toBe(DEFAULT_WORKSPACE_PROFILE_ID);
    expect(DEFAULT_SERVER_SETTINGS.workspaces).toEqual([DEFAULT_WORKSPACE_PROFILE]);
    expect(DEFAULT_SERVER_SETTINGS.defaultWorkspaceId).toBe(DEFAULT_WORKSPACE_PROFILE_ID);
  });

  it("normalizes workspace profiles, deduplicates ids, and ensures a valid defaultWorkspaceId", () => {
    const work: T3WorkspaceProfile = {
      id: "work",
      name: "  Work  ",
      createdAt: IsoDateTime.make("2026-04-01T00:00:00.000Z"),
      threadViews: [
        {
          id: "view-inbox",
          name: "Inbox",
          mode: "mailbox",
          projectKeys: ["env:p1", "env:p1"],
          hiddenThreadKeys: ["env:t1", "env:t1"],
          workingVisibility: "shelf",
          pinnedBehavior: "follow-working",
          pinMode: "separate",
          pinnedThreadKeys: [],
          unpinnedThreadKeys: [],
          groupMode: "separate",
          threadGroups: [],
          ungroupedThreadKeys: [],
          mailboxSnoozes: [],
        },
      ],
      mailboxQueueDeferrals: [],
      defaultViewPinnedThreadKeys: ["env:t2", "env:t2"],
    };

    const normalizedEmpty = normalizeWorkspaceProfiles([], "missing");
    expect(normalizedEmpty.workspaces).toEqual([DEFAULT_WORKSPACE_PROFILE]);
    expect(normalizedEmpty.defaultWorkspaceId).toBe(DEFAULT_WORKSPACE_PROFILE_ID);

    const normalized = normalizeWorkspaceProfiles(
      [work, { ...work, name: "Duplicate" }],
      "missing",
    );
    expect(normalized.workspaces).toHaveLength(1);
    expect(normalized.workspaces[0]?.name).toBe("Work");
    expect(normalized.workspaces[0]?.defaultViewPinnedThreadKeys).toEqual(["env:t2"]);
    expect(normalized.defaultWorkspaceId).toBe("work");
    expect(resolveWorkspaceProfile(normalized.workspaces, "unknown", "work").id).toBe("work");
  });

  it("generates unique URL-safe slug ids", () => {
    const existing = new Set(["personal", "personal-2"]);
    expect(createWorkspaceProfileId("Personal!", existing)).toBe("personal-3");
    expect(createWorkspaceProfileId("   ", new Set())).toBe("workspace");
  });
});
