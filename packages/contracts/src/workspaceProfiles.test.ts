import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";
import { IsoDateTime } from "./baseSchemas.ts";
import { DEFAULT_SERVER_SETTINGS, ServerSettings } from "./settings.ts";
import {
  DEFAULT_WORKSPACE_PROFILE,
  DEFAULT_WORKSPACE_PROFILE_ID,
  EVERYTHING_WORKSPACE_PROFILE,
  EVERYTHING_WORKSPACE_PROFILE_ID,
  T3WorkspaceProfile,
  WorkspaceProfileDeleteInput,
  createWorkspaceProfileId,
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  normalizeWorkspaceProfiles,
  resolveDefaultConcreteWorkspaceId,
  resolveWorkspaceProfile,
} from "./workspaceProfiles.ts";

const decodeServerSettings = Schema.decodeSync(ServerSettings);
const decodeDeleteInput = Schema.decodeSync(WorkspaceProfileDeleteInput);

describe("workspaceProfiles contracts", () => {
  it("defaults ServerSettings to a single concrete default workspace and normalizes with built-in Everything", () => {
    const decoded = decodeServerSettings({});
    expect(getConcreteWorkspaceProfiles(decoded.workspaces)).toEqual([DEFAULT_WORKSPACE_PROFILE]);
    expect(decoded.defaultWorkspaceId).toBe(DEFAULT_WORKSPACE_PROFILE_ID);
    expect(
      normalizeWorkspaceProfiles(decoded.workspaces, decoded.defaultWorkspaceId).workspaces,
    ).toEqual([DEFAULT_WORKSPACE_PROFILE, EVERYTHING_WORKSPACE_PROFILE]);
    expect(DEFAULT_SERVER_SETTINGS.defaultWorkspaceId).toBe(DEFAULT_WORKSPACE_PROFILE_ID);
    expect(isEverythingWorkspaceId(EVERYTHING_WORKSPACE_PROFILE_ID)).toBe(true);
    expect(isEverythingWorkspaceId(DEFAULT_WORKSPACE_PROFILE_ID)).toBe(false);
  });

  it("normalizes workspace profiles, deduplicates ids, preserves built-in Everything, and ensures a valid defaultWorkspaceId", () => {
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
    expect(normalizedEmpty.workspaces).toEqual([
      DEFAULT_WORKSPACE_PROFILE,
      EVERYTHING_WORKSPACE_PROFILE,
    ]);
    expect(normalizedEmpty.defaultWorkspaceId).toBe(DEFAULT_WORKSPACE_PROFILE_ID);

    const normalized = normalizeWorkspaceProfiles(
      [work, { ...work, name: "Duplicate" }],
      "missing",
    );
    expect(normalized.workspaces.map((w) => w.id)).toEqual(["work", "everything"]);
    expect(normalized.workspaces[0]?.name).toBe("Work");
    expect(normalized.workspaces[0]?.defaultViewPinnedThreadKeys).toEqual(["env:t2"]);
    expect(normalized.defaultWorkspaceId).toBe("work");
    expect(resolveWorkspaceProfile(normalized.workspaces, "unknown", "work").id).toBe("work");

    // Everything can be set as environment default, while concrete default resolves to first concrete workspace.
    const everythingDefault = normalizeWorkspaceProfiles([work], EVERYTHING_WORKSPACE_PROFILE_ID);
    expect(everythingDefault.defaultWorkspaceId).toBe(EVERYTHING_WORKSPACE_PROFILE_ID);
    expect(
      resolveDefaultConcreteWorkspaceId(
        everythingDefault.workspaces,
        everythingDefault.defaultWorkspaceId,
      ),
    ).toBe("work");
  });

  it("generates unique URL-safe slug ids and reserves 'everything'", () => {
    const existing = new Set(["personal", "personal-2"]);
    expect(createWorkspaceProfileId("Personal!", existing)).toBe("personal-3");
    expect(createWorkspaceProfileId("   ", new Set())).toBe("workspace");
    expect(createWorkspaceProfileId("Everything", new Set())).not.toBe(
      EVERYTHING_WORKSPACE_PROFILE_ID,
    );
  });

  it("decodes WorkspaceProfileDeleteInput with optional unsettledThreadsAction", () => {
    expect(decodeDeleteInput({ workspaceId: "work" })).toEqual({ workspaceId: "work" });
    expect(
      decodeDeleteInput({
        workspaceId: "work",
        unsettledThreadsAction: { kind: "move", targetWorkspaceId: "default" },
      }),
    ).toEqual({
      workspaceId: "work",
      unsettledThreadsAction: { kind: "move", targetWorkspaceId: "default" },
    });
    expect(
      decodeDeleteInput({
        workspaceId: "work",
        unsettledThreadsAction: { kind: "settle" },
      }),
    ).toEqual({
      workspaceId: "work",
      unsettledThreadsAction: { kind: "settle" },
    });
  });
});
