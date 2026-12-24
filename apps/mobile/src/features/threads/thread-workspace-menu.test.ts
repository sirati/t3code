import {
  DEFAULT_WORKSPACE_PROFILE,
  EVERYTHING_WORKSPACE_PROFILE,
  IsoDateTime,
  ThreadId,
} from "@t3tools/contracts";
import {
  formatSentFromWorkspaceLabel,
  resolveThreadRowSentFromLabel,
  type ThreadWorkspaceVisibilityEntry,
} from "@t3tools/client-runtime/state/workspace-profiles";
import { describe, expect, it, vi } from "vite-plus/test";

import { buildHomeListFilterMenuItems } from "../home/home-list-filter-menu";
import {
  buildMobileHideInViewMenuAction,
  buildMobileShowInWorkspaceAppBarItem,
  buildMobileShowInWorkspaceMenuAction,
  parseHideInViewMenuEvent,
  parseShowInWorkspaceMenuEvent,
  workspaceVisibilityEntriesEqual,
} from "./thread-workspace-menu";

const TWO_WORKSPACES: ReadonlyArray<ThreadWorkspaceVisibilityEntry> = [
  { id: "default", name: "Default", visible: true, disabled: true },
  { id: "work", name: "Work", visible: false, disabled: false },
];

describe("mobile thread workspace menu & Sent from formatting", () => {
  it("hides Show in workspace when only one workspace exists and exposes checkmarks + disabled guard when multiple exist", () => {
    expect(buildMobileShowInWorkspaceMenuAction(undefined)).toBeNull();
    expect(buildMobileShowInWorkspaceMenuAction([TWO_WORKSPACES[0]!])).toBeNull();

    const action = buildMobileShowInWorkspaceMenuAction(TWO_WORKSPACES);
    expect(action).toEqual({
      id: "show-in-workspace",
      title: "Show in workspace",
      image: "square.grid.2x2",
      subactions: [
        {
          id: "workspace:default",
          title: "Default",
          state: "on",
          attributes: { disabled: true },
        },
        {
          id: "workspace:work",
          title: "Work",
          state: "off",
        },
      ],
    });

    expect(parseShowInWorkspaceMenuEvent("workspace:work")).toBe("work");
    expect(parseShowInWorkspaceMenuEvent("workspace:")).toBeNull();
    expect(parseShowInWorkspaceMenuEvent("archive")).toBeNull();

    expect(
      buildMobileHideInViewMenuAction([{ id: "default", name: "Default", hidden: false }]),
    ).toBeNull();
    expect(
      buildMobileHideInViewMenuAction([
        { id: "default", name: "Default", hidden: false },
        { id: "inbox", name: "Inbox", hidden: true },
      ]),
    ).toEqual({
      id: "hide-in-view",
      title: "Hide in view",
      image: "eye.slash",
      subactions: [
        { id: "hide-in-view:default", title: "Default", state: "off" },
        { id: "hide-in-view:inbox", title: "Inbox", state: "on" },
      ],
    });
    expect(parseHideInViewMenuEvent("hide-in-view:inbox")).toBe("inbox");
    expect(parseHideInViewMenuEvent("hide-in-view:")).toBeNull();
  });

  it("builds AppBar title menu Show in workspace submenu and invokes onToggle", () => {
    const onToggle = vi.fn();
    expect(buildMobileShowInWorkspaceAppBarItem([], onToggle)).toBeNull();

    const item = buildMobileShowInWorkspaceAppBarItem(TWO_WORKSPACES, onToggle);
    expect(item?.title).toBe("Show in workspace");
    expect(item !== null && "items" in item).toBe(true);
    if (item === null || !("items" in item)) {
      throw new Error("Expected submenu item");
    }
    expect(item.items).toHaveLength(2);
    expect(item.items[0]).toMatchObject({
      id: "workspace:default",
      title: "Default",
      selected: true,
      disabled: true,
    });
    expect(item.items[1]).toMatchObject({
      id: "workspace:work",
      title: "Work",
      selected: false,
      disabled: false,
    });

    const workItem = item.items[1];
    expect(workItem !== undefined && "onPress" in workItem).toBe(true);
    if (workItem !== undefined && "onPress" in workItem) {
      workItem.onPress();
    }
    expect(onToggle).toHaveBeenCalledExactlyOnceWith(TWO_WORKSPACES[1]);
  });

  it("compares workspace visibility entry lists structurally", () => {
    expect(
      workspaceVisibilityEntriesEqual(TWO_WORKSPACES, [
        { id: "default", name: "Default", visible: true, disabled: true },
        { id: "work", name: "Work", visible: false, disabled: false },
      ]),
    ).toBe(true);
    expect(
      workspaceVisibilityEntriesEqual(TWO_WORKSPACES, [
        { id: "default", name: "Default", visible: true, disabled: false },
        { id: "work", name: "Work", visible: true, disabled: false },
      ]),
    ).toBe(false);
  });

  it("exposes Workspace switcher and Manage workspaces in list filter menu only when multiple workspaces exist", () => {
    const onSelectWorkspace = vi.fn();
    const onManageWorkspaces = vi.fn();

    const singleItems = buildHomeListFilterMenuItems({
      environments: [],
      projects: [],
      workspaces: [
        { id: "default", name: "Default" },
        { id: "everything", name: "Everything" },
      ],
      activeWorkspaceId: "default",
      onSelectWorkspace,
      onManageWorkspaces,
      selectedEnvironmentId: null,
      selectedProjectKey: null,
      onEnvironmentChange: vi.fn(),
      onProjectChange: vi.fn(),
    });
    expect(singleItems.find((item) => item.id === "workspaces")).toBeUndefined();

    const multiItems = buildHomeListFilterMenuItems({
      environments: [],
      projects: [],
      workspaces: [
        { id: "default", name: "Default" },
        { id: "work", name: "Work" },
      ],
      activeWorkspaceId: "default",
      onSelectWorkspace,
      onManageWorkspaces,
      selectedEnvironmentId: null,
      selectedProjectKey: null,
      onEnvironmentChange: vi.fn(),
      onProjectChange: vi.fn(),
    });
    const workspaceMenu = multiItems.find((item) => item.id === "workspaces");
    expect(workspaceMenu?.title).toBe("Workspace");
    expect(workspaceMenu !== undefined && "items" in workspaceMenu).toBe(true);
    if (workspaceMenu === undefined || !("items" in workspaceMenu)) {
      throw new Error("Expected workspaces submenu");
    }
    expect(workspaceMenu.items.map((entry) => entry.id)).toEqual([
      "workspace:default",
      "workspace:work",
      "workspace:manage",
    ]);
    const defaultItem = workspaceMenu.items[0];
    const workItem = workspaceMenu.items[1];
    const manageItem = workspaceMenu.items[2];
    expect(defaultItem !== undefined && "selected" in defaultItem && defaultItem.selected).toBe(
      true,
    );
    if (workItem !== undefined && "onPress" in workItem) {
      workItem.onPress();
    }
    expect(onSelectWorkspace).toHaveBeenCalledExactlyOnceWith("work");
    if (manageItem !== undefined && "onPress" in manageItem) {
      manageItem.onPress();
    }
    expect(onManageWorkspaces).toHaveBeenCalledOnce();
  });

  it("reuses shared Sent from <Name> formatting strictly when explicitly sent via Show in workspace", () => {
    const label = formatSentFromWorkspaceLabel("Personal");
    expect(label).toBe("Sent from Personal");
    expect(label.toLowerCase()).not.toContain("workspace");

    const workspaces = [
      DEFAULT_WORKSPACE_PROFILE,
      {
        ...DEFAULT_WORKSPACE_PROFILE,
        id: "work",
        name: "Work",
      },
      EVERYTHING_WORKSPACE_PROFILE,
    ];
    const rowLabel = resolveThreadRowSentFromLabel({
      workspaces,
      activeWorkspaceId: "default",
      statesForThread: [
        {
          threadId: ThreadId.make("t-1"),
          workspaceId: "default",
          seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
          lastSentAt: null,
          sentFromWorkspaceId: "work",
          settledAt: null,
          archivedAt: null,
          pinnedAt: null,
          group: null,
        },
      ],
    });
    expect(rowLabel).toBe("Sent from Work");
    expect(rowLabel?.toLowerCase()).not.toContain("workspace");

    // Never show Sent from merely because another workspace messaged on the thread or when active row has no sentFromWorkspaceId.
    expect(
      resolveThreadRowSentFromLabel({
        workspaces,
        activeWorkspaceId: "default",
        statesForThread: [
          {
            threadId: ThreadId.make("t-1"),
            workspaceId: "work",
            seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
        ],
      }),
    ).toBeNull();
    expect(
      resolveThreadRowSentFromLabel({
        workspaces,
        activeWorkspaceId: "work",
        statesForThread: [
          {
            threadId: ThreadId.make("t-1"),
            workspaceId: "work",
            seenAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
            lastSentAt: IsoDateTime.make("2026-04-10T10:00:00.000Z"),
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: null,
            pinnedAt: null,
            group: null,
          },
        ],
      }),
    ).toBeNull();
  });
});
