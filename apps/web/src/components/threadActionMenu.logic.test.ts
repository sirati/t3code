import { describe, expect, it } from "vite-plus/test";

import type { ContextMenuItem } from "@t3tools/contracts";

import {
  buildSidebarThreadMenuItems,
  buildThreadActionMenuItems,
  type ThreadActionMenuState,
} from "./threadActionMenu.logic";

const baseState: ThreadActionMenuState = {
  canOperate: true,
  branch: null,
  isPinned: false,
  isSettled: false,
  autoSettleEnabled: true,
  isSnoozed: false,
  canSnoozeNow: true,
  isRegeneratingTitle: false,
  isRunning: false,
  hasCompletedRun: true,
  supports: {
    settlement: true,
    autoSettleOptOut: true,
    snooze: true,
    pinning: true,
    titleRegeneration: true,
  },
  snoozePresets: [
    { id: "hour", label: "In 1 hour", whenLabel: "3:00 PM", snoozedUntil: "2026-08-07T15:00:00Z" },
  ],
};

describe("buildThreadActionMenuItems", () => {
  it.each([false, true])(
    "disables both lifecycle directions without permission (reversed: %s)",
    (reversed) => {
      const items = buildThreadActionMenuItems({
        ...baseState,
        canOperate: false,
        isPinned: reversed,
        isSettled: reversed,
        isSnoozed: reversed,
      });
      const expected = reversed
        ? [
            "unpin",
            "unsettle",
            "unsnooze",
            "rename",
            "regenerate-title",
            "auto-settle",
            "archive",
            "delete",
          ]
        : [
            "pin",
            "settle",
            "snooze",
            "rename",
            "regenerate-title",
            "auto-settle",
            "archive",
            "delete",
          ];
      expect(items.filter((item) => item.disabled).map((item) => item.id)).toEqual(expected);
      expect(
        items.find((item) => item.id === "snooze")?.children?.every((child) => child.disabled) ??
          true,
      ).toBe(true);
    },
  );

  it("disables archive, moving and turning into a project while the thread is running", () => {
    const items = buildThreadActionMenuItems({
      ...baseState,
      isRunning: true,
      canTurnIntoProject: true,
      canContinueElsewhere: true,
    });
    expect(items.find((item) => item.id === "archive")?.disabled).toBe(true);
    expect(items.find((item) => item.id === "turn-into-project")?.disabled).toBe(true);
    expect(items.find((item) => item.id === "continue-elsewhere")?.disabled).toBe(true);
  });

  it("labels Archive as 'Archive everywhere' only when archiveEverywhere is true", () => {
    const singleItems = buildThreadActionMenuItems({ ...baseState, archiveEverywhere: false });
    expect(singleItems.find((item) => item.id === "archive")?.label).toBe("Archive thread");

    const everywhereItems = buildThreadActionMenuItems({ ...baseState, archiveEverywhere: true });
    expect(everywhereItems.find((item) => item.id === "archive")?.label).toBe("Archive everywhere");

    const sidebarSingle = buildSidebarThreadMenuItems({
      ...baseState,
      confirmsDelete: false,
      archiveEverywhere: false,
    });
    expect(sidebarSingle.find((item) => item.id === "archive")?.label).toBe("Archive");

    const sidebarEverywhere = buildSidebarThreadMenuItems({
      ...baseState,
      confirmsDelete: false,
      archiveEverywhere: true,
    });
    expect(sidebarEverywhere.find((item) => item.id === "archive")?.label).toBe(
      "Archive everywhere",
    );
  });

  it("attaches shortcut labels for rename and other thread shortcuts", () => {
    const items = buildThreadActionMenuItems({
      ...baseState,
      shortcutLabel: (command) => (command === "thread.rename" ? "F2" : null),
    });
    expect(items.find((item) => item.id === "rename")?.detail).toBe("F2");
  });
});

describe("buildSidebarThreadMenuItems", () => {
  it("keeps guest sharing, copying and triage open to read-only clients", () => {
    const items = buildSidebarThreadMenuItems({
      ...baseState,
      canOperate: false,
      canTriage: true,
      grouped: false,
      branch: "main",
      canShareWithGuest: true,
      canContinueElsewhere: true,
      canMoveWorkspace: true,
      confirmsDelete: true,
    });
    const disabled = (list: ReadonlyArray<ContextMenuItem>): string[] =>
      list.flatMap((item) => [
        ...(item.disabled ? [item.id] : []),
        ...disabled(item.children ?? []),
      ]);
    expect(disabled(items)).toEqual([
      "pin",
      "rename",
      "regenerate-title",
      "organize",
      "group",
      "move-workspace",
      "continue-elsewhere",
      "archive",
      "delete",
    ]);
  });

  it("exposes 'Show in workspace' directly at top level even when Organize has actions and marks visible workspaces checked", () => {
    const items = buildSidebarThreadMenuItems({
      ...baseState,
      grouped: false,
      canMoveWorkspace: true,
      confirmsDelete: false,
      workspaces: [
        { id: "personal", name: "Personal", visible: true },
        { id: "work", name: "Work", visible: false },
      ],
    });
    const organize = items.find((item) => item.id === "organize");
    expect(organize).toBeDefined();
    expect(organize?.children?.find((child) => child.id === "show-in-workspace")).toBeUndefined();
    const showInWorkspace = items.find((item) => item.id === "show-in-workspace");
    expect(showInWorkspace?.label).toBe("Show in workspace");
    expect(showInWorkspace?.children).toEqual([
      { id: "workspace:personal", label: "Personal", checked: true, disabled: true },
      { id: "workspace:work", label: "Work", checked: false },
    ]);
  });

  it("exposes 'Hide in view' submenu when multiple views exist and allows unchecking workspaces when visible in multiple", () => {
    const items = buildSidebarThreadMenuItems({
      ...baseState,
      confirmsDelete: false,
      hideInViews: [
        { id: "default", name: "Default", hidden: false },
        { id: "inbox", name: "Inbox", hidden: true },
      ],
      workspaces: [
        { id: "personal", name: "Personal", visible: true },
        { id: "work", name: "Work", visible: true },
      ],
    });
    expect(items.find((item) => item.id === "organize")).toBeUndefined();
    const hideInView = items.find((item) => item.id === "hide-in-view");
    expect(hideInView?.label).toBe("Hide in view");
    expect(hideInView?.children).toEqual([
      { id: "hide-in-view:default", label: "Default", checked: false },
      { id: "hide-in-view:inbox", label: "Inbox", checked: true },
    ]);
    const showInWorkspace = items.find((item) => item.id === "show-in-workspace");
    expect(showInWorkspace?.label).toBe("Show in workspace");
    expect(showInWorkspace?.children).toEqual([
      { id: "workspace:personal", label: "Personal", checked: true },
      { id: "workspace:work", label: "Work", checked: true },
    ]);
  });

  it("includes 'Show in workspace' in the header thread action menu when multiple workspaces exist", () => {
    const items = buildThreadActionMenuItems({
      ...baseState,
      workspaces: [
        { id: "personal", name: "Personal", visible: true },
        { id: "work", name: "Work", visible: false },
      ],
    });
    const showInWorkspace = items.find((item) => item.id === "show-in-workspace");
    expect(showInWorkspace?.label).toBe("Show in workspace");
    expect(showInWorkspace?.icon).toBe("folder-tree");
    expect(showInWorkspace?.children).toEqual([
      { id: "workspace:personal", label: "Personal", checked: true, disabled: true },
      { id: "workspace:work", label: "Work", checked: false },
    ]);
  });
});
