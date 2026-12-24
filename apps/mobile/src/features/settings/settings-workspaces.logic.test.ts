import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import {
  DEFAULT_WORKSPACE_PROFILE,
  EnvironmentId,
  IsoDateTime,
  type T3WorkspaceProfile,
} from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  collectDefaultWorkspaceIds,
  isWorkspaceProfileDeletable,
  resolveWorkspaceRenameSubmission,
  workspaceNameValidationMessage,
} from "./settings-workspaces.logic";

const SETTINGS_DIR = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const MOBILE_SRC_DIR = NodePath.resolve(SETTINGS_DIR, "../..");

const WORK_PROFILE: T3WorkspaceProfile = {
  id: "work",
  name: "Work",
  createdAt: IsoDateTime.make("2026-04-02T00:00:00.000Z"),
  threadViews: [],
  mailboxQueueDeferrals: [],
};

const PERSONAL_PROFILE: T3WorkspaceProfile = {
  id: "personal",
  name: "Personal",
  createdAt: IsoDateTime.make("2026-04-03T00:00:00.000Z"),
  threadViews: [],
  mailboxQueueDeferrals: [],
};

describe("settings-workspaces.logic", () => {
  it("validates workspace names for blank and case-insensitive duplicates", () => {
    const existing = [DEFAULT_WORKSPACE_PROFILE, WORK_PROFILE];

    expect(workspaceNameValidationMessage("   ", existing)).toBe("Workspace name is required.");
    expect(workspaceNameValidationMessage("work", existing)).toBe(
      "A workspace with that name already exists.",
    );
    expect(workspaceNameValidationMessage("  WORK ", existing, "work")).toBeNull();
    expect(workspaceNameValidationMessage("Personal", existing)).toBeNull();
  });

  it("resolves rename submissions as commit, noop, or error", () => {
    const existing = [DEFAULT_WORKSPACE_PROFILE, WORK_PROFILE];

    expect(
      resolveWorkspaceRenameSubmission({
        workspace: WORK_PROFILE,
        nextName: "   ",
        existingWorkspaces: existing,
      }),
    ).toEqual({ action: "error", message: "Workspace name is required." });

    expect(
      resolveWorkspaceRenameSubmission({
        workspace: WORK_PROFILE,
        nextName: "default",
        existingWorkspaces: existing,
      }),
    ).toEqual({ action: "error", message: "A workspace with that name already exists." });

    expect(
      resolveWorkspaceRenameSubmission({
        workspace: WORK_PROFILE,
        nextName: "  Work  ",
        existingWorkspaces: existing,
      }),
    ).toEqual({ action: "noop" });

    expect(
      resolveWorkspaceRenameSubmission({
        workspace: WORK_PROFILE,
        nextName: "  Engineering  ",
        existingWorkspaces: existing,
      }),
    ).toEqual({ action: "commit", name: "Engineering" });
  });

  it("protects the sole workspace and every connected environment's default workspace from deletion", () => {
    const defaultIdsSingle = collectDefaultWorkspaceIds("default", [
      { defaultWorkspaceId: "default" },
    ]);
    expect(
      isWorkspaceProfileDeletable({
        workspaceId: "default",
        workspaces: [DEFAULT_WORKSPACE_PROFILE],
        defaultWorkspaceIds: defaultIdsSingle,
      }),
    ).toBe(false);

    const envDefaults = [
      {
        environmentId: EnvironmentId.make("env-1"),
        defaultWorkspaceId: "default",
      },
      {
        environmentId: EnvironmentId.make("env-2"),
        defaultWorkspaceId: "work",
      },
    ];
    const protectedDefaults = collectDefaultWorkspaceIds("default", envDefaults);
    const allWorkspaces = [DEFAULT_WORKSPACE_PROFILE, WORK_PROFILE, PERSONAL_PROFILE];

    expect(
      isWorkspaceProfileDeletable({
        workspaceId: "default",
        workspaces: allWorkspaces,
        defaultWorkspaceIds: protectedDefaults,
      }),
    ).toBe(false);
    expect(
      isWorkspaceProfileDeletable({
        workspaceId: "work",
        workspaces: allWorkspaces,
        defaultWorkspaceIds: protectedDefaults,
      }),
    ).toBe(false);
    expect(
      isWorkspaceProfileDeletable({
        workspaceId: "personal",
        workspaces: allWorkspaces,
        defaultWorkspaceIds: protectedDefaults,
      }),
    ).toBe(true);
  });

  it("enforces modal-free mobile Workspaces UI, existing-threads prompt order, and surface wiring", () => {
    const screenSource = NodeFS.readFileSync(
      NodePath.join(SETTINGS_DIR, "SettingsWorkspacesRouteScreen.tsx"),
      "utf8",
    );
    const settingsRouteSource = NodeFS.readFileSync(
      NodePath.join(SETTINGS_DIR, "SettingsRouteScreen.tsx"),
      "utf8",
    );
    const generalRouteSource = NodeFS.readFileSync(
      NodePath.join(SETTINGS_DIR, "SettingsProjectGroupingRouteScreen.tsx"),
      "utf8",
    );
    const stackSource = NodeFS.readFileSync(NodePath.join(MOBILE_SRC_DIR, "Stack.tsx"), "utf8");
    const commandPaletteSource = NodeFS.readFileSync(
      NodePath.join(MOBILE_SRC_DIR, "features/keyboard/CommandPalette.tsx"),
      "utf8",
    );
    const threadListItemsSource = NodeFS.readFileSync(
      NodePath.join(MOBILE_SRC_DIR, "features/threads/thread-list-items.tsx"),
      "utf8",
    );
    const threadHeaderSource = NodeFS.readFileSync(
      NodePath.join(MOBILE_SRC_DIR, "features/threads/ThreadHeader.tsx"),
      "utf8",
    );
    const threadRouteSource = NodeFS.readFileSync(
      NodePath.join(MOBILE_SRC_DIR, "features/threads/ThreadRouteScreen.tsx"),
      "utf8",
    );

    const threadDetailSource = NodeFS.readFileSync(
      NodePath.join(MOBILE_SRC_DIR, "features/threads/ThreadDetailScreen.tsx"),
      "utf8",
    );

    // Strictly modal-free without nested SafeAreaProvider or Compose SheetHeader.
    expect(screenSource).not.toContain("<Modal");
    expect(screenSource).not.toContain("<SafeAreaProvider");
    expect(screenSource).not.toContain("SheetHeader");

    // Existing-threads prompt appears before workspace name input in the creation form.
    const promptIndex = screenSource.indexOf(
      "Should all existing threads be visible in this workspace?",
    );
    const nameInputIndex = screenSource.indexOf("accessibilityLabel={gt`Workspace name`}");
    expect(promptIndex).toBeGreaterThan(-1);
    expect(nameInputIndex).toBeGreaterThan(promptIndex);

    // Clear Create workspace action is always accessible in Settings -> Workspaces.
    expect(screenSource).toContain("label={gt`Create workspace`}");

    // Reachable from Settings list, Settings -> General, Stack route, and Command Palette.
    expect(settingsRouteSource).toContain('page("SettingsWorkspaces"');
    expect(generalRouteSource).toContain("<WorkspacesSettingsSection />");
    expect(stackSource).toContain("SettingsWorkspaces:");
    expect(commandPaletteSource).toContain('openSettings(navigation, "SettingsWorkspaces")');

    // Thread Show in workspace + Sent from row status + Archive everywhere + Other Workspaces gate.
    expect(threadListItemsSource).toContain("buildMobileShowInWorkspaceMenuAction");
    expect(threadListItemsSource).toContain('testID="mobile-thread-sent-from-indicator"');
    expect(threadListItemsSource).toContain("Archive everywhere");
    expect(threadListItemsSource).toContain("Other Workspaces");
    expect(threadHeaderSource).toContain("buildMobileShowInWorkspaceAppBarItem");
    // Sent from must NOT appear in the chat title bar / ThreadRouteHeader.
    expect(threadRouteSource).not.toContain("sentFromLabel");
    expect(threadDetailSource).toContain('testID="mobile-activate-in-workspace-button"');
    expect(threadDetailSource).toContain("Activate in workspace");
  });
});
