import type { MenuAction } from "@react-native-menu/menu";
import type { ThreadWorkspaceVisibilityEntry } from "@t3tools/client-runtime/state/workspace-profiles";
import type { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import { mSource, msg } from "gt-react-native";

import type { AppBarMenuItem } from "../../components/ui/AppBar.types";
import type { MessageResolver } from "../../i18n/messages";

export const THREAD_WORKSPACE_MENU_PREFIX = "workspace:";

export function parseShowInWorkspaceMenuEvent(event: string): T3WorkspaceProfileId | null {
  if (!event.startsWith(THREAD_WORKSPACE_MENU_PREFIX)) return null;
  const id = event.slice(THREAD_WORKSPACE_MENU_PREFIX.length);
  return id.length > 0 ? id : null;
}

export function buildMobileShowInWorkspaceMenuAction(
  entries: ReadonlyArray<ThreadWorkspaceVisibilityEntry> | undefined,
  resolve: MessageResolver = mSource,
  disabled = false,
): MenuAction | null {
  if (!entries || entries.length <= 1) return null;
  return {
    id: "show-in-workspace",
    title: resolve(msg("Show in workspace")),
    image: "square.grid.2x2",
    ...(disabled ? { attributes: { disabled: true } } : {}),
    subactions: entries.map((entry) => ({
      id: `${THREAD_WORKSPACE_MENU_PREFIX}${entry.id}`,
      title: entry.name,
      state: entry.visible ? "on" : "off",
      ...(disabled || entry.disabled ? { attributes: { disabled: true } } : {}),
    })),
  };
}

export function buildMobileShowInWorkspaceAppBarItem(
  entries: ReadonlyArray<ThreadWorkspaceVisibilityEntry> | undefined,
  onToggle: (entry: ThreadWorkspaceVisibilityEntry) => void,
  resolve: MessageResolver = mSource,
): AppBarMenuItem | null {
  if (!entries || entries.length <= 1) return null;
  return {
    id: "show-in-workspace",
    title: resolve(msg("Show in workspace")),
    icon: "square.grid.2x2",
    items: entries.map((entry) => ({
      id: `${THREAD_WORKSPACE_MENU_PREFIX}${entry.id}`,
      title: entry.name,
      selected: entry.visible,
      disabled: entry.disabled,
      onPress: () => onToggle(entry),
    })),
  };
}

export function workspaceVisibilityEntriesEqual(
  left: ReadonlyArray<ThreadWorkspaceVisibilityEntry> | undefined,
  right: ReadonlyArray<ThreadWorkspaceVisibilityEntry> | undefined,
): boolean {
  if (left === right) return true;
  if (!left || !right || left.length !== right.length) return false;
  for (let i = 0; i < left.length; i += 1) {
    const a = left[i]!;
    const b = right[i]!;
    if (
      a.id !== b.id ||
      a.name !== b.name ||
      a.visible !== b.visible ||
      a.disabled !== b.disabled
    ) {
      return false;
    }
  }
  return true;
}
