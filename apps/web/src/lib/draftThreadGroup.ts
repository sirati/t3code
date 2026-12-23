import type { EnvironmentId, ThreadGroup } from "@t3tools/contracts";
import {
  isViewGroupingEnabled,
  projectThreadsForViewGroups,
  usesDefaultViewGroups,
} from "@t3tools/client-runtime/state/thread-list";

import { readEnvironmentThreadGroupsEnabled, readThreadShells } from "../state/entities";
import { readActiveThreadView } from "../state/threadViews";

/**
 * The group a group draft's first send starts its thread in, under the group's current name.
 * Undefined when the draft has no group, when the active view manages groups view-locally
 * (separate/inherit) or disables groups, or when the machine it sends to has Thread groups off.
 */
export function draftSendGroup(
  group: ThreadGroup | undefined,
  environmentId: EnvironmentId,
): ThreadGroup | undefined {
  if (!group) return undefined;
  const activeView = readActiveThreadView();
  if (!usesDefaultViewGroups(activeView)) return undefined;
  if (!readEnvironmentThreadGroupsEnabled(environmentId)) return undefined;
  const copies = readThreadShells().flatMap((thread) =>
    thread.group?.id === group.id ? [thread.group] : [],
  );
  return copies.find((copy) => copy.icon) ?? copies[0] ?? group;
}

/**
 * When the active view stores groups view-locally (`separate` / `inherit`), returns the view-local
 * group to assign after a group draft starts its thread without mutating Default view groups.
 */
export function draftViewLocalGroup(
  group: ThreadGroup | undefined,
): { readonly viewId: string; readonly group: ThreadGroup } | null {
  if (!group) return null;
  const activeView = readActiveThreadView();
  if (!isViewGroupingEnabled(activeView) || usesDefaultViewGroups(activeView)) return null;
  const copies = projectThreadsForViewGroups(readThreadShells(), activeView).flatMap((thread) =>
    thread.group?.id === group.id ? [thread.group] : [],
  );
  return {
    viewId: activeView.id,
    group: copies.find((copy) => copy.icon) ?? copies[0] ?? group,
  };
}
