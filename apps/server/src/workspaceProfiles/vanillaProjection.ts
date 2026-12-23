import type {
  EnvironmentId,
  OrchestrationV2ThreadShell,
  T3WorkspaceProfile,
  T3WorkspaceProfileId,
  ThreadWorkspaceStateEntry,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

export interface VanillaThreadShellProjectionInput {
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceProfile?: T3WorkspaceProfile | undefined;
  readonly environmentId?: EnvironmentId | undefined;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
}

function parseIsoOrFallback(iso: string | null | undefined, fallback: DateTime.Utc): DateTime.Utc {
  if (!iso) return fallback;
  try {
    return DateTime.makeUnsafe(iso);
  } catch {
    return fallback;
  }
}

/**
 * Projects a thread shell for a vanilla client using `defaultWorkspaceId`.
 * Other workspaces' threads are projected as archived (not settled) so they stay out of the active inbox while remaining searchable.
 */
export function projectThreadShellForVanillaWorkspace(
  shell: OrchestrationV2ThreadShell,
  input: VanillaThreadShellProjectionInput,
): OrchestrationV2ThreadShell {
  const scopedKey =
    input.environmentId !== undefined ? `${input.environmentId}:${shell.id}` : undefined;
  const states = input.statesForThread;

  if (states.length === 0) {
    const profile = input.defaultWorkspaceProfile;
    if (!profile || scopedKey === undefined) return shell;
    const pinnedOverride = profile.defaultViewPinnedThreadKeys;
    const groupOverride = profile.defaultViewGroups;
    if (pinnedOverride === undefined && groupOverride === undefined) return shell;
    const isPinned =
      pinnedOverride !== undefined
        ? pinnedOverride.includes(scopedKey)
        : shell.pinnedAt !== null && shell.pinnedAt !== undefined;
    const nextGroup =
      groupOverride !== undefined ? (groupOverride[scopedKey] ?? null) : (shell.group ?? null);
    return {
      ...shell,
      pinnedAt: isPinned ? (shell.pinnedAt ?? shell.updatedAt) : null,
      pinOrderKey: isPinned ? (shell.pinOrderKey ?? null) : null,
      group: nextGroup,
    };
  }

  const defaultState = states.find((entry) => entry.workspaceId === input.defaultWorkspaceId);
  if (!defaultState) {
    const earliestSeenAt = states.reduce<string>(
      (earliest, entry) => (entry.seenAt < earliest ? entry.seenAt : earliest),
      states[0]!.seenAt,
    );
    const archivedAt = shell.archivedAt ?? parseIsoOrFallback(earliestSeenAt, shell.updatedAt);
    return {
      ...shell,
      archivedAt,
      pinnedAt: null,
      pinOrderKey: null,
      group: null,
      snoozedUntil: null,
      snoozedAt: null,
    };
  }

  const profile = input.defaultWorkspaceProfile;
  const isSettled = defaultState.settledAt !== null;
  const settledAt = isSettled ? parseIsoOrFallback(defaultState.settledAt, shell.updatedAt) : null;
  const archivedAt =
    defaultState.archivedAt !== null
      ? parseIsoOrFallback(defaultState.archivedAt, shell.updatedAt)
      : null;

  let pinnedAt: DateTime.Utc | null =
    defaultState.pinnedAt !== null
      ? parseIsoOrFallback(defaultState.pinnedAt, shell.updatedAt)
      : null;
  if (profile?.defaultViewPinnedThreadKeys !== undefined && scopedKey !== undefined) {
    pinnedAt = profile.defaultViewPinnedThreadKeys.includes(scopedKey)
      ? (pinnedAt ?? shell.pinnedAt ?? shell.updatedAt)
      : null;
  }

  let group = defaultState.group;
  if (profile?.defaultViewGroups !== undefined && scopedKey !== undefined) {
    group = profile.defaultViewGroups[scopedKey] ?? null;
  }

  return {
    ...shell,
    settledOverride: isSettled ? "settled" : null,
    settledAt,
    archivedAt,
    pinnedAt,
    pinOrderKey: pinnedAt !== null ? (shell.pinOrderKey ?? null) : null,
    group,
  };
}
