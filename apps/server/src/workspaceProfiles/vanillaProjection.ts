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
  readonly targetWorkspaceId?: T3WorkspaceProfileId | undefined;
  readonly targetWorkspaceProfile?: T3WorkspaceProfile | undefined;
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
 * Projects a thread shell for a vanilla client using the session's target workspace (or `defaultWorkspaceId`).
 * Other workspaces' threads are projected as archived (not settled) so they stay out of the active inbox while remaining searchable.
 */
export function projectThreadShellForVanillaWorkspace(
  shell: OrchestrationV2ThreadShell,
  input: VanillaThreadShellProjectionInput,
): OrchestrationV2ThreadShell {
  const targetWorkspaceId = input.targetWorkspaceId ?? input.defaultWorkspaceId;
  const profile = input.targetWorkspaceProfile ?? input.defaultWorkspaceProfile;
  const scopedKey =
    input.environmentId !== undefined ? `${input.environmentId}:${shell.id}` : undefined;
  const states = input.statesForThread;

  if (states.length === 0) {
    if (targetWorkspaceId !== input.defaultWorkspaceId) {
      return {
        ...shell,
        archivedAt: shell.archivedAt ?? shell.createdAt ?? shell.updatedAt,
        pinnedAt: null,
        pinOrderKey: null,
        group: null,
        snoozedUntil: null,
        snoozedAt: null,
      };
    }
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

  const targetState = states.find((entry) => entry.workspaceId === targetWorkspaceId);
  if (!targetState) {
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

  const isSettled = targetState.settledAt !== null;
  const settledAt = isSettled ? parseIsoOrFallback(targetState.settledAt, shell.updatedAt) : null;
  const archivedAt =
    targetState.archivedAt !== null
      ? parseIsoOrFallback(targetState.archivedAt, shell.updatedAt)
      : null;

  let pinnedAt: DateTime.Utc | null =
    targetState.pinnedAt !== null
      ? parseIsoOrFallback(targetState.pinnedAt, shell.updatedAt)
      : null;
  if (profile?.defaultViewPinnedThreadKeys !== undefined && scopedKey !== undefined) {
    pinnedAt = profile.defaultViewPinnedThreadKeys.includes(scopedKey)
      ? (pinnedAt ?? shell.pinnedAt ?? shell.updatedAt)
      : null;
  }

  let group = targetState.group;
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
