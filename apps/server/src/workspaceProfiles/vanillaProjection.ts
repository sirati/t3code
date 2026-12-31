import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  isListedThreadLineage,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import type { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import {
  isEverythingWorkspaceId,
  type T3WorkspaceProfile,
  type ThreadWorkspaceStateEntry,
} from "@t3tools/contracts/workspaceProfiles";
import * as DateTime from "effect/DateTime";

export interface VanillaThreadShellProjectionInput {
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly defaultConcreteWorkspaceId?: T3WorkspaceProfileId | undefined;
  readonly defaultWorkspaceProfile?: T3WorkspaceProfile | undefined;
  readonly targetWorkspaceId?: T3WorkspaceProfileId | undefined;
  readonly targetWorkspaceProfile?: T3WorkspaceProfile | undefined;
  readonly environmentId?: EnvironmentId | undefined;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  /** Set for subthreads when the owning top-level thread is archived globally. */
  readonly ownerArchivedAt?: DateTime.Utc | string | null | undefined;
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
  const defaultConcreteWorkspaceId = input.defaultConcreteWorkspaceId ?? input.defaultWorkspaceId;
  const profile = input.targetWorkspaceProfile ?? input.defaultWorkspaceProfile;
  const scopedKey =
    input.environmentId !== undefined ? `${input.environmentId}:${shell.id}` : undefined;
  const states = input.statesForThread.filter(
    (entry) => !isEverythingWorkspaceId(entry.workspaceId),
  );

  // Subthreads inherit workspace visibility from their owning top-level thread without ever
  // inheriting its settled/archived/pinned/group state.
  if (
    shell.delegatedFrom != null ||
    (shell.lineage !== undefined && !isListedThreadLineage(shell.lineage))
  ) {
    const ownerGloballyArchived = (input.ownerArchivedAt ?? null) !== null;
    let ownerVisibleInTarget: boolean;
    if (ownerGloballyArchived) {
      ownerVisibleInTarget = false;
    } else if (isEverythingWorkspaceId(targetWorkspaceId)) {
      ownerVisibleInTarget =
        states.length === 0 || states.some((entry) => entry.archivedAt === null);
    } else if (states.length === 0) {
      ownerVisibleInTarget = targetWorkspaceId === defaultConcreteWorkspaceId;
    } else {
      const targetState = states.find((entry) => entry.workspaceId === targetWorkspaceId);
      ownerVisibleInTarget = targetState !== undefined && targetState.archivedAt === null;
    }
    if (ownerVisibleInTarget) {
      return shell;
    }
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

  if (isEverythingWorkspaceId(targetWorkspaceId)) {
    const activeStates = states.filter((entry) => entry.archivedAt === null);
    const allArchived = states.length > 0 && activeStates.length === 0;
    const archivedAt =
      shell.archivedAt !== null
        ? shell.archivedAt
        : allArchived
          ? parseIsoOrFallback(
              states.reduce<string | null>(
                (latest, entry) =>
                  entry.archivedAt !== null && (latest === null || entry.archivedAt > latest)
                    ? entry.archivedAt
                    : latest,
                null,
              ),
              shell.updatedAt,
            )
          : null;
    const isSettled =
      shell.settledOverride === "settled" ||
      (activeStates.length > 0 && activeStates.every((entry) => entry.settledAt !== null));
    const latestSettledIso = isSettled
      ? activeStates.reduce<string | null>(
          (latest, entry) =>
            entry.settledAt !== null && (latest === null || entry.settledAt > latest)
              ? entry.settledAt
              : latest,
          null,
        )
      : null;
    let pinnedAt: DateTime.Utc | null =
      isSettled || archivedAt !== null ? null : (shell.pinnedAt ?? null);
    if (
      !isSettled &&
      archivedAt === null &&
      profile?.defaultViewPinnedThreadKeys !== undefined &&
      scopedKey !== undefined
    ) {
      pinnedAt = profile.defaultViewPinnedThreadKeys.includes(scopedKey)
        ? (pinnedAt ?? shell.updatedAt)
        : null;
    }
    let group = shell.group ?? null;
    if (profile?.defaultViewGroups !== undefined && scopedKey !== undefined) {
      group = profile.defaultViewGroups[scopedKey] ?? null;
    }
    return {
      ...shell,
      settledOverride: isSettled ? "settled" : null,
      settledAt: isSettled
        ? parseIsoOrFallback(latestSettledIso, shell.settledAt ?? shell.updatedAt)
        : null,
      archivedAt,
      pinnedAt,
      pinOrderKey: pinnedAt !== null ? (shell.pinOrderKey ?? null) : null,
      group,
    };
  }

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
    const clearedPin = shell.settledOverride === "settled" || shell.archivedAt !== null;
    const isPinned =
      !clearedPin &&
      (pinnedOverride !== undefined
        ? pinnedOverride.includes(scopedKey)
        : shell.pinnedAt !== null && shell.pinnedAt !== undefined);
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

  const archivedAt =
    shell.archivedAt !== null
      ? shell.archivedAt
      : targetState.archivedAt !== null
        ? parseIsoOrFallback(targetState.archivedAt, shell.updatedAt)
        : null;
  const isSettled = targetState.settledAt !== null || shell.settledOverride === "settled";
  const settledAt = isSettled
    ? parseIsoOrFallback(targetState.settledAt, shell.settledAt ?? shell.updatedAt)
    : null;

  let pinnedAt: DateTime.Utc | null =
    isSettled || archivedAt !== null
      ? null
      : targetState.pinnedAt !== null
        ? parseIsoOrFallback(targetState.pinnedAt, shell.updatedAt)
        : null;
  if (
    !isSettled &&
    archivedAt === null &&
    profile?.defaultViewPinnedThreadKeys !== undefined &&
    scopedKey !== undefined
  ) {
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
