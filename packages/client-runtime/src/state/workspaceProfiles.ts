import {
  DEFAULT_WORKSPACE_PROFILE,
  DEFAULT_WORKSPACE_PROFILE_ID,
  DEFAULT_WORKSPACE_PROFILE_NAME,
  IsoDateTime,
  WS_METHODS,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  normalizeWorkspaceProfiles,
  resolveWorkspaceProfile,
  sanitizeWorkspaceProfileName,
  type EnvironmentId,
  type MailboxQueueDeferral,
  type ServerSettings,
  type ServerSettingsPatch,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
  type ThreadGroup,
  type ThreadId,
  type ThreadView,
  type ThreadWorkspaceStateEntry,
  type WorkspaceThreadStateStreamEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Stream from "effect/Stream";
import { AsyncResult, Atom } from "effect/reactivity";
import { mSource, msg, type M } from "gt-i18n";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import { scopedThreadKey, scopeThreadRef } from "../environment/scoped.ts";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcSubscriptionAtomFamily,
} from "./runtime.ts";

export const STALE_SETTLED_THRESHOLD_MS = 7 * 24 * 60 * 60 * 1000;

export type ActiveWorkspaceIdResolver = (
  environmentId: EnvironmentId,
) => T3WorkspaceProfileId | undefined;

let activeWorkspaceIdResolver: ActiveWorkspaceIdResolver | null = null;

export function registerActiveWorkspaceIdResolver(resolver: ActiveWorkspaceIdResolver): () => void {
  activeWorkspaceIdResolver = resolver;
  return () => {
    if (activeWorkspaceIdResolver === resolver) {
      activeWorkspaceIdResolver = null;
    }
  };
}

export function resolveCommandWorkspaceProfileId(
  environmentId: EnvironmentId,
  explicitWorkspaceId?: T3WorkspaceProfileId,
): T3WorkspaceProfileId | undefined {
  return explicitWorkspaceId ?? activeWorkspaceIdResolver?.(environmentId);
}

export function resolveActiveWorkspaceForEnvironment(
  settings: Pick<ServerSettings, "workspaces" | "defaultWorkspaceId"> | null | undefined,
  activeWorkspaceIdByEnvironment: Readonly<Record<string, T3WorkspaceProfileId>> | undefined,
  environmentId: EnvironmentId | string | null | undefined,
  activeWorkspaceId?: T3WorkspaceProfileId | null,
  sessionWorkspaceProfileId?: T3WorkspaceProfileId | null,
): T3WorkspaceProfile {
  const workspaces = settings?.workspaces ?? [DEFAULT_WORKSPACE_PROFILE];
  const defaultWorkspaceId = settings?.defaultWorkspaceId ?? DEFAULT_WORKSPACE_PROFILE_ID;
  const preferred =
    activeWorkspaceId ??
    (environmentId ? activeWorkspaceIdByEnvironment?.[environmentId] : undefined) ??
    sessionWorkspaceProfileId;
  return resolveWorkspaceProfile(workspaces, preferred, defaultWorkspaceId);
}

/**
 * Returns a strictly increasing ISO timestamp for synced workspace/view updates.
 * Mirrors `sidebarRowLayoutEditedAt` so rapid edits never collide in string comparison.
 */
export function nextWorkspacesUpdatedAt(
  currentUpdatedAt: string | null | undefined,
  nowIso: string,
): IsoDateTime {
  const current = currentUpdatedAt ?? "";
  if (current === "" || nowIso > current) {
    return IsoDateTime.make(nowIso);
  }
  const parsed = Date.parse(current);
  if (Number.isFinite(parsed)) {
    return IsoDateTime.make(DateTime.formatIso(DateTime.makeUnsafe(parsed + 1)));
  }
  return IsoDateTime.make(nowIso);
}

export interface WorkspaceSyncSettingsSnapshot {
  readonly workspaces?: ReadonlyArray<T3WorkspaceProfile> | undefined;
  readonly defaultWorkspaceId?: T3WorkspaceProfileId | undefined;
  readonly workspacesUpdatedAt?: string | undefined;
  readonly threadViews?: ReadonlyArray<ThreadView> | undefined;
  readonly threadViewsUpdatedAt?: string | null | undefined;
  readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral> | undefined;
  readonly mailboxQueueDeferralsUpdatedAt?: string | null | undefined;
}

export function isMultiWorkspaceSnapshot(settings: WorkspaceSyncSettingsSnapshot): boolean {
  const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
  if (normalized.workspaces.length > 1) return true;
  const sole = normalized.workspaces[0];
  if (!sole) return false;
  return (
    sole.id !== DEFAULT_WORKSPACE_PROFILE_ID ||
    sole.name !== DEFAULT_WORKSPACE_PROFILE_NAME ||
    normalized.defaultWorkspaceId !== DEFAULT_WORKSPACE_PROFILE_ID
  );
}

export interface WorkspaceSyncSource {
  readonly environmentId?: EnvironmentId | null | undefined;
  readonly settings: WorkspaceSyncSettingsSnapshot;
}

function hydrateNormalizedWorkspaces(settings: WorkspaceSyncSettingsSnapshot): {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
} {
  const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
  const topLevelViews = normalizeThreadViews(settings.threadViews ?? []);
  const topLevelDeferrals = normalizeMailboxQueueDeferrals(settings.mailboxQueueDeferrals ?? []);
  const wsUpdatedAt = settings.workspacesUpdatedAt ?? "";
  const viewsNewerThanWorkspaces =
    normalized.workspaces.length === 1 &&
    typeof settings.threadViewsUpdatedAt === "string" &&
    settings.threadViewsUpdatedAt > wsUpdatedAt;
  const deferralsNewerThanWorkspaces =
    normalized.workspaces.length === 1 &&
    typeof settings.mailboxQueueDeferralsUpdatedAt === "string" &&
    settings.mailboxQueueDeferralsUpdatedAt > wsUpdatedAt;
  if (
    topLevelViews.length === 0 &&
    topLevelDeferrals.length === 0 &&
    !viewsNewerThanWorkspaces &&
    !deferralsNewerThanWorkspaces
  ) {
    return normalized;
  }
  const hydrated = normalized.workspaces.map((workspace) => {
    if (workspace.id !== normalized.defaultWorkspaceId) return workspace;
    const nextViews = viewsNewerThanWorkspaces
      ? topLevelViews
      : workspace.threadViews.length > 0
        ? workspace.threadViews
        : topLevelViews;
    const nextDeferrals = deferralsNewerThanWorkspaces
      ? topLevelDeferrals
      : workspace.mailboxQueueDeferrals.length > 0
        ? workspace.mailboxQueueDeferrals
        : topLevelDeferrals;
    if (nextViews === workspace.threadViews && nextDeferrals === workspace.mailboxQueueDeferrals) {
      return workspace;
    }
    return {
      ...workspace,
      threadViews: nextViews,
      mailboxQueueDeferrals: nextDeferrals,
    };
  });
  return {
    workspaces: hydrated,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
  };
}

export function hasCustomWorkspaceState(settings: WorkspaceSyncSettingsSnapshot): boolean {
  const { workspaces } = hydrateNormalizedWorkspaces(settings);
  if (workspaces.length > 1) return true;
  const sole = workspaces[0];
  if (!sole) return false;
  return (
    sole.id !== DEFAULT_WORKSPACE_PROFILE_ID ||
    sole.name !== DEFAULT_WORKSPACE_PROFILE_NAME ||
    sole.threadViews.length > 0 ||
    sole.mailboxQueueDeferrals.length > 0 ||
    (sole.defaultViewPinnedThreadKeys?.length ?? 0) > 0 ||
    Object.keys(sole.defaultViewGroups ?? {}).length > 0
  );
}

function canonicalWorkspaceEntriesForSignature(
  workspaces: ReadonlyArray<T3WorkspaceProfile>,
): ReadonlyArray<Record<string, unknown>> {
  return normalizeWorkspaceProfiles(workspaces).workspaces.map((ws) => ({
    id: ws.id,
    name: ws.name,
    createdAt: ws.createdAt,
    ...(ws.updatedAt !== undefined ? { updatedAt: ws.updatedAt } : {}),
    threadViews: ws.threadViews,
    mailboxQueueDeferrals: ws.mailboxQueueDeferrals,
    ...(ws.defaultViewPinnedThreadKeys !== undefined
      ? { defaultViewPinnedThreadKeys: ws.defaultViewPinnedThreadKeys }
      : {}),
    ...(ws.defaultViewGroups !== undefined
      ? {
          defaultViewGroups: Object.fromEntries(
            Object.entries(ws.defaultViewGroups).sort(([a], [b]) => a.localeCompare(b)),
          ),
        }
      : {}),
  }));
}

export function canonicalWorkspaceProfilesSignature(
  workspaces: ReadonlyArray<T3WorkspaceProfile>,
): string {
  return JSON.stringify(canonicalWorkspaceEntriesForSignature(workspaces));
}

export interface ConvergedWorkspacesState {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly workspacesUpdatedAt: string;
  readonly sourceEnvironmentId: EnvironmentId | null;
  readonly hasCustomState: boolean;
}

/**
 * Resolves the authoritative workspace list and per-workspace views/pins/groups/deferrals
 * across all connected environments (and optional local offline cache) using `workspacesUpdatedAt`.
 */
export function resolveConvergedWorkspacesState(
  sources: ReadonlyArray<WorkspaceSyncSource>,
): ConvergedWorkspacesState {
  let best: {
    readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
    readonly updatedAt: string;
    readonly sourceEnvironmentId: EnvironmentId | null;
    readonly custom: boolean;
    readonly viewCount: number;
    readonly tieKey: string;
  } | null = null;

  for (const source of sources) {
    const { workspaces } = hydrateNormalizedWorkspaces(source.settings);
    const maxWorkspaceUpdatedAt = workspaces.reduce<string>(
      (max, ws) => (ws.updatedAt && ws.updatedAt > max ? ws.updatedAt : max),
      "",
    );
    const candidateTimestamps = [
      source.settings.workspacesUpdatedAt ?? "",
      maxWorkspaceUpdatedAt,
      source.settings.threadViewsUpdatedAt ?? "",
      source.settings.mailboxQueueDeferralsUpdatedAt ?? "",
    ];
    const updatedAt = candidateTimestamps.reduce((max, ts) => (ts > max ? ts : max), "");
    const custom = hasCustomWorkspaceState(source.settings);
    const viewCount = workspaces.reduce(
      (sum, ws) => sum + ws.threadViews.length + ws.mailboxQueueDeferrals.length,
      0,
    );
    const envId = source.environmentId ?? null;
    const candidate = {
      workspaces,
      updatedAt,
      sourceEnvironmentId: envId,
      custom,
      viewCount,
      tieKey: envId ?? "~local",
    };

    if (best === null) {
      best = candidate;
      continue;
    }
    const timestampDiff =
      candidate.updatedAt === best.updatedAt ? 0 : candidate.updatedAt > best.updatedAt ? 1 : -1;
    if (timestampDiff !== 0) {
      if (timestampDiff > 0) best = candidate;
      continue;
    }
    if (candidate.custom !== best.custom) {
      if (candidate.custom) best = candidate;
      continue;
    }
    if (candidate.workspaces.length !== best.workspaces.length) {
      if (candidate.workspaces.length > best.workspaces.length) best = candidate;
      continue;
    }
    if (candidate.viewCount !== best.viewCount) {
      if (candidate.viewCount > best.viewCount) best = candidate;
      continue;
    }
    if (candidate.tieKey.localeCompare(best.tieKey) < 0) {
      best = candidate;
    }
  }

  if (best === null) {
    return {
      workspaces: [DEFAULT_WORKSPACE_PROFILE],
      workspacesUpdatedAt: "",
      sourceEnvironmentId: null,
      hasCustomState: false,
    };
  }
  return {
    workspaces: best.workspaces,
    workspacesUpdatedAt: best.updatedAt,
    sourceEnvironmentId: best.sourceEnvironmentId,
    hasCustomState: best.custom,
  };
}

/**
 * Builds the `ServerSettingsPatch` to replicate `nextWorkspaces` onto a specific environment,
 * preserving that environment's own `defaultWorkspaceId` (when still present) and syncing its
 * top-level vanilla `threadViews` / `mailboxQueueDeferrals` from that default workspace.
 */
export function buildWorkspaceSettingsPatchForEnvironment(
  envSettings: WorkspaceSyncSettingsSnapshot | null | undefined,
  nextWorkspaces: ReadonlyArray<T3WorkspaceProfile>,
  nextUpdatedAt: string,
): ServerSettingsPatch {
  const normalized = normalizeWorkspaceProfiles(nextWorkspaces, envSettings?.defaultWorkspaceId);
  const defaultWorkspace =
    normalized.workspaces.find((ws) => ws.id === normalized.defaultWorkspaceId) ??
    normalized.workspaces[0]!;
  return {
    workspaces: normalized.workspaces,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    workspacesUpdatedAt: nextUpdatedAt,
    threadViews: defaultWorkspace.threadViews,
    ...(nextUpdatedAt ? { threadViewsUpdatedAt: nextUpdatedAt } : {}),
    mailboxQueueDeferrals: defaultWorkspace.mailboxQueueDeferrals,
    ...(nextUpdatedAt ? { mailboxQueueDeferralsUpdatedAt: nextUpdatedAt } : {}),
  };
}

export interface WorkspaceSyncEnvironmentTarget {
  readonly environmentId: EnvironmentId;
  readonly writable: boolean;
  readonly settings: WorkspaceSyncSettingsSnapshot;
}

export interface PlannedWorkspaceSyncWrite {
  readonly environmentId: EnvironmentId;
  readonly syncKey: string;
  readonly updatedAt: string;
  readonly patch: ServerSettingsPatch;
}

/**
 * Computes which connected writable environments lag behind the converged workspace state
 * and returns the exact `ServerSettingsPatch` writes needed to bring them in sync.
 */
export function planWorkspaceSyncWrites(input: {
  readonly environments: ReadonlyArray<WorkspaceSyncEnvironmentTarget>;
  readonly localFallback?: WorkspaceSyncSettingsSnapshot | null | undefined;
  readonly nowIso: string;
}): {
  readonly converged: ConvergedWorkspacesState;
  readonly writes: ReadonlyArray<PlannedWorkspaceSyncWrite>;
} {
  const sources: WorkspaceSyncSource[] = input.environments.map((env) => ({
    environmentId: env.environmentId,
    settings: env.settings,
  }));
  if (input.localFallback) {
    sources.push({ environmentId: null, settings: input.localFallback });
  }
  const converged = resolveConvergedWorkspacesState(sources);
  if (converged.workspacesUpdatedAt === "" && !converged.hasCustomState) {
    return { converged, writes: [] };
  }

  const targetUpdatedAt = converged.workspacesUpdatedAt || input.nowIso;
  const targetSignature = canonicalWorkspaceProfilesSignature(converged.workspaces);
  const syncKey = `${targetUpdatedAt}::${targetSignature}`;
  const writes: PlannedWorkspaceSyncWrite[] = [];

  for (const env of input.environments) {
    if (!env.writable) continue;
    const { workspaces: envWorkspaces } = hydrateNormalizedWorkspaces(env.settings);
    const envSignature = canonicalWorkspaceProfilesSignature(envWorkspaces);
    const envUpdatedAt = env.settings.workspacesUpdatedAt ?? "";
    const needsSync = envSignature !== targetSignature || envUpdatedAt < targetUpdatedAt;
    if (!needsSync) continue;
    writes.push({
      environmentId: env.environmentId,
      syncKey,
      updatedAt: targetUpdatedAt,
      patch: buildWorkspaceSettingsPatchForEnvironment(
        env.settings,
        converged.workspaces,
        targetUpdatedAt,
      ),
    });
  }

  return {
    converged: {
      ...converged,
      workspacesUpdatedAt: targetUpdatedAt,
    },
    writes,
  };
}

/**
 * Loop-safe cross-environment convergence controller shared between Web/Desktop and Mobile.
 * Tracks in-flight and completed sync keys per environment so config pushes never ping-pong.
 */
export function createWorkspaceProfilesConvergenceController(input: {
  readonly readEnvironments: () => ReadonlyArray<WorkspaceSyncEnvironmentTarget>;
  readonly readLocalFallback?: () => WorkspaceSyncSettingsSnapshot | null | undefined;
  readonly applyWrite: (write: PlannedWorkspaceSyncWrite) => Promise<boolean>;
  readonly onAdopted?: (converged: ConvergedWorkspacesState) => void;
  readonly nowIso?: () => string;
}) {
  const inFlightKeyByEnv = new Map<EnvironmentId, string>();
  const lastCompletedKeyByEnv = new Map<EnvironmentId, string>();
  let lastAdoptedKey = "";
  let disposed = false;

  const sync = (): void => {
    if (disposed) return;
    const environments = input.readEnvironments();
    if (environments.length === 0) return;
    const nowIso = input.nowIso?.() ?? DateTime.formatIso(DateTime.nowUnsafe());
    const { converged, writes } = planWorkspaceSyncWrites({
      environments,
      localFallback: input.readLocalFallback?.(),
      nowIso,
    });
    if (converged.workspacesUpdatedAt !== "" || converged.hasCustomState) {
      const adoptedKey = `${converged.workspacesUpdatedAt}::${canonicalWorkspaceProfilesSignature(converged.workspaces)}`;
      if (adoptedKey !== lastAdoptedKey) {
        lastAdoptedKey = adoptedKey;
        input.onAdopted?.(converged);
      }
    }
    for (const write of writes) {
      if (
        inFlightKeyByEnv.get(write.environmentId) === write.syncKey ||
        lastCompletedKeyByEnv.get(write.environmentId) === write.syncKey
      ) {
        continue;
      }
      inFlightKeyByEnv.set(write.environmentId, write.syncKey);
      void input
        .applyWrite(write)
        .then((succeeded) => {
          if (inFlightKeyByEnv.get(write.environmentId) === write.syncKey) {
            inFlightKeyByEnv.delete(write.environmentId);
          }
          if (succeeded) {
            lastCompletedKeyByEnv.set(write.environmentId, write.syncKey);
          }
        })
        .catch(() => {
          if (inFlightKeyByEnv.get(write.environmentId) === write.syncKey) {
            inFlightKeyByEnv.delete(write.environmentId);
          }
        });
    }
  };

  return {
    sync,
    dispose: () => {
      disposed = true;
      inFlightKeyByEnv.clear();
      lastCompletedKeyByEnv.clear();
    },
  };
}

export function isThreadSeenByWorkspace(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
}): boolean {
  if (input.statesForThread.length === 0) {
    return input.workspaceId === input.defaultWorkspaceId;
  }
  return input.statesForThread.some((entry) => entry.workspaceId === input.workspaceId);
}

export function isThreadVisibleInWorkspace(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly archivedAt?: string | null | undefined;
}): boolean {
  if (input.statesForThread.length === 0) {
    return input.workspaceId === input.defaultWorkspaceId && (input.archivedAt ?? null) === null;
  }
  const own = input.statesForThread.find((entry) => entry.workspaceId === input.workspaceId);
  return own !== undefined && own.archivedAt === null;
}

export function resolveThreadVisibleWorkspaceIds(input: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly archivedAt?: string | null | undefined;
}): ReadonlySet<T3WorkspaceProfileId> {
  const visible = new Set<T3WorkspaceProfileId>();
  const activeIds = new Set(input.workspaces.map((ws) => ws.id));
  if (input.statesForThread.length === 0) {
    if ((input.archivedAt ?? null) === null && activeIds.has(input.defaultWorkspaceId)) {
      visible.add(input.defaultWorkspaceId);
    }
    return visible;
  }
  for (const entry of input.statesForThread) {
    if (activeIds.has(entry.workspaceId) && entry.archivedAt === null) {
      visible.add(entry.workspaceId);
    }
  }
  return visible;
}

export function resolveThreadOwnerWorkspaceIds(input: {
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
}): ReadonlyArray<T3WorkspaceProfileId> {
  if (input.statesForThread.length === 0) {
    return [input.defaultWorkspaceId];
  }
  const seen = new Set<T3WorkspaceProfileId>();
  const owners: T3WorkspaceProfileId[] = [];
  for (const entry of input.statesForThread) {
    if (seen.has(entry.workspaceId)) continue;
    seen.add(entry.workspaceId);
    owners.push(entry.workspaceId);
  }
  return owners;
}

/**
 * Resolves the originating/latest sender workspace for a thread (`lastSentAt` descending,
 * falling back to earliest `seenAt`, falling back to `defaultWorkspaceId` for legacy threads).
 */
export function resolveThreadOriginWorkspace(input: {
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
}): { readonly id: T3WorkspaceProfileId; readonly name: string } | null {
  const workspaceById = new Map(input.workspaces.map((ws) => [ws.id, ws] as const));
  const activeStates = input.statesForThread.filter((entry) =>
    workspaceById.has(entry.workspaceId),
  );

  if (activeStates.length === 0) {
    const fallback = workspaceById.get(input.defaultWorkspaceId) ?? input.workspaces[0];
    return fallback ? { id: fallback.id, name: fallback.name } : null;
  }

  let latestSender: ThreadWorkspaceStateEntry | null = null;
  for (const entry of activeStates) {
    if (entry.lastSentAt === null) continue;
    if (latestSender === null || entry.lastSentAt > latestSender.lastSentAt!) {
      latestSender = entry;
    }
  }
  if (latestSender !== null) {
    const ws = workspaceById.get(latestSender.workspaceId);
    if (ws) return { id: ws.id, name: ws.name };
  }

  let earliestSeen = activeStates[0]!;
  for (const entry of activeStates) {
    if (entry.seenAt < earliestSeen.seenAt) {
      earliestSeen = entry;
    }
  }
  const ws = workspaceById.get(earliestSeen.workspaceId);
  return ws ? { id: ws.id, name: ws.name } : null;
}

/** Strictly `"Sent from <Name>"` without appending the word "workspace". */
export function formatSentFromWorkspaceLabel(workspaceName: string, resolve: M = mSource): string {
  return resolve(msg`Sent from ${{ name: workspaceName }}`);
}

export type WorkspaceProfileNameValidationError = "required" | "duplicate";

/** Validates a workspace name against non-empty and case-insensitive uniqueness constraints. */
export function validateWorkspaceProfileName(
  name: string,
  existingWorkspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id" | "name">>,
  editingWorkspaceId?: T3WorkspaceProfileId | null,
): WorkspaceProfileNameValidationError | null {
  const sanitized = sanitizeWorkspaceProfileName(name);
  if (sanitized.length === 0) return "required";
  const lower = sanitized.toLocaleLowerCase();
  const duplicate = existingWorkspaces.some(
    (workspace) =>
      workspace.id !== editingWorkspaceId && workspace.name.trim().toLocaleLowerCase() === lower,
  );
  return duplicate ? "duplicate" : null;
}

/** Guards against deleting the last remaining workspace or a default workspace assigned to any environment. */
export function canDeleteWorkspaceProfile(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly workspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id">>;
  readonly defaultWorkspaceIds?:
    | ReadonlySet<T3WorkspaceProfileId>
    | ReadonlyArray<T3WorkspaceProfileId>
    | undefined;
}): boolean {
  if (input.workspaces.length <= 1) return false;
  if (!input.workspaces.some((workspace) => workspace.id === input.workspaceId)) return false;
  if (input.defaultWorkspaceIds !== undefined) {
    const blocked =
      input.defaultWorkspaceIds instanceof Set
        ? input.defaultWorkspaceIds
        : new Set(input.defaultWorkspaceIds);
    if (blocked.has(input.workspaceId)) return false;
  }
  return true;
}

export interface ThreadWorkspaceVisibilityEntry {
  readonly id: T3WorkspaceProfileId;
  readonly name: string;
  readonly visible: boolean;
  /** True when hiding this workspace would leave the thread visible in no workspaces. */
  readonly disabled: boolean;
}

/**
 * Builds the workspace visibility entries for a thread's "Show in workspace" menu.
 * Returns an empty array when only one workspace exists.
 */
export function buildThreadWorkspaceVisibilityEntries(input: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly archivedAt?: string | null | undefined;
}): ReadonlyArray<ThreadWorkspaceVisibilityEntry> {
  if (input.workspaces.length <= 1) return [];
  const visibleIds = resolveThreadVisibleWorkspaceIds(input);
  const visibleCount = visibleIds.size;
  return input.workspaces.map((workspace) => {
    const visible = visibleIds.has(workspace.id);
    return {
      id: workspace.id,
      name: workspace.name,
      visible,
      disabled: visible && visibleCount <= 1,
    };
  });
}

/**
 * Resolves the compact `"Sent from <Name>"` badge for a thread list row or search result.
 * Shows only when multiple workspaces exist and either the thread originated in another workspace
 * or (during search) is not visible in the active workspace.
 */
export function resolveThreadRowSentFromLabel(
  input: {
    readonly hasMultipleWorkspaces: boolean;
    readonly activeWorkspaceId: T3WorkspaceProfileId;
    readonly originWorkspace: {
      readonly id: T3WorkspaceProfileId;
      readonly name: string;
    } | null;
    readonly isVisibleInActiveWorkspace: boolean;
    readonly searching: boolean;
  },
  resolve: M = mSource,
): string | null {
  if (!input.hasMultipleWorkspaces || !input.originWorkspace) return null;
  const shouldShow = input.searching
    ? !input.isVisibleInActiveWorkspace || input.originWorkspace.id !== input.activeWorkspaceId
    : input.originWorkspace.id !== input.activeWorkspaceId;
  return shouldShow ? formatSentFromWorkspaceLabel(input.originWorkspace.name, resolve) : null;
}

export function resolveOtherOwnerWorkspaceNames(input: {
  readonly activeWorkspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
}): ReadonlyArray<string> {
  if (
    isThreadSeenByWorkspace({
      workspaceId: input.activeWorkspaceId,
      defaultWorkspaceId: input.defaultWorkspaceId,
      statesForThread: input.statesForThread,
    })
  ) {
    return [];
  }
  const origin = resolveThreadOriginWorkspace({
    defaultWorkspaceId: input.defaultWorkspaceId,
    workspaces: input.workspaces,
    statesForThread: input.statesForThread,
  });
  if (origin) {
    return [origin.name];
  }
  const nameById = new Map(input.workspaces.map((ws) => [ws.id, ws.name] as const));
  const ownerIds = resolveThreadOwnerWorkspaceIds({
    defaultWorkspaceId: input.defaultWorkspaceId,
    statesForThread: input.statesForThread,
  });
  const names: string[] = [];
  const seenNames = new Set<string>();
  for (const ownerId of ownerIds) {
    const label = nameById.get(ownerId) ?? ownerId;
    if (seenNames.has(label)) continue;
    seenNames.add(label);
    names.push(label);
  }
  return names;
}

export interface ProjectableWorkspaceThreadShell {
  readonly environmentId: EnvironmentId;
  readonly id: ThreadId;
  readonly updatedAt: string;
  readonly settledOverride: "settled" | "active" | null;
  readonly settledAt: string | null;
  readonly archivedAt: string | null;
  readonly pinnedAt?: string | null | undefined;
  readonly pinOrderKey?: string | null | undefined;
  readonly group?: ThreadGroup | null | undefined;
  readonly latestRun?: { readonly completedAt?: string | null | undefined } | null | undefined;
}

/**
 * Projects a thread shell for the active workspace profile.
 * Non-member threads project as archived (not settled), while member threads reflect that workspace's own state.
 */
export function projectThreadShellForWorkspace<T extends ProjectableWorkspaceThreadShell>(
  thread: T,
  input: {
    readonly activeWorkspace: T3WorkspaceProfile;
    readonly defaultWorkspaceId: T3WorkspaceProfileId;
    readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  },
): T {
  const { activeWorkspace, defaultWorkspaceId, statesForThread } = input;
  const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));

  if (statesForThread.length === 0) {
    if (activeWorkspace.id !== defaultWorkspaceId) {
      return {
        ...thread,
        archivedAt: thread.archivedAt ?? thread.updatedAt,
        pinnedAt: null,
        pinOrderKey: null,
        group: null,
      };
    }
    const pinnedKeys = activeWorkspace.defaultViewPinnedThreadKeys;
    const defaultGroups = activeWorkspace.defaultViewGroups;
    if (pinnedKeys === undefined && defaultGroups === undefined) {
      return thread;
    }
    const isPinned =
      pinnedKeys !== undefined
        ? pinnedKeys.includes(key)
        : thread.pinnedAt !== null && thread.pinnedAt !== undefined;
    const nextGroup =
      defaultGroups !== undefined ? (defaultGroups[key] ?? null) : (thread.group ?? null);
    return {
      ...thread,
      pinnedAt: isPinned ? (thread.pinnedAt ?? thread.updatedAt) : null,
      pinOrderKey: isPinned ? (thread.pinOrderKey ?? null) : null,
      group: nextGroup,
    };
  }

  const ownState = statesForThread.find((entry) => entry.workspaceId === activeWorkspace.id);
  if (!ownState) {
    const earliestSeenAt = statesForThread.reduce<string>(
      (earliest, entry) => (entry.seenAt < earliest ? entry.seenAt : earliest),
      statesForThread[0]!.seenAt,
    );
    return {
      ...thread,
      archivedAt: thread.archivedAt ?? earliestSeenAt ?? thread.updatedAt,
      pinnedAt: null,
      pinOrderKey: null,
      group: null,
    };
  }

  const isSettled = ownState.settledAt !== null;
  let pinnedAt: string | null = ownState.pinnedAt;
  if (activeWorkspace.defaultViewPinnedThreadKeys !== undefined) {
    pinnedAt = activeWorkspace.defaultViewPinnedThreadKeys.includes(key)
      ? (pinnedAt ?? thread.pinnedAt ?? thread.updatedAt)
      : null;
  }
  let group = ownState.group;
  if (activeWorkspace.defaultViewGroups !== undefined) {
    group = activeWorkspace.defaultViewGroups[key] ?? null;
  }

  return {
    ...thread,
    settledOverride: isSettled ? "settled" : null,
    settledAt: ownState.settledAt,
    archivedAt: ownState.archivedAt,
    pinnedAt,
    pinOrderKey: pinnedAt !== null ? (thread.pinOrderKey ?? null) : null,
    group,
  };
}

export function isStaleSettledThread(
  thread: {
    readonly settledOverride?: "settled" | "active" | null | undefined;
    readonly latestRun?: { readonly completedAt?: string | null | undefined } | null | undefined;
    readonly updatedAt?: string | null | undefined;
  },
  nowMs: number,
  isSettledOverride?: boolean,
): boolean {
  const settled = isSettledOverride ?? thread.settledOverride === "settled";
  if (!settled) return false;
  const lastInteractionIso = thread.latestRun?.completedAt ?? thread.updatedAt;
  if (!lastInteractionIso) return false;
  const lastInteractionMs = Date.parse(lastInteractionIso);
  if (Number.isNaN(lastInteractionMs)) return false;
  return nowMs - lastInteractionMs > STALE_SETTLED_THRESHOLD_MS;
}

export function updateWorkspaceProfileInSettings(
  settings: Pick<
    ServerSettings,
    "workspaces" | "defaultWorkspaceId" | "threadViews" | "mailboxQueueDeferrals"
  > & { readonly workspacesUpdatedAt?: string | undefined },
  workspaceId: T3WorkspaceProfileId,
  patch: {
    readonly threadViews?: ReadonlyArray<ThreadView>;
    readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral>;
    readonly defaultViewPinnedThreadKeys?: ReadonlyArray<string>;
    readonly defaultViewGroups?: Record<string, ThreadGroup>;
    readonly updatedAt?: IsoDateTime | undefined;
  },
): {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly workspacesUpdatedAt?: string;
  readonly threadViews?: ReadonlyArray<ThreadView>;
  readonly mailboxQueueDeferrals?: ReadonlyArray<MailboxQueueDeferral>;
} {
  const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
  const stampedAt = patch.updatedAt
    ? nextWorkspacesUpdatedAt(settings.workspacesUpdatedAt, patch.updatedAt)
    : undefined;
  const nextWorkspaces = normalized.workspaces.map((ws) => {
    if (ws.id !== workspaceId) return ws;
    return {
      ...ws,
      ...(stampedAt !== undefined ? { updatedAt: stampedAt } : {}),
      ...(patch.threadViews !== undefined
        ? { threadViews: normalizeThreadViews(patch.threadViews) }
        : {}),
      ...(patch.mailboxQueueDeferrals !== undefined
        ? { mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(patch.mailboxQueueDeferrals) }
        : {}),
      ...(patch.defaultViewPinnedThreadKeys !== undefined
        ? { defaultViewPinnedThreadKeys: patch.defaultViewPinnedThreadKeys }
        : {}),
      ...(patch.defaultViewGroups !== undefined
        ? { defaultViewGroups: patch.defaultViewGroups }
        : {}),
    };
  });
  const isDefaultWorkspace = workspaceId === normalized.defaultWorkspaceId;
  return {
    workspaces: nextWorkspaces,
    defaultWorkspaceId: normalized.defaultWorkspaceId,
    ...(stampedAt !== undefined ? { workspacesUpdatedAt: stampedAt } : {}),
    ...(isDefaultWorkspace && patch.threadViews !== undefined
      ? { threadViews: normalizeThreadViews(patch.threadViews) }
      : {}),
    ...(isDefaultWorkspace && patch.mailboxQueueDeferrals !== undefined
      ? { mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(patch.mailboxQueueDeferrals) }
      : {}),
  };
}

export interface EnvironmentWorkspaceThreadStates {
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesByThreadId: ReadonlyMap<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>;
  readonly loaded: boolean;
}

export const EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES: EnvironmentWorkspaceThreadStates = {
  defaultWorkspaceId: DEFAULT_WORKSPACE_PROFILE_ID,
  statesByThreadId: new Map(),
  loaded: false,
};

function groupStatesByThread(
  states: ReadonlyArray<ThreadWorkspaceStateEntry>,
): ReadonlyMap<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>> {
  const grouped = new Map<ThreadId, ThreadWorkspaceStateEntry[]>();
  for (const entry of states) {
    const bucket = grouped.get(entry.threadId);
    if (bucket) {
      const idx = bucket.findIndex((existing) => existing.workspaceId === entry.workspaceId);
      if (idx === -1) bucket.push(entry);
      else bucket[idx] = entry;
    } else {
      grouped.set(entry.threadId, [entry]);
    }
  }
  return grouped;
}

export function applyWorkspaceThreadStateStreamEvent(
  current: EnvironmentWorkspaceThreadStates,
  event: WorkspaceThreadStateStreamEvent,
): EnvironmentWorkspaceThreadStates {
  switch (event.kind) {
    case "snapshot":
      return {
        defaultWorkspaceId: event.defaultWorkspaceId,
        statesByThreadId: groupStatesByThread(event.states),
        loaded: true,
      };
    case "upsert": {
      if (event.entries.length === 0) return current;
      const next = new Map(current.statesByThreadId);
      for (const entry of event.entries) {
        const existing = next.get(entry.threadId) ?? [];
        const idx = existing.findIndex((item) => item.workspaceId === entry.workspaceId);
        if (idx === -1) {
          next.set(entry.threadId, [...existing, entry]);
        } else {
          const updated = [...existing];
          updated[idx] = entry;
          next.set(entry.threadId, updated);
        }
      }
      return {
        ...current,
        statesByThreadId: next,
        loaded: true,
      };
    }
    case "thread.states.replaced": {
      const next = new Map(current.statesByThreadId);
      if (event.entries.length === 0) {
        next.delete(event.threadId);
      } else {
        next.set(event.threadId, event.entries);
      }
      return {
        ...current,
        statesByThreadId: next,
        loaded: true,
      };
    }
    case "thread.deleted": {
      if (!current.statesByThreadId.has(event.threadId)) return current;
      const next = new Map(current.statesByThreadId);
      next.delete(event.threadId);
      return { ...current, statesByThreadId: next };
    }
    case "workspace.deleted": {
      const next = new Map<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>();
      for (const [threadId, entries] of current.statesByThreadId) {
        const filtered = entries.filter((entry) => entry.workspaceId !== event.workspaceId);
        if (filtered.length > 0) {
          next.set(threadId, filtered);
        }
      }
      return { ...current, statesByThreadId: next };
    }
  }
}

export function createWorkspaceProfileEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
) {
  const statesSubscription = createEnvironmentRpcSubscriptionAtomFamily(runtime, {
    label: "environment-data:subscriptions:workspace-profiles:thread-states",
    tag: WS_METHODS.workspaceProfilesSubscribeThreadStates,
    transform: (stream) =>
      stream.pipe(
        Stream.scan(
          () => EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
          applyWorkspaceThreadStateStreamEvent,
        ),
      ),
  });

  const statesResultAtom = Atom.family((environmentId: EnvironmentId) =>
    statesSubscription({ environmentId, input: {} }),
  );

  const statesAtom = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get) =>
      AsyncResult.getOrElse(
        get(statesResultAtom(environmentId)),
        () => EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
      ),
    ).pipe(Atom.withLabel(`workspace-profiles:thread-states:${environmentId}`)),
  );

  return {
    statesResultAtom,
    statesAtom,
    createWorkspace: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:commands:workspace-profiles:create",
      tag: WS_METHODS.workspaceProfilesCreate,
    }),
    renameWorkspace: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:commands:workspace-profiles:rename",
      tag: WS_METHODS.workspaceProfilesRename,
    }),
    deleteWorkspace: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:commands:workspace-profiles:delete",
      tag: WS_METHODS.workspaceProfilesDelete,
    }),
    setDefaultWorkspace: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:commands:workspace-profiles:set-default",
      tag: WS_METHODS.workspaceProfilesSetDefault,
    }),
    setThreadVisibility: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:commands:workspace-profiles:set-thread-visibility",
      tag: WS_METHODS.workspaceProfilesSetThreadVisibility,
    }),
  };
}
