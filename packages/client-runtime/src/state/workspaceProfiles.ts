import type {
  AuthAccessSnapshot,
  AuthAccessStreamEvent,
  AuthClientMetadata,
  AuthClientMetadataDeviceType,
  AuthClientSession,
  AuthConnectDevice,
  AuthSessionState,
} from "@t3tools/contracts/auth";
import {
  type AuthSessionId,
  type EnvironmentId,
  IsoDateTime,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  isListedThreadLineage,
  type OrchestrationV2ThreadShell,
  type ThreadGroup,
} from "@t3tools/contracts/orchestrationV2";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import type { ServerSettings, ServerSettingsPatch } from "@t3tools/contracts/settings";
import {
  type MailboxQueueDeferral,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type ThreadView,
} from "@t3tools/contracts/threadViews";
import {
  DEFAULT_WORKSPACE_PROFILE_ID,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts/workspaceProfileId";
import {
  createWorkspaceProfileId,
  DEFAULT_WORKSPACE_PROFILE,
  DEFAULT_WORKSPACE_PROFILE_NAME,
  EVERYTHING_WORKSPACE_PROFILE,
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  normalizeWorkspaceProfiles,
  resolveDefaultConcreteWorkspaceId,
  resolveWorkspaceProfile,
  sanitizeWorkspaceProfileName,
  type T3WorkspaceProfile,
  type ThreadWorkspaceStateEntry,
  type WorkspaceProfileCreateInput,
  type WorkspaceProfileCreateResult,
  type WorkspaceProfileDeleteInput,
  type WorkspaceProfileDeleteUnsettledThreadsAction,
  type WorkspaceProfileMutationResult,
  type WorkspaceProfileRenameInput,
  type WorkspaceProfileSetDefaultInput,
  type WorkspaceProfileSetThreadVisibilityInput,
  type WorkspaceProfileSetThreadVisibilityResult,
  type WorkspaceThreadStateStreamEvent,
} from "@t3tools/contracts/workspaceProfiles";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Stream from "effect/Stream";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { mSource, msg, type M, type Msg } from "gt-i18n";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import { scopedThreadKey, scopeThreadRef } from "../environment/scoped.ts";
import { subscribe } from "../rpc/client.ts";
import {
  createOptimisticSyncedSettingsOverlay,
  isEnvironmentConnectionHealthy,
  resolveOptimisticSyncedValue,
  type OptimisticSyncedConnectionAtom,
} from "./optimisticSyncedSettings.ts";
import { createEnvironmentRpcCommand, createEnvironmentSubscriptionAtomFamily } from "./runtime.ts";

interface CommandWorkspaceContext {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly activeWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread?:
    | ((threadId: ThreadId) => ReadonlyArray<ThreadWorkspaceStateEntry>)
    | undefined;
}

type CommandWorkspaceContextResolver = (
  environmentId: EnvironmentId,
) => CommandWorkspaceContext | undefined;

let commandWorkspaceContextResolver: CommandWorkspaceContextResolver | null = null;

function registerCommandWorkspaceContextResolver(
  resolver: CommandWorkspaceContextResolver,
): () => void {
  commandWorkspaceContextResolver = resolver;
  return () => {
    if (commandWorkspaceContextResolver === resolver) {
      commandWorkspaceContextResolver = null;
    }
  };
}

export function resolveCommandWorkspaceProfileId(
  environmentId: EnvironmentId,
  explicitWorkspaceId?: T3WorkspaceProfileId,
): T3WorkspaceProfileId | undefined {
  return explicitWorkspaceId ?? commandWorkspaceContextResolver?.(environmentId)?.activeWorkspaceId;
}

interface OptimisticThreadWorkspaceRecord {
  readonly id: number;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly workspaceId: T3WorkspaceProfileId;
  readonly kind: "create" | "activate";
  readonly entry: ThreadWorkspaceStateEntry;
  readonly sentFromWorkspaceId: T3WorkspaceProfileId | null;
  rpcSettled: boolean;
  settledAtSnapshotCount: number | null;
}

export interface OptimisticThreadWorkspaceHandle {
  readonly confirm: () => void;
  readonly rollback: () => void;
}

const NOOP_OPTIMISTIC_THREAD_WORKSPACE_HANDLE: OptimisticThreadWorkspaceHandle = {
  confirm: () => {},
  rollback: () => {},
};

const EMPTY_OPTIMISTIC_THREAD_WORKSPACE_RECORDS: ReadonlyArray<OptimisticThreadWorkspaceRecord> =
  [];

let nextOptimisticThreadWorkspaceRecordId = 1;
const optimisticThreadWorkspaceRecordsByEnv = new Map<
  EnvironmentId,
  ReadonlyArray<OptimisticThreadWorkspaceRecord>
>();
const optimisticThreadWorkspaceListenersByEnv = new Map<EnvironmentId, Set<() => void>>();
const optimisticThreadWorkspaceSnapshotCountByEnv = new Map<EnvironmentId, number>();
const lastKnownDefaultConcreteWorkspaceIdByEnv = new Map<EnvironmentId, T3WorkspaceProfileId>();

function readOptimisticThreadWorkspaceRecords(
  environmentId: EnvironmentId,
): ReadonlyArray<OptimisticThreadWorkspaceRecord> {
  return (
    optimisticThreadWorkspaceRecordsByEnv.get(environmentId) ??
    EMPTY_OPTIMISTIC_THREAD_WORKSPACE_RECORDS
  );
}

function notifyOptimisticThreadWorkspaceListeners(environmentId: EnvironmentId): void {
  const listeners = optimisticThreadWorkspaceListenersByEnv.get(environmentId);
  if (!listeners || listeners.size === 0) return;
  for (const listener of Array.from(listeners)) {
    listener();
  }
}

function subscribeOptimisticThreadWorkspaceRecords(
  environmentId: EnvironmentId,
  listener: () => void,
): () => void {
  let listeners = optimisticThreadWorkspaceListenersByEnv.get(environmentId);
  if (!listeners) {
    listeners = new Set();
    optimisticThreadWorkspaceListenersByEnv.set(environmentId, listeners);
  }
  listeners.add(listener);
  return () => {
    const current = optimisticThreadWorkspaceListenersByEnv.get(environmentId);
    if (!current) return;
    current.delete(listener);
    if (current.size === 0) {
      optimisticThreadWorkspaceListenersByEnv.delete(environmentId);
    }
  };
}

function setOptimisticThreadWorkspaceRecords(
  environmentId: EnvironmentId,
  records: ReadonlyArray<OptimisticThreadWorkspaceRecord>,
  notify = true,
): void {
  if (records.length === 0) {
    optimisticThreadWorkspaceRecordsByEnv.delete(environmentId);
  } else {
    optimisticThreadWorkspaceRecordsByEnv.set(environmentId, records);
  }
  if (notify) {
    notifyOptimisticThreadWorkspaceListeners(environmentId);
  }
}

function resolveOptimisticConcreteWorkspaceId(
  environmentId: EnvironmentId,
  explicitWorkspaceId?: T3WorkspaceProfileId,
): T3WorkspaceProfileId | undefined {
  const context = commandWorkspaceContextResolver?.(environmentId);
  if (context !== undefined) {
    const normalized = normalizeWorkspaceProfiles(context.workspaces, context.defaultWorkspaceId);
    const defaultConcreteId = resolveDefaultConcreteWorkspaceId(
      normalized.workspaces,
      normalized.defaultWorkspaceId,
    );
    const requested = resolveWorkspaceProfile(
      normalized.workspaces,
      explicitWorkspaceId ?? context.activeWorkspaceId,
      normalized.defaultWorkspaceId,
    ).id;
    return isEverythingWorkspaceId(requested) ? defaultConcreteId : requested;
  }
  if (explicitWorkspaceId === undefined) return undefined;
  if (isEverythingWorkspaceId(explicitWorkspaceId)) {
    return (
      lastKnownDefaultConcreteWorkspaceIdByEnv.get(environmentId) ?? DEFAULT_WORKSPACE_PROFILE_ID
    );
  }
  return explicitWorkspaceId;
}

function resolveOptimisticForkConcreteWorkspaceIds(
  environmentId: EnvironmentId,
  sourceThreadId: ThreadId,
  explicitWorkspaceId?: T3WorkspaceProfileId,
): ReadonlyArray<T3WorkspaceProfileId> {
  const requested = resolveCommandWorkspaceProfileId(environmentId, explicitWorkspaceId);
  if (requested !== undefined && isEverythingWorkspaceId(requested)) {
    const context = commandWorkspaceContextResolver?.(environmentId);
    const sourceRows = context?.statesForThread?.(sourceThreadId) ?? [];
    const concreteSourceIds = Array.from(
      new Set(
        sourceRows
          .filter((row) => !isEverythingWorkspaceId(row.workspaceId) && row.archivedAt === null)
          .map((row) => row.workspaceId),
      ),
    );
    if (concreteSourceIds.length > 0) return concreteSourceIds;
  }
  const concrete = resolveOptimisticConcreteWorkspaceId(environmentId, explicitWorkspaceId);
  return concrete === undefined ? [] : [concrete];
}

export function beginOptimisticThreadWorkspaceOwnership(input: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly workspaceProfileId?: T3WorkspaceProfileId | undefined;
  readonly sourceThreadIdForFork?: ThreadId | undefined;
  readonly group?: ThreadGroup | null | undefined;
  readonly kind?: "create" | "activate" | undefined;
  readonly sentFromWorkspaceId?: T3WorkspaceProfileId | null | undefined;
}): OptimisticThreadWorkspaceHandle {
  const kind = input.kind ?? "create";
  const concreteWorkspaceIds =
    input.sourceThreadIdForFork !== undefined
      ? resolveOptimisticForkConcreteWorkspaceIds(
          input.environmentId,
          input.sourceThreadIdForFork,
          input.workspaceProfileId,
        )
      : (() => {
          const id = resolveOptimisticConcreteWorkspaceId(
            input.environmentId,
            input.workspaceProfileId,
          );
          return id === undefined ? [] : [id];
        })();
  if (concreteWorkspaceIds.length === 0) {
    return NOOP_OPTIMISTIC_THREAD_WORKSPACE_HANDLE;
  }

  const now = IsoDateTime.make(DateTime.formatIso(DateTime.nowUnsafe()));
  const createdIds = new Set<number>();
  const additions: OptimisticThreadWorkspaceRecord[] = [];
  for (const workspaceId of concreteWorkspaceIds) {
    if (isEverythingWorkspaceId(workspaceId)) continue;
    const rawSentFrom = input.sentFromWorkspaceId ?? null;
    const sentFromWorkspaceId =
      rawSentFrom !== null && !isEverythingWorkspaceId(rawSentFrom) && rawSentFrom !== workspaceId
        ? rawSentFrom
        : null;
    const id = nextOptimisticThreadWorkspaceRecordId++;
    createdIds.add(id);
    additions.push({
      id,
      environmentId: input.environmentId,
      threadId: input.threadId,
      workspaceId,
      kind,
      sentFromWorkspaceId,
      rpcSettled: false,
      settledAtSnapshotCount: null,
      entry: {
        threadId: input.threadId,
        workspaceId,
        seenAt: now,
        lastSentAt: kind === "create" ? now : null,
        sentFromWorkspaceId,
        settledAt: null,
        archivedAt: null,
        pinnedAt: null,
        group: input.group ?? null,
      },
    });
  }
  if (additions.length === 0) {
    return NOOP_OPTIMISTIC_THREAD_WORKSPACE_HANDLE;
  }

  const current = readOptimisticThreadWorkspaceRecords(input.environmentId);
  setOptimisticThreadWorkspaceRecords(input.environmentId, [...current, ...additions]);

  let finalized = false;
  return {
    confirm: () => {
      if (finalized) return;
      finalized = true;
      const existing = readOptimisticThreadWorkspaceRecords(input.environmentId);
      const snapshotCount =
        optimisticThreadWorkspaceSnapshotCountByEnv.get(input.environmentId) ?? 0;
      for (const record of existing) {
        if (createdIds.has(record.id)) {
          record.rpcSettled = true;
          record.settledAtSnapshotCount = snapshotCount;
        }
      }
    },
    rollback: () => {
      if (finalized) return;
      finalized = true;
      const existing = readOptimisticThreadWorkspaceRecords(input.environmentId);
      if (existing.length === 0) return;
      const remaining = existing.filter((record) => !createdIds.has(record.id));
      if (remaining.length !== existing.length) {
        setOptimisticThreadWorkspaceRecords(input.environmentId, remaining);
      }
    },
  };
}

function isActiveServerEntry(entry: ThreadWorkspaceStateEntry): boolean {
  return entry.archivedAt === null && entry.settledAt === null;
}

function reconcileOptimisticThreadWorkspaceStates(
  environmentId: EnvironmentId,
  event: WorkspaceThreadStateStreamEvent,
): boolean {
  if (event.kind === "snapshot") {
    if (!isEverythingWorkspaceId(event.defaultWorkspaceId)) {
      lastKnownDefaultConcreteWorkspaceIdByEnv.set(environmentId, event.defaultWorkspaceId);
    }
    const nextSnapshotCount =
      (optimisticThreadWorkspaceSnapshotCountByEnv.get(environmentId) ?? 0) + 1;
    optimisticThreadWorkspaceSnapshotCountByEnv.set(environmentId, nextSnapshotCount);

    const existing = readOptimisticThreadWorkspaceRecords(environmentId);
    if (existing.length === 0) return false;
    const serverByPair = new Map<string, ThreadWorkspaceStateEntry>();
    for (const entry of event.states) {
      serverByPair.set(`${entry.threadId}\0${entry.workspaceId}`, entry);
    }
    const remaining = existing.filter((record) => {
      const serverEntry = serverByPair.get(`${record.threadId}\0${record.workspaceId}`);
      if (serverEntry !== undefined) {
        if (record.kind === "create") return false;
        if (isActiveServerEntry(serverEntry)) return false;
      }
      if (
        record.rpcSettled &&
        record.settledAtSnapshotCount !== null &&
        nextSnapshotCount > Math.max(record.settledAtSnapshotCount, 1)
      ) {
        return false;
      }
      return true;
    });
    if (remaining.length === existing.length) return false;
    setOptimisticThreadWorkspaceRecords(environmentId, remaining, false);
    return true;
  }

  const existing = readOptimisticThreadWorkspaceRecords(environmentId);
  if (existing.length === 0) return false;

  let remaining: ReadonlyArray<OptimisticThreadWorkspaceRecord>;
  switch (event.kind) {
    case "upsert": {
      if (event.entries.length === 0) return false;
      const serverByPair = new Map<string, ThreadWorkspaceStateEntry>();
      for (const entry of event.entries) {
        serverByPair.set(`${entry.threadId}\0${entry.workspaceId}`, entry);
      }
      remaining = existing.filter((record) => {
        const serverEntry = serverByPair.get(`${record.threadId}\0${record.workspaceId}`);
        if (serverEntry === undefined) return true;
        if (record.kind === "create") return false;
        return !isActiveServerEntry(serverEntry) && !record.rpcSettled;
      });
      break;
    }
    case "thread.states.replaced": {
      const serverByWorkspace = new Map<T3WorkspaceProfileId, ThreadWorkspaceStateEntry>();
      for (const entry of event.entries) {
        serverByWorkspace.set(entry.workspaceId, entry);
      }
      remaining = existing.filter((record) => {
        if (record.threadId !== event.threadId) return true;
        if (event.entries.length === 0) return false;
        const serverEntry = serverByWorkspace.get(record.workspaceId);
        if (serverEntry !== undefined) {
          if (record.kind === "create") return false;
          return !isActiveServerEntry(serverEntry) && !record.rpcSettled;
        }
        return !record.rpcSettled;
      });
      break;
    }
    case "thread.deleted": {
      remaining = existing.filter((record) => record.threadId !== event.threadId);
      break;
    }
    case "workspace.deleted": {
      remaining = existing.filter((record) => record.workspaceId !== event.workspaceId);
      break;
    }
  }

  if (remaining.length === existing.length) return false;
  setOptimisticThreadWorkspaceRecords(environmentId, remaining, false);
  return true;
}

function mergeOptimisticThreadWorkspaceStates(
  serverStates: EnvironmentWorkspaceThreadStates,
  optimisticRecords: ReadonlyArray<OptimisticThreadWorkspaceRecord>,
): EnvironmentWorkspaceThreadStates {
  if (optimisticRecords.length === 0) return serverStates;
  let nextMap: Map<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>> | null = null;
  for (const record of optimisticRecords) {
    const map = nextMap ?? serverStates.statesByThreadId;
    const existing = map.get(record.threadId) ?? [];
    const idx = existing.findIndex((item) => item.workspaceId === record.workspaceId);
    if (idx === -1) {
      if (nextMap === null) nextMap = new Map(serverStates.statesByThreadId);
      nextMap.set(record.threadId, [...existing, record.entry]);
      continue;
    }
    if (record.kind !== "activate") {
      continue;
    }
    const current = existing[idx]!;
    if (
      current.archivedAt === null &&
      current.settledAt === null &&
      current.sentFromWorkspaceId === record.sentFromWorkspaceId
    ) {
      continue;
    }
    if (nextMap === null) nextMap = new Map(serverStates.statesByThreadId);
    const updated = [...existing];
    updated[idx] = {
      ...current,
      sentFromWorkspaceId: record.sentFromWorkspaceId,
      settledAt: null,
      archivedAt: null,
    };
    nextMap.set(record.threadId, updated);
  }
  return nextMap === null ? serverStates : { ...serverStates, statesByThreadId: nextMap };
}

export function resetOptimisticThreadWorkspaceStatesForTests(): void {
  const affectedEnvs = new Set<EnvironmentId>([
    ...optimisticThreadWorkspaceRecordsByEnv.keys(),
    ...optimisticThreadWorkspaceListenersByEnv.keys(),
  ]);
  optimisticThreadWorkspaceRecordsByEnv.clear();
  optimisticThreadWorkspaceSnapshotCountByEnv.clear();
  lastKnownDefaultConcreteWorkspaceIdByEnv.clear();
  for (const envId of affectedEnvs) {
    notifyOptimisticThreadWorkspaceListeners(envId);
  }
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

interface SessionWorkspaceObserverOptions {
  /** Optional initial observed values per environment (e.g. persisted across restarts). */
  readonly initialObserved?: Readonly<Record<string, T3WorkspaceProfileId | null>> | undefined;
  readonly workspaceExists: (workspaceId: T3WorkspaceProfileId) => boolean;
  readonly onAdopt: (environmentId: EnvironmentId, workspaceId: T3WorkspaceProfileId) => void;
  readonly onObservedChange?: (
    environmentId: EnvironmentId,
    workspaceId: T3WorkspaceProfileId | null,
    details: { readonly adopted: boolean },
  ) => void;
}

/**
 * Tracks server-assigned per-session `workspaceProfileId` across environments so a client adopts
 * server-side workspace assignment changes without fighting later manual local switches.
 */
export function createSessionWorkspaceObserver(options: SessionWorkspaceObserverOptions) {
  const lastObservedByEnv = new Map<EnvironmentId, T3WorkspaceProfileId | null>();
  const pendingByEnv = new Map<EnvironmentId, T3WorkspaceProfileId>();

  const seed = (
    entries: Readonly<Record<string, T3WorkspaceProfileId | null>> | undefined,
  ): void => {
    if (!entries) return;
    for (const [envId, workspaceId] of Object.entries(entries)) {
      if (!lastObservedByEnv.has(envId as EnvironmentId)) {
        lastObservedByEnv.set(envId as EnvironmentId, workspaceId);
      }
    }
  };

  seed(options.initialObserved);

  const observe = (
    environmentId: EnvironmentId,
    observed: T3WorkspaceProfileId | null | undefined,
  ): boolean => {
    if (observed === undefined) return false;
    if (!lastObservedByEnv.has(environmentId)) {
      lastObservedByEnv.set(environmentId, observed);
      options.onObservedChange?.(environmentId, observed, { adopted: false });
      return false;
    }
    const previous = lastObservedByEnv.get(environmentId) ?? null;
    if (previous === observed) {
      const pending = pendingByEnv.get(environmentId);
      if (pending !== undefined && pending === observed && options.workspaceExists(pending)) {
        pendingByEnv.delete(environmentId);
        options.onAdopt(environmentId, pending);
        options.onObservedChange?.(environmentId, pending, { adopted: true });
        return true;
      }
      return false;
    }
    lastObservedByEnv.set(environmentId, observed);
    if (observed === null) {
      pendingByEnv.delete(environmentId);
      options.onObservedChange?.(environmentId, null, { adopted: false });
      return false;
    }
    if (options.workspaceExists(observed)) {
      pendingByEnv.delete(environmentId);
      options.onAdopt(environmentId, observed);
      options.onObservedChange?.(environmentId, observed, { adopted: true });
      return true;
    }
    pendingByEnv.set(environmentId, observed);
    return false;
  };

  const recheckPending = (): ReadonlyArray<EnvironmentId> => {
    const adopted: EnvironmentId[] = [];
    for (const [environmentId, workspaceId] of pendingByEnv) {
      if (!options.workspaceExists(workspaceId)) continue;
      pendingByEnv.delete(environmentId);
      options.onAdopt(environmentId, workspaceId);
      options.onObservedChange?.(environmentId, workspaceId, { adopted: true });
      adopted.push(environmentId);
    }
    return adopted;
  };

  const clearPending = (environmentId: EnvironmentId): void => {
    pendingByEnv.delete(environmentId);
  };

  const reset = (): void => {
    lastObservedByEnv.clear();
    pendingByEnv.clear();
  };

  return {
    seed,
    observe,
    recheckPending,
    clearPending,
    reset,
  };
}

const CLOUD_CONNECT_SUBJECT = "cloud-connect";
const MCP_CLIENT_SUBJECT = "mcp-client";
const CLOUD_CONNECT_FALLBACK_LABEL = "T3 Connect";

const CLIENT_DEVICE_TYPE_LABELS: Record<
  Exclude<AuthClientMetadataDeviceType, "unknown">,
  string | Msg
> = {
  desktop: msg({ context: "kind of device a signed-in client runs on" })`Desktop`,
  mobile: msg({ context: "kind of device a signed-in client runs on" })`Mobile`,
  tablet: msg({ context: "kind of device a signed-in client runs on" })`Tablet`,
  bot: msg({ context: "kind of device a signed-in client runs on" })`Bot`,
};

type ClientWorkspaceTargetMutation =
  | {
      readonly kind: "connectDevice";
      readonly proofKeyThumbprint: string;
    }
  | {
      readonly kind: "clientSession";
      readonly sessionId: AuthSessionId;
    };

export interface ClientWorkspaceAssignmentTarget {
  readonly key: string;
  readonly environmentId: EnvironmentId;
  readonly environmentLabel: string;
  readonly label: string;
  readonly metadataParts: ReadonlyArray<string>;
  readonly deviceType: AuthClientMetadataDeviceType;
  readonly isCurrent: boolean;
  readonly connected: boolean;
  readonly isConnectDevice: boolean;
  readonly verificationCode?: string;
  readonly workspaceProfileId: T3WorkspaceProfileId | null;
  readonly environmentDefaultWorkspaceId: T3WorkspaceProfileId;
  readonly writable: boolean;
  readonly mutation: ClientWorkspaceTargetMutation;
}

interface EnvironmentClientWorkspaceSource {
  readonly environmentId: EnvironmentId;
  readonly environmentLabel: string;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly writable: boolean;
  readonly access: Pick<AuthAccessSnapshot, "clientSessions" | "connectDevices"> | null;
}

function pickPrimaryClientSession(
  sessions: ReadonlyArray<AuthClientSession>,
): AuthClientSession | undefined {
  if (sessions.length <= 1) return sessions[0];
  let best = sessions[0]!;
  for (let index = 1; index < sessions.length; index += 1) {
    const candidate = sessions[index]!;
    if (candidate.current !== best.current) {
      if (candidate.current) best = candidate;
      continue;
    }
    if (candidate.connected !== best.connected) {
      if (candidate.connected) best = candidate;
      continue;
    }
    if (candidate.issuedAt.epochMilliseconds > best.issuedAt.epochMilliseconds) {
      best = candidate;
    }
  }
  return best;
}

function readAuthClientMetadata(record: {
  readonly client?: AuthClientMetadata | undefined;
}): AuthClientMetadata | undefined {
  // oxlint-disable-next-line t3code/no-rpc-permission-bypass -- AuthClientMetadata on AuthConnectDevice/AuthClientSession, not an environment RPC client
  return record.client;
}

function isCompatibleConnectDeviceSession(
  device: AuthConnectDevice,
  session: AuthClientSession,
): boolean {
  const deviceClient = readAuthClientMetadata(device);
  const sessionClient = readAuthClientMetadata(session);
  if (!deviceClient || !sessionClient) return true;
  if (
    deviceClient.deviceType !== "unknown" &&
    sessionClient.deviceType !== "unknown" &&
    deviceClient.deviceType !== sessionClient.deviceType
  ) {
    return false;
  }
  if (deviceClient.os && sessionClient.os && deviceClient.os !== sessionClient.os) {
    return false;
  }
  if (
    deviceClient.browser &&
    sessionClient.browser &&
    deviceClient.browser !== sessionClient.browser
  ) {
    return false;
  }
  if (
    deviceClient.label &&
    sessionClient.label &&
    sessionClient.label !== CLOUD_CONNECT_FALLBACK_LABEL &&
    deviceClient.label !== sessionClient.label
  ) {
    return false;
  }
  return true;
}

function uniqueMetadataParts(
  parts: ReadonlyArray<string | null | undefined>,
  excludeLabel: string,
): ReadonlyArray<string> {
  const seen = new Set<string>([excludeLabel.trim().toLocaleLowerCase()]);
  const result: string[] = [];
  for (const part of parts) {
    const trimmed = part?.trim();
    if (!trimmed) continue;
    const normalized = trimmed.toLocaleLowerCase();
    if (seen.has(normalized)) continue;
    seen.add(normalized);
    result.push(trimmed);
  }
  return result;
}

/** Deduplicates Connect devices and active sessions into one assignment target per client/environment. */
export function buildClientWorkspaceAssignmentTargets(
  sources: ReadonlyArray<EnvironmentClientWorkspaceSource>,
  resolve: M = mSource,
): ReadonlyArray<ClientWorkspaceAssignmentTarget> {
  const targets: ClientWorkspaceAssignmentTarget[] = [];

  for (const source of sources) {
    if (source.access === null) continue;
    const connectDevices = source.access.connectDevices ?? [];
    const candidateSessions = source.access.clientSessions.filter(
      (session) => session.subject !== MCP_CLIENT_SUBJECT,
    );

    const deviceBuckets = connectDevices.map((device) => ({
      device,
      sessions: [] as AuthClientSession[],
      matchedExact: false,
    }));
    const bucketByThumbprint = new Map(
      deviceBuckets.map((bucket) => [bucket.device.proofKeyThumbprint, bucket] as const),
    );
    const consumedSessionIds = new Set<AuthSessionId>();

    // Pass 1: exact proofKeyThumbprint linkage between Connect devices and active sessions.
    for (const session of candidateSessions) {
      if (!session.proofKeyThumbprint) continue;
      const bucket = bucketByThumbprint.get(session.proofKeyThumbprint);
      if (!bucket) continue;
      bucket.sessions.push(session);
      bucket.matchedExact = true;
      consumedSessionIds.add(session.sessionId);
    }

    // Pass 2: backward-compatible matching for older servers omitting session.proofKeyThumbprint.
    if (deviceBuckets.length > 0) {
      for (const session of candidateSessions) {
        if (consumedSessionIds.has(session.sessionId)) continue;
        if (session.proofKeyThumbprint !== undefined || session.subject !== CLOUD_CONNECT_SUBJECT) {
          continue;
        }
        const compatible = deviceBuckets.filter(
          (bucket) =>
            !bucket.matchedExact && isCompatibleConnectDeviceSession(bucket.device, session),
        );
        const sessionClient = readAuthClientMetadata(session);
        const ipMatched =
          compatible.length > 1 && sessionClient?.ipAddress
            ? compatible.filter(
                ({ device }) =>
                  readAuthClientMetadata(device)?.ipAddress === sessionClient.ipAddress,
              )
            : compatible;
        const narrowed = ipMatched.length > 0 ? ipMatched : compatible;
        if (narrowed.length === 1) {
          narrowed[0]!.sessions.push(session);
          consumedSessionIds.add(session.sessionId);
        }
      }
    }

    for (const { device, sessions } of deviceBuckets) {
      const primarySession = pickPrimaryClientSession(sessions);
      const isCurrent = sessions.some((session) => session.current);
      const connected = sessions.some((session) => session.connected || session.current);
      const deviceClient = readAuthClientMetadata(device);
      const sessionClient = primarySession ? readAuthClientMetadata(primarySession) : undefined;
      const deviceType: AuthClientMetadataDeviceType =
        deviceClient && deviceClient.deviceType !== "unknown"
          ? deviceClient.deviceType
          : (sessionClient?.deviceType ?? "unknown");
      const os = deviceClient?.os ?? sessionClient?.os;
      const browser = deviceClient?.browser ?? sessionClient?.browser;
      const preferredDeviceLabel =
        deviceClient?.label && deviceClient.label !== CLOUD_CONNECT_FALLBACK_LABEL
          ? deviceClient.label
          : undefined;
      const preferredSessionLabel =
        sessionClient?.label && sessionClient.label !== CLOUD_CONNECT_FALLBACK_LABEL
          ? sessionClient.label
          : undefined;
      const label =
        preferredDeviceLabel ??
        preferredSessionLabel ??
        deviceClient?.label ??
        ([os, browser].filter(Boolean).join(" · ") ||
          device.verificationCode ||
          resolve(msg("Unknown device")));
      const deviceTypeLabel =
        deviceType !== "unknown" ? resolve(CLIENT_DEVICE_TYPE_LABELS[deviceType]) : null;
      const metadataParts = uniqueMetadataParts(
        [deviceTypeLabel, os, browser, device.verificationCode],
        label,
      );
      const workspaceProfileId =
        device.workspaceProfileId !== undefined
          ? device.workspaceProfileId
          : (primarySession?.workspaceProfileId ?? null);

      targets.push({
        key: `${source.environmentId}:device:${device.proofKeyThumbprint}`,
        environmentId: source.environmentId,
        environmentLabel: source.environmentLabel,
        label,
        metadataParts,
        deviceType,
        isCurrent,
        connected,
        isConnectDevice: true,
        verificationCode: device.verificationCode,
        workspaceProfileId,
        environmentDefaultWorkspaceId: source.defaultWorkspaceId,
        writable: source.writable,
        mutation: {
          kind: "connectDevice",
          proofKeyThumbprint: device.proofKeyThumbprint,
        },
      });
    }

    const remainingSessions = candidateSessions.filter(
      (session) => !consumedSessionIds.has(session.sessionId),
    );
    const groupedByProofKey = new Map<string, AuthClientSession[]>();
    const standaloneSessions: AuthClientSession[] = [];
    for (const session of remainingSessions) {
      if (session.proofKeyThumbprint) {
        const existing = groupedByProofKey.get(session.proofKeyThumbprint);
        if (existing) existing.push(session);
        else groupedByProofKey.set(session.proofKeyThumbprint, [session]);
      } else {
        standaloneSessions.push(session);
      }
    }

    const sessionGroups: ReadonlyArray<{
      readonly key: string;
      readonly sessions: ReadonlyArray<AuthClientSession>;
    }> = [
      ...Array.from(groupedByProofKey.entries(), ([proofKey, sessions]) => ({
        key: `${source.environmentId}:session-key:${proofKey}`,
        sessions,
      })),
      ...standaloneSessions.map((session) => ({
        key: `${source.environmentId}:session:${session.sessionId}`,
        sessions: [session] as const,
      })),
    ];

    for (const group of sessionGroups) {
      const representative = pickPrimaryClientSession(group.sessions);
      if (!representative) continue;
      const isCurrent = group.sessions.some((session) => session.current);
      const connected = group.sessions.some((session) => session.connected || session.current);
      const representativeClient = readAuthClientMetadata(representative);
      const deviceType = representativeClient?.deviceType ?? "unknown";
      const os = representativeClient?.os;
      const browser = representativeClient?.browser;
      const ipAddress = representativeClient?.ipAddress;
      const label =
        representativeClient?.label ??
        ([os, browser].filter(Boolean).join(" · ") || representative.subject);
      const deviceTypeLabel =
        deviceType !== "unknown" ? resolve(CLIENT_DEVICE_TYPE_LABELS[deviceType]) : null;
      const baseParts = uniqueMetadataParts([deviceTypeLabel, os, browser], label);
      const metadataParts =
        baseParts.length > 0 ? baseParts : uniqueMetadataParts([ipAddress], label);
      const workspaceProfileId =
        representative.workspaceProfileId !== undefined ? representative.workspaceProfileId : null;

      targets.push({
        key: group.key,
        environmentId: source.environmentId,
        environmentLabel: source.environmentLabel,
        label,
        metadataParts,
        deviceType,
        isCurrent,
        connected,
        isConnectDevice: false,
        workspaceProfileId,
        environmentDefaultWorkspaceId: source.defaultWorkspaceId,
        writable: source.writable,
        mutation: {
          kind: "clientSession",
          sessionId: representative.sessionId,
        },
      });
    }
  }

  return [...targets].sort(
    (left, right) =>
      Number(right.isCurrent) - Number(left.isCurrent) ||
      Number(right.connected) - Number(left.connected) ||
      left.label.localeCompare(right.label, undefined, { sensitivity: "base" }) ||
      left.environmentLabel.localeCompare(right.environmentLabel, undefined, {
        sensitivity: "base",
      }) ||
      left.key.localeCompare(right.key),
  );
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

function isMultiWorkspaceSnapshot(settings: WorkspaceSyncSettingsSnapshot): boolean {
  const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
  const concrete = getConcreteWorkspaceProfiles(normalized.workspaces);
  if (concrete.length > 1) return true;
  const sole = concrete[0];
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
  const concrete = getConcreteWorkspaceProfiles(normalized.workspaces);
  const topLevelViews = normalizeThreadViews(settings.threadViews ?? []);
  const topLevelDeferrals = normalizeMailboxQueueDeferrals(settings.mailboxQueueDeferrals ?? []);
  const wsUpdatedAt = settings.workspacesUpdatedAt ?? "";
  const viewsNewerThanWorkspaces =
    concrete.length === 1 &&
    typeof settings.threadViewsUpdatedAt === "string" &&
    settings.threadViewsUpdatedAt > wsUpdatedAt;
  const deferralsNewerThanWorkspaces =
    concrete.length === 1 &&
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

function hasCustomWorkspaceState(settings: WorkspaceSyncSettingsSnapshot): boolean {
  const { workspaces } = hydrateNormalizedWorkspaces(settings);
  const concrete = getConcreteWorkspaceProfiles(workspaces);
  if (concrete.length > 1) return true;
  const sole = concrete[0];
  const everything = workspaces.find((ws) => isEverythingWorkspaceId(ws.id));
  const everythingCustomized =
    everything !== undefined &&
    (everything.threadViews.length > 0 ||
      everything.mailboxQueueDeferrals.length > 0 ||
      (everything.defaultViewPinnedThreadKeys?.length ?? 0) > 0 ||
      Object.keys(everything.defaultViewGroups ?? {}).length > 0);
  if (!sole) return everythingCustomized;
  return (
    everythingCustomized ||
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

function canonicalWorkspaceProfilesSignature(
  workspaces: ReadonlyArray<T3WorkspaceProfile>,
): string {
  return JSON.stringify(canonicalWorkspaceEntriesForSignature(workspaces));
}

interface ConvergedWorkspacesState {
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
      workspaces: [DEFAULT_WORKSPACE_PROFILE, EVERYTHING_WORKSPACE_PROFILE],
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

/** Builds a replication patch preserving the target environment's `defaultWorkspaceId` and vanilla view slices. */
function buildWorkspaceSettingsPatchForEnvironment(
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

interface PlannedWorkspaceSyncWrite {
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

export interface WorkspaceAffinityThreadNode {
  readonly id: ThreadId;
  readonly environmentId?: EnvironmentId | undefined;
  readonly lineage?: OrchestrationV2ThreadShell["lineage"] | undefined;
  readonly delegatedFrom?: OrchestrationV2ThreadShell["delegatedFrom"] | null | undefined;
  readonly archivedAt?: string | null | undefined;
  readonly settledOverride?: "settled" | "active" | null | undefined;
}

interface ResolvedWorkspaceAffinityOwner<
  T extends WorkspaceAffinityThreadNode = WorkspaceAffinityThreadNode,
> {
  readonly environmentId: EnvironmentId | undefined;
  readonly threadId: ThreadId;
  readonly ownerThread: T | null;
  readonly isSubthread: boolean;
}

/**
 * True when `thread` is a non-listed subthread (subagent, remote delegate, side chat, workflow
 * step, postbox base/triage thread) that never owns independent workspace affinity.
 */
export function isSubthreadWithoutWorkspaceAffinity(
  thread: Pick<WorkspaceAffinityThreadNode, "lineage" | "delegatedFrom"> | null | undefined,
): boolean {
  if (thread == null) return false;
  if (thread.delegatedFrom != null) return true;
  return thread.lineage !== undefined && !isListedThreadLineage(thread.lineage);
}

/**
 * Resolves the owning top-level thread whose workspace affinity governs `thread`.
 * Subthreads walk `parentThreadId` (with cycle guard and `rootThreadId` fallback) to the nearest listed ancestor.
 */
export function resolveWorkspaceAffinityOwner<T extends WorkspaceAffinityThreadNode>(
  thread: T,
  options?: {
    readonly findThread?: (ref: {
      readonly environmentId?: EnvironmentId | undefined;
      readonly threadId: ThreadId;
    }) => T | null | undefined;
    readonly hasStatesForThread?: (ref: {
      readonly environmentId?: EnvironmentId | undefined;
      readonly threadId: ThreadId;
    }) => boolean;
  },
): ResolvedWorkspaceAffinityOwner<T> {
  const findThread = options?.findThread;
  const hasStatesForThread = options?.hasStatesForThread;

  if (thread.lineage === undefined && thread.delegatedFrom == null) {
    const hydrated = findThread?.({ environmentId: thread.environmentId, threadId: thread.id });
    if (hydrated != null && (hydrated.lineage !== undefined || hydrated.delegatedFrom != null)) {
      return resolveWorkspaceAffinityOwner(hydrated, options);
    }
    return {
      environmentId: thread.environmentId,
      threadId: thread.id,
      ownerThread: thread,
      isSubthread: false,
    };
  }

  if (
    thread.delegatedFrom == null &&
    thread.lineage !== undefined &&
    isListedThreadLineage(thread.lineage)
  ) {
    return {
      environmentId: thread.environmentId,
      threadId: thread.id,
      ownerThread: thread,
      isSubthread: false,
    };
  }

  const visited = new Set<string>();
  let current: T = thread;
  let currentEnvId = thread.environmentId;

  while (true) {
    const visitKey = `${currentEnvId ?? ""}:${current.id}`;
    if (visited.has(visitKey)) {
      return {
        environmentId: currentEnvId,
        threadId: current.id,
        ownerThread: null,
        isSubthread: true,
      };
    }
    visited.add(visitKey);

    const lineage = current.lineage;
    if (current.delegatedFrom == null && lineage !== undefined && isListedThreadLineage(lineage)) {
      return {
        environmentId: currentEnvId,
        threadId: current.id,
        ownerThread: current,
        isSubthread: true,
      };
    }

    const parentId = lineage?.parentThreadId ?? null;
    const rootId = lineage?.rootThreadId;

    if (parentId !== null) {
      const parent = findThread?.({ environmentId: currentEnvId, threadId: parentId });
      if (parent != null) {
        current = parent;
        currentEnvId = parent.environmentId ?? currentEnvId;
        continue;
      }
      if (
        hasStatesForThread !== undefined &&
        hasStatesForThread({ environmentId: currentEnvId, threadId: parentId })
      ) {
        return {
          environmentId: currentEnvId,
          threadId: parentId,
          ownerThread: null,
          isSubthread: true,
        };
      }
    }

    if (rootId !== undefined && rootId !== current.id) {
      const root = findThread?.({ environmentId: currentEnvId, threadId: rootId });
      if (root != null) {
        current = root;
        currentEnvId = root.environmentId ?? currentEnvId;
        continue;
      }
      return {
        environmentId: currentEnvId,
        threadId: rootId,
        ownerThread: null,
        isSubthread: true,
      };
    }

    if (current.delegatedFrom != null) {
      const remoteFrom = current.delegatedFrom;
      const remoteParent = findThread?.({
        environmentId: remoteFrom.environmentId,
        threadId: remoteFrom.threadId,
      });
      if (remoteParent != null) {
        current = remoteParent;
        currentEnvId = remoteParent.environmentId ?? remoteFrom.environmentId;
        continue;
      }
      return {
        environmentId: remoteFrom.environmentId,
        threadId: remoteFrom.threadId,
        ownerThread: null,
        isSubthread: true,
      };
    }

    if (parentId !== null) {
      return {
        environmentId: currentEnvId,
        threadId: parentId,
        ownerThread: null,
        isSubthread: true,
      };
    }

    return {
      environmentId: currentEnvId,
      threadId: current.id,
      ownerThread: null,
      isSubthread: true,
    };
  }
}

export type ThreadWorkspacePlacement = "active" | "settled" | "otherWorkspaces" | "archived";

/** Classifies a thread for the active workspace without falsely hiding rows while `statesLoaded === false`. */
export function resolveThreadWorkspacePlacement(input: {
  readonly activeWorkspaceId: T3WorkspaceProfileId;
  readonly workspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id">>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly statesLoaded?: boolean | undefined;
  readonly threadArchivedAt?: string | null | undefined;
  readonly threadSettledOverride?: "settled" | "active" | null | undefined;
}): ThreadWorkspacePlacement {
  if ((input.threadArchivedAt ?? null) !== null) return "archived";
  const concrete = getConcreteWorkspaceProfiles(input.workspaces);
  const concreteIds = new Set(concrete.map((ws) => ws.id));
  const defaultConcreteId = resolveDefaultConcreteWorkspaceId(concrete, input.defaultWorkspaceId);
  const concreteStates = input.statesForThread.filter((entry) =>
    concreteIds.has(entry.workspaceId),
  );
  if (concreteStates.length > 0 && concreteStates.every((entry) => entry.archivedAt !== null)) {
    return "archived";
  }
  const memberRows = concreteStates.filter((entry) => entry.archivedAt === null);

  if (memberRows.length === 0) {
    if (input.statesLoaded === false) {
      return input.threadSettledOverride === "settled" ? "settled" : "active";
    }
    if (isEverythingWorkspaceId(input.activeWorkspaceId)) {
      return input.threadSettledOverride === "settled" ? "settled" : "active";
    }
    if (input.activeWorkspaceId === defaultConcreteId) {
      return input.threadSettledOverride === "settled" ? "settled" : "active";
    }
    return "otherWorkspaces";
  }

  const globallySettled =
    input.threadSettledOverride === "settled" || memberRows.every((row) => row.settledAt !== null);
  if (isEverythingWorkspaceId(input.activeWorkspaceId)) {
    return globallySettled ? "settled" : "active";
  }

  const ownRow = memberRows.find((row) => row.workspaceId === input.activeWorkspaceId);
  if (ownRow === undefined) {
    return "otherWorkspaces";
  }
  if (globallySettled) {
    return "settled";
  }
  if (ownRow.settledAt === null) {
    return "active";
  }
  return "otherWorkspaces";
}

export function isThreadSeenByWorkspace(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly statesLoaded?: boolean | undefined;
}): boolean {
  if (isEverythingWorkspaceId(input.workspaceId)) return true;
  const concreteStates = input.statesForThread.filter(
    (entry) => !isEverythingWorkspaceId(entry.workspaceId),
  );
  if (concreteStates.length === 0) {
    if (input.statesLoaded === false) return true;
    return input.workspaceId === input.defaultWorkspaceId;
  }
  return concreteStates.some((entry) => entry.workspaceId === input.workspaceId);
}

export function isThreadVisibleInWorkspace(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly statesLoaded?: boolean | undefined;
  readonly archivedAt?: string | null | undefined;
  readonly workspaces?: ReadonlyArray<Pick<T3WorkspaceProfile, "id">> | undefined;
}): boolean {
  if ((input.archivedAt ?? null) !== null) return false;
  const concreteStates = input.statesForThread.filter(
    (entry) => !isEverythingWorkspaceId(entry.workspaceId),
  );
  if (isEverythingWorkspaceId(input.workspaceId)) {
    return concreteStates.length === 0 || concreteStates.some((entry) => entry.archivedAt === null);
  }
  if (concreteStates.length === 0) {
    if (input.statesLoaded === false) return true;
    const defaultConcreteId = input.workspaces
      ? resolveDefaultConcreteWorkspaceId(input.workspaces, input.defaultWorkspaceId)
      : input.defaultWorkspaceId;
    return input.workspaceId === defaultConcreteId;
  }
  const own = concreteStates.find((entry) => entry.workspaceId === input.workspaceId);
  return own !== undefined && own.archivedAt === null;
}

export function resolveThreadVisibleWorkspaceIds(input: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly archivedAt?: string | null | undefined;
}): ReadonlySet<T3WorkspaceProfileId> {
  const visible = new Set<T3WorkspaceProfileId>();
  const concrete = getConcreteWorkspaceProfiles(input.workspaces);
  const concreteIds = new Set(concrete.map((ws) => ws.id));
  const defaultConcreteId = resolveDefaultConcreteWorkspaceId(concrete, input.defaultWorkspaceId);
  const concreteStates = input.statesForThread.filter((entry) =>
    concreteIds.has(entry.workspaceId),
  );
  if (concreteStates.length === 0) {
    if ((input.archivedAt ?? null) === null && concreteIds.has(defaultConcreteId)) {
      visible.add(defaultConcreteId);
    }
    return visible;
  }
  for (const entry of concreteStates) {
    if (entry.archivedAt === null) {
      visible.add(entry.workspaceId);
    }
  }
  return visible;
}

/**
 * True when archiving this thread should be labeled `"Archive everywhere"` because it is still
 * active/visible in at least one other concrete workspace (and not already globally settled).
 */
export function shouldLabelArchiveEverywhere(input: {
  readonly activeWorkspaceId: T3WorkspaceProfileId;
  readonly workspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id">>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly statesLoaded?: boolean | undefined;
  readonly threadArchivedAt?: string | null | undefined;
  readonly threadSettledOverride?: "settled" | "active" | null | undefined;
  readonly isSubthread?: boolean | undefined;
}): boolean {
  if (input.isSubthread === true) return false;
  if (isEverythingWorkspaceId(input.activeWorkspaceId)) return false;
  const concrete = getConcreteWorkspaceProfiles(input.workspaces);
  if (concrete.length <= 1) return false;
  if (input.statesLoaded === false) return false;
  if ((input.threadArchivedAt ?? null) !== null) return false;
  const concreteIds = new Set(concrete.map((ws) => ws.id));
  const activeRows = input.statesForThread.filter(
    (entry) => concreteIds.has(entry.workspaceId) && entry.archivedAt === null,
  );
  if (activeRows.length === 0) {
    if (input.threadSettledOverride === "settled") return false;
    const defaultConcreteId = resolveDefaultConcreteWorkspaceId(concrete, input.defaultWorkspaceId);
    return defaultConcreteId !== input.activeWorkspaceId;
  }
  if (
    input.threadSettledOverride === "settled" ||
    activeRows.every((row) => row.settledAt !== null)
  ) {
    return false;
  }
  return activeRows.some((row) => row.workspaceId !== input.activeWorkspaceId);
}

/** Counts unsettled non-archived threads owned by `workspaceId` across connected environments. */
export function countUnsettledThreadsInWorkspace(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly statesByEnvironment: ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>;
}): number {
  if (isEverythingWorkspaceId(input.workspaceId)) return 0;
  let count = 0;
  for (const envStates of input.statesByEnvironment.values()) {
    for (const entries of envStates.statesByThreadId.values()) {
      const row = entries.find((entry) => entry.workspaceId === input.workspaceId);
      if (row && row.archivedAt === null && row.settledAt === null) {
        count += 1;
      }
    }
  }
  return count;
}

function resolveThreadOwnerWorkspaceIds(input: {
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
 * Resolves the originating/latest sender workspace (`lastSentAt` descending, falling back to
 * earliest `seenAt` or default concrete workspace for legacy threads).
 */
export function resolveThreadOriginWorkspace(input: {
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
}): { readonly id: T3WorkspaceProfileId; readonly name: string } | null {
  const concrete = getConcreteWorkspaceProfiles(input.workspaces);
  const workspaceById = new Map(concrete.map((ws) => [ws.id, ws] as const));
  const activeStates = input.statesForThread.filter((entry) =>
    workspaceById.has(entry.workspaceId),
  );

  if (activeStates.length === 0) {
    const defaultConcreteId = resolveDefaultConcreteWorkspaceId(concrete, input.defaultWorkspaceId);
    const fallback = workspaceById.get(defaultConcreteId) ?? concrete[0];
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

type WorkspaceProfileNameValidationError = "required" | "duplicate";

/** Validates a workspace name against non-empty and case-insensitive uniqueness constraints. */
export function validateWorkspaceProfileName(
  name: string,
  existingWorkspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id" | "name">>,
  editingWorkspaceId?: T3WorkspaceProfileId | null,
): WorkspaceProfileNameValidationError | null {
  const sanitized = sanitizeWorkspaceProfileName(name);
  if (sanitized.length === 0) return "required";
  const lower = sanitized.toLocaleLowerCase();
  if (lower === EVERYTHING_WORKSPACE_PROFILE.name.toLocaleLowerCase()) {
    return "duplicate";
  }
  const duplicate = existingWorkspaces.some(
    (workspace) =>
      workspace.id !== editingWorkspaceId && workspace.name.trim().toLocaleLowerCase() === lower,
  );
  return duplicate ? "duplicate" : null;
}

export const CLIENT_WORKSPACE_FALLBACK_MENU_ID = "__fallback__";

export function resolveClientWorkspaceSelection<
  T extends Pick<T3WorkspaceProfile, "id" | "name">,
>(input: {
  readonly workspaces: ReadonlyArray<T>;
  readonly target: Pick<
    ClientWorkspaceAssignmentTarget,
    "workspaceProfileId" | "environmentDefaultWorkspaceId"
  >;
}): {
  readonly assignedWorkspace: T | null;
  readonly fallbackWorkspace: T | null;
} {
  const assignedWorkspace =
    input.target.workspaceProfileId !== null
      ? (input.workspaces.find((workspace) => workspace.id === input.target.workspaceProfileId) ??
        null)
      : null;
  const fallbackWorkspace =
    input.workspaces.find(
      (workspace) => workspace.id === input.target.environmentDefaultWorkspaceId,
    ) ??
    input.workspaces[0] ??
    null;
  return { assignedWorkspace, fallbackWorkspace };
}

export function resolveClientWorkspaceMenuSelection(
  actionId: string,
  workspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id">>,
): T3WorkspaceProfileId | null | undefined {
  if (actionId === CLIENT_WORKSPACE_FALLBACK_MENU_ID) {
    return null;
  }
  return workspaces.find((workspace) => workspace.id === actionId)?.id;
}

export function workspaceNameValidationMessage(
  name: string,
  existingWorkspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id" | "name">>,
  editingWorkspaceId: T3WorkspaceProfileId | null = null,
  resolve: M = mSource,
): string | null {
  const error = validateWorkspaceProfileName(name, existingWorkspaces, editingWorkspaceId);
  if (error === "required") {
    return resolve(msg("Workspace name is required."));
  }
  if (error === "duplicate") {
    return resolve(msg("A workspace with that name already exists."));
  }
  return null;
}

export function collectDefaultWorkspaceIds(
  fallbackDefaultWorkspaceId: T3WorkspaceProfileId,
  environmentDefaults: ReadonlyArray<{ readonly defaultWorkspaceId: T3WorkspaceProfileId }>,
): ReadonlySet<T3WorkspaceProfileId> {
  const ids = new Set<T3WorkspaceProfileId>([fallbackDefaultWorkspaceId]);
  for (const entry of environmentDefaults) {
    ids.add(entry.defaultWorkspaceId);
  }
  return ids;
}

export function resolveWorkspaceRenameSubmission(
  input: {
    readonly workspace: Pick<T3WorkspaceProfile, "id" | "name">;
    readonly nextName: string;
    readonly existingWorkspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id" | "name">>;
  },
  resolve: M = mSource,
):
  | { readonly action: "commit"; readonly name: string }
  | { readonly action: "noop" }
  | { readonly action: "error"; readonly message: string } {
  if (isEverythingWorkspaceId(input.workspace.id)) {
    return { action: "noop" };
  }
  const errorMessage = workspaceNameValidationMessage(
    input.nextName,
    input.existingWorkspaces,
    input.workspace.id,
    resolve,
  );
  if (errorMessage !== null) {
    return { action: "error", message: errorMessage };
  }
  const sanitized = sanitizeWorkspaceProfileName(input.nextName);
  if (sanitized === input.workspace.name.trim()) {
    return { action: "noop" };
  }
  return { action: "commit", name: sanitized };
}

/** Guards against deleting the built-in Everything workspace, the last concrete workspace, or a protected default. */
export function canDeleteWorkspaceProfile(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly workspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id">>;
  readonly defaultWorkspaceIds?:
    | ReadonlySet<T3WorkspaceProfileId>
    | ReadonlyArray<T3WorkspaceProfileId>
    | undefined;
}): boolean {
  if (isEverythingWorkspaceId(input.workspaceId)) return false;
  const concrete = getConcreteWorkspaceProfiles(input.workspaces);
  if (concrete.length <= 1) return false;
  if (!concrete.some((workspace) => workspace.id === input.workspaceId)) return false;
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
 * Builds the concrete workspace visibility entries for a thread's "Show in workspace" menu.
 * Returns an empty array when only one concrete workspace exists.
 */
export function buildThreadWorkspaceVisibilityEntries(input: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  readonly archivedAt?: string | null | undefined;
  readonly isSubthread?: boolean | undefined;
}): ReadonlyArray<ThreadWorkspaceVisibilityEntry> {
  if (input.isSubthread === true) return [];
  const concrete = getConcreteWorkspaceProfiles(input.workspaces);
  if (concrete.length <= 1) return [];
  const visibleIds = resolveThreadVisibleWorkspaceIds(input);
  const visibleCount = visibleIds.size;
  return concrete.map((workspace) => {
    const visible = visibleIds.has(workspace.id);
    return {
      id: workspace.id,
      name: workspace.name,
      visible,
      disabled: visible && visibleCount <= 1,
    };
  });
}

interface BulkThreadWorkspaceVisibilityTarget {
  readonly visibleWorkspaceIds: ReadonlySet<T3WorkspaceProfileId>;
}

/** Checked when every target is visible; disabled when unchecking would leave all targets with none. */
export function buildBulkThreadWorkspaceVisibilityEntries(input: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly targets: ReadonlyArray<BulkThreadWorkspaceVisibilityTarget>;
}): ReadonlyArray<ThreadWorkspaceVisibilityEntry> {
  const concrete = getConcreteWorkspaceProfiles(input.workspaces);
  if (concrete.length <= 1 || input.targets.length === 0) return [];
  return concrete.map((workspace) => {
    const allVisible = input.targets.every((target) =>
      target.visibleWorkspaceIds.has(workspace.id),
    );
    const canHideAny = input.targets.some(
      (target) =>
        target.visibleWorkspaceIds.has(workspace.id) && target.visibleWorkspaceIds.size > 1,
    );
    return {
      id: workspace.id,
      name: workspace.name,
      visible: allVisible,
      disabled: allVisible && !canHideAny,
    };
  });
}

/**
 * Plans which selected threads should change when toggling a workspace in multi-select
 * "Show in workspace". Never hides a thread whose only visible workspace is `workspaceId`.
 */
export function planBulkThreadWorkspaceVisibilityChange<T>(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly items: ReadonlyArray<{
    readonly item: T;
    readonly visibleWorkspaceIds: ReadonlySet<T3WorkspaceProfileId>;
  }>;
}): { readonly visible: boolean; readonly targets: ReadonlyArray<T> } {
  if (input.items.length === 0) return { visible: true, targets: [] };
  const allVisible = input.items.every((entry) => entry.visibleWorkspaceIds.has(input.workspaceId));
  if (allVisible) {
    return {
      visible: false,
      targets: input.items
        .filter(
          (entry) =>
            entry.visibleWorkspaceIds.has(input.workspaceId) && entry.visibleWorkspaceIds.size > 1,
        )
        .map((entry) => entry.item),
    };
  }
  return {
    visible: true,
    targets: input.items
      .filter((entry) => !entry.visibleWorkspaceIds.has(input.workspaceId))
      .map((entry) => entry.item),
  };
}

/** Active concrete workspace to stamp as `sentFromWorkspaceId`, or null when hiding/self-targeting/Everything. */
export function resolveExplicitSendSourceWorkspaceId(input: {
  readonly activeWorkspaceId: T3WorkspaceProfileId;
  readonly targetWorkspaceId: T3WorkspaceProfileId;
  readonly visible: boolean;
}): T3WorkspaceProfileId | null {
  if (!input.visible) return null;
  if (isEverythingWorkspaceId(input.activeWorkspaceId)) return null;
  if (isEverythingWorkspaceId(input.targetWorkspaceId)) return null;
  if (input.activeWorkspaceId === input.targetWorkspaceId) return null;
  return input.activeWorkspaceId;
}

/**
 * Stable key identifying an unread explicit workspace send targeting `activeWorkspaceId`,
 * or null when no unread explicit send is active on this workspace.
 */
export function resolveActiveWorkspaceSentFromKey(input: {
  readonly activeWorkspaceId: T3WorkspaceProfileId;
  readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
}): string | null {
  if (isEverythingWorkspaceId(input.activeWorkspaceId)) return null;
  const activeRow = input.statesForThread.find(
    (entry) => entry.workspaceId === input.activeWorkspaceId,
  );
  if (!activeRow || activeRow.archivedAt !== null || activeRow.settledAt !== null) {
    return null;
  }
  const senderId = activeRow.sentFromWorkspaceId;
  if (!senderId || isEverythingWorkspaceId(senderId) || senderId === input.activeWorkspaceId) {
    return null;
  }
  return `${input.activeWorkspaceId}:${senderId}`;
}

/**
 * Resolves `"Sent from <Name>"` only when the active concrete workspace has an active
 * (non-settled, non-archived) row explicitly sent from another concrete workspace.
 */
export function resolveThreadRowSentFromLabel(
  input: {
    readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
    readonly activeWorkspaceId: T3WorkspaceProfileId;
    readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
  },
  resolve: M = mSource,
): string | null {
  if (isEverythingWorkspaceId(input.activeWorkspaceId)) return null;
  const concrete = getConcreteWorkspaceProfiles(input.workspaces);
  if (concrete.length <= 1) return null;
  const activeRow = input.statesForThread.find(
    (entry) => entry.workspaceId === input.activeWorkspaceId,
  );
  if (!activeRow || activeRow.archivedAt !== null || activeRow.settledAt !== null) {
    return null;
  }
  const senderId = activeRow.sentFromWorkspaceId;
  if (!senderId || isEverythingWorkspaceId(senderId) || senderId === input.activeWorkspaceId) {
    return null;
  }
  const sender = concrete.find((ws) => ws.id === senderId);
  if (!sender) return null;
  return formatSentFromWorkspaceLabel(sender.name, resolve);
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
  readonly lineage?: OrchestrationV2ThreadShell["lineage"] | undefined;
  readonly delegatedFrom?: OrchestrationV2ThreadShell["delegatedFrom"] | null | undefined;
  readonly pinnedAt?: string | null | undefined;
  readonly pinOrderKey?: string | null | undefined;
  readonly group?: ThreadGroup | null | undefined;
  readonly latestRun?: { readonly completedAt?: string | null | undefined } | null | undefined;
}

/**
 * Projects a thread shell for the active workspace (non-member/partially-settled rows stay
 * unarchived for `"Other Workspaces"`; subthreads keep global state).
 */
export function projectThreadShellForWorkspace<T extends ProjectableWorkspaceThreadShell>(
  thread: T,
  input: {
    readonly activeWorkspace: T3WorkspaceProfile;
    readonly workspaces?: ReadonlyArray<Pick<T3WorkspaceProfile, "id">> | undefined;
    readonly defaultWorkspaceId: T3WorkspaceProfileId;
    readonly statesForThread: ReadonlyArray<ThreadWorkspaceStateEntry>;
    readonly statesLoaded?: boolean | undefined;
  },
): T {
  if (isSubthreadWithoutWorkspaceAffinity(thread)) {
    return thread;
  }
  const { activeWorkspace, defaultWorkspaceId, statesForThread } = input;
  const workspaces = input.workspaces ?? [activeWorkspace];
  const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
  const placement = resolveThreadWorkspacePlacement({
    activeWorkspaceId: activeWorkspace.id,
    workspaces,
    defaultWorkspaceId,
    statesForThread,
    statesLoaded: input.statesLoaded,
    threadArchivedAt: thread.archivedAt,
    threadSettledOverride: thread.settledOverride,
  });

  const concreteIds = new Set(getConcreteWorkspaceProfiles(workspaces).map((ws) => ws.id));
  const concreteStates = statesForThread.filter((entry) => concreteIds.has(entry.workspaceId));
  const memberRows = concreteStates.filter((entry) => entry.archivedAt === null);

  if (placement === "archived") {
    const latestArchivedAt = concreteStates.reduce<string | null>(
      (latest, entry) =>
        entry.archivedAt !== null && (latest === null || entry.archivedAt > latest)
          ? entry.archivedAt
          : latest,
      null,
    );
    return {
      ...thread,
      archivedAt: thread.archivedAt ?? latestArchivedAt ?? thread.updatedAt,
      pinnedAt: null,
      pinOrderKey: null,
      group: null,
    };
  }

  if (placement === "otherWorkspaces") {
    const globallySettled =
      thread.settledOverride === "settled" ||
      (memberRows.length > 0 && memberRows.every((row) => row.settledAt !== null));
    const latestSettledAt = globallySettled
      ? memberRows.reduce<string | null>(
          (latest, entry) =>
            entry.settledAt !== null && (latest === null || entry.settledAt > latest)
              ? entry.settledAt
              : latest,
          null,
        )
      : null;
    return {
      ...thread,
      archivedAt: null,
      settledOverride: globallySettled ? "settled" : null,
      settledAt: globallySettled ? (latestSettledAt ?? thread.settledAt) : null,
      pinnedAt: null,
      pinOrderKey: null,
      group: null,
    };
  }

  if (isEverythingWorkspaceId(activeWorkspace.id)) {
    const isSettled = placement === "settled";
    const latestSettledAt = isSettled
      ? memberRows.reduce<string | null>(
          (latest, entry) =>
            entry.settledAt !== null && (latest === null || entry.settledAt > latest)
              ? entry.settledAt
              : latest,
          null,
        )
      : null;
    let pinnedAt: string | null = thread.pinnedAt ?? null;
    if (activeWorkspace.defaultViewPinnedThreadKeys !== undefined) {
      pinnedAt = activeWorkspace.defaultViewPinnedThreadKeys.includes(key)
        ? (pinnedAt ?? thread.updatedAt)
        : null;
    }
    let group = thread.group ?? null;
    if (activeWorkspace.defaultViewGroups !== undefined) {
      group = activeWorkspace.defaultViewGroups[key] ?? null;
    }
    return {
      ...thread,
      settledOverride: isSettled ? "settled" : null,
      settledAt: isSettled ? (latestSettledAt ?? thread.settledAt) : null,
      archivedAt: null,
      pinnedAt: isSettled ? null : pinnedAt,
      pinOrderKey: !isSettled && pinnedAt !== null ? (thread.pinOrderKey ?? null) : null,
      group,
    };
  }

  const ownState = memberRows.find((entry) => entry.workspaceId === activeWorkspace.id);
  if (!ownState) {
    const pinnedKeys = activeWorkspace.defaultViewPinnedThreadKeys;
    const defaultGroups = activeWorkspace.defaultViewGroups;
    if (pinnedKeys === undefined && defaultGroups === undefined) {
      return thread;
    }
    const isSettled = placement === "settled";
    const isPinned =
      !isSettled &&
      (pinnedKeys !== undefined
        ? pinnedKeys.includes(key)
        : thread.pinnedAt !== null && thread.pinnedAt !== undefined);
    const nextGroup =
      defaultGroups !== undefined ? (defaultGroups[key] ?? null) : (thread.group ?? null);
    return {
      ...thread,
      pinnedAt: isPinned ? (thread.pinnedAt ?? thread.updatedAt) : null,
      pinOrderKey: isPinned ? (thread.pinOrderKey ?? null) : null,
      group: nextGroup,
    };
  }

  const isSettled = placement === "settled";
  let pinnedAt: string | null = isSettled ? null : ownState.pinnedAt;
  if (!isSettled && activeWorkspace.defaultViewPinnedThreadKeys !== undefined) {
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
    settledAt: isSettled ? (ownState.settledAt ?? thread.settledAt) : null,
    archivedAt: null,
    pinnedAt,
    pinOrderKey: pinnedAt !== null ? (thread.pinOrderKey ?? null) : null,
    group,
  };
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
        const filtered = entries
          .filter((entry) => entry.workspaceId !== event.workspaceId)
          .map((entry) =>
            entry.sentFromWorkspaceId === event.workspaceId
              ? { ...entry, sentFromWorkspaceId: null }
              : entry,
          );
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
  const statesSubscription = createEnvironmentSubscriptionAtomFamily(runtime, {
    label: "environment-data:subscriptions:workspace-profiles:thread-states",
    subscribe: (_input, environmentId) =>
      subscribe(
        WS_METHODS.workspaceProfilesSubscribeThreadStates,
        {},
        {
          onDefect: (cause) =>
            Effect.logWarning(
              "Workspace thread states subscription hit a defect; waiting for reconnect.",
              { cause: Cause.pretty(cause) },
            ),
          onExpectedFailure: (cause) =>
            Effect.logWarning("Workspace thread states subscription failed; retrying.", {
              cause: Cause.pretty(cause),
            }),
          retryExpectedFailureAfter: Duration.seconds(2),
        },
      ).pipe(
        Stream.scan(
          () => EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
          (current, event) => {
            const pruned = reconcileOptimisticThreadWorkspaceStates(environmentId, event);
            const next = applyWorkspaceThreadStateStreamEvent(current, event);
            return pruned && next === current ? { ...next } : next;
          },
        ),
      ),
  });

  const statesResultAtom = Atom.family((environmentId: EnvironmentId) =>
    statesSubscription({ environmentId, input: {} }),
  );

  const optimisticVersionAtom = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get) => {
      let version = 0;
      get.addFinalizer(
        subscribeOptimisticThreadWorkspaceRecords(environmentId, () => {
          version += 1;
          get.setSelf(version);
        }),
      );
      return version;
    }).pipe(Atom.withLabel(`workspace-profiles:optimistic-thread-states:${environmentId}`)),
  );

  const statesAtom = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get) => {
      get(optimisticVersionAtom(environmentId));
      const serverStates = AsyncResult.getOrElse(
        get(statesResultAtom(environmentId)),
        () => EMPTY_ENVIRONMENT_WORKSPACE_THREAD_STATES,
      );
      return mergeOptimisticThreadWorkspaceStates(
        serverStates,
        readOptimisticThreadWorkspaceRecords(environmentId),
      );
    }).pipe(Atom.withLabel(`workspace-profiles:thread-states:${environmentId}`)),
  );

  const visibilityHandlesByInput = new WeakMap<
    WorkspaceProfileSetThreadVisibilityInput,
    Array<OptimisticThreadWorkspaceHandle>
  >();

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
      onStart: ({ environmentId, input }) => {
        if (!input.visible || isEverythingWorkspaceId(input.workspaceId)) return;
        const handle = beginOptimisticThreadWorkspaceOwnership({
          environmentId,
          threadId: input.threadId,
          workspaceProfileId: input.workspaceId,
          kind: "activate",
          sentFromWorkspaceId: input.sentFromWorkspaceId ?? null,
        });
        const stack = visibilityHandlesByInput.get(input);
        if (stack) stack.push(handle);
        else visibilityHandlesByInput.set(input, [handle]);
      },
      onSettled: ({ input }, _registry, exit) =>
        Effect.sync(() => {
          const stack = visibilityHandlesByInput.get(input);
          const handle = stack?.pop();
          if (stack && stack.length === 0) {
            visibilityHandlesByInput.delete(input);
          }
          if (!handle) return;
          if (Exit.isSuccess(exit)) {
            handle.confirm();
          } else {
            handle.rollback();
          }
        }),
    }),
  };
}

type WorkspaceCommandOutcome<T> =
  | { readonly _tag: "Success"; readonly value: T }
  | { readonly _tag: "Failure" };

export interface WorkspaceEnvContext {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly activeWorkspace: T3WorkspaceProfile;
  readonly statesForEnv: EnvironmentWorkspaceThreadStates;
}

export interface WorkspaceProfileQueryHelpersInput {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly statesByEnvironment: ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>;
  readonly resolveEnvContext: (environmentId: EnvironmentId) => WorkspaceEnvContext;
  readonly lookupThreadShell: (ref: {
    readonly environmentId?: EnvironmentId | undefined;
    readonly threadId: ThreadId;
  }) => WorkspaceAffinityThreadNode | null;
}

/** Platform-agnostic query helpers shared by Web and Mobile workspace profile hooks. */
export function createWorkspaceProfileQueryHelpers(input: WorkspaceProfileQueryHelpersInput) {
  const {
    workspaces: syncedWorkspaces,
    statesByEnvironment,
    resolveEnvContext,
    lookupThreadShell,
  } = input;

  const resolveAffinity = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    > & {
      readonly archivedAt?: string | null | undefined;
      readonly settledOverride?: "settled" | "active" | null | undefined;
    },
  ) =>
    resolveWorkspaceAffinityOwner(thread, {
      findThread: lookupThreadShell,
      hasStatesForThread: (ref) =>
        ref.environmentId !== undefined &&
        (statesByEnvironment.get(ref.environmentId)?.statesByThreadId.get(ref.threadId)?.length ??
          0) > 0,
    });

  const resolveAffinityThreadRef = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ): ScopedThreadRef => {
    const owner = resolveAffinity(thread);
    return {
      environmentId: owner.environmentId ?? thread.environmentId,
      threadId: owner.threadId,
    };
  };

  const getEnvironmentDefaultWorkspaceId = (environmentId: EnvironmentId): T3WorkspaceProfileId =>
    resolveEnvContext(environmentId).defaultWorkspaceId;

  const getThreadStates = (
    environmentId: EnvironmentId,
    threadId: ThreadId,
  ): ReadonlyArray<ThreadWorkspaceStateEntry> => {
    const shell = lookupThreadShell({ environmentId, threadId });
    if (shell !== null) {
      const owner = resolveAffinity({
        environmentId,
        id: threadId,
        lineage: shell.lineage,
        delegatedFrom: shell.delegatedFrom,
      });
      const ownerEnvId = owner.environmentId ?? environmentId;
      return statesByEnvironment.get(ownerEnvId)?.statesByThreadId.get(owner.threadId) ?? [];
    }
    return statesByEnvironment.get(environmentId)?.statesByThreadId.get(threadId) ?? [];
  };

  const isThreadSeenByActiveWorkspace = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ): boolean => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { activeWorkspace, defaultWorkspaceId, statesForEnv } = resolveEnvContext(ownerEnvId);
    return isThreadSeenByWorkspace({
      workspaceId: activeWorkspace.id,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      statesLoaded: statesForEnv.loaded,
    });
  };

  const isThreadVisibleInActiveWorkspace = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
    >,
  ): boolean => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, activeWorkspace, defaultWorkspaceId, statesForEnv } =
      resolveEnvContext(ownerEnvId);
    return isThreadVisibleInWorkspace({
      workspaceId: activeWorkspace.id,
      defaultWorkspaceId,
      workspaces,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      archivedAt: owner.isSubthread ? (owner.ownerThread?.archivedAt ?? null) : thread.archivedAt,
      statesLoaded: statesForEnv.loaded,
    });
  };

  const getThreadPlacement = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "settledOverride" | "lineage" | "delegatedFrom"
    >,
  ): ThreadWorkspacePlacement => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, activeWorkspace, defaultWorkspaceId, statesForEnv } =
      resolveEnvContext(ownerEnvId);
    return resolveThreadWorkspacePlacement({
      activeWorkspaceId: activeWorkspace.id,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      threadArchivedAt: owner.isSubthread
        ? (owner.ownerThread?.archivedAt ?? null)
        : thread.archivedAt,
      threadSettledOverride: owner.isSubthread
        ? (owner.ownerThread?.settledOverride ?? null)
        : thread.settledOverride,
      statesLoaded: statesForEnv.loaded,
    });
  };

  const isThreadInOtherWorkspaces = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "settledOverride" | "lineage" | "delegatedFrom"
    >,
  ): boolean => getThreadPlacement(thread) === "otherWorkspaces";

  const getVisibleWorkspaceIds = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
    >,
  ): ReadonlySet<T3WorkspaceProfileId> => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(ownerEnvId);
    return resolveThreadVisibleWorkspaceIds({
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
      archivedAt: owner.isSubthread ? (owner.ownerThread?.archivedAt ?? null) : thread.archivedAt,
    });
  };

  const getThreadWorkspaceEntries = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
    >,
  ): ReadonlyArray<ThreadWorkspaceVisibilityEntry> => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) return [];
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(
      thread.environmentId,
    );
    return buildThreadWorkspaceVisibilityEntries({
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      archivedAt: thread.archivedAt,
    });
  };

  const getBulkThreadWorkspaceEntries = (
    threads: ReadonlyArray<
      Pick<
        ProjectableWorkspaceThreadShell,
        "environmentId" | "id" | "archivedAt" | "lineage" | "delegatedFrom"
      >
    >,
  ): ReadonlyArray<ThreadWorkspaceVisibilityEntry> =>
    buildBulkThreadWorkspaceVisibilityEntries({
      workspaces: syncedWorkspaces,
      targets: threads.map((thread) => ({
        visibleWorkspaceIds: getVisibleWorkspaceIds(thread),
      })),
    });

  const projectThreadForActiveWorkspace = <T extends ProjectableWorkspaceThreadShell>(
    thread: T,
  ): T => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) {
      return thread;
    }
    const { workspaces, activeWorkspace, defaultWorkspaceId, statesForEnv } = resolveEnvContext(
      thread.environmentId,
    );
    return projectThreadShellForWorkspace(thread, {
      activeWorkspace,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      statesLoaded: statesForEnv.loaded,
    });
  };

  const getOtherOwnerNames = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ): ReadonlyArray<string> => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, activeWorkspace, defaultWorkspaceId, statesForEnv } =
      resolveEnvContext(ownerEnvId);
    return resolveOtherOwnerWorkspaceNames({
      activeWorkspaceId: activeWorkspace.id,
      defaultWorkspaceId,
      workspaces,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
    });
  };

  const getThreadOriginWorkspace = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ): { readonly id: T3WorkspaceProfileId; readonly name: string } | null => {
    const owner = resolveAffinity(thread);
    const ownerEnvId = owner.environmentId ?? thread.environmentId;
    const { workspaces, defaultWorkspaceId, statesForEnv } = resolveEnvContext(ownerEnvId);
    return resolveThreadOriginWorkspace({
      defaultWorkspaceId,
      workspaces,
      statesForThread: statesForEnv.statesByThreadId.get(owner.threadId) ?? [],
    });
  };

  const getSentFromLabel = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    > & {
      readonly archivedAt?: string | null | undefined;
      readonly settledOverride?: "settled" | "active" | null | undefined;
    },
    resolve: M = mSource,
  ): string | null => {
    if (
      isSubthreadWithoutWorkspaceAffinity(thread) ||
      (thread.archivedAt ?? null) !== null ||
      thread.settledOverride === "settled"
    ) {
      return null;
    }
    const { workspaces, activeWorkspace, statesForEnv } = resolveEnvContext(thread.environmentId);
    return resolveThreadRowSentFromLabel(
      {
        workspaces,
        activeWorkspaceId: activeWorkspace.id,
        statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      },
      resolve,
    );
  };

  const shouldArchiveEverywhere = (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "archivedAt" | "settledOverride" | "lineage" | "delegatedFrom"
    >,
  ): boolean => {
    if (isSubthreadWithoutWorkspaceAffinity(thread)) return false;
    const { workspaces, activeWorkspace, defaultWorkspaceId, statesForEnv } = resolveEnvContext(
      thread.environmentId,
    );
    return shouldLabelArchiveEverywhere({
      activeWorkspaceId: activeWorkspace.id,
      workspaces,
      defaultWorkspaceId,
      statesForThread: statesForEnv.statesByThreadId.get(thread.id) ?? [],
      statesLoaded: statesForEnv.loaded,
      threadArchivedAt: thread.archivedAt,
      threadSettledOverride: thread.settledOverride,
    });
  };

  const countUnsettledThreads = (workspaceId: T3WorkspaceProfileId): number =>
    countUnsettledThreadsInWorkspace({ workspaceId, statesByEnvironment });

  return {
    resolveAffinityThreadRef,
    getEnvironmentDefaultWorkspaceId,
    getThreadStates,
    isThreadSeenByActiveWorkspace,
    isThreadVisibleInActiveWorkspace,
    getThreadPlacement,
    isThreadInOtherWorkspaces,
    getVisibleWorkspaceIds,
    getThreadWorkspaceEntries,
    getBulkThreadWorkspaceEntries,
    projectThreadForActiveWorkspace,
    getOtherOwnerNames,
    getThreadOriginWorkspace,
    getSentFromLabel,
    getRowSentFromLabel: getSentFromLabel,
    shouldArchiveEverywhere,
    countUnsettledThreads,
  };
}

/** Platform-agnostic mutation helpers shared by Web and Mobile workspace profile hooks. */
export function createWorkspaceProfileActions(input: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly activeWorkspace: T3WorkspaceProfile;
  readonly effectiveEnvironmentId?: EnvironmentId | null | undefined;
  readonly resolveMutationTargets: (
    explicitEnvironmentId?: EnvironmentId,
  ) => ReadonlyArray<EnvironmentId>;
  readonly lookupThreadShell: (ref: {
    readonly environmentId?: EnvironmentId | undefined;
    readonly threadId: ThreadId;
  }) => WorkspaceAffinityThreadNode | null;
  readonly resolveAffinityThreadRef: (
    thread: Pick<
      ProjectableWorkspaceThreadShell,
      "environmentId" | "id" | "lineage" | "delegatedFrom"
    >,
  ) => ScopedThreadRef;
  readonly commands: {
    readonly createWorkspace: (args: {
      readonly environmentId: EnvironmentId;
      readonly input: WorkspaceProfileCreateInput;
    }) => Promise<WorkspaceCommandOutcome<WorkspaceProfileCreateResult>>;
    readonly renameWorkspace: (args: {
      readonly environmentId: EnvironmentId;
      readonly input: WorkspaceProfileRenameInput;
    }) => Promise<WorkspaceCommandOutcome<WorkspaceProfileMutationResult>>;
    readonly deleteWorkspace: (args: {
      readonly environmentId: EnvironmentId;
      readonly input: WorkspaceProfileDeleteInput;
    }) => Promise<WorkspaceCommandOutcome<WorkspaceProfileMutationResult>>;
    readonly setDefaultWorkspace: (args: {
      readonly environmentId: EnvironmentId;
      readonly input: WorkspaceProfileSetDefaultInput;
    }) => Promise<WorkspaceCommandOutcome<WorkspaceProfileMutationResult>>;
    readonly setThreadVisibility: (args: {
      readonly environmentId: EnvironmentId;
      readonly input: WorkspaceProfileSetThreadVisibilityInput;
    }) => Promise<WorkspaceCommandOutcome<WorkspaceProfileSetThreadVisibilityResult>>;
  };
  readonly canDeleteWorkspace?: ((workspaceId: T3WorkspaceProfileId) => boolean) | undefined;
  readonly onWorkspacesMutated?: (
    workspaces: ReadonlyArray<T3WorkspaceProfile>,
    deletedActiveDefaultId?: T3WorkspaceProfileId,
  ) => void;
  readonly onDeletedActiveWorkspace?: (
    defaultWorkspaceId: T3WorkspaceProfileId,
  ) => Promise<void> | void;
}) {
  return {
    createWorkspace: async (args: {
      readonly name: string;
      readonly includeExistingThreads: boolean;
      readonly environmentId?: EnvironmentId;
    }): Promise<T3WorkspaceProfile | null> => {
      const targetIds = input.resolveMutationTargets(args.environmentId);
      if (targetIds.length === 0) return null;
      const cleanName = sanitizeWorkspaceProfileName(args.name);
      if (cleanName.length === 0) return null;
      const existingIds = new Set(input.workspaces.map((ws) => ws.id));
      const sharedId = createWorkspaceProfileId(cleanName, existingIds);
      const sourceWorkspace = input.activeWorkspace;
      const results = await Promise.all(
        targetIds.map((envId) =>
          input.commands.createWorkspace({
            environmentId: envId,
            input: {
              id: sharedId,
              name: cleanName,
              includeExistingThreads: args.includeExistingThreads,
              sourceWorkspaceId: sourceWorkspace.id,
              ...(args.includeExistingThreads
                ? {
                    initialThreadViews: sourceWorkspace.threadViews,
                    initialMailboxQueueDeferrals: sourceWorkspace.mailboxQueueDeferrals,
                    ...(sourceWorkspace.defaultViewPinnedThreadKeys !== undefined
                      ? {
                          initialDefaultViewPinnedThreadKeys:
                            sourceWorkspace.defaultViewPinnedThreadKeys,
                        }
                      : {}),
                    ...(sourceWorkspace.defaultViewGroups !== undefined
                      ? { initialDefaultViewGroups: sourceWorkspace.defaultViewGroups }
                      : {}),
                  }
                : {}),
            },
          }),
        ),
      );
      const firstSuccess = results.find((result) => result._tag === "Success");
      if (!firstSuccess) return null;
      input.onWorkspacesMutated?.(firstSuccess.value.workspaces);
      return firstSuccess.value.workspace;
    },

    renameWorkspace: async (args: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly name: string;
      readonly environmentId?: EnvironmentId;
    }): Promise<boolean> => {
      const targetIds = input.resolveMutationTargets(args.environmentId);
      if (targetIds.length === 0) return false;
      const cleanName = sanitizeWorkspaceProfileName(args.name);
      if (cleanName.length === 0) return false;
      const results = await Promise.all(
        targetIds.map((envId) =>
          input.commands.renameWorkspace({
            environmentId: envId,
            input: { workspaceId: args.workspaceId, name: cleanName },
          }),
        ),
      );
      const firstSuccess = results.find((result) => result._tag === "Success");
      if (!firstSuccess) return false;
      input.onWorkspacesMutated?.(firstSuccess.value.workspaces);
      return true;
    },

    deleteWorkspace: async (args: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly unsettledThreadsAction?: WorkspaceProfileDeleteUnsettledThreadsAction | undefined;
      readonly environmentId?: EnvironmentId;
    }): Promise<boolean> => {
      if (input.canDeleteWorkspace && !input.canDeleteWorkspace(args.workspaceId)) {
        return false;
      }
      const targetIds = input.resolveMutationTargets(args.environmentId);
      if (targetIds.length === 0) return false;
      const results = await Promise.all(
        targetIds.map((envId) =>
          input.commands.deleteWorkspace({
            environmentId: envId,
            input: {
              workspaceId: args.workspaceId,
              ...(args.unsettledThreadsAction !== undefined
                ? { unsettledThreadsAction: args.unsettledThreadsAction }
                : {}),
            },
          }),
        ),
      );
      const firstSuccess = results.find((result) => result._tag === "Success");
      if (!firstSuccess) return false;
      const deletedActive = input.activeWorkspace.id === args.workspaceId;
      input.onWorkspacesMutated?.(
        firstSuccess.value.workspaces,
        deletedActive ? firstSuccess.value.defaultWorkspaceId : undefined,
      );
      if (deletedActive && input.onDeletedActiveWorkspace) {
        await input.onDeletedActiveWorkspace(firstSuccess.value.defaultWorkspaceId);
      }
      return true;
    },

    setDefaultWorkspace: async (args: {
      readonly workspaceId: T3WorkspaceProfileId;
      readonly environmentId?: EnvironmentId;
    }): Promise<boolean> => {
      const envId = args.environmentId ?? input.effectiveEnvironmentId ?? null;
      if (!envId) return false;
      const result = await input.commands.setDefaultWorkspace({
        environmentId: envId,
        input: { workspaceId: args.workspaceId },
      });
      return result._tag === "Success";
    },

    setThreadVisibility: async (args: {
      readonly threadRef: ScopedThreadRef;
      readonly workspaceId: T3WorkspaceProfileId;
      readonly visible: boolean;
      readonly sentFromWorkspaceId?: T3WorkspaceProfileId | null | undefined;
    }): Promise<boolean> => {
      const shell = input.lookupThreadShell(args.threadRef);
      const targetRef =
        shell !== null && isSubthreadWithoutWorkspaceAffinity(shell)
          ? input.resolveAffinityThreadRef({
              environmentId: args.threadRef.environmentId,
              id: args.threadRef.threadId,
              lineage: shell.lineage,
              delegatedFrom: shell.delegatedFrom,
            })
          : args.threadRef;
      const result = await input.commands.setThreadVisibility({
        environmentId: targetRef.environmentId,
        input: {
          threadId: targetRef.threadId,
          workspaceId: args.workspaceId,
          visible: args.visible,
          ...(args.sentFromWorkspaceId !== undefined
            ? { sentFromWorkspaceId: args.sentFromWorkspaceId }
            : {}),
        },
      });
      return result._tag === "Success";
    },
  };
}

export interface SessionWorkspaceSyncRuntimeDeps {
  readonly registry: AtomRegistry.AtomRegistry;
  readonly activeEnvironmentIdsAtom: Atom.Atom<ReadonlyArray<EnvironmentId>>;
  readonly readWorkspaces: () => ReadonlyArray<Pick<T3WorkspaceProfile, "id">>;
  readonly sessionStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<AuthSessionState, unknown>>;
  readonly canReadAccess: (environmentId: EnvironmentId) => boolean;
  readonly accessChangesAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<AuthAccessStreamEvent, unknown>>;
  readonly onAdopt: (environmentId: EnvironmentId, workspaceId: T3WorkspaceProfileId) => void;
  readonly onObservedChange?:
    | ((
        environmentId: EnvironmentId,
        workspaceId: T3WorkspaceProfileId | null,
        details: { readonly adopted: boolean },
      ) => void)
    | undefined;
  readonly onSessionUpdate?: (() => void) | undefined;
  /** Optional readiness gate before seeding/observing (e.g. mobile preferences hydration). */
  readonly readInitialObserved?:
    | (() => {
        readonly ready: boolean;
        readonly observed?: Readonly<Record<string, T3WorkspaceProfileId | null>> | undefined;
      })
    | undefined;
  readonly readinessAtom?: Atom.Atom<unknown> | undefined;
}

/** Watches session state and live auth access snapshots to adopt server workspace assignments. */
export function createSessionWorkspaceSyncRuntime(deps: SessionWorkspaceSyncRuntimeDeps) {
  const sessionUnsubscribes = new Map<EnvironmentId, () => void>();
  const accessUnsubscribes = new Map<EnvironmentId, () => void>();
  let seeded = deps.readInitialObserved === undefined;

  const observer = createSessionWorkspaceObserver({
    workspaceExists: (workspaceId) =>
      deps.readWorkspaces().some((workspace) => workspace.id === workspaceId),
    onAdopt: deps.onAdopt,
    ...(deps.onObservedChange ? { onObservedChange: deps.onObservedChange } : {}),
  });

  const ensureSeeded = (): boolean => {
    if (deps.readInitialObserved === undefined) return true;
    const state = deps.readInitialObserved();
    if (!state.ready) return false;
    if (!seeded) {
      seeded = true;
      observer.seed(state.observed);
    }
    return true;
  };

  const observe = (envId: EnvironmentId, observed: T3WorkspaceProfileId | null | undefined) => {
    if (!ensureSeeded()) return;
    observer.observe(envId, observed);
  };

  const inspectAccessSnapshot = (envId: EnvironmentId) => {
    const result = deps.registry.get(deps.accessChangesAtom(envId));
    const event = AsyncResult.getOrElse(result, () => null);
    if (event?.type !== "snapshot") return;
    const current = event.payload.clientSessions.find((session) => session.current);
    if (current !== undefined) {
      observe(envId, current.workspaceProfileId);
    }
  };

  const syncAccessWatcher = (envId: EnvironmentId) => {
    if (!deps.canReadAccess(envId)) {
      const existing = accessUnsubscribes.get(envId);
      if (existing) {
        existing();
        accessUnsubscribes.delete(envId);
      }
      return;
    }
    if (accessUnsubscribes.has(envId)) {
      inspectAccessSnapshot(envId);
      return;
    }
    const atom = deps.accessChangesAtom(envId);
    const checkAccess = () => inspectAccessSnapshot(envId);
    accessUnsubscribes.set(envId, deps.registry.subscribe(atom, checkAccess));
    checkAccess();
  };

  const inspectSessionState = (envId: EnvironmentId) => {
    const state = AsyncResult.getOrElse(
      deps.registry.get(deps.sessionStateAtom(envId)),
      () => null,
    );
    if (state?.authenticated) {
      observe(envId, state.workspaceProfileId);
    }
    syncAccessWatcher(envId);
    deps.onSessionUpdate?.();
  };

  const syncWatchers = () => {
    const activeIds = new Set(deps.registry.get(deps.activeEnvironmentIdsAtom));
    for (const [envId, unsub] of sessionUnsubscribes) {
      if (!activeIds.has(envId)) {
        unsub();
        sessionUnsubscribes.delete(envId);
        observer.clearPending(envId);
      }
    }
    for (const [envId, unsub] of accessUnsubscribes) {
      if (!activeIds.has(envId)) {
        unsub();
        accessUnsubscribes.delete(envId);
      }
    }
    for (const envId of activeIds) {
      if (sessionUnsubscribes.has(envId)) continue;
      const onUpdate = () => inspectSessionState(envId);
      sessionUnsubscribes.set(
        envId,
        deps.registry.subscribe(deps.sessionStateAtom(envId), onUpdate),
      );
      onUpdate();
    }
    if (ensureSeeded()) {
      observer.recheckPending();
    }
  };

  const unsubscribes: Array<() => void> = [
    deps.registry.subscribe(deps.activeEnvironmentIdsAtom, syncWatchers),
  ];
  if (deps.readinessAtom !== undefined) {
    unsubscribes.push(
      deps.registry.subscribe(deps.readinessAtom, () => {
        const wasSeeded = seeded;
        if (ensureSeeded() && !wasSeeded) {
          for (const envId of deps.registry.get(deps.activeEnvironmentIdsAtom)) {
            inspectSessionState(envId);
          }
          observer.recheckPending();
        }
      }),
    );
  }
  syncWatchers();

  return {
    syncWatchers,
    dispose: () => {
      for (const unsub of unsubscribes) unsub();
      for (const unsub of sessionUnsubscribes.values()) unsub();
      sessionUnsubscribes.clear();
      for (const unsub of accessUnsubscribes.values()) unsub();
      accessUnsubscribes.clear();
      observer.reset();
    },
  };
}

interface WorkspaceRuntimeServerSettings extends WorkspaceSyncSettingsSnapshot {
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
}

type AtomGetter = <A>(atom: Atom.Atom<A>) => A;

const sameWorkspacesValue = (
  left: ReadonlyArray<T3WorkspaceProfile>,
  right: ReadonlyArray<T3WorkspaceProfile>,
): boolean =>
  canonicalWorkspaceProfilesSignature(left) === canonicalWorkspaceProfilesSignature(right);

/** Creates the shared workspace profiles state, optimistic overlay, persistence, and sync runtime. */
export function createWorkspaceProfilesRuntime(config: {
  readonly labelPrefix: string;
  readonly registry: AtomRegistry.AtomRegistry;
  readonly serverConfigsAtom: Atom.Atom<
    ReadonlyMap<EnvironmentId, { readonly settings: WorkspaceRuntimeServerSettings }>
  >;
  readonly primaryEnvironmentIdAtom?: Atom.Atom<EnvironmentId | null> | undefined;
  readonly primaryServerSettingsAtom?: Atom.Atom<WorkspaceRuntimeServerSettings> | undefined;
  readonly catalogValueAtom: Atom.Atom<unknown>;
  readonly connectionStateAtom: OptimisticSyncedConnectionAtom;
  readonly sessionStateAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<AuthSessionState, unknown>>;
  readonly sessionStateValueAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<Pick<AuthSessionState, "workspaceProfileId"> | null>;
  readonly canWriteSettings: (environmentId: EnvironmentId) => boolean;
  readonly writeSettingsDenied: (environmentId: EnvironmentId) => boolean;
  readonly canReadAccess: (environmentId: EnvironmentId) => boolean;
  readonly accessChangesAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<AsyncResult.AsyncResult<AuthAccessStreamEvent, unknown>>;
  readonly updateSettings: (
    environmentId: EnvironmentId,
    patch: ServerSettingsPatch,
  ) => Promise<boolean>;
  readonly statesAtom: (
    environmentId: EnvironmentId,
  ) => Atom.Atom<EnvironmentWorkspaceThreadStates>;
  readonly readLocalFallback?:
    | ((get: AtomGetter) => WorkspaceSyncSettingsSnapshot | null)
    | undefined;
  readonly readLocalFallbackNow?: (() => WorkspaceSyncSettingsSnapshot | null) | undefined;
  readonly resolveActiveWorkspace: (input: {
    readonly get: AtomGetter;
    readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
    readonly defaultWorkspaceId: T3WorkspaceProfileId;
    readonly primaryEnvironmentId: EnvironmentId | null;
    readonly serverConfigs: ReadonlyMap<
      EnvironmentId,
      { readonly settings: WorkspaceRuntimeServerSettings }
    >;
  }) => T3WorkspaceProfile;
  readonly readPreferredWorkspaceIdForCommand: (
    environmentId: EnvironmentId,
  ) => T3WorkspaceProfileId | null | undefined;
  readonly onAdoptSessionWorkspace: (
    environmentId: EnvironmentId,
    workspaceId: T3WorkspaceProfileId,
  ) => void;
  readonly onObservedSessionWorkspaceChange?:
    | ((
        environmentId: EnvironmentId,
        workspaceId: T3WorkspaceProfileId | null,
        details: { readonly adopted: boolean },
      ) => void)
    | undefined;
  readonly readInitialObservedSessionWorkspaces?:
    | (() => {
        readonly ready: boolean;
        readonly observed?: Readonly<Record<string, T3WorkspaceProfileId | null>> | undefined;
      })
    | undefined;
  readonly sessionReadinessAtom?: Atom.Atom<unknown> | undefined;
  readonly onConvergedAdopted?: ((converged: ConvergedWorkspacesState) => void) | undefined;
  readonly onPersistConfirmed?:
    | ((workspaces: ReadonlyArray<T3WorkspaceProfile>, revisionAt: string) => void)
    | undefined;
  readonly persistOfflineFallback?:
    | ((workspaces: ReadonlyArray<T3WorkspaceProfile>, revisionAt: string) => void)
    | undefined;
  readonly extraSyncAtoms?: ReadonlyArray<Atom.Atom<unknown>> | undefined;
}) {
  const { registry, labelPrefix } = config;

  const collectSources = (
    serverConfigs: ReadonlyMap<
      EnvironmentId,
      { readonly settings: WorkspaceRuntimeServerSettings }
    >,
    primaryEnvironmentId: EnvironmentId | null,
    primarySettings: WorkspaceRuntimeServerSettings | null,
    localFallback: WorkspaceSyncSettingsSnapshot | null,
  ): ReadonlyArray<WorkspaceSyncSource> => {
    const sources: WorkspaceSyncSource[] =
      serverConfigs.size > 0
        ? Array.from(serverConfigs.entries(), ([environmentId, entry]) => ({
            environmentId,
            settings: entry.settings,
          }))
        : primaryEnvironmentId !== null && primarySettings !== null
          ? [{ environmentId: primaryEnvironmentId, settings: primarySettings }]
          : [];
    if (localFallback !== null) {
      sources.push({ environmentId: null, settings: localFallback });
    }
    return sources;
  };

  const optimisticOverlay = createOptimisticSyncedSettingsOverlay<
    ReadonlyArray<T3WorkspaceProfile>
  >({
    registry,
    connectionStateAtom: config.connectionStateAtom,
    sameValue: sameWorkspacesValue,
    label: `${labelPrefix}:optimistic-workspaces`,
  });

  const isMultiWorkspaceModeAtom = Atom.make((get) => {
    const serverConfigs = get(config.serverConfigsAtom);
    const primaryEnvironmentId = config.primaryEnvironmentIdAtom
      ? get(config.primaryEnvironmentIdAtom)
      : null;
    const primarySettings = config.primaryServerSettingsAtom
      ? get(config.primaryServerSettingsAtom)
      : null;
    const localFallback = config.readLocalFallback ? config.readLocalFallback(get) : null;
    return collectSources(serverConfigs, primaryEnvironmentId, primarySettings, localFallback).some(
      (source) => isMultiWorkspaceSnapshot(source.settings),
    );
  }).pipe(Atom.withLabel(`${labelPrefix}:is-multi-workspace-mode`));

  const isMultiWorkspaceMode = (): boolean => registry.get(isMultiWorkspaceModeAtom);

  const syncedStateAtom = Atom.make((get) => {
    const serverConfigs = get(config.serverConfigsAtom);
    const primaryEnvironmentId = config.primaryEnvironmentIdAtom
      ? get(config.primaryEnvironmentIdAtom)
      : null;
    const primarySettings = config.primaryServerSettingsAtom
      ? get(config.primaryServerSettingsAtom)
      : null;
    const localFallback = config.readLocalFallback ? config.readLocalFallback(get) : null;

    const sources = collectSources(
      serverConfigs,
      primaryEnvironmentId,
      primarySettings,
      localFallback,
    );
    const converged = resolveConvergedWorkspacesState(sources);
    const optimistic = resolveOptimisticSyncedValue(
      get(optimisticOverlay.entriesAtom),
      converged.workspaces,
      converged.workspacesUpdatedAt || null,
      sameWorkspacesValue,
    );
    const primaryConfig =
      primaryEnvironmentId !== null ? serverConfigs.get(primaryEnvironmentId) : undefined;
    const preferredDefault =
      primaryConfig?.settings.defaultWorkspaceId ??
      (serverConfigs.size > 0
        ? Array.from(serverConfigs.values())[0]?.settings.defaultWorkspaceId
        : primarySettings?.defaultWorkspaceId) ??
      DEFAULT_WORKSPACE_PROFILE_ID;
    const normalized = normalizeWorkspaceProfiles(optimistic.value, preferredDefault);
    const activeWorkspace = config.resolveActiveWorkspace({
      get,
      workspaces: normalized.workspaces,
      defaultWorkspaceId: normalized.defaultWorkspaceId,
      primaryEnvironmentId,
      serverConfigs,
    });
    return {
      environmentId:
        primaryEnvironmentId ??
        (serverConfigs.size > 0 ? Array.from(serverConfigs.keys())[0]! : null),
      hasConnectedServer: serverConfigs.size > 0 || primaryEnvironmentId !== null,
      workspaces: normalized.workspaces,
      workspacesUpdatedAt: optimistic.updatedAt ?? converged.workspacesUpdatedAt,
      defaultWorkspaceId: normalized.defaultWorkspaceId,
      activeWorkspace,
    };
  }).pipe(Atom.withLabel(`${labelPrefix}:synced-workspaces-state`));

  const statesMapAtom = Atom.family((key: string) => {
    const environmentIds = JSON.parse(key) as ReadonlyArray<EnvironmentId>;
    return Atom.make((get) => {
      const map = new Map<EnvironmentId, EnvironmentWorkspaceThreadStates>();
      for (const environmentId of environmentIds) {
        map.set(environmentId, get(config.statesAtom(environmentId)));
      }
      return map as ReadonlyMap<EnvironmentId, EnvironmentWorkspaceThreadStates>;
    }).pipe(Atom.withLabel(`${labelPrefix}:workspace-thread-states-map:${key}`));
  });

  const readConnectedWritableEnvironmentIds = (): ReadonlyArray<EnvironmentId> => {
    const serverConfigs = registry.get(config.serverConfigsAtom);
    const primaryEnvId = config.primaryEnvironmentIdAtom
      ? registry.get(config.primaryEnvironmentIdAtom)
      : null;
    const candidateIds =
      serverConfigs.size > 0
        ? Array.from(serverConfigs.keys())
        : primaryEnvId !== null
          ? [primaryEnvId]
          : [];
    const writable: EnvironmentId[] = [];
    for (const environmentId of candidateIds) {
      if (!isEnvironmentConnectionHealthy(registry, config.connectionStateAtom, environmentId)) {
        continue;
      }
      if (config.canWriteSettings(environmentId)) {
        writable.push(environmentId);
      } else if (!config.writeSettingsDenied(environmentId)) {
        // Allow single-env test harnesses where session scope atoms are not seeded.
        const sessionResult = registry.get(config.sessionStateAtom(environmentId));
        if (AsyncResult.isInitial(sessionResult)) {
          writable.push(environmentId);
        }
      }
    }
    return writable;
  };

  const persistWorkspacesToConnectedEnvironments = (
    nextWorkspaces: ReadonlyArray<T3WorkspaceProfile>,
    nowIso = DateTime.formatIso(DateTime.nowUnsafe()),
    options?: { readonly subjectEnvironmentIds?: ReadonlyArray<EnvironmentId> | undefined },
  ): ReadonlyArray<EnvironmentId> => {
    const synced = registry.get(syncedStateAtom);
    const nextUpdatedAt = nextWorkspacesUpdatedAt(synced.workspacesUpdatedAt, nowIso);
    const normalized = normalizeWorkspaceProfiles(nextWorkspaces, synced.defaultWorkspaceId);
    const serverConfigs = registry.get(config.serverConfigsAtom);
    const primarySettings = config.primaryServerSettingsAtom
      ? registry.get(config.primaryServerSettingsAtom)
      : undefined;

    if (serverConfigs.size === 0 && config.persistOfflineFallback !== undefined) {
      config.persistOfflineFallback(normalized.workspaces, nextUpdatedAt);
      return [];
    }

    const plan = optimisticOverlay.planTargets({
      targetEnvironmentIds: readConnectedWritableEnvironmentIds(),
      subjectEnvironmentIds: options?.subjectEnvironmentIds,
    });
    if (plan === null) {
      return [];
    }

    const entryId = optimisticOverlay.begin({
      value: normalized.workspaces,
      revisionAt: nextUpdatedAt,
      plan,
      ...(config.onPersistConfirmed ? { onConfirmed: config.onPersistConfirmed } : {}),
    });

    const activeTargets = [...plan.targets.keys()];
    for (const environmentId of activeTargets) {
      const envSettings = serverConfigs.get(environmentId)?.settings ?? primarySettings;
      const patch = buildWorkspaceSettingsPatchForEnvironment(
        envSettings,
        normalized.workspaces,
        nextUpdatedAt,
      );
      void config.updateSettings(environmentId, patch).then(
        (succeeded) => optimisticOverlay.settleTarget(entryId, environmentId, succeeded),
        () => optimisticOverlay.settleTarget(entryId, environmentId, false),
      );
    }
    return activeTargets;
  };

  const startSync = (): (() => void) => {
    const controller = createWorkspaceProfilesConvergenceController({
      readEnvironments: (): ReadonlyArray<WorkspaceSyncEnvironmentTarget> => {
        if (!isMultiWorkspaceMode()) return [];
        const serverConfigs = registry.get(config.serverConfigsAtom);
        return Array.from(serverConfigs.entries(), ([environmentId, entry]) => ({
          environmentId,
          writable: config.canWriteSettings(environmentId),
          settings: entry.settings,
        }));
      },
      ...(config.readLocalFallbackNow ? { readLocalFallback: config.readLocalFallbackNow } : {}),
      applyWrite: (write) => config.updateSettings(write.environmentId, write.patch),
      ...(config.onConvergedAdopted ? { onAdopted: config.onConvergedAdopted } : {}),
    });

    const activeEnvironmentIdsAtom = Atom.make((get) =>
      Array.from(get(config.serverConfigsAtom).keys()),
    ).pipe(Atom.withLabel(`${labelPrefix}:workspace-sync-active-env-ids`));

    const sessionSync = createSessionWorkspaceSyncRuntime({
      registry,
      activeEnvironmentIdsAtom,
      readWorkspaces: () => registry.get(syncedStateAtom).workspaces,
      sessionStateAtom: config.sessionStateAtom,
      canReadAccess: config.canReadAccess,
      accessChangesAtom: config.accessChangesAtom,
      onAdopt: config.onAdoptSessionWorkspace,
      ...(config.onObservedSessionWorkspaceChange
        ? { onObservedChange: config.onObservedSessionWorkspaceChange }
        : {}),
      onSessionUpdate: () => controller.sync(),
      ...(config.readInitialObservedSessionWorkspaces
        ? { readInitialObserved: config.readInitialObservedSessionWorkspaces }
        : {}),
      ...(config.sessionReadinessAtom ? { readinessAtom: config.sessionReadinessAtom } : {}),
    });

    const syncAll = () => {
      const serverConfigs = registry.get(config.serverConfigsAtom);
      const primaryEnvironmentId = config.primaryEnvironmentIdAtom
        ? registry.get(config.primaryEnvironmentIdAtom)
        : null;
      const primarySettings = config.primaryServerSettingsAtom
        ? registry.get(config.primaryServerSettingsAtom)
        : null;
      const localFallback = config.readLocalFallbackNow ? config.readLocalFallbackNow() : null;
      const sources = collectSources(
        serverConfigs,
        primaryEnvironmentId,
        primarySettings,
        localFallback,
      );
      const converged = resolveConvergedWorkspacesState(sources);
      optimisticOverlay.pruneConfirmed(converged.workspaces, converged.workspacesUpdatedAt || null);
      sessionSync.syncWatchers();
      controller.sync();
    };

    const unsubscribes = [
      registry.subscribe(config.serverConfigsAtom, syncAll),
      registry.subscribe(config.catalogValueAtom, syncAll),
      ...(config.extraSyncAtoms ?? []).map((atom) =>
        registry.subscribe(atom, () => controller.sync()),
      ),
    ];
    syncAll();

    return () => {
      controller.dispose();
      sessionSync.dispose();
      for (const unsub of unsubscribes) unsub();
    };
  };

  registerCommandWorkspaceContextResolver((environmentId) => {
    const synced = registry.get(syncedStateAtom);
    const envConfig = registry.get(config.serverConfigsAtom).get(environmentId);
    const workspaces =
      synced.workspaces.length > 0
        ? synced.workspaces
        : (envConfig?.settings.workspaces ?? [DEFAULT_WORKSPACE_PROFILE]);
    const defaultWorkspaceId = envConfig?.settings.defaultWorkspaceId ?? synced.defaultWorkspaceId;
    const sessionWorkspaceId =
      registry.get(config.sessionStateValueAtom(environmentId))?.workspaceProfileId ?? null;
    const preferred =
      config.readPreferredWorkspaceIdForCommand(environmentId) ?? sessionWorkspaceId;
    const activeWorkspaceId =
      getConcreteWorkspaceProfiles(workspaces).length <= 1 &&
      !isEverythingWorkspaceId(preferred) &&
      !isEverythingWorkspaceId(defaultWorkspaceId)
        ? defaultWorkspaceId
        : resolveWorkspaceProfile(workspaces, preferred, defaultWorkspaceId).id;
    return {
      workspaces,
      defaultWorkspaceId,
      activeWorkspaceId,
      statesForThread: (threadId) =>
        registry.get(config.statesAtom(environmentId)).statesByThreadId.get(threadId) ?? [],
    };
  });

  return {
    isMultiWorkspaceModeAtom,
    isMultiWorkspaceMode,
    syncedStateAtom,
    statesMapAtom,
    readConnectedWritableEnvironmentIds,
    persistWorkspacesToConnectedEnvironments,
    startSync,
    resetOptimisticOverlayForTests: () => {
      optimisticOverlay.reset();
      resetOptimisticThreadWorkspaceStatesForTests();
    },
  };
}
