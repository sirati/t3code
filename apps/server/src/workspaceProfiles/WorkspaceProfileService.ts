import {
  CommandId,
  EVERYTHING_WORKSPACE_PROFILE_ID,
  EVERYTHING_WORKSPACE_PROFILE_NAME,
  IsoDateTime,
  WorkspaceProfileError,
  createWorkspaceProfileId,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  normalizeWorkspaceProfile,
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  isListedThreadLineage,
  normalizeWorkspaceProfiles,
  resolveDefaultConcreteWorkspaceId,
  resolveWorkspaceProfile,
  sanitizeWorkspaceProfileName,
  type EnvironmentId,
  type OrchestrationV2Command,
  type OrchestrationV2ThreadShell,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
  type ThreadGroup,
  type ThreadId,
  type ThreadWorkspaceStateEntry,
  type WorkspaceProfileCreateInput,
  type WorkspaceProfileCreateResult,
  type WorkspaceProfileDeleteInput,
  type WorkspaceProfileMutationResult,
  type WorkspaceProfileRenameInput,
  type WorkspaceProfileSetDefaultInput,
  type WorkspaceProfileSetThreadVisibilityInput,
  type WorkspaceProfileSetThreadVisibilityResult,
  type WorkspaceThreadStateSnapshot,
  type WorkspaceThreadStateStreamEvent,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspaceProfileStore from "./WorkspaceProfileStore.ts";
import { projectThreadShellForVanillaWorkspace } from "./vanillaProjection.ts";

export interface WorkspaceProfileCommandDispatchResult {
  readonly sequence: number;
  readonly replayed?: boolean | undefined;
}

const isWorkspaceProfileError = Schema.is(WorkspaceProfileError);

function toWorkspaceProfileError(operation: string, cause: unknown, fallbackMessage: string) {
  if (isWorkspaceProfileError(cause)) return cause;
  const detail = cause instanceof Error ? cause.message : fallbackMessage;
  return new WorkspaceProfileError({
    operation,
    message: detail || fallbackMessage,
    cause,
  });
}

function scopedKey(environmentId: EnvironmentId | undefined, threadId: ThreadId): string | null {
  return environmentId === undefined ? null : `${environmentId}:${threadId}`;
}

export class WorkspaceProfileService extends Context.Service<
  WorkspaceProfileService,
  {
    readonly createWorkspace: (
      input: WorkspaceProfileCreateInput,
    ) => Effect.Effect<WorkspaceProfileCreateResult, WorkspaceProfileError>;

    readonly renameWorkspace: (
      input: WorkspaceProfileRenameInput,
    ) => Effect.Effect<WorkspaceProfileMutationResult, WorkspaceProfileError>;

    readonly deleteWorkspace: (
      input: WorkspaceProfileDeleteInput,
      reconcileGlobal?: (
        commands: ReadonlyArray<OrchestrationV2Command>,
      ) => Effect.Effect<void, never>,
    ) => Effect.Effect<WorkspaceProfileMutationResult, WorkspaceProfileError>;

    readonly setDefaultWorkspace: (
      input: WorkspaceProfileSetDefaultInput,
    ) => Effect.Effect<WorkspaceProfileMutationResult, WorkspaceProfileError>;

    readonly setThreadVisibility: (
      input: WorkspaceProfileSetThreadVisibilityInput,
      reconcileGlobal?: (
        commands: ReadonlyArray<OrchestrationV2Command>,
      ) => Effect.Effect<void, never>,
    ) => Effect.Effect<WorkspaceProfileSetThreadVisibilityResult, WorkspaceProfileError>;

    readonly listThreadStates: () => Effect.Effect<
      WorkspaceThreadStateSnapshot,
      WorkspaceProfileError
    >;

    readonly listThreadStatesForThreads: (
      threadIds: ReadonlyArray<ThreadId>,
    ) => Effect.Effect<
      ReadonlyMap<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>,
      WorkspaceProfileError
    >;

    readonly listArchivedThreadIdsForWorkspace: (
      workspaceProfileId?: T3WorkspaceProfileId | null,
    ) => Effect.Effect<ReadonlyArray<ThreadId>, WorkspaceProfileError>;

    readonly listArchivedThreadIdsForDefaultWorkspace: () => Effect.Effect<
      ReadonlyArray<ThreadId>,
      WorkspaceProfileError
    >;

    readonly subscribeThreadStates: () => Stream.Stream<
      WorkspaceThreadStateStreamEvent,
      WorkspaceProfileError
    >;

    readonly subscribeRawEvents: Effect.Effect<
      Stream.Stream<WorkspaceThreadStateStreamEvent>,
      never,
      Scope.Scope
    >;

    readonly recordThreadCreated: (input: {
      readonly threadId: ThreadId;
      readonly workspaceProfileId?: T3WorkspaceProfileId | undefined;
      readonly group?: ThreadGroup | null | undefined;
      readonly reuseExistingThread?: boolean | undefined;
    }) => Effect.Effect<void, WorkspaceProfileError>;

    readonly copyThreadWorkspacesOnPromote: (input: {
      readonly sourceThreadId: ThreadId;
      readonly promotedThreadId: ThreadId;
    }) => Effect.Effect<ReadonlyArray<ThreadWorkspaceStateEntry>, WorkspaceProfileError>;

    readonly inheritThreadWorkspaces: (input: {
      readonly sourceThreadId: ThreadId | null | undefined;
      readonly targetThreadId: ThreadId;
      readonly group?: ThreadGroup | null | undefined;
      readonly fallbackWorkspaceProfileId?: T3WorkspaceProfileId | null | undefined;
    }) => Effect.Effect<ReadonlyArray<ThreadWorkspaceStateEntry>, WorkspaceProfileError>;

    readonly clearSubthreadWorkspaceStates: (
      threadId: ThreadId,
    ) => Effect.Effect<void, WorkspaceProfileError>;

    readonly dispatchCommand: <E, R>(
      command: OrchestrationV2Command,
      dispatchGlobal: (
        command: OrchestrationV2Command,
      ) => Effect.Effect<WorkspaceProfileCommandDispatchResult, E, R>,
      fallbackWorkspaceProfileId?: T3WorkspaceProfileId | null,
    ) => Effect.Effect<WorkspaceProfileCommandDispatchResult, E | WorkspaceProfileError, R>;

    readonly projectShellForVanilla: (
      shell: OrchestrationV2ThreadShell,
      workspaceProfileId?: T3WorkspaceProfileId | null,
    ) => Effect.Effect<OrchestrationV2ThreadShell, WorkspaceProfileError>;

    readonly projectShellsForVanilla: (
      shells: ReadonlyArray<OrchestrationV2ThreadShell>,
      workspaceProfileId?: T3WorkspaceProfileId | null,
    ) => Effect.Effect<ReadonlyArray<OrchestrationV2ThreadShell>, WorkspaceProfileError>;
  }
>()("t3/workspaceProfiles/WorkspaceProfileService") {}

const make = Effect.gen(function* () {
  const store = yield* WorkspaceProfileStore.WorkspaceProfileStore;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const serverAuthOption = yield* Effect.serviceOption(EnvironmentAuth.EnvironmentAuth);
  const eventStoreOption = yield* Effect.serviceOption(
    OrchestrationEventStore.OrchestrationEventStore,
  );
  const environmentOption = yield* Effect.serviceOption(
    ServerEnvironment.ServerEnvironmentIdentity,
  );
  const environmentId = Option.isSome(environmentOption)
    ? yield* environmentOption.value.getEnvironmentId
    : undefined;
  const pubsub = yield* PubSub.unbounded<WorkspaceThreadStateStreamEvent>();

  const latestSequence = Effect.fn("WorkspaceProfileService.latestSequence")(function* () {
    if (Option.isNone(eventStoreOption)) return 0;
    return yield* eventStoreOption.value.latestApplicationSequence.pipe(
      Effect.orElseSucceed(() => 0),
    );
  });

  const nowIso = Effect.fn("WorkspaceProfileService.nowIso")(function* () {
    return IsoDateTime.make(DateTime.formatIso(yield* DateTime.now));
  });

  const nextWorkspacesUpdatedAt = (current: string, now: IsoDateTime): IsoDateTime => {
    if (current === "" || now > current) return now;
    const parsed = Date.parse(current);
    if (Number.isFinite(parsed)) {
      return IsoDateTime.make(DateTime.formatIso(DateTime.makeUnsafe(parsed + 1)));
    }
    return now;
  };

  const publish = (event: WorkspaceThreadStateStreamEvent) =>
    PubSub.publish(pubsub, event).pipe(Effect.asVoid);

  const materializeLegacyThreadRows = Effect.fn(
    "WorkspaceProfileService.materializeLegacyThreadRows",
  )(function* (threadId: ThreadId, defaultConcreteWorkspaceId: T3WorkspaceProfileId) {
    const existing = yield* store
      .listByThreadId(threadId)
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "materializeLegacyThreadRows",
            cause,
            "Failed to read workspace thread state.",
          ),
        ),
      );
    const concreteExisting = existing.filter(
      (entry) => !isEverythingWorkspaceId(entry.workspaceId),
    );
    if (concreteExisting.length > 0) return concreteExisting;
    const baseline = yield* store
      .getThreadBaseline(threadId)
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "materializeLegacyThreadRows",
            cause,
            "Failed to read thread state.",
          ),
        ),
      );
    if (baseline === null || !baseline.isListed) {
      return [] as ReadonlyArray<ThreadWorkspaceStateEntry>;
    }
    const legacyRow: ThreadWorkspaceStateEntry = {
      threadId,
      workspaceId: defaultConcreteWorkspaceId,
      seenAt: baseline.createdAt,
      lastSentAt: baseline.createdAt,
      sentFromWorkspaceId: null,
      settledAt:
        baseline.settledOverride === "settled" ? (baseline.settledAt ?? baseline.createdAt) : null,
      archivedAt: baseline.archivedAt,
      pinnedAt: baseline.pinnedAt,
      group: baseline.group,
    };
    yield* store
      .upsert(legacyRow)
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "materializeLegacyThreadRows",
            cause,
            "Failed to persist legacy thread state.",
          ),
        ),
      );
    return [legacyRow] as ReadonlyArray<ThreadWorkspaceStateEntry>;
  });

  const materializeAllLegacyThreads = Effect.fn(
    "WorkspaceProfileService.materializeAllLegacyThreads",
  )(function* (defaultConcreteWorkspaceId: T3WorkspaceProfileId) {
    const baselines = yield* store
      .listExistingNonDeletedThreads()
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "materializeAllLegacyThreads",
            cause,
            "Failed to list existing threads.",
          ),
        ),
      );
    if (baselines.length === 0) return baselines;
    const existingByThread = yield* store
      .listByThreadIds(baselines.map((b) => b.threadId))
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "materializeAllLegacyThreads",
            cause,
            "Failed to read existing thread states.",
          ),
        ),
      );
    const toInsert: ThreadWorkspaceStateEntry[] = [];
    for (const baseline of baselines) {
      const concreteExisting = (existingByThread.get(baseline.threadId) ?? []).filter(
        (entry) => !isEverythingWorkspaceId(entry.workspaceId),
      );
      if (concreteExisting.length > 0) continue;
      toInsert.push({
        threadId: baseline.threadId,
        workspaceId: defaultConcreteWorkspaceId,
        seenAt: baseline.createdAt,
        lastSentAt: baseline.createdAt,
        sentFromWorkspaceId: null,
        settledAt:
          baseline.settledOverride === "settled"
            ? (baseline.settledAt ?? baseline.createdAt)
            : null,
        archivedAt: baseline.archivedAt,
        pinnedAt: baseline.pinnedAt,
        group: baseline.group,
      });
    }
    if (toInsert.length > 0) {
      yield* store
        .upsertMany(toInsert)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "materializeAllLegacyThreads",
              cause,
              "Failed to materialize legacy thread ownership.",
            ),
          ),
        );
    }
    return baselines;
  });

  const updateWorkspaceDefaultViewPinOrGroup = Effect.fn(
    "WorkspaceProfileService.updateWorkspaceDefaultViewPinOrGroup",
  )(function* (
    workspaceId: T3WorkspaceProfileId,
    threadId: ThreadId,
    change:
      | { readonly kind: "pin" }
      | { readonly kind: "unpin" }
      | { readonly kind: "group"; readonly group: ThreadGroup | null },
  ) {
    const key = scopedKey(environmentId, threadId);
    if (key === null) return;
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError((cause) =>
        toWorkspaceProfileError("updateWorkspaceDefaultView", cause, "Failed to read settings."),
      ),
    );
    const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
    const target = normalized.workspaces.find((ws) => ws.id === workspaceId);
    if (!target) return;

    let updatedTarget: T3WorkspaceProfile = target;
    if (change.kind === "pin") {
      const current = target.defaultViewPinnedThreadKeys ?? [];
      if (!current.includes(key)) {
        updatedTarget = {
          ...target,
          defaultViewPinnedThreadKeys: [key, ...current],
        };
      }
    } else if (change.kind === "unpin") {
      if (target.defaultViewPinnedThreadKeys?.includes(key)) {
        updatedTarget = {
          ...target,
          defaultViewPinnedThreadKeys: target.defaultViewPinnedThreadKeys.filter((k) => k !== key),
        };
      }
    } else {
      const currentGroups = { ...target.defaultViewGroups };
      if (change.group === null) {
        delete currentGroups[key];
      } else {
        currentGroups[key] = change.group;
      }
      updatedTarget = {
        ...target,
        defaultViewGroups: currentGroups,
      };
    }

    if (updatedTarget === target) return;
    const now = yield* nowIso();
    const stampedUpdatedAt = nextWorkspacesUpdatedAt(settings.workspacesUpdatedAt, now);
    const stampedTarget: T3WorkspaceProfile = { ...updatedTarget, updatedAt: stampedUpdatedAt };
    const nextWorkspaces = normalized.workspaces.map((ws) =>
      ws.id === workspaceId ? stampedTarget : ws,
    );
    yield* serverSettings
      .updateSettings({
        workspaces: nextWorkspaces,
        workspacesUpdatedAt: stampedUpdatedAt,
      })
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "updateWorkspaceDefaultView",
            cause,
            "Failed to persist workspace default view overrides.",
          ),
        ),
      );
  });

  const resolveActiveWorkspaceId = (
    normalized: {
      readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
      readonly defaultWorkspaceId: T3WorkspaceProfileId;
    },
    requestedWorkspaceId: T3WorkspaceProfileId | undefined,
  ): T3WorkspaceProfileId =>
    resolveWorkspaceProfile(
      normalized.workspaces,
      requestedWorkspaceId,
      normalized.defaultWorkspaceId,
    ).id;

  const resolveConcreteWorkspaceId = (
    normalized: {
      readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
      readonly defaultWorkspaceId: T3WorkspaceProfileId;
    },
    requestedWorkspaceId: T3WorkspaceProfileId | null | undefined,
  ): T3WorkspaceProfileId => {
    const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
      normalized.workspaces,
      normalized.defaultWorkspaceId,
    );
    const requestedEffective = resolveActiveWorkspaceId(
      normalized,
      requestedWorkspaceId ?? undefined,
    );
    return isEverythingWorkspaceId(requestedEffective)
      ? defaultConcreteWorkspaceId
      : requestedEffective;
  };

  const listThreadStates = Effect.fn("WorkspaceProfileService.listThreadStates")(function* () {
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError((cause) =>
        toWorkspaceProfileError("listThreadStates", cause, "Failed to read settings."),
      ),
    );
    const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
    const activeConcreteIds = new Set(
      getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id),
    );
    const rows = yield* store
      .listAll()
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("listThreadStates", cause, "Failed to read thread states."),
        ),
      );
    return {
      states: rows.filter((row) => activeConcreteIds.has(row.workspaceId)),
      defaultWorkspaceId: normalized.defaultWorkspaceId,
    } satisfies WorkspaceThreadStateSnapshot;
  });

  const recordThreadCreated = Effect.fn("WorkspaceProfileService.recordThreadCreated")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly workspaceProfileId?: T3WorkspaceProfileId | undefined;
      readonly group?: ThreadGroup | null | undefined;
      readonly reuseExistingThread?: boolean | undefined;
    }) {
      const baseline = yield* store
        .getThreadBaseline(input.threadId)
        .pipe(Effect.orElseSucceed(() => null));
      if (baseline !== null && !baseline.isListed) {
        return;
      }
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("recordThreadCreated", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
        normalized.workspaces,
        normalized.defaultWorkspaceId,
      );
      const effectiveWorkspaceId = resolveConcreteWorkspaceId(normalized, input.workspaceProfileId);
      const existingRows = input.reuseExistingThread
        ? yield* materializeLegacyThreadRows(input.threadId, defaultConcreteWorkspaceId)
        : yield* store
            .listByThreadId(input.threadId)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "recordThreadCreated",
                  cause,
                  "Failed to read thread workspace state.",
                ),
              ),
            );
      const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
      const now = yield* nowIso();
      const nextEntry: ThreadWorkspaceStateEntry = {
        threadId: input.threadId,
        workspaceId: effectiveWorkspaceId,
        seenAt: existing?.seenAt ?? now,
        lastSentAt: now,
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        pinnedAt: existing?.pinnedAt ?? null,
        group: input.group !== undefined ? input.group : (existing?.group ?? null),
      };
      yield* store
        .upsert(nextEntry)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "recordThreadCreated",
              cause,
              "Failed to record workspace ownership.",
            ),
          ),
        );
      if (input.group !== undefined && input.group !== null) {
        yield* updateWorkspaceDefaultViewPinOrGroup(effectiveWorkspaceId, input.threadId, {
          kind: "group",
          group: input.group,
        });
      }
      yield* publish({ kind: "upsert", entries: [nextEntry] });
    },
  );

  const resolveWorkspaceOwnerThreadId = Effect.fn(
    "WorkspaceProfileService.resolveWorkspaceOwnerThreadId",
  )(function* (startThreadId: ThreadId) {
    const visited = new Set<ThreadId>();
    let currentId: ThreadId = startThreadId;
    while (!visited.has(currentId)) {
      visited.add(currentId);
      const baseline = yield* store
        .getThreadBaseline(currentId)
        .pipe(Effect.orElseSucceed(() => null));
      if (baseline === null || baseline.isListed) {
        return currentId;
      }
      if (baseline.parentThreadId !== null && !visited.has(baseline.parentThreadId)) {
        currentId = baseline.parentThreadId;
        continue;
      }
      if (
        baseline.rootThreadId !== null &&
        baseline.rootThreadId !== currentId &&
        !visited.has(baseline.rootThreadId)
      ) {
        currentId = baseline.rootThreadId;
        continue;
      }
      return currentId;
    }
    return startThreadId;
  });

  const resolveVanillaOwnersForShells = Effect.fn(
    "WorkspaceProfileService.resolveVanillaOwnersForShells",
  )(function* (shells: ReadonlyArray<OrchestrationV2ThreadShell>) {
    const shellById = new Map(shells.map((shell) => [shell.id, shell] as const));
    const lineageCache = new Map<ThreadId, WorkspaceProfileStore.ThreadLineageSnapshot | null>();
    const isShellListed = (shell: OrchestrationV2ThreadShell): boolean =>
      shell.delegatedFrom == null &&
      (shell.lineage === undefined || isListedThreadLineage(shell.lineage));
    for (const shell of shells) {
      lineageCache.set(shell.id, {
        threadId: shell.id,
        isListed: isShellListed(shell),
        parentThreadId: shell.lineage?.parentThreadId ?? null,
        rootThreadId: shell.lineage?.rootThreadId ?? shell.id,
        archivedAt:
          shell.archivedAt === null ? null : IsoDateTime.make(DateTime.formatIso(shell.archivedAt)),
      });
    }

    let pendingIds = new Set<ThreadId>();
    const enqueueNext = (threadId: ThreadId) => {
      if (!lineageCache.has(threadId)) {
        pendingIds.add(threadId);
      }
    };
    for (const shell of shells) {
      if (isShellListed(shell)) continue;
      const parentId = shell.lineage?.parentThreadId ?? null;
      const rootId = shell.lineage?.rootThreadId;
      if (parentId !== null) {
        enqueueNext(parentId);
      } else if (rootId !== undefined && rootId !== shell.id) {
        enqueueNext(rootId);
      }
    }

    // Walk up ancestor chains in batched SQLite queries so multi-level subagents never cause N+1 reads.
    for (let depth = 0; depth < 16 && pendingIds.size > 0; depth += 1) {
      const batchIds = Array.from(pendingIds);
      pendingIds = new Set<ThreadId>();
      const fetched = yield* store
        .getThreadLineagesByIds(batchIds)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "resolveVanillaOwnersForShells",
              cause,
              "Failed to read ancestor thread lineages.",
            ),
          ),
        );
      for (const id of batchIds) {
        const entry = fetched.get(id) ?? null;
        lineageCache.set(id, entry);
        if (entry === null || entry.isListed) continue;
        if (entry.parentThreadId !== null) {
          enqueueNext(entry.parentThreadId);
        } else if (entry.rootThreadId !== null && entry.rootThreadId !== entry.threadId) {
          enqueueNext(entry.rootThreadId);
        }
      }
    }

    const ownerByThreadId = new Map<
      ThreadId,
      { readonly ownerThreadId: ThreadId; readonly ownerArchivedAt: string | null }
    >();
    for (const shell of shells) {
      if (isShellListed(shell)) {
        ownerByThreadId.set(shell.id, {
          ownerThreadId: shell.id,
          ownerArchivedAt: shell.archivedAt === null ? null : DateTime.formatIso(shell.archivedAt),
        });
        continue;
      }
      const visited = new Set<ThreadId>();
      let currentId: ThreadId = shell.id;
      let resolvedOwnerId: ThreadId = shell.lineage?.rootThreadId ?? shell.id;
      let resolvedOwnerArchivedAt: string | null = null;
      while (!visited.has(currentId)) {
        visited.add(currentId);
        const node = lineageCache.get(currentId);
        if (node == null) {
          resolvedOwnerId = currentId;
          break;
        }
        if (node.isListed) {
          resolvedOwnerId = node.threadId;
          const ownerShell = shellById.get(node.threadId);
          resolvedOwnerArchivedAt =
            ownerShell !== undefined
              ? ownerShell.archivedAt === null
                ? null
                : DateTime.formatIso(ownerShell.archivedAt)
              : node.archivedAt;
          break;
        }
        const nextParent = node.parentThreadId;
        if (nextParent !== null && !visited.has(nextParent)) {
          const parentNode = lineageCache.get(nextParent);
          if (parentNode != null) {
            currentId = nextParent;
            continue;
          }
          if (
            node.rootThreadId !== null &&
            node.rootThreadId !== currentId &&
            !visited.has(node.rootThreadId)
          ) {
            currentId = node.rootThreadId;
            continue;
          }
          resolvedOwnerId = nextParent;
          break;
        }
        if (
          node.rootThreadId !== null &&
          node.rootThreadId !== currentId &&
          !visited.has(node.rootThreadId)
        ) {
          currentId = node.rootThreadId;
          continue;
        }
        resolvedOwnerId = node.rootThreadId ?? currentId;
        break;
      }
      ownerByThreadId.set(shell.id, {
        ownerThreadId: resolvedOwnerId,
        ownerArchivedAt: resolvedOwnerArchivedAt,
      });
    }
    return ownerByThreadId;
  });

  const resolveInheritedWorkspaces = Effect.fn(
    "WorkspaceProfileService.resolveInheritedWorkspaces",
  )(function* (input: {
    readonly operation: string;
    readonly sourceThreadId: ThreadId | null | undefined;
    readonly fallbackWorkspaceProfileId?: T3WorkspaceProfileId | null | undefined;
  }) {
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError((cause) =>
        toWorkspaceProfileError(input.operation, cause, "Failed to read settings."),
      ),
    );
    const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
    const activeConcreteIds = new Set(
      getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id),
    );
    const fallbackConcreteWorkspaceId = resolveConcreteWorkspaceId(
      normalized,
      input.fallbackWorkspaceProfileId,
    );

    const targetWorkspaceIds: T3WorkspaceProfileId[] = [];
    const sourceRowByWorkspace = new Map<T3WorkspaceProfileId, ThreadWorkspaceStateEntry>();

    if (input.sourceThreadId !== null && input.sourceThreadId !== undefined) {
      const ownerThreadId = yield* resolveWorkspaceOwnerThreadId(input.sourceThreadId);
      const sourceRows = (yield* store
        .listByThreadId(ownerThreadId)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              input.operation,
              cause,
              "Failed to read source thread workspace state.",
            ),
          ),
        )).filter((row) => activeConcreteIds.has(row.workspaceId) && row.archivedAt === null);

      const seenWorkspaces = new Set<T3WorkspaceProfileId>();
      for (const row of sourceRows) {
        if (seenWorkspaces.has(row.workspaceId)) continue;
        seenWorkspaces.add(row.workspaceId);
        targetWorkspaceIds.push(row.workspaceId);
        sourceRowByWorkspace.set(row.workspaceId, row);
      }
    }

    if (targetWorkspaceIds.length === 0 && activeConcreteIds.has(fallbackConcreteWorkspaceId)) {
      targetWorkspaceIds.push(fallbackConcreteWorkspaceId);
    }

    return {
      activeConcreteIds,
      targetWorkspaceIds,
      sourceRowByWorkspace,
    };
  });

  const copyThreadWorkspacesOnPromote = Effect.fn(
    "WorkspaceProfileService.copyThreadWorkspacesOnPromote",
  )(function* (input: { readonly sourceThreadId: ThreadId; readonly promotedThreadId: ThreadId }) {
    const { targetWorkspaceIds, sourceRowByWorkspace } = yield* resolveInheritedWorkspaces({
      operation: "copyThreadWorkspacesOnPromote",
      sourceThreadId: input.sourceThreadId,
    });

    const promotedBaseline = yield* store
      .getThreadBaseline(input.promotedThreadId)
      .pipe(Effect.orElseSucceed(() => null));
    const now = yield* nowIso();
    const promotedSettledAt =
      promotedBaseline !== null && promotedBaseline.settledOverride === "settled"
        ? (promotedBaseline.settledAt ?? now)
        : null;

    const entries: ThreadWorkspaceStateEntry[] = targetWorkspaceIds.map((workspaceId) => ({
      threadId: input.promotedThreadId,
      workspaceId,
      seenAt: now,
      lastSentAt: sourceRowByWorkspace.get(workspaceId)?.lastSentAt ?? null,
      sentFromWorkspaceId: null,
      settledAt: promotedSettledAt,
      archivedAt: null,
      pinnedAt: null,
      group: null,
    }));

    const existingPromotedRows = yield* store
      .listByThreadId(input.promotedThreadId)
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "copyThreadWorkspacesOnPromote",
            cause,
            "Failed to read promoted thread workspace state.",
          ),
        ),
      );
    if (existingPromotedRows.length > 0) {
      yield* store
        .replaceByThreadId(input.promotedThreadId, entries)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "copyThreadWorkspacesOnPromote",
              cause,
              "Failed to replace workspace ownership for promoted thread.",
            ),
          ),
        );
      yield* publish({
        kind: "thread.states.replaced",
        threadId: input.promotedThreadId,
        entries,
      });
    } else if (entries.length > 0) {
      yield* store
        .upsertMany(entries)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "copyThreadWorkspacesOnPromote",
              cause,
              "Failed to persist workspace ownership for promoted thread.",
            ),
          ),
        );
      yield* publish({ kind: "upsert", entries });
    }
    return entries;
  });

  const inheritThreadWorkspaces = Effect.fn("WorkspaceProfileService.inheritThreadWorkspaces")(
    function* (input: {
      readonly sourceThreadId: ThreadId | null | undefined;
      readonly targetThreadId: ThreadId;
      readonly group?: ThreadGroup | null | undefined;
      readonly fallbackWorkspaceProfileId?: T3WorkspaceProfileId | null | undefined;
    }) {
      const targetBaseline = yield* store
        .getThreadBaseline(input.targetThreadId)
        .pipe(Effect.orElseSucceed(() => null));
      if (targetBaseline !== null && !targetBaseline.isListed) {
        return [] as ReadonlyArray<ThreadWorkspaceStateEntry>;
      }

      const { activeConcreteIds, targetWorkspaceIds } = yield* resolveInheritedWorkspaces({
        operation: "inheritThreadWorkspaces",
        sourceThreadId: input.sourceThreadId,
        fallbackWorkspaceProfileId: input.fallbackWorkspaceProfileId,
      });

      const existingRows = yield* store
        .listByThreadId(input.targetThreadId)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "inheritThreadWorkspaces",
              cause,
              "Failed to read target thread workspace state.",
            ),
          ),
        );
      const existingConcreteRows = existingRows.filter((row) =>
        activeConcreteIds.has(row.workspaceId),
      );
      if (existingConcreteRows.length > 0) {
        return existingConcreteRows;
      }

      if (targetWorkspaceIds.length === 0) {
        return [] as ReadonlyArray<ThreadWorkspaceStateEntry>;
      }

      const now = yield* nowIso();
      const group = input.group ?? null;
      const entries: ThreadWorkspaceStateEntry[] = targetWorkspaceIds.map((workspaceId) => ({
        threadId: input.targetThreadId,
        workspaceId,
        seenAt: now,
        lastSentAt: now,
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        pinnedAt: null,
        group,
      }));

      yield* store
        .upsertMany(entries)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "inheritThreadWorkspaces",
              cause,
              "Failed to persist inherited workspace ownership.",
            ),
          ),
        );

      if (group !== null) {
        for (const workspaceId of targetWorkspaceIds) {
          yield* updateWorkspaceDefaultViewPinOrGroup(workspaceId, input.targetThreadId, {
            kind: "group",
            group,
          });
        }
      }

      yield* publish({ kind: "upsert", entries });
      return entries;
    },
  );

  const clearSubthreadWorkspaceStates = Effect.fn(
    "WorkspaceProfileService.clearSubthreadWorkspaceStates",
  )(function* (threadId: ThreadId) {
    const existing = yield* store
      .listByThreadId(threadId)
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "clearSubthreadWorkspaceStates",
            cause,
            "Failed to read subthread workspace state.",
          ),
        ),
      );
    if (existing.length === 0) return;
    yield* store
      .deleteByThreadId(threadId)
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "clearSubthreadWorkspaceStates",
            cause,
            "Failed to clear subthread workspace state.",
          ),
        ),
      );
    yield* publish({
      kind: "thread.states.replaced",
      threadId,
      entries: [],
    });
  });

  const buildConsensusCommands = Effect.fn("WorkspaceProfileService.buildConsensusCommands")(
    function* (
      threadId: ThreadId,
      remainingRows: ReadonlyArray<ThreadWorkspaceStateEntry>,
      commandPrefix: string,
      options?: { readonly settleWhenEmpty?: boolean },
    ) {
      const baseline = yield* store
        .getThreadBaseline(threadId)
        .pipe(Effect.orElseSucceed(() => null));
      if (!baseline || !baseline.isListed) return [] as ReadonlyArray<OrchestrationV2Command>;
      const commands: OrchestrationV2Command[] = [];
      if (remainingRows.length === 0) {
        if (
          options?.settleWhenEmpty === true &&
          baseline.archivedAt === null &&
          baseline.settledOverride !== "settled"
        ) {
          commands.push({
            type: "thread.settle",
            commandId: CommandId.make(`${commandPrefix}:settle:${threadId}`),
            threadId,
          });
        }
        return commands;
      }
      const nonArchivedRows = remainingRows.filter((row) => row.archivedAt === null);
      const allSettled =
        nonArchivedRows.length > 0 && nonArchivedRows.every((row) => row.settledAt !== null);
      if (allSettled && baseline.settledOverride !== "settled") {
        commands.push({
          type: "thread.settle",
          commandId: CommandId.make(`${commandPrefix}:settle:${threadId}`),
          threadId,
        });
      }
      const allArchived = remainingRows.every((row) => row.archivedAt !== null);
      if (allArchived && baseline.archivedAt === null) {
        commands.push({
          type: "thread.archive",
          commandId: CommandId.make(`${commandPrefix}:archive:${threadId}`),
          threadId,
        });
      }
      return commands;
    },
  );

  return {
    createWorkspace: Effect.fn("WorkspaceProfileService.createWorkspace")(function* (
      input: WorkspaceProfileCreateInput,
    ) {
      const cleanName = sanitizeWorkspaceProfileName(input.name);
      if (cleanName.length === 0) {
        return yield* new WorkspaceProfileError({
          operation: "createWorkspace",
          message: "Workspace name cannot be empty.",
        });
      }
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("createWorkspace", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      if (
        input.id === EVERYTHING_WORKSPACE_PROFILE_ID ||
        cleanName.toLocaleLowerCase() === EVERYTHING_WORKSPACE_PROFILE_NAME.toLocaleLowerCase()
      ) {
        return yield* new WorkspaceProfileError({
          operation: "createWorkspace",
          message: `"${EVERYTHING_WORKSPACE_PROFILE_NAME}" is a built-in workspace name.`,
        });
      }
      if (
        normalized.workspaces.some(
          (ws) => ws.name.trim().toLocaleLowerCase() === cleanName.toLocaleLowerCase(),
        )
      ) {
        return yield* new WorkspaceProfileError({
          operation: "createWorkspace",
          message: `A workspace named "${cleanName}" already exists.`,
        });
      }

      const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
        normalized.workspaces,
        normalized.defaultWorkspaceId,
      );
      const sourceWorkspace = resolveWorkspaceProfile(
        normalized.workspaces,
        input.sourceWorkspaceId,
        normalized.defaultWorkspaceId,
      );
      const baselines = yield* materializeAllLegacyThreads(defaultConcreteWorkspaceId);

      const existingIds = new Set(normalized.workspaces.map((ws) => ws.id));
      if (input.id !== undefined && existingIds.has(input.id)) {
        return yield* new WorkspaceProfileError({
          operation: "createWorkspace",
          message: `A workspace with ID "${input.id}" already exists.`,
        });
      }
      const newWorkspaceId = input.id ?? createWorkspaceProfileId(cleanName, existingIds);
      const now = yield* nowIso();
      const stampedUpdatedAt = nextWorkspacesUpdatedAt(settings.workspacesUpdatedAt, now);

      const clonedThreadViews = input.includeExistingThreads
        ? normalizeThreadViews(
            structuredClone(
              input.initialThreadViews ??
                (sourceWorkspace.threadViews.length > 0
                  ? sourceWorkspace.threadViews
                  : sourceWorkspace.id === normalized.defaultWorkspaceId
                    ? settings.threadViews
                    : []),
            ),
          )
        : [];
      const clonedMailboxQueueDeferrals = input.includeExistingThreads
        ? normalizeMailboxQueueDeferrals(
            structuredClone(
              input.initialMailboxQueueDeferrals ??
                (sourceWorkspace.mailboxQueueDeferrals.length > 0
                  ? sourceWorkspace.mailboxQueueDeferrals
                  : sourceWorkspace.id === normalized.defaultWorkspaceId
                    ? settings.mailboxQueueDeferrals
                    : []),
            ),
          )
        : [];
      const clonedDefaultViewPinnedThreadKeys = input.includeExistingThreads
        ? (input.initialDefaultViewPinnedThreadKeys ?? sourceWorkspace.defaultViewPinnedThreadKeys)
        : undefined;
      const clonedDefaultViewGroups = input.includeExistingThreads
        ? (input.initialDefaultViewGroups ?? sourceWorkspace.defaultViewGroups)
        : undefined;

      const newWorkspace: T3WorkspaceProfile = normalizeWorkspaceProfile({
        id: newWorkspaceId,
        name: cleanName,
        createdAt: now,
        updatedAt: stampedUpdatedAt,
        threadViews: clonedThreadViews,
        mailboxQueueDeferrals: clonedMailboxQueueDeferrals,
        ...(clonedDefaultViewPinnedThreadKeys !== undefined
          ? { defaultViewPinnedThreadKeys: [...clonedDefaultViewPinnedThreadKeys] }
          : {}),
        ...(clonedDefaultViewGroups !== undefined
          ? { defaultViewGroups: structuredClone(clonedDefaultViewGroups) }
          : {}),
      });
      const nextWorkspaces = normalizeWorkspaceProfiles(
        [
          ...getConcreteWorkspaceProfiles(normalized.workspaces),
          newWorkspace,
          ...normalized.workspaces.filter((ws) => isEverythingWorkspaceId(ws.id)),
        ],
        normalized.defaultWorkspaceId,
      ).workspaces;

      if (input.includeExistingThreads && baselines.length > 0) {
        const entries: ThreadWorkspaceStateEntry[] = [];
        if (isEverythingWorkspaceId(sourceWorkspace.id)) {
          for (const baseline of baselines) {
            entries.push({
              threadId: baseline.threadId,
              workspaceId: newWorkspaceId,
              seenAt: baseline.createdAt,
              lastSentAt: baseline.createdAt,
              sentFromWorkspaceId: null,
              settledAt:
                baseline.settledOverride === "settled"
                  ? (baseline.settledAt ?? baseline.createdAt)
                  : null,
              archivedAt: baseline.archivedAt,
              pinnedAt: baseline.pinnedAt,
              group: baseline.group,
            });
          }
        } else {
          const activeThreadIds = new Set(baselines.map((baseline) => baseline.threadId));
          const sourceRows = yield* store
            .listByWorkspaceId(sourceWorkspace.id)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "createWorkspace",
                  cause,
                  "Failed to read source workspace thread states.",
                ),
              ),
            );
          const copiedThreadIds = new Set<ThreadId>();
          for (const row of sourceRows) {
            if (!activeThreadIds.has(row.threadId)) continue;
            copiedThreadIds.add(row.threadId);
            entries.push({
              threadId: row.threadId,
              workspaceId: newWorkspaceId,
              seenAt: row.seenAt,
              lastSentAt: row.lastSentAt,
              sentFromWorkspaceId: null,
              settledAt: row.settledAt,
              archivedAt: row.archivedAt,
              pinnedAt: row.pinnedAt,
              group: row.group,
            });
          }
          if (sourceWorkspace.id === defaultConcreteWorkspaceId) {
            const remainingBaselines = baselines.filter(
              (baseline) => !copiedThreadIds.has(baseline.threadId),
            );
            if (remainingBaselines.length > 0) {
              const existingByThread = yield* store
                .listByThreadIds(remainingBaselines.map((baseline) => baseline.threadId))
                .pipe(
                  Effect.mapError((cause) =>
                    toWorkspaceProfileError(
                      "createWorkspace",
                      cause,
                      "Failed to check fallback thread states.",
                    ),
                  ),
                );
              for (const baseline of remainingBaselines) {
                const hasConcreteRow = (existingByThread.get(baseline.threadId) ?? []).some(
                  (row) => !isEverythingWorkspaceId(row.workspaceId),
                );
                if (hasConcreteRow) continue;
                entries.push({
                  threadId: baseline.threadId,
                  workspaceId: newWorkspaceId,
                  seenAt: baseline.createdAt,
                  lastSentAt: baseline.createdAt,
                  sentFromWorkspaceId: null,
                  settledAt:
                    baseline.settledOverride === "settled"
                      ? (baseline.settledAt ?? baseline.createdAt)
                      : null,
                  archivedAt: baseline.archivedAt,
                  pinnedAt: baseline.pinnedAt,
                  group: baseline.group,
                });
              }
            }
          }
        }
        if (entries.length > 0) {
          yield* store
            .upsertMany(entries)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "createWorkspace",
                  cause,
                  "Failed to copy existing thread states for new workspace.",
                ),
              ),
            );
        }
      }

      const updated = yield* serverSettings
        .updateSettings({
          workspaces: nextWorkspaces,
          defaultWorkspaceId: normalized.defaultWorkspaceId,
          workspacesUpdatedAt: stampedUpdatedAt,
        })
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError("createWorkspace", cause, "Failed to save new workspace."),
          ),
        );

      const snapshot = yield* listThreadStates();
      yield* publish({
        kind: "snapshot",
        states: snapshot.states,
        defaultWorkspaceId: snapshot.defaultWorkspaceId,
      });

      const finalNormalized = normalizeWorkspaceProfiles(
        updated.workspaces,
        updated.defaultWorkspaceId,
      );
      return {
        workspace:
          finalNormalized.workspaces.find((ws) => ws.id === newWorkspaceId) ?? newWorkspace,
        workspaces: finalNormalized.workspaces,
        defaultWorkspaceId: finalNormalized.defaultWorkspaceId,
      };
    }),

    renameWorkspace: Effect.fn("WorkspaceProfileService.renameWorkspace")(function* (
      input: WorkspaceProfileRenameInput,
    ) {
      if (isEverythingWorkspaceId(input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "renameWorkspace",
          message: `Cannot rename the built-in "${EVERYTHING_WORKSPACE_PROFILE_NAME}" workspace.`,
        });
      }
      const cleanName = sanitizeWorkspaceProfileName(input.name);
      if (cleanName.length === 0) {
        return yield* new WorkspaceProfileError({
          operation: "renameWorkspace",
          message: "Workspace name cannot be empty.",
        });
      }
      if (cleanName.toLocaleLowerCase() === EVERYTHING_WORKSPACE_PROFILE_NAME.toLocaleLowerCase()) {
        return yield* new WorkspaceProfileError({
          operation: "renameWorkspace",
          message: `"${EVERYTHING_WORKSPACE_PROFILE_NAME}" is a built-in workspace name.`,
        });
      }
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("renameWorkspace", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      if (!normalized.workspaces.some((ws) => ws.id === input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "renameWorkspace",
          message: `Workspace "${input.workspaceId}" does not exist.`,
        });
      }
      if (
        normalized.workspaces.some(
          (ws) =>
            ws.id !== input.workspaceId &&
            ws.name.trim().toLocaleLowerCase() === cleanName.toLocaleLowerCase(),
        )
      ) {
        return yield* new WorkspaceProfileError({
          operation: "renameWorkspace",
          message: `A workspace named "${cleanName}" already exists.`,
        });
      }
      const now = yield* nowIso();
      const stampedUpdatedAt = nextWorkspacesUpdatedAt(settings.workspacesUpdatedAt, now);
      const nextWorkspaces = normalized.workspaces.map((ws) =>
        ws.id === input.workspaceId ? { ...ws, name: cleanName, updatedAt: stampedUpdatedAt } : ws,
      );
      const updated = yield* serverSettings
        .updateSettings({
          workspaces: nextWorkspaces,
          workspacesUpdatedAt: stampedUpdatedAt,
        })
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError("renameWorkspace", cause, "Failed to rename workspace."),
          ),
        );
      const finalNormalized = normalizeWorkspaceProfiles(
        updated.workspaces,
        updated.defaultWorkspaceId,
      );
      return {
        workspaces: finalNormalized.workspaces,
        defaultWorkspaceId: finalNormalized.defaultWorkspaceId,
      };
    }),

    deleteWorkspace: Effect.fn("WorkspaceProfileService.deleteWorkspace")(function* (
      input: WorkspaceProfileDeleteInput,
      reconcileGlobal?: (
        commands: ReadonlyArray<OrchestrationV2Command>,
      ) => Effect.Effect<void, never>,
    ) {
      if (isEverythingWorkspaceId(input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "deleteWorkspace",
          message: `Cannot delete the built-in "${EVERYTHING_WORKSPACE_PROFILE_NAME}" workspace.`,
        });
      }
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("deleteWorkspace", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const concreteWorkspaces = getConcreteWorkspaceProfiles(normalized.workspaces);
      if (concreteWorkspaces.length <= 1) {
        return yield* new WorkspaceProfileError({
          operation: "deleteWorkspace",
          message: "Cannot delete the last remaining workspace.",
        });
      }
      if (!concreteWorkspaces.some((ws) => ws.id === input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "deleteWorkspace",
          message: `Workspace "${input.workspaceId}" does not exist.`,
        });
      }

      const unsettledAction = input.unsettledThreadsAction;
      let movedEntries: ThreadWorkspaceStateEntry[] = [];
      if (unsettledAction?.kind === "move") {
        const targetWorkspaceId = unsettledAction.targetWorkspaceId;
        if (
          isEverythingWorkspaceId(targetWorkspaceId) ||
          targetWorkspaceId === input.workspaceId ||
          !concreteWorkspaces.some((ws) => ws.id === targetWorkspaceId)
        ) {
          return yield* new WorkspaceProfileError({
            operation: "deleteWorkspace",
            message: `Invalid target workspace "${targetWorkspaceId}" for moving unsettled threads.`,
          });
        }
        const unsettledRows = yield* store
          .listUnsettledByWorkspaceId(input.workspaceId)
          .pipe(
            Effect.mapError((cause) =>
              toWorkspaceProfileError(
                "deleteWorkspace",
                cause,
                "Failed to list unsettled threads for deleted workspace.",
              ),
            ),
          );
        if (unsettledRows.length > 0) {
          const existingByThread = yield* store
            .listByThreadIds(unsettledRows.map((row) => row.threadId))
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "deleteWorkspace",
                  cause,
                  "Failed to read target workspace thread states.",
                ),
              ),
            );
          movedEntries = [];
          for (const sourceRow of unsettledRows) {
            const targetRow = (existingByThread.get(sourceRow.threadId) ?? []).find(
              (row) => row.workspaceId === targetWorkspaceId,
            );
            if (targetRow && targetRow.archivedAt === null && targetRow.settledAt === null) {
              continue;
            }
            movedEntries.push({
              threadId: sourceRow.threadId,
              workspaceId: targetWorkspaceId,
              seenAt: targetRow?.seenAt ?? sourceRow.seenAt,
              lastSentAt: targetRow?.lastSentAt ?? sourceRow.lastSentAt,
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: targetRow?.pinnedAt ?? sourceRow.pinnedAt,
              group: targetRow?.group ?? sourceRow.group,
            });
          }
          if (movedEntries.length > 0) {
            yield* store
              .upsertMany(movedEntries)
              .pipe(
                Effect.mapError((cause) =>
                  toWorkspaceProfileError(
                    "deleteWorkspace",
                    cause,
                    "Failed to move unsettled threads to target workspace.",
                  ),
                ),
              );
          }
        }
      }

      const nextWorkspaces = normalized.workspaces.filter((ws) => ws.id !== input.workspaceId);
      const nextConcreteWorkspaces = getConcreteWorkspaceProfiles(nextWorkspaces);
      const nextDefaultId =
        normalized.defaultWorkspaceId === input.workspaceId
          ? nextConcreteWorkspaces[0]!.id
          : normalized.defaultWorkspaceId;

      const affectedThreadIds = yield* store
        .deleteByWorkspaceId(input.workspaceId)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "deleteWorkspace",
              cause,
              "Failed to remove workspace thread state.",
            ),
          ),
        );

      const now = yield* nowIso();
      const stampedUpdatedAt = nextWorkspacesUpdatedAt(settings.workspacesUpdatedAt, now);
      const updated = yield* serverSettings
        .updateSettings({
          workspaces: nextWorkspaces,
          defaultWorkspaceId: nextDefaultId,
          workspacesUpdatedAt: stampedUpdatedAt,
        })
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError("deleteWorkspace", cause, "Failed to delete workspace."),
          ),
        );

      if (reconcileGlobal && affectedThreadIds.length > 0) {
        const remainingByThread = yield* store
          .listByThreadIds(affectedThreadIds)
          .pipe(
            Effect.mapError((cause) =>
              toWorkspaceProfileError(
                "deleteWorkspace",
                cause,
                "Failed to reconcile thread consensus after workspace deletion.",
              ),
            ),
          );
        const activeConcreteIds = new Set(nextConcreteWorkspaces.map((ws) => ws.id));
        const commands: OrchestrationV2Command[] = [];
        const settleWhenEmpty = unsettledAction?.kind !== "move";
        for (const threadId of affectedThreadIds) {
          const remaining = (remainingByThread.get(threadId) ?? []).filter((row) =>
            activeConcreteIds.has(row.workspaceId),
          );
          const threadCommands = yield* buildConsensusCommands(
            threadId,
            remaining,
            `ws-delete:${input.workspaceId}`,
            { settleWhenEmpty },
          );
          commands.push(...threadCommands);
        }
        if (commands.length > 0) {
          yield* reconcileGlobal(commands);
        }
      }

      if (Option.isSome(serverAuthOption) && serverAuthOption.value.clearWorkspaceProfileId) {
        yield* serverAuthOption.value
          .clearWorkspaceProfileId(input.workspaceId)
          .pipe(Effect.ignore);
      }

      if (movedEntries.length > 0) {
        yield* publish({ kind: "upsert", entries: movedEntries });
      }
      yield* publish({ kind: "workspace.deleted", workspaceId: input.workspaceId });

      const finalNormalized = normalizeWorkspaceProfiles(
        updated.workspaces,
        updated.defaultWorkspaceId,
      );
      return {
        workspaces: finalNormalized.workspaces,
        defaultWorkspaceId: finalNormalized.defaultWorkspaceId,
      };
    }),

    setDefaultWorkspace: Effect.fn("WorkspaceProfileService.setDefaultWorkspace")(function* (
      input: WorkspaceProfileSetDefaultInput,
    ) {
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("setDefaultWorkspace", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      if (!normalized.workspaces.some((ws) => ws.id === input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "setDefaultWorkspace",
          message: `Workspace "${input.workspaceId}" does not exist.`,
        });
      }
      const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
        normalized.workspaces,
        normalized.defaultWorkspaceId,
      );
      yield* materializeAllLegacyThreads(defaultConcreteWorkspaceId);
      const updated = yield* serverSettings
        .updateSettings({
          workspaces: normalized.workspaces,
          defaultWorkspaceId: input.workspaceId,
        })
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "setDefaultWorkspace",
              cause,
              "Failed to update default workspace.",
            ),
          ),
        );
      const snapshot = yield* listThreadStates();
      yield* publish({
        kind: "snapshot",
        states: snapshot.states,
        defaultWorkspaceId: snapshot.defaultWorkspaceId,
      });
      const finalNormalized = normalizeWorkspaceProfiles(
        updated.workspaces,
        updated.defaultWorkspaceId,
      );
      return {
        workspaces: finalNormalized.workspaces,
        defaultWorkspaceId: finalNormalized.defaultWorkspaceId,
      };
    }),

    setThreadVisibility: Effect.fn("WorkspaceProfileService.setThreadVisibility")(function* (
      input: WorkspaceProfileSetThreadVisibilityInput,
      reconcileGlobal?: (
        commands: ReadonlyArray<OrchestrationV2Command>,
      ) => Effect.Effect<void, never>,
    ) {
      if (isEverythingWorkspaceId(input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "setThreadVisibility",
          message: `Cannot change thread membership for the built-in "${EVERYTHING_WORKSPACE_PROFILE_NAME}" workspace.`,
        });
      }
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("setThreadVisibility", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const activeConcreteWorkspaceIds = new Set(
        getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id),
      );
      if (!activeConcreteWorkspaceIds.has(input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "setThreadVisibility",
          message: `Workspace "${input.workspaceId}" does not exist.`,
        });
      }
      const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
        normalized.workspaces,
        normalized.defaultWorkspaceId,
      );
      const baseline = yield* store
        .getThreadBaseline(input.threadId)
        .pipe(Effect.orElseSucceed(() => null));
      if (baseline !== null && !baseline.isListed) {
        return yield* new WorkspaceProfileError({
          operation: "setThreadVisibility",
          message:
            "Subthreads inherit workspace affinity from their parent thread and cannot have independent workspace visibility.",
        });
      }

      const existingRows = (yield* materializeLegacyThreadRows(
        input.threadId,
        defaultConcreteWorkspaceId,
      )).filter((row) => activeConcreteWorkspaceIds.has(row.workspaceId));
      const existing = existingRows.find((row) => row.workspaceId === input.workspaceId);
      const now = yield* nowIso();

      if (input.visible) {
        const rawSentFrom = input.sentFromWorkspaceId ?? null;
        const sentFromWorkspaceId =
          rawSentFrom !== null &&
          !isEverythingWorkspaceId(rawSentFrom) &&
          rawSentFrom !== input.workspaceId &&
          activeConcreteWorkspaceIds.has(rawSentFrom)
            ? rawSentFrom
            : null;
        const nextEntry: ThreadWorkspaceStateEntry = {
          threadId: input.threadId,
          workspaceId: input.workspaceId,
          seenAt: existing?.seenAt ?? now,
          lastSentAt: existing?.lastSentAt ?? null,
          sentFromWorkspaceId,
          settledAt: null,
          archivedAt: null,
          pinnedAt: existing?.pinnedAt ?? null,
          group: existing?.group ?? null,
        };
        yield* store
          .upsert(nextEntry)
          .pipe(
            Effect.mapError((cause) =>
              toWorkspaceProfileError(
                "setThreadVisibility",
                cause,
                "Failed to add thread to workspace.",
              ),
            ),
          );
        if (reconcileGlobal && baseline) {
          const commands: OrchestrationV2Command[] = [];
          if (baseline.archivedAt !== null) {
            commands.push({
              type: "thread.unarchive",
              commandId: CommandId.make(
                `ws-show:unarchive:${input.threadId}:${input.workspaceId}:${now}`,
              ),
              threadId: input.threadId,
            });
          }
          if (baseline.settledOverride === "settled") {
            commands.push({
              type: "thread.unsettle",
              commandId: CommandId.make(
                `ws-show:unsettle:${input.threadId}:${input.workspaceId}:${now}`,
              ),
              threadId: input.threadId,
              reason: "user",
            });
          }
          if (commands.length > 0) {
            yield* reconcileGlobal(commands);
          }
        }
      } else {
        const otherRows = existingRows.filter((row) => row.workspaceId !== input.workspaceId);
        if (otherRows.length > 0) {
          yield* store
            .deleteByThreadAndWorkspace(input.threadId, input.workspaceId)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "setThreadVisibility",
                  cause,
                  "Failed to remove thread from workspace.",
                ),
              ),
            );
          if (reconcileGlobal) {
            const commands = yield* buildConsensusCommands(
              input.threadId,
              otherRows,
              `ws-hide:${input.workspaceId}:${now}`,
            );
            if (commands.length > 0) {
              yield* reconcileGlobal(commands);
            }
          }
        } else {
          const archivedEntry: ThreadWorkspaceStateEntry = {
            threadId: input.threadId,
            workspaceId: input.workspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
            sentFromWorkspaceId: null,
            settledAt: existing?.settledAt ?? null,
            archivedAt: now,
            pinnedAt: null,
            group: existing?.group ?? null,
          };
          yield* store
            .upsert(archivedEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "setThreadVisibility",
                  cause,
                  "Failed to archive thread in workspace.",
                ),
              ),
            );
          if (reconcileGlobal && baseline && baseline.archivedAt === null) {
            yield* reconcileGlobal([
              {
                type: "thread.archive",
                commandId: CommandId.make(
                  `ws-hide:archive:${input.threadId}:${input.workspaceId}:${now}`,
                ),
                threadId: input.threadId,
              },
            ]);
          }
        }
      }

      const nextRows = (yield* store
        .listByThreadId(input.threadId)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "setThreadVisibility",
              cause,
              "Failed to read updated thread workspace states.",
            ),
          ),
        )).filter((row) => activeConcreteWorkspaceIds.has(row.workspaceId));
      yield* publish({
        kind: "thread.states.replaced",
        threadId: input.threadId,
        entries: nextRows,
      });
      return {
        threadId: input.threadId,
        workspaceId: input.workspaceId,
        visible: input.visible,
        states: nextRows,
      };
    }),

    listThreadStates,

    listThreadStatesForThreads: Effect.fn("WorkspaceProfileService.listThreadStatesForThreads")(
      function* (threadIds: ReadonlyArray<ThreadId>) {
        return yield* store
          .listByThreadIds(threadIds)
          .pipe(
            Effect.mapError((cause) =>
              toWorkspaceProfileError(
                "listThreadStatesForThreads",
                cause,
                "Failed to read thread workspace states.",
              ),
            ),
          );
      },
    ),

    listArchivedThreadIdsForWorkspace: Effect.fn(
      "WorkspaceProfileService.listArchivedThreadIdsForWorkspace",
    )(function* (workspaceProfileId?: T3WorkspaceProfileId | null) {
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "listArchivedThreadIdsForWorkspace",
            cause,
            "Failed to read settings.",
          ),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const targetWorkspace = resolveWorkspaceProfile(
        normalized.workspaces,
        workspaceProfileId,
        normalized.defaultWorkspaceId,
      );
      if (isEverythingWorkspaceId(targetWorkspace.id)) {
        return [] as ReadonlyArray<ThreadId>;
      }
      return yield* store
        .listArchivedOrHiddenThreadIdsForWorkspace(
          targetWorkspace.id,
          getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id),
        )
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "listArchivedThreadIdsForWorkspace",
              cause,
              "Failed to list archived threads for workspace.",
            ),
          ),
        );
    }),

    listArchivedThreadIdsForDefaultWorkspace: Effect.fn(
      "WorkspaceProfileService.listArchivedThreadIdsForDefaultWorkspace",
    )(function* () {
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError(
            "listArchivedThreadIdsForDefaultWorkspace",
            cause,
            "Failed to read settings.",
          ),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      if (isEverythingWorkspaceId(normalized.defaultWorkspaceId)) {
        return [] as ReadonlyArray<ThreadId>;
      }
      return yield* store
        .listArchivedOrHiddenThreadIdsForWorkspace(
          normalized.defaultWorkspaceId,
          getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id),
        )
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "listArchivedThreadIdsForDefaultWorkspace",
              cause,
              "Failed to list archived threads for default workspace.",
            ),
          ),
        );
    }),

    subscribeThreadStates: () =>
      Stream.unwrap(
        Effect.gen(function* () {
          const subscription = yield* PubSub.subscribe(pubsub);
          const initial = yield* listThreadStates();
          const initialEvent: WorkspaceThreadStateStreamEvent = {
            kind: "snapshot",
            states: initial.states,
            defaultWorkspaceId: initial.defaultWorkspaceId,
          };
          return Stream.concat(Stream.make(initialEvent), Stream.fromSubscription(subscription));
        }),
      ),

    get subscribeRawEvents() {
      return PubSub.subscribe(pubsub).pipe(
        Effect.map((subscription) => Stream.fromSubscription(subscription)),
      );
    },

    recordThreadCreated,
    copyThreadWorkspacesOnPromote,
    inheritThreadWorkspaces,
    clearSubthreadWorkspaceStates,

    dispatchCommand: Effect.fn("WorkspaceProfileService.dispatchCommand")(function* <E, R>(
      command: OrchestrationV2Command,
      dispatchGlobal: (
        command: OrchestrationV2Command,
      ) => Effect.Effect<WorkspaceProfileCommandDispatchResult, E, R>,
      fallbackWorkspaceProfileId?: T3WorkspaceProfileId | null,
    ) {
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("dispatchCommand", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const activeConcreteIds = new Set(
        getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id),
      );
      const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
        normalized.workspaces,
        normalized.defaultWorkspaceId,
      );
      const requestedWorkspaceId =
        ("workspaceProfileId" in command ? command.workspaceProfileId : undefined) ??
        fallbackWorkspaceProfileId ??
        undefined;
      const effectiveWorkspaceId = resolveActiveWorkspaceId(normalized, requestedWorkspaceId);
      const isEverything = isEverythingWorkspaceId(effectiveWorkspaceId);

      const isNonListedThread = (threadId: ThreadId) =>
        store.getThreadBaseline(threadId).pipe(
          Effect.map((baseline) => baseline !== null && !baseline.isListed),
          Effect.orElseSucceed(() => false),
        );

      switch (command.type) {
        case "thread.create": {
          const result = yield* dispatchGlobal(command);
          if (command.subagentParent === undefined && command.workflowRun === undefined) {
            yield* recordThreadCreated({
              threadId: command.threadId,
              workspaceProfileId: effectiveWorkspaceId,
              group: command.group ?? null,
            });
          }
          return result;
        }

        case "thread.fork": {
          const result = yield* dispatchGlobal(command);
          if (command.sideChat !== true && command.asSubagent !== true) {
            if (isEverything) {
              yield* inheritThreadWorkspaces({
                sourceThreadId: command.sourceThreadId,
                targetThreadId: command.targetThreadId,
              });
            } else {
              yield* recordThreadCreated({
                threadId: command.targetThreadId,
                workspaceProfileId: effectiveWorkspaceId,
              });
            }
          }
          return result;
        }

        case "thread.delete": {
          const result = yield* dispatchGlobal(command);
          yield* store
            .deleteByThreadId(command.threadId)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.delete",
                  cause,
                  "Failed to clean up workspace thread state.",
                ),
              ),
            );
          yield* publish({ kind: "thread.deleted", threadId: command.threadId });
          return result;
        }

        case "thread.visit": {
          const result = yield* dispatchGlobal(command);
          if (isEverything || (yield* isNonListedThread(command.threadId))) {
            return result;
          }
          const existingRows = yield* store
            .listByThreadId(command.threadId)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.visit",
                  cause,
                  "Failed to read thread workspace state.",
                ),
              ),
            );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          if (existing && existing.sentFromWorkspaceId !== null) {
            const nextEntry: ThreadWorkspaceStateEntry = {
              ...existing,
              sentFromWorkspaceId: null,
            };
            yield* store
              .upsert(nextEntry)
              .pipe(
                Effect.mapError((cause) =>
                  toWorkspaceProfileError(
                    "thread.visit",
                    cause,
                    "Failed to clear workspace sent-from status.",
                  ),
                ),
              );
            yield* publish({ kind: "upsert", entries: [nextEntry] });
          }
          return result;
        }

        case "message.dispatch": {
          const result = yield* dispatchGlobal(command);
          if (yield* isNonListedThread(command.threadId)) {
            return result;
          }
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            defaultConcreteWorkspaceId,
          );
          const now = yield* nowIso();
          if (isEverything) {
            const concreteRows = existingRows.filter((entry) =>
              activeConcreteIds.has(entry.workspaceId),
            );
            if (concreteRows.length > 0) {
              const unsettled = concreteRows
                .filter((entry) => entry.archivedAt === null && entry.settledAt !== null)
                .map((entry) => ({ ...entry, settledAt: null }));
              if (unsettled.length > 0) {
                yield* store
                  .upsertMany(unsettled)
                  .pipe(
                    Effect.mapError((cause) =>
                      toWorkspaceProfileError(
                        "message.dispatch",
                        cause,
                        "Failed to record workspace message activity.",
                      ),
                    ),
                  );
                yield* publish({ kind: "upsert", entries: unsettled });
              }
            } else {
              const fallbackEntry: ThreadWorkspaceStateEntry = {
                threadId: command.threadId,
                workspaceId: defaultConcreteWorkspaceId,
                seenAt: now,
                lastSentAt: now,
                sentFromWorkspaceId: null,
                settledAt: null,
                archivedAt: null,
                pinnedAt: null,
                group: null,
              };
              yield* store
                .upsert(fallbackEntry)
                .pipe(
                  Effect.mapError((cause) =>
                    toWorkspaceProfileError(
                      "message.dispatch",
                      cause,
                      "Failed to record workspace message activity.",
                    ),
                  ),
                );
              yield* publish({ kind: "upsert", entries: [fallbackEntry] });
            }
            return result;
          }
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: now,
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: existing?.archivedAt ?? null,
            pinnedAt: existing?.pinnedAt ?? null,
            group: existing?.group ?? null,
          };
          yield* store
            .upsert(nextEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "message.dispatch",
                  cause,
                  "Failed to record workspace message activity.",
                ),
              ),
            );
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.settle": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchGlobal(command);
          }
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            defaultConcreteWorkspaceId,
          );
          const now = yield* nowIso();
          const settledAt = command.settledAt
            ? IsoDateTime.make(DateTime.formatIso(command.settledAt))
            : now;
          if (isEverything) {
            const concreteRows = existingRows.filter((row) =>
              activeConcreteIds.has(row.workspaceId),
            );
            const targetRows =
              concreteRows.length > 0
                ? concreteRows
                : [
                    {
                      threadId: command.threadId,
                      workspaceId: defaultConcreteWorkspaceId,
                      seenAt: now,
                      lastSentAt: null,
                      sentFromWorkspaceId: null,
                      settledAt,
                      archivedAt: null,
                      pinnedAt: null,
                      group: null,
                    } satisfies ThreadWorkspaceStateEntry,
                  ];
            const settledEntries = targetRows.map((entry) => ({
              ...entry,
              sentFromWorkspaceId: null,
              settledAt,
              pinnedAt: null,
            }));
            yield* store
              .upsertMany(settledEntries)
              .pipe(
                Effect.mapError((cause) =>
                  toWorkspaceProfileError(
                    "thread.settle",
                    cause,
                    "Failed to persist global workspace settle.",
                  ),
                ),
              );
            for (const entry of settledEntries) {
              yield* updateWorkspaceDefaultViewPinOrGroup(entry.workspaceId, command.threadId, {
                kind: "unpin",
              });
            }
            yield* updateWorkspaceDefaultViewPinOrGroup(
              EVERYTHING_WORKSPACE_PROFILE_ID,
              command.threadId,
              { kind: "unpin" },
            );
            const result = yield* dispatchGlobal(command);
            yield* publish({ kind: "upsert", entries: settledEntries });
            return result;
          }
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
            sentFromWorkspaceId: null,
            settledAt,
            archivedAt: existing?.archivedAt ?? null,
            pinnedAt: null,
            group: existing?.group ?? null,
          };
          yield* store
            .upsert(nextEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.settle",
                  cause,
                  "Failed to persist per-workspace settle.",
                ),
              ),
            );
          yield* updateWorkspaceDefaultViewPinOrGroup(effectiveWorkspaceId, command.threadId, {
            kind: "unpin",
          });
          const allRows = (yield* store
            .listByThreadId(command.threadId)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError("thread.settle", cause, "Failed to read consensus rows."),
              ),
            )).filter((row) => activeConcreteIds.has(row.workspaceId) && row.archivedAt === null);
          const allSettled = allRows.length > 0 && allRows.every((row) => row.settledAt !== null);
          const result = allSettled
            ? yield* dispatchGlobal(command)
            : ({ sequence: yield* latestSequence(), replayed: false } as const);
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.unsettle": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchGlobal(command);
          }
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            defaultConcreteWorkspaceId,
          );
          const now = yield* nowIso();
          if (isEverything) {
            const concreteRows = existingRows.filter((row) =>
              activeConcreteIds.has(row.workspaceId),
            );
            const targetRows =
              concreteRows.length > 0
                ? concreteRows
                : [
                    {
                      threadId: command.threadId,
                      workspaceId: defaultConcreteWorkspaceId,
                      seenAt: now,
                      lastSentAt: null,
                      sentFromWorkspaceId: null,
                      settledAt: null,
                      archivedAt: null,
                      pinnedAt: null,
                      group: null,
                    } satisfies ThreadWorkspaceStateEntry,
                  ];
            const unsettledEntries = targetRows.map((entry) => ({
              ...entry,
              settledAt: null,
            }));
            yield* store
              .upsertMany(unsettledEntries)
              .pipe(
                Effect.mapError((cause) =>
                  toWorkspaceProfileError(
                    "thread.unsettle",
                    cause,
                    "Failed to persist global workspace unsettle.",
                  ),
                ),
              );
            const result = yield* dispatchGlobal(command);
            yield* publish({ kind: "upsert", entries: unsettledEntries });
            return result;
          }
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
            sentFromWorkspaceId: null,
            settledAt: null,
            archivedAt: existing?.archivedAt ?? null,
            pinnedAt: existing?.pinnedAt ?? null,
            group: existing?.group ?? null,
          };
          yield* store
            .upsert(nextEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.unsettle",
                  cause,
                  "Failed to persist per-workspace unsettle.",
                ),
              ),
            );
          const result = yield* dispatchGlobal(command);
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.auto-settle": {
          const result = yield* dispatchGlobal(command);
          if (yield* isNonListedThread(command.threadId)) {
            return result;
          }
          const existingRows = yield* store
            .listByThreadId(command.threadId)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.auto-settle",
                  cause,
                  "Failed to read workspace thread states.",
                ),
              ),
            );
          if (existingRows.length > 0) {
            const now = yield* nowIso();
            const settledAt = command.settledAt
              ? IsoDateTime.make(DateTime.formatIso(command.settledAt))
              : now;
            const updates = existingRows
              .filter((row) => activeConcreteIds.has(row.workspaceId) && row.settledAt === null)
              .map((row) => ({ ...row, sentFromWorkspaceId: null, settledAt, pinnedAt: null }));
            if (updates.length > 0) {
              yield* store
                .upsertMany(updates)
                .pipe(
                  Effect.mapError((cause) =>
                    toWorkspaceProfileError(
                      "thread.auto-settle",
                      cause,
                      "Failed to update workspace auto-settle state.",
                    ),
                  ),
                );
              yield* publish({ kind: "upsert", entries: updates });
            }
          }
          return result;
        }

        case "thread.archive": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchGlobal(command);
          }
          // Archiving always applies globally across all workspaces.
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            defaultConcreteWorkspaceId,
          );
          const now = yield* nowIso();
          const concreteRows = existingRows.filter((row) => activeConcreteIds.has(row.workspaceId));
          const archivedEntries: ThreadWorkspaceStateEntry[] =
            concreteRows.length > 0
              ? concreteRows.map((entry) => ({
                  ...entry,
                  sentFromWorkspaceId: null,
                  archivedAt: now,
                  pinnedAt: null,
                }))
              : [
                  {
                    threadId: command.threadId,
                    workspaceId: isEverything ? defaultConcreteWorkspaceId : effectiveWorkspaceId,
                    seenAt: now,
                    lastSentAt: null,
                    sentFromWorkspaceId: null,
                    settledAt: null,
                    archivedAt: now,
                    pinnedAt: null,
                    group: null,
                  },
                ];
          yield* store
            .upsertMany(archivedEntries)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.archive",
                  cause,
                  "Failed to persist global workspace archive.",
                ),
              ),
            );
          const result = yield* dispatchGlobal(command);
          yield* publish({ kind: "upsert", entries: archivedEntries });
          return result;
        }

        case "thread.unarchive": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchGlobal(command);
          }
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            defaultConcreteWorkspaceId,
          );
          const now = yield* nowIso();
          if (isEverything) {
            const concreteRows = existingRows.filter((row) =>
              activeConcreteIds.has(row.workspaceId),
            );
            const targetRows =
              concreteRows.length > 0
                ? concreteRows
                : [
                    {
                      threadId: command.threadId,
                      workspaceId: defaultConcreteWorkspaceId,
                      seenAt: now,
                      lastSentAt: null,
                      sentFromWorkspaceId: null,
                      settledAt: null,
                      archivedAt: null,
                      pinnedAt: null,
                      group: null,
                    } satisfies ThreadWorkspaceStateEntry,
                  ];
            const unarchivedEntries = targetRows.map((entry) => ({
              ...entry,
              sentFromWorkspaceId: null,
              archivedAt: null,
            }));
            yield* store
              .upsertMany(unarchivedEntries)
              .pipe(
                Effect.mapError((cause) =>
                  toWorkspaceProfileError(
                    "thread.unarchive",
                    cause,
                    "Failed to persist global workspace unarchive.",
                  ),
                ),
              );
            const result = yield* dispatchGlobal(command);
            yield* publish({ kind: "upsert", entries: unarchivedEntries });
            return result;
          }
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
            sentFromWorkspaceId: null,
            settledAt: existing?.settledAt ?? null,
            archivedAt: null,
            pinnedAt: existing?.pinnedAt ?? null,
            group: existing?.group ?? null,
          };
          yield* store
            .upsert(nextEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.unarchive",
                  cause,
                  "Failed to persist per-workspace unarchive.",
                ),
              ),
            );
          const baseline = yield* store
            .getThreadBaseline(command.threadId)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError("thread.unarchive", cause, "Failed to read thread state."),
              ),
            );
          const result =
            baseline === null || baseline.archivedAt !== null
              ? yield* dispatchGlobal(command)
              : ({ sequence: yield* latestSequence(), replayed: false } as const);
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.pin": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchGlobal(command);
          }
          if (isEverything) {
            yield* updateWorkspaceDefaultViewPinOrGroup(
              EVERYTHING_WORKSPACE_PROFILE_ID,
              command.threadId,
              { kind: "pin" },
            );
            return yield* dispatchGlobal(command);
          }
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            defaultConcreteWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
            sentFromWorkspaceId: existing?.sentFromWorkspaceId ?? null,
            settledAt: null,
            archivedAt: existing?.archivedAt ?? null,
            pinnedAt: existing?.pinnedAt ?? now,
            group: existing?.group ?? null,
          };
          yield* store
            .upsert(nextEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.pin",
                  cause,
                  "Failed to persist per-workspace pin.",
                ),
              ),
            );
          yield* updateWorkspaceDefaultViewPinOrGroup(effectiveWorkspaceId, command.threadId, {
            kind: "pin",
          });
          let result: WorkspaceProfileCommandDispatchResult;
          if (effectiveWorkspaceId === defaultConcreteWorkspaceId) {
            result = yield* dispatchGlobal(command);
          } else {
            const baseline = yield* store
              .getThreadBaseline(command.threadId)
              .pipe(Effect.orElseSucceed(() => null));
            if (baseline?.settledOverride === "settled") {
              result = yield* dispatchGlobal({
                type: "thread.unsettle",
                commandId: CommandId.make(`${command.commandId}:unsettle`),
                threadId: command.threadId,
                reason: "user",
              });
            } else {
              result = { sequence: yield* latestSequence(), replayed: false };
            }
          }
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.unpin": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchGlobal(command);
          }
          if (isEverything) {
            yield* updateWorkspaceDefaultViewPinOrGroup(
              EVERYTHING_WORKSPACE_PROFILE_ID,
              command.threadId,
              { kind: "unpin" },
            );
            return yield* dispatchGlobal(command);
          }
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            defaultConcreteWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
            sentFromWorkspaceId: existing?.sentFromWorkspaceId ?? null,
            settledAt: existing?.settledAt ?? null,
            archivedAt: existing?.archivedAt ?? null,
            pinnedAt: null,
            group: existing?.group ?? null,
          };
          yield* store
            .upsert(nextEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.unpin",
                  cause,
                  "Failed to persist per-workspace unpin.",
                ),
              ),
            );
          yield* updateWorkspaceDefaultViewPinOrGroup(effectiveWorkspaceId, command.threadId, {
            kind: "unpin",
          });
          const result =
            effectiveWorkspaceId === defaultConcreteWorkspaceId
              ? yield* dispatchGlobal(command)
              : ({ sequence: yield* latestSequence(), replayed: false } as const);
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.group.set": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchGlobal(command);
          }
          if (isEverything) {
            yield* updateWorkspaceDefaultViewPinOrGroup(
              EVERYTHING_WORKSPACE_PROFILE_ID,
              command.threadId,
              { kind: "group", group: command.group },
            );
            return yield* dispatchGlobal(command);
          }
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            defaultConcreteWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
            sentFromWorkspaceId: existing?.sentFromWorkspaceId ?? null,
            settledAt: existing?.settledAt ?? null,
            archivedAt: existing?.archivedAt ?? null,
            pinnedAt: existing?.pinnedAt ?? null,
            group: command.group,
          };
          yield* store
            .upsert(nextEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.group.set",
                  cause,
                  "Failed to persist per-workspace group.",
                ),
              ),
            );
          yield* updateWorkspaceDefaultViewPinOrGroup(effectiveWorkspaceId, command.threadId, {
            kind: "group",
            group: command.group,
          });
          const result =
            effectiveWorkspaceId === defaultConcreteWorkspaceId
              ? yield* dispatchGlobal(command)
              : ({ sequence: yield* latestSequence(), replayed: false } as const);
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        default:
          return yield* dispatchGlobal(command);
      }
    }),

    projectShellForVanilla: Effect.fn("WorkspaceProfileService.projectShellForVanilla")(function* (
      shell: OrchestrationV2ThreadShell,
      workspaceProfileId?: T3WorkspaceProfileId | null,
    ) {
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("projectShellForVanilla", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const activeConcreteIds = new Set(
        getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id),
      );
      const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
        normalized.workspaces,
        normalized.defaultWorkspaceId,
      );
      const ownerInfo = (yield* resolveVanillaOwnersForShells([shell])).get(shell.id) ?? {
        ownerThreadId: shell.id,
        ownerArchivedAt: null,
      };
      const states = (yield* store
        .listByThreadId(ownerInfo.ownerThreadId)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "projectShellForVanilla",
              cause,
              "Failed to read thread workspace state.",
            ),
          ),
        )).filter((row) => activeConcreteIds.has(row.workspaceId));
      const targetWorkspaceProfile = resolveWorkspaceProfile(
        normalized.workspaces,
        workspaceProfileId,
        normalized.defaultWorkspaceId,
      );
      return projectThreadShellForVanillaWorkspace(shell, {
        defaultWorkspaceId: normalized.defaultWorkspaceId,
        defaultConcreteWorkspaceId,
        targetWorkspaceId: targetWorkspaceProfile.id,
        targetWorkspaceProfile,
        environmentId,
        statesForThread: states,
        ownerArchivedAt: ownerInfo.ownerArchivedAt,
      });
    }),

    projectShellsForVanilla: Effect.fn("WorkspaceProfileService.projectShellsForVanilla")(
      function* (
        shells: ReadonlyArray<OrchestrationV2ThreadShell>,
        workspaceProfileId?: T3WorkspaceProfileId | null,
      ) {
        if (shells.length === 0) return shells;
        const settings = yield* serverSettings.getSettings.pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError("projectShellsForVanilla", cause, "Failed to read settings."),
          ),
        );
        const normalized = normalizeWorkspaceProfiles(
          settings.workspaces,
          settings.defaultWorkspaceId,
        );
        const activeConcreteIds = new Set(
          getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id),
        );
        const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
          normalized.workspaces,
          normalized.defaultWorkspaceId,
        );
        const ownerByThreadId = yield* resolveVanillaOwnersForShells(shells);
        const ownerIds = Array.from(
          new Set(shells.map((shell) => ownerByThreadId.get(shell.id)?.ownerThreadId ?? shell.id)),
        );
        const statesByThread = yield* store
          .listByThreadIds(ownerIds)
          .pipe(
            Effect.mapError((cause) =>
              toWorkspaceProfileError(
                "projectShellsForVanilla",
                cause,
                "Failed to read thread workspace states.",
              ),
            ),
          );
        const targetWorkspaceProfile = resolveWorkspaceProfile(
          normalized.workspaces,
          workspaceProfileId,
          normalized.defaultWorkspaceId,
        );
        return shells.map((shell) => {
          const ownerInfo = ownerByThreadId.get(shell.id);
          const ownerThreadId = ownerInfo?.ownerThreadId ?? shell.id;
          return projectThreadShellForVanillaWorkspace(shell, {
            defaultWorkspaceId: normalized.defaultWorkspaceId,
            defaultConcreteWorkspaceId,
            targetWorkspaceId: targetWorkspaceProfile.id,
            targetWorkspaceProfile,
            environmentId,
            statesForThread: (statesByThread.get(ownerThreadId) ?? []).filter((row) =>
              activeConcreteIds.has(row.workspaceId),
            ),
            ownerArchivedAt: ownerInfo?.ownerArchivedAt ?? null,
          });
        });
      },
    ),
  };
});

export const layer = Layer.effect(WorkspaceProfileService, make);
