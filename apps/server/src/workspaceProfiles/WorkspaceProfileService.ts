import {
  CommandId,
  type EnvironmentId,
  IsoDateTime,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  isListedThreadLineage,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadShell,
  sameThreadGroup,
  type ThreadGroup,
} from "@t3tools/contracts/orchestrationV2";
import {
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
} from "@t3tools/contracts/threadViews";
import {
  EVERYTHING_WORKSPACE_PROFILE_ID,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts/workspaceProfileId";
import {
  createWorkspaceProfileId,
  EVERYTHING_WORKSPACE_PROFILE_NAME,
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  normalizeWorkspaceProfile,
  normalizeWorkspaceProfiles,
  resolveDefaultConcreteWorkspaceId,
  resolveWorkspaceProfile,
  sanitizeWorkspaceProfileName,
  type T3WorkspaceProfile,
  type ThreadWorkspaceStateEntry,
  type WorkspaceProfileCreateInput,
  type WorkspaceProfileCreateResult,
  type WorkspaceProfileDeleteInput,
  WorkspaceProfileError,
  type WorkspaceProfileMutationResult,
  type WorkspaceProfileRenameInput,
  type WorkspaceProfileSetDefaultInput,
  type WorkspaceProfileSetThreadVisibilityInput,
  type WorkspaceProfileSetThreadVisibilityResult,
  type WorkspaceThreadStateSnapshot,
  type WorkspaceThreadStateStreamEvent,
} from "@t3tools/contracts/workspaceProfiles";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schedule from "effect/Schedule";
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

const MAX_HANDLED_COMMAND_IDS = 2048;

const SYNCED_GLOBAL_THREAD_EVENT_TYPES: ReadonlySet<OrchestrationV2DomainEvent["type"]> = new Set([
  "thread.settled",
  "thread.unsettled",
  "thread.archived",
  "thread.unarchived",
  "thread.deleted",
  "thread.pinned",
  "thread.unpinned",
]);

function toWorkspaceProfileError(operation: string, cause: unknown, fallbackMessage: string) {
  if (isWorkspaceProfileError(cause)) return cause;
  const detail = cause instanceof Error ? cause.message : fallbackMessage;
  return new WorkspaceProfileError({
    operation,
    message: detail || fallbackMessage,
    cause,
  });
}

const mapProfileError = (operation: string, fallbackMessage: string) =>
  Effect.mapError((cause: unknown) => toWorkspaceProfileError(operation, cause, fallbackMessage));

function scopedKey(environmentId: EnvironmentId | undefined, threadId: ThreadId): string | null {
  return environmentId === undefined ? null : `${environmentId}:${threadId}`;
}

function baselineToLegacyEntry(
  baseline: WorkspaceProfileStore.ThreadBaselineSnapshot,
  workspaceId: T3WorkspaceProfileId,
): ThreadWorkspaceStateEntry {
  return {
    threadId: baseline.threadId,
    workspaceId,
    seenAt: baseline.createdAt,
    lastSentAt: baseline.createdAt,
    sentFromWorkspaceId: null,
    settledAt:
      baseline.settledOverride === "settled" ? (baseline.settledAt ?? baseline.createdAt) : null,
    archivedAt: baseline.archivedAt,
    pinnedAt: baseline.pinnedAt,
    group: baseline.group,
  };
}

type WorkspaceStateEntryPatch = Partial<
  Pick<
    ThreadWorkspaceStateEntry,
    "lastSentAt" | "sentFromWorkspaceId" | "settledAt" | "archivedAt" | "pinnedAt" | "group"
  >
>;

function makeEntry(
  existing: ThreadWorkspaceStateEntry | undefined,
  threadId: ThreadId,
  workspaceId: T3WorkspaceProfileId,
  now: IsoDateTime,
  patch: WorkspaceStateEntryPatch,
): ThreadWorkspaceStateEntry {
  return {
    threadId,
    workspaceId,
    seenAt: existing?.seenAt ?? now,
    lastSentAt: patch.lastSentAt !== undefined ? patch.lastSentAt : (existing?.lastSentAt ?? null),
    sentFromWorkspaceId:
      patch.sentFromWorkspaceId !== undefined
        ? patch.sentFromWorkspaceId
        : (existing?.sentFromWorkspaceId ?? null),
    settledAt: patch.settledAt !== undefined ? patch.settledAt : (existing?.settledAt ?? null),
    archivedAt: patch.archivedAt !== undefined ? patch.archivedAt : (existing?.archivedAt ?? null),
    pinnedAt: patch.pinnedAt !== undefined ? patch.pinnedAt : (existing?.pinnedAt ?? null),
    group: patch.group !== undefined ? patch.group : (existing?.group ?? null),
  };
}

type DefaultViewPinOrGroupChange =
  | { readonly kind: "pin" }
  | { readonly kind: "unpin" }
  | { readonly kind: "group"; readonly group: ThreadGroup | null };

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

    readonly listArchivedThreadIdsForWorkspace: (
      workspaceProfileId?: T3WorkspaceProfileId | null,
    ) => Effect.Effect<ReadonlyArray<ThreadId>, WorkspaceProfileError>;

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

    readonly syncGlobalThreadGroup: (input: {
      readonly threadId: ThreadId;
      readonly group: ThreadGroup | null;
    }) => Effect.Effect<void, WorkspaceProfileError>;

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
  const handledCommandIds = new Set<CommandId>();

  const recordHandledCommandId = (commandId: CommandId) => {
    handledCommandIds.delete(commandId);
    handledCommandIds.add(commandId);
    if (handledCommandIds.size > MAX_HANDLED_COMMAND_IDS) {
      const oldest = handledCommandIds.values().next().value;
      if (oldest !== undefined) handledCommandIds.delete(oldest);
    }
  };

  const toIso = (dt: DateTime.Utc): IsoDateTime => IsoDateTime.make(DateTime.formatIso(dt));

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

  const loadNormalizedWorkspaces = Effect.fn("WorkspaceProfileService.loadNormalizedWorkspaces")(
    function* (operation: string) {
      const settings = yield* serverSettings.getSettings.pipe(
        mapProfileError(operation, "Failed to read settings."),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const concreteWorkspaces = getConcreteWorkspaceProfiles(normalized.workspaces);
      const activeConcreteIds = new Set(concreteWorkspaces.map((ws) => ws.id));
      const defaultConcreteWorkspaceId = resolveDefaultConcreteWorkspaceId(
        normalized.workspaces,
        normalized.defaultWorkspaceId,
      );
      return {
        settings,
        normalized,
        concreteWorkspaces,
        activeConcreteIds,
        defaultConcreteWorkspaceId,
      };
    },
  );

  const materializeLegacyThreadRows = Effect.fn(
    "WorkspaceProfileService.materializeLegacyThreadRows",
  )(function* (threadId: ThreadId, defaultConcreteWorkspaceId: T3WorkspaceProfileId) {
    const existing = yield* store
      .listByThreadId(threadId)
      .pipe(
        mapProfileError("materializeLegacyThreadRows", "Failed to read workspace thread state."),
      );
    const concreteExisting = existing.filter(
      (entry) => !isEverythingWorkspaceId(entry.workspaceId),
    );
    if (concreteExisting.length > 0) return concreteExisting;
    const baseline = yield* store
      .getThreadBaseline(threadId)
      .pipe(mapProfileError("materializeLegacyThreadRows", "Failed to read thread state."));
    if (baseline === null || !baseline.isListed) {
      return [] as ReadonlyArray<ThreadWorkspaceStateEntry>;
    }
    const legacyRow = baselineToLegacyEntry(baseline, defaultConcreteWorkspaceId);
    yield* store
      .upsert(legacyRow)
      .pipe(
        mapProfileError("materializeLegacyThreadRows", "Failed to persist legacy thread state."),
      );
    return [legacyRow] as ReadonlyArray<ThreadWorkspaceStateEntry>;
  });

  const materializeAllLegacyThreads = Effect.fn(
    "WorkspaceProfileService.materializeAllLegacyThreads",
  )(function* (defaultConcreteWorkspaceId: T3WorkspaceProfileId) {
    const baselines = yield* store
      .listExistingNonDeletedThreads()
      .pipe(mapProfileError("materializeAllLegacyThreads", "Failed to list existing threads."));
    if (baselines.length === 0) return baselines;
    const existingByThread = yield* store
      .listByThreadIds(baselines.map((b) => b.threadId))
      .pipe(
        mapProfileError("materializeAllLegacyThreads", "Failed to read existing thread states."),
      );
    const toInsert: ThreadWorkspaceStateEntry[] = [];
    for (const baseline of baselines) {
      const concreteExisting = (existingByThread.get(baseline.threadId) ?? []).filter(
        (entry) => !isEverythingWorkspaceId(entry.workspaceId),
      );
      if (concreteExisting.length > 0) continue;
      toInsert.push(baselineToLegacyEntry(baseline, defaultConcreteWorkspaceId));
    }
    if (toInsert.length > 0) {
      yield* store
        .upsertMany(toInsert)
        .pipe(
          mapProfileError(
            "materializeAllLegacyThreads",
            "Failed to materialize legacy thread ownership.",
          ),
        );
    }
    return baselines;
  });

  const updateWorkspacesDefaultViewPinOrGroup = Effect.fn(
    "WorkspaceProfileService.updateWorkspacesDefaultViewPinOrGroup",
  )(function* (
    workspaceIds: ReadonlyArray<T3WorkspaceProfileId>,
    threadId: ThreadId,
    change: DefaultViewPinOrGroupChange,
    options?: { readonly onlyIfDefined?: boolean },
  ) {
    const key = scopedKey(environmentId, threadId);
    if (key === null || workspaceIds.length === 0) return;
    const targetIds = new Set(workspaceIds);
    const { settings, normalized } = yield* loadNormalizedWorkspaces("updateWorkspaceDefaultView");
    const onlyIfDefined = options?.onlyIfDefined === true;
    let changed = false;
    const nextWorkspaces: T3WorkspaceProfile[] = [];

    for (const target of normalized.workspaces) {
      if (!targetIds.has(target.id)) {
        nextWorkspaces.push(target);
        continue;
      }
      let updatedTarget: T3WorkspaceProfile = target;
      if (change.kind === "pin") {
        if (!onlyIfDefined || target.defaultViewPinnedThreadKeys !== undefined) {
          const current = target.defaultViewPinnedThreadKeys ?? [];
          if (!current.includes(key)) {
            updatedTarget = {
              ...target,
              defaultViewPinnedThreadKeys: [key, ...current],
            };
          }
        }
      } else if (change.kind === "unpin") {
        if (target.defaultViewPinnedThreadKeys?.includes(key)) {
          updatedTarget = {
            ...target,
            defaultViewPinnedThreadKeys: target.defaultViewPinnedThreadKeys.filter(
              (k) => k !== key,
            ),
          };
        }
      } else if (!onlyIfDefined || target.defaultViewGroups !== undefined) {
        const existingGroup = target.defaultViewGroups?.[key];
        const groupUnchanged =
          change.group === null
            ? existingGroup === undefined
            : existingGroup !== undefined && sameThreadGroup(existingGroup, change.group);
        if (!groupUnchanged || target.defaultViewGroups === undefined) {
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
      }
      if (updatedTarget !== target) changed = true;
      nextWorkspaces.push(updatedTarget);
    }

    if (!changed) return;
    const now = yield* nowIso();
    const stampedUpdatedAt = nextWorkspacesUpdatedAt(settings.workspacesUpdatedAt, now);
    const stampedWorkspaces = nextWorkspaces.map((ws, index) =>
      ws === normalized.workspaces[index] ? ws : { ...ws, updatedAt: stampedUpdatedAt },
    );
    yield* serverSettings
      .updateSettings({
        workspaces: stampedWorkspaces,
        workspacesUpdatedAt: stampedUpdatedAt,
      })
      .pipe(
        mapProfileError(
          "updateWorkspaceDefaultView",
          "Failed to persist workspace default view overrides.",
        ),
      );
  });

  const updateWorkspaceDefaultViewPinOrGroup = (
    workspaceId: T3WorkspaceProfileId,
    threadId: ThreadId,
    change: DefaultViewPinOrGroupChange,
  ) => updateWorkspacesDefaultViewPinOrGroup([workspaceId], threadId, change);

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
    const { normalized, activeConcreteIds } = yield* loadNormalizedWorkspaces("listThreadStates");
    const rows = yield* store
      .listAll()
      .pipe(mapProfileError("listThreadStates", "Failed to read thread states."));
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
      const { normalized, defaultConcreteWorkspaceId } =
        yield* loadNormalizedWorkspaces("recordThreadCreated");
      const effectiveWorkspaceId = resolveConcreteWorkspaceId(normalized, input.workspaceProfileId);
      const existingRows = input.reuseExistingThread
        ? yield* materializeLegacyThreadRows(input.threadId, defaultConcreteWorkspaceId)
        : yield* store
            .listByThreadId(input.threadId)
            .pipe(mapProfileError("recordThreadCreated", "Failed to read thread workspace state."));
      const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
      const now = yield* nowIso();
      const nextEntry = makeEntry(existing, input.threadId, effectiveWorkspaceId, now, {
        lastSentAt: now,
        sentFromWorkspaceId: null,
        settledAt: null,
        archivedAt: null,
        ...(input.group !== undefined ? { group: input.group } : {}),
      });
      yield* store
        .upsert(nextEntry)
        .pipe(mapProfileError("recordThreadCreated", "Failed to record workspace ownership."));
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
          mapProfileError(
            "resolveVanillaOwnersForShells",
            "Failed to read ancestor thread lineages.",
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
    const { normalized, activeConcreteIds } = yield* loadNormalizedWorkspaces(input.operation);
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
          mapProfileError(input.operation, "Failed to read source thread workspace state."),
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

  const persistInheritedEntries = Effect.fn("WorkspaceProfileService.persistInheritedEntries")(
    function* (input: {
      readonly operation: string;
      readonly threadId: ThreadId;
      readonly entries: ReadonlyArray<ThreadWorkspaceStateEntry>;
      readonly replaceExisting: boolean;
      readonly group?: ThreadGroup | null | undefined;
    }) {
      if (input.replaceExisting) {
        yield* store
          .replaceByThreadId(input.threadId, input.entries)
          .pipe(
            mapProfileError(
              input.operation,
              "Failed to replace workspace ownership for promoted thread.",
            ),
          );
        yield* publish({
          kind: "thread.states.replaced",
          threadId: input.threadId,
          entries: input.entries,
        });
        return;
      }
      if (input.entries.length === 0) return;
      yield* store
        .upsertMany(input.entries)
        .pipe(mapProfileError(input.operation, "Failed to persist workspace ownership."));
      if (input.group !== undefined && input.group !== null) {
        for (const entry of input.entries) {
          yield* updateWorkspaceDefaultViewPinOrGroup(entry.workspaceId, input.threadId, {
            kind: "group",
            group: input.group,
          });
        }
      }
      yield* publish({ kind: "upsert", entries: input.entries });
    },
  );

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

    const entries: ThreadWorkspaceStateEntry[] = targetWorkspaceIds.map((workspaceId) =>
      makeEntry(undefined, input.promotedThreadId, workspaceId, now, {
        lastSentAt: sourceRowByWorkspace.get(workspaceId)?.lastSentAt ?? null,
        settledAt: promotedSettledAt,
      }),
    );

    const existingPromotedRows = yield* store
      .listByThreadId(input.promotedThreadId)
      .pipe(
        mapProfileError(
          "copyThreadWorkspacesOnPromote",
          "Failed to read promoted thread workspace state.",
        ),
      );
    yield* persistInheritedEntries({
      operation: "copyThreadWorkspacesOnPromote",
      threadId: input.promotedThreadId,
      entries,
      replaceExisting: existingPromotedRows.length > 0,
    });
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
          mapProfileError(
            "inheritThreadWorkspaces",
            "Failed to read target thread workspace state.",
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
      const entries: ThreadWorkspaceStateEntry[] = targetWorkspaceIds.map((workspaceId) =>
        makeEntry(undefined, input.targetThreadId, workspaceId, now, {
          lastSentAt: now,
          group,
        }),
      );
      yield* persistInheritedEntries({
        operation: "inheritThreadWorkspaces",
        threadId: input.targetThreadId,
        entries,
        replaceExisting: false,
        group,
      });
      return entries;
    },
  );

  const clearSubthreadWorkspaceStates = Effect.fn(
    "WorkspaceProfileService.clearSubthreadWorkspaceStates",
  )(function* (threadId: ThreadId) {
    const existing = yield* store
      .listByThreadId(threadId)
      .pipe(
        mapProfileError(
          "clearSubthreadWorkspaceStates",
          "Failed to read subthread workspace state.",
        ),
      );
    if (existing.length === 0) return;
    yield* store
      .deleteByThreadId(threadId)
      .pipe(
        mapProfileError(
          "clearSubthreadWorkspaceStates",
          "Failed to clear subthread workspace state.",
        ),
      );
    yield* publish({
      kind: "thread.states.replaced",
      threadId,
      entries: [],
    });
  });

  const syncGlobalThreadGroup = Effect.fn("WorkspaceProfileService.syncGlobalThreadGroup")(
    function* (input: { readonly threadId: ThreadId; readonly group: ThreadGroup | null }) {
      const baseline = yield* store
        .getThreadBaseline(input.threadId)
        .pipe(Effect.orElseSucceed(() => null));
      if (baseline !== null && !baseline.isListed) return;
      const { activeConcreteIds, defaultConcreteWorkspaceId } =
        yield* loadNormalizedWorkspaces("syncGlobalThreadGroup");
      const existingRows = (yield* store
        .listByThreadId(input.threadId)
        .pipe(
          mapProfileError("syncGlobalThreadGroup", "Failed to read workspace thread state."),
        )).filter((row) => activeConcreteIds.has(row.workspaceId));
      const updates = existingRows
        .filter((row) => !sameThreadGroup(row.group, input.group))
        .map((row) => ({ ...row, group: input.group }));
      if (updates.length > 0) {
        yield* store
          .upsertMany(updates)
          .pipe(mapProfileError("syncGlobalThreadGroup", "Failed to sync workspace group state."));
        yield* publish({ kind: "upsert", entries: updates });
      }
      const targetWorkspaceIds = [
        ...(existingRows.length > 0
          ? existingRows.map((row) => row.workspaceId)
          : [defaultConcreteWorkspaceId]),
        EVERYTHING_WORKSPACE_PROFILE_ID,
      ];
      yield* updateWorkspacesDefaultViewPinOrGroup(
        targetWorkspaceIds,
        input.threadId,
        { kind: "group", group: input.group },
        { onlyIfDefined: true },
      );
    },
  );

  const syncGlobalDomainEvent = Effect.fn("WorkspaceProfileService.syncGlobalDomainEvent")(
    function* (projected: {
      readonly sequence: number;
      readonly commandId: CommandId | null;
      readonly event: OrchestrationV2DomainEvent | null;
    }) {
      const event = projected.event;
      if (event === null) return;
      if (projected.commandId !== null && handledCommandIds.has(projected.commandId)) return;

      const threadId = event.threadId;
      if (event.type === "thread.deleted") {
        const existing = yield* store
          .listByThreadId(threadId)
          .pipe(mapProfileError("syncGlobalDomainEvent", "Failed to read workspace thread state."));
        if (existing.length > 0) {
          yield* store
            .deleteByThreadId(threadId)
            .pipe(
              mapProfileError("syncGlobalDomainEvent", "Failed to delete workspace thread state."),
            );
          yield* publish({ kind: "thread.deleted", threadId });
        }
        return;
      }

      if (
        event.type !== "thread.settled" &&
        event.type !== "thread.unsettled" &&
        event.type !== "thread.archived" &&
        event.type !== "thread.unarchived" &&
        event.type !== "thread.pinned" &&
        event.type !== "thread.unpinned"
      ) {
        return;
      }

      if (
        event.payload.delegatedFrom != null ||
        (event.payload.lineage !== undefined && !isListedThreadLineage(event.payload.lineage))
      ) {
        return;
      }

      const { normalized, activeConcreteIds, defaultConcreteWorkspaceId } =
        yield* loadNormalizedWorkspaces("syncGlobalDomainEvent");
      const existingRows = (yield* store
        .listByThreadId(threadId)
        .pipe(
          mapProfileError("syncGlobalDomainEvent", "Failed to read workspace thread state."),
        )).filter((row) => activeConcreteIds.has(row.workspaceId));

      const allWorkspaceIds = normalized.workspaces.map((ws) => ws.id);

      switch (event.type) {
        case "thread.settled": {
          const eventSettledAt = toIso(event.payload.settledAt ?? event.occurredAt);
          const updates = existingRows
            .filter(
              (row) =>
                row.archivedAt === null &&
                (row.settledAt === null ||
                  row.sentFromWorkspaceId !== null ||
                  row.pinnedAt !== null),
            )
            .map((row) => ({
              ...row,
              sentFromWorkspaceId: null,
              settledAt: eventSettledAt,
              pinnedAt: null,
            }));
          if (updates.length > 0) {
            yield* store
              .upsertMany(updates)
              .pipe(
                mapProfileError(
                  "syncGlobalDomainEvent",
                  "Failed to persist global workspace settle.",
                ),
              );
            yield* publish({ kind: "upsert", entries: updates });
          }
          yield* updateWorkspacesDefaultViewPinOrGroup(allWorkspaceIds, threadId, {
            kind: "unpin",
          });
          return;
        }

        case "thread.unsettled": {
          const updates = existingRows
            .filter((row) => row.archivedAt === null && row.settledAt !== null)
            .map((row) => ({ ...row, settledAt: null }));
          if (updates.length > 0) {
            yield* store
              .upsertMany(updates)
              .pipe(
                mapProfileError(
                  "syncGlobalDomainEvent",
                  "Failed to persist global workspace unsettle.",
                ),
              );
            yield* publish({ kind: "upsert", entries: updates });
          }
          return;
        }

        case "thread.archived": {
          const eventArchivedAt = toIso(event.payload.archivedAt ?? event.occurredAt);
          const updates = existingRows
            .filter(
              (row) =>
                row.archivedAt === null ||
                row.sentFromWorkspaceId !== null ||
                row.pinnedAt !== null,
            )
            .map((row) => ({
              ...row,
              sentFromWorkspaceId: null,
              archivedAt: eventArchivedAt,
              pinnedAt: null,
            }));
          if (updates.length > 0) {
            yield* store
              .upsertMany(updates)
              .pipe(
                mapProfileError(
                  "syncGlobalDomainEvent",
                  "Failed to persist global workspace archive.",
                ),
              );
            yield* publish({ kind: "upsert", entries: updates });
          }
          yield* updateWorkspacesDefaultViewPinOrGroup(allWorkspaceIds, threadId, {
            kind: "unpin",
          });
          return;
        }

        case "thread.unarchived": {
          const updates = existingRows
            .filter((row) => row.archivedAt !== null || row.sentFromWorkspaceId !== null)
            .map((row) => ({ ...row, sentFromWorkspaceId: null, archivedAt: null }));
          if (updates.length > 0) {
            yield* store
              .upsertMany(updates)
              .pipe(
                mapProfileError(
                  "syncGlobalDomainEvent",
                  "Failed to persist global workspace unarchive.",
                ),
              );
            yield* publish({ kind: "upsert", entries: updates });
          }
          return;
        }

        case "thread.pinned": {
          const eventPinnedAt = toIso(event.payload.pinnedAt ?? event.occurredAt);
          const activeRows = existingRows.filter((row) => row.archivedAt === null);
          const updates = activeRows
            .filter((row) => row.pinnedAt === null || row.settledAt !== null)
            .map((row) => ({
              ...row,
              settledAt: null,
              pinnedAt: row.pinnedAt ?? eventPinnedAt,
            }));
          if (updates.length > 0) {
            yield* store
              .upsertMany(updates)
              .pipe(
                mapProfileError("syncGlobalDomainEvent", "Failed to persist global workspace pin."),
              );
            yield* publish({ kind: "upsert", entries: updates });
          }
          const targetWorkspaceIds = [
            ...(activeRows.length > 0
              ? activeRows.map((row) => row.workspaceId)
              : existingRows.length === 0
                ? [defaultConcreteWorkspaceId]
                : []),
            EVERYTHING_WORKSPACE_PROFILE_ID,
          ];
          yield* updateWorkspacesDefaultViewPinOrGroup(
            targetWorkspaceIds,
            threadId,
            { kind: "pin" },
            { onlyIfDefined: true },
          );
          return;
        }

        case "thread.unpinned": {
          const updates = existingRows
            .filter((row) => row.pinnedAt !== null)
            .map((row) => ({ ...row, pinnedAt: null }));
          if (updates.length > 0) {
            yield* store
              .upsertMany(updates)
              .pipe(
                mapProfileError(
                  "syncGlobalDomainEvent",
                  "Failed to persist global workspace unpin.",
                ),
              );
            yield* publish({ kind: "upsert", entries: updates });
          }
          yield* updateWorkspacesDefaultViewPinOrGroup(allWorkspaceIds, threadId, {
            kind: "unpin",
          });
          return;
        }
      }
    },
  );

  if (Option.isSome(eventStoreOption)) {
    const eventStore = eventStoreOption.value;
    const initialAfterSequence = yield* eventStore.latestApplicationSequence.pipe(
      Effect.orElseSucceed(() => 0),
    );
    let lastProcessedSequence = initialAfterSequence;
    const retryBackoff = Schedule.exponential(Duration.seconds(1)).pipe(
      Schedule.modifyDelay(({ duration }) =>
        Effect.succeed(Duration.min(duration, Duration.seconds(30))),
      ),
    );
    yield* Stream.suspend(() =>
      eventStore.streamProjectedApplicationEvents({
        afterSequence: lastProcessedSequence,
        filter: (stored) =>
          "event" in stored && SYNCED_GLOBAL_THREAD_EVENT_TYPES.has(stored.event.type),
        project: (stored) => ({
          sequence: stored.sequence,
          commandId: stored.commandId,
          event: "event" in stored ? stored.event : null,
        }),
      }),
    ).pipe(
      Stream.mapEffect((projected) =>
        syncGlobalDomainEvent(projected).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning("WorkspaceProfileService failed to sync global domain event", {
                  sequence: projected.sequence,
                  eventType: projected.event?.type,
                  cause,
                }),
          ),
          Effect.ensuring(
            Effect.sync(() => {
              if (projected.sequence > lastProcessedSequence) {
                lastProcessedSequence = projected.sequence;
              }
            }),
          ),
        ),
      ),
      Stream.tapCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.void
          : Effect.logWarning("WorkspaceProfileService global event stream failed; retrying", {
              cause,
            }),
      ),
      Stream.retry(retryBackoff),
      Stream.runDrain,
      Effect.forkScoped,
    );
  }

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

  const projectShellsForVanilla = Effect.fn("WorkspaceProfileService.projectShellsForVanilla")(
    function* (
      shells: ReadonlyArray<OrchestrationV2ThreadShell>,
      workspaceProfileId?: T3WorkspaceProfileId | null,
    ) {
      if (shells.length === 0) return shells;
      const { normalized, activeConcreteIds, defaultConcreteWorkspaceId } =
        yield* loadNormalizedWorkspaces("projectShellsForVanilla");
      const ownerByThreadId = yield* resolveVanillaOwnersForShells(shells);
      const ownerIds = Array.from(
        new Set(shells.map((shell) => ownerByThreadId.get(shell.id)?.ownerThreadId ?? shell.id)),
      );
      const statesByThread = yield* store
        .listByThreadIds(ownerIds)
        .pipe(
          mapProfileError("projectShellsForVanilla", "Failed to read thread workspace states."),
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
      const { settings, normalized, concreteWorkspaces, defaultConcreteWorkspaceId } =
        yield* loadNormalizedWorkspaces("createWorkspace");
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
          ...concreteWorkspaces,
          newWorkspace,
          ...normalized.workspaces.filter((ws) => isEverythingWorkspaceId(ws.id)),
        ],
        normalized.defaultWorkspaceId,
      ).workspaces;

      if (input.includeExistingThreads && baselines.length > 0) {
        const entries: ThreadWorkspaceStateEntry[] = [];
        if (isEverythingWorkspaceId(sourceWorkspace.id)) {
          for (const baseline of baselines) {
            entries.push(baselineToLegacyEntry(baseline, newWorkspaceId));
          }
        } else {
          const activeThreadIds = new Set(baselines.map((baseline) => baseline.threadId));
          const sourceRows = yield* store
            .listByWorkspaceId(sourceWorkspace.id)
            .pipe(
              mapProfileError("createWorkspace", "Failed to read source workspace thread states."),
            );
          const copiedThreadIds = new Set<ThreadId>();
          for (const row of sourceRows) {
            if (!activeThreadIds.has(row.threadId)) continue;
            copiedThreadIds.add(row.threadId);
            entries.push({
              ...row,
              workspaceId: newWorkspaceId,
              sentFromWorkspaceId: null,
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
                  mapProfileError("createWorkspace", "Failed to check fallback thread states."),
                );
              for (const baseline of remainingBaselines) {
                const hasConcreteRow = (existingByThread.get(baseline.threadId) ?? []).some(
                  (row) => !isEverythingWorkspaceId(row.workspaceId),
                );
                if (hasConcreteRow) continue;
                entries.push(baselineToLegacyEntry(baseline, newWorkspaceId));
              }
            }
          }
        }
        if (entries.length > 0) {
          yield* store
            .upsertMany(entries)
            .pipe(
              mapProfileError(
                "createWorkspace",
                "Failed to copy existing thread states for new workspace.",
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
        .pipe(mapProfileError("createWorkspace", "Failed to save new workspace."));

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
      const { settings, normalized } = yield* loadNormalizedWorkspaces("renameWorkspace");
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
        .pipe(mapProfileError("renameWorkspace", "Failed to rename workspace."));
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
      const { settings, normalized, concreteWorkspaces } =
        yield* loadNormalizedWorkspaces("deleteWorkspace");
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
            mapProfileError(
              "deleteWorkspace",
              "Failed to list unsettled threads for deleted workspace.",
            ),
          );
        if (unsettledRows.length > 0) {
          const existingByThread = yield* store
            .listByThreadIds(unsettledRows.map((row) => row.threadId))
            .pipe(
              mapProfileError("deleteWorkspace", "Failed to read target workspace thread states."),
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
                mapProfileError(
                  "deleteWorkspace",
                  "Failed to move unsettled threads to target workspace.",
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
        .pipe(mapProfileError("deleteWorkspace", "Failed to remove workspace thread state."));

      const now = yield* nowIso();
      const stampedUpdatedAt = nextWorkspacesUpdatedAt(settings.workspacesUpdatedAt, now);
      const updated = yield* serverSettings
        .updateSettings({
          workspaces: nextWorkspaces,
          defaultWorkspaceId: nextDefaultId,
          workspacesUpdatedAt: stampedUpdatedAt,
        })
        .pipe(mapProfileError("deleteWorkspace", "Failed to delete workspace."));

      if (reconcileGlobal && affectedThreadIds.length > 0) {
        const remainingByThread = yield* store
          .listByThreadIds(affectedThreadIds)
          .pipe(
            mapProfileError(
              "deleteWorkspace",
              "Failed to reconcile thread consensus after workspace deletion.",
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
          for (const cmd of commands) {
            recordHandledCommandId(cmd.commandId);
          }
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
      const { normalized, defaultConcreteWorkspaceId } =
        yield* loadNormalizedWorkspaces("setDefaultWorkspace");
      if (!normalized.workspaces.some((ws) => ws.id === input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "setDefaultWorkspace",
          message: `Workspace "${input.workspaceId}" does not exist.`,
        });
      }
      yield* materializeAllLegacyThreads(defaultConcreteWorkspaceId);
      const updated = yield* serverSettings
        .updateSettings({
          workspaces: normalized.workspaces,
          defaultWorkspaceId: input.workspaceId,
        })
        .pipe(mapProfileError("setDefaultWorkspace", "Failed to update default workspace."));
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
      const { activeConcreteIds, defaultConcreteWorkspaceId } =
        yield* loadNormalizedWorkspaces("setThreadVisibility");
      if (!activeConcreteIds.has(input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "setThreadVisibility",
          message: `Workspace "${input.workspaceId}" does not exist.`,
        });
      }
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
      )).filter((row) => activeConcreteIds.has(row.workspaceId));
      const existing = existingRows.find((row) => row.workspaceId === input.workspaceId);
      const now = yield* nowIso();

      if (input.visible) {
        const rawSentFrom = input.sentFromWorkspaceId ?? null;
        const sentFromWorkspaceId =
          rawSentFrom !== null &&
          !isEverythingWorkspaceId(rawSentFrom) &&
          rawSentFrom !== input.workspaceId &&
          activeConcreteIds.has(rawSentFrom)
            ? rawSentFrom
            : null;
        const nextEntry = makeEntry(existing, input.threadId, input.workspaceId, now, {
          sentFromWorkspaceId,
          settledAt: null,
          archivedAt: null,
        });
        yield* store
          .upsert(nextEntry)
          .pipe(mapProfileError("setThreadVisibility", "Failed to add thread to workspace."));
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
            for (const cmd of commands) {
              recordHandledCommandId(cmd.commandId);
            }
            yield* reconcileGlobal(commands);
          }
        }
      } else {
        const otherRows = existingRows.filter((row) => row.workspaceId !== input.workspaceId);
        if (otherRows.length > 0) {
          yield* store
            .deleteByThreadAndWorkspace(input.threadId, input.workspaceId)
            .pipe(
              mapProfileError("setThreadVisibility", "Failed to remove thread from workspace."),
            );
          if (reconcileGlobal) {
            const commands = yield* buildConsensusCommands(
              input.threadId,
              otherRows,
              `ws-hide:${input.workspaceId}:${now}`,
            );
            if (commands.length > 0) {
              for (const cmd of commands) {
                recordHandledCommandId(cmd.commandId);
              }
              yield* reconcileGlobal(commands);
            }
          }
        } else {
          const archivedEntry = makeEntry(existing, input.threadId, input.workspaceId, now, {
            sentFromWorkspaceId: null,
            archivedAt: now,
            pinnedAt: null,
          });
          yield* store
            .upsert(archivedEntry)
            .pipe(mapProfileError("setThreadVisibility", "Failed to archive thread in workspace."));
          if (reconcileGlobal && baseline && baseline.archivedAt === null) {
            const archiveCommand: OrchestrationV2Command = {
              type: "thread.archive",
              commandId: CommandId.make(
                `ws-hide:archive:${input.threadId}:${input.workspaceId}:${now}`,
              ),
              threadId: input.threadId,
            };
            recordHandledCommandId(archiveCommand.commandId);
            yield* reconcileGlobal([archiveCommand]);
          }
        }
      }

      const nextRows = (yield* store
        .listByThreadId(input.threadId)
        .pipe(
          mapProfileError("setThreadVisibility", "Failed to read updated thread workspace states."),
        )).filter((row) => activeConcreteIds.has(row.workspaceId));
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

    listArchivedThreadIdsForWorkspace: Effect.fn(
      "WorkspaceProfileService.listArchivedThreadIdsForWorkspace",
    )(function* (workspaceProfileId?: T3WorkspaceProfileId | null) {
      const { normalized, concreteWorkspaces } = yield* loadNormalizedWorkspaces(
        "listArchivedThreadIdsForWorkspace",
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
          concreteWorkspaces.map((ws) => ws.id),
        )
        .pipe(
          mapProfileError(
            "listArchivedThreadIdsForWorkspace",
            "Failed to list archived threads for workspace.",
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
    syncGlobalThreadGroup,

    dispatchCommand: Effect.fn("WorkspaceProfileService.dispatchCommand")(function* <E, R>(
      command: OrchestrationV2Command,
      dispatchGlobal: (
        command: OrchestrationV2Command,
      ) => Effect.Effect<WorkspaceProfileCommandDispatchResult, E, R>,
      fallbackWorkspaceProfileId?: T3WorkspaceProfileId | null,
    ) {
      const dispatchTrackedGlobal = (cmd: OrchestrationV2Command) => {
        recordHandledCommandId(cmd.commandId);
        return dispatchGlobal(cmd);
      };
      const { normalized, activeConcreteIds, defaultConcreteWorkspaceId } =
        yield* loadNormalizedWorkspaces("dispatchCommand");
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

      const localOnlyResult = () =>
        latestSequence().pipe(Effect.map((sequence) => ({ sequence, replayed: false }) as const));

      const mutatePerWorkspaceEntry = function* (args: {
        readonly threadId: ThreadId;
        readonly operation: string;
        readonly errorMessage: string;
        readonly buildPatch: (
          existing: ThreadWorkspaceStateEntry | undefined,
          now: IsoDateTime,
        ) => WorkspaceStateEntryPatch;
        readonly defaultViewChange?: DefaultViewPinOrGroupChange | undefined;
        readonly dispatch: Effect.Effect<
          WorkspaceProfileCommandDispatchResult,
          E | WorkspaceProfileError,
          R
        >;
      }) {
        const existingRows = yield* materializeLegacyThreadRows(
          args.threadId,
          defaultConcreteWorkspaceId,
        );
        const now = yield* nowIso();
        const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
        const nextEntry = makeEntry(
          existing,
          args.threadId,
          effectiveWorkspaceId,
          now,
          args.buildPatch(existing, now),
        );
        yield* store.upsert(nextEntry).pipe(mapProfileError(args.operation, args.errorMessage));
        if (args.defaultViewChange !== undefined) {
          yield* updateWorkspaceDefaultViewPinOrGroup(
            effectiveWorkspaceId,
            args.threadId,
            args.defaultViewChange,
          );
        }
        const result = yield* args.dispatch;
        yield* publish({ kind: "upsert", entries: [nextEntry] });
        return result;
      };

      const mutateAllConcreteRows = function* (args: {
        readonly threadId: ThreadId;
        readonly operation: string;
        readonly errorMessage: string;
        readonly fallbackWorkspaceId: T3WorkspaceProfileId;
        readonly buildPatch: (now: IsoDateTime) => WorkspaceStateEntryPatch;
        readonly afterUpsert?:
          | ((
              entries: ReadonlyArray<ThreadWorkspaceStateEntry>,
            ) => Effect.Effect<void, WorkspaceProfileError>)
          | undefined;
      }) {
        const existingRows = yield* materializeLegacyThreadRows(
          args.threadId,
          defaultConcreteWorkspaceId,
        );
        const now = yield* nowIso();
        const patch = args.buildPatch(now);
        const concreteRows = existingRows.filter((row) => activeConcreteIds.has(row.workspaceId));
        const entries =
          concreteRows.length > 0
            ? concreteRows.map((entry) =>
                makeEntry(entry, args.threadId, entry.workspaceId, now, patch),
              )
            : [makeEntry(undefined, args.threadId, args.fallbackWorkspaceId, now, patch)];
        yield* store.upsertMany(entries).pipe(mapProfileError(args.operation, args.errorMessage));
        if (args.afterUpsert !== undefined) {
          yield* args.afterUpsert(entries);
        }
        const result = yield* dispatchTrackedGlobal(command);
        yield* publish({ kind: "upsert", entries });
        return result;
      };

      switch (command.type) {
        case "thread.create": {
          const result = yield* dispatchGlobal(command);
          if (command.delegatedFrom === undefined && command.workflowRun === undefined) {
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
          if (command.sideChat !== true) {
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
          const result = yield* dispatchTrackedGlobal(command);
          yield* store
            .deleteByThreadId(command.threadId)
            .pipe(mapProfileError("thread.delete", "Failed to clean up workspace thread state."));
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
            .pipe(mapProfileError("thread.visit", "Failed to read thread workspace state."));
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          if (existing && existing.sentFromWorkspaceId !== null) {
            const nextEntry: ThreadWorkspaceStateEntry = {
              ...existing,
              sentFromWorkspaceId: null,
            };
            yield* store
              .upsert(nextEntry)
              .pipe(mapProfileError("thread.visit", "Failed to clear workspace sent-from status."));
            yield* publish({ kind: "upsert", entries: [nextEntry] });
          }
          return result;
        }

        case "message.dispatch": {
          const result = yield* dispatchTrackedGlobal(command);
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
            const entries =
              concreteRows.length > 0
                ? concreteRows
                    .filter((entry) => entry.archivedAt === null && entry.settledAt !== null)
                    .map((entry) => ({ ...entry, settledAt: null }))
                : [
                    makeEntry(undefined, command.threadId, defaultConcreteWorkspaceId, now, {
                      lastSentAt: now,
                    }),
                  ];
            if (entries.length > 0) {
              yield* store
                .upsertMany(entries)
                .pipe(
                  mapProfileError(
                    "message.dispatch",
                    "Failed to record workspace message activity.",
                  ),
                );
              yield* publish({ kind: "upsert", entries });
            }
            return result;
          }
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const nextEntry = makeEntry(existing, command.threadId, effectiveWorkspaceId, now, {
            lastSentAt: now,
            sentFromWorkspaceId: null,
            settledAt: null,
          });
          yield* store
            .upsert(nextEntry)
            .pipe(
              mapProfileError("message.dispatch", "Failed to record workspace message activity."),
            );
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.settle": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchTrackedGlobal(command);
          }
          const resolveSettledAt = (now: IsoDateTime) =>
            command.settledAt ? IsoDateTime.make(DateTime.formatIso(command.settledAt)) : now;
          if (isEverything) {
            return yield* mutateAllConcreteRows({
              threadId: command.threadId,
              operation: "thread.settle",
              errorMessage: "Failed to persist global workspace settle.",
              fallbackWorkspaceId: defaultConcreteWorkspaceId,
              buildPatch: (now) => ({
                sentFromWorkspaceId: null,
                settledAt: resolveSettledAt(now),
                pinnedAt: null,
              }),
              afterUpsert: Effect.fn("WorkspaceProfileService.unpinGlobalSettle")(function* (
                entries: ReadonlyArray<ThreadWorkspaceStateEntry>,
              ) {
                yield* updateWorkspacesDefaultViewPinOrGroup(
                  [...entries.map((entry) => entry.workspaceId), EVERYTHING_WORKSPACE_PROFILE_ID],
                  command.threadId,
                  { kind: "unpin" },
                );
              }),
            });
          }
          return yield* mutatePerWorkspaceEntry({
            threadId: command.threadId,
            operation: "thread.settle",
            errorMessage: "Failed to persist per-workspace settle.",
            buildPatch: (_existing, now) => ({
              sentFromWorkspaceId: null,
              settledAt: resolveSettledAt(now),
              pinnedAt: null,
            }),
            defaultViewChange: { kind: "unpin" },
            dispatch: Effect.gen(function* () {
              const allRows = (yield* store
                .listByThreadId(command.threadId)
                .pipe(mapProfileError("thread.settle", "Failed to read consensus rows."))).filter(
                (row) => activeConcreteIds.has(row.workspaceId) && row.archivedAt === null,
              );
              const allSettled =
                allRows.length > 0 && allRows.every((row) => row.settledAt !== null);
              return allSettled ? yield* dispatchTrackedGlobal(command) : yield* localOnlyResult();
            }),
          });
        }

        case "thread.unsettle": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchTrackedGlobal(command);
          }
          if (isEverything) {
            return yield* mutateAllConcreteRows({
              threadId: command.threadId,
              operation: "thread.unsettle",
              errorMessage: "Failed to persist global workspace unsettle.",
              fallbackWorkspaceId: defaultConcreteWorkspaceId,
              buildPatch: () => ({ settledAt: null }),
            });
          }
          return yield* mutatePerWorkspaceEntry({
            threadId: command.threadId,
            operation: "thread.unsettle",
            errorMessage: "Failed to persist per-workspace unsettle.",
            buildPatch: () => ({ sentFromWorkspaceId: null, settledAt: null }),
            dispatch: dispatchTrackedGlobal(command),
          });
        }

        case "thread.auto-settle": {
          const result = yield* dispatchTrackedGlobal(command);
          if (yield* isNonListedThread(command.threadId)) {
            return result;
          }
          const existingRows = yield* store
            .listByThreadId(command.threadId)
            .pipe(mapProfileError("thread.auto-settle", "Failed to read workspace thread states."));
          if (existingRows.length > 0) {
            const now = yield* nowIso();
            const settledAt = command.settledAt
              ? IsoDateTime.make(DateTime.formatIso(command.settledAt))
              : now;
            const updates = existingRows
              .filter(
                (row) =>
                  activeConcreteIds.has(row.workspaceId) &&
                  row.archivedAt === null &&
                  row.settledAt === null,
              )
              .map((row) => ({ ...row, sentFromWorkspaceId: null, settledAt, pinnedAt: null }));
            if (updates.length > 0) {
              yield* store
                .upsertMany(updates)
                .pipe(
                  mapProfileError(
                    "thread.auto-settle",
                    "Failed to update workspace auto-settle state.",
                  ),
                );
              yield* publish({ kind: "upsert", entries: updates });
            }
          }
          return result;
        }

        case "thread.archive": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchTrackedGlobal(command);
          }
          // Archiving always applies globally across all workspaces.
          return yield* mutateAllConcreteRows({
            threadId: command.threadId,
            operation: "thread.archive",
            errorMessage: "Failed to persist global workspace archive.",
            fallbackWorkspaceId: isEverything ? defaultConcreteWorkspaceId : effectiveWorkspaceId,
            buildPatch: (now) => ({
              sentFromWorkspaceId: null,
              archivedAt: now,
              pinnedAt: null,
            }),
          });
        }

        case "thread.unarchive": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchTrackedGlobal(command);
          }
          if (isEverything) {
            return yield* mutateAllConcreteRows({
              threadId: command.threadId,
              operation: "thread.unarchive",
              errorMessage: "Failed to persist global workspace unarchive.",
              fallbackWorkspaceId: defaultConcreteWorkspaceId,
              buildPatch: () => ({ sentFromWorkspaceId: null, archivedAt: null }),
            });
          }
          return yield* mutatePerWorkspaceEntry({
            threadId: command.threadId,
            operation: "thread.unarchive",
            errorMessage: "Failed to persist per-workspace unarchive.",
            buildPatch: () => ({ sentFromWorkspaceId: null, archivedAt: null }),
            dispatch: Effect.gen(function* () {
              const baseline = yield* store
                .getThreadBaseline(command.threadId)
                .pipe(mapProfileError("thread.unarchive", "Failed to read thread state."));
              return baseline === null || baseline.archivedAt !== null
                ? yield* dispatchTrackedGlobal(command)
                : yield* localOnlyResult();
            }),
          });
        }

        case "thread.pin":
        case "thread.unpin":
        case "thread.group.set": {
          if (yield* isNonListedThread(command.threadId)) {
            return yield* dispatchTrackedGlobal(command);
          }
          const defaultViewChange: DefaultViewPinOrGroupChange =
            command.type === "thread.pin"
              ? { kind: "pin" }
              : command.type === "thread.unpin"
                ? { kind: "unpin" }
                : { kind: "group", group: command.group };
          if (isEverything) {
            yield* updateWorkspaceDefaultViewPinOrGroup(
              EVERYTHING_WORKSPACE_PROFILE_ID,
              command.threadId,
              defaultViewChange,
            );
            return yield* dispatchTrackedGlobal(command);
          }
          return yield* mutatePerWorkspaceEntry({
            threadId: command.threadId,
            operation: command.type,
            errorMessage:
              command.type === "thread.pin"
                ? "Failed to persist per-workspace pin."
                : command.type === "thread.unpin"
                  ? "Failed to persist per-workspace unpin."
                  : "Failed to persist per-workspace group.",
            buildPatch: (existing, now) =>
              command.type === "thread.pin"
                ? { settledAt: null, pinnedAt: existing?.pinnedAt ?? now }
                : command.type === "thread.unpin"
                  ? { pinnedAt: null }
                  : { group: command.group },
            defaultViewChange,
            dispatch: Effect.gen(function* () {
              if (effectiveWorkspaceId === defaultConcreteWorkspaceId) {
                return yield* dispatchTrackedGlobal(command);
              }
              if (command.type === "thread.pin") {
                const baseline = yield* store
                  .getThreadBaseline(command.threadId)
                  .pipe(Effect.orElseSucceed(() => null));
                if (baseline?.settledOverride === "settled") {
                  return yield* dispatchTrackedGlobal({
                    type: "thread.unsettle",
                    commandId: CommandId.make(`${command.commandId}:unsettle`),
                    threadId: command.threadId,
                    reason: "user",
                  });
                }
              }
              return yield* localOnlyResult();
            }),
          });
        }

        default:
          return yield* dispatchGlobal(command);
      }
    }),

    projectShellForVanilla: Effect.fn("WorkspaceProfileService.projectShellForVanilla")(function* (
      shell: OrchestrationV2ThreadShell,
      workspaceProfileId?: T3WorkspaceProfileId | null,
    ) {
      const [projected] = yield* projectShellsForVanilla([shell], workspaceProfileId);
      return projected ?? shell;
    }),

    projectShellsForVanilla,
  };
});

export const layer = Layer.effect(WorkspaceProfileService, make);
