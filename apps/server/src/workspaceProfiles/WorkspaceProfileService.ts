import {
  CommandId,
  IsoDateTime,
  WorkspaceProfileError,
  createWorkspaceProfileId,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  normalizeWorkspaceProfile,
  normalizeWorkspaceProfiles,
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
  )(function* (threadId: ThreadId, defaultWorkspaceId: T3WorkspaceProfileId) {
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
    if (existing.length > 0) return existing;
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
    if (baseline === null) return [] as ReadonlyArray<ThreadWorkspaceStateEntry>;
    const legacyRow: ThreadWorkspaceStateEntry = {
      threadId,
      workspaceId: defaultWorkspaceId,
      seenAt: baseline.createdAt,
      lastSentAt: baseline.createdAt,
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
  )(function* (defaultWorkspaceId: T3WorkspaceProfileId) {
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
      if ((existingByThread.get(baseline.threadId)?.length ?? 0) > 0) continue;
      toInsert.push({
        threadId: baseline.threadId,
        workspaceId: defaultWorkspaceId,
        seenAt: baseline.createdAt,
        lastSentAt: baseline.createdAt,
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

  const listThreadStates = Effect.fn("WorkspaceProfileService.listThreadStates")(function* () {
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError((cause) =>
        toWorkspaceProfileError("listThreadStates", cause, "Failed to read settings."),
      ),
    );
    const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
    const activeIds = new Set(normalized.workspaces.map((ws) => ws.id));
    const rows = yield* store
      .listAll()
      .pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("listThreadStates", cause, "Failed to read thread states."),
        ),
      );
    return {
      states: rows.filter((row) => activeIds.has(row.workspaceId)),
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
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("recordThreadCreated", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const effectiveWorkspaceId = resolveActiveWorkspaceId(normalized, input.workspaceProfileId);
      const existingRows = input.reuseExistingThread
        ? yield* materializeLegacyThreadRows(input.threadId, normalized.defaultWorkspaceId)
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

  const buildConsensusCommands = Effect.fn("WorkspaceProfileService.buildConsensusCommands")(
    function* (
      threadId: ThreadId,
      remainingRows: ReadonlyArray<ThreadWorkspaceStateEntry>,
      commandPrefix: string,
    ) {
      if (remainingRows.length === 0) return [] as ReadonlyArray<OrchestrationV2Command>;
      const baseline = yield* store
        .getThreadBaseline(threadId)
        .pipe(Effect.orElseSucceed(() => null));
      if (!baseline) return [] as ReadonlyArray<OrchestrationV2Command>;
      const commands: OrchestrationV2Command[] = [];
      const allSettled = remainingRows.every((row) => row.settledAt !== null);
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
      const baselines = yield* materializeAllLegacyThreads(normalized.defaultWorkspaceId);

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
      const nextWorkspaces = [...normalized.workspaces, newWorkspace];

      if (input.includeExistingThreads && baselines.length > 0) {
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
        const entries: ThreadWorkspaceStateEntry[] = [];
        for (const row of sourceRows) {
          if (!activeThreadIds.has(row.threadId)) continue;
          copiedThreadIds.add(row.threadId);
          entries.push({
            threadId: row.threadId,
            workspaceId: newWorkspaceId,
            seenAt: row.seenAt,
            lastSentAt: row.lastSentAt,
            settledAt: row.settledAt,
            archivedAt: row.archivedAt,
            pinnedAt: row.pinnedAt,
            group: row.group,
          });
        }
        if (sourceWorkspace.id === normalized.defaultWorkspaceId) {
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
              if ((existingByThread.get(baseline.threadId)?.length ?? 0) > 0) continue;
              entries.push({
                threadId: baseline.threadId,
                workspaceId: newWorkspaceId,
                seenAt: baseline.createdAt,
                lastSentAt: baseline.createdAt,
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
      const cleanName = sanitizeWorkspaceProfileName(input.name);
      if (cleanName.length === 0) {
        return yield* new WorkspaceProfileError({
          operation: "renameWorkspace",
          message: "Workspace name cannot be empty.",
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
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("deleteWorkspace", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      if (normalized.workspaces.length <= 1) {
        return yield* new WorkspaceProfileError({
          operation: "deleteWorkspace",
          message: "Cannot delete the last remaining workspace.",
        });
      }
      if (!normalized.workspaces.some((ws) => ws.id === input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "deleteWorkspace",
          message: `Workspace "${input.workspaceId}" does not exist.`,
        });
      }
      const nextWorkspaces = normalized.workspaces.filter((ws) => ws.id !== input.workspaceId);
      const nextDefaultId =
        normalized.defaultWorkspaceId === input.workspaceId
          ? nextWorkspaces[0]!.id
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
        const activeIds = new Set(nextWorkspaces.map((ws) => ws.id));
        const commands: OrchestrationV2Command[] = [];
        for (const threadId of affectedThreadIds) {
          const remaining = (remainingByThread.get(threadId) ?? []).filter((row) =>
            activeIds.has(row.workspaceId),
          );
          const threadCommands = yield* buildConsensusCommands(
            threadId,
            remaining,
            `ws-delete:${input.workspaceId}`,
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
      yield* materializeAllLegacyThreads(normalized.defaultWorkspaceId);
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
      const settings = yield* serverSettings.getSettings.pipe(
        Effect.mapError((cause) =>
          toWorkspaceProfileError("setThreadVisibility", cause, "Failed to read settings."),
        ),
      );
      const normalized = normalizeWorkspaceProfiles(
        settings.workspaces,
        settings.defaultWorkspaceId,
      );
      const activeWorkspaceIds = new Set(normalized.workspaces.map((ws) => ws.id));
      if (!activeWorkspaceIds.has(input.workspaceId)) {
        return yield* new WorkspaceProfileError({
          operation: "setThreadVisibility",
          message: `Workspace "${input.workspaceId}" does not exist.`,
        });
      }

      const existingRows = (yield* materializeLegacyThreadRows(
        input.threadId,
        normalized.defaultWorkspaceId,
      )).filter((row) => activeWorkspaceIds.has(row.workspaceId));
      const existing = existingRows.find((row) => row.workspaceId === input.workspaceId);
      const now = yield* nowIso();
      const baseline = yield* store
        .getThreadBaseline(input.threadId)
        .pipe(Effect.orElseSucceed(() => null));

      if (input.visible) {
        const nextEntry: ThreadWorkspaceStateEntry = {
          threadId: input.threadId,
          workspaceId: input.workspaceId,
          seenAt: existing?.seenAt ?? now,
          lastSentAt: existing?.lastSentAt ?? null,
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
        )).filter((row) => activeWorkspaceIds.has(row.workspaceId));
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
      return yield* store
        .listArchivedOrHiddenThreadIdsForWorkspace(
          targetWorkspace.id,
          normalized.workspaces.map((ws) => ws.id),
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
      return yield* store
        .listArchivedOrHiddenThreadIdsForWorkspace(
          normalized.defaultWorkspaceId,
          normalized.workspaces.map((ws) => ws.id),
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
      const activeWorkspaceIds = new Set(normalized.workspaces.map((ws) => ws.id));
      const requestedWorkspaceId =
        ("workspaceProfileId" in command ? command.workspaceProfileId : undefined) ??
        fallbackWorkspaceProfileId ??
        undefined;
      const effectiveWorkspaceId = resolveActiveWorkspaceId(normalized, requestedWorkspaceId);

      switch (command.type) {
        case "thread.create": {
          const result = yield* dispatchGlobal(command);
          yield* recordThreadCreated({
            threadId: command.threadId,
            workspaceProfileId: effectiveWorkspaceId,
            group: command.group ?? null,
          });
          return result;
        }

        case "thread.fork": {
          const result = yield* dispatchGlobal(command);
          yield* recordThreadCreated({
            threadId: command.targetThreadId,
            workspaceProfileId: effectiveWorkspaceId,
          });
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

        case "message.dispatch": {
          const result = yield* dispatchGlobal(command);
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            normalized.defaultWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: now,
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
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            normalized.defaultWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const settledAt = command.settledAt
            ? IsoDateTime.make(DateTime.formatIso(command.settledAt))
            : now;
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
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
            )).filter((row) => activeWorkspaceIds.has(row.workspaceId));
          const allSettled = allRows.length > 0 && allRows.every((row) => row.settledAt !== null);
          const result = allSettled
            ? yield* dispatchGlobal(command)
            : ({ sequence: yield* latestSequence(), replayed: false } as const);
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.unsettle": {
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            normalized.defaultWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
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
              .filter((row) => row.settledAt === null)
              .map((row) => ({ ...row, settledAt, pinnedAt: null }));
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
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            normalized.defaultWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
            settledAt: existing?.settledAt ?? null,
            archivedAt: now,
            pinnedAt: existing?.pinnedAt ?? null,
            group: existing?.group ?? null,
          };
          yield* store
            .upsert(nextEntry)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError(
                  "thread.archive",
                  cause,
                  "Failed to persist per-workspace archive.",
                ),
              ),
            );
          const allRows = (yield* store
            .listByThreadId(command.threadId)
            .pipe(
              Effect.mapError((cause) =>
                toWorkspaceProfileError("thread.archive", cause, "Failed to read consensus rows."),
              ),
            )).filter((row) => activeWorkspaceIds.has(row.workspaceId));
          const allArchived = allRows.length > 0 && allRows.every((row) => row.archivedAt !== null);
          const result = allArchived
            ? yield* dispatchGlobal(command)
            : ({ sequence: yield* latestSequence(), replayed: false } as const);
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.unarchive": {
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            normalized.defaultWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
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
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            normalized.defaultWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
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
          if (effectiveWorkspaceId === normalized.defaultWorkspaceId) {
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
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            normalized.defaultWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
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
            effectiveWorkspaceId === normalized.defaultWorkspaceId
              ? yield* dispatchGlobal(command)
              : ({ sequence: yield* latestSequence(), replayed: false } as const);
          yield* publish({ kind: "upsert", entries: [nextEntry] });
          return result;
        }

        case "thread.group.set": {
          const existingRows = yield* materializeLegacyThreadRows(
            command.threadId,
            normalized.defaultWorkspaceId,
          );
          const existing = existingRows.find((entry) => entry.workspaceId === effectiveWorkspaceId);
          const now = yield* nowIso();
          const nextEntry: ThreadWorkspaceStateEntry = {
            threadId: command.threadId,
            workspaceId: effectiveWorkspaceId,
            seenAt: existing?.seenAt ?? now,
            lastSentAt: existing?.lastSentAt ?? null,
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
            effectiveWorkspaceId === normalized.defaultWorkspaceId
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
      const activeIds = new Set(normalized.workspaces.map((ws) => ws.id));
      const states = (yield* store
        .listByThreadId(shell.id)
        .pipe(
          Effect.mapError((cause) =>
            toWorkspaceProfileError(
              "projectShellForVanilla",
              cause,
              "Failed to read thread workspace state.",
            ),
          ),
        )).filter((row) => activeIds.has(row.workspaceId));
      const targetWorkspaceProfile = resolveWorkspaceProfile(
        normalized.workspaces,
        workspaceProfileId,
        normalized.defaultWorkspaceId,
      );
      return projectThreadShellForVanillaWorkspace(shell, {
        defaultWorkspaceId: normalized.defaultWorkspaceId,
        targetWorkspaceId: targetWorkspaceProfile.id,
        targetWorkspaceProfile,
        environmentId,
        statesForThread: states,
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
        const activeIds = new Set(normalized.workspaces.map((ws) => ws.id));
        const statesByThread = yield* store
          .listByThreadIds(shells.map((s) => s.id))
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
        return shells.map((shell) =>
          projectThreadShellForVanillaWorkspace(shell, {
            defaultWorkspaceId: normalized.defaultWorkspaceId,
            targetWorkspaceId: targetWorkspaceProfile.id,
            targetWorkspaceProfile,
            environmentId,
            statesForThread: (statesByThread.get(shell.id) ?? []).filter((row) =>
              activeIds.has(row.workspaceId),
            ),
          }),
        );
      },
    ),
  };
});

export const layer = Layer.effect(WorkspaceProfileService, make);
