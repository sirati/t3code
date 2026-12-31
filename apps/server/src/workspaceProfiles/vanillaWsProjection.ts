import { type AuthSessionId, IsoDateTime, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ShellSnapshot,
  OrchestrationV2ShellStreamItem,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { isImplicitJobForkThreadId } from "@t3tools/contracts/orchestratorMcp";
import type {
  ServerSettings as ContractServerSettings,
  ServerSettingsPatch,
} from "@t3tools/contracts/settings";
import {
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
} from "@t3tools/contracts/threadViews";
import type { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import {
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  normalizeWorkspaceProfiles,
  resolveDefaultConcreteWorkspaceId,
  resolveWorkspaceProfile,
} from "@t3tools/contracts/workspaceProfiles";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import type * as AgentCityService from "../agentCity/AgentCityService.ts";
import * as PostboxVanillaProjection from "../agentCity/PostboxVanillaProjection.ts";
import type * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import {
  shellStreamItemFromThreadShell,
  shellStreamItemsFromInitialSnapshot,
  type ShellApplicationEvent,
  type ShellLiveItem,
} from "../orchestration-v2/ShellStream.ts";
import type * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import type * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as ProjectEnrichmentService from "../project/ProjectEnrichmentService.ts";
import * as ServerSettings from "../serverSettings.ts";
import type * as WorkspaceProfileService from "./WorkspaceProfileService.ts";

export function resolveSessionWorkspaceProfileId(
  serverAuthOption: Option.Option<EnvironmentAuth.EnvironmentAuth["Service"]>,
  sessionId: AuthSessionId | undefined,
): Effect.Effect<T3WorkspaceProfileId | null> {
  if (
    sessionId === undefined ||
    Option.isNone(serverAuthOption) ||
    serverAuthOption.value.getSessionWorkspaceProfileId === undefined
  ) {
    return Effect.succeed(null);
  }
  return serverAuthOption.value
    .getSessionWorkspaceProfileId(sessionId)
    .pipe(Effect.orElseSucceed(() => null));
}

export function loadPostboxBaseThreadsMap(
  agentCityOption: Option.Option<AgentCityService.AgentCityServiceShape>,
  enabled: boolean,
): Effect.Effect<ReadonlyMap<ThreadId, ThreadId>> {
  return enabled && Option.isSome(agentCityOption)
    ? agentCityOption.value
        .listPostboxBaseThreadMap()
        .pipe(Effect.orElseSucceed(() => new Map<ThreadId, ThreadId>()))
    : Effect.succeed(new Map<ThreadId, ThreadId>());
}

function nextWorkspaceSettingsTimestamp(current: string, now: IsoDateTime): IsoDateTime {
  if (current === "" || now > current) return now;
  const parsed = Date.parse(current);
  if (Number.isFinite(parsed)) {
    return IsoDateTime.make(DateTime.formatIso(DateTime.makeUnsafe(parsed + 1)));
  }
  return now;
}

export const rewriteVanillaSettingsPatch = Effect.fn("ws.rewriteVanillaSettingsPatch")(
  function* (input: {
    readonly isVanillaSettingsClient: boolean;
    readonly serverSettings: ServerSettings.ServerSettingsService["Service"];
    readonly patch: ServerSettingsPatch;
    readonly sessionWorkspaceId: T3WorkspaceProfileId | null;
  }) {
    const { patch } = input;
    if (
      !input.isVanillaSettingsClient ||
      patch.workspaces !== undefined ||
      (patch.threadViews === undefined && patch.mailboxQueueDeferrals === undefined)
    ) {
      return patch;
    }
    const current = yield* input.serverSettings.getSettings;
    const normalized = normalizeWorkspaceProfiles(current.workspaces, current.defaultWorkspaceId);
    const targetWorkspace = resolveWorkspaceProfile(
      normalized.workspaces,
      input.sessionWorkspaceId,
      normalized.defaultWorkspaceId,
    );
    const now = IsoDateTime.make(DateTime.formatIso(yield* DateTime.now));
    const stampedUpdatedAt = nextWorkspaceSettingsTimestamp(current.workspacesUpdatedAt, now);
    const updatedTarget = {
      ...targetWorkspace,
      ...(patch.threadViews !== undefined
        ? { threadViews: normalizeThreadViews(patch.threadViews) }
        : {}),
      ...(patch.mailboxQueueDeferrals !== undefined
        ? {
            mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(patch.mailboxQueueDeferrals),
          }
        : {}),
      updatedAt: stampedUpdatedAt,
    };
    const nextWorkspaces = normalized.workspaces.map((ws) =>
      ws.id === targetWorkspace.id ? updatedTarget : ws,
    );
    if (targetWorkspace.id !== normalized.defaultWorkspaceId) {
      const {
        threadViews: _tv,
        threadViewsUpdatedAt: _tvu,
        mailboxQueueDeferrals: _mqd,
        mailboxQueueDeferralsUpdatedAt: _mqdu,
        ...restPatch
      } = patch;
      return {
        ...restPatch,
        workspaces: nextWorkspaces,
        workspacesUpdatedAt: stampedUpdatedAt,
      } satisfies ServerSettingsPatch;
    }
    return {
      ...patch,
      workspaces: nextWorkspaces,
      workspacesUpdatedAt: stampedUpdatedAt,
    } satisfies ServerSettingsPatch;
  },
);

export function makeSessionWorkspaceSettingsUpdates(input: {
  readonly isVanillaSettingsClient: boolean;
  readonly serverAuth: EnvironmentAuth.EnvironmentAuth["Service"];
  readonly serverSettings: ServerSettings.ServerSettingsService["Service"];
  readonly currentSessionId: AuthSessionId;
  readonly resolveConfigSessionWorkspaceId: () => Effect.Effect<T3WorkspaceProfileId | null>;
  readonly redactSettingsForSession: (
    settings: ContractServerSettings,
    workspaceProfileId: T3WorkspaceProfileId | null,
  ) => ContractServerSettings;
}) {
  if (!input.isVanillaSettingsClient || input.serverAuth.subscribeChanges === undefined) {
    return Stream.empty;
  }
  const subscribeChanges = input.serverAuth.subscribeChanges;
  return Stream.unwrap(
    Effect.gen(function* () {
      const sessionChanges = yield* subscribeChanges;
      const lastWorkspaceRef = yield* Ref.make(yield* input.resolveConfigSessionWorkspaceId());
      return sessionChanges.pipe(
        Stream.filter(
          (change) =>
            change.type === "clientUpserted" &&
            change.clientSession.sessionId === input.currentSessionId,
        ),
        Stream.mapEffect((change) =>
          Effect.gen(function* () {
            if (change.type !== "clientUpserted") return Option.none();
            const nextWorkspaceId = change.clientSession.workspaceProfileId ?? null;
            const changed = yield* Ref.modify(lastWorkspaceRef, (prev) => [
              prev !== nextWorkspaceId,
              nextWorkspaceId,
            ]);
            if (!changed) return Option.none();
            const current = yield* input.serverSettings.getSettings;
            return Option.some({
              version: 1 as const,
              type: "settingsUpdated" as const,
              payload: {
                settings: input.redactSettingsForSession(current, nextWorkspaceId),
              },
            });
          }).pipe(Effect.orElseSucceed(() => Option.none())),
        ),
        Stream.flatMap((entry) => (Option.isSome(entry) ? Stream.make(entry.value) : Stream.empty)),
      );
    }),
  );
}

export const projectShellThreadsForVanilla = Effect.fn(
  "vanillaWsProjection.projectShellThreadsForVanilla",
)(function* (input: {
  readonly shells: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly workspaceProfilesOption: Option.Option<
    WorkspaceProfileService.WorkspaceProfileService["Service"]
  >;
  readonly agentCityOption: Option.Option<AgentCityService.AgentCityServiceShape>;
  readonly projectWorkspaceVanilla: boolean;
  readonly filterActiveWorkspaceOnly?: boolean;
  readonly projectPostboxVanilla: boolean;
  readonly sessionWorkspaceId: T3WorkspaceProfileId | null;
  readonly subagentOwnerThreadIds?: ReadonlySet<ThreadId>;
  readonly requestedFamilyThreadId?: ThreadId;
}) {
  const workspaceProjected =
    input.projectWorkspaceVanilla && Option.isSome(input.workspaceProfilesOption)
      ? yield* input.workspaceProfilesOption.value.projectShellsForVanilla(
          input.shells,
          input.sessionWorkspaceId,
        )
      : input.shells;
  const activeFiltered =
    input.projectWorkspaceVanilla &&
    Option.isSome(input.workspaceProfilesOption) &&
    input.filterActiveWorkspaceOnly === true
      ? workspaceProjected.filter((thread) => thread.archivedAt === null)
      : workspaceProjected;
  if (!input.projectPostboxVanilla) {
    return activeFiltered;
  }
  const baseThreads = yield* loadPostboxBaseThreadsMap(input.agentCityOption, true);
  return PostboxVanillaProjection.projectShellsForVanillaPostbox({
    shells: activeFiltered,
    baseThreads,
    ...(input.subagentOwnerThreadIds === undefined
      ? {}
      : { subagentOwnerThreadIds: input.subagentOwnerThreadIds }),
    ...(input.requestedFamilyThreadId === undefined
      ? {}
      : { requestedFamilyThreadId: input.requestedFamilyThreadId }),
  });
});

// Runs per coalesced live shell event inside subscribeOrchestrationV2Shell's span.
export const projectLiveShellItemForVanilla = Effect.fnUntraced(function* (input: {
  readonly stored: Exclude<ShellApplicationEvent, { readonly aggregateKind: "project" }>;
  readonly shell: OrchestrationV2ThreadShell | null;
  readonly projectVanilla: boolean;
  readonly workspaceProfilesOption: Option.Option<
    WorkspaceProfileService.WorkspaceProfileService["Service"]
  >;
  readonly sessionWorkspaceId: T3WorkspaceProfileId | null;
  readonly projectPostboxVanilla: boolean;
  readonly postboxBaseThreads: ReadonlyMap<ThreadId, ThreadId> | undefined;
  readonly subagentThreadIds: ReadonlySet<string>;
  readonly threadManagement: ThreadManagementService.ThreadManagementService["Service"];
}): Effect.fn.Return<ShellLiveItem | null> {
  const workspaceProjected =
    input.projectVanilla && input.shell !== null && Option.isSome(input.workspaceProfilesOption)
      ? yield* input.workspaceProfilesOption.value
          .projectShellForVanilla(input.shell, input.sessionWorkspaceId)
          .pipe(Effect.orElseSucceed(() => input.shell))
      : input.shell;
  if (input.projectPostboxVanilla && workspaceProjected !== null) {
    const ownerId =
      input.postboxBaseThreads?.get(workspaceProjected.id) ??
      workspaceProjected.lineage.parentThreadId;
    const ownerIsSubagent =
      ownerId !== null &&
      (input.subagentThreadIds.has(ownerId) ||
        (PostboxVanillaProjection.isPostboxBaseThreadId(
          workspaceProjected.id,
          input.postboxBaseThreads,
        ) &&
          (yield* input.threadManagement.getThreadShell(ownerId).pipe(
            Effect.map((s) => s?.lineage.relationshipToParent === "subagent"),
            Effect.orElseSucceed(() => false),
          ))));
    const postboxProjected = PostboxVanillaProjection.projectSingleShellForVanillaPostbox({
      shell: workspaceProjected,
      baseThreads: input.postboxBaseThreads,
      ownerIsSubagent,
    });
    if (!postboxProjected.visible) return null;
    return shellStreamItemFromThreadShell({ stored: input.stored, shell: postboxProjected.shell });
  }
  return shellStreamItemFromThreadShell({ stored: input.stored, shell: workspaceProjected });
});

export function makeVanillaWorkspaceShellRefreshes<LoadError>(input: {
  readonly projectVanilla: boolean;
  readonly workspaceProfilesOption: Option.Option<
    WorkspaceProfileService.WorkspaceProfileService["Service"]
  >;
  readonly serverAuthOption: Option.Option<EnvironmentAuth.EnvironmentAuth["Service"]>;
  readonly currentSessionId: AuthSessionId | undefined;
  readonly applicationEvents: OrchestrationEventStore.OrchestrationEventStore["Service"];
  readonly threadManagement: ThreadManagementService.ThreadManagementService["Service"];
  readonly projectEnrichment: ProjectEnrichmentService.ProjectEnrichmentService["Service"];
  readonly currentSessionWorkspaceId: () => Effect.Effect<T3WorkspaceProfileId | null>;
  readonly loadSnapshot: () => Effect.Effect<
    {
      readonly snapshot: OrchestrationV2ShellSnapshot;
      readonly resolvedRepositoryIdentityRoots: ReadonlyArray<string>;
    },
    LoadError,
    ProjectEnrichmentService.ProjectEnrichmentService
  >;
}): Stream.Stream<OrchestrationV2ShellStreamItem> {
  if (!input.projectVanilla || Option.isNone(input.workspaceProfilesOption)) {
    return Stream.empty;
  }
  const workspaceProfiles = input.workspaceProfilesOption.value;
  const vanillaWorkspaceStateRefreshes: Stream.Stream<OrchestrationV2ShellStreamItem> =
    Stream.unwrap(
      workspaceProfiles.subscribeRawEvents.pipe(
        Effect.map((events) =>
          events.pipe(
            Stream.mapEffect((event) =>
              Effect.gen(function* () {
                const sequence = yield* input.applicationEvents.latestApplicationSequence;
                if (event.kind === "upsert" || event.kind === "thread.states.replaced") {
                  const ids =
                    event.kind === "upsert"
                      ? [...new Set(event.entries.map((entry) => entry.threadId))]
                      : [event.threadId];
                  if (ids.length === 0) {
                    return [] as ReadonlyArray<OrchestrationV2ShellStreamItem>;
                  }
                  const batch = yield* input.threadManagement.getShellSnapshot({ threadIds: ids });
                  const sessionWorkspaceId = yield* input.currentSessionWorkspaceId();
                  const projected = yield* workspaceProfiles.projectShellsForVanilla(
                    [...batch.threads, ...batch.archivedThreads],
                    sessionWorkspaceId,
                  );
                  return projected.map((thread): OrchestrationV2ShellStreamItem =>
                    thread.archivedAt === null
                      ? {
                          kind: "thread.updated",
                          sequence,
                          location: "active",
                          thread,
                        }
                      : {
                          kind: "thread.removed",
                          sequence,
                          location: "active",
                          threadId: thread.id,
                        },
                  );
                }
                if (event.kind === "snapshot" || event.kind === "workspace.deleted") {
                  const loaded = yield* input
                    .loadSnapshot()
                    .pipe(
                      Effect.provideService(
                        ProjectEnrichmentService.ProjectEnrichmentService,
                        input.projectEnrichment,
                      ),
                    );
                  return shellStreamItemsFromInitialSnapshot({
                    snapshot: loaded.snapshot,
                    resolvedRepositoryIdentityRoots: loaded.resolvedRepositoryIdentityRoots,
                  });
                }
                return [] as ReadonlyArray<OrchestrationV2ShellStreamItem>;
              }).pipe(
                Effect.orElseSucceed(() => [] as ReadonlyArray<OrchestrationV2ShellStreamItem>),
              ),
            ),
            Stream.flatMap(Stream.fromIterable),
          ),
        ),
      ),
    );

  const serverAuth = Option.getOrUndefined(input.serverAuthOption);
  const subscribeAuthChanges = serverAuth?.subscribeChanges;
  const vanillaSessionWorkspaceRefreshes: Stream.Stream<OrchestrationV2ShellStreamItem> =
    input.currentSessionId !== undefined && subscribeAuthChanges !== undefined
      ? Stream.unwrap(
          Effect.gen(function* () {
            const sessionChanges = yield* subscribeAuthChanges;
            const lastWorkspaceRef = yield* Ref.make(yield* input.currentSessionWorkspaceId());
            return sessionChanges.pipe(
              Stream.filter(
                (change) =>
                  change.type === "clientUpserted" &&
                  change.clientSession.sessionId === input.currentSessionId,
              ),
              Stream.mapEffect((change) =>
                Effect.gen(function* () {
                  if (change.type !== "clientUpserted") {
                    return [] as ReadonlyArray<OrchestrationV2ShellStreamItem>;
                  }
                  const nextWorkspaceId = change.clientSession.workspaceProfileId ?? null;
                  const changed = yield* Ref.modify(lastWorkspaceRef, (prev) => [
                    prev !== nextWorkspaceId,
                    nextWorkspaceId,
                  ]);
                  if (!changed) {
                    return [] as ReadonlyArray<OrchestrationV2ShellStreamItem>;
                  }
                  const loaded = yield* input
                    .loadSnapshot()
                    .pipe(
                      Effect.provideService(
                        ProjectEnrichmentService.ProjectEnrichmentService,
                        input.projectEnrichment,
                      ),
                    );
                  return shellStreamItemsFromInitialSnapshot({
                    snapshot: loaded.snapshot,
                    resolvedRepositoryIdentityRoots: loaded.resolvedRepositoryIdentityRoots,
                  });
                }).pipe(
                  Effect.orElseSucceed(() => [] as ReadonlyArray<OrchestrationV2ShellStreamItem>),
                ),
              ),
              Stream.flatMap(Stream.fromIterable),
            );
          }),
        )
      : Stream.empty;

  return Stream.merge(vanillaWorkspaceStateRefreshes, vanillaSessionWorkspaceRefreshes);
}

export const projectArchivedShellsForVanilla = Effect.fn(
  "vanillaWsProjection.projectArchivedShellsForVanilla",
)(function* (input: {
  readonly archivedThreads: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly isVanillaClient: boolean;
  readonly postboxUi: boolean;
  readonly workspaceProfilesOption: Option.Option<
    WorkspaceProfileService.WorkspaceProfileService["Service"]
  >;
  readonly agentCityOption: Option.Option<AgentCityService.AgentCityServiceShape>;
  readonly serverAuth: EnvironmentAuth.EnvironmentAuth["Service"];
  readonly currentSessionId: AuthSessionId;
  readonly threadManagement: ThreadManagementService.ThreadManagementService["Service"];
}) {
  let archivedThreads = input.archivedThreads;
  if (input.isVanillaClient && Option.isSome(input.workspaceProfilesOption)) {
    const sessionWorkspaceId =
      input.serverAuth.getSessionWorkspaceProfileId !== undefined
        ? yield* input.serverAuth
            .getSessionWorkspaceProfileId(input.currentSessionId)
            .pipe(Effect.orElseSucceed(() => null))
        : null;
    const workspaceArchivedIds =
      yield* input.workspaceProfilesOption.value.listArchivedThreadIdsForWorkspace(
        sessionWorkspaceId,
      );
    const existingIds = new Set(archivedThreads.map((thread) => thread.id));
    const extraIds = workspaceArchivedIds.filter((id) => !existingIds.has(id));
    const extraBatch =
      extraIds.length > 0
        ? yield* input.threadManagement.getShellSnapshot({ threadIds: extraIds })
        : null;
    const combined = extraBatch
      ? [...archivedThreads, ...extraBatch.threads, ...extraBatch.archivedThreads]
      : archivedThreads;
    archivedThreads = (yield* input.workspaceProfilesOption.value.projectShellsForVanilla(
      combined,
      sessionWorkspaceId,
    )).filter((thread) => thread.archivedAt !== null);
  }
  archivedThreads = archivedThreads.filter(
    (thread) =>
      thread.lineage.relationshipToParent !== "subagent" && !isImplicitJobForkThreadId(thread.id),
  );
  if (!input.postboxUi) {
    const postboxBaseToOwner = yield* loadPostboxBaseThreadsMap(input.agentCityOption, true);
    archivedThreads = PostboxVanillaProjection.projectShellsForVanillaPostbox({
      shells: archivedThreads,
      baseThreads: postboxBaseToOwner,
    });
  }
  return archivedThreads;
});

export const resolveOlderSettledWorkspaceFilter = Effect.fn(
  "vanillaWsProjection.resolveOlderSettledWorkspaceFilter",
)(function* (input: {
  readonly workspaceId: T3WorkspaceProfileId | undefined;
  readonly workspaceProfilesOption: Option.Option<
    WorkspaceProfileService.WorkspaceProfileService["Service"]
  >;
  readonly serverSettings: ServerSettings.ServerSettingsService["Service"];
}) {
  if (
    input.workspaceId === undefined ||
    isEverythingWorkspaceId(input.workspaceId) ||
    Option.isNone(input.workspaceProfilesOption)
  ) {
    return undefined;
  }
  const settings = yield* input.serverSettings.getSettings;
  const normalized = normalizeWorkspaceProfiles(settings.workspaces, settings.defaultWorkspaceId);
  const concreteIds = getConcreteWorkspaceProfiles(normalized.workspaces).map((ws) => ws.id);
  const defaultConcreteId = resolveDefaultConcreteWorkspaceId(
    normalized.workspaces,
    normalized.defaultWorkspaceId,
  );
  return {
    workspaceId: input.workspaceId,
    isDefaultConcreteWorkspace: input.workspaceId === defaultConcreteId,
    activeConcreteWorkspaceIds: concreteIds,
  };
});
