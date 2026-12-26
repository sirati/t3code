import {
  AuthOrchestrationReadScope,
  AuthThreadNotifyScope,
  AuthThreadTitleReadScope,
  CLIENT_CAPABILITIES_HEADER,
  CLIENT_CAPABILITIES_QUERY_PARAM,
  EnvironmentHttpApi,
  POSTBOX_UI_CAPABILITY,
  ThreadId,
  WORKSPACE_PROFILES_CAPABILITY,
  OrchestrationV2ThreadBoundedSnapshot,
  isDelegatedAppThread,
  semanticBulkHeaders,
  type OrchestrationProjectShell,
  type QuicBulkPriority,
  type T3WorkspaceProfileId,
  type ThreadTitleParent,
} from "@t3tools/contracts";
import { dedupeHistoryPageBodies } from "@t3tools/shared/orchestrationV2DedupedBodies";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as HttpEffect from "effect/http/HttpEffect";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import { HttpApiSchemaError } from "effect/http-api/HttpApiError";
import * as SqlClient from "effect/sql/SqlClient";

import {
  annotateEnvironmentRequest,
  failEnvironmentInternal,
  failEnvironmentInvalidRequest,
  failEnvironmentNotFound,
  requireAnyEnvironmentScope,
  requireEnvironmentScope,
} from "../auth/http.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as CheckpointDiffQuery from "../checkpointing/CheckpointDiffQuery.ts";
import { traceLocalHandlerWork } from "../cloud/traceRelayRequest.ts";
import { matchesIfNoneMatch } from "../httpConditional.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as ProjectEnrichmentService from "../project/ProjectEnrichmentService.ts";
import {
  buildBoundedThreadProjection,
  decodeThreadHistoryCursor,
  InvalidThreadHistoryCursorError,
  THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
  THREAD_HISTORY_PAGE_POLICY,
  OLDER_THREAD_USER_TURN_LIMIT,
  type DeferredWorkMode,
} from "./threadHistoryPaging.ts";
import * as EmergencyService from "./EmergencyService.ts";
import * as ThreadMessageIntake from "./ThreadMessageIntake.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ProjectStore from "./ProjectStore.ts";
import {
  loadShellUnlessResumable,
  loadSubscriberShellSnapshot,
  projectIdentitiesDigest,
} from "./ShellStream.ts";
import { encodeThreadSnapshotBody } from "./threadSnapshotBody.ts";
import { boundedSnapshotResponseFields } from "./ThreadStream.ts";
import { compactHistoryPageForWire, projectThreadProjectionForWire } from "./WireProjection.ts";
import {
  decorateHistoryPageForVanillaAgentSenderIfNeeded,
  decorateProjectionForVanillaAgentSenderIfNeeded,
  requestDeclaresClickableAgentSender,
} from "./VanillaAgentSenderWire.ts";
import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as AgentCityService from "../agentCity/AgentCityService.ts";
import * as PostboxVanillaProjection from "../agentCity/PostboxVanillaProjection.ts";
import { loadPostboxBaseThreadsMap } from "../workspaceProfiles/vanillaWsProjection.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";

const isInvalidThreadHistoryCursorError = Schema.is(InvalidThreadHistoryCursorError);

const isThreadTranscriptTooLargeError = Schema.is(
  ThreadManagementService.ThreadTranscriptTooLargeError,
);

const encodeBoundedThreadSnapshotJson = Schema.encodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadBoundedSnapshot)),
);

const stampSemanticBulkSnapshot = (priority: QuicBulkPriority) =>
  HttpEffect.appendPreResponseHandler((_request, response) =>
    Effect.succeed(
      HttpServerResponse.setHeaders(
        response,
        semanticBulkHeaders({
          transportClass: "bulk-snapshot",
          priority,
          compression: "zstd",
        }),
      ),
    ),
  );

function isThreadNotFound(error: unknown): boolean {
  return (
    Predicate.hasProperty(error, "cause") &&
    Predicate.hasProperty(error.cause, "_tag") &&
    error.cause._tag === "ProjectionStoreThreadNotFoundError"
  );
}

export const layer = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "orchestration",
  Effect.fnUntraced(function* (handlers) {
    const sql = yield* SqlClient.SqlClient;
    const environment = yield* ServerEnvironment.ServerEnvironmentIdentity;
    const threadManagement = yield* ThreadManagementService.ThreadManagementService;
    const applicationEvents = yield* OrchestrationEventStore.OrchestrationEventStore;
    const projectStore = yield* ProjectStore.ProjectStoreV2;
    const projectEnrichment = yield* ProjectEnrichmentService.ProjectEnrichmentService;
    const checkpointDiffQueryOption = yield* Effect.serviceOption(
      CheckpointDiffQuery.CheckpointDiffQuery,
    );
    const emergencyServiceOption = yield* Effect.serviceOption(EmergencyService.EmergencyService);
    const digest = yield* Digest.Digest;
    const workspaceProfilesOption = yield* Effect.serviceOption(
      WorkspaceProfileService.WorkspaceProfileService,
    );
    const agentCityOption = yield* Effect.serviceOption(AgentCityService.AgentCityService);
    const serverAuthOption = yield* Effect.serviceOption(EnvironmentAuth.EnvironmentAuth);

    const loadPostboxBaseThreads = () => loadPostboxBaseThreadsMap(agentCityOption, true);

    const projectSnapshotForWire = Effect.fn("http.orchestration.projectSnapshotForWire")(
      function* <
        T extends { readonly projection: Parameters<typeof projectThreadProjectionForWire>[0] },
      >(snapshot: T, decorateVanillaAgentSender: boolean) {
        const projection = yield* decorateProjectionForVanillaAgentSenderIfNeeded(
          snapshot.projection,
          {
            enabled: decorateVanillaAgentSender,
            hostEnvironmentId: yield* environment.getEnvironmentId,
            getThreadShell: threadManagement.getThreadShell,
          },
        );
        return {
          ...snapshot,
          projection: projectThreadProjectionForWire(projection),
        };
      },
    );

    const enrichProjectShells = Effect.fn("http.orchestration.enrichProjectShells")(
      (projects: ReadonlyArray<OrchestrationProjectShell>) =>
        Effect.forEach(
          projects,
          (project) =>
            // Use available enrichment only; git probes can take a minute and exceed shell-snapshot budgets.
            projectEnrichment.getAvailable(project.workspaceRoot).pipe(
              Effect.map((enrichment) => ({
                ...project,
                repositoryIdentity: enrichment.repositoryIdentity,
              })),
            ),
          { concurrency: 16 },
        ),
    );

    const loadShellSnapshot = Effect.fn("http.orchestration.loadShellSnapshot")(
      function* (options: {
        readonly omitIdleSubagents: boolean;
        readonly omitOlderSettled: boolean;
        readonly compactShell: boolean;
        readonly compactIds: boolean;
        readonly workspaceProfiles: boolean;
        readonly postboxUi: boolean;
        readonly workspaceProfileId?: T3WorkspaceProfileId | null;
      }) {
        const { snapshot, subagentThreadIds } = yield* loadSubscriberShellSnapshot({
          sql,
          listShellIndex: threadManagement.listActiveShellIndex(),
          readThreads: (threadIds) =>
            threadManagement.readShellSnapshot({
              location: "active",
              ...(threadIds === undefined ? {} : { threadIds }),
            }),
          listProjects: projectStore.listShells(),
          latestSequence: applicationEvents.latestApplicationSequence,
          options,
        });
        const workspaceProjectedThreads =
          !options.workspaceProfiles && Option.isSome(workspaceProfilesOption)
            ? (yield* workspaceProfilesOption.value.projectShellsForVanilla(
                snapshot.threads,
                options.workspaceProfileId,
              )).filter((thread) => thread.archivedAt === null)
            : snapshot.threads;
        const projectedThreads = !options.postboxUi
          ? PostboxVanillaProjection.projectShellsForVanillaPostbox({
              shells: workspaceProjectedThreads,
              baseThreads: yield* loadPostboxBaseThreads(),
              subagentOwnerThreadIds: new Set(
                Array.from(subagentThreadIds, (id) => ThreadId.make(id)),
              ),
            })
          : workspaceProjectedThreads;
        const projects = yield* enrichProjectShells(snapshot.projects);
        return {
          ...snapshot,
          threads: projectedThreads,
          projects,
          projectIdentities: projectIdentitiesDigest(projects),
          ...(options.compactShell ? { compactShell: true as const } : {}),
          ...(options.compactIds ? { idTable: true as const } : {}),
        };
      },
    );

    // A client that holds rows names their cursor; a small answer tells it to keep them.
    const answerShellSnapshot = Effect.fn("http.orchestration.answerShellSnapshot")((
      query: {
        readonly omitIdleSubagents?: string;
        readonly omitOlderSettled?: string;
        readonly resumeFrom?: string;
        readonly compactShell?: string;
        readonly compactIds?: string;
      },
      workspaceProfiles: boolean,
      postboxUi: boolean,
      workspaceProfileId: T3WorkspaceProfileId | null,
    ) => {
      const resumeFrom = query.resumeFrom === undefined ? Number.NaN : Number(query.resumeFrom);
      return loadShellUnlessResumable({
        events: applicationEvents,
        resumeFrom: Number.isSafeInteger(resumeFrom) && resumeFrom >= 0 ? resumeFrom : undefined,
        listActiveSubagentThreadIds: threadManagement.listActiveSubagentThreadIds(),
        loadSnapshot: loadShellSnapshot({
          omitIdleSubagents: query.omitIdleSubagents === "1",
          omitOlderSettled: query.omitOlderSettled === "1",
          compactShell: query.compactShell === "1",
          compactIds: query.compactIds === "1",
          workspaceProfiles,
          postboxUi,
          workspaceProfileId,
        }),
      });
    });

    const loadThreadSnapshot = Effect.fn("http.orchestration.loadThreadSnapshot")(function* (
      threadId: Parameters<typeof threadManagement.getThreadSnapshot>[0],
      failureReason:
        | "orchestration_thread_snapshot_failed"
        | "orchestration_thread_bounded_snapshot_failed"
        | "orchestration_thread_history_failed",
      decorateVanillaAgentSender = false,
    ) {
      return yield* threadManagement.getThreadSnapshot(threadId).pipe(
        Effect.flatMap((snapshot) => projectSnapshotForWire(snapshot, decorateVanillaAgentSender)),
        Effect.catch(
          Effect.fnUntraced(function* (error) {
            if (isThreadNotFound(error)) {
              return yield* failEnvironmentNotFound("thread_not_found");
            }
            return yield* failEnvironmentInternal(failureReason, error);
          }),
        ),
      );
    });

    const loadThreadSnapshotWindow = Effect.fn("http.orchestration.loadThreadSnapshotWindow")(
      function* (
        threadId: Parameters<typeof threadManagement.getThreadSnapshot>[0],
        anchorItemId?: Parameters<
          typeof threadManagement.getThreadSnapshotWindow
        >[1]["anchorItemId"],
        anchorThreadId?: Parameters<
          typeof threadManagement.getThreadSnapshotWindow
        >[1]["anchorThreadId"],
        deferWork: boolean | DeferredWorkMode = false,
        pruneOffWindowMessages = false,
        detachPrompt = false,
        decorateVanillaAgentSender = false,
      ) {
        return yield* threadManagement
          .getThreadSnapshotWindow(threadId, {
            rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
            deferWork,
            pruneOffWindowMessages,
            detachPrompt,
            userTurnLimit:
              anchorItemId === undefined
                ? THREAD_HISTORY_PAGE_POLICY.maxUserTurns
                : OLDER_THREAD_USER_TURN_LIMIT,
            ...(anchorItemId === undefined ? {} : { anchorItemId }),
            ...(anchorThreadId === undefined ? {} : { anchorThreadId }),
          })
          .pipe(
            Effect.flatMap((snapshot) =>
              projectSnapshotForWire(snapshot, decorateVanillaAgentSender),
            ),
            Effect.catch(
              Effect.fnUntraced(function* (error) {
                if (isThreadNotFound(error)) {
                  return yield* failEnvironmentNotFound("thread_not_found");
                }
                return yield* failEnvironmentInternal("orchestration_thread_history_failed", error);
              }),
            ),
          );
      },
    );

    return handlers
      .handle(
        "notifyThread",
        Effect.fn("environment.orchestration.notifyThread")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthThreadNotifyScope);
          const result = yield* ThreadMessageIntake.notifyThread(
            args.params.threadId,
            args.payload,
          ).pipe(
            Effect.provideService(
              ThreadManagementService.ThreadManagementService,
              threadManagement,
            ),
            Effect.provideService(Digest.Digest, digest),
            Effect.provide(SecureRandom.layerWebCrypto),
            Effect.catch(
              Effect.fnUntraced(function* (error) {
                switch (error._tag) {
                  case "ThreadManagementThreadNotFoundError":
                    return yield* failEnvironmentNotFound("thread_not_found");
                  case "OrchestratorCommandIdConflictError":
                    return yield* failEnvironmentInvalidRequest("notification_id_conflict");
                  case "OrchestratorCommandRejectedError":
                  case "OrchestratorCommandPreviouslyRejectedError":
                  case "OrchestratorSteerBlockedByQuestionError":
                  case "OrchestratorSubagentThreadReadOnlyError":
                  case "ThreadManagementNoSteerableRunError":
                  case "ThreadManagementThreadArchivedError":
                  case "ThreadManagementProviderInstanceDisabledError":
                    return yield* failEnvironmentInvalidRequest("thread_not_sendable");
                  default:
                    return yield* failEnvironmentInternal(
                      "orchestration_notification_failed",
                      error,
                    );
                }
              }),
            ),
          );
          if (result.kind === "conflict")
            return yield* failEnvironmentInvalidRequest("notification_id_conflict");
          if (result.kind === "missing") return yield* failEnvironmentNotFound("thread_not_found");
          if (result.kind === "unavailable")
            return yield* failEnvironmentInvalidRequest("thread_not_sendable");
          return result.receipt;
        }),
      )
      .handle(
        "triggerEmergency",
        Effect.fn("environment.orchestration.triggerEmergency")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthThreadNotifyScope);
          if (Option.isNone(emergencyServiceOption)) {
            return yield* failEnvironmentInternal("orchestration_emergency_failed");
          }
          return yield* emergencyServiceOption.value
            .trigger(args.params.threadId, args.payload)
            .pipe(
              Effect.catchTags({
                EmergencyThreadNotFoundError: () => failEnvironmentNotFound("thread_not_found"),
              }),
            );
        }),
      )
      .handle(
        "ackEmergency",
        Effect.fn("environment.orchestration.ackEmergency")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthThreadNotifyScope);
          if (Option.isNone(emergencyServiceOption)) {
            return yield* failEnvironmentInternal("orchestration_emergency_failed");
          }
          return yield* emergencyServiceOption.value
            .acknowledge(args.params.emergencyId, args.payload)
            .pipe(
              Effect.catchTags({
                EmergencyNotFoundError: () => failEnvironmentNotFound("emergency_not_found"),
                EmergencyForbiddenError: (error) =>
                  failEnvironmentInternal("orchestration_emergency_failed", error),
              }),
            );
        }),
      )
      .handle(
        "getEmergency",
        Effect.fn("environment.orchestration.getEmergency")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireAnyEnvironmentScope([AuthThreadNotifyScope, AuthOrchestrationReadScope]);
          if (Option.isNone(emergencyServiceOption)) {
            return yield* failEnvironmentInternal("orchestration_emergency_failed");
          }
          return yield* emergencyServiceOption.value.getStatus(args.params.emergencyId).pipe(
            Effect.catchTags({
              EmergencyNotFoundError: () => failEnvironmentNotFound("emergency_not_found"),
            }),
          );
        }),
      )
      .handle(
        "threadTitle",
        Effect.fn("environment.orchestration.threadTitle")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthThreadTitleReadScope);
          const target = yield* threadManagement
            .getThreadShell(args.params.threadId)
            .pipe(
              Effect.catch((error) =>
                failEnvironmentInternal("orchestration_thread_title_failed", error),
              ),
            );
          if (!target) return yield* failEnvironmentNotFound("thread_not_found");
          const isSubagent = isDelegatedAppThread(target);
          let parent: ThreadTitleParent | null = null;
          if (target.lineage.relationshipToParent === "subagent" && target.lineage.parentThreadId) {
            const parentThreadId = target.lineage.parentThreadId;
            const titles = yield* threadManagement
              .getThreadTitles([parentThreadId])
              .pipe(
                Effect.catch((error) =>
                  failEnvironmentInternal("orchestration_thread_title_failed", error),
                ),
              );
            parent = {
              threadId: parentThreadId,
              title: titles[parentThreadId] ?? null,
            };
          } else if (target.delegatedFrom != null) {
            parent = {
              threadId: target.delegatedFrom.threadId,
              title: target.delegatedFrom.title,
              environmentId: target.delegatedFrom.environmentId,
            };
          }
          const postboxUi = PostboxVanillaProjection.declaresPostboxUi(
            args.request.url,
            args.request.headers,
          );
          const baseThreads = !postboxUi ? yield* loadPostboxBaseThreads() : undefined;
          const displayTitle =
            !postboxUi && PostboxVanillaProjection.isPostboxBaseThreadId(target.id, baseThreads)
              ? PostboxVanillaProjection.VANILLA_POSTBOX_TITLE
              : target.title;
          if (parent !== null && !postboxUi && parent.title !== null) {
            if (PostboxVanillaProjection.isPostboxBaseThreadId(parent.threadId, baseThreads)) {
              parent = { ...parent, title: PostboxVanillaProjection.VANILLA_POSTBOX_TITLE };
            }
          }
          return {
            threadId: target.id,
            title: displayTitle,
            isSubagent,
            parent,
          };
        }),
      )
      .handle(
        "shellSnapshot",
        Effect.fn("environment.orchestration.shellSnapshot")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          const session = yield* requireEnvironmentScope(AuthOrchestrationReadScope);
          yield* stampSemanticBulkSnapshot("0");
          const headerCapabilities =
            args.headers[CLIENT_CAPABILITIES_HEADER]?.split(",").map((entry) => entry.trim()) ?? [];
          const queryCapabilities =
            URL.parse(args.request.url, "http://localhost")
              ?.searchParams.getAll(CLIENT_CAPABILITIES_QUERY_PARAM)
              .flatMap((entry) => entry.split(",").map((part) => part.trim())) ?? [];
          const workspaceProfiles =
            headerCapabilities.includes(WORKSPACE_PROFILES_CAPABILITY) ||
            queryCapabilities.includes(WORKSPACE_PROFILES_CAPABILITY);
          const postboxUi =
            headerCapabilities.includes(POSTBOX_UI_CAPABILITY) ||
            queryCapabilities.includes(POSTBOX_UI_CAPABILITY);
          const workspaceProfileId =
            !workspaceProfiles &&
            Option.isSome(serverAuthOption) &&
            serverAuthOption.value.getSessionWorkspaceProfileId
              ? yield* serverAuthOption.value
                  .getSessionWorkspaceProfileId(session.sessionId)
                  .pipe(Effect.orElseSucceed(() => null))
              : null;
          return yield* answerShellSnapshot(
            args.query,
            workspaceProfiles,
            postboxUi,
            workspaceProfileId,
          ).pipe(
            traceLocalHandlerWork,
            Effect.catch((cause) =>
              failEnvironmentInternal("orchestration_snapshot_failed", cause),
            ),
          );
        }),
      )
      .handle(
        "threadSnapshot",
        Effect.fn("environment.orchestration.threadSnapshot")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthOrchestrationReadScope);
          const decorateVanillaAgentSender = !requestDeclaresClickableAgentSender({
            url: args.request.url,
            headers: args.request.headers,
          });
          const postboxUi = PostboxVanillaProjection.declaresPostboxUi(
            args.request.url,
            args.request.headers,
          );
          const baseThreads = !postboxUi ? yield* loadPostboxBaseThreads() : undefined;
          const body = yield* loadThreadSnapshot(
            args.params.threadId,
            "orchestration_thread_snapshot_failed",
            decorateVanillaAgentSender,
          ).pipe(
            Effect.flatMap((snapshot) =>
              encodeThreadSnapshotBody({
                snapshotSequence: snapshot.snapshotSequence,
                projection: postboxUi
                  ? snapshot.projection
                  : PostboxVanillaProjection.projectThreadProjectionForVanillaPostbox(
                      snapshot.projection,
                      baseThreads,
                    ),
              }).pipe(
                // The same defect, and the same empty 500, as a failed response encoding.
                Effect.catch((cause) =>
                  Effect.die(new HttpApiSchemaError({ kind: "Body", cause })),
                ),
              ),
            ),
            traceLocalHandlerWork,
          );
          return HttpServerResponse.stream(body, {
            contentType: "application/json",
            headers: semanticBulkHeaders({
              transportClass: "bulk-snapshot",
              priority: "0",
              compression: "zstd",
            }),
          });
        }),
      )
      .handle(
        "threadTranscript",
        Effect.fn("environment.orchestration.threadTranscript")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthOrchestrationReadScope);
          yield* stampSemanticBulkSnapshot("2");
          return yield* threadManagement.getThreadTranscript(args.params.threadId).pipe(
            Effect.provideService(ServerEnvironment.ServerEnvironmentIdentity, environment),
            traceLocalHandlerWork,
            Effect.catch(
              Effect.fnUntraced(function* (error) {
                if (isThreadTranscriptTooLargeError(error)) {
                  return yield* failEnvironmentInvalidRequest("thread_transcript_too_large");
                }
                if (isThreadNotFound(error)) {
                  return yield* failEnvironmentNotFound("thread_not_found");
                }
                return yield* failEnvironmentInternal(
                  "orchestration_thread_snapshot_failed",
                  error,
                );
              }),
            ),
          );
        }),
      )
      .handle(
        "threadBoundedSnapshot",
        Effect.fn("environment.orchestration.threadBoundedSnapshot")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthOrchestrationReadScope);
          const deferWork = args.query.deferWork === "1";
          const compactTurnItems = args.query.compactTurnItems === "1";
          const dedupeBodies = args.query.dedupeBodies === "1";
          const compactIds = args.query.compactIds === "1";
          const compactItemBodies = args.query.compactItemBodies === "1";
          const pruneOffWindowMessages = args.query.pruneOffWindowMessages === "1";
          const decorateVanillaAgentSender = !requestDeclaresClickableAgentSender({
            url: args.request.url,
            headers: args.request.headers,
          });
          const postboxUi = PostboxVanillaProjection.declaresPostboxUi(
            args.request.url,
            args.request.headers,
          );
          const baseThreads = !postboxUi ? yield* loadPostboxBaseThreads() : undefined;
          const snapshot = yield* loadThreadSnapshotWindow(
            args.params.threadId,
            undefined,
            undefined,
            deferWork ? (args.query.deferTurns === "1" ? "turn" : true) : false,
            pruneOffWindowMessages,
            args.query.historyGap === "1",
            decorateVanillaAgentSender,
          ).pipe(traceLocalHandlerWork);
          const bounded = buildBoundedThreadProjection({
            projection: postboxUi
              ? snapshot.projection
              : PostboxVanillaProjection.projectThreadProjectionForVanillaPostbox(
                  snapshot.projection,
                  baseThreads,
                ),
            snapshotSequence: snapshot.snapshotSequence,
            pruneOffWindowMessages,
            detachedPrompt: snapshot.detachedPrompt,
          });
          const payload = {
            snapshotSequence: snapshot.snapshotSequence,
            ...boundedSnapshotResponseFields({
              bounded,
              compactTurnItems,
              dedupeBodies,
              compactIds,
              compactItemBodies,
            }),
          };
          const json = yield* encodeBoundedThreadSnapshotJson(payload).pipe(
            Effect.catch((cause) => Effect.die(new HttpApiSchemaError({ kind: "Body", cause }))),
          );
          const hash = yield* digest.digestHex(Digest.sha256, new TextEncoder().encode(json));
          const etag = `W/"tbs-${hash.slice(0, 32)}"`;
          if (matchesIfNoneMatch(args.request.headers["if-none-match"], etag)) {
            return HttpServerResponse.empty({
              status: 304,
              headers: {
                etag,
                "cache-control": "private, no-cache",
                vary: "Accept-Encoding",
              },
            });
          }
          return HttpServerResponse.text(json, {
            contentType: "application/json",
            headers: {
              etag,
              "cache-control": "private, no-cache",
              ...semanticBulkHeaders({
                transportClass: "bulk-snapshot",
                priority: "0",
                compression: "zstd",
              }),
            },
          });
        }),
      )
      .handle(
        "threadHistoryPage",
        Effect.fn("environment.orchestration.threadHistoryPage")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthOrchestrationReadScope);
          yield* stampSemanticBulkSnapshot("1");
          const decoded = Result.try(() => decodeThreadHistoryCursor(args.query.cursor));
          if (Result.isFailure(decoded)) {
            const cause = decoded.failure;
            if (isInvalidThreadHistoryCursorError(cause))
              return yield* failEnvironmentInvalidRequest("invalid_history_cursor");
            return yield* failEnvironmentInternal("orchestration_thread_history_failed", cause);
          }
          const conversationOnly = args.query.view === "conversation";
          const deferTurns =
            !conversationOnly && args.query.deferWork === "1" && args.query.deferTurns === "1";
          const decorateVanillaAgentSender = !requestDeclaresClickableAgentSender({
            url: args.request.url,
            headers: args.request.headers,
          });
          return yield* threadManagement
            .getThreadHistoryPage(
              args.params.threadId,
              args.query.cursor,
              args.query.throughEntryId,
              conversationOnly,
              args.query.view === "work"
                ? "work"
                : args.query.detach === "1"
                  ? deferTurns
                    ? "detached-turns"
                    : "detached"
                  : deferTurns
                    ? "deferred-turns"
                    : args.query.deferWork === "1"
                      ? "deferred"
                      : undefined,
              args.query.throughStart === "1",
            )
            .pipe(
              Effect.flatMap((page) =>
                Effect.gen(function* () {
                  const decorated = yield* decorateHistoryPageForVanillaAgentSenderIfNeeded(page, {
                    enabled: decorateVanillaAgentSender,
                    hostEnvironmentId: yield* environment.getEnvironmentId,
                    getThreadShell: threadManagement.getThreadShell,
                  });
                  const compacted =
                    args.query.compactItemBodies === "1"
                      ? compactHistoryPageForWire(decorated)
                      : decorated;
                  const deduped =
                    args.query.dedupeBodies === "1"
                      ? dedupeHistoryPageBodies(compacted)
                      : compacted;
                  return args.query.compactIds === "1"
                    ? { ...deduped, idTable: true as const }
                    : deduped;
                }),
              ),
              traceLocalHandlerWork,
              Effect.catch(
                Effect.fnUntraced(function* (cause) {
                  if (isThreadNotFound(cause))
                    return yield* failEnvironmentNotFound("thread_not_found");
                  return yield* failEnvironmentInternal(
                    "orchestration_thread_history_failed",
                    cause,
                  );
                }),
              ),
            );
        }),
      )
      .handle(
        "threadDiff",
        Effect.fn("environment.orchestration.threadDiff")(function* (args) {
          yield* annotateEnvironmentRequest(args.endpoint.identifier);
          yield* requireEnvironmentScope(AuthOrchestrationReadScope);
          yield* stampSemanticBulkSnapshot("1");
          if (Option.isNone(checkpointDiffQueryOption)) {
            return yield* failEnvironmentNotFound("thread_not_found");
          }
          const toTurnCount = Number(args.query.toTurnCount);
          if (!Number.isInteger(toTurnCount) || toTurnCount < 0) {
            return yield* failEnvironmentInvalidRequest("invalid_command");
          }
          const ignoreWhitespace = args.query.ignoreWhitespace === "1";
          if (args.query.fromTurnCount !== undefined) {
            const fromTurnCount = Number(args.query.fromTurnCount);
            if (
              !Number.isInteger(fromTurnCount) ||
              fromTurnCount < 0 ||
              fromTurnCount > toTurnCount
            ) {
              return yield* failEnvironmentInvalidRequest("invalid_command");
            }
            return yield* checkpointDiffQueryOption.value
              .getTurnDiff({
                threadId: args.params.threadId,
                fromTurnCount,
                toTurnCount,
                ...(ignoreWhitespace ? { ignoreWhitespace: true } : {}),
              })
              .pipe(
                traceLocalHandlerWork,
                Effect.catch((cause) =>
                  failEnvironmentInternal("orchestration_thread_snapshot_failed", cause),
                ),
              );
          }
          return yield* checkpointDiffQueryOption.value
            .getFullThreadDiff({
              threadId: args.params.threadId,
              toTurnCount,
              ...(ignoreWhitespace ? { ignoreWhitespace: true } : {}),
            })
            .pipe(
              traceLocalHandlerWork,
              Effect.catch((cause) =>
                failEnvironmentInternal("orchestration_thread_snapshot_failed", cause),
              ),
            );
        }),
      );
  }),
);
